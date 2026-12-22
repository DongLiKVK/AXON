//! Unified offline comparison (`axon compare`) and multi-batch soak harness (`axon soak`).

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axon_bench::{BenchConfig, BenchTask, check_single_task};
use axon_context::eval::builtin_context_fixture;
use axon_context::{
    MultiFileComparisonReport, MultiFileTargetSpec, RepoIndex, run_multi_file_comparison,
};
use axon_core::{
    BudgetUnitSpec, Command as CoreCommand, DeliveryStatus, ExecutionStatus, KernelState,
    MergeStatus, VerificationStatus, replay_events,
};
use axon_router::{
    ComparisonReport, RoutingStrategy, builtin_default_policy, builtin_offline_trace,
    compare_strategies,
};
use axon_store::{SqliteStore, StoreError};
use axon_swarm::{DagTaskSpec, WorkerSpec, run_swarm_dag};
use serde::Serialize;
use tempfile::TempDir;
use thiserror::Error;
use uuid::Uuid;

use crate::git_ops::{
    GitOpError, MergeOutcome, commit_all, create_owned_worktree, git, head_commit,
    init_temp_git_repo, merge_branch_safely, rollback_merge_with_artifacts,
    safe_remove_owned_worktree,
};
use crate::pipeline::run_dir_node_tests;
use crate::route_cmd::{RouteRunOptions, run_routed_pipeline};

#[derive(Debug, Error)]
pub enum SoakError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),

    #[error("core error: {0}")]
    Core(#[from] axon_core::CoreError),

    #[error("router error: {0}")]
    Router(#[from] axon_router::RouterError),

    #[error("context error: {0}")]
    Context(#[from] axon_context::ContextError),

    #[error("git error: {0}")]
    Git(#[from] GitOpError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("route run error: {0}")]
    Route(#[from] crate::route_cmd::RouteRunError),

    #[error("swarm error: {0}")]
    Swarm(#[from] axon_swarm::SwarmError),

    #[error("invalid soak parameter: {0}")]
    InvalidParam(String),
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeededReplaySummary {
    pub seed: u64,
    pub budget: u64,
    pub concurrency: usize,
    pub tasks_completed: usize,
    pub events_applied: usize,
    pub state_sha256: String,
    pub replay_matches: bool,
    pub conservation_ok: bool,
}

/// Honest scope disclosure separating simulated components from measured real executions.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedBatchScopeDisclosure {
    pub simulated: Vec<String>,
    pub measured: Vec<String>,
    pub lean_machine_checked: bool,
    pub real_billing_cost_known: bool,
}

/// Summary of a single stage inside the unified same-batch comparison.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedBatchStageSummary {
    pub stage: String,
    pub ok: bool,
    pub detail: String,
}

/// Per-task outcome inside a strategy batch comparison.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTaskOutcome {
    pub task_id: String,
    pub budget_before: u64,
    pub budget_after: u64,
    pub reserve_required: u64,
    pub attempts: usize,
    pub settled: u64,
    pub delivered: bool,
    pub status: String,
    pub reason: Option<String>,
}

/// Strategy-level summary across the shared same-batch task set.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyBatchComparison {
    pub strategy: String,
    pub initial_budget: u64,
    pub remaining_budget: u64,
    pub total_settled: u64,
    pub total_attempts: usize,
    pub delivered_count: usize,
    pub tasks: Vec<StrategyTaskOutcome>,
}

/// Same-batch end-to-end comparison chaining `bench -> context -> route -> swarm -> replay`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedBatchComparison {
    pub ok: bool,
    pub batch_id: String,
    pub requested_budget: u64,
    pub effective_budget: u64,
    pub batch_input_sha256: String,
    pub task_ids: Vec<String>,
    pub bench_tasks_verified: usize,
    pub context_byte_reduction_pct: f64,
    pub route_single_settled: u64,
    pub route_escalate_settled: u64,
    pub route_escalate_attempts: usize,
    pub swarm_delivered_workers: usize,
    pub swarm_settled_budget: u64,
    pub replay_dbs_verified: usize,
    pub replay_runs_verified: usize,
    pub replay_all_byte_identical: bool,
    pub strategy_comparisons: Vec<StrategyBatchComparison>,
    pub stages: Vec<UnifiedBatchStageSummary>,
    pub scope_disclosure: UnifiedBatchScopeDisclosure,
}

/// Unified offline comparison report emitted by `axon compare --json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedCompareReport {
    pub schema_version: u32,
    pub ok: bool,
    pub seed: u64,
    pub budget: u64,
    pub concurrency: usize,
    pub data_origin: String,
    pub real_model_quality_claim_allowed: bool,
    pub quota_savings_claim_allowed: bool,
    pub routing: ComparisonReport,
    pub context: MultiFileComparisonReport,
    pub state_machine_replay: SeededReplaySummary,
    pub end_to_end_batch: UnifiedBatchComparison,
    pub elapsed_ms: u64,
}

/// Per-batch soak outcome classification (never conflates faults/recoveries with clean successes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SoakRoundKind {
    CleanDelivered,
    RecoveredFromExpiredLease,
    RolledBackPostMergeFailure,
    RefusedOnDrift,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SoakRoundReport {
    pub round: usize,
    pub kind: SoakRoundKind,
    pub injected_fault: bool,
    pub worktree_count_after: usize,
    pub stale_locks_found: usize,
    pub residual_processes_found: usize,
    pub process_probe_kind: String,
    pub reserved_remaining: u64,
    pub unknown_pending_remaining: u64,
    pub sqlite_integrity_ok: bool,
    pub replay_ok: bool,
    pub elapsed_ms: u64,
    pub error: Option<String>,
}

/// Multi-batch soak report emitted by `axon soak --json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SoakReport {
    pub schema_version: u32,
    pub ok: bool,
    pub rounds_requested: usize,
    pub rounds_completed: usize,
    pub inject_interrupts: bool,
    pub clean_delivered: usize,
    pub injected_fault_rounds: usize,
    pub recovered_rounds: usize,
    pub rolled_back_rounds: usize,
    pub dangling_worktree_violations: usize,
    pub stale_lock_violations: usize,
    pub residual_process_violations: usize,
    pub frozen_balance_violations: usize,
    pub sqlite_integrity_failures: usize,
    pub replay_failures: usize,
    pub elapsed_ms: u64,
    pub rounds: Vec<SoakRoundReport>,
}

/// Execute unified offline comparison across routing strategies, context modes, and seeded replay.
pub fn run_unified_compare(
    seed: u64,
    budget: u64,
    concurrency: usize,
) -> Result<UnifiedCompareReport, SoakError> {
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
    let t0 = Instant::now();
    let dataset = builtin_offline_trace();
    let mut policy = builtin_default_policy();
    policy.budget_limit = budget;
    let routing = compare_strategies(
        &dataset,
        &RoutingStrategy::SingleModel {
            model: "strong".into(),
        },
        &RoutingStrategy::LowCostEscalate {
            tiers: vec!["cheap".into(), "strong".into()],
        },
        &policy,
    )?;

    let (files, static_tests, dynamic_tests) = builtin_context_fixture();
    let idx = RepoIndex::rebuild_from_map(&files)?;
    let context = run_multi_file_comparison(
        &idx,
        &[
            MultiFileTargetSpec {
                name: "static_invoice".into(),
                file: "src/invoice.mjs".into(),
                symbol: "buildInvoice".into(),
                tests: static_tests,
            },
            MultiFileTargetSpec {
                name: "dynamic_dispatch".into(),
                file: "src/dispatch.mjs".into(),
                symbol: "runDynamicOp".into(),
                tests: dynamic_tests,
            },
        ],
        &BenchConfig {
            concurrency: concurrency.max(1),
            ..BenchConfig::default()
        },
    )?;

    let sm = run_seeded_state_machine_replay(seed, budget, concurrency.max(1))?;
    let end_to_end_batch = run_same_batch_end_to_end(seed, budget, concurrency.max(1))?;
    let ok =
        routing.ok && context.ok && sm.replay_matches && sm.conservation_ok && end_to_end_batch.ok;

    Ok(UnifiedCompareReport {
        schema_version: 1,
        ok,
        seed,
        budget,
        concurrency: concurrency.max(1),
        data_origin: "offline_mock_synthetic".into(),
        real_model_quality_claim_allowed: false,
        quota_savings_claim_allowed: false,
        routing,
        context,
        state_machine_replay: sm,
        end_to_end_batch,
        elapsed_ms: t0.elapsed().as_millis() as u64,
    })
}

fn read_http_request(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 2048];
    let mut header_end = None;
    let mut content_len = 0usize;
    loop {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if header_end.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            let end = pos + 4;
            header_end = Some(end);
            let headers = String::from_utf8_lossy(&buf[..pos]);
            for line in headers.lines() {
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse::<usize>().unwrap_or(0);
                }
            }
        }
        if let Some(end) = header_end
            && buf.len() >= end + content_len
        {
            break;
        }
    }
    let end = header_end?;
    if buf.len() < end {
        return None;
    }
    Some(buf[end..buf.len().min(end + content_len)].to_vec())
}

struct CompareMockServer {
    addr: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl CompareMockServer {
    fn start(
        fixed_add: &'static str,
        wrong_add: &'static str,
        fixed_mul: &'static str,
    ) -> Result<Self, SoakError> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let req_count = Arc::new(AtomicUsize::new(0));
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    break;
                };
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Some(body_bytes) = read_http_request(&mut stream) else {
                    continue;
                };
                let parsed: serde_json::Value =
                    serde_json::from_slice(&body_bytes).unwrap_or_default();
                let model = parsed["model"].as_str().unwrap_or("strong");
                let prompt_text = parsed["messages"].to_string();
                let is_mul = prompt_text.contains("calc_mul");
                let idx = req_count.fetch_add(1, Ordering::AcqRel);
                let is_cheap = model == "cheap";
                let (file_path, edit_code, cost_amount, summary) = if is_mul {
                    (
                        "src/calc_mul.mjs",
                        fixed_mul,
                        if is_cheap { 5u64 } else { 12u64 },
                        if is_cheap {
                            "cheap mul fix"
                        } else {
                            "strong mul fix"
                        },
                    )
                } else if is_cheap {
                    ("src/calc_add.mjs", wrong_add, 4u64, "cheap wrong attempt")
                } else {
                    ("src/calc_add.mjs", fixed_add, 12u64, "strong verified fix")
                };
                let mut edits = serde_json::Map::new();
                edits.insert(
                    file_path.to_string(),
                    serde_json::Value::String(edit_code.to_string()),
                );
                let content = serde_json::json!({
                    "edits": edits,
                    "summary": summary
                })
                .to_string();
                let reply = serde_json::json!({
                    "id": format!("cmp-mock-{idx}"),
                    "model": model,
                    "choices": [{
                        "message": { "role": "assistant", "content": content },
                        "finish_reason": "stop"
                    }],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 10,
                        "total_tokens": 20,
                        "cost_unit": "offline_logical_units",
                        "cost_amount": cost_amount
                    }
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });
        Ok(Self {
            addr,
            stop,
            handle: Some(handle),
        })
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }
}

impl Drop for CompareMockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn init_same_batch_repo(
    dir: &Path,
    add_src: &str,
    mul_src: &str,
    bloat_src: &str,
    add_test: &str,
    mul_test: &str,
) -> Result<(), SoakError> {
    fs::create_dir_all(dir.join("src"))?;
    fs::create_dir_all(dir.join("test"))?;
    init_temp_git_repo(dir)?;
    fs::write(dir.join("src/calc_add.mjs"), add_src)?;
    fs::write(dir.join("src/calc_mul.mjs"), mul_src)?;
    fs::write(dir.join("src/unused_bloat.mjs"), bloat_src)?;
    fs::write(dir.join("test/calc_add.test.mjs"), add_test)?;
    fs::write(dir.join("test/calc_mul.test.mjs"), mul_test)?;
    let _ = commit_all(dir, "init same batch repo")?;
    Ok(())
}

fn run_same_batch_end_to_end(
    seed: u64,
    budget: u64,
    concurrency: usize,
) -> Result<UnifiedBatchComparison, SoakError> {
    const ADD_STARTER: &str = "export function add(a, b) { return a - b; }\n";
    const ADD_REF: &str = "export function add(a, b) { return a + b; }\n";
    const ADD_WRONG: &str = "export function add(a, b) { return a * b; }\n";
    const ADD_TEST: &str = "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { add } from '../src/calc_add.mjs';\ntest('add', () => { assert.equal(add(2, 3), 5); assert.equal(add(-1, 4), 3); });\n";

    const MUL_STARTER: &str = "export function mul(a, b) { return a + b; }\n";
    const MUL_REF: &str = "export function mul(a, b) { return a * b; }\n";
    const MUL_TEST: &str = "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { mul } from '../src/calc_mul.mjs';\ntest('mul', () => { assert.equal(mul(3, 4), 12); assert.equal(mul(-2, 5), -10); });\n";

    let mut bloat_src = String::from("// Unrelated module for same-batch context pruning.\n");
    for i in 0..30 {
        bloat_src.push_str(&format!(
            "export function unrelatedBatchHelper{i}(x) {{ return x * {} + {}; }}\n",
            i + 2,
            i * 3
        ));
    }

    let bench_cfg = BenchConfig {
        concurrency: concurrency.max(1),
        timeout_ms: 15_000,
        ..BenchConfig::default()
    };
    let mut stages = Vec::with_capacity(5);

    // Stage 1: bench
    let bench_tasks = vec![
        BenchTask {
            id: "calc_add".into(),
            category: Some("arithmetic".into()),
            difficulty: "easy".into(),
            title: "Fix add".into(),
            prompt: "Return a + b".into(),
            files: BTreeMap::from([("src/calc_add.mjs".into(), ADD_STARTER.into())]),
            tests: BTreeMap::from([("test/calc_add.test.mjs".into(), ADD_TEST.into())]),
            reference_solution: BTreeMap::from([("src/calc_add.mjs".into(), ADD_REF.into())]),
        },
        BenchTask {
            id: "calc_mul".into(),
            category: Some("arithmetic".into()),
            difficulty: "easy".into(),
            title: "Fix mul".into(),
            prompt: "Return a * b".into(),
            files: BTreeMap::from([("src/calc_mul.mjs".into(), MUL_STARTER.into())]),
            tests: BTreeMap::from([("test/calc_mul.test.mjs".into(), MUL_TEST.into())]),
            reference_solution: BTreeMap::from([("src/calc_mul.mjs".into(), MUL_REF.into())]),
        },
    ];
    let mut bench_tasks_verified = 0usize;
    for task in &bench_tasks {
        let res = check_single_task(task, &bench_cfg);
        if res.ok && res.starter_failed_as_expected && res.ref_passed {
            bench_tasks_verified += 1;
        }
    }
    let bench_ok = bench_tasks_verified == 2;
    stages.push(UnifiedBatchStageSummary {
        stage: "bench".into(),
        ok: bench_ok,
        detail: format!("verified={bench_tasks_verified}/2"),
    });

    // Stage 2: context
    let ctx_files = BTreeMap::from([
        ("src/calc_add.mjs".into(), ADD_REF.into()),
        ("src/calc_mul.mjs".into(), MUL_REF.into()),
        ("src/unused_bloat.mjs".into(), bloat_src.clone()),
    ]);
    let idx = RepoIndex::rebuild_from_map(&ctx_files)?;
    let ctx = run_multi_file_comparison(
        &idx,
        &[
            MultiFileTargetSpec {
                name: "calc_add".into(),
                file: "src/calc_add.mjs".into(),
                symbol: "add".into(),
                tests: BTreeMap::from([("test/calc_add.test.mjs".into(), ADD_TEST.into())]),
            },
            MultiFileTargetSpec {
                name: "calc_mul".into(),
                file: "src/calc_mul.mjs".into(),
                symbol: "mul".into(),
                tests: BTreeMap::from([("test/calc_mul.test.mjs".into(), MUL_TEST.into())]),
            },
        ],
        &bench_cfg,
    )?;
    let context_byte_reduction_pct = if ctx.total_full_bytes > 0 {
        ((ctx.total_full_bytes.saturating_sub(ctx.total_pruned_bytes)) as f64
            / ctx.total_full_bytes as f64)
            * 100.0
    } else {
        0.0
    };
    let context_ok = ctx.ok && ctx.total_pruned_bytes < ctx.total_full_bytes;
    stages.push(UnifiedBatchStageSummary {
        stage: "context".into(),
        ok: context_ok,
        detail: format!(
            "full_bytes={} pruned_bytes={} reduction_pct={context_byte_reduction_pct:.1}",
            ctx.total_full_bytes, ctx.total_pruned_bytes
        ),
    });

    // Stage 3: route (strict requested budget, same 2-task batch across both strategies)
    let tmp = TempDir::new()?;
    let eff_budget = budget;
    let add_task_spec = serde_json::json!({
        "schemaVersion": 1,
        "taskId": "calc_add",
        "title": "Fix add",
        "prompt": "Task calc_add: Return a + b",
        "testFiles": ["test/calc_add.test.mjs"],
        "allowFiles": ["src/calc_add.mjs"],
        "budgetUnit": "offline_logical_units",
        "initialBudget": eff_budget,
        "reservePerAttempt": 20,
        "maxAttempts": 3,
        "model": "strong"
    });
    let mul_task_spec = serde_json::json!({
        "schemaVersion": 1,
        "taskId": "calc_mul",
        "title": "Fix mul",
        "prompt": "Task calc_mul: Return a * b",
        "testFiles": ["test/calc_mul.test.mjs"],
        "allowFiles": ["src/calc_mul.mjs"],
        "budgetUnit": "offline_logical_units",
        "initialBudget": eff_budget,
        "reservePerAttempt": 20,
        "maxAttempts": 3,
        "model": "strong"
    });
    let batch_input_sha256 = axon_core::sha256_hex(
        serde_json::json!({
            "calc_add": add_task_spec,
            "calc_mul": mul_task_spec,
            "unused_bloat": bloat_src,
        })
        .to_string()
        .as_bytes(),
    );
    let add_task_path = tmp.path().join("calc_add_task.json");
    let mul_task_path = tmp.path().join("calc_mul_task.json");
    fs::write(
        &add_task_path,
        serde_json::to_string_pretty(&add_task_spec)
            .map_err(|e| SoakError::InvalidParam(e.to_string()))?,
    )?;
    fs::write(
        &mul_task_path,
        serde_json::to_string_pretty(&mul_task_spec)
            .map_err(|e| SoakError::InvalidParam(e.to_string()))?,
    )?;
    let route_tasks = [
        ("calc_add", add_task_path.as_path()),
        ("calc_mul", mul_task_path.as_path()),
    ];
    let route_single_repo = tmp.path().join("route-single-repo");
    let route_single_db = tmp.path().join("route-single.db");
    let route_esc_repo = tmp.path().join("route-esc-repo");
    let route_esc_db = tmp.path().join("route-escalate.db");
    init_same_batch_repo(
        &route_single_repo,
        ADD_STARTER,
        MUL_STARTER,
        &bloat_src,
        ADD_TEST,
        MUL_TEST,
    )?;
    init_same_batch_repo(
        &route_esc_repo,
        ADD_STARTER,
        MUL_STARTER,
        &bloat_src,
        ADD_TEST,
        MUL_TEST,
    )?;
    let server = CompareMockServer::start(ADD_REF, ADD_WRONG, MUL_REF)?;
    let server_url = server.url();
    let run_strategy_batch = |strategy: RoutingStrategy,
                              repo_dir: &Path,
                              db_path: &Path|
     -> Result<(StrategyBatchComparison, Vec<String>), SoakError> {
        let mut remaining = eff_budget;
        let mut total_settled = 0u64;
        let mut total_attempts = 0usize;
        let mut delivered_count = 0usize;
        let mut task_outcomes = Vec::with_capacity(route_tasks.len());
        let mut run_ids = Vec::with_capacity(route_tasks.len());
        let label = strategy.label();
        for (tid, tpath) in &route_tasks {
            let budget_before = remaining;
            let rep = run_routed_pipeline(&RouteRunOptions {
                strategy: strategy.clone(),
                task_path: (*tpath).to_path_buf(),
                repo_dir: repo_dir.to_path_buf(),
                db_path: db_path.to_path_buf(),
                provider_url: server_url.clone(),
                budget: budget_before,
                reserve_per_attempt: Some(20),
                timeout_ms: 15_000,
                max_concurrency: concurrency.max(1),
            })?;
            remaining = remaining.saturating_sub(rep.settled_budget);
            total_settled = total_settled.saturating_add(rep.settled_budget);
            total_attempts += rep.attempts.len();
            let delivered = rep.ok && rep.delivery_status == DeliveryStatus::Delivered;
            if delivered {
                delivered_count += 1;
            }
            let status = if delivered {
                "delivered".to_string()
            } else if budget_before < 20 && rep.attempts.is_empty() {
                "budget_blocked".to_string()
            } else {
                format!("{:?}", rep.delivery_status).to_ascii_lowercase()
            };
            task_outcomes.push(StrategyTaskOutcome {
                task_id: (*tid).to_string(),
                budget_before,
                budget_after: remaining,
                reserve_required: 20,
                attempts: rep.attempts.len(),
                settled: rep.settled_budget,
                delivered,
                status,
                reason: rep.errors.first().cloned(),
            });
            run_ids.push(rep.run_id);
        }
        Ok((
            StrategyBatchComparison {
                strategy: label,
                initial_budget: eff_budget,
                remaining_budget: remaining,
                total_settled,
                total_attempts,
                delivered_count,
                tasks: task_outcomes,
            },
            run_ids,
        ))
    };
    let (single_cmp, single_run_ids) = run_strategy_batch(
        RoutingStrategy::SingleModel {
            model: "strong".into(),
        },
        &route_single_repo,
        &route_single_db,
    )?;
    let (esc_cmp, esc_run_ids) = run_strategy_batch(
        RoutingStrategy::LowCostEscalate {
            tiers: vec!["cheap".into(), "strong".into()],
        },
        &route_esc_repo,
        &route_esc_db,
    )?;
    drop(server);
    let route_ok = single_cmp.delivered_count == 2
        && esc_cmp.delivered_count == 2
        && single_cmp.total_settled <= eff_budget
        && esc_cmp.total_settled <= eff_budget
        && esc_cmp.total_attempts == 3;
    stages.push(UnifiedBatchStageSummary {
        stage: "route".into(),
        ok: route_ok,
        detail: format!(
            "single_delivered={}/2 single_settled={} escalate_delivered={}/2 escalate_settled={} escalate_attempts={}",
            single_cmp.delivered_count,
            single_cmp.total_settled,
            esc_cmp.delivered_count,
            esc_cmp.total_settled,
            esc_cmp.total_attempts
        ),
    });

    // Stage 4: swarm
    let swarm_repo = tmp.path().join("swarm-repo");
    let swarm_patches = tmp.path().join("swarm-patches");
    let swarm_db = tmp.path().join("swarm.db");
    init_same_batch_repo(
        &swarm_repo,
        ADD_STARTER,
        MUL_STARTER,
        &bloat_src,
        ADD_TEST,
        MUL_TEST,
    )?;
    let workers = vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "calc_add".into(),
                title: "Fix add".into(),
                depends_on: vec![],
                owned_files: std::collections::BTreeSet::from(["src/calc_add.mjs".into()]),
                budget_unit: "offline_logical_units".into(),
                reserve_amount: 20,
            },
            edits: vec![("src/calc_add.mjs".into(), ADD_REF.into())],
            unit_tests: vec!["test/calc_add.test.mjs".into()],
            actual_cost: 6,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "calc_mul".into(),
                title: "Fix mul".into(),
                depends_on: vec![],
                owned_files: std::collections::BTreeSet::from(["src/calc_mul.mjs".into()]),
                budget_unit: "offline_logical_units".into(),
                reserve_amount: 20,
            },
            edits: vec![("src/calc_mul.mjs".into(), MUL_REF.into())],
            unit_tests: vec!["test/calc_mul.test.mjs".into()],
            actual_cost: 7,
        },
    ];
    let swarm_rep = run_swarm_dag(
        &swarm_repo,
        &swarm_patches,
        &swarm_db,
        eff_budget,
        "offline_logical_units",
        &workers,
        &[
            "test/calc_add.test.mjs".into(),
            "test/calc_mul.test.mjs".into(),
        ],
        None,
        None,
    )?;
    let swarm_outcomes: Vec<StrategyTaskOutcome> = swarm_rep
        .waves
        .iter()
        .flat_map(|w| w.workers.iter())
        .map(|w| {
            let delivered = w.status == axon_swarm::DagWorkerStatus::Delivered;
            StrategyTaskOutcome {
                task_id: w.task_id.clone(),
                budget_before: eff_budget,
                budget_after: eff_budget.saturating_sub(swarm_rep.settled_budget),
                reserve_required: 20,
                attempts: usize::from(w.merge_status != MergeStatus::NotApplicable || delivered),
                settled: w.settled,
                delivered,
                status: format!("{:?}", w.status).to_ascii_lowercase(),
                reason: w.diagnostic.clone(),
            }
        })
        .collect();
    let swarm_delivered_workers = swarm_outcomes.iter().filter(|w| w.delivered).count();
    let swarm_cmp = StrategyBatchComparison {
        strategy: "swarm_dag".into(),
        initial_budget: eff_budget,
        remaining_budget: eff_budget.saturating_sub(swarm_rep.settled_budget),
        total_settled: swarm_rep.settled_budget,
        total_attempts: swarm_outcomes.iter().map(|t| t.attempts).sum(),
        delivered_count: swarm_delivered_workers,
        tasks: swarm_outcomes,
    };
    let swarm_ok = swarm_rep.ok
        && swarm_rep.replay_ok
        && swarm_delivered_workers == 2
        && swarm_rep.settled_budget <= eff_budget;
    stages.push(UnifiedBatchStageSummary {
        stage: "swarm".into(),
        ok: swarm_ok,
        detail: format!(
            "delivered_workers={swarm_delivered_workers}/2 settled_budget={}",
            swarm_rep.settled_budget
        ),
    });

    // Stage 5: replay (strict read-only + byte-identical verification across all 3 DBs and all runs)
    let replay_targets: Vec<(std::path::PathBuf, Vec<String>)> = vec![
        (route_single_db, single_run_ids),
        (route_esc_db, esc_run_ids),
        (swarm_db, vec![swarm_rep.run_id]),
    ];
    let mut replay_dbs_verified = 0usize;
    let mut replay_runs_verified = 0usize;
    let mut replay_all_byte_identical = true;
    for (db_path, run_ids) in &replay_targets {
        let before = fs::read(db_path)?;
        let ro = SqliteStore::open_read_only(db_path)?;
        let mut db_runs_ok = !run_ids.is_empty();
        for run_id in run_ids {
            let rv = ro.replay_verify(run_id)?;
            if rv.ok && rv.states_match && rv.db_tables_match {
                replay_runs_verified += 1;
            } else {
                db_runs_ok = false;
            }
        }
        drop(ro);
        let after = fs::read(db_path)?;
        let same_bytes = before == after;
        if !same_bytes {
            replay_all_byte_identical = false;
        }
        if same_bytes && db_runs_ok {
            replay_dbs_verified += 1;
        }
    }
    let replay_ok = replay_dbs_verified == 3 && replay_all_byte_identical;
    stages.push(UnifiedBatchStageSummary {
        stage: "replay".into(),
        ok: replay_ok,
        detail: format!(
            "dbs_verified={replay_dbs_verified}/3 runs_verified={replay_runs_verified} byte_identical={replay_all_byte_identical}"
        ),
    });

    let ok = bench_ok && context_ok && route_ok && swarm_ok && replay_ok;
    Ok(UnifiedBatchComparison {
        ok,
        batch_id: format!("same_batch_s{seed}_b{budget}_c{concurrency}"),
        requested_budget: budget,
        effective_budget: eff_budget,
        batch_input_sha256,
        task_ids: vec!["calc_add".into(), "calc_mul".into()],
        bench_tasks_verified,
        context_byte_reduction_pct,
        route_single_settled: single_cmp.total_settled,
        route_escalate_settled: esc_cmp.total_settled,
        route_escalate_attempts: esc_cmp.total_attempts,
        swarm_delivered_workers,
        swarm_settled_budget: swarm_rep.settled_budget,
        replay_dbs_verified,
        replay_runs_verified,
        replay_all_byte_identical,
        strategy_comparisons: vec![single_cmp, esc_cmp, swarm_cmp],
        stages,
        scope_disclosure: UnifiedBatchScopeDisclosure {
            simulated: vec![
                "loopback_mock_provider".into(),
                "offline_logical_units".into(),
            ],
            measured: vec![
                "bench_node_test".into(),
                "context_treesitter_node_test".into(),
                "git_worktree_cas_merge".into(),
                "sqlite_wal_readonly_replay".into(),
            ],
            lean_machine_checked: false,
            real_billing_cost_known: false,
        },
    })
}

fn run_seeded_state_machine_replay(
    seed: u64,
    budget: u64,
    concurrency: usize,
) -> Result<SeededReplaySummary, SoakError> {
    let mut rng = if seed == 0 {
        0x9e37_79b9_7f4a_7c15
    } else {
        seed
    };
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let run_id = format!("cmp_{seed}");
    let mut state = KernelState::new_empty();
    let mut events = Vec::new();
    let mut ts = 1_000u64;
    let init_budget = budget;
    let mut step = |st: &mut KernelState, cmd: CoreCommand| -> Result<(), SoakError> {
        ts += 10;
        let out = st.transition(cmd, &run_id, "ev", None, ts)?;
        events.extend(out.events);
        *st = out.state;
        Ok(())
    };

    step(
        &mut state,
        CoreCommand::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: "offline_units".into(),
                is_real_currency: false,
                initial: init_budget,
            }],
        },
    )?;

    let task_count = concurrency.clamp(1, 6);
    let per_reserve = (init_budget / (task_count as u64 * 2)).max(1);
    let mut completed = 0usize;
    for i in 0..task_count {
        let tid = format!("t-{i}");
        let rid = format!("r-{i}");
        let aid = format!("a-{i}");
        step(
            &mut state,
            CoreCommand::CreateTask {
                task_id: tid.clone(),
                title: format!("Synthetic {i}"),
            },
        )?;
        let avail = state.budgets["offline_units"].available;
        if avail < per_reserve {
            break;
        }
        step(
            &mut state,
            CoreCommand::ReserveBudget {
                reservation_id: rid.clone(),
                task_id: tid.clone(),
                unit: "offline_units".into(),
                amount: per_reserve,
            },
        )?;
        step(
            &mut state,
            CoreCommand::DispatchAttempt {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                reservation_id: rid.clone(),
                baseline_commit: "base0".into(),
            },
        )?;
        step(
            &mut state,
            CoreCommand::FinishExecution {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: ExecutionStatus::Succeeded,
                summary: "ok".into(),
            },
        )?;
        step(
            &mut state,
            CoreCommand::RecordVerification {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: VerificationStatus::Passed,
                exit_code: Some(0),
                tests_run: 2,
                tests_failed: 0,
                summary: "ok".into(),
            },
        )?;
        step(
            &mut state,
            CoreCommand::RecordBaselineCheck {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                observed_commit: "base0".into(),
                clean: true,
                reason: None,
            },
        )?;
        step(
            &mut state,
            CoreCommand::RecordMerge {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: MergeStatus::Applied,
                merged_commit: Some(format!("merge-{i}")),
                patch_path: None,
                diagnostic: None,
            },
        )?;
        step(
            &mut state,
            CoreCommand::RecordPostMergeVerification {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: VerificationStatus::Passed,
                exit_code: Some(0),
                tests_run: 2,
                tests_failed: 0,
                summary: "ok".into(),
            },
        )?;
        step(
            &mut state,
            CoreCommand::RecordDelivery {
                task_id: tid.clone(),
                attempt_id: aid,
            },
        )?;
        let actual = next_u64() % (per_reserve + 1);
        step(
            &mut state,
            CoreCommand::SettleBudget {
                reservation_id: rid,
                actual_amount: actual,
                note: None,
            },
        )?;
        completed += 1;
    }

    let replayed = replay_events(None, &events)?;
    let state_sha256 = state.state_hash()?;
    let replay_matches = state_sha256 == replayed.state_hash()?;
    let conservation_ok = state.verify_invariants().is_ok();

    Ok(SeededReplaySummary {
        seed,
        budget: init_budget,
        concurrency,
        tasks_completed: completed,
        events_applied: events.len(),
        state_sha256,
        replay_matches,
        conservation_ok,
    })
}

/// Run `rounds` isolated temp-repo + SQLite WAL soak batches checking for worktree leaks,
/// stale locks, frozen balances, SQLite integrity, and strict read-only replay.
pub fn run_soak(rounds: usize, inject_interrupts: bool) -> Result<SoakReport, SoakError> {
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
    if rounds == 0 {
        return Err(SoakError::InvalidParam("rounds must be >= 1".into()));
    }
    let t_total = Instant::now();
    let bench_cfg = BenchConfig {
        concurrency: 1,
        timeout_ms: 10_000,
        ..BenchConfig::default()
    };

    let mut round_reports = Vec::with_capacity(rounds);
    let mut clean_delivered = 0usize;
    let mut injected_fault_rounds = 0usize;
    let mut recovered_rounds = 0usize;
    let mut rolled_back_rounds = 0usize;
    let mut dangling_worktree_violations = 0usize;
    let mut stale_lock_violations = 0usize;
    let mut residual_process_violations = 0usize;
    let mut frozen_balance_violations = 0usize;
    let mut sqlite_integrity_failures = 0usize;
    let mut replay_failures = 0usize;

    for r in 0..rounds {
        let rt0 = Instant::now();
        let fault_slot = if inject_interrupts { r % 4 } else { 0 };
        let tmp = TempDir::new()?;
        let repo = tmp.path().join("repo");
        let db = tmp.path().join("soak.db");
        fs::create_dir_all(repo.join("src"))?;
        fs::create_dir_all(repo.join("test"))?;
        init_temp_git_repo(&repo)?;
        fs::write(
            repo.join("src/fn.mjs"),
            "export const add = (a, b) => a - b;\n",
        )?;
        fs::write(
            repo.join("test/fn.test.mjs"),
            if fault_slot == 3 {
                "import test from 'node:test'; import assert from 'node:assert/strict'; import fs from 'node:fs'; import { add } from '../src/fn.mjs'; test('add', () => { assert.equal(add(2, 3), 5); assert.equal(fs.existsSync('SOAK_FAIL.flag'), false); });\n"
            } else {
                "import test from 'node:test'; import assert from 'node:assert/strict'; import { add } from '../src/fn.mjs'; test('add', () => assert.equal(add(2, 3), 5));\n"
            },
        )?;
        let baseline = commit_all(&repo, "init soak repo")?;
        if fault_slot == 3 {
            fs::write(repo.join("SOAK_FAIL.flag"), "post-merge gate\n")?;
        }

        let mut run_id = format!("soak_{r}_{}", &Uuid::new_v4().simple().to_string()[..8]);
        let mut err_msg = None;
        let mut residual_processes_found = 0usize;
        let mut process_probe_kind = "in_process_round".to_string();
        let current_exe = std::env::current_exe().ok();
        let is_axon_exe = current_exe
            .as_deref()
            .and_then(|p| p.file_stem())
            .is_some_and(|s| s.to_string_lossy().eq_ignore_ascii_case("axon"));

        let kind = if fault_slot == 2 && is_axon_exe {
            // Spawn a real `axon run` worker subprocess, kill it mid-request, then reclaim & reconcile via `axon recover`.
            injected_fault_rounds += 1;
            recovered_rounds += 1;
            process_probe_kind = "real_axon_worker_process".to_string();
            let exe = current_exe.expect("checked current_exe");
            let prefix = format!("soak-r{r}-{}", &Uuid::new_v4().simple().to_string()[..8]);
            run_id = format!("run_{}", &axon_core::sha256_hex(prefix.as_bytes())[..24]);
            let task_path = tmp.path().join("soak_task.json");
            fs::write(
                &task_path,
                serde_json::to_string_pretty(&serde_json::json!({
                    "schemaVersion": 1,
                    "taskId": "t1",
                    "title": format!("Soak round {r}"),
                    "prompt": "fix add",
                    "allowFiles": ["src/fn.mjs"],
                    "testFiles": ["test/fn.test.mjs"],
                    "reservePerAttempt": 30,
                    "initialBudget": 100,
                    "maxAttempts": 1,
                    "budgetUnit": "soak_units"
                }))
                .map_err(|e| SoakError::InvalidParam(e.to_string()))?,
            )?;
            let stall = SoakStallServer::start()?;
            let mut child = Command::new(&exe)
                .args([
                    "run",
                    "--idempotency-prefix",
                    &prefix,
                    "--task",
                    &task_path.display().to_string(),
                    "--repo",
                    &repo.display().to_string(),
                    "--db",
                    &db.display().to_string(),
                    "--provider-url",
                    &stall.url(),
                    "--json",
                ])
                .env("TMP", tmp.path())
                .env("TEMP", tmp.path())
                .env("TMPDIR", tmp.path())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?;
            let pid = child.id();
            let hit_deadline = Instant::now() + Duration::from_secs(15);
            while stall.hits.load(Ordering::Acquire) == 0 {
                if let Some(status) = child.try_wait()? {
                    err_msg = Some(format!(
                        "soak worker exited early before provider hit: {status}"
                    ));
                    break;
                }
                if Instant::now() >= hit_deadline {
                    err_msg = Some("timed out waiting for soak worker provider hit".into());
                    break;
                }
                thread::sleep(Duration::from_millis(20));
            }
            let _ = child.kill();
            let _ = child.wait();
            drop(stall);
            let reap_deadline = Instant::now() + Duration::from_millis(500);
            while is_pid_alive(pid) && Instant::now() < reap_deadline {
                thread::sleep(Duration::from_millis(25));
            }
            if is_pid_alive(pid) {
                residual_processes_found += 1;
                residual_process_violations += 1;
            }
            if err_msg.is_none() {
                let rec1 = Command::new(&exe)
                    .args([
                        "recover",
                        "--db",
                        &db.display().to_string(),
                        "--run-id",
                        &run_id,
                        "--reclaim-now-ms",
                        "9000000000000",
                        "--json",
                    ])
                    .env("TMP", tmp.path())
                    .env("TEMP", tmp.path())
                    .env("TMPDIR", tmp.path())
                    .output()?;
                let r1_json: serde_json::Value =
                    serde_json::from_slice(&rec1.stdout).unwrap_or_default();
                let cleaned_len = r1_json["cleanedWorktrees"].as_array().map_or(0, Vec::len);
                let held = r1_json["diagnosis"]["replay"]["budgets"][0]["unknownHeld"]
                    .as_u64()
                    .unwrap_or(0);
                if cleaned_len != 1 || held != 30 {
                    err_msg = Some(format!(
                        "soak reclaim mismatch: cleaned={cleaned_len} unknownHeld={held} json={r1_json}"
                    ));
                } else {
                    let rec2 = Command::new(&exe)
                        .args([
                            "recover",
                            "--db",
                            &db.display().to_string(),
                            "--run-id",
                            &run_id,
                            "--reconcile",
                            "res-1",
                            "--actual",
                            "10",
                            "--json",
                        ])
                        .env("TMP", tmp.path())
                        .env("TEMP", tmp.path())
                        .env("TMPDIR", tmp.path())
                        .output()?;
                    let r2_json: serde_json::Value =
                        serde_json::from_slice(&rec2.stdout).unwrap_or_default();
                    if !rec2.status.success() || r2_json["ok"] != true {
                        err_msg = Some(format!(
                            "soak reconcile failed: status={} json={r2_json}",
                            rec2.status
                        ));
                    }
                }
            }
            SoakRoundKind::RecoveredFromExpiredLease
        } else {
            let mut store = SqliteStore::open(&db)?;
            let mut ts = 1_000u64;
            let mut next_ts = || {
                ts += 50;
                ts
            };
            store.execute_command(
                &run_id,
                Some("init"),
                next_ts(),
                CoreCommand::InitializeRun {
                    budgets: vec![BudgetUnitSpec {
                        unit: "soak_units".into(),
                        is_real_currency: false,
                        initial: 100,
                    }],
                },
            )?;
            store.execute_command(
                &run_id,
                Some("create"),
                next_ts(),
                CoreCommand::CreateTask {
                    task_id: "t1".into(),
                    title: format!("Soak round {r}"),
                },
            )?;
            store.execute_command(
                &run_id,
                Some("res"),
                next_ts(),
                CoreCommand::ReserveBudget {
                    reservation_id: "res-1".into(),
                    task_id: "t1".into(),
                    unit: "soak_units".into(),
                    amount: 30,
                },
            )?;
            store.execute_command(
                &run_id,
                Some("disp"),
                next_ts(),
                CoreCommand::DispatchAttempt {
                    task_id: "t1".into(),
                    attempt_id: "att-1".into(),
                    reservation_id: "res-1".into(),
                    baseline_commit: baseline.clone(),
                },
            )?;

            let kind = match fault_slot {
                2 => {
                    // Fallback synthetic child when invoked outside the `axon` binary.
                    injected_fault_rounds += 1;
                    recovered_rounds += 1;
                    process_probe_kind = "synthetic_wait_child".to_string();
                    let wt = tmp.path().join("wt-crash");
                    let branch = format!("axon-soak/crash-r{r}");
                    let wt_rec = create_owned_worktree(
                        &repo, &wt, &branch, &baseline, &run_id, "t1", "att-1", 1_000,
                    )?;
                    let mut child = Command::new("node")
                        .args(["-e", "setTimeout(() => {}, 60000)"])
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .spawn()?;
                    let pid = child.id();
                    let payload = serde_json::json!({
                        "repoDir": repo.display().to_string(),
                        "worktreePath": wt.display().to_string(),
                        "branch": branch,
                        "pid": pid,
                        "worktreeInstance": wt_rec,
                    })
                    .to_string();
                    store.enqueue_task(&run_id, "t1", 1, 2, Some(&payload), 1_000)?;
                    let lease = store
                        .claim_next_task(&run_id, "w-soak", 1_050, 200, 1)?
                        .expect("lease");
                    let _ = store.mark_lease_dispatched(&lease, Some("res-1"), 1_060)?;
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = safe_remove_owned_worktree(&repo, &wt_rec, true, 1_900);
                    if is_pid_alive(pid) {
                        residual_processes_found += 1;
                        residual_process_violations += 1;
                    }
                    let _ = store.reclaim_expired_leases(&run_id, 2_000)?;
                    store.reconcile_unknown_and_close_queue(
                        &run_id,
                        "res-1",
                        10,
                        Some("soak reconciled".into()),
                        2_100,
                    )?;
                    SoakRoundKind::RecoveredFromExpiredLease
                }
                1 => {
                    // Simulate baseline drift -> refuse merge cleanly, preserve patch, settle.
                    injected_fault_rounds += 1;
                    rolled_back_rounds += 1;
                    let wt = tmp.path().join("wt-drift");
                    let branch = format!("axon-soak/r{r}");
                    let wt_rec = create_owned_worktree(
                        &repo, &wt, &branch, &baseline, &run_id, "t1", "att-1", 1_000,
                    )?;
                    fs::write(
                        wt.join("src/fn.mjs"),
                        "export const add = (a, b) => a + b;\n",
                    )?;
                    let _ = commit_all(&wt, "fix")?;
                    let v = run_dir_node_tests(&wt, &["test/fn.test.mjs".into()], &bench_cfg)
                        .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                    let _ = safe_remove_owned_worktree(&repo, &wt_rec, true, 1_100);
                    fs::write(repo.join("USER.txt"), "drift\n")?;
                    let observed = commit_all(&repo, "external drift")?;
                    store.execute_command(
                        &run_id,
                        Some("fin"),
                        next_ts(),
                        CoreCommand::FinishExecution {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            status: ExecutionStatus::Succeeded,
                            summary: "ok".into(),
                        },
                    )?;
                    store.execute_command(
                        &run_id,
                        Some("ver"),
                        next_ts(),
                        CoreCommand::RecordVerification {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            status: VerificationStatus::Passed,
                            exit_code: v.exit_code,
                            tests_run: v.tests_run,
                            tests_failed: v.tests_failed,
                            summary: "ok".into(),
                        },
                    )?;
                    store.execute_command(
                        &run_id,
                        Some("base"),
                        next_ts(),
                        CoreCommand::RecordBaselineCheck {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            observed_commit: observed,
                            clean: false,
                            reason: Some("soak drift".into()),
                        },
                    )?;
                    store.execute_command(
                        &run_id,
                        Some("set"),
                        next_ts(),
                        CoreCommand::SettleBudget {
                            reservation_id: "res-1".into(),
                            actual_amount: 8,
                            note: None,
                        },
                    )?;
                    SoakRoundKind::RefusedOnDrift
                }
                3 => {
                    // Inject post-merge failure -> targeted rollback -> clean repo + ledger.
                    injected_fault_rounds += 1;
                    rolled_back_rounds += 1;
                    let wt = tmp.path().join("wt-pm");
                    let branch = format!("axon-soak/r{r}");
                    let wt_rec = create_owned_worktree(
                        &repo, &wt, &branch, &baseline, &run_id, "t1", "att-1", 1_000,
                    )?;
                    fs::write(
                        wt.join("src/fn.mjs"),
                        "export const add = (a, b) => a + b;\n",
                    )?;
                    let _ = commit_all(&wt, "fix")?;
                    let v = run_dir_node_tests(&wt, &["test/fn.test.mjs".into()], &bench_cfg)
                        .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                    let _ = safe_remove_owned_worktree(&repo, &wt_rec, true, 1_100);
                    store.execute_command(
                        &run_id,
                        Some("fin"),
                        next_ts(),
                        CoreCommand::FinishExecution {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            status: ExecutionStatus::Succeeded,
                            summary: "ok".into(),
                        },
                    )?;
                    store.execute_command(
                        &run_id,
                        Some("ver"),
                        next_ts(),
                        CoreCommand::RecordVerification {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            status: VerificationStatus::Passed,
                            exit_code: v.exit_code,
                            tests_run: v.tests_run,
                            tests_failed: v.tests_failed,
                            summary: "ok".into(),
                        },
                    )?;
                    store.execute_command(
                        &run_id,
                        Some("base"),
                        next_ts(),
                        CoreCommand::RecordBaselineCheck {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            observed_commit: baseline.clone(),
                            clean: true,
                            reason: None,
                        },
                    )?;
                    let patch = tmp.path().join("p.patch");
                    if let MergeOutcome::Applied { merged_commit } =
                        merge_branch_safely(&repo, &baseline, &branch, &patch, "soak merge")?
                    {
                        let pm =
                            run_dir_node_tests(&repo, &["test/fn.test.mjs".into()], &bench_cfg)
                                .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                        store.execute_command(
                            &run_id,
                            Some("mrg"),
                            next_ts(),
                            CoreCommand::RecordMerge {
                                task_id: "t1".into(),
                                attempt_id: "att-1".into(),
                                status: MergeStatus::Applied,
                                merged_commit: Some(merged_commit.clone()),
                                patch_path: None,
                                diagnostic: None,
                            },
                        )?;
                        store.execute_command(
                            &run_id,
                            Some("pm"),
                            next_ts(),
                            CoreCommand::RecordPostMergeVerification {
                                task_id: "t1".into(),
                                attempt_id: "att-1".into(),
                                status: VerificationStatus::Failed,
                                exit_code: pm.exit_code,
                                tests_run: pm.tests_run,
                                tests_failed: pm.tests_failed,
                                summary: "soak post-merge fail".into(),
                            },
                        )?;
                        let _ = rollback_merge_with_artifacts(
                            &repo,
                            &baseline,
                            &merged_commit,
                            Some(&tmp.path().join("rb")),
                        )?;
                        store.execute_command(
                            &run_id,
                            Some("rb"),
                            next_ts(),
                            CoreCommand::RecordMerge {
                                task_id: "t1".into(),
                                attempt_id: "att-1".into(),
                                status: MergeStatus::RolledBack,
                                merged_commit: Some(merged_commit),
                                patch_path: None,
                                diagnostic: None,
                            },
                        )?;
                    }
                    store.execute_command(
                        &run_id,
                        Some("set"),
                        next_ts(),
                        CoreCommand::SettleBudget {
                            reservation_id: "res-1".into(),
                            actual_amount: 12,
                            note: None,
                        },
                    )?;
                    SoakRoundKind::RolledBackPostMergeFailure
                }
                _ => {
                    let wt = tmp.path().join("wt-clean");
                    let branch = format!("axon-soak/r{r}");
                    let wt_rec = create_owned_worktree(
                        &repo, &wt, &branch, &baseline, &run_id, "t1", "att-1", 1_000,
                    )?;
                    fs::write(
                        wt.join("src/fn.mjs"),
                        "export const add = (a, b) => a + b;\n",
                    )?;
                    let _ = commit_all(&wt, "fix")?;
                    let v = run_dir_node_tests(&wt, &["test/fn.test.mjs".into()], &bench_cfg)
                        .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                    let _ = safe_remove_owned_worktree(&repo, &wt_rec, true, 1_100);
                    store.execute_command(
                        &run_id,
                        Some("fin"),
                        next_ts(),
                        CoreCommand::FinishExecution {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            status: ExecutionStatus::Succeeded,
                            summary: "ok".into(),
                        },
                    )?;
                    store.execute_command(
                        &run_id,
                        Some("ver"),
                        next_ts(),
                        CoreCommand::RecordVerification {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            status: VerificationStatus::Passed,
                            exit_code: v.exit_code,
                            tests_run: v.tests_run,
                            tests_failed: v.tests_failed,
                            summary: "ok".into(),
                        },
                    )?;
                    let observed = head_commit(&repo)?;
                    store.execute_command(
                        &run_id,
                        Some("base"),
                        next_ts(),
                        CoreCommand::RecordBaselineCheck {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            observed_commit: observed,
                            clean: true,
                            reason: None,
                        },
                    )?;
                    let patch = tmp.path().join("p.patch");
                    match merge_branch_safely(&repo, &baseline, &branch, &patch, "soak merge")? {
                        MergeOutcome::Applied { merged_commit } => {
                            let pm =
                                run_dir_node_tests(&repo, &["test/fn.test.mjs".into()], &bench_cfg)
                                    .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                            store.execute_command(
                                &run_id,
                                Some("mrg"),
                                next_ts(),
                                CoreCommand::RecordMerge {
                                    task_id: "t1".into(),
                                    attempt_id: "att-1".into(),
                                    status: MergeStatus::Applied,
                                    merged_commit: Some(merged_commit),
                                    patch_path: None,
                                    diagnostic: None,
                                },
                            )?;
                            store.execute_command(
                                &run_id,
                                Some("pm"),
                                next_ts(),
                                CoreCommand::RecordPostMergeVerification {
                                    task_id: "t1".into(),
                                    attempt_id: "att-1".into(),
                                    status: VerificationStatus::Passed,
                                    exit_code: pm.exit_code,
                                    tests_run: pm.tests_run,
                                    tests_failed: pm.tests_failed,
                                    summary: "ok".into(),
                                },
                            )?;
                            store.execute_command(
                                &run_id,
                                Some("del"),
                                next_ts(),
                                CoreCommand::RecordDelivery {
                                    task_id: "t1".into(),
                                    attempt_id: "att-1".into(),
                                },
                            )?;
                            clean_delivered += 1;
                        }
                        other => {
                            err_msg = Some(format!("unexpected soak merge outcome: {other:?}"));
                        }
                    }
                    store.execute_command(
                        &run_id,
                        Some("set"),
                        next_ts(),
                        CoreCommand::SettleBudget {
                            reservation_id: "res-1".into(),
                            actual_amount: 15,
                            note: None,
                        },
                    )?;
                    SoakRoundKind::CleanDelivered
                }
            };

            store.save_checkpoint(&run_id, next_ts())?;
            store.checkpoint_wal()?;
            drop(store);
            kind
        };

        let wt_count = count_worktrees(&repo)?;
        if wt_count != 1 {
            dangling_worktree_violations += 1;
        }
        let stale_locks = count_stale_locks(&repo);
        if stale_locks > 0 {
            stale_lock_violations += 1;
        }

        let ro = SqliteStore::open_read_only(&db)?;
        let sqlite_integrity_ok = ro.integrity_check().is_ok();
        if !sqlite_integrity_ok {
            sqlite_integrity_failures += 1;
        }
        let replay = ro.replay_verify(&run_id)?;
        if !replay.ok {
            replay_failures += 1;
        }
        let reserved_remaining = replay.budgets.first().map_or(0, |b| b.reserved);
        let unknown_pending_remaining = replay
            .budgets
            .first()
            .map_or(0, |b| b.unknown_pending_count);
        if reserved_remaining > 0 || unknown_pending_remaining > 0 {
            frozen_balance_violations += 1;
        }

        round_reports.push(SoakRoundReport {
            round: r + 1,
            kind,
            injected_fault: fault_slot != 0,
            worktree_count_after: wt_count,
            stale_locks_found: stale_locks,
            residual_processes_found,
            process_probe_kind,
            reserved_remaining,
            unknown_pending_remaining,
            sqlite_integrity_ok,
            replay_ok: replay.ok,
            elapsed_ms: rt0.elapsed().as_millis() as u64,
            error: err_msg,
        });
    }

    let ok = dangling_worktree_violations == 0
        && stale_lock_violations == 0
        && residual_process_violations == 0
        && frozen_balance_violations == 0
        && sqlite_integrity_failures == 0
        && replay_failures == 0
        && round_reports.iter().all(|r| r.error.is_none());

    Ok(SoakReport {
        schema_version: 1,
        ok,
        rounds_requested: rounds,
        rounds_completed: round_reports.len(),
        inject_interrupts,
        clean_delivered,
        injected_fault_rounds,
        recovered_rounds,
        rolled_back_rounds,
        dangling_worktree_violations,
        stale_lock_violations,
        residual_process_violations,
        frozen_balance_violations,
        sqlite_integrity_failures,
        replay_failures,
        elapsed_ms: t_total.elapsed().as_millis() as u64,
        rounds: round_reports,
    })
}

struct SoakStallServer {
    addr: std::net::SocketAddr,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    held: Arc<Mutex<Vec<TcpStream>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl SoakStallServer {
    fn start() -> Result<Self, SoakError> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let held = Arc::new(Mutex::new(Vec::<TcpStream>::new()));
        let held_bg = Arc::clone(&held);
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    break;
                };
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                if read_http_request(&mut stream).is_some() {
                    hits_bg.fetch_add(1, Ordering::AcqRel);
                    held_bg.lock().unwrap().push(stream);
                }
            }
        });
        Ok(Self {
            addr,
            hits,
            stop,
            held,
            handle: Some(handle),
        })
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }
}

impl Drop for SoakStallServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.held.lock().unwrap().clear();
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[cfg(windows)]
fn is_pid_alive(pid: u32) -> bool {
    let Ok(out) = Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH", "/FO", "CSV"])
        .output()
    else {
        return false;
    };
    let needle = format!("\"{pid}\"");
    String::from_utf8_lossy(&out.stdout).contains(&needle)
}

#[cfg(unix)]
fn is_pid_alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn count_worktrees(repo_dir: &Path) -> Result<usize, SoakError> {
    let out = git(repo_dir, &["worktree", "list", "--porcelain"])?;
    Ok(out.lines().filter(|l| l.starts_with("worktree ")).count())
}

fn count_stale_locks(repo_dir: &Path) -> usize {
    let git_dir = repo_dir.join(".git");
    ["axon-merge.lock", "index.lock"]
        .iter()
        .filter(|name| git_dir.join(name).exists())
        .count()
}
