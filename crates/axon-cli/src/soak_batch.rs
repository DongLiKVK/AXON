//! Same-batch end-to-end comparison (`bench -> context -> route -> swarm -> replay`) and mock HTTP helpers.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use axon_bench::{BenchConfig, BenchTask, check_single_task};
use axon_context::{MultiFileTargetSpec, RepoIndex, run_multi_file_comparison};
use axon_core::{DeliveryStatus, MergeStatus};
use axon_router::RoutingStrategy;
use axon_store::SqliteStore;
use axon_swarm::{DagTaskSpec, DagWorkerStatus, WorkerSpec, run_swarm_dag};
use tempfile::TempDir;

use crate::git_ops::{commit_all, init_temp_git_repo};
use crate::route_cmd::{RouteRunOptions, run_routed_pipeline};

use super::{
    SoakError, StrategyBatchComparison, StrategyTaskOutcome, UnifiedBatchComparison,
    UnifiedBatchScopeDisclosure, UnifiedBatchStageSummary,
};

const ADD_STARTER: &str = "export function add(a, b) { return a - b; }\n";
const ADD_REF: &str = "export function add(a, b) { return a + b; }\n";
const ADD_WRONG: &str = "export function add(a, b) { return a * b; }\n";
const ADD_TEST: &str = "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { add } from '../src/calc_add.mjs';\ntest('add', () => { assert.equal(add(2, 3), 5); assert.equal(add(-1, 4), 3); });\n";

const MUL_STARTER: &str = "export function mul(a, b) { return a + b; }\n";
const MUL_REF: &str = "export function mul(a, b) { return a * b; }\n";
const MUL_TEST: &str = "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { mul } from '../src/calc_mul.mjs';\ntest('mul', () => { assert.equal(mul(3, 4), 12); assert.equal(mul(-2, 5), -10); });\n";

pub(super) fn read_http_request(stream: &mut TcpStream) -> Option<Vec<u8>> {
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
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

fn handle_mock_request(
    stream: &mut TcpStream,
    req_count: &AtomicUsize,
    fixed_add: &str,
    wrong_add: &str,
    fixed_mul: &str,
) {
    let Some(body_bytes) = read_http_request(stream) else {
        return;
    };
    let parsed: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap_or_default();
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
                handle_mock_request(&mut stream, &req_count, fixed_add, wrong_add, fixed_mul);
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

fn build_bloat_src() -> String {
    let mut bloat_src = String::from("// Unrelated module for same-batch context pruning.\n");
    for i in 0..30 {
        bloat_src.push_str(&format!(
            "export function unrelatedBatchHelper{i}(x) {{ return x * {} + {}; }}\n",
            i + 2,
            i * 3
        ));
    }
    bloat_src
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

fn run_bench_stage(bench_cfg: &BenchConfig) -> (usize, UnifiedBatchStageSummary) {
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
            baseline_timestamp_ms: None,
            baseline_commit: None,
            future_commits: Vec::new(),
            experience_entries: Vec::new(),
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
            baseline_timestamp_ms: None,
            baseline_commit: None,
            future_commits: Vec::new(),
            experience_entries: Vec::new(),
        },
    ];
    let mut verified = 0usize;
    for task in &bench_tasks {
        let res = check_single_task(task, bench_cfg);
        if res.ok && res.starter_failed_as_expected && res.ref_passed {
            verified += 1;
        }
    }
    let stage = UnifiedBatchStageSummary {
        stage: "bench".into(),
        ok: verified == 2,
        detail: format!("verified={verified}/2"),
    };
    (verified, stage)
}

fn run_context_stage(
    bloat_src: &str,
    bench_cfg: &BenchConfig,
) -> Result<(f64, UnifiedBatchStageSummary), SoakError> {
    let ctx_files = BTreeMap::from([
        ("src/calc_add.mjs".into(), ADD_REF.into()),
        ("src/calc_mul.mjs".into(), MUL_REF.into()),
        ("src/unused_bloat.mjs".into(), bloat_src.to_string()),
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
        bench_cfg,
    )?;
    let reduction_pct = if ctx.total_full_bytes > 0 {
        ((ctx.total_full_bytes.saturating_sub(ctx.total_pruned_bytes)) as f64
            / ctx.total_full_bytes as f64)
            * 100.0
    } else {
        0.0
    };
    let ok = ctx.ok && ctx.total_pruned_bytes < ctx.total_full_bytes;
    let stage = UnifiedBatchStageSummary {
        stage: "context".into(),
        ok,
        detail: format!(
            "full_bytes={} pruned_bytes={} reduction_pct={reduction_pct:.1}",
            ctx.total_full_bytes, ctx.total_pruned_bytes
        ),
    };
    Ok((reduction_pct, stage))
}

struct StrategyBatchCtx<'a> {
    server_url: &'a str,
    eff_budget: u64,
    concurrency: usize,
    route_tasks: &'a [(&'a str, &'a Path)],
}

struct RouteStageOut {
    batch_input_sha256: String,
    single_cmp: StrategyBatchComparison,
    esc_cmp: StrategyBatchComparison,
    single_db: PathBuf,
    single_run_ids: Vec<String>,
    esc_db: PathBuf,
    esc_run_ids: Vec<String>,
    stage: UnifiedBatchStageSummary,
}

fn build_route_task_spec(
    task_id: &str,
    title: &str,
    prompt: &str,
    eff_budget: u64,
) -> serde_json::Value {
    serde_json::json!({
        "schemaVersion": 1,
        "taskId": task_id,
        "title": title,
        "prompt": prompt,
        "testFiles": [format!("test/{task_id}.test.mjs")],
        "allowFiles": [format!("src/{task_id}.mjs")],
        "budgetUnit": "offline_logical_units",
        "initialBudget": eff_budget,
        "reservePerAttempt": 20,
        "maxAttempts": 3,
        "model": "strong"
    })
}

fn run_strategy_batch(
    ctx: &StrategyBatchCtx<'_>,
    strategy: RoutingStrategy,
    repo_dir: &Path,
    db_path: &Path,
) -> Result<(StrategyBatchComparison, Vec<String>), SoakError> {
    let mut remaining = ctx.eff_budget;
    let mut total_settled = 0u64;
    let mut total_attempts = 0usize;
    let mut delivered_count = 0usize;
    let mut task_outcomes = Vec::with_capacity(ctx.route_tasks.len());
    let mut run_ids = Vec::with_capacity(ctx.route_tasks.len());
    let label = strategy.label();
    for (tid, tpath) in ctx.route_tasks {
        let budget_before = remaining;
        let rep = run_routed_pipeline(&RouteRunOptions {
            strategy: strategy.clone(),
            task_path: (*tpath).to_path_buf(),
            repo_dir: repo_dir.to_path_buf(),
            db_path: db_path.to_path_buf(),
            provider_url: ctx.server_url.to_string(),
            budget: budget_before,
            reserve_per_attempt: Some(20),
            timeout_ms: 15_000,
            max_concurrency: ctx.concurrency.max(1),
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
            initial_budget: ctx.eff_budget,
            remaining_budget: remaining,
            total_settled,
            total_attempts,
            delivered_count,
            tasks: task_outcomes,
        },
        run_ids,
    ))
}

fn run_route_stage(
    tmp_dir: &Path,
    bloat_src: &str,
    eff_budget: u64,
    concurrency: usize,
) -> Result<RouteStageOut, SoakError> {
    let add_spec = build_route_task_spec(
        "calc_add",
        "Fix add",
        "Task calc_add: Return a + b",
        eff_budget,
    );
    let mul_spec = build_route_task_spec(
        "calc_mul",
        "Fix mul",
        "Task calc_mul: Return a * b",
        eff_budget,
    );
    let batch_input_sha256 = axon_core::sha256_hex(
        serde_json::json!({
            "calc_add": add_spec,
            "calc_mul": mul_spec,
            "unused_bloat": bloat_src,
        })
        .to_string()
        .as_bytes(),
    );
    let add_path = tmp_dir.join("calc_add_task.json");
    let mul_path = tmp_dir.join("calc_mul_task.json");
    fs::write(
        &add_path,
        serde_json::to_string_pretty(&add_spec)
            .map_err(|e| SoakError::InvalidParam(e.to_string()))?,
    )?;
    fs::write(
        &mul_path,
        serde_json::to_string_pretty(&mul_spec)
            .map_err(|e| SoakError::InvalidParam(e.to_string()))?,
    )?;
    let route_tasks = [
        ("calc_add", add_path.as_path()),
        ("calc_mul", mul_path.as_path()),
    ];
    let single_repo = tmp_dir.join("route-single-repo");
    let single_db = tmp_dir.join("route-single.db");
    let esc_repo = tmp_dir.join("route-esc-repo");
    let esc_db = tmp_dir.join("route-escalate.db");
    init_same_batch_repo(
        &single_repo,
        ADD_STARTER,
        MUL_STARTER,
        bloat_src,
        ADD_TEST,
        MUL_TEST,
    )?;
    init_same_batch_repo(
        &esc_repo,
        ADD_STARTER,
        MUL_STARTER,
        bloat_src,
        ADD_TEST,
        MUL_TEST,
    )?;
    let server = CompareMockServer::start(ADD_REF, ADD_WRONG, MUL_REF)?;
    let server_url = server.url();
    let batch_ctx = StrategyBatchCtx {
        server_url: &server_url,
        eff_budget,
        concurrency,
        route_tasks: &route_tasks,
    };
    let (single_cmp, single_run_ids) = run_strategy_batch(
        &batch_ctx,
        RoutingStrategy::SingleModel {
            model: "strong".into(),
        },
        &single_repo,
        &single_db,
    )?;
    let (esc_cmp, esc_run_ids) = run_strategy_batch(
        &batch_ctx,
        RoutingStrategy::LowCostEscalate {
            tiers: vec!["cheap".into(), "strong".into()],
        },
        &esc_repo,
        &esc_db,
    )?;
    drop(server);
    let route_ok = single_cmp.delivered_count == 2
        && esc_cmp.delivered_count == 2
        && single_cmp.total_settled <= eff_budget
        && esc_cmp.total_settled <= eff_budget
        && esc_cmp.total_attempts == 3;
    let stage = UnifiedBatchStageSummary {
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
    };
    Ok(RouteStageOut {
        batch_input_sha256,
        single_cmp,
        esc_cmp,
        single_db,
        single_run_ids,
        esc_db,
        esc_run_ids,
        stage,
    })
}

struct SwarmStageOut {
    swarm_db: PathBuf,
    run_id: String,
    delivered_workers: usize,
    settled_budget: u64,
    comparison: StrategyBatchComparison,
    stage: UnifiedBatchStageSummary,
}

fn run_swarm_stage(
    tmp_dir: &Path,
    bloat_src: &str,
    eff_budget: u64,
) -> Result<SwarmStageOut, SoakError> {
    let swarm_repo = tmp_dir.join("swarm-repo");
    let swarm_patches = tmp_dir.join("swarm-patches");
    let swarm_db = tmp_dir.join("swarm.db");
    init_same_batch_repo(
        &swarm_repo,
        ADD_STARTER,
        MUL_STARTER,
        bloat_src,
        ADD_TEST,
        MUL_TEST,
    )?;
    let workers = vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "calc_add".into(),
                title: "Fix add".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/calc_add.mjs".into()]),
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
                owned_files: BTreeSet::from(["src/calc_mul.mjs".into()]),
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
    let outcomes: Vec<StrategyTaskOutcome> = swarm_rep
        .waves
        .iter()
        .flat_map(|w| w.workers.iter())
        .map(|w| {
            let delivered = w.status == DagWorkerStatus::Delivered;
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
    let delivered_workers = outcomes.iter().filter(|w| w.delivered).count();
    let comparison = StrategyBatchComparison {
        strategy: "swarm_dag".into(),
        initial_budget: eff_budget,
        remaining_budget: eff_budget.saturating_sub(swarm_rep.settled_budget),
        total_settled: swarm_rep.settled_budget,
        total_attempts: outcomes.iter().map(|t| t.attempts).sum(),
        delivered_count: delivered_workers,
        tasks: outcomes,
    };
    let ok = swarm_rep.ok
        && swarm_rep.replay_ok
        && delivered_workers == 2
        && swarm_rep.settled_budget <= eff_budget;
    let stage = UnifiedBatchStageSummary {
        stage: "swarm".into(),
        ok,
        detail: format!(
            "delivered_workers={delivered_workers}/2 settled_budget={}",
            swarm_rep.settled_budget
        ),
    };
    Ok(SwarmStageOut {
        swarm_db,
        run_id: swarm_rep.run_id,
        delivered_workers,
        settled_budget: swarm_rep.settled_budget,
        comparison,
        stage,
    })
}

struct ReplayStageOut {
    dbs_verified: usize,
    runs_verified: usize,
    all_byte_identical: bool,
    stage: UnifiedBatchStageSummary,
}

fn run_replay_stage(targets: &[(PathBuf, Vec<String>)]) -> Result<ReplayStageOut, SoakError> {
    let mut dbs_verified = 0usize;
    let mut runs_verified = 0usize;
    let mut all_byte_identical = true;
    for (db_path, run_ids) in targets {
        let before = fs::read(db_path)?;
        let ro = SqliteStore::open_read_only(db_path)?;
        let mut db_runs_ok = !run_ids.is_empty();
        for run_id in run_ids {
            let rv = ro.replay_verify(run_id)?;
            if rv.ok && rv.states_match && rv.db_tables_match {
                runs_verified += 1;
            } else {
                db_runs_ok = false;
            }
        }
        drop(ro);
        let after = fs::read(db_path)?;
        let same_bytes = before == after;
        if !same_bytes {
            all_byte_identical = false;
        }
        if same_bytes && db_runs_ok {
            dbs_verified += 1;
        }
    }
    let stage = UnifiedBatchStageSummary {
        stage: "replay".into(),
        ok: dbs_verified == 3 && all_byte_identical,
        detail: format!(
            "dbs_verified={dbs_verified}/3 runs_verified={runs_verified} byte_identical={all_byte_identical}"
        ),
    };
    Ok(ReplayStageOut {
        dbs_verified,
        runs_verified,
        all_byte_identical,
        stage,
    })
}

pub(super) fn run_same_batch_end_to_end(
    seed: u64,
    budget: u64,
    concurrency: usize,
) -> Result<UnifiedBatchComparison, SoakError> {
    let bloat_src = build_bloat_src();
    let bench_cfg = BenchConfig {
        concurrency: concurrency.max(1),
        timeout_ms: 15_000,
        ..BenchConfig::default()
    };
    let (bench_tasks_verified, bench_stage) = run_bench_stage(&bench_cfg);
    let (context_byte_reduction_pct, context_stage) = run_context_stage(&bloat_src, &bench_cfg)?;
    let tmp = TempDir::new()?;
    let route = run_route_stage(tmp.path(), &bloat_src, budget, concurrency)?;
    let swarm = run_swarm_stage(tmp.path(), &bloat_src, budget)?;
    let replay_targets = vec![
        (route.single_db, route.single_run_ids),
        (route.esc_db, route.esc_run_ids),
        (swarm.swarm_db, vec![swarm.run_id]),
    ];
    let replay = run_replay_stage(&replay_targets)?;

    let ok =
        bench_stage.ok && context_stage.ok && route.stage.ok && swarm.stage.ok && replay.stage.ok;
    let stages = vec![
        bench_stage,
        context_stage,
        route.stage,
        swarm.stage,
        replay.stage,
    ];
    Ok(UnifiedBatchComparison {
        ok,
        batch_id: format!("same_batch_s{seed}_b{budget}_c{concurrency}"),
        requested_budget: budget,
        effective_budget: budget,
        batch_input_sha256: route.batch_input_sha256,
        task_ids: vec!["calc_add".into(), "calc_mul".into()],
        bench_tasks_verified,
        context_byte_reduction_pct,
        route_single_settled: route.single_cmp.total_settled,
        route_escalate_settled: route.esc_cmp.total_settled,
        route_escalate_attempts: route.esc_cmp.total_attempts,
        swarm_delivered_workers: swarm.delivered_workers,
        swarm_settled_budget: swarm.settled_budget,
        replay_dbs_verified: replay.dbs_verified,
        replay_runs_verified: replay.runs_verified,
        replay_all_byte_identical: replay.all_byte_identical,
        strategy_comparisons: vec![route.single_cmp, route.esc_cmp, swarm.comparison],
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
