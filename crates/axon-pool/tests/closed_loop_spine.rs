//! Round 1 end-to-end tests for unified `axon-pool` ↔ `axon-store` ↔ `axon-core` spine,
//! dirty-tree worktree non-reuse, logical-task retry identity, and external reaper recovery.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command as ProcCommand;
use std::sync::atomic::AtomicBool;
use std::thread;

use axon_core::{BudgetUnitSpec, Command, ReservationStatus};
use axon_pool::{
    CostTier, DispatchBudgetSpec, DispatchRequest, EndpointConfig, IsolatedWorktree, PoolConfig,
    PoolError, PoolLedger, PoolPolicy, PoolScheduler, WORKTREE_OWNER_STAMP_FILE,
    reap_abandoned_writer_worktree, wall_now_ms,
};
use axon_store::SqliteStore;
use serde_json::{Value, json};
use tempfile::TempDir;

fn spawn_sequence_server(replies: Vec<(u16, Value)>) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://127.0.0.1:{}", addr.port());
    let handle = thread::spawn(move || {
        for (status, body) in replies {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut len = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut req_body = vec![0u8; len];
            let _ = reader.read_exact(&mut req_body);
            let payload = body.to_string();
            let reason = match status {
                200 => "OK",
                429 => "Too Many Requests",
                _ => "Internal Server Error",
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            );
        }
    });
    (url, handle)
}

fn make_endpoint(id: &str, url: &str, rank: i32) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        display_name: id.into(),
        enabled: true,
        family: "test".into(),
        base_url: url.into(),
        api_key_env: None,
        model: "mock-model".into(),
        allowed_models: vec![],
        cost_tier: CostTier::FreePool,
        capabilities: vec![],
        rank,
        max_concurrency: 2,
        timeout_ms: 5_000,
        allow_private_network: false,
        supports_tools: false,
        max_output_tokens: None,
        headers: Default::default(),
        ..Default::default()
    }
}

#[test]
fn loopback_dispatch_outcomes_reconcile_in_unified_store_and_pass_readonly_replay() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("unified_pool.db");

    // 1. success with known cost, 2. HTTP 500 failure, 3. empty receipt, 4. success with unknown cost
    let (url, server) = spawn_sequence_server(vec![
        (
            200,
            json!({
                "id": "r1",
                "model": "mock-model",
                "choices": [{"message": {"content": "hello world"}, "finish_reason": "stop"}],
                "usage": {
                    "prompt_tokens": 10,
                    "completion_tokens": 5,
                    "total_tokens": 15,
                    "cost_unit": "pool_logical_units",
                    "cost_amount": 4
                }
            }),
        ),
        (500, json!({"error": {"message": "boom"}})),
        (
            200,
            json!({
                "id": "r3",
                "model": "mock-model",
                "choices": [{"message": {"content": "   "}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 4, "completion_tokens": 0, "total_tokens": 4}
            }),
        ),
        (
            200,
            json!({
                "id": "r4",
                "model": "mock-model",
                "choices": [{"message": {"content": "no billing returned"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 8, "completion_tokens": 6, "total_tokens": 14}
            }),
        ),
    ]);

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            ..PoolPolicy::default()
        },
        endpoints: vec![make_endpoint("ep-a", &url, 0)],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&db_path).unwrap();
    let scheduler = PoolScheduler::new(cfg, ledger).unwrap();
    let cancel = AtomicBool::new(false);

    let secret_prompt_marker = "UNIQUE_PROMPT_BODY_NEVER_IN_SQLITE";
    let make_req = |rid: &str, run_id: &str| {
        let mut req = DispatchRequest::simple(secret_prompt_marker, CostTier::FreePool);
        req.request_id = rid.into();
        req.logical_task_id = Some("lt_spine_demo".into());
        req.budget = Some(DispatchBudgetSpec {
            run_id: run_id.into(),
            logical_task_id: "lt_spine_demo".into(),
            task_id: format!("task_{rid}"),
            budget_unit: "pool_logical_units".into(),
            is_real_currency: false,
            initial_budget: 100,
            reserve_amount: 10,
        });
        req
    };

    // Case 1: Known cost settled cleanly
    let r1 = scheduler
        .dispatch_openai(&make_req("req_ok_known", "run_ok_known"), &cancel)
        .unwrap();
    assert_eq!(r1.text, "hello world");
    assert_eq!(r1.run_id.as_deref(), Some("run_ok_known"));

    // Case 2: HTTP 500 transient failure -> holds unknown_pending conservatively
    let r2 = scheduler.dispatch_openai(&make_req("req_fail_500", "run_fail_500"), &cancel);
    assert!(matches!(
        r2,
        Err(PoolError::Http {
            status: Some(500),
            ..
        })
    ));

    // Clear cooldown and recreate scheduler (so in-memory breaker resets) to test cases 3 & 4
    let ledger = PoolLedger::open(&db_path).unwrap();
    ledger.record_slot_ok("ep-a", wall_now_ms()).unwrap();
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            ..PoolPolicy::default()
        },
        endpoints: vec![make_endpoint("ep-a", &url, 0)],
        ..PoolConfig::default()
    };
    let scheduler = PoolScheduler::new(cfg, ledger).unwrap();

    // Case 3: Empty receipt -> capability failure + unknown_pending
    let r3 = scheduler.dispatch_openai(&make_req("req_empty", "run_empty"), &cancel);
    assert!(matches!(r3, Err(PoolError::EmptyOutput { .. })));

    let ledger = PoolLedger::open(&db_path).unwrap();
    ledger.record_slot_ok("ep-a", wall_now_ms()).unwrap();
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            ..PoolPolicy::default()
        },
        endpoints: vec![make_endpoint("ep-a", &url, 0)],
        ..PoolConfig::default()
    };
    let scheduler = PoolScheduler::new(cfg, ledger).unwrap();

    // Case 4: Valid text without billing cost -> strictly unknown_pending (NEVER 0)
    let r4 = scheduler
        .dispatch_openai(&make_req("req_ok_unknown", "run_ok_unknown"), &cancel)
        .unwrap();
    assert_eq!(r4.text, "no billing returned");

    server.join().unwrap();

    // Verify zero prompt text persisted in SQLite bytes.
    let raw_bytes = std::fs::read(&db_path).unwrap();
    assert!(
        !raw_bytes
            .windows(secret_prompt_marker.len())
            .any(|w| w == secret_prompt_marker.as_bytes()),
        "prompt body must never be persisted to SQLite"
    );

    // Verify all 4 runs strictly read-only!
    let ro = SqliteStore::open_read_only(&db_path).unwrap();
    for run_id in [
        "run_ok_known",
        "run_fail_500",
        "run_empty",
        "run_ok_unknown",
    ] {
        let rv = ro.replay_verify(run_id).unwrap();
        assert!(rv.ok, "replay failed for {run_id}: {:?}", rv.mismatches);
        assert!(rv.conservation_ok);
    }

    let ok_known_budgets = ro.query_budget_rows("run_ok_known").unwrap();
    assert_eq!(ok_known_budgets[0].settled, 4);
    assert_eq!(ok_known_budgets[0].unknown_pending_count, 0);
    assert_eq!(ok_known_budgets[0].available, 96);

    let ok_unknown_budgets = ro.query_budget_rows("run_ok_unknown").unwrap();
    assert_eq!(ok_unknown_budgets[0].settled, 0);
    assert_eq!(ok_unknown_budgets[0].unknown_pending_count, 1);
    assert_eq!(ok_unknown_budgets[0].unknown_held, 10);
    assert_eq!(ok_unknown_budgets[0].available, 90);

    let rollup = ro.summarize_logical_task_cost("lt_spine_demo").unwrap();
    assert_eq!(rollup.total_attempts, 4);
    assert_eq!(rollup.completed_attempts, 2);
    assert_eq!(rollup.empty_receipts, 1);
    assert_eq!(rollup.capability_failures, 1);
    assert_eq!(rollup.transient_failures, 1);
    assert_eq!(
        rollup.known_cost_by_unit.get("pool_logical_units"),
        Some(&4)
    );
    assert_eq!(rollup.unknown_cost_attempts, 3);
    assert!(rollup.delivered_successfully);
}

fn init_repo(dir: &TempDir) -> std::path::PathBuf {
    let repo = dir.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let run = |args: &[&str]| {
        let status = ProcCommand::new("git")
            .current_dir(&repo)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    };
    run(&["init", "-b", "main"]);
    run(&["config", "user.name", "Axon Test"]);
    run(&["config", "user.email", "axon@example.invalid"]);
    std::fs::write(repo.join("a.rs"), "pub fn a() -> u32 { 1 }\n").unwrap();
    std::fs::write(repo.join("b.rs"), "pub fn b() -> u32 { 2 }\n").unwrap();
    run(&["add", "."]);
    run(&["commit", "-m", "init"]);
    repo
}

#[test]
fn writer_worktree_refuses_dirty_overlap_and_dirty_reuse_and_reaper_gates_release() {
    let dir = TempDir::new().unwrap();
    let repo = init_repo(&dir);
    let wt_base = dir.path().join("wts");
    let db_path = dir.path().join("reaper.db");

    // 1. Refuse dirty overlap on main repo.
    std::fs::write(repo.join("a.rs"), "dirty edit\n").unwrap();
    let overlap = IsolatedWorktree::create_for_owned(&repo, &wt_base, &["a.rs".into()]);
    assert!(overlap.is_err(), "expected dirty overlap refusal");
    std::fs::write(repo.join("a.rs"), "pub fn a() -> u32 { 1 }\n").unwrap();

    // 2. Retry preserves logical_task_id, allocates fresh distinct worktree, refuses dirty reuse.
    let wt1 = IsolatedWorktree::create_for_attempt(
        &repo,
        &wt_base,
        &["a.rs".into()],
        "lt_writer_1",
        "att_1",
        Some("run_w"),
        Some("res_w1"),
        Some("cli:acc1"),
        1_000,
    )
    .unwrap();
    wt1.assert_clean_fresh().unwrap();
    std::fs::write(wt1.worktree_path().join("a.rs"), "dirty attempt 1\n").unwrap();
    assert!(
        wt1.assert_clean_fresh().is_err(),
        "dirty worktree must not be reused"
    );

    let wt2 = IsolatedWorktree::create_for_attempt(
        &repo,
        &wt_base,
        &["a.rs".into()],
        "lt_writer_1",
        "att_2",
        Some("run_w"),
        Some("res_w2"),
        Some("cli:acc1"),
        2_000,
    )
    .unwrap();
    assert_ne!(wt1.worktree_path(), wt2.worktree_path());
    assert_eq!(wt1.stamp().unwrap().logical_task_id, "lt_writer_1");
    assert_eq!(wt2.stamp().unwrap().logical_task_id, "lt_writer_1");
    assert!(wt1.parent_dir().join(WORKTREE_OWNER_STAMP_FILE).is_file());
    wt2.assert_clean_fresh().unwrap();
    wt2.cleanup();

    // 3. External reaper recovers crashed pre-dispatch vs dispatched writer attempts.
    let mut store = SqliteStore::open(&db_path).unwrap();
    store
        .execute_command(
            "run_w",
            None,
            1_000,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "pool_logical_units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )
        .unwrap();
    store
        .execute_command(
            "run_w",
            None,
            1_010,
            Command::CreateTask {
                task_id: "tw1".into(),
                title: "writer task".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            "run_w",
            None,
            1_020,
            Command::ReserveBudget {
                reservation_id: "res_w1".into(),
                task_id: "tw1".into(),
                unit: "pool_logical_units".into(),
                amount: 15,
            },
        )
        .unwrap();
    store
        .enqueue_task("run_w", "tw1", 0, 2, None, 1_000)
        .unwrap();
    let _lease = store
        .claim_next_task("run_w", "dead-worker", 1_030, 500, 1)
        .unwrap()
        .unwrap();

    // Before lease expiry, reaper cleans worktree but defers slot/budget release!
    let outcome_early =
        reap_abandoned_writer_worktree(&mut store, wt1.parent_dir(), "run_w", "tw1", 1_200)
            .unwrap();
    assert!(outcome_early.worktree_removed);
    assert!(!outcome_early.slot_releasable);
    assert_eq!(outcome_early.budget_action, "deferred_lease_still_active");
    let events_early = store.load_events("run_w", 0).unwrap();
    let state_early = axon_core::replay_events(None, &events_early).unwrap();
    assert!(matches!(
        state_early.reservations["res_w1"].status,
        ReservationStatus::Active { amount: 15 }
    ));

    // After lease expiry, reaper reclaims lease and releases pre-dispatch reservation!
    let outcome_late =
        reap_abandoned_writer_worktree(&mut store, wt1.parent_dir(), "run_w", "tw1", 2_000)
            .unwrap();
    assert!(outcome_late.worktree_removed);
    assert!(outcome_late.slot_releasable);
    assert_eq!(outcome_late.budget_action, "released_pre_dispatch");

    let events = store.load_events("run_w", 0).unwrap();
    let state = axon_core::replay_events(None, &events).unwrap();
    assert!(matches!(
        state.reservations["res_w1"].status,
        ReservationStatus::Released { amount: 15 }
    ));

    // Dispatched crash MUST hold unknown_pending instead of releasing!
    let mut wt3 = IsolatedWorktree::create_for_attempt(
        &repo,
        &wt_base,
        &["b.rs".into()],
        "lt_writer_2",
        "att_3",
        Some("run_w"),
        Some("res_w3"),
        Some("cli:acc1"),
        2_100,
    )
    .unwrap();
    wt3.mark_dispatched(Some("cli:acc1")).unwrap();
    store
        .execute_command(
            "run_w",
            None,
            2_110,
            Command::CreateTask {
                task_id: "tw2".into(),
                title: "dispatched writer task".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            "run_w",
            None,
            2_120,
            Command::ReserveBudget {
                reservation_id: "res_w3".into(),
                task_id: "tw2".into(),
                unit: "pool_logical_units".into(),
                amount: 20,
            },
        )
        .unwrap();
    store
        .execute_command(
            "run_w",
            None,
            2_130,
            Command::DispatchAttempt {
                task_id: "tw2".into(),
                attempt_id: "att_3".into(),
                reservation_id: "res_w3".into(),
                baseline_commit: wt3.base_head().into(),
            },
        )
        .unwrap();
    store
        .enqueue_task("run_w", "tw2", 0, 2, None, 2_100)
        .unwrap();
    let lease2 = store
        .claim_next_task("run_w", "dead-worker-2", 2_130, 500, 1)
        .unwrap()
        .unwrap();
    let _ = store
        .mark_lease_dispatched(&lease2, Some("res_w3"), 2_140)
        .unwrap();
    let outcome_disp =
        reap_abandoned_writer_worktree(&mut store, wt3.parent_dir(), "run_w", "tw2", 3_000)
            .unwrap();
    assert!(outcome_disp.worktree_removed);
    assert!(outcome_disp.slot_releasable);
    assert_eq!(outcome_disp.budget_action, "marked_unknown_pending");
    let events2 = store.load_events("run_w", 0).unwrap();
    let state2 = axon_core::replay_events(None, &events2).unwrap();
    assert!(matches!(
        state2.reservations["res_w3"].status,
        ReservationStatus::UnknownPending { held: 20, .. }
    ));
}

#[test]
fn cli_readonly_and_writer_propagate_spine_context_and_pass_replay() {
    let dir = TempDir::new().unwrap();
    let repo = init_repo(&dir);
    let wt_base = dir.path().join("wts");
    std::fs::create_dir_all(&wt_base).unwrap();

    let script = dir.path().join("mock_cli_spine.mjs");
    std::fs::write(
        &script,
        r#"
import fs from 'node:fs';
import path from 'node:path';
const [action, account, model, workspace] = process.argv.slice(2);
if (action === 'report') {
  process.stdout.write(JSON.stringify({
    action: 'report', ok: true,
    accounts: [{ account: 'worker-a', ok: true, signedIn: true, remaining: { 'g': 0.9 }, models: ['gemini-4-neon-low'], budget: { state: 'normal' } }]
  }) + '\n');
  process.exit(0);
}
if (action === 'task') {
  process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'CLI_SPINE_RO_OK', truncated: false, elapsedMs: 12 }) + '\n');
  process.exit(0);
}
if (action === 'write') {
  fs.writeFileSync(path.join(workspace, 'a.rs'), 'pub fn a() -> i32 { 2 }\n');
  process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'CLI_SPINE_WR_OK', toolCalls: 1, elapsedMs: 18 }) + '\n');
  process.exit(0);
}
process.exit(1);
"#,
    )
    .unwrap();

    let cfg = PoolConfig {
        cli_accounts: vec![axon_pool::CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 1,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        cli_dispatch_script: Some(script.to_string_lossy().into_owned()),
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            allow_external_writer: true,
            ..PoolPolicy::default()
        },
        ..PoolConfig::default()
    };
    let db_path = dir.path().join("cli_spine.db");
    let ledger = PoolLedger::open(&db_path).unwrap();
    let driver = axon_pool::CliDriver::with_paths(axon_pool::resolve_node_exe(), Some(script));
    let scheduler = PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap();
    let cancel = AtomicBool::new(false);

    // 1. CLI readonly with frozen prefix + budget spec
    let mut ro_req = DispatchRequest::with_frozen_prefix(
        "stable frozen system prefix",
        "say hi",
        CostTier::FreePool,
    );
    ro_req.request_id = "req_cli_ro".into();
    ro_req.logical_task_id = Some("ltask_cli_ro".into());
    ro_req.budget = Some(DispatchBudgetSpec::logical_default("cli_ro"));
    let ro_receipt = scheduler.dispatch_readonly(&ro_req, &cancel).unwrap();
    assert_eq!(ro_receipt.text, "CLI_SPINE_RO_OK");
    assert_eq!(ro_receipt.run_id.as_deref(), Some("run_pool_cli_ro"));
    assert_eq!(ro_receipt.logical_task_id.as_deref(), Some("ltask_cli_ro"));
    assert_eq!(ro_receipt.attempt_id.as_deref(), Some("req_cli_ro"));
    assert_eq!(ro_receipt.reservation_id.as_deref(), Some("res_req_cli_ro"));
    assert!(ro_receipt.prefix_hash.is_some());
    assert!(ro_receipt.prefix_bytes > 0);
    assert!(ro_receipt.routing_snapshot_sha256.is_some());

    // 2. CLI writer with budget spec + worktree_ms
    let wr_budget = DispatchBudgetSpec::logical_default("cli_wr");
    let owned = vec!["a.rs".to_string()];
    let mut wt = IsolatedWorktree::create_for_attempt(
        &repo,
        &wt_base,
        &owned,
        &wr_budget.logical_task_id,
        "req_cli_wr",
        Some(&wr_budget.run_id),
        None,
        None,
        wall_now_ms(),
    )
    .unwrap();
    let _ = wt.set_stamp_task_id(&wr_budget.task_id);
    let _ = wt.mark_dispatched(None);
    let wr_receipt = scheduler
        .dispatch_cli_writer_with_context(
            "req_cli_wr",
            "update a.rs",
            wt.worktree_path(),
            None,
            None,
            Some(&wr_budget.logical_task_id),
            Some(&wr_budget),
            17,
            &cancel,
        )
        .unwrap();
    assert_eq!(wr_receipt.text, "CLI_SPINE_WR_OK");
    assert_eq!(wr_receipt.run_id.as_deref(), Some("run_pool_cli_wr"));
    assert_eq!(wr_receipt.logical_task_id.as_deref(), Some("ltask_cli_wr"));
    assert_eq!(wr_receipt.attempt_id.as_deref(), Some("req_cli_wr"));
    assert_eq!(wr_receipt.reservation_id.as_deref(), Some("res_req_cli_wr"));
    assert_eq!(wr_receipt.timings.worktree_ms, 17);
    wt.cleanup();

    drop(scheduler);

    // 3. Verify strict read-only replay & dispatch_log persistence
    let ro_store = SqliteStore::open_read_only(&db_path).unwrap();
    for run_id in ["run_pool_cli_ro", "run_pool_cli_wr"] {
        let rep = ro_store.replay_verify(run_id).unwrap();
        assert!(rep.ok, "replay mismatch for {run_id}");
        let events = ro_store.load_events(run_id, 0).unwrap();
        let state = axon_core::replay_events(None, &events).unwrap();
        let res = state.reservations.values().next().unwrap();
        assert!(
            matches!(
                res.status,
                ReservationStatus::UnknownPending { held: 10, .. }
            ),
            "expected UnknownPending on CLI billing for {run_id}, got {:?}",
            res.status
        );
    }
    let rows = ro_store
        .query_dispatch_logs_for_run("run_pool_cli_ro")
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].logical_task_id.as_deref(), Some("ltask_cli_ro"));
    assert_eq!(rows[0].attempt_id.as_deref(), Some("req_cli_ro"));
    assert_eq!(rows[0].reservation_id.as_deref(), Some("res_req_cli_ro"));
    assert!(rows[0].routing_snapshot_sha256.is_some());
    assert!(rows[0].prefix_hash.is_some());

    let wr_rows = ro_store
        .query_dispatch_logs_for_run("run_pool_cli_wr")
        .unwrap();
    assert_eq!(wr_rows.len(), 1);
    assert_eq!(wr_rows[0].timings.worktree_ms, 17);
    assert_eq!(wr_rows[0].reservation_id.as_deref(), Some("res_req_cli_wr"));
}

#[test]
fn pool_ledger_negative_results_redact_secrets_and_dedupe_by_baseline_patch() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("neg.db");
    let ledger = PoolLedger::open(&db_path).unwrap();
    let fake_key = ["sk-", "FAKE999999999999999999999999"].concat();
    let fake_gh = ["ghp_", "FAKE111122223333444455556666"].concat();
    let summary_raw = format!("patch failed with Authorization: Bearer {fake_key} and {fake_gh}");
    let sig_raw = format!("ERR token={fake_key}");
    let stage_raw = format!("verify:{fake_gh}");
    let class_raw = format!("cap:{fake_key}");
    let slot_raw = format!("slot:{fake_gh}");

    let row_id = ledger
        .record_negative_result(&axon_pool::NewNegativeResult {
            run_id: Some("run_neg_1"),
            logical_task_id: Some("lt_neg_1"),
            repo_baseline: "0123456789abcdef",
            patch_sha256: "fedcba9876543210",
            failure_stage: &stage_raw,
            failure_class: &class_raw,
            failure_signature: &sig_raw,
            summary: &summary_raw,
            slot_id: Some(&slot_raw),
            created_at_ms: 42_000,
        })
        .unwrap();
    assert!(row_id > 0);

    let hit = ledger
        .find_failed_patch("0123456789abcdef", "fedcba9876543210")
        .unwrap()
        .expect("recorded negative patch must be found");
    assert!(!hit.sanitized_summary.contains(fake_key.as_str()));
    assert!(!hit.sanitized_summary.contains(fake_gh.as_str()));
    assert!(!hit.failure_signature.contains(fake_key.as_str()));
    assert!(!hit.failure_stage.contains(fake_gh.as_str()));
    assert!(!hit.failure_class.contains(fake_key.as_str()));
    assert!(
        !hit.slot_id
            .as_deref()
            .unwrap_or("")
            .contains(fake_gh.as_str())
    );
    assert!(hit.sanitized_summary.contains("<REDACTED:"));

    assert!(
        ledger
            .find_failed_patch("other_baseline", "fedcba9876543210")
            .unwrap()
            .is_none()
    );
    let recent = ledger.recent_negative_results("lt_neg_1", 5).unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].id, row_id);
}
