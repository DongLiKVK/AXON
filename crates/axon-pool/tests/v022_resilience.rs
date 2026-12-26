//! v0.2.2 regression tests for WP-1 (three-tier ResourceProfile + HTTP hot-switch)
//! and WP-3A (external write receipt loss reconciliation).

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use axon_pool::daemon::DEFAULT_INLINE_UTF16_LIMIT;
use axon_pool::{
    AdmissionCheck, CostTier, DaemonOptions, DispatchRequest, DispatchStart, EndpointConfig,
    HostGuard, HostGuardPolicy, HostPressureState, HostResourceSnapshot, PoolConfig, PoolError,
    PoolLedger, PoolScheduler, ResourceProfile, WriteReceiptVerdict, WriterDispatchRequest,
    is_receipt_loss_error, reconcile_lost_write_receipt, spawn_daemon, wall_now_ms,
};
use axon_store::{ManagedJobRecord, ManagedJobStatus, QueueStatus};
use serde_json::Value;
use tempfile::TempDir;

fn snap(cores: usize, cpu: u8, total_mb: u64, free_mb: u64, mem_pct: u8) -> HostResourceSnapshot {
    HostResourceSnapshot {
        cpu_cores: cores,
        cpu_used_percent: Some(cpu),
        total_memory_mb: Some(total_mb),
        free_memory_mb: Some(free_mb),
        memory_used_percent: Some(mem_pct),
        sampled_at_ms: 10_000,
        source: "test".into(),
    }
}

fn http_req(
    port: u16,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (u16, Value) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect daemon");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let payload = body.unwrap_or("");
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(req.as_bytes()).expect("write request");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read response");
    let (head, raw_body) = resp.split_once("\r\n\r\n").expect("split http response");
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .expect("http status");
    let json_val = serde_json::from_str(raw_body).expect("json body");
    (status, json_val)
}

#[test]
fn wp1_three_tier_resource_profile_admission_behavior_differs() {
    let base_snap = snap(16, 40, 32_768, 20_000, 39);
    let mut guard = HostGuard::new(HostGuardPolicy::default(), 32, 16, 8, base_snap.clone());

    let balanced = guard.status();
    assert_eq!(balanced.resource_profile, ResourceProfile::Balanced);
    assert_eq!(balanced.state, HostPressureState::Normal);
    assert_eq!(balanced.configured_global_slots, 32);
    assert_eq!(balanced.configured_writer_slots, 16);
    assert_eq!(balanced.configured_cli_slots, 8);
    assert!(balanced.allow_readonly_admission);
    assert!(balanced.allow_heavy_writer_admission);
    assert!(balanced.cost_tier_is_observational_only);

    // Light mode defers heavy writer/CLI admission while permitting lightweight readonly.
    let (light, _) = guard.set_resource_profile(ResourceProfile::Light);
    assert_eq!(light.resource_profile, ResourceProfile::Light);
    assert!(light.effective_global_concurrency >= 1);
    assert_eq!(light.effective_writer_concurrency, 0);
    assert_eq!(light.effective_cli_concurrency, 0);
    assert!(light.allow_readonly_admission);
    assert!(!light.allow_heavy_writer_admission);

    // Light mode keeps configured slot counts strictly separated from runnable concurrency.
    assert_eq!(light.configured_writer_slots, 16);
    assert_eq!(light.effective_writer_concurrency, 0);

    // Full mode allows max safe parallelism (>= Balanced when headroom exists) and wakes waiters.
    let (full, should_wake) = guard.set_resource_profile(ResourceProfile::Full);
    assert!(should_wake);
    assert_eq!(full.resource_profile, ResourceProfile::Full);
    assert!(full.allow_readonly_admission);
    assert!(full.allow_heavy_writer_admission);
    assert!(full.control_plane_reserved);
    assert!(full.effective_global_concurrency >= balanced.effective_global_concurrency);
    assert!(full.effective_writer_concurrency >= balanced.effective_writer_concurrency);

    // Full mode still enforces hard safety pause when RAM/CPU hit ceiling.
    let (paused, _) = guard.update(snap(16, 99, 32_768, 256, 99));
    assert_eq!(paused.state, HostPressureState::Paused);
    assert_eq!(paused.effective_global_concurrency, 0);
    assert_eq!(paused.effective_writer_concurrency, 0);
    assert!(!paused.allow_readonly_admission);
    assert!(!paused.allow_heavy_writer_admission);
}

#[test]
fn wp1_scheduler_and_http_api_hot_switch_resource_profile() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("ledger.sqlite");
    let cfg_path = tmp.path().join("pool.toml");
    let mut cfg = PoolConfig::default();
    cfg.policy.max_global_concurrency = 12;
    cfg.policy.max_writer_concurrency = Some(6);
    cfg.policy.host_guard_enabled = false;
    cfg.endpoints.push(EndpointConfig {
        id: "ep-test".into(),
        display_name: "ep".into(),
        enabled: true,
        family: "openai".into(),
        base_url: "http://127.0.0.1:9999/v1".into(),
        api_key_env: None,
        model: "m".into(),
        cost_tier: CostTier::FreePool,
        max_concurrency: 4,
        timeout_ms: 5_000,
        allow_private_network: true,
        supports_tools: true,
        headers: BTreeMap::new(),
        ..Default::default()
    });
    let ledger = PoolLedger::open(&db).unwrap();
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());

    // Direct scheduler admission check: Light blocks writer, permits readonly.
    scheduler.set_resource_profile(ResourceProfile::Light);
    let wr_req =
        WriterDispatchRequest::simple("wr-1", "edit", vec!["a.rs".into()], CostTier::FreePool);
    let ro_req = DispatchRequest::simple("read", CostTier::FreePool);
    assert_eq!(
        scheduler
            .try_reserve_writer_permit(&wr_req, wall_now_ms())
            .unwrap_err(),
        AdmissionCheck::BusyWaitable
    );
    assert!(
        scheduler
            .try_reserve_readonly_permit(&ro_req, wall_now_ms())
            .is_ok()
    );

    let daemon = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wt"),
            config_path: cfg_path,
            db_path: db,
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
            mcp_token: None,
        },
        Arc::clone(&scheduler),
    )
    .unwrap();

    // Unauthenticated GET succeeds.
    let (status, body) = http_req(daemon.port(), "GET", "/api/resource-profile", None, None);
    assert_eq!(status, 200);
    assert_eq!(body["profile"], "light");
    assert_eq!(body["admission"]["heavyWriter"], false);
    assert_eq!(body["admission"]["readonly"], true);
    assert_eq!(body["admission"]["costTierObservationalOnly"], true);

    // Unauthenticated POST rejected.
    let (unauth, _) = http_req(
        daemon.port(),
        "POST",
        "/api/resource-profile",
        None,
        Some(r#"{"profile":"full"}"#),
    );
    assert_eq!(unauth, 401);

    // Invalid profile rejected.
    let (bad, _) = http_req(
        daemon.port(),
        "POST",
        "/api/resource-profile",
        Some(daemon.control_token()),
        Some(r#"{"profile":"turbo_max"}"#),
    );
    assert_eq!(bad, 400);

    // Authenticated POST hot-switches to Full and opens writer admission.
    let (ok, switched) = http_req(
        daemon.port(),
        "POST",
        "/api/resource-profile",
        Some(daemon.control_token()),
        Some(r#"{"profile":"full"}"#),
    );
    assert_eq!(ok, 200);
    assert_eq!(switched["previousProfile"], "light");
    assert_eq!(switched["profile"], "full");
    assert_eq!(switched["admission"]["heavyWriter"], true);
    assert!(
        scheduler
            .try_reserve_writer_permit(&wr_req, wall_now_ms())
            .is_ok()
    );

    daemon.stop();
}

fn init_git_repo(dir: &Path) -> String {
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    git(&["init", "-b", "main"]);
    git(&["config", "user.name", "AXON Test"]);
    git(&["config", "user.email", "t@example.invalid"]);
    fs::write(dir.join("a.txt"), "base\n").unwrap();
    git(&["add", "-A"]);
    git(&["commit", "-m", "init"]);
    git(&["rev-parse", "HEAD"])
}

#[test]
fn wp3a_write_receipt_loss_invalidates_lease_and_never_blind_retries_indeterminate() {
    assert!(is_receipt_loss_error(&PoolError::Timeout, false, false));
    assert!(is_receipt_loss_error(
        &PoolError::Http {
            status: None,
            message: "reset".into()
        },
        false,
        false
    ));
    assert!(!is_receipt_loss_error(
        &PoolError::InvalidRequest("bad".into()),
        false,
        false
    ));

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    let base_head = init_git_repo(&repo);
    let mut ledger = PoolLedger::open_in_memory().unwrap();

    // Seed an active lease in task_queue + worker_leases.
    let store = ledger.store_mut();
    store
        .execute_command(
            "run-1",
            Some("init-run-1"),
            900,
            axon_core::Command::InitializeRun {
                budgets: vec![axon_core::BudgetUnitSpec {
                    unit: "offline_units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )
        .unwrap();
    store
        .enqueue_task("run-1", "task-1", 0, 3, None, 1_000)
        .unwrap();
    let lease = store
        .claim_next_task("run-1", "worker-1", 1_000, 30_000, 4)
        .unwrap()
        .unwrap();
    let orig_epoch = lease.fencing_epoch;

    // 1. Clean worktree & unsubmitted -> ConfirmedNotApplied (retry allowed), lease invalidated.
    let r1 = reconcile_lost_write_receipt(
        &mut ledger,
        &repo,
        &base_head,
        "job-clean",
        "op-clean",
        Some("run-1"),
        Some("task-1"),
        false,
        false,
        2_000,
    );
    assert_eq!(r1.verdict, WriteReceiptVerdict::ConfirmedNotApplied);
    assert!(r1.retry_allowed);
    assert!(!r1.needs_verification);
    assert_eq!(r1.invalidated_lease_epoch, Some(orig_epoch + 1));

    // 2. Dirty worktree -> Indeterminate (blind retry forbidden).
    fs::write(repo.join("a.txt"), "maybe-partial\n").unwrap();
    let r2 = reconcile_lost_write_receipt(
        &mut ledger,
        &repo,
        &base_head,
        "job-dirty",
        "op-dirty",
        Some("run-1"),
        Some("task-1"),
        true,
        true,
        3_000,
    );
    assert_eq!(r2.verdict, WriteReceiptVerdict::Indeterminate);
    assert!(!r2.retry_allowed);
    assert!(r2.needs_verification);
    assert_eq!(r2.worktree_dirty, Some(true));

    // 3. Operation already completed in ledger -> AlreadyCommitted (skip duplicate retry).
    ledger
        .record_start(&DispatchStart::minimal(
            "op-done",
            "openai_tool_writer",
            "ep-1",
            "openai",
            "m",
            "free_pool",
            3_500,
        ))
        .unwrap();
    ledger
        .record_finish(&axon_pool::DispatchFinish::minimal(
            "op-done",
            "completed",
            10,
            3_600,
        ))
        .unwrap();
    let r3 = reconcile_lost_write_receipt(
        &mut ledger,
        &repo,
        &base_head,
        "job-done",
        "op-done",
        None,
        None,
        true,
        true,
        4_000,
    );
    assert_eq!(r3.verdict, WriteReceiptVerdict::AlreadyCommitted);
    assert!(!r3.retry_allowed);
    assert!(r3.ledger_completed);
}

#[test]
fn wp2_startup_reconciliation_never_requeues_user_cancelled_tasks() {
    let mut ledger = PoolLedger::open_in_memory().unwrap();
    let store = ledger.store_mut();
    store
        .execute_command(
            "run-cancel",
            Some("init-run-cancel"),
            900,
            axon_core::Command::InitializeRun {
                budgets: vec![axon_core::BudgetUnitSpec {
                    unit: "offline_units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )
        .unwrap();
    store
        .register_managed_job(&ManagedJobRecord {
            run_id: "run-cancel".into(),
            pid: 999_999,
            process_create_time: 12_345,
            job_object_name: None,
            workspace_id: "ws-1".into(),
            status: ManagedJobStatus::Running,
            stop_reason: None,
            created_at_ms: 1_000,
            updated_at_ms: 1_000,
        })
        .unwrap();
    store
        .enqueue_task("run-cancel", "t-cancelled", 1, 3, None, 1_000)
        .unwrap();
    let _lease = store
        .claim_next_task("run-cancel", "w-1", 1_000, 100, 4)
        .unwrap()
        .unwrap();
    store
        .mark_task_user_cancelled("run-cancel", "t-cancelled", Some("user stopped"), 1_050)
        .unwrap();
    // Re-open expired lease simulation on another task that is NOT user_cancelled.
    store
        .enqueue_task("run-cancel", "t-normal", 0, 3, None, 1_000)
        .unwrap();
    let _lease2 = store
        .claim_next_task("run-cancel", "w-2", 1_000, 100, 4)
        .unwrap()
        .unwrap();

    let report = axon_pool::daemon::reconcile_managed_jobs_on_startup(&mut ledger, 5_000);
    assert_eq!(report.checked_managed_jobs, 1);
    assert!(
        report
            .marked_exited_runs
            .contains(&"run-cancel".to_string())
    );

    // Verify t-cancelled stayed user_cancelled and CANNOT be claimed again.
    let job = ledger
        .store()
        .get_managed_job("run-cancel")
        .unwrap()
        .unwrap();
    assert_eq!(job.status, ManagedJobStatus::Exited);
    let claimed = ledger
        .store_mut()
        .claim_next_task("run-cancel", "w-3", 5_100, 10_000, 4)
        .unwrap()
        .unwrap();
    assert_eq!(claimed.task_id, "t-normal");
    let none_left = ledger
        .store_mut()
        .claim_next_task("run-cancel", "w-4", 5_100, 10_000, 4)
        .unwrap();
    assert!(none_left.is_none());
    let _ = QueueStatus::UserCancelled;
}
