//! Offline integration tests for per-window CLI quota propagation and dashboard rendering.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use axon_pool::dashboard::render_dashboard_html;
use axon_pool::{
    CliAccountConfig, CliDriver, CliSlotStatus, PoolConfig, PoolLedger, PoolScheduler,
    resolve_node_exe, wall_now_ms,
};
use serde_json::Value;
use tempfile::TempDir;

fn write_mock_quota_dispatch_script(dir: &Path) -> PathBuf {
    let script = dir.join("mock_quota_dispatch.mjs");
    let body = r#"
const [action] = process.argv.slice(2);
if (action === 'report') {
  const accounts = [
    {
      account: 'worker-quota',
      ok: true,
      signedIn: true,
      remaining: { 'gemini-5h': 0.42, 'gemini-weekly': 0.88 },
      resetAt: {
        'gemini-5h': '2026-12-25T05:00:00Z',
        'gemini-weekly': '2026-12-30T00:00:00Z'
      },
      models: ['gemini-4-neon-low', 'gemini-4-neon-medium'],
      budget: { state: 'normal' }
    }
  ];
  process.stdout.write(JSON.stringify({ action: 'report', ok: true, accounts }) + '\n');
  process.exit(0);
}
process.stdout.write(JSON.stringify({ ok: false, error: 'UNSUPPORTED_ACTION', submitted: false }) + '\n');
process.exit(1);
"#;
    fs::write(&script, body).unwrap();
    script
}

#[test]
fn scheduler_status_exposes_cli_remaining_and_reset_at() {
    let tmp = TempDir::new().unwrap();
    let script = write_mock_quota_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        cli_accounts: vec![CliAccountConfig {
            account: "worker-quota".into(),
            display_name: "Worker Quota".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap();

    scheduler
        .probe_cli_if_needed(true, &AtomicBool::new(false))
        .unwrap();
    let report = scheduler.status(wall_now_ms()).unwrap();
    assert_eq!(report.cli_accounts.len(), 1);
    let slot = &report.cli_accounts[0];
    assert_eq!(slot.remaining.get("gemini-5h").copied(), Some(0.42));
    assert_eq!(slot.remaining.get("gemini-weekly").copied(), Some(0.88));
    assert_eq!(
        slot.reset_at.get("gemini-5h").map(String::as_str),
        Some("2026-12-25T05:00:00Z")
    );
    assert_eq!(
        slot.reset_at.get("gemini-weekly").map(String::as_str),
        Some("2026-12-30T00:00:00Z")
    );
    assert_eq!(slot.min_remaining, Some(0.42));

    let val: Value = serde_json::to_value(slot).unwrap();
    assert_eq!(val["remaining"]["gemini-5h"].as_f64(), Some(0.42));
    assert_eq!(val["remaining"]["gemini-weekly"].as_f64(), Some(0.88));
    assert_eq!(
        val["resetAt"]["gemini-5h"].as_str(),
        Some("2026-12-25T05:00:00Z")
    );
    assert_eq!(
        val["resetAt"]["gemini-weekly"].as_str(),
        Some("2026-12-30T00:00:00Z")
    );
}

#[test]
fn empty_cli_slot_status_omits_remaining_and_reset_at() {
    let empty = CliSlotStatus {
        account: "empty-acc".into(),
        display_name: "Empty".into(),
        enabled: true,
        model: "gemini-4-neon-low".into(),
        isolation: "worktree".into(),
        driver_state: "unprobed",
        writer_capable: true,
        in_flight: 0,
        max_concurrency: 1,
        budget_state: None,
        min_remaining: None,
        remaining: BTreeMap::new(),
        reset_at: BTreeMap::new(),
        models_count: 0,
        last_error: None,
        max_output_tokens: None,
        profile: None,
    };
    let val = serde_json::to_value(&empty).unwrap();
    let obj = val.as_object().unwrap();
    assert!(!obj.contains_key("remaining"));
    assert!(!obj.contains_key("resetAt"));
}

#[test]
fn dashboard_html_includes_per_window_quota_ui_and_zero_external_urls() {
    let html = render_dashboard_html(41820, "quota-test-token");
    assert!(html.contains("5h 额度"));
    assert!(html.contains("周额度"));
    assert!(html.contains("resetAt"));
    assert!(!html.contains("http://"));
    assert!(!html.contains("https://"));
    assert!(!html.contains("//cdn"));
}
