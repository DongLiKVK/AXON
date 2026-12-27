//! Minimal deterministic regression tests targeting S1 mutation-kill survivors in `axon-pool`.

use std::path::PathBuf;

use axon_pool::host_guard::{HostResourceSnapshot, ResourceProfile};
use axon_pool::{CliDriver, PoolConfig, PoolLedger, PoolScheduler};

fn build_scheduler(max_global: usize, fast_lane_reserved: Option<usize>) -> PoolScheduler {
    let reserved_line = match fast_lane_reserved {
        Some(v) => format!("fast_lane_reserved_slots = {v}\n"),
        None => String::new(),
    };
    let raw = format!(
        r#"
schema_version = 1

[policy]
max_cost_tier = "free_pool"
max_global_concurrency = {max_global}
max_cli_concurrency = 2
host_guard_enabled = true

[mission]
{reserved_line}

[[endpoints]]
id = "ep-offline"
display_name = "Offline Dummy"
family = "deepseek"
base_url = "https://example.invalid/v1"
model = "dummy-model"
cost_tier = "free_pool"
max_concurrency = 4
"#
    );
    let cfg: PoolConfig = toml::from_str(&raw).expect("parse offline PoolConfig");
    cfg.validate().expect("validate offline PoolConfig");
    let ledger = PoolLedger::open_in_memory().expect("open in-memory ledger");
    let driver = CliDriver::with_paths(PathBuf::from("node"), None);
    PoolScheduler::with_cli_driver(cfg, ledger, driver).expect("create scheduler")
}

/// Kills `crates/axon-pool/src/scheduler.rs:87` (`max_g >= 4` -> `max_g > 4`).
#[test]
fn default_fast_lane_reserved_at_max_global_4_is_two() {
    let scheduler = build_scheduler(4, None);
    assert_eq!(scheduler.effective_fast_lane_reserved(), 2);
}

/// Kills `crates/axon-pool/src/scheduler.rs:98` (`.saturating_sub(1)` -> `.saturating_sub(0)`).
#[test]
fn explicit_fast_lane_reserved_is_clamped_below_max_global() {
    let scheduler = build_scheduler(4, Some(4));
    assert_eq!(scheduler.effective_fast_lane_reserved(), 3);
}

/// Kills `crates/axon-pool/src/scheduler.rs:335` (`if should_wake` -> `if !should_wake`).
#[test]
fn set_resource_profile_wakes_waiters_only_when_capacity_or_pressure_improves() {
    let scheduler = build_scheduler(4, None);
    scheduler.update_host_snapshot(HostResourceSnapshot {
        cpu_cores: 8,
        cpu_used_percent: Some(80),
        total_memory_mb: Some(16_384),
        free_memory_mb: Some(8_192),
        memory_used_percent: Some(50),
        sampled_at_ms: 1_000,
        source: "test".into(),
    });

    // Balanced (cpu_warn 82%, Normal) -> Light (cpu_max 75%, Paused): must NOT wake.
    let e0 = scheduler.slot_release_epoch();
    let _light = scheduler.set_resource_profile(ResourceProfile::Light);
    assert_eq!(scheduler.slot_release_epoch(), e0);

    // Light (Paused) -> Full (Normal, caps opened): MUST wake waiters.
    let _full = scheduler.set_resource_profile(ResourceProfile::Full);
    assert!(scheduler.slot_release_epoch() > e0);
}
