//! Integration test exercising the compiled `axon-monty-runner` self-spawning subprocess pool.

#![cfg(feature = "monty-experimental")]

use std::process::Command;

use axon_monty::MontyExperimentReport;

#[test]
#[ignore = "requires an implemented L3 VM launcher for dynamic workers"]
fn monty_subprocess_limits_crash_reclaim_and_rebuild() {
    let exe = env!("CARGO_BIN_EXE_axon-monty-runner");
    let out = Command::new(exe)
        .args(["probe", "--json"])
        .output()
        .expect("run axon-monty-runner probe --json");
    assert!(
        out.status.success(),
        "monty probe failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: MontyExperimentReport = serde_json::from_slice(&out.stdout).expect("valid JSON");
    assert!(report.ok, "experiment report not ok: {report:?}");
    assert!(report.experimental_feature);
    assert!(report.normal_turn_passed);
    assert!(report.memory_limit_rejected);
    assert!(report.crash_detected);
    assert_ne!(report.pid_after_rebuild, report.pid_before_crash);
    assert!(report.rebuilt_task_passed);
    assert!(report.residual_workers_cleaned);
}
