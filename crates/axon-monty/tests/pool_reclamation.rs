//! Feature-gated pool concurrency, memory ceiling, crash rebuild, and cleanup test (`Stretch 2`).

#![cfg(feature = "monty-experimental")]

use std::process::Command;

#[test]
#[ignore = "requires an implemented L3 VM launcher for dynamic workers"]
fn stretch2_monty_concurrent_pool_enforces_limits_rebuilds_and_cleans_workers() {
    let exe = env!("CARGO_BIN_EXE_axon-monty-runner");
    let out = Command::new(exe)
        .args(["pool-probe", "--workers", "2", "--tasks", "6", "--json"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let rep: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rep["ok"], true, "report={rep}");
    assert_eq!(rep["workers"], 2);
    assert_eq!(rep["tasksCompleted"], 6);
    assert_eq!(rep["concurrentTasksPassed"], true);
    assert_eq!(rep["memoryLimitRejected"], true);
    assert_eq!(rep["timeoutCrashRebuilt"], true);
    assert_eq!(rep["rebuiltPidsDistinct"], true);
    assert_eq!(rep["residualWorkersCleaned"], true);
}
