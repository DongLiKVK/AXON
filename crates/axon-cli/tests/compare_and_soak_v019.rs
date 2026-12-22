//! Integration tests for `axon compare` and `axon soak` (`v0.1.9`).

use std::process::Command;

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

#[test]
fn v019_compare_is_deterministic_and_honestly_labeled() {
    let out1 = Command::new(axon_bin())
        .args([
            "compare",
            "--seed",
            "42",
            "--budget",
            "100",
            "--concurrency",
            "4",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        out1.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out1.stderr)
    );
    let out2 = Command::new(axon_bin())
        .args([
            "compare",
            "--seed",
            "42",
            "--budget",
            "100",
            "--concurrency",
            "4",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(out2.status.success());

    let j1: serde_json::Value = serde_json::from_slice(&out1.stdout).unwrap();
    let j2: serde_json::Value = serde_json::from_slice(&out2.stdout).unwrap();
    assert_eq!(j1["ok"], true);
    assert_eq!(j1["dataOrigin"], "offline_mock_synthetic");
    assert_eq!(j1["realModelQualityClaimAllowed"], false);
    assert_eq!(j1["quotaSavingsClaimAllowed"], false);
    assert_eq!(
        j1["stateMachineReplay"]["stateSha256"],
        j2["stateMachineReplay"]["stateSha256"]
    );
    assert_eq!(j1["stateMachineReplay"]["replayMatches"], true);
    assert_eq!(j1["stateMachineReplay"]["conservationOk"], true);
}

#[test]
fn v019_soak_reports_honest_fault_counts_with_zero_leaks() {
    let out = Command::new(axon_bin())
        .args(["soak", "--rounds", "8", "--inject-interrupts", "--json"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let j: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(j["ok"], true);
    assert_eq!(j["roundsCompleted"], 8);
    assert_eq!(j["cleanDelivered"], 2);
    assert_eq!(j["injectedFaultRounds"], 6);
    assert_eq!(j["recoveredRounds"], 2);
    assert_eq!(j["rolledBackRounds"], 4);
    assert_eq!(j["danglingWorktreeViolations"], 0);
    assert_eq!(j["staleLockViolations"], 0);
    assert_eq!(j["frozenBalanceViolations"], 0);
    assert_eq!(j["sqliteIntegrityFailures"], 0);
    assert_eq!(j["replayFailures"], 0);
}
