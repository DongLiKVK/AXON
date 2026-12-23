//! End-to-end policy checks with no usable provider or repository.
use serde_json::{Value, json};
use std::{fs, process::Command};
use tempfile::tempdir;

fn cli() -> Command {
    Command::new(env!("CARGO_BIN_EXE_axon"))
}

#[test]
fn doctor_reports_limitations_without_creating_state() {
    let dir = tempdir().unwrap();
    let out = cli()
        .current_dir(dir.path())
        .args(["doctor", "--json", "--min-security", "L3"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["vmBackendImplemented"], false);
    assert_eq!(value["sandboxLaunchTested"], false);
    assert_eq!(value["l0CommandGuard"]["ok"], true);
    assert!(value["l0CommandGuard"]["blockedProbes"].as_u64().unwrap() >= 6);
    assert!(value["l0CommandGuard"]["allowedProbes"].as_u64().unwrap() >= 5);
    let ops = value["operations"].as_array().unwrap();
    let status = |name: &str| &ops.iter().find(|d| d["operation"] == name).unwrap()["status"];
    assert_eq!(status("readOnly"), "available");
    assert_eq!(status("dynamicInterpreter"), "blocked");
    assert_ne!(status("cargoTests"), "available");
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn vm_only_stops_before_task_loading_or_recovery() {
    let dir = tempdir().unwrap();
    for args in [
        &["demo", "--db", "db"][..],
        &[
            "recover",
            "--db",
            "db",
            "--run-id",
            "r",
            "--reverify-merge",
            "m",
        ],
        &["run", "--db", "db", "--task", "missing", "--repo", "repo"],
    ] {
        let out = cli()
            .current_dir(dir.path())
            .args(args)
            .args(["--min-security", "L3"])
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains("requires L3"),
            "{err}"
        );
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn nested_options_cannot_override_a_vm_minimum() {
    let dir = tempdir().unwrap();
    for args in [
        &["--min-security", "L3", "run", "--min-security=L0"][..],
        &[
            "--min-security=L3",
            "route",
            "--min-security",
            "L1",
            "run",
            "--strategy",
            "single",
            "--budget",
            "1",
            "--provider-url",
            "http://127.0.0.1:1",
        ],
        &[
            "swarm",
            "--min-security=L3",
            "run",
            "--min-security=L2",
            "--policy",
            "missing",
            "--plan",
            "missing",
        ],
    ] {
        let mut cmd = cli();
        cmd.current_dir(dir.path()).args(args);
        if args[0] != "swarm" {
            cmd.args(["--task", "missing", "--repo", "repo", "--db", "db"]);
        }
        let out = cmd.output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains("--min-security may only be specified once"),
            "{args:?} {err}"
        );
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn task_policy_rejects_unrecognized_levels_and_misspelled_fields() {
    for (field, value) in [("minimumSecurity", "L4"), ("minimumSecuity", "L3")] {
        let mut task = json!({"taskId":"t","title":"T","prompt":"p","testFiles":["t.js"]});
        task[field] = json!(value);
        assert!(serde_json::from_value::<axon_cli::pipeline::TaskSpec>(task).is_err());
    }
}

#[cfg(windows)]
#[test]
fn task_vm_requirement_precedes_provider_and_ledger_even_with_low_cli_floor() {
    let dir = tempdir().unwrap();
    let task = json!({"taskId":"t","title":"T","prompt":"p","testFiles":["tests/check.rs"],
        "verifier":"cargoStrict","allowFiles":["src/lib.rs"],"minimumSecurity":"L3"});
    fs::write(dir.path().join("task"), task.to_string()).unwrap();
    for args in [
        &["run", "--provider-script", "missing"][..],
        &[
            "route",
            "run",
            "--strategy",
            "single",
            "--budget",
            "5",
            "--provider-url",
            "http://127.0.0.1:1",
        ],
    ] {
        let out = cli()
            .current_dir(dir.path())
            .args(args)
            .args([
                "--task",
                "task",
                "--repo",
                "repo",
                "--db",
                "db",
                "--min-security",
                "L0",
            ])
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains("CargoTests requires L3"),
            "{err}"
        );
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}
