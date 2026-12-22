//! Interrupt an actual CLI in a disposable Axon checkout, never the host or another run.
use std::time::{Duration, Instant};
use std::{fs, path::Path, process::Command, thread};

use axon_bench::BenchConfig;
use axon_cli::git_ops::{commit_all, git};
use axon_cli::verifier::Verifier;
use axon_store::SqliteStore;
use serde_json::{Value, json};

use super::{bootstrap_checkout, task};

const SOURCE: &str = "crates/axon-security/src/lib.rs";
const TEST: &str = "crates/axon-security/tests/floor.rs";
const TASK: &str = "check-rust";

fn candidate(dir: &Path, change: &str, prefix: &str) -> Command {
    let mut spec = task();
    spec["verifier"] = json!("cargoStrict");
    spec["allowFiles"] = json!([SOURCE]);
    spec["testFiles"] = json!([TEST]);
    spec["maxAttempts"] = json!(1);
    let script = json!({"sourceKind":"mock", "attempts":[
        {"edits":{(SOURCE):change}, "actualCost":1}
    ]});
    fs::write(dir.join("task.json"), spec.to_string()).unwrap();
    fs::write(dir.join("script.json"), script.to_string()).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon"));
    cmd.current_dir(dir)
        .args(["run", "--idempotency-prefix", prefix, "--task", "task.json"])
        .arg("--repo")
        .arg(dir.join("repo"))
        .arg("--db")
        .arg(dir.join(format!("{prefix}.db")))
        .args([
            "--provider-script",
            "script.json",
            "--timeout-ms",
            "120000",
            "--json",
        ]);
    cmd
}

fn applied(db: &Path, id: &str) -> Option<Value> {
    let store = SqliteStore::open_read_only(db).ok()?;
    let payloads = store.list_queue_payloads(id).ok()?;
    let (_, _, raw) = payloads.into_iter().find(|(task, _, _)| task == TASK)?;
    let v: Value = serde_json::from_str(&raw?).ok()?;
    v["appliedMerge"]["mergedCommit"].as_str()?;
    Some(v)
}

// Wait for durable metadata, not a guessed build duration. Drop the reader before
// stopping just this child so recovery uses a fresh connection to the same DB.
fn interrupt(mut cmd: Command, db: &Path, id: &str) -> Value {
    let report = db.with_extension("json");
    let mut child = cmd
        .stdout(fs::File::create(&report).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(180);
    let record = loop {
        if let Some(v) = applied(db, id) {
            break Some(v);
        }
        if let Some(exit) = child.try_wait().unwrap() {
            panic!(
                "candidate exited before the merge checkpoint: {exit}: {}",
                fs::read_to_string(&report).unwrap()
            );
        }
        if Instant::now() >= deadline {
            break None;
        }
        thread::sleep(Duration::from_millis(25));
    };
    let stopped = child.kill();
    let status = child.wait().unwrap();
    stopped.unwrap();
    assert!(!status.success());
    record.expect("timed out before a durable merge")
}

fn recover(db: &Path, id: &str, args: &[&str], ok: bool) -> Value {
    let out = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args(["recover", "--db"])
        .arg(db)
        .args(["--run-id", id, "--json"])
        .args(args)
        .output()
        .unwrap();
    let r: Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&out.stderr)));
    assert_eq!(out.status.success(), ok, "{r}");
    assert_eq!(r["ok"], ok, "{r}");
    r
}

#[test]
#[ignore = "builds native Axon policy candidates and interrupts a private test process"]
fn bootstrap_interrupted_security_upgrade() {
    let tmp = bootstrap_checkout();
    let dir = tmp.path();
    let repo = dir.join("repo");
    let head = || git(&repo, &["rev-parse", "HEAD"]).unwrap();
    let base = commit_all(&repo, "trusted policy").unwrap();
    let original = fs::read_to_string(repo.join(SOURCE)).unwrap();
    fs::write(repo.join("notes.txt"), "local notes").unwrap();

    let broken = format!(
        "{}\n\ncompile_error!({:?});\n",
        original.trim_end(),
        "R5 build rejected"
    );
    let out = candidate(dir, &broken, "compile").output().unwrap();
    let rejected: Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&out.stderr)));
    assert!(
        !out.status.success() && rejected["ok"] == false,
        "{rejected}"
    );
    let failed = &rejected["attempts"][0]["verification"];
    assert_eq!(failed["sandbox"]["backend"], "windows-lpac-job");
    assert!(
        failed["outputExcerpt"]
            .as_str()
            .unwrap()
            .contains("R5 build rejected"),
        "{failed}"
    );
    assert_eq!(head(), base);
    assert_eq!(fs::read_to_string(repo.join(SOURCE)).unwrap(), original);

    let prefix = format!("r5-{}", uuid::Uuid::new_v4());
    let id = format!("run_{}", &axon_core::sha256_hex(prefix.as_bytes())[..24]);
    let db = dir.join(format!("{prefix}.db"));
    assert_eq!(original.matches("impl Operation {").count(), 1);
    let change = original.replace(
        "impl Operation {",
        "pub const POLICY_REVISION: u32 = 2;\n\nimpl Operation {",
    );
    let payload = interrupt(candidate(dir, &change, &prefix), &db, &id);
    let merged = head();
    assert_ne!(merged, base);
    assert_eq!(payload["appliedMerge"]["mergedCommit"], merged);
    assert_eq!(payload["appliedMerge"]["verifier"], "cargoStrict");
    let merged_file = fs::read(repo.join(SOURCE)).unwrap();
    let reclaimed = recover(&db, &id, &["--reclaim-now-ms", "9000000000000"], false);
    assert_eq!(
        reclaimed["diagnosis"]["replay"]["budgets"][0]["unknownHeld"],
        30
    );
    let pending = recover(&db, &id, &["--reconcile", "res-1", "--actual", "1"], false);
    assert_eq!(
        pending["diagnosis"]["pendingPostMergeTasks"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        pending["diagnosis"]["replay"]["budgets"][0]["unknownHeld"],
        0
    );

    // A truncated record must not silently narrow the verifier to the first item.
    let mut damaged = payload.clone();
    damaged["appliedMerge"]["testFiles"] = json!([TEST, null]);
    for missing in [false, true] {
        if missing {
            damaged = payload.clone();
            damaged["appliedMerge"]
                .as_object_mut()
                .unwrap()
                .remove("verifier");
        }
        SqliteStore::open(&db)
            .unwrap()
            .update_queue_payload(&id, TASK, &damaged.to_string(), 9_000_000_000_001)
            .unwrap();
        let blocked = recover(&db, &id, &["--reverify-merge", TASK], false);
        assert!(
            blocked["postMergeAction"]["error"]
                .as_str()
                .unwrap()
                .contains("verification record")
        );
        assert_eq!(head(), merged);
    }

    // Missing verification metadata must not prevent a protected rollback.
    let undo = ["--rollback-merge", TASK];
    fs::write(repo.join(SOURCE), "user edit").unwrap();
    let refused = recover(&db, &id, &undo, false);
    assert_eq!(refused["postMergeAction"]["status"], "rollback_refused");
    assert_eq!(head(), merged);
    assert_eq!(fs::read(repo.join(SOURCE)).unwrap(), b"user edit");
    fs::write(repo.join(SOURCE), merged_file).unwrap();
    let restored = recover(&db, &id, &undo, true);
    assert_eq!(restored["postMergeAction"]["status"], "rolled_back");
    let again = recover(&db, &id, &undo, true);
    assert_eq!(again["postMergeAction"]["status"], "already_rolled_back");
    assert_eq!(
        restored["diagnosis"]["replay"],
        again["diagnosis"]["replay"]
    );
    let replay = &again["diagnosis"]["replay"];
    assert_eq!(replay["ok"], true);
    assert_eq!(replay["tasks"][0]["deliveryStatus"], "rolled_back");
    assert_eq!(replay["budgets"][0]["settled"], 1);
    assert_eq!(head(), base);
    assert!(
        git(&repo, &["diff", "--name-only", "HEAD"])
            .unwrap()
            .is_empty()
    );
    assert!(
        git(&repo, &["diff", "--cached", "--name-only"])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        fs::read_to_string(repo.join("notes.txt")).unwrap(),
        "local notes"
    );
    let result = Verifier::CargoStrict
        .run(
            &repo,
            &[TEST.into()],
            &BenchConfig {
                timeout_ms: 120_000,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(result.passed && result.tests_passed == 3, "{result:?}");
    let policy = result.sandbox.unwrap();
    assert_eq!(policy.backend, "windows-lpac-job");
    assert!(!policy.network_capabilities);
    println!(
        "AXON bootstrap {id} rejected build {}, recovered {merged} -> {base}, replayed {} events, passed 3 policy tests",
        rejected["runId"], replay["eventCount"]
    );
}
