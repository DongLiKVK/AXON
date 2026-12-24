use serde_json::Value;
use std::io::Write;
use std::process::{Command, Stdio};
use tempfile::tempdir;

fn json_output(output: std::process::Output) -> Value {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    serde_json::from_str(stdout).unwrap_or_else(|e| panic!("invalid JSON ({e}): {stdout}"))
}

#[test]
fn axon_context_fold_preserves_errors_and_saves_raw_log() {
    let tmp = tempdir().unwrap();
    let raw_log = tmp.path().join("raw.log");
    let mut raw_input = String::new();
    for n in 1..=20 {
        raw_input.push_str(&format!("   Compiling crate_{n} v0.1.0\n"));
    }
    for n in 1..=15 {
        raw_input.push_str(&format!("test pass_{n} ... ok\n"));
    }
    raw_input.push_str(
        "test boom ... FAILED\nfailures:\n---- boom ----\n\
         thread 'boom' panicked at src/lib.rs:9:1\n\
         test result: FAILED. 15 passed; 1 failed\n",
    );

    let mut child = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args(["context", "fold", "--profile", "cargo", "--save-raw"])
        .arg(&raw_log)
        .arg("--json")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(raw_input.as_bytes()).unwrap();
    drop(stdin);
    let v = json_output(child.wait_with_output().unwrap());
    assert_eq!(v["profile"], "cargo");
    assert!(v["foldedLines"].as_u64().unwrap() > 0);
    assert!(v["approxTokensSaved"].as_u64().unwrap() > 0);
    assert_eq!(v["rawBypassed"], false);

    let text = v["text"].as_str().unwrap();
    assert!(!text.contains("Compiling crate_1 "));
    assert!(text.contains("folded "));
    assert!(text.contains("test boom ... FAILED"));
    assert!(text.contains("panicked at src/lib.rs:9:1"));
    assert!(text.contains("test result: FAILED."));
    assert_eq!(std::fs::read_to_string(raw_log).unwrap(), raw_input);
}

#[test]
fn axon_context_read_delta_tracks_unchanged_changed_and_raw() {
    let tmp = tempdir().unwrap();
    let sample = tmp.path().join("sample.rs");
    let state = tmp.path().join("delta.json");
    let original: String = (1..=40).map(|n| format!("line {n}\n")).collect();
    std::fs::write(&sample, &original).unwrap();

    let read = |raw: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon"));
        cmd.args(["context", "read"])
            .arg(&sample)
            .arg("--state")
            .arg(&state)
            .arg("--json");
        if raw {
            cmd.arg("--raw");
        }
        json_output(cmd.output().unwrap())
    };

    let first = read(false);
    assert_eq!(first["kind"], "full");
    assert_eq!(first["text"], original);

    let second = read(false);
    assert_eq!(second["kind"], "unchanged");
    assert!(second["approxTokensSaved"].as_u64().unwrap() > 0);
    let text = second["text"].as_str().unwrap();
    assert!(text.contains("[axon-delta:unchanged"));

    let edited = original.replace("line 20", "line 20 edited");
    std::fs::write(&sample, &edited).unwrap();
    let third = read(false);
    assert_eq!(third["kind"], "changed");
    assert!(third["approxTokensSaved"].as_u64().unwrap() > 0);
    let text = third["text"].as_str().unwrap();
    assert!(text.contains("@@ L"));
    assert!(text.contains("line 20 edited"));

    let fourth = read(true);
    assert_eq!(fourth["kind"], "full");
    assert_eq!(fourth["text"], edited);
}
