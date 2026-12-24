//! Integration tests for `axon version`, `--version` compatibility, and compile-time build identity.

use std::env;
use std::fs;
use std::path::Path;
use std::process::Command;

use axon_cli::build_info::compile_time_identity;
use axon_core::sha256_hex;
use serde_json::Value;
use tempfile::tempdir;

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

fn contains_drive_prefix(s: &str) -> bool {
    s.as_bytes()
        .windows(3)
        .any(|w| w[0].is_ascii_alphabetic() && w[1] == b':' && (w[2] == b'\\' || w[2] == b'/'))
}

#[test]
fn plain_version_flag_stays_compatible() {
    let output = Command::new(axon_bin())
        .arg("--version")
        .output()
        .expect("failed to run `axon --version`");
    assert!(
        output.status.success(),
        "`axon --version` failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout must be valid UTF-8");
    assert_eq!(stdout.trim(), format!("axon {}", env!("CARGO_PKG_VERSION")));
}

#[test]
fn version_json_matches_live_binary_and_lockfile() {
    let exe = axon_bin();
    let output = Command::new(exe)
        .args(["version", "--json"])
        .output()
        .expect("failed to run `axon version --json`");
    assert!(
        output.status.success(),
        "`axon version --json` failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout must be valid UTF-8");
    let value: Value =
        serde_json::from_str(&stdout).expect("stdout must contain strictly one valid JSON object");
    assert!(value.is_object(), "expected JSON object, got: {value}");

    assert_eq!(value["schemaVersion"].as_u64(), Some(1));
    assert_eq!(value["name"].as_str(), Some("axon"));
    assert_eq!(value["version"].as_str(), Some(env!("CARGO_PKG_VERSION")));

    let git_available = value["gitMetadataAvailable"]
        .as_bool()
        .expect("gitMetadataAvailable must be a boolean");
    let git_status = value["gitStatus"]
        .as_str()
        .expect("gitStatus must be a string");
    match git_status {
        "clean" => assert_eq!(value["gitDirty"], Value::Bool(false)),
        "dirty" => assert_eq!(value["gitDirty"], Value::Bool(true)),
        "unknown" => assert!(value["gitDirty"].is_null()),
        other => panic!("unexpected gitStatus: {other}"),
    }

    let git_commit = value["gitCommit"]
        .as_str()
        .expect("gitCommit must be a string");
    let git_short_commit = value["gitShortCommit"]
        .as_str()
        .expect("gitShortCommit must be a string");
    if git_available {
        assert_eq!(
            git_commit.len(),
            40,
            "gitCommit must be 40 hex chars, got: {git_commit}"
        );
        assert!(
            git_commit
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
            "gitCommit must be lowercase ASCII hex, got: {git_commit}"
        );
        assert_eq!(git_short_commit, &git_commit[..12]);
    } else {
        assert_eq!(git_commit, "unknown");
        assert_eq!(git_short_commit, "unknown");
        assert_eq!(git_status, "unknown");
        assert!(value["gitDirty"].is_null());
    }

    for (label, field) in [
        ("target", &value["target"]),
        ("profile", &value["profile"]),
        ("toolchain.rustc", &value["toolchain"]["rustc"]),
        (
            "toolchain.rustVersionMsrv",
            &value["toolchain"]["rustVersionMsrv"],
        ),
    ] {
        let s = field
            .as_str()
            .unwrap_or_else(|| panic!("{label} must be a string"));
        assert!(!s.is_empty(), "{label} must be non-empty");
    }

    let exe_bytes = fs::read(exe).expect("failed to read live axon binary");
    let expected_exe_sha = sha256_hex(&exe_bytes);
    assert_eq!(
        value["binarySha256"].as_str(),
        Some(expected_exe_sha.as_str())
    );
    assert_eq!(
        value["binarySizeBytes"].as_u64(),
        Some(u64::try_from(exe_bytes.len()).expect("binary length fits in u64"))
    );

    let workspace_lock_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
    let lock_bytes = fs::read(&workspace_lock_path).expect("failed to read workspace Cargo.lock");
    let expected_lock_sha = sha256_hex(&lock_bytes);
    assert_eq!(
        value["cargoLockSha256"].as_str(),
        Some(expected_lock_sha.as_str())
    );

    let binary_path = value["binaryPath"]
        .as_str()
        .expect("binaryPath must be a string");
    assert!(!binary_path.is_empty(), "binaryPath must be non-empty");
    assert_eq!(
        Path::new(binary_path).file_name(),
        Path::new(exe).file_name()
    );
}

#[test]
fn version_is_readonly_even_under_l3_minimum() {
    let dir = tempdir().expect("failed to create tempdir");
    let output = Command::new(axon_bin())
        .current_dir(dir.path())
        .args(["version", "--json", "--min-security", "L3"])
        .output()
        .expect("failed to run `axon version --json --min-security L3`");
    assert!(
        output.status.success(),
        "`axon version --json --min-security L3` failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let value: Value = serde_json::from_slice(&output.stdout).expect("stdout must be valid JSON");
    assert!(value.is_object(), "expected JSON object, got: {value}");
    assert_eq!(
        fs::read_dir(dir.path())
            .expect("failed to read tempdir")
            .count(),
        0,
        "`axon version` must not create any files in current_dir"
    );
}

#[test]
fn compile_time_identity_omits_machine_paths() {
    let identity = compile_time_identity();
    let json = serde_json::to_string(&identity).expect("failed to serialize compile_time_identity");

    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    assert!(
        !json.contains(manifest_dir),
        "compile_time_identity leaked CARGO_MANIFEST_DIR: {json}"
    );
    if manifest_dir.contains('\\') {
        let escaped = manifest_dir.replace('\\', "\\\\");
        assert!(
            !json.contains(&escaped),
            "compile_time_identity leaked escaped CARGO_MANIFEST_DIR: {json}"
        );
    }

    for var in ["USERPROFILE", "HOME"] {
        if let Ok(val) = env::var(var)
            && val.len() >= 4
        {
            assert!(
                !json.contains(&val),
                "compile_time_identity leaked {var}: {json}"
            );
            if val.contains('\\') {
                let escaped = val.replace('\\', "\\\\");
                assert!(
                    !json.contains(&escaped),
                    "compile_time_identity leaked escaped {var}: {json}"
                );
            }
        }
    }

    assert!(
        !contains_drive_prefix(&json),
        "compile_time_identity leaked a drive prefix: {json}"
    );
}

#[test]
fn version_text_output_includes_identity_fields() {
    let output = Command::new(axon_bin())
        .arg("version")
        .output()
        .expect("failed to run `axon version`");
    assert!(
        output.status.success(),
        "`axon version` failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout must be valid UTF-8");
    for needle in [
        "axon ",
        "commit:",
        "target:",
        "toolchain:",
        "cargo_lock_sha256:",
        "binary_sha256:",
        "binary_size_bytes:",
    ] {
        assert!(
            stdout.contains(needle),
            "`axon version` output missing `{needle}`:\n{stdout}"
        );
    }
}
