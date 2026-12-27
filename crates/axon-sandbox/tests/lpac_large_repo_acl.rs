//! Integration tests for noise-aware LPAC ACL precheck on large repositories.
#![cfg(windows)]

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;

use axon_sandbox::{
    WorkspaceExecError, WorkspaceExecLimits, WorkspaceExecProfile, WorkspaceExecSpec,
    execute_workspace_command, precheck_acl_target, validate_workspace_root_with_limit,
};

fn populate_files(dir: &Path, count: usize) {
    fs::create_dir_all(dir).expect("create dir");
    for i in 0..count {
        fs::write(dir.join(format!("item_{i}.dat")), "x").expect("write noise file");
    }
}

fn create_junction(link: &Path, target: &Path) {
    if let Some(parent) = link.parent() {
        fs::create_dir_all(parent).expect("create junction parent");
    }
    // `cmd.exe`'s `mklink` treats `/` as a switch delimiter, so normalize to `\`.
    let link_win = link.to_string_lossy().replace('/', r"\");
    let target_win = target.to_string_lossy().replace('/', r"\");
    let output = Command::new("cmd.exe")
        .args(["/D", "/C", "mklink", "/J", &link_win, &target_win])
        .output()
        .expect("spawn mklink /J");
    assert!(
        output.status.success(),
        "mklink /J {link_win} -> {target_win} failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn noise_dirs_do_not_exhaust_acl_precheck_budget() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let ws = tmp.path().join("large_noise_repo");
    fs::create_dir_all(ws.join("src")).expect("create src");
    fs::create_dir_all(ws.join(".git")).expect("create .git");
    fs::write(ws.join("Cargo.toml"), "[package]\nname = \"demo\"\n").expect("write Cargo.toml");
    fs::write(ws.join("src/main.rs"), "fn main() {}\n").expect("write main.rs");
    fs::write(ws.join("src/lib.rs"), "pub fn ok() {}\n").expect("write lib.rs");
    fs::write(ws.join(".git/HEAD"), "ref: refs/heads/main\n").expect("write HEAD");
    fs::write(ws.join(".git/config"), "[core]\n").expect("write config");

    populate_files(&ws.join("node_modules"), 200);
    populate_files(&ws.join("target"), 200);
    populate_files(&ws.join(".git/objects"), 150);
    populate_files(&ws.join(".venv"), 100);
    populate_files(&ws.join("__pycache__"), 100);
    populate_files(&ws.join("packages/web/node_modules"), 100);

    let report = precheck_acl_target(&ws, 50).expect("noise dirs must not exhaust budget");
    assert_eq!(report.skipped_noise_dirs, 6);
    assert!(report.scanned_entries < 50, "report={report:?}");

    validate_workspace_root_with_limit(&ws, 50)
        .expect("workspace validation must ignore noise dir fanout");
}

#[test]
fn real_source_tree_exceeding_limit_preserves_structured_error_code() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let ws = tmp.path().join("private_huge_source_marker");
    populate_files(&ws.join("src"), 40);
    // `src/objects` must NOT be treated as `.git/objects`.
    populate_files(&ws.join("src/objects"), 25);

    let err = validate_workspace_root_with_limit(&ws, 50)
        .expect_err("real source tree over limit must be rejected");
    assert!(matches!(err, WorkspaceExecError::AclLimitExceeded { .. }));
    assert_eq!(err.error_code(), "workspace_too_large_for_acl");
    assert_eq!(err.http_status(), (400, "Bad Request", "validation_error"));
    assert_eq!(err.exit_code(), 2);
    let msg = err.to_string();
    assert!(msg.contains("workspace exceeds 50 entries"), "{msg}");
    assert!(
        !msg.contains("private_huge_source_marker"),
        "error leaked workspace path: {msg}"
    );

    let precheck_err = precheck_acl_target(&ws, 50).expect_err("precheck must also reject");
    let precheck_msg = precheck_err.to_string();
    assert!(
        precheck_msg.contains("exceeding 50 entries"),
        "{precheck_msg}"
    );
    assert!(
        !precheck_msg.contains("private_huge_source_marker"),
        "precheck error leaked workspace path: {precheck_msg}"
    );
}

#[test]
fn escaping_junctions_in_source_and_noise_dirs_are_rejected() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let outside = tmp.path().join("outside_secret");
    fs::create_dir(&outside).expect("create outside");
    fs::write(outside.join("secret.txt"), "top-secret").expect("write secret");

    for rel in [
        "src/escape",
        "node_modules",
        "target",
        ".git/objects",
        ".venv",
        "__pycache__",
    ] {
        let case_name = rel.replace('/', "_");
        let ws = tmp.path().join(format!("ws_{case_name}"));
        fs::create_dir_all(&ws).expect("create ws");
        create_junction(&ws.join(rel), &outside);

        let val_err = validate_workspace_root_with_limit(&ws, 500)
            .expect_err(&format!("escaping junction at {rel} must be rejected"));
        assert!(
            matches!(val_err, WorkspaceExecError::Validation(ref msg) if msg.contains("escaping workspace root")),
            "unexpected error for {rel}: {val_err:?}"
        );

        let pre_err = precheck_acl_target(&ws, 500)
            .expect_err(&format!("precheck must reject escaping junction at {rel}"));
        assert!(
            pre_err.to_string().contains("escaping target root"),
            "unexpected precheck error for {rel}: {pre_err}"
        );
    }
}

#[test]
fn internal_non_escaping_junction_is_allowed() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let ws = tmp.path().join("internal_junction_ws");
    let real = ws.join("src/real");
    fs::create_dir_all(&real).expect("create real dir");
    fs::write(real.join("a.txt"), "ok").expect("write a.txt");
    create_junction(&ws.join("src/link"), &real);

    let report = precheck_acl_target(&ws, 50).expect("internal junction must be allowed");
    assert_eq!(report.skipped_noise_dirs, 0);
    validate_workspace_root_with_limit(&ws, 50)
        .expect("workspace validation must allow internal junction");
}

#[test]
fn lpac_exec_succeeds_with_build_noise_dirs_and_clean_cleanup() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let ws = tmp.path().join("lpac_noise_exec");
    fs::create_dir_all(ws.join("src")).expect("create src");
    fs::write(ws.join("src/hello.txt"), "LPAC_NOISE_OK").expect("write hello.txt");
    populate_files(&ws.join("node_modules"), 80);
    populate_files(&ws.join("target"), 80);
    populate_files(&ws.join(".git/objects"), 50);
    populate_files(&ws.join(".venv"), 30);
    populate_files(&ws.join("__pycache__"), 30);

    let spec = WorkspaceExecSpec {
        workspace_root: ws,
        command: Some(r"type src\hello.txt".to_string()),
        program: None,
        args: Vec::new(),
        profile: WorkspaceExecProfile::Strict,
        limits: WorkspaceExecLimits::default(),
        timeout_ms: 15_000,
        max_output_bytes: 64 * 1024,
        env_allowlist: BTreeMap::new(),
    };
    let res = execute_workspace_command(&spec, None).expect("LPAC exec with noise dirs");
    assert!(res.ok, "LPAC command failed: {res:?}");
    assert!(
        res.stdout.contains("LPAC_NOISE_OK"),
        "unexpected stdout: {}",
        res.stdout
    );
    assert_eq!(res.cleanup_state, "clean");
}
