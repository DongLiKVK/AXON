//! Deterministic LPAC & Job Object resource-limit and path-boundary contract tests.
#![cfg(windows)]

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use axon_sandbox::{
    Limits, Sandbox, WorkspaceExecError, WorkspaceExecLimits, WorkspaceExecProfile,
    WorkspaceExecSpec, bind_swarm, execute_workspace_command, validate_workspace_root,
};

#[test]
fn invalid_or_zero_resource_limits_rejected_fail_closed() {
    let invalid_cases = [
        Limits {
            active_processes: 0,
            memory_mib: 256,
            cpu_percent: 25,
        },
        Limits {
            active_processes: 1,
            memory_mib: 0,
            cpu_percent: 25,
        },
        Limits {
            active_processes: 1,
            memory_mib: 256,
            cpu_percent: 0,
        },
        Limits {
            active_processes: 1,
            memory_mib: 256,
            cpu_percent: 101,
        },
        Limits {
            active_processes: 1,
            memory_mib: usize::MAX,
            cpu_percent: 50,
        },
    ];

    for limits in invalid_cases {
        let err = bind_swarm(uuid::Uuid::new_v4(), limits)
            .expect_err("invalid or zero job resource limits must fail closed");
        let msg = err.to_string();
        assert!(
            msg.contains("invalid job caps") || msg.contains("memory limit overflow"),
            "unexpected error for {limits:?}: {msg}"
        );
    }

    let clamped_low = WorkspaceExecLimits {
        active_processes: 0,
        memory_mib: 0,
        cpu_percent: 0,
    }
    .clamped();
    assert_eq!(
        clamped_low,
        WorkspaceExecLimits {
            active_processes: 1,
            memory_mib: 64,
            cpu_percent: 1,
        }
    );

    let clamped_high = WorkspaceExecLimits {
        active_processes: u32::MAX,
        memory_mib: usize::MAX,
        cpu_percent: 250,
    }
    .clamped();
    assert_eq!(
        clamped_high,
        WorkspaceExecLimits {
            active_processes: 128,
            memory_mib: 8192,
            cpu_percent: 100,
        }
    );
}

#[test]
fn invalid_workspace_root_and_executable_paths_rejected_cleanly() {
    for raw in [
        "",
        "   ",
        "bad\0path",
        r"\\server\share\repo",
        r"\\.\C:\temp",
        r"C:\",
    ] {
        let err = validate_workspace_root(Path::new(raw))
            .expect_err("invalid or forbidden workspace root must be rejected");
        assert!(
            matches!(err, WorkspaceExecError::Validation(_)),
            "expected Validation error for {raw:?}, got {err:?}"
        );
    }

    let temp = tempfile::tempdir().expect("tempdir");
    let missing_dir = temp.path().join("does_not_exist");
    let err = validate_workspace_root(&missing_dir)
        .expect_err("nonexistent workspace root must be rejected");
    assert!(matches!(err, WorkspaceExecError::Validation(_)));

    let ws = temp.path().join("ws");
    fs::create_dir(&ws).expect("create ws");
    let not_exe = ws.join("script.txt");
    fs::write(&not_exe, "not an executable").expect("write txt");

    let non_exe_spec = WorkspaceExecSpec {
        workspace_root: ws.clone(),
        command: None,
        program: Some(not_exe.to_string_lossy().into_owned()),
        args: Vec::new(),
        profile: WorkspaceExecProfile::Strict,
        limits: WorkspaceExecLimits::default(),
        timeout_ms: 5_000,
        max_output_bytes: 4096,
        env_allowlist: BTreeMap::new(),
    };
    let err = execute_workspace_command(&non_exe_spec, None)
        .expect_err("non-.exe program must fail validation cleanly");
    assert!(matches!(err, WorkspaceExecError::Validation(_)));

    let missing_prog_spec = WorkspaceExecSpec {
        workspace_root: ws,
        command: None,
        program: Some("axon_nonexistent_tool_9f8e7d6c.exe".to_string()),
        args: Vec::new(),
        profile: WorkspaceExecProfile::Strict,
        limits: WorkspaceExecLimits::default(),
        timeout_ms: 5_000,
        max_output_bytes: 4096,
        env_allowlist: BTreeMap::new(),
    };
    let err = execute_workspace_command(&missing_prog_spec, None)
        .expect_err("missing program must fail validation cleanly");
    assert!(matches!(err, WorkspaceExecError::Validation(_)));
}

#[test]
fn sandbox_new_rejects_missing_cwd_and_invalid_executable_without_panic() {
    let temp = tempfile::tempdir().expect("tempdir");
    let missing_cwd = temp.path().join("missing_source_dir");
    assert!(
        Sandbox::new(&missing_cwd, Some(OsStr::new("cmd"))).is_err(),
        "missing source directory must return Err"
    );

    let valid_cwd = temp.path().join("src");
    fs::create_dir(&valid_cwd).expect("create src");
    assert!(
        Sandbox::new(
            &valid_cwd,
            Some(OsStr::new("axon_missing_binary_boundary_check.exe"))
        )
        .is_err(),
        "missing executable must return Err"
    );

    let fake_script = temp.path().join("not_a_native_exe.bat");
    fs::write(&fake_script, "@echo off\r\n").expect("write bat");
    let fake_path: PathBuf = fake_script;
    assert!(
        Sandbox::new(&valid_cwd, Some(fake_path.as_os_str())).is_err(),
        "non-.exe executable must return Err"
    );
}
