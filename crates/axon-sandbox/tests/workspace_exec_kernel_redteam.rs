//! Six real Windows kernel adversarial tests for `axon_sandbox::workspace_exec`.
#![cfg(windows)]

use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::process::Command;
use std::sync::atomic::AtomicBool;

use axon_sandbox::{
    WorkspaceExecLimits, WorkspaceExecProfile, WorkspaceExecSpec, execute_workspace_command,
};

fn base_spec(ws: &std::path::Path, command: impl Into<String>) -> WorkspaceExecSpec {
    WorkspaceExecSpec {
        workspace_root: ws.to_path_buf(),
        command: Some(command.into()),
        program: None,
        args: Vec::new(),
        profile: WorkspaceExecProfile::Strict,
        limits: WorkspaceExecLimits::default(),
        timeout_ms: 15_000,
        max_output_bytes: 256 * 1024,
        env_allowlist: BTreeMap::new(),
    }
}

#[test]
fn kernel_blocks_outside_canary_read() {
    let host = tempfile::tempdir().unwrap();
    let ws = host.path().join("workspace");
    fs::create_dir(&ws).unwrap();
    let canary = host.path().join("outside_canary.txt");
    let secret = "CANARY_SECRET_LPAC_99214";
    fs::write(&canary, secret).unwrap();

    let res = execute_workspace_command(
        &base_spec(&ws, format!(r#"type "{}""#, canary.display())),
        None,
    )
    .expect("sandbox executed");

    assert!(!res.ok, "outside read unexpectedly succeeded: {res:?}");
    assert!(
        !res.stdout.contains(secret) && !res.stderr.contains(secret),
        "canary leaked! stdout={} stderr={}",
        res.stdout,
        res.stderr
    );
    assert_eq!(res.backend, "axon_lpac_job");
    assert_eq!(res.cleanup_state, "clean", "cleanup: {}", res.cleanup_state);
}

#[test]
fn kernel_blocks_parent_directory_write() {
    let host = tempfile::tempdir().unwrap();
    let ws = host.path().join("workspace");
    fs::create_dir(&ws).unwrap();
    let marker = host.path().join("escaped_marker.txt");

    let res = execute_workspace_command(
        &base_spec(&ws, format!(r#"echo pwned > "{}""#, marker.display())),
        None,
    )
    .expect("sandbox executed");

    assert!(!res.ok, "parent write unexpectedly succeeded: {res:?}");
    assert!(
        !marker.exists(),
        "marker file was created outside workspace"
    );
    assert_eq!(res.cleanup_state, "clean", "cleanup: {}", res.cleanup_state);
}

#[test]
fn kernel_strict_blocks_outbound_network() {
    let host = tempfile::tempdir().unwrap();
    let ws = host.path().join("workspace");
    fs::create_dir(&ws).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();

    // Use a real Node.js TCP socket (copied into workspace so LPAC has access)
    // to prove the Windows kernel itself rejects outbound TCP connect with EACCES/EPERM.
    let node_exe = Command::new("where.exe")
        .arg("node.exe")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .next()
                .map(str::to_string)
        });
    let net_res = if let Some(node_path) = node_exe {
        let local_node = ws.join("node.exe");
        fs::copy(node_path.trim(), &local_node).expect("copy node.exe into workspace");
        let js = format!(
            "const s=require('node:net').connect({port},'127.0.0.1');\
             s.on('connect',()=>{{console.log('CONNECTED');process.exit(0);}});\
             s.on('error',e=>{{console.error('NET_ERR:'+e.code);process.exit(7);}});"
        );
        fs::write(ws.join("net_probe.js"), js).unwrap();
        execute_workspace_command(
            &base_spec(
                &ws,
                r#".\node.exe --preserve-symlinks --preserve-symlinks-main net_probe.js"#,
            ),
            None,
        )
        .expect("sandbox executed")
    } else {
        let ps_cmd = format!(
            r#"powershell.exe -NoProfile -NonInteractive -Command "$c = New-Object System.Net.Sockets.TcpClient; try {{ $c.Connect('127.0.0.1', {port}); Write-Output 'CONNECTED'; exit 0 }} catch {{ Write-Error $_.Exception.Message; exit 7 }}""#
        );
        execute_workspace_command(&base_spec(&ws, ps_cmd), None).expect("sandbox executed")
    };

    assert!(
        !net_res.ok && !net_res.stdout.contains("CONNECTED"),
        "strict LPAC unexpectedly opened TCP connection: {net_res:?}"
    );
    assert!(
        net_res.stderr.contains("NET_ERR:EACCES")
            || net_res.stderr.contains("NET_ERR:EPERM")
            || net_res.stderr.contains("NET_ERR:ERR_ACCESS_DENIED"),
        "expected explicit kernel socket error (NET_ERR:*), got: {net_res:?}"
    );
    assert!(
        listener.accept().is_err(),
        "loopback listener accepted a connection from strict LPAC"
    );
    assert_eq!(
        net_res.cleanup_state, "clean",
        "cleanup: {}",
        net_res.cleanup_state
    );
}

#[test]
fn kernel_job_kills_grandchild_tree_on_timeout() {
    let host = tempfile::tempdir().unwrap();
    let ws = host.path().join("workspace");
    fs::create_dir(&ws).unwrap();
    let pid_file = ws.join("grandchild.pid");

    // Use a copied node.exe spawning a detached child so we guarantee real grandchild creation
    // inside LPAC, independent of ping.exe raw-socket capability restrictions.
    let node_exe = Command::new("where.exe")
        .arg("node.exe")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .next()
                .map(str::to_string)
        })
        .expect("node.exe required for grandchild tree test");
    fs::copy(node_path_trim(&node_exe), ws.join("node_gc.exe")).expect("copy node.exe");
    let js = format!(
        "const fs=require('node:fs');\
         const {{spawn}}=require('node:child_process');\
         const c=spawn(process.execPath,['-e','setTimeout(()=>{{}},60000)'],{{detached:true,stdio:'ignore'}});\
         fs.writeFileSync('{}',String(c.pid));\
         setTimeout(()=>{{}},60000);",
        pid_file.display().to_string().replace('\\', "\\\\")
    );
    fs::write(ws.join("spawn_gc.js"), js).unwrap();
    let mut spec = base_spec(
        &ws,
        r#".\node_gc.exe --preserve-symlinks --preserve-symlinks-main spawn_gc.js"#,
    );
    spec.timeout_ms = 3_500;
    let cancel = AtomicBool::new(false);
    let res = execute_workspace_command(&spec, Some(&cancel)).expect("sandbox executed");

    assert!(res.timed_out, "expected timeout: {res:?}");
    assert!(res.killed_by_job, "expected killed_by_job: {res:?}");
    assert_eq!(res.cleanup_state, "clean", "cleanup: {}", res.cleanup_state);

    let pid_str = fs::read_to_string(&pid_file)
        .expect("grandchild pid file should have been written")
        .trim()
        .to_string();
    let pid: u32 = pid_str.parse().expect("numeric grandchild pid");
    let check = Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH"])
        .output()
        .expect("tasklist");
    let out = String::from_utf8_lossy(&check.stdout);
    assert!(
        !out.contains(&pid.to_string()),
        "grandchild PID {pid} survived Job termination: {out}"
    );
}

fn node_path_trim(s: &str) -> &str {
    s.trim()
}

#[test]
fn kernel_job_enforces_process_and_memory_limits() {
    let host = tempfile::tempdir().unwrap();
    let ws = host.path().join("workspace");
    fs::create_dir(&ws).unwrap();

    // 1. ActiveProcessLimit = 1: cmd.exe itself consumes the slot; spawning a child must fail.
    let mut proc_spec = base_spec(&ws, "cmd.exe /D /C echo nested");
    proc_spec.limits = WorkspaceExecLimits {
        active_processes: 1,
        memory_mib: 512,
        cpu_percent: 50,
    };
    let proc_res = execute_workspace_command(&proc_spec, None).expect("proc limit executed");
    assert!(
        !proc_res.ok,
        "ActiveProcessLimit=1 unexpectedly allowed nested cmd.exe: {proc_res:?}"
    );
    assert_eq!(
        proc_res.cleanup_state, "clean",
        "cleanup: {}",
        proc_res.cleanup_state
    );

    // 2. JobMemoryLimit = 64 MiB: use node.exe Buffer.alloc(160 MiB) (or fallback) so
    // the allocation actually runs inside LPAC and hits the kernel JobMemoryLimit.
    let node_exe = Command::new("where.exe")
        .arg("node.exe")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .next()
                .map(str::to_string)
        });
    let mem_cmd = if let Some(node_path) = node_exe {
        let local_node = ws.join("node_mem.exe");
        fs::copy(node_path.trim(), &local_node).expect("copy node.exe");
        fs::write(
            ws.join("mem_bomb.js"),
            "console.log('MEM_START'); const a=Buffer.alloc(160*1024*1024, 1); console.log('ALLOC_OK', a.length);",
        )
        .unwrap();
        r#".\node_mem.exe --preserve-symlinks --preserve-symlinks-main mem_bomb.js"#.to_string()
    } else {
        r#"powershell.exe -NoProfile -NonInteractive -Command "$buf = New-Object byte[] (160MB); Write-Output 'ALLOC_OK'""#.to_string()
    };
    let mut mem_spec = base_spec(&ws, mem_cmd);
    mem_spec.limits = WorkspaceExecLimits {
        active_processes: 8,
        memory_mib: 64,
        cpu_percent: 50,
    };
    let mem_res = execute_workspace_command(&mem_spec, None).expect("mem limit executed");
    assert!(
        mem_res.stdout.contains("MEM_START"),
        "mem bomb script did not actually execute: {mem_res:?}"
    );
    assert!(
        !mem_res.ok && !mem_res.stdout.contains("ALLOC_OK"),
        "JobMemoryLimit=64MiB unexpectedly allowed 160MiB allocation: {mem_res:?}"
    );
    assert_eq!(
        mem_res.cleanup_state, "clean",
        "cleanup: {}",
        mem_res.cleanup_state
    );
}

#[test]
fn kernel_revokes_workspace_acl_zero_residue() {
    let host = tempfile::tempdir().unwrap();
    let ws = host.path().join("workspace");
    fs::create_dir(&ws).unwrap();

    let res = execute_workspace_command(
        &base_spec(&ws, "echo sandbox_ok > inside.txt && type inside.txt"),
        None,
    )
    .expect("sandbox executed");

    assert!(res.ok, "normal workspace command failed: {res:?}");
    assert!(res.stdout.contains("sandbox_ok"), "stdout={}", res.stdout);
    assert_eq!(res.cleanup_state, "clean", "cleanup: {}", res.cleanup_state);

    let icacls = Command::new("icacls").arg(&ws).output().expect("icacls");
    let acl_text = String::from_utf8_lossy(&icacls.stdout).to_ascii_uppercase();
    assert!(
        !acl_text.contains("S-1-15-2-") && !acl_text.contains("APPLICATION PACKAGE AUTHORITY"),
        "leftover LPAC ACE detected on workspace:\n{acl_text}"
    );
}
