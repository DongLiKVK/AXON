use super::*;
use tempfile::tempdir;

#[test]
fn is_dev_code_path_matrix() {
    for dev in [
        "src/lib.rs",
        "crates/axon-cli/src/main.rs",
        "a/app/index.tsx",
        "b/scripts/run.mjs",
        "Makefile",
        "CMakeLists.txt",
        "Dockerfile",
        "Dockerfile.prod",
        "Cargo.toml",
        "package.json",
        "tsconfig.json",
        "tsconfig.build.json",
        "vite.config.ts",
        "eslint.config.mjs",
        ".github/workflows/ci.yml",
        "repo/.github/workflows/release.yaml",
        "\"a/src/app.py\"\t2026-01-01",
        "./tools/check.ps1",
    ] {
        let from_diff = dev.starts_with("a/") || dev.starts_with("b/") || dev.contains('\t');
        assert!(is_dev_code_path(dev, from_diff), "expected dev path: {dev}");
    }

    for safe in [
        "",
        "/dev/null",
        "nul",
        "$null",
        "README.md",
        "docs/notes.txt",
        "data/report.json",
        ".github/notes.yml",
        "src/",
        "..",
        ".",
        ".local/runs/r1/check.py",
        "D:\\DSH program\\axon-rs\\.local\\runs\\id\\bench.py",
        ".local/scratch/helper.mjs",
        ".local/tmp/probe.ps1",
        "C:\\Users\\Administrator\\.gemini\\antigravity\\brain\\abc\\scratch\\render.py",
    ] {
        assert!(
            !is_dev_code_path(safe, false),
            "expected non-dev path: {safe}"
        );
    }

    for blocked_local in [
        ".local/worktrees/e-line/crates/axon-cli/src/main.rs",
        "D:\\DSH program\\axon-rs\\.local\\worktrees\\e-line\\src\\lib.rs",
        ".local/runs/../worktrees/e-line/src/main.rs",
        ".local/runs/x/../../src/main.rs",
        ".local/sneaky.rs",
        ".local/runs/worktrees/a.rs",
    ] {
        assert!(
            is_dev_code_path(blocked_local, false),
            "expected blocked dev path: {blocked_local}"
        );
    }
}

#[test]
fn strict_mode_catches_direct_edits_patches_and_shell_writes() {
    assert!(
        inspect_strict_source_edit("edit_file", Some(&json!({ "Path": "src/main.rs" }))).is_some()
    );
    assert!(
        inspect_strict_source_edit("Write", Some(&json!({ "file_path": "lib/a.ts" }))).is_some()
    );
    assert!(
        inspect_strict_source_edit("edit_file", Some(&json!({ "Path": "README.md" }))).is_none()
    );

    let patch = "*** Begin Patch\n*** Update File: crates/axon-cli/src/main.rs\n@@\n";
    assert!(inspect_strict_source_edit("apply_patch", Some(&json!({ "patch": patch }))).is_some());
    let md_patch = "*** Begin Patch\n*** Update File: docs/GUIDE.md\n@@\n";
    assert!(
        inspect_strict_source_edit("apply_patch", Some(&json!({ "patch": md_patch }))).is_none()
    );

    for cmd in [
        "echo hi > src/lib.rs",
        "Set-Content -Path ./app.py -Value 'x=1'",
        "New-Item -ItemType File -Path src/new.rs -Value ''",
        "printf x | tee pkg/mod.go",
        "sed -i 's/a/b/' src/index.js",
        "node -e \"fs.writeFileSync('src/a.js', 'ok')\"",
        "python -c \"open('src/a.py','w').write('x')\"",
        "[System.IO.File]::WriteAllText('src/lib.rs', 'fn main() {}')",
    ] {
        assert!(
            inspect_strict_source_edit("run_command", Some(&json!({ "CommandLine": cmd })))
                .is_some(),
            "expected strict block for shell cmd: {cmd}"
        );
    }

    for ok_cmd in [
        "cargo test --workspace",
        "echo notes > README.md",
        "New-Item -ItemType Directory -Path src/sub",
        "git status --short",
        "echo hi > /dev/null",
    ] {
        assert!(
            inspect_strict_source_edit("run_command", Some(&json!({ "CommandLine": ok_cmd })))
                .is_none(),
            "expected allow for safe shell cmd: {ok_cmd}"
        );
    }
}

#[test]
fn state_atomic_write_ttl_expiry_and_lru_cap() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path();
    let base_now = 10_000_000_000u64;

    // Write an expired entry (>24h old).
    let old = SessionState {
        axon_dispatches: 1,
        subagent_allowed: 0,
        updated_at: base_now - STATE_TTL_MS - 5,
        ..SessionState::default()
    };
    save_state(state_dir, "expired-session", &old, old.updated_at, 4);
    assert!(state_file_path(state_dir, "expired-session").exists());

    // Write 5 fresh entries with cap=4; expired entry must be removed and oldest fresh pruned.
    for i in 0..5u64 {
        let s = SessionState {
            axon_dispatches: i + 1,
            subagent_allowed: 0,
            updated_at: base_now + i * 1000,
            ..SessionState::default()
        };
        save_state(state_dir, &format!("sess-{i}"), &s, base_now + i * 1000, 4);
    }

    assert!(!state_file_path(state_dir, "expired-session").exists());
    assert!(!state_file_path(state_dir, "sess-0").exists());
    for i in 1..5u64 {
        assert!(state_file_path(state_dir, &format!("sess-{i}")).exists());
    }

    // Verify no leftover temp files remain.
    let leftovers: Vec<_> = fs::read_dir(state_dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.ends_with(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "leftover temp files: {leftovers:?}");

    // Verify load_state honors TTL expiry directly too.
    let expired_load = load_state(state_dir, "sess-1", base_now + STATE_TTL_MS + 5000);
    assert_eq!(expired_load.axon_dispatches, 0);
}

#[test]
fn decode_chunked_body_parses_chunks_and_rejects_incomplete() {
    let raw = b"5\r\n{\"ok\"\r\n7\r\n: true}\r\n0\r\n\r\n";
    let decoded = decode_chunked_body(raw).unwrap();
    assert_eq!(decoded, br#"{"ok": true}"#);
    assert!(decode_chunked_body(b"5\r\n{\"ok\"\r\n").is_none());
}

fn make_test_cfg(host: HookHost, state_dir: &Path, now_ms: u64) -> EvalConfig {
    EvalConfig {
        host,
        mode: HookMode::FillPool,
        port: 0,
        timeout_ms: DEFAULT_TIMEOUT_MS,
        ratio: DEFAULT_RATIO,
        state_dir: Some(state_dir.to_path_buf()),
        max_state_files: DEFAULT_MAX_STATE_FILES,
        now_ms,
        env: EvalEnv::default(),
    }
}

#[test]
fn response_is_error_detects_top_level_and_nested_errors() {
    assert!(response_is_error(
        json!({ "error": "dispatch failed" }).as_object().unwrap()
    ));
    assert!(!response_is_error(
        json!({ "error": "   " }).as_object().unwrap()
    ));
    assert!(response_is_error(
        json!({ "isError": true }).as_object().unwrap()
    ));
    assert!(response_is_error(
        json!({ "toolResponse": { "ok": false } })
            .as_object()
            .unwrap()
    ));
    assert!(response_is_error(
        json!({ "tool_response": { "isError": true } })
            .as_object()
            .unwrap()
    ));
    assert!(response_is_error(
        json!({ "toolResult": { "output": "{\"ok\":false}" } })
            .as_object()
            .unwrap()
    ));
    assert!(response_is_error(
        json!({ "toolResponse": { "output": { "isError": true } } })
            .as_object()
            .unwrap()
    ));
    assert!(!response_is_error(
        json!({ "toolResponse": { "ok": true, "jobId": "job_1" } })
            .as_object()
            .unwrap()
    ));
}

#[test]
fn extract_axon_job_response_parses_all_shapes() {
    let direct = json!({ "toolResponse": { "jobId": "job_1", "status": "queued" } });
    assert_eq!(
        extract_axon_job_response(direct.as_object().unwrap()),
        Some((Some("job_1".to_string()), Some("queued".to_string())))
    );

    let structured = json!({
        "tool_response": {
            "structuredContent": {
                "job": { "jobId": "job_2", "status": "completed" }
            }
        }
    });
    assert_eq!(
        extract_axon_job_response(structured.as_object().unwrap()),
        Some((Some("job_2".to_string()), Some("completed".to_string())))
    );

    let content_text = json!({
        "toolResult": {
            "content": [{ "type": "text", "text": "{\"jobId\":\"job_3\",\"status\":\"running\"}" }]
        }
    });
    assert_eq!(
        extract_axon_job_response(content_text.as_object().unwrap()),
        Some((Some("job_3".to_string()), Some("running".to_string())))
    );

    let output_json = json!({
        "toolResponse": {
            "output": "{\"job\":{\"job_id\":\"job_4\",\"status\":\"failed\"}}"
        }
    });
    assert_eq!(
        extract_axon_job_response(output_json.as_object().unwrap()),
        Some((Some("job_4".to_string()), Some("failed".to_string())))
    );

    let empty = json!({ "toolResponse": { "ok": true } });
    assert_eq!(extract_axon_job_response(empty.as_object().unwrap()), None);
}

#[test]
fn antigravity_stop_guard_lifecycle_and_escapes() {
    let dir = tempdir().unwrap();
    let now = 20_000_000_000u64;
    let cfg = make_test_cfg(HookHost::Antigravity, dir.path(), now);

    // Async dispatch via call_mcp_tool without toolResponse increments unpolled counter.
    let dispatch_evt = json!({
        "hookEventName": "PostToolUse",
        "conversationId": "conv-agy-1",
        "toolCall": {
            "name": "call_mcp_tool",
            "args": {
                "ServerName": "axon-rs_pool",
                "ToolName": "axon_dispatch",
                "Arguments": { "prompt": "check", "async": true }
            }
        }
    });
    assert_eq!(evaluate_event(Some(&dispatch_evt), &cfg), json!({}));

    // Escape hatches allow without consuming stop_nudged.
    let not_idle = json!({
        "hookEventName": "Stop",
        "conversationId": "conv-agy-1",
        "fullyIdle": false,
        "terminationReason": "NO_TOOL_CALL"
    });
    assert_eq!(evaluate_event(Some(&not_idle), &cfg), json!({}));

    let cont_active = json!({
        "hookEventName": "Stop",
        "conversationId": "conv-agy-1",
        "continuationActive": true,
        "fullyIdle": true
    });
    assert_eq!(evaluate_event(Some(&cont_active), &cfg), json!({}));

    let user_canceled = json!({
        "hookEventName": "Stop",
        "conversationId": "conv-agy-1",
        "terminationReason": "USER_CANCELED",
        "fullyIdle": true
    });
    assert_eq!(evaluate_event(Some(&user_canceled), &cfg), json!({}));

    // First real Stop triggers decision="continue" with axon wait + axon_job_status advice.
    let stop_evt = json!({
        "hookEventName": "Stop",
        "conversationId": "conv-agy-1",
        "terminationReason": "NO_TOOL_CALL",
        "fullyIdle": true
    });
    let first_stop = evaluate_event(Some(&stop_evt), &cfg);
    assert_eq!(
        first_stop.get("decision").and_then(Value::as_str),
        Some("continue")
    );
    let reason = first_stop
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or("");
    assert!(reason.contains("axon_job_status"));
    assert!(reason.contains("axon wait"));

    // Second consecutive Stop is allowed (stop_nudged == true).
    assert_eq!(evaluate_event(Some(&stop_evt), &cfg), json!({}));

    // Polling axon_job_status clears unpolled pending dispatch in a fresh session.
    let dispatch_evt2 = json!({
        "hookEventName": "PostToolUse",
        "conversationId": "conv-agy-2",
        "toolCall": {
            "name": "call_mcp_tool",
            "args": {
                "ServerName": "axon-rs_pool",
                "ToolName": "axon_dispatch",
                "Arguments": { "prompt": "check", "async": true }
            }
        }
    });
    assert_eq!(evaluate_event(Some(&dispatch_evt2), &cfg), json!({}));

    let poll_evt = json!({
        "hookEventName": "PostToolUse",
        "conversationId": "conv-agy-2",
        "toolCall": {
            "name": "call_mcp_tool",
            "args": {
                "ServerName": "axon-rs_pool",
                "ToolName": "axon_job_status",
                "Arguments": { "jobId": "job_99" }
            }
        }
    });
    assert_eq!(evaluate_event(Some(&poll_evt), &cfg), json!({}));

    let stop_evt2 = json!({
        "hookEventName": "Stop",
        "conversationId": "conv-agy-2",
        "terminationReason": "NO_TOOL_CALL",
        "fullyIdle": true
    });
    assert_eq!(evaluate_event(Some(&stop_evt2), &cfg), json!({}));
}

#[test]
fn codex_stop_guard_tracks_pending_job_id_until_terminal() {
    let dir = tempdir().unwrap();
    let now = 20_000_000_000u64;
    let cfg = make_test_cfg(HookHost::Codex, dir.path(), now);

    let dispatch_evt = json!({
        "hook_event_name": "PostToolUse",
        "session_id": "sess-codex-1",
        "tool_name": "mcp__axon__axon_dispatch",
        "tool_input": { "prompt": "work", "async": true },
        "tool_response": { "jobId": "job_42", "status": "queued" }
    });
    assert_eq!(evaluate_event(Some(&dispatch_evt), &cfg), json!({}));

    let stop_evt = json!({
        "hook_event_name": "Stop",
        "session_id": "sess-codex-1"
    });
    let blocked = evaluate_event(Some(&stop_evt), &cfg);
    assert_eq!(
        blocked.get("decision").and_then(Value::as_str),
        Some("block")
    );
    let reason = blocked.get("reason").and_then(Value::as_str).unwrap_or("");
    assert!(reason.contains("job_42"));
    assert!(reason.contains("axon_job_status"));

    // Non-terminal status poll resets stop_nudged while keeping job_42 pending.
    let running_poll = json!({
        "hook_event_name": "PostToolUse",
        "session_id": "sess-codex-1",
        "tool_name": "mcp__axon__axon_job_status",
        "tool_input": { "jobId": "job_42" },
        "tool_response": { "jobId": "job_42", "status": "running" }
    });
    assert_eq!(evaluate_event(Some(&running_poll), &cfg), json!({}));
    let blocked_again = evaluate_event(Some(&stop_evt), &cfg);
    assert_eq!(
        blocked_again.get("decision").and_then(Value::as_str),
        Some("block")
    );

    // Terminal status poll clears job_42 and allows Stop.
    let done_poll = json!({
        "hook_event_name": "PostToolUse",
        "session_id": "sess-codex-1",
        "tool_name": "mcp__axon__axon_job_status",
        "tool_input": { "jobId": "job_42" },
        "tool_response": { "jobId": "job_42", "status": "completed" }
    });
    assert_eq!(evaluate_event(Some(&done_poll), &cfg), json!({}));
    assert_eq!(evaluate_event(Some(&stop_evt), &cfg), json!({}));
}

#[test]
fn axon_worker_worktree_stamp_bypasses_hooks_safely() {
    let dir = tempdir().unwrap();
    let env = EvalEnv {
        axon_hook_off: false,
        axon_worker: false,
        pool_port: None,
        state_dir_override: None,
        cwd: None,
    };

    let wt_ok = dir.path().join("wt_job_abc123");
    let repo_ok = wt_ok.join("repo");
    let nested_ok = repo_ok.join("crates").join("a");
    fs::create_dir_all(&nested_ok).unwrap();
    fs::write(
        wt_ok.join(WORKTREE_OWNER_STAMP_FILE),
        json!({
            "attemptId": "job_abc123",
            "worktreePath": repo_ok.to_string_lossy(),
        })
        .to_string(),
    )
    .unwrap();

    let repo_ok_str = repo_ok.to_string_lossy().to_string();
    let nested_ok_str = nested_ok.to_string_lossy().to_string();

    assert!(is_child_or_bypassed(
        json!({ "cwd": repo_ok_str }).as_object().unwrap(),
        &env
    ));
    assert!(is_child_or_bypassed(
        json!({ "cwd": nested_ok_str }).as_object().unwrap(),
        &env
    ));
    assert!(is_child_or_bypassed(
        json!({ "workspacePaths": [repo_ok_str] })
            .as_object()
            .unwrap(),
        &env
    ));

    // Missing stamp file.
    let repo_nostamp = dir.path().join("wt_job_nostamp").join("repo");
    fs::create_dir_all(&repo_nostamp).unwrap();
    assert!(!is_child_or_bypassed(
        json!({ "cwd": repo_nostamp.to_string_lossy() })
            .as_object()
            .unwrap(),
        &env
    ));

    // Malformed stamp: missing attemptId.
    let wt_badfields = dir.path().join("wt_job_badfields");
    let repo_badfields = wt_badfields.join("repo");
    fs::create_dir_all(&repo_badfields).unwrap();
    fs::write(
        wt_badfields.join(WORKTREE_OWNER_STAMP_FILE),
        json!({ "worktreePath": repo_badfields.to_string_lossy() }).to_string(),
    )
    .unwrap();
    assert!(!is_child_or_bypassed(
        json!({ "cwd": repo_badfields.to_string_lossy() })
            .as_object()
            .unwrap(),
        &env
    ));

    // Malformed stamp: invalid JSON.
    let wt_badjson = dir.path().join("wt_job_badjson");
    let repo_badjson = wt_badjson.join("repo");
    fs::create_dir_all(&repo_badjson).unwrap();
    fs::write(
        wt_badjson.join(WORKTREE_OWNER_STAMP_FILE),
        "{not valid json",
    )
    .unwrap();
    assert!(!is_child_or_bypassed(
        json!({ "cwd": repo_badjson.to_string_lossy() })
            .as_object()
            .unwrap(),
        &env
    ));

    // ParentDir traversal rejected.
    let traversal = repo_ok.join("..").join("repo");
    assert!(!is_child_or_bypassed(
        json!({ "cwd": traversal.to_string_lossy() })
            .as_object()
            .unwrap(),
        &env
    ));

    // Regular worktree path without wt_*/repo + stamp.
    assert!(!is_child_or_bypassed(
        json!({ "cwd": ".local/worktrees/e-line" })
            .as_object()
            .unwrap(),
        &env
    ));

    // Stamp path passed only in toolCall.args.Path must NOT trigger bypass.
    assert!(!is_child_or_bypassed(
        json!({
            "toolCall": {
                "name": "edit_file",
                "args": {
                    "Path": repo_ok.join("src").join("lib.rs").to_string_lossy()
                }
            }
        })
        .as_object()
        .unwrap(),
        &env
    ));
}

#[test]
fn record_waited_jobs_clears_pending_and_unpolled() {
    let dir = tempdir().unwrap();
    let now_ms = 30_000_000_000u64;
    let seeded = SessionState {
        axon_dispatches: 2,
        subagent_allowed: 0,
        unpolled_async_dispatches: 1,
        pending_job_ids: vec!["j1".into(), "j2".into()],
        last_axon_activity_at: now_ms,
        stop_nudged: true,
        updated_at: now_ms,
    };
    save_state(
        dir.path(),
        "sess-wait",
        &seeded,
        now_ms,
        DEFAULT_MAX_STATE_FILES,
    );

    record_waited_jobs(dir.path(), "sess-wait", &["j1".into()], now_ms + 10);
    let after_first = load_state(dir.path(), "sess-wait", now_ms + 10);
    assert_eq!(after_first.pending_job_ids, vec!["j2".to_string()]);
    assert_eq!(after_first.unpolled_async_dispatches, 0);
    assert!(!after_first.stop_nudged);

    record_waited_jobs(dir.path(), "sess-wait", &["j2".into()], now_ms + 20);
    let after_second = load_state(dir.path(), "sess-wait", now_ms + 20);
    assert!(after_second.pending_job_ids.is_empty());
    assert_eq!(after_second.unpolled_async_dispatches, 0);

    let cfg = make_test_cfg(HookHost::Codex, dir.path(), now_ms + 30);
    let stop_evt = json!({
        "hook_event_name": "Stop",
        "session_id": "sess-wait"
    });
    assert_eq!(evaluate_event(Some(&stop_evt), &cfg), json!({}));
}

#[test]
fn strict_workspace_boundary_allows_outside_files_across_all_tools() {
    let roots = vec![PathBuf::from(r"D:\DSH program\axon-rs")];
    let cwd = Path::new(r"D:\DSH program\axon-rs");

    for outside in [
        r"C:\Users\Administrator\Desktop\launch.cmd",
        r"C:\Users\Administrator\Desktop\report.html",
        r"D:\DSH program\axon-rs-other\src\lib.rs",
    ] {
        assert!(
            !is_dev_code_path_in_workspace(outside, false, &roots, Some(cwd)),
            "expected outside path allowed: {outside}"
        );
        assert!(
            inspect_strict_source_edit_in_workspace(
                "edit_file",
                Some(&json!({ "Path": outside })),
                &roots,
                Some(cwd),
            )
            .is_none(),
            "expected edit_file allowed for {outside}"
        );
        assert!(
            inspect_strict_source_edit_in_workspace(
                "write_file",
                Some(&json!({ "Path": outside })),
                &roots,
                Some(cwd),
            )
            .is_none(),
            "expected write_file allowed for {outside}"
        );
        let patch = format!("*** Begin Patch\n*** Update File: {outside}\n@@\n");
        assert!(
            inspect_strict_source_edit_in_workspace(
                "apply_patch",
                Some(&json!({ "patch": patch })),
                &roots,
                Some(cwd),
            )
            .is_none(),
            "expected apply_patch allowed for {outside}"
        );
        for cmd in [
            format!("echo hi > \"{outside}\""),
            format!("Set-Content -Path \"{outside}\" -Value 'ok'"),
            format!("python -c \"open(r'{outside}', 'w').write('ok')\""),
            format!("[System.IO.File]::WriteAllText('{outside}', 'ok')"),
        ] {
            assert!(
                inspect_strict_source_edit_in_workspace(
                    "run_command",
                    Some(&json!({ "CommandLine": cmd })),
                    &roots,
                    Some(cwd),
                )
                .is_none(),
                "expected shell command allowed for outside path ({outside}): {cmd}"
            );
        }
    }
}

#[test]
fn strict_workspace_boundary_blocks_in_repo_and_allows_escaping_relative() {
    let roots = vec![PathBuf::from(r"D:\DSH program\axon-rs")];
    let cwd = Path::new(r"D:\DSH program\axon-rs");

    for blocked in [
        "d:/dsh program/axon-rs/src/lib.rs",
        r"D:\DSH program\axon-rs\crates\axon-cli\src\main.rs",
        "src/main.rs",
        ".local/runs/x/../../src/main.rs",
    ] {
        assert!(
            is_dev_code_path_in_workspace(blocked, false, &roots, Some(cwd)),
            "expected in-repo path blocked: {blocked}"
        );
        assert!(
            inspect_strict_source_edit_in_workspace(
                "edit_file",
                Some(&json!({ "Path": blocked })),
                &roots,
                Some(cwd),
            )
            .is_some(),
            "expected edit_file blocked for {blocked}"
        );
    }

    // Escaping relative path from cwd lands outside workspace -> allowed.
    assert!(
        !is_dev_code_path_in_workspace("../axon-rs-other/src/lib.rs", false, &roots, Some(cwd)),
        "expected escaping relative path allowed"
    );
    assert!(
        inspect_strict_source_edit_in_workspace(
            "edit_file",
            Some(&json!({ "Path": "../axon-rs-other/src/lib.rs" })),
            &roots,
            Some(cwd),
        )
        .is_none()
    );

    // Empty workspace_roots remains conservative (blocks).
    assert!(is_dev_code_path_in_workspace(
        r"C:\Users\Administrator\Desktop\launch.cmd",
        false,
        &[],
        Some(cwd),
    ));
    assert!(
        inspect_strict_source_edit_in_workspace(
            "write_file",
            Some(&json!({ "Path": r"C:\Users\Administrator\Desktop\launch.cmd" })),
            &[],
            Some(cwd),
        )
        .is_some()
    );
}

#[test]
fn extract_workspace_roots_resolves_git_root_from_nested_cwd() {
    let outer = tempdir().unwrap();
    let repo = outer.path().join("repo");
    let crate_a = repo.join("crates").join("a");
    let crate_b_src = repo.join("crates").join("b").join("src");
    fs::create_dir_all(repo.join(".git")).unwrap();
    fs::create_dir_all(&crate_a).unwrap();
    fs::create_dir_all(&crate_b_src).unwrap();

    let evt = json!({
        "cwd": crate_a.to_string_lossy()
    });
    let (roots, effective_cwd) = extract_workspace_roots(evt.as_object().unwrap(), None);
    assert_eq!(roots, vec![repo.clone()]);
    assert_eq!(effective_cwd.as_deref(), Some(crate_a.as_path()));

    let sibling_crate_file = crate_b_src.join("lib.rs");
    assert!(
        inspect_strict_source_edit_in_workspace(
            "edit_file",
            Some(&json!({ "Path": sibling_crate_file.to_string_lossy() })),
            &roots,
            effective_cwd.as_deref(),
        )
        .is_some(),
        "expected sibling crate file inside git root to be blocked"
    );

    for outside_name in ["desktop.cmd", "index.html"] {
        let outside_file = outer.path().join(outside_name);
        assert!(
            inspect_strict_source_edit_in_workspace(
                "write_file",
                Some(&json!({ "Path": outside_file.to_string_lossy() })),
                &roots,
                effective_cwd.as_deref(),
            )
            .is_none(),
            "expected outside tempdir file {outside_name} to be allowed"
        );
    }
}

#[test]
fn pool_probe_zero_healthy_free_writer_fails_open_for_strict_edit_but_keeps_readonly_gate() {
    let body = json!({
        "ok": true,
        "activeJobs": 0,
        "freeReadonlyIdle": 2,
        "freeWriterIdle": 3,
        "healthyFreeWriterIdle": 0,
        "pool": {
            "readyForDispatch": true,
            "maxGlobalConcurrency": 12,
            "globalInFlight": 0
        }
    });
    let probe = parse_pool_probe_json(&body);
    assert!(probe.ready);
    assert_eq!(probe.free_slots, 12);
    assert_eq!(probe.free_writer_slots, Some(0));
    assert_eq!(probe.free_readonly_slots, Some(2));
    assert!(
        !has_free_slots_for(&probe, true),
        "strict edit gate must fail open when healthyFreeWriterIdle == 0"
    );
    assert!(
        has_free_slots_for(&probe, false),
        "non-strict subagent gate must still see freeReadonlyIdle == 2"
    );
}

#[test]
fn pool_probe_positive_healthy_free_writer_enables_strict_edit_gate() {
    let body = json!({
        "ok": true,
        "activeJobs": 1,
        "freeReadonlyIdle": 4,
        "freeWriterIdle": 3,
        "healthyFreeWriterIdle": 2,
        "pool": {
            "readyForDispatch": true,
            "maxGlobalConcurrency": 12,
            "globalInFlight": 1
        }
    });
    let probe = parse_pool_probe_json(&body);
    assert!(probe.ready);
    assert_eq!(probe.free_writer_slots, Some(2));
    assert!(has_free_slots_for(&probe, true));
    assert!(has_free_slots_for(&probe, false));
}

#[test]
fn pool_probe_legacy_status_json_falls_back_to_global_free_slots() {
    let body_with_capacity = json!({
        "ok": true,
        "activeJobs": 3,
        "pool": {
            "readyForDispatch": true,
            "maxGlobalConcurrency": 10,
            "globalInFlight": 2
        }
    });
    let probe = parse_pool_probe_json(&body_with_capacity);
    assert_eq!(probe.free_slots, 7);
    assert_eq!(probe.free_writer_slots, None);
    assert_eq!(probe.free_readonly_slots, None);
    assert!(has_free_slots_for(&probe, true));
    assert!(has_free_slots_for(&probe, false));

    let body_full = json!({
        "ok": true,
        "activeJobs": 10,
        "pool": {
            "readyForDispatch": true,
            "maxGlobalConcurrency": 10,
            "globalInFlight": 4
        }
    });
    let full_probe = parse_pool_probe_json(&body_full);
    assert_eq!(full_probe.free_slots, 0);
    assert!(!has_free_slots_for(&full_probe, true));
    assert!(!has_free_slots_for(&full_probe, false));
}
