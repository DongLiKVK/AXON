//! Black-box CLI tests for `axon mcp` over stdio JSON-RPC 2.0.

use serde_json::{Value, json};
use std::process::{Command, Stdio};
use std::{fs, io::Write, path::Path};
use tempfile::tempdir;

fn run_mcp(workspace: &Path, msgs: &[Value]) -> Vec<Value> {
    run_profile(workspace, &[], msgs)
}

fn run_profile(workspace: &Path, options: &[&str], msgs: &[Value]) -> Vec<Value> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args(["mcp", "--workspace"])
        .arg(workspace)
        .args(options)
        .env_remove("AXON_WORKER")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    for msg in msgs {
        writeln!(stdin, "{msg}").unwrap();
    }
    drop(stdin);
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn handshake_msgs(ver: &str, client: &str) -> Vec<Value> {
    vec![
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":ver,"capabilities":{},"clientInfo":{"name":client,"version":"0.1.0"}}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":2,"method":"ping"}),
        json!({"jsonrpc":"2.0","id":3,"method":"tools/list"}),
    ]
}

fn assert_handshake(resps: &[Value]) {
    assert_eq!(resps[0]["jsonrpc"], "2.0");
    assert_eq!(resps[0]["id"], 1);
    let init = &resps[0]["result"];
    assert!(matches!(
        init["protocolVersion"].as_str(),
        Some("2025-11-25" | "2025-06-18")
    ));
    let inst = init["instructions"].as_str().unwrap();
    for kw in ["axon_dispatch", "axon_scan", "free_pool"] {
        assert!(inst.contains(kw), "missing {kw}: {inst}");
    }
    assert_eq!(resps[1]["id"], 2);
    assert!(resps[1].get("error").is_none() && resps[1].get("result").is_some());
    assert_eq!(resps[2]["id"], 3);
    let tool_items = resps[2]["result"]["tools"].as_array().unwrap();
    let tools: Vec<&str> = tool_items
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    for name in [
        "axon_status",
        "axon_scan",
        "axon_dispatch",
        "axon_job_status",
        "axon_phase",
    ] {
        assert!(tools.contains(&name), "missing tool {name}: {tools:?}");
    }
    for tool in tool_items {
        let name = tool["name"].as_str().unwrap();
        let out_schema = &tool["outputSchema"];
        assert_eq!(out_schema["type"], "object", "{name} outputSchema.type");
        assert!(
            out_schema["properties"].is_object(),
            "{name} outputSchema.properties"
        );
        assert!(
            !out_schema["required"]
                .as_array()
                .expect("outputSchema required")
                .is_empty(),
            "{name} outputSchema.required"
        );
        let ann = &tool["annotations"];
        match name {
            "axon_status" | "axon_scan" | "axon_job_status" => {
                assert_eq!(ann["readOnlyHint"], true, "{name}");
                assert_eq!(ann["destructiveHint"], false, "{name}");
                assert_eq!(ann["openWorldHint"], false, "{name}");
            }
            "axon_dispatch" | "axon_phase" => {
                assert_eq!(ann["readOnlyHint"], false, "{name}");
                assert_eq!(ann["destructiveHint"], false, "{name}");
                assert_eq!(ann["openWorldHint"], true, "{name}");
                if name == "axon_phase" {
                    let alts = tool["inputSchema"]["oneOf"].as_array().unwrap();
                    assert_eq!(alts.len(), 3, "axon_phase must expose tasks/plan/loop");
                    assert_eq!(alts[2]["properties"]["mode"]["enum"], json!(["loop"]));
                    assert_eq!(alts[2]["properties"]["maxLaps"]["minimum"], 1);
                    assert_eq!(alts[2]["properties"]["maxLaps"]["maximum"], 5);
                }
            }
            other => panic!("unexpected tool {other}"),
        }
    }
}

fn parse_call(resp: &Value, id: i64) -> (&str, bool) {
    assert_eq!(resp["jsonrpc"], "2.0");
    assert_eq!(resp["id"], id);
    assert!(resp.get("error").is_none(), "rpc error: {resp}");
    let r = &resp["result"];
    let is_err = r["isError"].as_bool().expect("isError bool");
    let item = &r["content"].as_array().expect("content array")[0];
    assert_eq!(item["type"], "text");
    (item["text"].as_str().expect("text str"), is_err)
}

#[test]
fn mcp_offline_scan_reject_and_dispatch_without_pool() {
    let dir = tempdir().unwrap();
    fs::create_dir_all(dir.path().join("src")).unwrap();
    fs::create_dir_all(dir.path().join("target")).unwrap();
    fs::write(
        dir.path().join("src").join("lib.rs"),
        "pub const X: &str = \"needle\";\n",
    )
    .unwrap();
    fs::write(dir.path().join(".env"), "SECRET=needle\n").unwrap();
    fs::write(dir.path().join("target").join("out.txt"), "cached needle\n").unwrap();

    let mut msgs = handshake_msgs("2025-11-25", "client-a");
    msgs.extend([
        json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"axon_scan","arguments":{"query":"needle"}}}),
        json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"axon_scan","arguments":{"query":"needle","files":["../bad"]}}}),
        json!({"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"axon_dispatch","arguments":{"prompt":"offline check"}}}),
    ]);
    let resps = run_mcp(dir.path(), &msgs);
    assert_eq!(
        resps.len(),
        6,
        "notifications/initialized must emit no response"
    );
    assert_handshake(&resps);
    assert_eq!(resps[0]["result"]["protocolVersion"], "2025-11-25");

    let (scan_text, scan_err) = parse_call(&resps[3], 4);
    let norm = scan_text.replace('\\', "/");
    assert!(
        !scan_err && norm.contains("src/lib.rs") && norm.contains("needle"),
        "{scan_text}"
    );
    assert!(
        !norm.contains(".env") && !norm.contains("target/") && !norm.contains("SECRET"),
        "{scan_text}"
    );
    let scan_sc = &resps[3]["result"]["structuredContent"];
    assert_eq!(scan_sc["text"], scan_text);
    assert_eq!(scan_sc["truncated"], false);
    assert_eq!(scan_sc["lineCount"], scan_text.lines().count());

    assert!(
        resps[4].get("error").is_some() || parse_call(&resps[4], 5).1,
        "must reject ../bad: {}",
        resps[4]
    );
    if resps[4].get("error").is_none() {
        assert!(resps[4]["result"].get("structuredContent").is_none());
    }
    assert!(
        parse_call(&resps[5], 6).1,
        "dispatch without pool must set isError=true: {}",
        resps[5]
    );
    assert!(resps[5]["result"].get("structuredContent").is_none());
}

#[test]
fn mcp_second_client_protocol_version_2025_06_18() {
    let dir = tempdir().unwrap();
    let mut msgs = handshake_msgs("2025-06-18", "client-b");
    msgs.push(json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"axon_status","arguments":{}}}));
    let resps = run_mcp(dir.path(), &msgs);
    assert_eq!(
        resps.len(),
        4,
        "notifications/initialized must emit no response"
    );
    assert_handshake(&resps);
    assert_eq!(resps[0]["result"]["protocolVersion"], "2025-06-18");
    let (status_text, status_err) = parse_call(&resps[3], 4);
    assert!(!status_err, "axon_status failed: {}", resps[3]);
    let status_parsed: Value = serde_json::from_str(status_text).unwrap();
    let status_sc = &resps[3]["result"]["structuredContent"];
    assert_eq!(status_sc, &status_parsed);
    assert!(status_sc["mode"].is_string());
    assert!(status_sc["readyForDispatch"].is_boolean());
}

#[test]
fn session_and_turn_hooks_repeat_the_policy_without_echoing_prompts() {
    let dir = tempdir().unwrap();
    let handshake = run_mcp(dir.path(), &handshake_msgs("2025-11-25", "session"));
    for (event, source) in [
        ("SessionStart", "startup"),
        ("SessionStart", "resume"),
        ("SessionStart", "compact"),
        ("UserPromptSubmit", ""),
    ] {
        let event_json = json!({"hook_event_name":event,"source":source,"prompt":"do-not-forward"});
        let response = run_profile(dir.path(), &["--hook"], &[event_json]);
        assert_eq!(response[0]["hookSpecificOutput"]["hookEventName"], event);
        assert_eq!(
            response[0]["hookSpecificOutput"]["additionalContext"],
            handshake[0]["result"]["instructions"]
        );
        assert!(!response[0].to_string().contains("do-not-forward"));
    }
    let child = run_profile(
        dir.path(),
        &["--hook"],
        &[json!({"hook_event_name":"UserPromptSubmit","agent_id":"child"})],
    );
    assert!(!child[0].to_string().contains("axon_dispatch"));
}

#[test]
fn worker_can_scan_but_cannot_delegate() {
    let dir = tempdir().unwrap();
    let mut msgs = handshake_msgs("2025-11-25", "worker");
    msgs.push(json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"axon_dispatch","arguments":{"prompt":"nested"}}}));
    let replies = run_profile(dir.path(), &["--worker"], &msgs);
    let tools = replies[2]["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "axon_scan");
    assert_eq!(tools[0]["annotations"]["readOnlyHint"], true);
    assert_eq!(tools[0]["annotations"]["openWorldHint"], false);
    assert_eq!(replies[3]["error"]["code"], -32602);
}

#[test]
fn no_override_of_tier_workspace_or_isolation_no_foreign_jobs() {
    let dir = tempdir().unwrap();
    let mut msgs = handshake_msgs("2025-11-25", "restricted");
    for args in [
        json!({"prompt":"x","maxCostTier":"paid_high"}),
        json!({"prompt":"x","workspaceKey":"elsewhere"}),
        json!({"prompt":"x","role":"writer","ownedFiles":["a.rs"],"isolation":"default"}),
        json!({"prompt":"x","role":"writer","ownedFiles":["../escape"]}),
        json!({"prompt":"x","role":"writer","ownedFiles":[]}),
        json!({"prompt":"x","role":"writer","ownedFiles":[".git/config"]}),
        json!({"prompt":"x","role":"writer","ownedFiles":["a.rs","A.rs"]}),
    ] {
        msgs.push(json!({"jsonrpc":"2.0","id":msgs.len(),"method":"tools/call","params":{"name":"axon_dispatch","arguments":args}}));
    }
    msgs.push(json!({"jsonrpc":"2.0","id":msgs.len(),"method":"tools/call","params":{"name":"axon_job_status","arguments":{"jobId":"foreign"}}}));
    let replies = run_profile(dir.path(), &["--pool-port", "1", "--allow-writer"], &msgs);
    assert_eq!(replies.len(), msgs.len() - 1);
    for reply in &replies[3..] {
        assert_eq!(reply["result"]["isError"], true);
        assert!(!reply.to_string().contains("connect 127"));
    }
}

#[test]
fn generated_entry_runs_in_an_unrelated_project_with_spaces() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("another project");
    fs::create_dir(&dir).unwrap();
    let config = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args(["mcp", "--config", "--workspace"])
        .arg(&dir)
        .args(["--pool-port", "4770", "--allow-writer"])
        .env_remove("AXON_WORKER")
        .env("AXON_MCP_TOKEN", "not-in-config")
        .output()
        .unwrap();
    assert!(config.status.success());
    let cfg: Value = serde_json::from_slice(&config.stdout).unwrap();
    assert!(!cfg.to_string().contains("not-in-config"));
    let server = &cfg["mcpServers"]["axon"];
    let output = Command::new(server["command"].as_str().unwrap())
        .args(
            server["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap()),
        )
        .current_dir(temp.path())
        .env_remove("AXON_WORKER")
        .arg("--instructions")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains("free_pool")
    );
}

#[test]
fn bounded_scan_rejects_sensitive_explicit_files_and_truncates_utf8() {
    let tmp = tempdir().unwrap();
    let mut msgs = handshake_msgs("2025-11-25", "read-only");
    for path in [
        "app.env.local",
        "db.tfstate",
        "password.txt",
        "credentials.json",
        "kubeconfig",
        "key.pem",
        "id_rsa",
        ".env",
    ] {
        fs::write(tmp.path().join(path), "do-not-share").unwrap();
        msgs.push(json!({"jsonrpc":"2.0","id":msgs.len(),"method":"tools/call","params":{"name":"axon_scan","arguments":{"files":[path]}}}));
    }
    fs::write(
        tmp.path().join("large.rs"),
        format!("{}\n", "汉".repeat(200)).repeat(50),
    )
    .unwrap();
    msgs.push(json!({"jsonrpc":"2.0","id":msgs.len(),"method":"tools/call","params":{"name":"axon_scan","arguments":{"query":"汉"}}}));
    let res = run_mcp(tmp.path(), &msgs);
    assert_eq!(res.len(), msgs.len() - 1);
    for reply in &res[3..res.len() - 1] {
        assert_eq!(reply["result"]["isError"], true);
        assert!(reply["result"].get("structuredContent").is_none());
        assert!(!reply.to_string().contains("do-not-share"));
    }
    let last_result = &res.last().unwrap()["result"];
    let output = last_result["content"][0]["text"].as_str().unwrap();
    assert!(output.contains("[truncated]") && output.len() <= 8192);
    assert!(output.contains("large.rs:1: 汉"));
    let sc = &last_result["structuredContent"];
    assert_eq!(sc["text"], output);
    assert_eq!(sc["truncated"], true);
    assert_eq!(sc["lineCount"], output.lines().count());
}

#[test]
fn client_cannot_enable_writers_or_reduce_the_security_minimum() {
    let tmp = tempdir().unwrap();
    let mut msgs = handshake_msgs("2025-11-25", "readonly");
    msgs.push(json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"axon_dispatch","arguments":{"role":"writer","prompt":"x","ownedFiles":["foo.rs"]}}}));
    let replies = run_profile(tmp.path(), &["--pool-port", "1"], &msgs);
    let (text, err) = parse_call(&replies[3], 4);
    assert!(err && text.contains("--allow-writer"));
    let p = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args(["mcp", "--workspace"])
        .arg(tmp.path())
        .args(["--min-security", "L3", "--pool-port", "1"])
        .env_remove("AXON_WORKER")
        .output()
        .unwrap();
    assert!(!p.status.success());
}
