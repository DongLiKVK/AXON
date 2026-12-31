use axon_pool::http_writer::search::{
    DEFAULT_LIST_MAX_ENTRIES, DEFAULT_SEARCH_MAX_MATCHES, MAX_LIST_MAX_ENTRIES,
    MAX_SEARCH_MAX_MATCHES, handle_list_files, handle_search_text,
};
use axon_pool::http_writer::{
    DEFAULT_INITIAL_FILE_BYTES, DEFAULT_INITIAL_TOTAL_BYTES, HARD_MAX_INITIAL_FILE_BYTES,
    HARD_MAX_INITIAL_TOTAL_BYTES, HttpWriterConfig, build_writer_tools, run_http_tool_writer,
};
use axon_pool::scheduler_writer_policy::{
    FAST_LANE_MAX_FILES, FAST_LANE_MAX_TOTAL_BYTES, SCOPED_WRITER_MAX_FILES,
    prefers_http_writer_fast_lane, prefers_http_writer_fast_lane_with_bytes,
};
use axon_security::l0_redact::OutboundSecretPolicy;
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use tempfile::TempDir;

fn try_create_file_symlink(target: &Path, link: &Path) -> bool {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link).is_ok()
    }
    #[cfg(windows)]
    {
        match std::os::windows::fs::symlink_file(target, link) {
            Ok(()) => true,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => false,
            Err(err) if err.raw_os_error() == Some(1314) => false, // ERROR_PRIVILEGE_NOT_HELD
            Err(_) => false,
        }
    }
}

fn try_create_dir_symlink(target: &Path, link: &Path) -> bool {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link).is_ok()
    }
    #[cfg(windows)]
    {
        match std::os::windows::fs::symlink_dir(target, link) {
            Ok(()) => true,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => false,
            Err(err) if err.raw_os_error() == Some(1314) => false, // ERROR_PRIVILEGE_NOT_HELD
            Err(_) => false,
        }
    }
}

fn write_file(root: &Path, rel: &str, contents: &[u8]) {
    let full = root.join(rel);
    if let Some(parent) = full.parent() {
        fs::create_dir_all(parent).expect("create parent dirs");
    }
    fs::write(full, contents).expect("write test file");
}

struct MockServer {
    addr: SocketAddr,
    recorded: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockServer {
    fn start(responses: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let addr = listener.local_addr().expect("mock addr");
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let rec = Arc::clone(&recorded);
        let st = Arc::clone(&stop);
        let mut queue: VecDeque<Value> = responses.into();
        let handle = thread::spawn(move || {
            for stream in listener.incoming() {
                if st.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(mut stream) = stream else { break };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let Some(body) = read_http_body(&mut stream) else {
                    continue;
                };
                if let Ok(val) = serde_json::from_slice::<Value>(&body) {
                    rec.lock().expect("lock recorded").push(val);
                }
                let payload = queue
                    .pop_front()
                    .unwrap_or_else(|| text_resp("done"))
                    .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });
        Self {
            addr,
            recorded,
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    fn recorded(&self) -> Vec<Value> {
        self.recorded.lock().expect("lock recorded").clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_body(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let header_str = std::str::from_utf8(&buf[..header_end]).ok()?;
    let mut content_len = 0usize;
    for line in header_str.lines() {
        if let Some((k, v)) = line.split_once(':')
            && k.eq_ignore_ascii_case("content-length")
        {
            content_len = v.trim().parse().ok()?;
        }
    }
    while buf.len() < header_end + content_len {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some(buf[header_end..buf.len().min(header_end + content_len)].to_vec())
}

fn tool_resp(calls: &[(&str, &str, Value)]) -> Value {
    let arr: Vec<Value> = calls
        .iter()
        .map(|(id, name, args)| {
            json!({
                "id": id,
                "type": "function",
                "function": {
                    "name": name,
                    "arguments": args.to_string()
                }
            })
        })
        .collect();
    json!({
        "id": "chatcmpl-tool",
        "model": "mock-writer",
        "choices": [{
            "index": 0,
            "finish_reason": "tool_calls",
            "message": {
                "role": "assistant",
                "content": null,
                "tool_calls": arr
            }
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20 }
    })
}

fn text_resp(content: &str) -> Value {
    json!({
        "id": "chatcmpl-text",
        "model": "mock-writer",
        "choices": [{
            "index": 0,
            "finish_reason": "stop",
            "message": {
                "role": "assistant",
                "content": content
            }
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15 }
    })
}

#[test]
fn build_writer_tools_registers_search_text_and_list_files() {
    let without = build_writer_tools(false);
    let names_without: Vec<&str> = without
        .iter()
        .map(|t| t["function"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names_without,
        vec![
            "read_file",
            "edit_file",
            "search_text",
            "list_files",
            "file_outline",
            "find_symbol"
        ]
    );
    assert_eq!(
        without[2]["function"]["parameters"]["required"],
        json!(["query"])
    );
    assert_eq!(
        without[2]["function"]["parameters"]["properties"]["maxMatches"]["maximum"],
        json!(MAX_SEARCH_MAX_MATCHES)
    );
    assert_eq!(
        without[3]["function"]["parameters"]["properties"]["maxEntries"]["maximum"],
        json!(MAX_LIST_MAX_ENTRIES)
    );

    let with = build_writer_tools(true);
    let names_with: Vec<&str> = with
        .iter()
        .map(|t| t["function"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names_with,
        vec![
            "read_file",
            "edit_file",
            "search_text",
            "list_files",
            "file_outline",
            "find_symbol",
            "run_verify"
        ]
    );
}

#[test]
fn search_text_matches_sorted_skips_noise_and_binary_and_scopes_path() {
    let dir = TempDir::new().unwrap();
    let canon = dir.path().canonicalize().unwrap();

    write_file(
        &canon,
        "src/b.rs",
        b"pub fn alpha() {}\n// needle_token B\n",
    );
    write_file(&canon, "src/a.rs", b"// needle_token A\nlet x = 1;\n");
    write_file(&canon, "docs/note.md", b"docs needle_token\n");
    write_file(&canon, ".git/config", b"needle_token git\n");
    write_file(&canon, "target/out.txt", b"needle_token target\n");
    write_file(&canon, "node_modules/pkg/index.js", b"needle_token nm\n");
    write_file(&canon, ".venv/lib/mod.py", b"needle_token venv\n");
    write_file(&canon, "src/bin.dat", b"needle_token\x00binary");
    write_file(&canon, "src/invalid.txt", b"needle_token\xff\xfe");

    let mut hits = 0u32;
    let mut cats = Vec::new();
    let all = handle_search_text(
        &canon,
        &json!({ "query": "needle_token" }),
        OutboundSecretPolicy::Block,
        &mut hits,
        &mut cats,
    );
    assert_eq!(all["ok"], true);
    assert_eq!(all["matchCount"], 3);
    assert_eq!(all["truncated"], false);
    let paths: Vec<(&str, u64)> = all["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| (m["path"].as_str().unwrap(), m["line"].as_u64().unwrap()))
        .collect();
    assert_eq!(
        paths,
        vec![("docs/note.md", 1), ("src/a.rs", 1), ("src/b.rs", 2)]
    );

    // Literal substring semantics (regex metacharacters are matched literally)
    write_file(&canon, "src/regex.txt", b"a.*b literal\naXXb not match\n");
    let literal = handle_search_text(
        &canon,
        &json!({ "query": "a.*b", "path": "src/regex.txt" }),
        OutboundSecretPolicy::Block,
        &mut hits,
        &mut cats,
    );
    assert_eq!(literal["ok"], true);
    assert_eq!(literal["matchCount"], 1);
    assert_eq!(literal["matches"][0]["line"], 1);

    // Subdirectory scoping with trailing slash
    let scoped = handle_search_text(
        &canon,
        &json!({ "query": "needle_token", "path": "src/" }),
        OutboundSecretPolicy::Block,
        &mut hits,
        &mut cats,
    );
    assert_eq!(scoped["ok"], true);
    assert_eq!(scoped["matchCount"], 2);
}

#[test]
fn search_text_truncates_clamps_and_validates_inputs() {
    let dir = TempDir::new().unwrap();
    let canon = dir.path().canonicalize().unwrap();

    let mut content = String::new();
    for i in 1..=120 {
        content.push_str(&format!("hit_{i} marker\n"));
    }
    write_file(&canon, "hits.txt", content.as_bytes());

    let mut hits = 0u32;
    let mut cats = Vec::new();

    // Explicit small maxMatches
    let small = handle_search_text(
        &canon,
        &json!({ "query": "marker", "maxMatches": 5 }),
        OutboundSecretPolicy::Block,
        &mut hits,
        &mut cats,
    );
    assert_eq!(small["ok"], true);
    assert_eq!(small["matchCount"], 5);
    assert_eq!(small["truncated"], true);

    // Default cap (40)
    let default_cap = handle_search_text(
        &canon,
        &json!({ "query": "marker" }),
        OutboundSecretPolicy::Block,
        &mut hits,
        &mut cats,
    );
    assert_eq!(default_cap["ok"], true);
    assert_eq!(default_cap["matchCount"], DEFAULT_SEARCH_MAX_MATCHES);
    assert_eq!(default_cap["truncated"], true);

    // Clamped at MAX_SEARCH_MAX_MATCHES (100)
    let clamped = handle_search_text(
        &canon,
        &json!({ "query": "marker", "maxMatches": 999 }),
        OutboundSecretPolicy::Block,
        &mut hits,
        &mut cats,
    );
    assert_eq!(clamped["ok"], true);
    assert_eq!(clamped["matchCount"], MAX_SEARCH_MAX_MATCHES);
    assert_eq!(clamped["truncated"], true);

    // Reject empty query and maxMatches = 0
    for bad in [
        json!({ "query": "" }),
        json!({ "query": "marker", "maxMatches": 0 }),
        json!({ "query": "marker", "maxMatches": -1 }),
        json!({ "query": "a\0b" }),
    ] {
        let res = handle_search_text(
            &canon,
            &bad,
            OutboundSecretPolicy::Block,
            &mut hits,
            &mut cats,
        );
        assert_eq!(res["ok"], false, "expected rejection for {bad}");
    }
}

#[test]
fn search_text_blocks_path_traversal_symlinks_and_l0_secrets() {
    let dir = TempDir::new().unwrap();
    let canon = dir.path().canonicalize().unwrap();
    let outside = TempDir::new().unwrap();
    write_file(outside.path(), "secret.txt", b"outside_needle\n");
    write_file(&canon, ".git/config", b"git_needle\n");

    let mut hits = 0u32;
    let mut cats = Vec::new();

    for bad_path in ["../outside", "/etc/passwd", "a/../b", ".git/config", ".git"] {
        let res = handle_search_text(
            &canon,
            &json!({ "query": "needle", "path": bad_path }),
            OutboundSecretPolicy::Block,
            &mut hits,
            &mut cats,
        );
        assert_eq!(res["ok"], false, "expected path rejection for {bad_path}");
    }

    // Symlink escape checks (skipped gracefully only when OS denies symlink privilege)
    let link_file = canon.join("escape_file.txt");
    if try_create_file_symlink(&outside.path().join("secret.txt"), &link_file) {
        let direct = handle_search_text(
            &canon,
            &json!({ "query": "outside_needle", "path": "escape_file.txt" }),
            OutboundSecretPolicy::Block,
            &mut hits,
            &mut cats,
        );
        assert_eq!(direct["ok"], false);

        let walked = handle_search_text(
            &canon,
            &json!({ "query": "outside_needle" }),
            OutboundSecretPolicy::Block,
            &mut hits,
            &mut cats,
        );
        assert_eq!(walked["ok"], true);
        assert_eq!(walked["matchCount"], 0);
    }

    let link_dir = canon.join("escape_dir");
    if try_create_dir_symlink(outside.path(), &link_dir) {
        let direct_dir = handle_search_text(
            &canon,
            &json!({ "query": "outside_needle", "path": "escape_dir" }),
            OutboundSecretPolicy::Block,
            &mut hits,
            &mut cats,
        );
        assert_eq!(direct_dir["ok"], false);
    }

    // L0 secret guard
    let synthetic_key = concat!("sk-", "1234567890abcdef");
    write_file(
        &canon,
        "cfg.env",
        format!("token = {synthetic_key}\n").as_bytes(),
    );

    let blocked = handle_search_text(
        &canon,
        &json!({ "query": "token" }),
        OutboundSecretPolicy::Block,
        &mut hits,
        &mut cats,
    );
    assert_eq!(blocked["ok"], false);
    assert!(!blocked.to_string().contains(synthetic_key));

    let redacted = handle_search_text(
        &canon,
        &json!({ "query": "token" }),
        OutboundSecretPolicy::Redact,
        &mut hits,
        &mut cats,
    );
    assert_eq!(redacted["ok"], true);
    assert!(hits >= 1);
    assert!(cats.iter().any(|c| c == "openai_api_key"));
    assert!(!redacted.to_string().contains(synthetic_key));
}

#[test]
fn list_files_filters_truncates_clamps_and_rejects_escapes() {
    let dir = TempDir::new().unwrap();
    let canon = dir.path().canonicalize().unwrap();
    let outside = TempDir::new().unwrap();
    write_file(outside.path(), "ext.txt", b"external\n");

    write_file(&canon, ".git/HEAD", b"ref: refs/heads/main\n");
    write_file(&canon, "target/debug/app", b"bin");
    write_file(&canon, "node_modules/a/index.js", b"js");
    write_file(&canon, ".venv/bin/python", b"py");
    write_file(&canon, "README.md", b"# readme\n");
    write_file(&canon, "src/z.rs", b"fn z() {}\n");
    write_file(&canon, "src/a.rs", b"fn a() {}\n");

    let link_file = canon.join("src/escape_link.txt");
    let _ = try_create_file_symlink(&outside.path().join("ext.txt"), &link_file);

    let listed = handle_list_files(&canon, &json!({}));
    assert_eq!(listed["ok"], true);
    assert_eq!(listed["truncated"], false);
    assert_eq!(
        listed["entries"],
        json!(["README.md", "src/a.rs", "src/z.rs"])
    );

    let prefixed = handle_list_files(&canon, &json!({ "prefix": "./src\\" }));
    assert_eq!(prefixed["ok"], true);
    assert_eq!(prefixed["entries"], json!(["src/a.rs", "src/z.rs"]));

    let scoped = handle_list_files(&canon, &json!({ "path": "src", "maxEntries": 1 }));
    assert_eq!(scoped["ok"], true);
    assert_eq!(scoped["count"], 1);
    assert_eq!(scoped["truncated"], true);
    assert_eq!(scoped["entries"], json!(["src/a.rs"]));

    // Invalid bounds and path escapes
    for bad in [
        json!({ "maxEntries": 0 }),
        json!({ "path": "../outside" }),
        json!({ "path": "/etc" }),
        json!({ "path": ".git" }),
    ] {
        let res = handle_list_files(&canon, &bad);
        assert_eq!(res["ok"], false, "expected error for {bad}");
    }

    // Clamping at MAX_LIST_MAX_ENTRIES (300) and default (100)
    let many_dir = TempDir::new().unwrap();
    let many_canon = many_dir.path().canonicalize().unwrap();
    for i in 0..310 {
        write_file(&many_canon, &format!("f_{i:03}.txt"), b"x\n");
    }
    let def_res = handle_list_files(&many_canon, &json!({}));
    assert_eq!(def_res["ok"], true);
    assert_eq!(def_res["count"], DEFAULT_LIST_MAX_ENTRIES);
    assert_eq!(def_res["truncated"], true);

    let clamped = handle_list_files(&many_canon, &json!({ "maxEntries": 999 }));
    assert_eq!(clamped["ok"], true);
    assert_eq!(clamped["count"], MAX_LIST_MAX_ENTRIES);
    assert_eq!(clamped["truncated"], true);
}

#[test]
fn run_http_tool_writer_allows_readonly_search_keeps_owned_write_guard_and_budget() {
    let dir = TempDir::new().unwrap();
    let canon = dir.path().canonicalize().unwrap();
    write_file(&canon, "src/owned.rs", b"pub fn val() -> i32 { 1 }\n");
    write_file(&canon, "src/other.rs", b"pub const MAGIC: i32 = 42;\n");

    let server = MockServer::start(vec![
        tool_resp(&[
            ("c1", "list_files", json!({ "path": "src" })),
            ("c2", "search_text", json!({ "query": "MAGIC" })),
            (
                "c3",
                "edit_file",
                json!({
                    "path": "src/other.rs",
                    "mode": "replace",
                    "old_text": "42",
                    "new_text": "99"
                }),
            ),
        ]),
        tool_resp(&[(
            "c4",
            "edit_file",
            json!({
                "path": "src/owned.rs",
                "mode": "replace",
                "old_text": "1",
                "new_text": "42"
            }),
        )]),
        text_resp("updated owned.rs"),
    ]);

    let cfg = HttpWriterConfig {
        max_turns: 4,
        total_timeout_ms: 15_000,
        ..HttpWriterConfig::default()
    };
    assert_eq!(cfg.initial_file_max_bytes, DEFAULT_INITIAL_FILE_BYTES);
    assert_eq!(cfg.initial_total_max_bytes, DEFAULT_INITIAL_TOTAL_BYTES);
    let owned = vec!["src/owned.rs".to_string()];
    let headers = BTreeMap::new();
    let cancel = AtomicBool::new(false);

    let outcome = run_http_tool_writer(
        &server.base_url(),
        None,
        &headers,
        "mock-writer",
        "update val to match MAGIC",
        &canon,
        &owned,
        &cfg,
        &cancel,
    )
    .expect("writer should succeed");
    assert_eq!(outcome.edits_applied, 1);
    assert_eq!(
        fs::read_to_string(canon.join("src/owned.rs")).unwrap(),
        "pub fn val() -> i32 { 42 }\n"
    );
    assert_eq!(
        fs::read_to_string(canon.join("src/other.rs")).unwrap(),
        "pub const MAGIC: i32 = 42;\n"
    );

    // Inspect second request tool results: list_files ok, search_text ok, non-owned edit_file blocked
    let recorded = server.recorded();
    let msgs = recorded[1]["messages"].as_array().unwrap();
    let tool_payload = |id: &str| -> Value {
        let s = msgs
            .iter()
            .find(|m| m["role"] == "tool" && m["tool_call_id"] == id)
            .and_then(|m| m["content"].as_str())
            .expect("tool result");
        serde_json::from_str(s).unwrap()
    };
    assert_eq!(tool_payload("c1")["ok"], true);
    assert_eq!(tool_payload("c2")["ok"], true);
    assert_eq!(tool_payload("c2")["matches"][0]["path"], "src/other.rs");
    assert_eq!(tool_payload("c3")["ok"], false);
    assert!(
        tool_payload("c3")["error"]
            .as_str()
            .unwrap()
            .contains("outside ownedFiles")
    );
}

#[test]
fn initial_snapshot_budget_defaults_overrides_and_hard_caps() {
    let dir = TempDir::new().unwrap();
    let canon = dir.path().canonicalize().unwrap();
    let payload_40k = "a".repeat(40 * 1024);
    write_file(&canon, "src/big40k.txt", payload_40k.as_bytes());
    let headers = BTreeMap::new();
    let cancel = AtomicBool::new(false);
    let owned = vec!["src/big40k.txt".to_string()];

    // Default 48 KiB / 96 KiB inlines the 40 KiB file
    let srv_default = MockServer::start(vec![
        tool_resp(&[(
            "e1",
            "edit_file",
            json!({
                "path": "src/big40k.txt",
                "mode": "write",
                "content": "small\n"
            }),
        )]),
        text_resp("ok"),
    ]);
    let _ = run_http_tool_writer(
        &srv_default.base_url(),
        None,
        &headers,
        "mock-writer",
        "update",
        &canon,
        &owned,
        &HttpWriterConfig::default(),
        &cancel,
    )
    .unwrap();
    let user_default = srv_default.recorded()[0]["messages"][1]["content"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!user_default.contains("use read_file to inspect"));

    // Restore 40 KiB file and verify smaller configured budget skips inlining
    write_file(&canon, "src/big40k.txt", payload_40k.as_bytes());
    let srv_small = MockServer::start(vec![
        tool_resp(&[(
            "e2",
            "edit_file",
            json!({
                "path": "src/big40k.txt",
                "mode": "write",
                "content": "small\n"
            }),
        )]),
        text_resp("ok"),
    ]);
    let small_cfg = HttpWriterConfig {
        initial_file_max_bytes: 16 * 1024,
        initial_total_max_bytes: 32 * 1024,
        ..HttpWriterConfig::default()
    };
    let _ = run_http_tool_writer(
        &srv_small.base_url(),
        None,
        &headers,
        "mock-writer",
        "update",
        &canon,
        &owned,
        &small_cfg,
        &cancel,
    )
    .unwrap();
    let user_small = srv_small.recorded()[0]["messages"][1]["content"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(user_small.contains("use read_file to inspect"));

    // File exceeding HARD_MAX_INITIAL_FILE_BYTES is NOT inlined even if config asks for more
    let payload_over_hard = "b".repeat(HARD_MAX_INITIAL_FILE_BYTES + 1024);
    write_file(&canon, "src/over_hard.txt", payload_over_hard.as_bytes());
    let srv_hard = MockServer::start(vec![
        tool_resp(&[(
            "e3",
            "edit_file",
            json!({
                "path": "src/over_hard.txt",
                "mode": "write",
                "content": "small\n"
            }),
        )]),
        text_resp("ok"),
    ]);
    let over_cfg = HttpWriterConfig {
        initial_file_max_bytes: HARD_MAX_INITIAL_FILE_BYTES * 2,
        initial_total_max_bytes: HARD_MAX_INITIAL_TOTAL_BYTES * 2,
        ..HttpWriterConfig::default()
    };
    let _ = run_http_tool_writer(
        &srv_hard.base_url(),
        None,
        &headers,
        "mock-writer",
        "update",
        &canon,
        &["src/over_hard.txt".to_string()],
        &over_cfg,
        &cancel,
    )
    .unwrap();
    let user_hard = srv_hard.recorded()[0]["messages"][1]["content"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(user_hard.contains("use read_file to inspect"));
}

#[test]
fn fast_lane_policy_relaxes_small_batches_and_preserves_legacy_helper() {
    assert_eq!(SCOPED_WRITER_MAX_FILES, 3);
    assert_eq!(FAST_LANE_MAX_FILES, 6);
    assert_eq!(FAST_LANE_MAX_TOTAL_BYTES, 64 * 1024);

    // Byte-aware fast lane: 1..=6 files within 64 KiB allowed
    for n in 1..=6 {
        assert!(prefers_http_writer_fast_lane_with_bytes(n, 1024));
        assert!(prefers_http_writer_fast_lane_with_bytes(
            n,
            FAST_LANE_MAX_TOTAL_BYTES
        ));
    }
    // Reject 0 files, 7 files, and oversized total bytes
    assert!(!prefers_http_writer_fast_lane_with_bytes(0, 0));
    assert!(!prefers_http_writer_fast_lane_with_bytes(7, 1024));
    assert!(!prefers_http_writer_fast_lane_with_bytes(
        4,
        FAST_LANE_MAX_TOTAL_BYTES + 1
    ));
    assert!(!prefers_http_writer_fast_lane_with_bytes(
        1,
        FAST_LANE_MAX_TOTAL_BYTES + 1
    ));

    // Legacy compatibility: 1..=3
    assert!(!prefers_http_writer_fast_lane(0));
    assert!(prefers_http_writer_fast_lane(1));
    assert!(prefers_http_writer_fast_lane(3));
    assert!(!prefers_http_writer_fast_lane(4));
}
