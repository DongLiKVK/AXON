use axon_pool::worktree_pool::StandbyWorktreePool;
use axon_pool::{ToolChatMessage, post_openai_chat_with_tools, wall_now_ms};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

struct TestDir(PathBuf);

impl TestDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "axon_frontier_{tag}_{}_{}_{n}",
            std::process::id(),
            wall_now_ms()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn read_http_request(stream: &mut TcpStream) -> Option<String> {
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
    let header_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let len = header_str
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while buf.len() < header_end + len {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some(header_str)
}

fn mock_chat_response(label: &str) -> String {
    json!({
        "id": "chatcmpl-ka",
        "object": "chat.completion",
        "model": "mock-model",
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": label },
            "finish_reason": "stop"
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12 }
    })
    .to_string()
}

fn spawn_keepalive_server(
    max_requests_per_conn: usize,
) -> (
    SocketAddr,
    Arc<AtomicUsize>,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind keepalive server");
    let addr = listener.local_addr().expect("local addr");
    let accepts = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let accepts_bg = Arc::clone(&accepts);
    let stop_bg = Arc::clone(&stop);
    let handle = thread::spawn(move || {
        for incoming in listener.incoming() {
            if stop_bg.load(Ordering::Acquire) {
                break;
            }
            let Ok(mut stream) = incoming else { break };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
            accepts_bg.fetch_add(1, Ordering::SeqCst);
            for i in 0..max_requests_per_conn {
                let Some(headers) = read_http_request(&mut stream) else {
                    break;
                };
                assert!(
                    headers
                        .to_ascii_lowercase()
                        .contains("connection: keep-alive"),
                    "expected keep-alive header, got:\n{headers}"
                );
                let body = mock_chat_response(&format!("ok-{i}"));
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                    body.len()
                );
                if stream.write_all(resp.as_bytes()).is_err() {
                    break;
                }
                let _ = stream.flush();
            }
            drop(stream);
        }
    });
    (addr, accepts, stop, handle)
}

#[test]
fn http_keepalive_pool_reuses_socket_and_retries_on_stale_close() {
    let cancel = AtomicBool::new(false);
    let msgs = vec![ToolChatMessage::user("ping")];
    let tools: Vec<Value> = Vec::new();

    // Part A: reuse the exact same TCP connection for 2 sequential calls.
    let (addr_a, accepts_a, stop_a, h_a) = spawn_keepalive_server(2);
    let url_a = format!("http://{addr_a}/v1");
    let r1 = post_openai_chat_with_tools(
        &url_a,
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        &tools,
        None,
        5_000,
        &cancel,
    )
    .expect("first keepalive call");
    let r2 = post_openai_chat_with_tools(
        &url_a,
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        &tools,
        None,
        5_000,
        &cancel,
    )
    .expect("second keepalive call");
    assert_eq!(r1.content.as_deref(), Some("ok-0"));
    assert_eq!(r2.content.as_deref(), Some("ok-1"));
    assert_eq!(
        accepts_a.load(Ordering::SeqCst),
        1,
        "expected second call to reuse the pooled keep-alive socket"
    );
    stop_a.store(true, Ordering::Release);
    let _ = TcpStream::connect(addr_a);
    let _ = h_a.join();

    // Part B: server drops the idle socket after response #1 -> request #2 must transparently retry.
    let (addr_b, accepts_b, stop_b, h_b) = spawn_keepalive_server(1);
    let url_b = format!("http://{addr_b}/v1");
    let s1 = post_openai_chat_with_tools(
        &url_b,
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        &tools,
        None,
        5_000,
        &cancel,
    )
    .expect("first stale-server call");
    thread::sleep(Duration::from_millis(50));
    let s2 = post_openai_chat_with_tools(
        &url_b,
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        &tools,
        None,
        5_000,
        &cancel,
    )
    .expect("second stale-server call retries cleanly");
    assert_eq!(s1.content.as_deref(), Some("ok-0"));
    assert_eq!(s2.content.as_deref(), Some("ok-0"));
    assert_eq!(
        accepts_b.load(Ordering::SeqCst),
        2,
        "expected transparent reconnect after stale socket EOF"
    );
    stop_b.store(true, Ordering::Release);
    let _ = TcpStream::connect(addr_b);
    let _ = h_b.join();
}

fn git(dir: &Path, args: &[&str]) -> String {
    let mut cmd = Command::new("git");
    cmd.current_dir(dir).args(args);
    for (k, _) in std::env::vars() {
        if k.starts_with("GIT_") {
            cmd.env_remove(&k);
        }
    }
    let out = cmd.output().expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn standby_worktree_pool_reuses_warm_worktree_on_new_head_and_drains_cleanly() {
    let tmp = TestDir::new("standby_wt");
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    fs::create_dir_all(&repo).expect("create repo");
    git(&repo, &["init"]);
    git(&repo, &["config", "user.name", "Test"]);
    git(&repo, &["config", "user.email", "test@example.com"]);
    fs::write(repo.join("a.txt"), "v1\n").expect("write v1");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-m", "v1"]);
    let owned = vec!["a.txt".to_string()];

    let pool = Arc::new(StandbyWorktreePool::new());
    let wt1 = pool
        .acquire_or_create(
            &repo,
            &wt_base,
            &owned,
            "lt-1",
            "att-1",
            None,
            None,
            None,
            wall_now_ms(),
            false,
        )
        .expect("cold acquire");
    assert_eq!(
        fs::read_to_string(wt1.worktree_path().join("a.txt"))
            .unwrap()
            .trim(),
        "v1"
    );
    wt1.cleanup();

    // Wait for background standby replenishment.
    let deadline = Instant::now() + Duration::from_secs(10);
    while pool.stats().0 == 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    assert!(pool.stats().0 >= 1, "expected background standby refill");

    // Advance HEAD on the main repo.
    fs::write(repo.join("a.txt"), "v2\n").expect("write v2");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-m", "v2"]);
    let head_v2 = git(&repo, &["rev-parse", "HEAD"]);

    let wt2 = pool
        .acquire_or_create(
            &repo,
            &wt_base,
            &owned,
            "lt-2",
            "att-2",
            None,
            None,
            None,
            wall_now_ms(),
            false,
        )
        .expect("warm acquire");
    assert_eq!(pool.stats().1, 1, "expected standby cache hit");
    assert_eq!(wt2.base_head(), head_v2);
    assert_eq!(
        fs::read_to_string(wt2.worktree_path().join("a.txt"))
            .unwrap()
            .trim(),
        "v2"
    );
    wt2.assert_clean_fresh()
        .expect("warm worktree must be clean");
    wt2.cleanup();

    // Allow any in-flight refill to settle, then drain and ensure zero idle entries.
    thread::sleep(Duration::from_millis(300));
    pool.drain_all();
    assert_eq!(
        pool.stats().0,
        0,
        "expected zero idle standby worktrees after drain"
    );
}
