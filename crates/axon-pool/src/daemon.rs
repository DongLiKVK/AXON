//! Pure-Rust loopback HTTP/1.1 + JSON-RPC 2.0 daemon (`axon daemon`).
//!
//! Wire-compatible with `crates/axon-cli/src/harness/{pool,transport}.rs`:
//! - `GET /health`
//! - `GET /api/status`
//! - `GET /api/jobs/wait`
//! - `POST /shutdown` (requires `Authorization: Bearer <controlToken>`)
//! - `POST /mcp` (optional `AXON_MCP_TOKEN` bearer auth):
//!   `axon_status`, `axon_dispatch`, `axon_job_status`, `axon_wait`, `axon_read_output`, `axon_apply_worktree`
//!
//! Uses only `std::net::TcpListener` and OS threads (zero new dependencies, zero `unsafe`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::env;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
#[cfg(windows)]
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, mpsc};
use std::thread;
use std::time::{Duration, Instant, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use uuid::Uuid;

use crate::PoolError;
use crate::config::CostTier;
use crate::ledger::{StoredDispatchVerification, VerificationOutcome};
use crate::scheduler::{
    AdmissionCheck, DispatchBudgetSpec, DispatchLiveCallback, DispatchLiveEvent, DispatchRequest,
    PoolScheduler, WriterDispatchRequest, wall_now_ms,
};
use crate::worktree::{
    IsolatedWorktree, apply_candidate_worktree, dos_git_path, paths_overlap, validate_owned_files,
};

pub const DEFAULT_DAEMON_PORT: u16 = 4771;
pub const DEFAULT_INLINE_UTF16_LIMIT: usize = 16_000;

const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_OUTPUT_HANDLES: usize = 256;
const MAX_JOB_RECORDS: usize = 512;
const IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_DIFF_BYTES: usize = 64 * 1024;
const MAX_TITLE_CHARS: usize = 120;
const SUMMARY_PREVIEW_UTF16: usize = 2_400;
const DASHBOARD_CSP: &str = "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

const DAEMON_MCP_INSTRUCTIONS: &str = "\
Read-only readiness checks via `axon_status` are safe without extra setup prompts. \
Whenever `free_pool` slots are ready on a trusted workspace, prefer `axon_dispatch` \
(`role: \"readonly\"`, `maxCostTier: \"free_pool\"`, `async: true`) to offload multi-file \
investigation, independent review, or parallel analysis and save lead quota. \
Use `role: \"writer\"` (`isolation: \"worktree\"`, disjoint `ownedFiles`, `keepWorktree: true`) \
only when `writerEnabled` is true; writers never auto-merge, so the lead must inspect diffs \
and run tests before accepting, then may apply verified candidate edits with `axon_apply_worktree`. \
Wait for terminal receipts with `axon_wait` (or poll `axon_job_status`), read truncated \
outputs with `axon_read_output`, and never accept empty receipts. Never transmit secrets or \
credentials, forbid worker recursion, never escalate past `free_pool` without explicit user \
approval, and fall back locally if unavailable or L0-blocked.";

/// Configuration for starting the pure-Rust loopback daemon.
#[derive(Debug, Clone)]
pub struct DaemonOptions {
    pub host: String,
    pub port: u16,
    pub state_dir: PathBuf,
    pub worktree_dir: PathBuf,
    pub config_path: PathBuf,
    pub db_path: PathBuf,
    pub allow_writer: bool,
    pub probe_on_start: bool,
    pub inline_utf16_limit: usize,
    pub mcp_token: Option<String>,
}

impl DaemonOptions {
    pub fn default_state_dir() -> PathBuf {
        env::var_os("USERPROFILE")
            .or_else(|| env::var_os("HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".axon-rs")
    }
}

/// Metadata persisted atomically at `<state_dir>/daemon-<port>.json` while running.
///
/// Never printed by status APIs or logs because it contains the local `controlToken`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonRuntimeMeta {
    pub pid: u32,
    pub host: String,
    pub port: u16,
    pub started_at_ms: u64,
    pub control_token: String,
    pub config_path: String,
    pub db_path: String,
}

/// Path to runtime metadata JSON for a given daemon port.
pub fn runtime_meta_path(state_dir: &Path, port: u16) -> PathBuf {
    state_dir.join(format!("daemon-{port}.json"))
}

/// In-process running daemon handle (primarily used by integration tests).
#[derive(Debug)]
pub struct DaemonHandle {
    addr: SocketAddr,
    control_token: String,
    shutdown: Arc<AtomicBool>,
    job_events: Arc<Condvar>,
    meta_path: PathBuf,
    thread: Option<thread::JoinHandle<()>>,
}

impl DaemonHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    pub fn control_token(&self) -> &str {
        &self.control_token
    }

    /// Trigger graceful shutdown and join the listener thread.
    pub fn stop(mut self) {
        self.trigger_stop();
        if let Some(h) = self.thread.take() {
            let _ = h.join();
        }
    }

    fn trigger_stop(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.job_events.notify_all();
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_secs(2));
        let _ = fs::remove_file(&self.meta_path);
    }
}

impl Drop for DaemonHandle {
    fn drop(&mut self) {
        if self.thread.is_some() {
            self.trigger_stop();
            if let Some(h) = self.thread.take() {
                let _ = h.join();
            }
        }
    }
}

#[derive(Debug, Clone)]
struct QueuedEntry {
    job_id: String,
    role: &'static str,
    #[allow(dead_code)]
    enqueued_at_ms: u64,
}

type AdmissionOutcome = Result<(&'static str, Option<usize>), String>;
type AdmissionSender = mpsc::SyncSender<AdmissionOutcome>;

#[derive(Debug)]
struct DaemonState {
    scheduler: RwLock<Arc<PoolScheduler>>,
    config_path: PathBuf,
    db_path: PathBuf,
    secret_store: Arc<crate::secrets::SecretStore>,
    admin_lock: Mutex<()>,
    writer_enabled: bool,
    state_dir: PathBuf,
    worktree_dir: PathBuf,
    inline_utf16_limit: usize,
    bind_addr: SocketAddr,
    started_at_ms: u64,
    control_token: String,
    ui_token: String,
    mcp_token: Option<String>,
    startup_reaped_worktrees: usize,
    shutdown: Arc<AtomicBool>,
    queue: Mutex<VecDeque<QueuedEntry>>,
    jobs: Mutex<JobStore>,
    job_events: Arc<Condvar>,
    outputs: Mutex<OutputStore>,
}

#[derive(Debug)]
struct DaemonJob {
    job_id: String,
    role: &'static str,
    title: String,
    status: &'static str, // "queued" | "running" | "completed" | "failed" | "cancelled"
    stage: String,
    slot_id: Option<String>,
    slot_display_name: Option<String>,
    family: Option<String>,
    model: Option<String>,
    cost_tier: Option<String>,
    backend_kind: Option<&'static str>,
    result: Option<Value>,
    error: Option<String>,
    workspace_root: Option<PathBuf>,
    owned_files: Vec<String>,
    worktree_path: Option<PathBuf>,
    enqueued_at_ms: u64,
    started_at_ms: Option<u64>,
    queue_wait_ms: u64,
    finished_at_ms: Option<u64>,
    stage_changed_at_ms: u64,
    last_activity_at_ms: u64,
    tool_calls: u64,
    last_tool_name: Option<String>,
    stream_bytes: u64,
    heartbeat_count: u64,
    last_event: Option<String>,
    cancel_flag: Arc<AtomicBool>,
    cancel_requested_at_ms: Option<u64>,
}

impl DaemonState {
    fn scheduler(&self) -> Arc<PoolScheduler> {
        Arc::clone(&self.scheduler.read().unwrap_or_else(|e| e.into_inner()))
    }
}

#[derive(Debug, Default)]
struct JobStore {
    map: HashMap<String, DaemonJob>,
    order: VecDeque<String>,
}

impl JobStore {
    fn insert(&mut self, job: DaemonJob) {
        let id = job.job_id.clone();
        self.map.insert(id.clone(), job);
        self.order.push_back(id);
        while self.order.len() > MAX_JOB_RECORDS {
            if let Some(oldest) = self.order.pop_front() {
                let can_evict = self
                    .map
                    .get(&oldest)
                    .is_some_and(|j| !matches!(j.status, "running" | "queued"));
                if can_evict {
                    self.map.remove(&oldest);
                } else {
                    self.order.push_back(oldest);
                    break;
                }
            }
        }
    }

    fn has_active_overlap(&self, repo_root: &Path, candidate_owned: &[String]) -> bool {
        for job in self.map.values() {
            if !matches!(job.status, "running" | "queued") {
                continue;
            }
            if job.workspace_root.as_deref() == Some(repo_root)
                && job
                    .owned_files
                    .iter()
                    .any(|existing| candidate_owned.iter().any(|c| paths_overlap(existing, c)))
            {
                return true;
            }
        }
        false
    }

    fn active_count(&self) -> usize {
        self.map
            .values()
            .filter(|j| matches!(j.status, "running" | "queued"))
            .count()
    }

    fn running_count(&self) -> usize {
        self.map.values().filter(|j| j.status == "running").count()
    }

    fn queued_count(&self) -> usize {
        self.map.values().filter(|j| j.status == "queued").count()
    }
}

#[derive(Debug, Default)]
struct OutputStore {
    map: HashMap<String, Arc<String>>,
    order: VecDeque<String>,
}

impl OutputStore {
    fn put(&mut self, text: String) -> String {
        let id = format!("out_{}", &Uuid::new_v4().simple().to_string()[..16]);
        self.map.insert(id.clone(), Arc::new(text));
        self.order.push_back(id.clone());
        while self.order.len() > MAX_OUTPUT_HANDLES {
            if let Some(oldest) = self.order.pop_front() {
                self.map.remove(&oldest);
            }
        }
        id
    }

    fn get(&self, handle: &str) -> Option<Arc<String>> {
        self.map.get(handle).cloned()
    }
}

/// Spawn the daemon on a background thread and return a handle with the bound address.
pub fn spawn_daemon(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
) -> Result<DaemonHandle, PoolError> {
    let probe_on_start = opts.probe_on_start;
    let (listener, meta, state) = prepare_daemon(opts, scheduler)?;
    let addr = listener.local_addr()?;
    let meta_path = runtime_meta_path(&state.state_dir, addr.port());
    let control_token = meta.control_token.clone();
    let shutdown = Arc::clone(&state.shutdown);
    let job_events = Arc::clone(&state.job_events);
    let meta_path_bg = meta_path.clone();

    if probe_on_start {
        spawn_startup_probe(&state);
    }

    let handle = thread::Builder::new()
        .name(format!("axon-daemon-{}", addr.port()))
        .spawn(move || {
            run_accept_loop(listener, state);
            let _ = fs::remove_file(&meta_path_bg);
        })
        .map_err(|e| PoolError::Daemon(format!("failed to spawn daemon thread: {e}")))?;

    Ok(DaemonHandle {
        addr,
        control_token,
        shutdown,
        job_events,
        meta_path,
        thread: Some(handle),
    })
}

/// Serve the daemon synchronously on the current thread until `POST /shutdown` or error.
pub fn serve_daemon(opts: DaemonOptions, scheduler: Arc<PoolScheduler>) -> Result<(), PoolError> {
    let probe_on_start = opts.probe_on_start;
    let (listener, meta, state) = prepare_daemon(opts.clone(), scheduler)?;
    let meta_path = runtime_meta_path(&opts.state_dir, meta.port);
    if probe_on_start {
        spawn_startup_probe(&state);
    }
    let host_monitor = spawn_daemon_host_monitor(&state);
    run_accept_loop(listener, state);
    if let Some(h) = host_monitor {
        let _ = h.join();
    }
    let _ = fs::remove_file(&meta_path);
    Ok(())
}

fn spawn_daemon_host_monitor(state: &Arc<DaemonState>) -> Option<thread::JoinHandle<()>> {
    let policy = state.scheduler().config().policy.clone();
    if !policy.host_guard_enabled {
        return None;
    }
    let state_bg = Arc::clone(state);
    let interval_ms = policy.host_probe_interval_ms.max(100);
    thread::Builder::new()
        .name("axon-daemon-host-guard".into())
        .spawn(move || {
            let mut prev = crate::host_guard::CpuTickSample {
                idle_ticks: 0,
                total_ticks: 0,
            };
            while !state_bg.shutdown.load(Ordering::Relaxed) {
                let snapshot =
                    crate::host_guard::probe_host_resources(Some(&mut prev), wall_now_ms());
                let _ = state_bg.scheduler().update_host_snapshot(snapshot);
                let mut slept_ms = 0u64;
                while slept_ms < interval_ms && !state_bg.shutdown.load(Ordering::Relaxed) {
                    let step = (interval_ms - slept_ms).min(100);
                    thread::sleep(Duration::from_millis(step));
                    slept_ms = slept_ms.saturating_add(step);
                }
            }
        })
        .ok()
}

fn spawn_startup_probe(state: &Arc<DaemonState>) {
    let scheduler_bg = state.scheduler();
    let shutdown_bg = Arc::clone(&state.shutdown);
    let _ = thread::Builder::new()
        .name("axon-daemon-startup-probe".into())
        .spawn(move || {
            let _ = scheduler_bg.probe_cli_if_needed(true, &shutdown_bg);
        });
}

fn prepare_daemon(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
) -> Result<(TcpListener, DaemonRuntimeMeta, Arc<DaemonState>), PoolError> {
    validate_loopback_host(&opts.host)?;
    fs::create_dir_all(&opts.state_dir)?;
    fs::create_dir_all(&opts.worktree_dir)?;

    let bind_host = opts.host.trim_start_matches('[').trim_end_matches(']');
    let listener = TcpListener::bind((bind_host, opts.port))
        .map_err(|e| PoolError::Daemon(format!("failed to bind {bind_host}:{}: {e}", opts.port)))?;
    let bound_addr = listener.local_addr()?;
    let bound_port = bound_addr.port();

    let started_at_ms = wall_now_ms();
    let control_token = Uuid::new_v4().simple().to_string();
    let ui_token = Uuid::new_v4().simple().to_string();
    let writer_enabled = opts.allow_writer || scheduler.config().policy.allow_external_writer;
    let mcp_token = opts
        .mcp_token
        .or_else(|| env::var("AXON_MCP_TOKEN").ok())
        .filter(|s| !s.is_empty());

    let meta = DaemonRuntimeMeta {
        pid: std::process::id(),
        host: bind_host.to_string(),
        port: bound_port,
        started_at_ms,
        control_token: control_token.clone(),
        config_path: opts.config_path.display().to_string(),
        db_path: opts.db_path.display().to_string(),
    };
    write_runtime_meta(&runtime_meta_path(&opts.state_dir, bound_port), &meta)?;

    let startup_reaped_worktrees = scheduler
        .reap_abandoned_worktrees(&opts.worktree_dir, wall_now_ms())
        .map(|items| items.iter().filter(|o| o.worktree_removed).count())
        .unwrap_or(0);

    if !scheduler.secret_store().is_persistent() {
        scheduler
            .secret_store()
            .bind_path_and_load(crate::secrets::secrets_path_for_state_dir(&opts.state_dir))?;
    }
    let secret_store = Arc::clone(scheduler.secret_store());

    let job_events = Arc::new(Condvar::new());
    let state = Arc::new(DaemonState {
        scheduler: RwLock::new(scheduler),
        config_path: opts.config_path,
        db_path: opts.db_path,
        secret_store,
        admin_lock: Mutex::new(()),
        writer_enabled,
        state_dir: opts.state_dir,
        worktree_dir: opts.worktree_dir,
        inline_utf16_limit: opts.inline_utf16_limit.max(1),
        bind_addr: bound_addr,
        started_at_ms,
        control_token,
        ui_token,
        mcp_token,
        startup_reaped_worktrees,
        shutdown: Arc::new(AtomicBool::new(false)),
        queue: Mutex::new(VecDeque::new()),
        jobs: Mutex::new(JobStore::default()),
        job_events,
        outputs: Mutex::new(OutputStore::default()),
    });

    Ok((listener, meta, state))
}

fn run_accept_loop(listener: TcpListener, state: Arc<DaemonState>) {
    for incoming in listener.incoming() {
        if state.shutdown.load(Ordering::Acquire) {
            break;
        }
        let Ok(stream) = incoming else {
            continue;
        };
        let state_bg = Arc::clone(&state);
        let _ = thread::spawn(move || {
            handle_connection(stream, state_bg);
        });
    }
}

fn validate_loopback_host(raw: &str) -> Result<(), PoolError> {
    let host = raw
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    if host == "localhost" {
        return Ok(());
    }
    if let Ok(ip) = host.parse::<IpAddr>()
        && ip.is_loopback()
    {
        return Ok(());
    }
    Err(PoolError::Daemon(format!(
        "daemon host `{raw}` must be a loopback address (127.0.0.1, ::1, or localhost)"
    )))
}

fn write_runtime_meta(path: &Path, meta: &DaemonRuntimeMeta) -> Result<(), PoolError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let bytes = serde_json::to_vec_pretty(meta)?;
    let mut tmp = NamedTempFile::new_in(parent)?;
    tmp.write_all(&bytes)?;
    tmp.as_file().sync_all()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o600));
    }
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

struct HttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

fn handle_connection(mut stream: TcpStream, state: Arc<DaemonState>) {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_nodelay(true);

    let req = match read_http_request(&mut stream) {
        Ok(Some(r)) => r,
        Ok(None) => return,
        Err(msg) => {
            send_json_response(
                &mut stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": msg}),
            );
            return;
        }
    };

    let route_path = req.path.split('?').next().unwrap_or(&req.path);
    match (req.method.as_str(), route_path) {
        ("GET", "/" | "/dashboard") => {
            let html =
                crate::dashboard::render_dashboard_html(state.bind_addr.port(), &state.ui_token);
            let extra = format!(
                "Cache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nX-Frame-Options: DENY\r\nContent-Security-Policy: {DASHBOARD_CSP}\r\n"
            );
            send_raw_response(
                &mut stream,
                200,
                "OK",
                "text/html; charset=utf-8",
                &extra,
                html.as_bytes(),
            );
        }
        ("GET", "/health") => {
            send_json_response(
                &mut stream,
                200,
                "OK",
                &json!({
                    "ok": true,
                    "mode": "rust_daemon",
                    "port": state.bind_addr.port(),
                    "pid": std::process::id(),
                    "writerEnabled": state.writer_enabled,
                }),
            );
        }
        ("GET", "/api/status") => {
            let sched = state.scheduler();
            match sched.status(wall_now_ms()) {
                Ok(pool) => {
                    let (active_jobs, running_jobs, queued_jobs, total_jobs) = {
                        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
                        (
                            jobs.active_count(),
                            jobs.running_count(),
                            jobs.queued_count(),
                            jobs.map.len(),
                        )
                    };
                    send_json_response(
                        &mut stream,
                        200,
                        "OK",
                        &json!({
                            "ok": true,
                            "mode": "rust_daemon",
                            "port": state.bind_addr.port(),
                            "pid": std::process::id(),
                            "dashboardUrl": format!("http://127.0.0.1:{}/", state.bind_addr.port()),
                            "writerEnabled": state.writer_enabled,
                            "activeJobs": active_jobs,
                            "runningJobs": running_jobs,
                            "queuedJobs": queued_jobs,
                            "maxQueueDepth": sched.config().policy.max_queue_depth,
                            "totalJobs": total_jobs,
                            "startupReapedWorktrees": state.startup_reaped_worktrees,
                            "pool": pool,
                        }),
                    );
                }
                Err(e) => {
                    send_json_response(
                        &mut stream,
                        500,
                        "Internal Server Error",
                        &json!({"ok": false, "error": e.to_string()}),
                    );
                }
            }
        }
        ("GET", "/api/endpoints") => {
            if let Err((status, reason, body)) = check_ui_or_control_auth(&req.headers, &state) {
                send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &body,
                );
                return;
            }
            let sched = state.scheduler();
            let body = crate::endpoint_admin::list_endpoints_payload(sched.config(), &sched);
            send_json_response_with_headers(
                &mut stream,
                200,
                "OK",
                "Cache-Control: no-store\r\n",
                &body,
            );
        }
        ("POST", "/api/endpoints/models") => {
            if let Err((status, reason, body)) = check_ui_or_control_auth(&req.headers, &state) {
                send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &body,
                );
                return;
            }
            let sched = state.scheduler();
            match crate::endpoint_admin::fetch_models_action(
                &req.body,
                sched.config(),
                &sched,
                &state.shutdown,
            ) {
                Ok(body) => send_json_response_with_headers(
                    &mut stream,
                    200,
                    "OK",
                    "Cache-Control: no-store\r\n",
                    &body,
                ),
                Err((status, reason, msg)) => send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &json!({"ok": false, "error": msg}),
                ),
            }
        }
        ("POST", "/api/endpoints") => {
            if let Err((status, reason, body)) = check_ui_or_control_auth(&req.headers, &state) {
                send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &body,
                );
                return;
            }
            let _admin = state.admin_lock.lock().unwrap_or_else(|e| e.into_inner());
            let sched = state.scheduler();
            let (next_cfg, id, created) = match crate::endpoint_admin::upsert_endpoint_action(
                &req.body,
                sched.config(),
                &state.secret_store,
            ) {
                Ok(res) => res,
                Err((status, reason, msg)) => {
                    send_json_response_with_headers(
                        &mut stream,
                        status,
                        reason,
                        "Cache-Control: no-store\r\n",
                        &json!({"ok": false, "error": msg}),
                    );
                    return;
                }
            };
            let max_tier = next_cfg.policy.max_cost_tier.as_str().to_string();
            match reload_daemon_scheduler(&state, next_cfg) {
                Ok(()) => send_json_response_with_headers(
                    &mut stream,
                    200,
                    "OK",
                    "Cache-Control: no-store\r\n",
                    &json!({
                        "ok": true,
                        "id": id,
                        "created": created,
                        "maxCostTier": max_tier,
                    }),
                ),
                Err(msg) => send_json_response_with_headers(
                    &mut stream,
                    500,
                    "Internal Server Error",
                    "Cache-Control: no-store\r\n",
                    &json!({"ok": false, "error": msg}),
                ),
            }
        }
        ("DELETE", p) if p.starts_with("/api/endpoints/") => {
            if let Err((status, reason, body)) = check_ui_or_control_auth(&req.headers, &state) {
                send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &body,
                );
                return;
            }
            let raw_id = p.strip_prefix("/api/endpoints/").unwrap_or("");
            if raw_id.is_empty() || raw_id.contains('/') {
                send_json_response_with_headers(
                    &mut stream,
                    400,
                    "Bad Request",
                    "Cache-Control: no-store\r\n",
                    &json!({"ok": false, "error": "无效的端点 ID 路径"}),
                );
                return;
            }
            let decoded_id = match percent_decode_path_segment(raw_id) {
                Ok(id) => id,
                Err(msg) => {
                    send_json_response_with_headers(
                        &mut stream,
                        400,
                        "Bad Request",
                        "Cache-Control: no-store\r\n",
                        &json!({"ok": false, "error": msg}),
                    );
                    return;
                }
            };
            let _admin = state.admin_lock.lock().unwrap_or_else(|e| e.into_inner());
            let sched = state.scheduler();
            let next_cfg = match crate::endpoint_admin::delete_endpoint_action(
                &decoded_id,
                sched.config(),
                &state.secret_store,
            ) {
                Ok(cfg) => cfg,
                Err((status, reason, msg)) => {
                    send_json_response_with_headers(
                        &mut stream,
                        status,
                        reason,
                        "Cache-Control: no-store\r\n",
                        &json!({"ok": false, "error": msg}),
                    );
                    return;
                }
            };
            match reload_daemon_scheduler(&state, next_cfg) {
                Ok(()) => send_json_response_with_headers(
                    &mut stream,
                    200,
                    "OK",
                    "Cache-Control: no-store\r\n",
                    &json!({
                        "ok": true,
                        "deleted": true,
                        "id": decoded_id,
                    }),
                ),
                Err(msg) => send_json_response_with_headers(
                    &mut stream,
                    500,
                    "Internal Server Error",
                    "Cache-Control: no-store\r\n",
                    &json!({"ok": false, "error": msg}),
                ),
            }
        }
        ("GET", "/api/jobs") => match handle_list_jobs(&req.path, &state) {
            Ok(body) => send_json_response_with_headers(
                &mut stream,
                200,
                "OK",
                "Cache-Control: no-store\r\n",
                &body,
            ),
            Err(msg) => send_json_response(
                &mut stream,
                500,
                "Internal Server Error",
                &json!({"ok": false, "error": msg}),
            ),
        },
        ("GET", "/api/jobs/wait") => match handle_wait_jobs(&req.path, &state) {
            Ok(body) => send_json_response(&mut stream, 200, "OK", &body),
            Err(msg) => send_json_response(
                &mut stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": msg}),
            ),
        },
        ("POST", "/api/verify-feedback") => {
            if !check_bearer_header(&req.headers, &state.control_token) {
                send_json_response(
                    &mut stream,
                    401,
                    "Unauthorized",
                    &json!({"ok": false, "error": "invalid control token"}),
                );
                return;
            }
            let body: Value = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(_) => {
                    send_json_response(
                        &mut stream,
                        400,
                        "Bad Request",
                        &json!({"ok": false, "error": "invalid JSON body"}),
                    );
                    return;
                }
            };
            let Some(request_id) = body
                .get("requestId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                send_json_response(
                    &mut stream,
                    400,
                    "Bad Request",
                    &json!({"ok": false, "error": "missing non-empty requestId"}),
                );
                return;
            };
            let Some(outcome_raw) = body.get("outcome").and_then(Value::as_str) else {
                send_json_response(
                    &mut stream,
                    400,
                    "Bad Request",
                    &json!({"ok": false, "error": "missing outcome"}),
                );
                return;
            };
            let Some(parsed) = VerificationOutcome::parse(outcome_raw) else {
                send_json_response(
                    &mut stream,
                    400,
                    "Bad Request",
                    &json!({"ok": false, "error": format!("invalid outcome `{outcome_raw}`")}),
                );
                return;
            };
            let failure_signature = body.get("failureSignature").and_then(Value::as_str);
            let tests_run = body
                .get("testsRun")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok());
            let baseline_tests_run = body
                .get("baselineTestsRun")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok());
            let verify_ms = body.get("verifyMs").and_then(Value::as_u64);
            let update = StoredDispatchVerification {
                outcome: parsed,
                failure_signature,
                tests_run,
                baseline_tests_run,
                verify_ms,
            };
            match state.scheduler().record_verification(request_id, &update) {
                Ok(updated) => send_json_response(
                    &mut stream,
                    200,
                    "OK",
                    &json!({
                        "ok": true,
                        "updated": updated,
                        "requestId": request_id,
                        "outcome": parsed.as_str(),
                    }),
                ),
                Err(e) => send_json_response(
                    &mut stream,
                    500,
                    "Internal Server Error",
                    &json!({"ok": false, "error": e.to_string()}),
                ),
            }
        }
        ("POST", "/shutdown") => {
            if !check_bearer_header(&req.headers, &state.control_token) {
                send_json_response(
                    &mut stream,
                    401,
                    "Unauthorized",
                    &json!({"ok": false, "error": "invalid control token"}),
                );
                return;
            }
            state.shutdown.store(true, Ordering::Release);
            drop(state.jobs.lock().unwrap_or_else(|e| e.into_inner()));
            state.job_events.notify_all();
            state.scheduler().notify_all_waiters();
            send_json_response(
                &mut stream,
                200,
                "OK",
                &json!({"ok": true, "stopping": true}),
            );
            // Wake listener.incoming() immediately after sending the response.
            let _ = TcpStream::connect_timeout(&state.bind_addr, Duration::from_secs(1));
        }
        ("GET" | "DELETE", "/mcp") => {
            send_json_response_with_headers(
                &mut stream,
                405,
                "Method Not Allowed",
                "Allow: POST\r\n",
                &json!({"ok": false, "error": "method not allowed"}),
            );
        }
        ("POST", "/mcp") => {
            if let Some(expected) = state.mcp_token.as_deref()
                && !check_bearer_header(&req.headers, expected)
            {
                send_json_response(
                    &mut stream,
                    401,
                    "Unauthorized",
                    &json!({"ok": false, "error": "unauthorized"}),
                );
                return;
            }
            match handle_mcp_request(&req.body, &state) {
                Some(resp) => send_json_response(&mut stream, 200, "OK", &resp),
                None => send_empty_response(&mut stream, 202, "Accepted"),
            }
        }
        ("GET", p) if parse_job_subroute(p, "/output").is_some() => {
            let job_id = parse_job_subroute(p, "/output").unwrap_or("");
            let (status, reason, body) = handle_job_output(job_id, &req.path, &state);
            send_json_response_with_headers(
                &mut stream,
                status,
                reason,
                "Cache-Control: no-store\r\n",
                &body,
            );
        }
        ("GET", p) if parse_job_subroute(p, "/diff").is_some() => {
            let job_id = parse_job_subroute(p, "/diff").unwrap_or("");
            let (status, reason, body) = handle_job_diff(job_id, &state);
            send_json_response_with_headers(
                &mut stream,
                status,
                reason,
                "Cache-Control: no-store\r\n",
                &body,
            );
        }
        ("POST", p) if parse_job_subroute(p, "/cancel").is_some() => {
            let job_id = parse_job_subroute(p, "/cancel").unwrap_or("");
            let (status, reason, body) = handle_job_cancel(job_id, &req.headers, &state);
            send_json_response_with_headers(
                &mut stream,
                status,
                reason,
                "Cache-Control: no-store\r\n",
                &body,
            );
        }
        _ => {
            send_json_response(
                &mut stream,
                404,
                "Not Found",
                &json!({"ok": false, "error": "route not found"}),
            );
        }
    }
}

fn handle_mcp_request(body: &[u8], state: &Arc<DaemonState>) -> Option<Value> {
    let req: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return Some(rpc_error(&Value::Null, -32700, "Parse error")),
    };
    let Some(method) = req.get("method").and_then(Value::as_str) else {
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        return Some(rpc_error(&id, -32600, "Missing method"));
    };
    if req.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        return Some(rpc_error(&id, -32600, "Invalid JSON-RPC request"));
    }
    // JSON-RPC 2.0 notifications omit `id` and receive HTTP 202 Accepted with an empty body.
    let id = req.get("id").cloned()?;
    let params = req.get("params").unwrap_or(&Value::Null);
    let resp = match method {
        "initialize" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": params.get("protocolVersion").and_then(Value::as_str).unwrap_or("2025-11-25"),
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "axon-pool-daemon", "version": env!("CARGO_PKG_VERSION") },
                "instructions": DAEMON_MCP_INSTRUCTIONS
            }
        }),
        "ping" => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "tools": daemon_tools_list() }
        }),
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(rpc_error(&id, -32602, "Expected tool name"));
            };
            let args = params.get("arguments").unwrap_or(&Value::Null);
            let payload = match name {
                "axon_status" => tool_status(state),
                "axon_dispatch" => tool_dispatch_arc(args, state),
                "axon_job_status" => tool_job_status(args, state),
                "axon_wait" => tool_wait(args, state),
                "axon_read_output" => tool_read_output(args, state),
                "axon_apply_worktree" => tool_apply_worktree(args, state),
                _ => Err(format!("unknown tool `{name}`")),
            };
            let (is_error, json_val) = match payload {
                Ok(v) => (false, v),
                Err(msg) => (true, json!({"ok": false, "error": msg})),
            };
            let mut result = json!({
                "isError": is_error,
                "content": [{
                    "type": "text",
                    "text": serde_json::to_string(&json_val).unwrap_or_else(|_| r#"{"ok":false}"#.into())
                }]
            });
            if !is_error && json_val.is_object() {
                result["structuredContent"] = json_val;
            }
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result
            })
        }
        _ => rpc_error(&id, -32601, "Method not found"),
    };
    Some(resp)
}

fn daemon_job_snapshot_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["jobId", "status"],
        "properties": {
            "jobId": { "type": "string" },
            "status": {
                "type": "string",
                "enum": ["queued", "running", "completed", "failed"]
            },
            "queuePosition": { "type": ["integer", "null"] },
            "queuedMs": { "type": "integer" },
            "queueWaitMs": { "type": "integer" },
            "result": { "type": ["object", "null"] },
            "error": { "type": "string" }
        }
    })
}

fn daemon_status_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["ok", "pool"],
        "properties": {
            "ok": { "type": "boolean" },
            "pool": {
                "type": "object",
                "required": ["mode", "summary", "endpoints", "cliAccounts", "ledger"],
                "properties": {
                    "mode": { "type": "string" },
                    "summary": {
                        "type": "object",
                        "properties": {
                            "readyForDispatch": { "type": "boolean" },
                            "freeReadonlyIdle": { "type": "integer" },
                            "freeWriterIdle": { "type": "integer" },
                            "eligibleHttpWriterSlots": { "type": "integer" },
                            "runningJobs": { "type": "integer" },
                            "queuedJobs": { "type": "integer" },
                            "maxQueueDepth": { "type": "integer" },
                            "maxGlobalConcurrency": { "type": "integer" },
                            "maxCliConcurrency": { "type": "integer" },
                            "effectiveGlobalConcurrency": { "type": "integer" },
                            "effectiveWriterConcurrency": { "type": "integer" },
                            "hostPressureState": { "type": ["string", "null"] },
                            "hostPressureReason": { "type": ["string", "null"] }
                        }
                    },
                    "hostGuard": { "type": ["object", "null"] },
                    "endpoints": { "type": "array" },
                    "cliAccounts": { "type": "array" },
                    "ledger": { "type": "object" }
                }
            }
        }
    })
}

fn daemon_tools_list() -> Vec<Value> {
    vec![
        json!({
            "name": "axon_status",
            "description": "Inspect pure-Rust compute pool readiness, available free_pool slots, and writerEnabled status. Call first (read-only, no extra prompts) before dispatching work.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "workspaceKey": {
                        "type": "string",
                        "description": "Optional workspace root path."
                    }
                }
            },
            "outputSchema": daemon_status_output_schema(),
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "axon_dispatch",
            "description": "Offload multi-file investigation, independent review, or parallel analysis to free_pool (role='readonly', default async=true) to save lead quota; use role='writer' with isolation='worktree', keepWorktree=true, and disjoint ownedFiles only when writerEnabled is true (never auto-merges). Never send secrets, forbid worker recursion, and never exceed free_pool without explicit user approval.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "workspaceKey": { "type": "string" },
                    "prompt": { "type": "string", "minLength": 1 },
                    "role": { "type": "string", "enum": ["readonly", "writer"], "default": "readonly" },
                    "maxCostTier": { "type": "string", "enum": ["free_pool", "paid_low", "paid_mid", "paid_high"], "default": "free_pool" },
                    "async": { "type": "boolean", "default": true },
                    "ownedFiles": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 32 },
                    "isolation": { "type": "string", "enum": ["worktree"], "default": "worktree" },
                    "keepWorktree": { "type": "boolean", "default": true },
                    "model": { "type": "string" },
                    "family": { "type": "string" },
                    "maxTokens": { "type": "integer", "minimum": 1 },
                    "minOutputTokens": { "type": "integer", "minimum": 1 },
                    "allowTruncated": { "type": "boolean", "default": false },
                    "excludeSlots": { "type": "array", "items": { "type": "string" } },
                    "excludeModels": { "type": "array", "items": { "type": "string" } },
                    "excludeFamilies": { "type": "array", "items": { "type": "string" } },
                    "verifyCommand": {
                        "type": "string",
                        "description": "Optional trusted shell command run by run_verify inside the isolated writer worktree (validated by L0 command guard)."
                    },
                    "maxTurns": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 32,
                        "description": "Optional maximum tool-calling turns for HTTP writers."
                    }
                },
                "required": ["prompt"]
            },
            "outputSchema": {
                "type": "object",
                "required": ["ok"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "jobId": { "type": "string" },
                    "status": { "type": "string" },
                    "queuePosition": { "type": ["integer", "null"] },
                    "job": daemon_job_snapshot_output_schema()
                }
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": false,
                "idempotentHint": false,
                "openWorldHint": true
            }
        }),
        json!({
            "name": "axon_job_status",
            "description": "Poll an async pool job receipt by jobId until a terminal state. Reject empty receipts and independently verify results before accepting.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "jobId": { "type": "string", "minLength": 1 }
                },
                "required": ["jobId"]
            },
            "outputSchema": {
                "type": "object",
                "required": ["ok", "job"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "job": daemon_job_snapshot_output_schema()
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "axon_wait",
            "description": "Wait via Condvar wakeup (zero busy-polling) until any or all tracked async jobIds reach a terminal state (completed or failed) or timeoutMs elapses. Returns ready, pending, and unknown job snapshots in the same schema as axon_job_status.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["jobIds"],
                "properties": {
                    "jobIds": {
                        "type": "array",
                        "items": { "type": "string", "minLength": 1 },
                        "minItems": 1,
                        "maxItems": 32
                    },
                    "mode": { "type": "string", "enum": ["any", "all"], "default": "any" },
                    "timeoutMs": { "type": "integer", "minimum": 0, "maximum": 600000, "default": 30000 }
                }
            },
            "outputSchema": {
                "type": "object",
                "required": ["ok", "mode", "timedOut", "shuttingDown", "waitedMs", "ready", "pending", "unknown"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "mode": { "type": "string", "enum": ["any", "all"] },
                    "timedOut": { "type": "boolean" },
                    "shuttingDown": { "type": "boolean" },
                    "waitedMs": { "type": "integer" },
                    "ready": { "type": "array", "items": daemon_job_snapshot_output_schema() },
                    "pending": { "type": "array", "items": daemon_job_snapshot_output_schema() },
                    "unknown": { "type": "array", "items": { "type": "string" } }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "axon_read_output",
            "description": "Read a UTF-16 paginated full output handle when an axon_job_status result is truncated.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "handle": { "type": "string", "minLength": 1 },
                    "offset": { "type": "integer", "minimum": 0, "default": 0 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 65536, "default": 16000 }
                },
                "required": ["handle"]
            },
            "outputSchema": {
                "type": "object",
                "required": ["ok", "handle", "offset", "totalChars", "hasMore", "nextOffset", "chunk"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "handle": { "type": "string" },
                    "offset": { "type": "integer" },
                    "totalChars": { "type": "integer" },
                    "hasMore": { "type": "boolean" },
                    "nextOffset": { "type": ["integer", "null"] },
                    "chunk": { "type": "string" }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "axon_apply_worktree",
            "description": "Apply verified candidate edits from a retained isolated writer worktree back into workspaceKey (confined to daemon worktree dir, ownedFiles-scoped, dirty-tree guarded, optional expectedRepoHead check). Always returns verified:false.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "workspaceKey": { "type": "string", "minLength": 1 },
                    "worktreePath": { "type": "string", "minLength": 1 },
                    "ownedFiles": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 32 },
                    "expectedRepoHead": { "type": "string", "minLength": 7 },
                    "cleanupWorktree": { "type": "boolean", "default": true }
                },
                "required": ["workspaceKey", "worktreePath", "ownedFiles"]
            },
            "outputSchema": {
                "type": "object",
                "required": ["ok", "workspaceKey", "worktreePath", "repoHead", "appliedFiles", "deletedFiles", "cleanedUp", "verified"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "workspaceKey": { "type": "string" },
                    "worktreePath": { "type": "string" },
                    "repoHead": { "type": "string" },
                    "appliedFiles": { "type": "array", "items": { "type": "string" } },
                    "deletedFiles": { "type": "array", "items": { "type": "string" } },
                    "cleanedUp": { "type": "boolean" },
                    "verified": { "type": "boolean" }
                }
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": false,
                "idempotentHint": false,
                "openWorldHint": false
            }
        }),
    ]
}

fn tool_status(state: &DaemonState) -> Result<Value, String> {
    let now_ms = wall_now_ms();
    let sched = state.scheduler();
    let pool = sched.status(now_ms).map_err(|e| e.to_string())?;
    let (free_read, free_write) = sched
        .free_lane_counts(now_ms, state.writer_enabled)
        .map_err(|e| e.to_string())?;
    let (running_jobs, queued_jobs) = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        (jobs.running_count(), jobs.queued_count())
    };
    let max_queue_depth = sched.config().policy.max_queue_depth;
    let ready = free_read > 0 || free_write > 0;
    Ok(json!({
        "ok": true,
        "pool": {
            "mode": "rust_daemon",
            "summary": {
                "readyForDispatch": ready,
                "freeReadonlyIdle": free_read,
                "freeWriterIdle": free_write,
                "eligibleHttpWriterSlots": pool.eligible_http_writer_slots,
                "runningJobs": running_jobs,
                "queuedJobs": queued_jobs,
                "maxQueueDepth": max_queue_depth,
                "maxGlobalConcurrency": pool.max_global_concurrency,
                "maxCliConcurrency": pool.max_cli_concurrency,
                "effectiveGlobalConcurrency": pool
                    .host_guard
                    .as_ref()
                    .map_or(pool.max_global_concurrency, |h| h.effective_global_concurrency),
                "effectiveWriterConcurrency": pool
                    .host_guard
                    .as_ref()
                    .map_or(pool.max_global_concurrency, |h| h.effective_writer_concurrency),
                "hostPressureState": pool.host_guard.as_ref().map(|h| h.state.as_str()),
                "hostPressureReason": pool.host_guard.as_ref().and_then(|h| h.reason.as_deref()),
            },
            "hostGuard": pool.host_guard,
            "endpoints": pool.endpoints,
            "cliAccounts": pool.cli_accounts,
            "ledger": pool.ledger,
        }
    }))
}

fn tool_dispatch_arc(args: &Value, state: &Arc<DaemonState>) -> Result<Value, String> {
    let prompt = args
        .get("prompt")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "missing non-empty prompt".to_string())?
        .to_string();
    let role = args
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or("readonly")
        .to_ascii_lowercase();
    let tier_str = args
        .get("maxCostTier")
        .and_then(Value::as_str)
        .unwrap_or("free_pool");
    let requested_tier =
        CostTier::parse(tier_str).ok_or_else(|| format!("invalid maxCostTier `{tier_str}`"))?;
    let sched_policy_tier = state.scheduler().config().policy.max_cost_tier;
    if requested_tier > sched_policy_tier {
        return Err(format!(
            "requested maxCostTier `{}` exceeds policy ceiling `{}`",
            requested_tier.as_str(),
            sched_policy_tier.as_str()
        ));
    }
    let model = args
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string);
    let family = args
        .get("family")
        .and_then(Value::as_str)
        .map(str::to_string);
    let max_tokens = args
        .get("maxTokens")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|&v| v >= 1);
    let min_output_tokens = args
        .get("minOutputTokens")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|&v| v >= 1);
    let allow_truncated = args
        .get("allowTruncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let str_vec = |key: &str| -> Vec<String> {
        args.get(key)
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    };
    let exclude_slots = str_vec("excludeSlots");
    let exclude_models = str_vec("excludeModels");
    let exclude_families = str_vec("excludeFamilies");
    let is_async = args.get("async").and_then(Value::as_bool).unwrap_or(true);
    let job_id = format!("job_{}", &Uuid::new_v4().simple().to_string()[..16]);

    match role.as_str() {
        "readonly" => {
            let enqueued_at_ms = wall_now_ms();
            let title = make_job_title(&prompt);
            let cancel_flag = Arc::new(AtomicBool::new(false));
            {
                let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
                jobs.insert(DaemonJob {
                    job_id: job_id.clone(),
                    role: "readonly",
                    title,
                    status: "queued",
                    stage: "queued".to_string(),
                    slot_id: None,
                    slot_display_name: None,
                    family: None,
                    model: None,
                    cost_tier: None,
                    backend_kind: None,
                    result: None,
                    error: None,
                    workspace_root: None,
                    owned_files: Vec::new(),
                    worktree_path: None,
                    enqueued_at_ms,
                    started_at_ms: None,
                    queue_wait_ms: 0,
                    finished_at_ms: None,
                    stage_changed_at_ms: enqueued_at_ms,
                    last_activity_at_ms: enqueued_at_ms,
                    tool_calls: 0,
                    last_tool_name: None,
                    stream_bytes: 0,
                    heartbeat_count: 0,
                    last_event: None,
                    cancel_flag: Arc::clone(&cancel_flag),
                    cancel_requested_at_ms: None,
                });
            }
            let mut req = DispatchRequest::simple(prompt, requested_tier);
            req.request_id = job_id.clone();
            req.model = model;
            req.family = family;
            req.max_tokens = max_tokens;
            req.min_output_tokens = min_output_tokens;
            req.allow_truncated = allow_truncated;
            req.exclude_slots = exclude_slots;
            req.exclude_models = exclude_models;
            req.exclude_families = exclude_families;
            req.logical_task_id = Some(format!("ltask_{job_id}"));
            req.task_profile_key = Some(axon_router::TASK_PROFILE_READONLY.to_string());
            req.budget = Some(DispatchBudgetSpec::logical_default(&job_id));

            let (admission_tx, admission_rx) = if is_async {
                let (tx, rx) = mpsc::sync_channel::<AdmissionOutcome>(1);
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };

            let run = {
                let state_bg = Arc::clone(state);
                let job_id_bg = job_id.clone();
                let cancel_bg = Arc::clone(&cancel_flag);
                move || -> Result<(), String> {
                    let sched = state_bg.scheduler();
                    let Some((permit, queue_wait_ms)) = acquire_queued_permit(
                        &state_bg,
                        &sched,
                        &job_id_bg,
                        "readonly",
                        enqueued_at_ms,
                        &cancel_bg,
                        &admission_tx,
                        |now_ms| sched.try_reserve_readonly_permit(&req, now_ms),
                        |now_ms| sched.has_free_openai_readonly(&req, now_ms),
                    )?
                    else {
                        return Ok(());
                    };
                    let observer = make_live_observer(&state_bg, &job_id_bg);
                    let outcome = sched.dispatch_readonly_with_permit_and_observer(
                        &req,
                        permit,
                        queue_wait_ms,
                        &cancel_bg,
                        Some(observer),
                    );
                    if matches!(outcome, Err(PoolError::Cancelled))
                        || cancel_bg.load(Ordering::Acquire)
                    {
                        finish_cancelled(&state_bg, &job_id_bg);
                        return Ok(());
                    }
                    let now = wall_now_ms();
                    let mut jobs = state_bg.jobs.lock().unwrap_or_else(|e| e.into_inner());
                    let Some(job) = jobs.map.get_mut(&job_id_bg) else {
                        return Ok(());
                    };
                    job.finished_at_ms = Some(now);
                    job.stage_changed_at_ms = now;
                    job.last_activity_at_ms = now;
                    match outcome {
                        Ok(receipt) => {
                            let (full_text, total_utf16, truncated, handle) = store_and_truncate(
                                &state_bg.outputs,
                                receipt.text,
                                state_bg.inline_utf16_limit,
                            );
                            job.status = "completed";
                            job.stage = "completed".to_string();
                            job.slot_id = Some(receipt.slot_id.clone());
                            job.family = Some(receipt.family.clone());
                            job.model = Some(receipt.model.clone());
                            job.cost_tier = Some(receipt.cost_tier.as_str().to_string());
                            job.last_event = Some("已完成".into());
                            job.result = Some(json!({
                                "ok": true,
                                "role": "readonly",
                                "runId": receipt.run_id,
                                "logicalTaskId": receipt.logical_task_id,
                                "attemptId": receipt.attempt_id,
                                "reservationId": receipt.reservation_id,
                                "slotId": receipt.slot_id,
                                "family": receipt.family,
                                "model": receipt.model,
                                "costTier": receipt.cost_tier.as_str(),
                                "finishReason": receipt.finish_reason,
                                "usage": {
                                    "promptTokens": receipt.usage.prompt_tokens,
                                    "cachedPromptTokens": receipt.usage.cached_tokens,
                                    "completionTokens": receipt.usage.completion_tokens,
                                    "totalTokens": receipt.usage.total_tokens,
                                    "usageKnown": receipt.usage.usage_known,
                                    "costKnown": matches!(receipt.usage.cost, axon_provider::CostVisibility::Known { .. }),
                                },
                                "latencyMs": receipt.latency_ms,
                                "queueWaitMs": queue_wait_ms,
                                "prefixHash": receipt.prefix_hash,
                                "prefixBytes": receipt.prefix_bytes,
                                "redactionHits": receipt.redaction_hits,
                                "routingReason": receipt.routing_reason,
                                "fullText": full_text,
                                "fullTextChars": total_utf16,
                                "fullTextTruncated": truncated,
                                "output": {
                                    "handle": handle,
                                    "totalChars": total_utf16,
                                }
                            }));
                        }
                        Err(e) => {
                            job.status = "failed";
                            job.stage = "failed".to_string();
                            job.last_event = Some("执行失败".into());
                            job.error = Some(e.to_string());
                        }
                    }
                    state_bg.job_events.notify_all();
                    Ok(())
                }
            };

            if is_async {
                thread::spawn(move || {
                    let _ = run();
                });
                let admission = admission_rx
                    .expect("async admission channel")
                    .recv()
                    .map_err(|_| "dispatch worker exited before admission".to_string())??;
                Ok(build_async_dispatch_response(&job_id, admission))
            } else {
                run()?;
                tool_job_status(&json!({"jobId": job_id}), state)
            }
        }
        "writer" => {
            if !state.writer_enabled {
                return Err("writer lane is disabled on this daemon".into());
            }
            let isolation = args
                .get("isolation")
                .and_then(Value::as_str)
                .unwrap_or("worktree");
            if isolation != "worktree" {
                return Err("writer tasks require isolation=worktree".into());
            }
            let workspace_raw = args
                .get("workspaceKey")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| "writer tasks require workspaceKey".to_string())?;
            let repo_root = Path::new(workspace_raw)
                .canonicalize()
                .map_err(|_| "cannot resolve workspaceKey".to_string())?;
            let owned_raw: Vec<String> = args
                .get("ownedFiles")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let owned_files = validate_owned_files(&owned_raw).map_err(|e| e.to_string())?;
            let keep_worktree = args
                .get("keepWorktree")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let verify_command = args
                .get("verifyCommand")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            if let Some(ref vcmd) = verify_command {
                let decision = axon_security::l0_command::check_shell_command(vcmd);
                if !decision.allowed {
                    return Err(format!(
                        "verifyCommand blocked by L0 command guard ({:?}): {}",
                        decision.rule_id,
                        decision.reason.unwrap_or_default()
                    ));
                }
            }
            let max_turns = args
                .get("maxTurns")
                .and_then(Value::as_u64)
                .and_then(|v| usize::try_from(v).ok());
            if let Some(n) = max_turns
                && !(1..=32).contains(&n)
            {
                return Err("maxTurns must be in 1..=32".into());
            }

            let enqueued_at_ms = wall_now_ms();
            let title = make_job_title(&prompt);
            let cancel_flag = Arc::new(AtomicBool::new(false));
            {
                let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
                if jobs.has_active_overlap(&repo_root, &owned_files) {
                    return Err("ownedFiles overlap with an active writer job".into());
                }
                jobs.insert(DaemonJob {
                    job_id: job_id.clone(),
                    role: "writer",
                    title,
                    status: "queued",
                    stage: "queued".to_string(),
                    slot_id: None,
                    slot_display_name: None,
                    family: None,
                    model: None,
                    cost_tier: None,
                    backend_kind: None,
                    result: None,
                    error: None,
                    workspace_root: Some(repo_root.clone()),
                    owned_files: owned_files.clone(),
                    worktree_path: None,
                    enqueued_at_ms,
                    started_at_ms: None,
                    queue_wait_ms: 0,
                    finished_at_ms: None,
                    stage_changed_at_ms: enqueued_at_ms,
                    last_activity_at_ms: enqueued_at_ms,
                    tool_calls: 0,
                    last_tool_name: None,
                    stream_bytes: 0,
                    heartbeat_count: 0,
                    last_event: None,
                    cancel_flag: Arc::clone(&cancel_flag),
                    cancel_requested_at_ms: None,
                });
            }

            let budget_spec = DispatchBudgetSpec::logical_default(&job_id);
            let logical_task_id = budget_spec.logical_task_id.clone();
            let task_profile = axon_router::infer_writer_task_profile_key(&owned_files);
            let writer_req = WriterDispatchRequest {
                request_id: job_id.clone(),
                prompt,
                owned_files,
                max_cost_tier: requested_tier,
                model,
                family,
                max_tokens,
                min_output_tokens,
                exclude_slots,
                exclude_models,
                exclude_families,
                timeout_ms: None,
                verify_command,
                max_turns,
                logical_task_id: Some(logical_task_id),
                budget: Some(budget_spec),
                task_profile_key: Some(task_profile.to_string()),
            };

            let (admission_tx, admission_rx) = if is_async {
                let (tx, rx) = mpsc::sync_channel::<AdmissionOutcome>(1);
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };

            let run = {
                let state_bg = Arc::clone(state);
                let job_id_bg = job_id.clone();
                let cancel_bg = Arc::clone(&cancel_flag);
                move || -> Result<(), String> {
                    let sched = state_bg.scheduler();
                    let Some((permits, queue_wait_ms)) = acquire_queued_permit(
                        &state_bg,
                        &sched,
                        &job_id_bg,
                        "writer",
                        enqueued_at_ms,
                        &cancel_bg,
                        &admission_tx,
                        |now_ms| sched.try_reserve_writer_permit(&writer_req, now_ms),
                        |now_ms| sched.has_free_http_writer(&writer_req, now_ms),
                    )?
                    else {
                        return Ok(());
                    };
                    if cancel_bg.load(Ordering::Acquire) {
                        drop(permits);
                        finish_cancelled(&state_bg, &job_id_bg);
                        return Ok(());
                    }
                    set_job_stage(
                        &state_bg,
                        &job_id_bg,
                        "creating_worktree",
                        Some("创建隔离工作树"),
                    );
                    let budget_spec = writer_req
                        .budget
                        .as_ref()
                        .expect("writer request budget spec");
                    let logical_task_id = writer_req
                        .logical_task_id
                        .as_deref()
                        .unwrap_or(budget_spec.logical_task_id.as_str());
                    let wt_t0 = Instant::now();
                    let mut wt = match IsolatedWorktree::create_for_attempt(
                        &repo_root,
                        &state_bg.worktree_dir,
                        &writer_req.owned_files,
                        logical_task_id,
                        &job_id_bg,
                        Some(budget_spec.run_id.as_str()),
                        None,
                        None,
                        wall_now_ms(),
                    ) {
                        Ok(w) => w,
                        Err(e) => {
                            drop(permits);
                            finish_failed(&state_bg, &job_id_bg, e.to_string());
                            return Ok(());
                        }
                    };
                    {
                        let mut jobs = state_bg.jobs.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(job) = jobs.map.get_mut(&job_id_bg) {
                            job.worktree_path = Some(wt.worktree_path().to_path_buf());
                        }
                    }
                    if cancel_bg.load(Ordering::Acquire) {
                        drop(permits);
                        wt.cleanup();
                        finish_cancelled(&state_bg, &job_id_bg);
                        return Ok(());
                    }
                    if let Err(e) = wt.assert_clean_fresh() {
                        drop(permits);
                        wt.cleanup();
                        finish_failed(&state_bg, &job_id_bg, e.to_string());
                        return Ok(());
                    }
                    let _ = wt.set_stamp_task_id(budget_spec.task_id.clone());
                    let worktree_ms = wt_t0.elapsed().as_millis() as u64;
                    let _ = wt.mark_dispatched(None);
                    let observer = make_live_observer(&state_bg, &job_id_bg);
                    let call = sched.dispatch_writer_with_permits_and_observer(
                        &writer_req,
                        wt.worktree_path(),
                        wt.base_head(),
                        worktree_ms,
                        permits,
                        queue_wait_ms,
                        &cancel_bg,
                        Some(observer),
                    );
                    let receipt = match call {
                        Ok(r) => {
                            if cancel_bg.load(Ordering::Acquire) {
                                wt.cleanup();
                                finish_cancelled(&state_bg, &job_id_bg);
                                return Ok(());
                            }
                            r
                        }
                        Err(PoolError::Cancelled) => {
                            wt.cleanup();
                            finish_cancelled(&state_bg, &job_id_bg);
                            return Ok(());
                        }
                        Err(e) => {
                            wt.cleanup();
                            if cancel_bg.load(Ordering::Acquire) {
                                finish_cancelled(&state_bg, &job_id_bg);
                            } else {
                                finish_failed(&state_bg, &job_id_bg, e.to_string());
                            }
                            return Ok(());
                        }
                    };
                    set_job_stage(
                        &state_bg,
                        &job_id_bg,
                        "inspecting_changes",
                        Some("核查工作树改动"),
                    );
                    let report = match wt.inspect_changes(&writer_req.owned_files) {
                        Ok(rep) => rep,
                        Err(e) => {
                            wt.cleanup();
                            finish_failed(&state_bg, &job_id_bg, e.to_string());
                            return Ok(());
                        }
                    };
                    if keep_worktree {
                        let _ = wt.mark_retained_completed();
                    } else {
                        wt.cleanup();
                    }
                    let (full_text, total_utf16, truncated, handle) = store_and_truncate(
                        &state_bg.outputs,
                        receipt.text,
                        state_bg.inline_utf16_limit,
                    );
                    let now = wall_now_ms();
                    let mut jobs = state_bg.jobs.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(job) = jobs.map.get_mut(&job_id_bg) {
                        job.finished_at_ms = Some(now);
                        job.stage_changed_at_ms = now;
                        job.last_activity_at_ms = now;
                        job.status = "completed";
                        job.stage = "completed".to_string();
                        job.slot_id = Some(receipt.slot_id.clone());
                        job.family = Some(receipt.family.clone());
                        job.model = Some(receipt.model.clone());
                        job.cost_tier = Some(receipt.cost_tier.as_str().to_string());
                        job.last_event = Some("已完成".into());
                        let mut obj = json!({
                            "ok": true,
                            "role": "writer",
                            "runId": receipt.run_id,
                            "logicalTaskId": receipt.logical_task_id,
                            "attemptId": receipt.attempt_id,
                            "reservationId": receipt.reservation_id,
                            "slotId": receipt.slot_id,
                            "family": receipt.family,
                            "model": receipt.model,
                            "costTier": receipt.cost_tier.as_str(),
                            "finishReason": receipt.finish_reason,
                            "usage": {
                                "promptTokens": receipt.usage.prompt_tokens,
                                "cachedPromptTokens": receipt.usage.cached_tokens,
                                "completionTokens": receipt.usage.completion_tokens,
                                "totalTokens": receipt.usage.total_tokens,
                                "usageKnown": receipt.usage.usage_known,
                                "costKnown": matches!(receipt.usage.cost, axon_provider::CostVisibility::Known { .. }),
                            },
                            "latencyMs": receipt.latency_ms,
                            "queueWaitMs": queue_wait_ms,
                            "redactionHits": receipt.redaction_hits,
                            "routingReason": receipt.routing_reason,
                            "fullText": full_text,
                            "fullTextChars": total_utf16,
                            "fullTextTruncated": truncated,
                            "output": {
                                "handle": handle,
                                "totalChars": total_utf16,
                            },
                            "worktree": report,
                        });
                        if let Some(t) = receipt.writer_turns {
                            obj["writerTurns"] = json!(t);
                        }
                        if let Some(vp) = receipt.verify_passed {
                            obj["verifyPassed"] = json!(vp);
                        }
                        job.result = Some(obj);
                        state_bg.job_events.notify_all();
                    }
                    Ok(())
                }
            };

            if is_async {
                thread::spawn(move || {
                    let _ = run();
                });
                let admission = admission_rx
                    .expect("async admission channel")
                    .recv()
                    .map_err(|_| "dispatch worker exited before admission".to_string())??;
                Ok(build_async_dispatch_response(&job_id, admission))
            } else {
                run()?;
                tool_job_status(&json!({"jobId": job_id}), state)
            }
        }
        other => Err(format!("unsupported role `{other}`")),
    }
}

fn tool_apply_worktree(args: &Value, state: &DaemonState) -> Result<Value, String> {
    if !state.writer_enabled {
        return Err("writer lane is disabled on this daemon".into());
    }
    let workspace_raw = args
        .get("workspaceKey")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "axon_apply_worktree requires workspaceKey".to_string())?;
    let worktree_raw = args
        .get("worktreePath")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "axon_apply_worktree requires worktreePath".to_string())?;
    let owned_raw: Vec<String> = args
        .get("ownedFiles")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let owned_files = validate_owned_files(&owned_raw).map_err(|e| e.to_string())?;
    let expected_repo_head = args
        .get("expectedRepoHead")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let cleanup_worktree = args
        .get("cleanupWorktree")
        .and_then(Value::as_bool)
        .unwrap_or(true);

    let repo_root = Path::new(workspace_raw)
        .canonicalize()
        .map_err(|_| "cannot resolve workspaceKey".to_string())?;
    {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if jobs.has_active_overlap(&repo_root, &owned_files) {
            return Err("ownedFiles overlap with an active writer job".into());
        }
    }

    let report = apply_candidate_worktree(
        &repo_root,
        Path::new(worktree_raw),
        &state.worktree_dir,
        &owned_files,
        expected_repo_head,
        cleanup_worktree,
    )
    .map_err(|e| e.to_string())?;
    serde_json::to_value(report).map_err(|e| e.to_string())
}

fn is_queue_turn(
    queue: &VecDeque<QueuedEntry>,
    job_id: &str,
    role: &'static str,
    role_fast_lane_free: bool,
) -> bool {
    if role_fast_lane_free && matches!(role, "readonly" | "writer") {
        queue
            .iter()
            .find(|e| e.role == role)
            .is_some_and(|e| e.job_id == job_id)
    } else {
        queue.front().is_some_and(|e| e.job_id == job_id)
    }
}

fn remove_from_queue(state: &DaemonState, job_id: &str) {
    let mut queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
    queue.retain(|e| e.job_id != job_id);
}

fn queue_position(state: &DaemonState, job_id: &str) -> Option<usize> {
    let queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
    queue
        .iter()
        .position(|e| e.job_id == job_id)
        .map(|idx| idx + 1)
}

fn mark_job_running(state: &DaemonState, job_id: &str, queue_wait_ms: u64) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id)
        && job.status == "queued"
        && !job.cancel_flag.load(Ordering::Acquire)
    {
        job.status = "running";
        job.started_at_ms = Some(now);
        job.queue_wait_ms = queue_wait_ms;
        job.stage = "probing_slots".to_string();
        job.stage_changed_at_ms = now;
        job.last_activity_at_ms = now;
        job.last_event = Some("已获准执行".into());
    }
}

fn remove_job(state: &DaemonState, job_id: &str) {
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    jobs.map.remove(job_id);
    jobs.order.retain(|id| id != job_id);
    state.job_events.notify_all();
}

fn send_admission(tx: &Option<AdmissionSender>, val: AdmissionOutcome) {
    if let Some(sender) = tx {
        let _ = sender.send(val);
    }
}

fn build_async_dispatch_response(
    job_id: &str,
    (initial_status, queue_pos): (&'static str, Option<usize>),
) -> Value {
    let mut resp = json!({
        "ok": true,
        "jobId": job_id,
        "status": initial_status,
    });
    if let Some(pos) = queue_pos {
        resp["queuePosition"] = json!(pos);
    }
    resp
}

#[allow(clippy::too_many_arguments)]
fn acquire_queued_permit<P, R, F>(
    state: &DaemonState,
    sched: &PoolScheduler,
    job_id: &str,
    role: &'static str,
    enqueued_at_ms: u64,
    cancel_flag: &AtomicBool,
    admission_tx: &Option<AdmissionSender>,
    mut try_reserve: R,
    mut has_fast_lane_free: F,
) -> Result<Option<(P, u64)>, String>
where
    R: FnMut(u64) -> Result<P, AdmissionCheck>,
    F: FnMut(u64) -> bool,
{
    let policy = &sched.config().policy;
    let max_queue_depth = policy.max_queue_depth;
    let queue_wait_ms = policy.queue_wait_ms;

    if cancel_flag.load(Ordering::Acquire) {
        finish_cancelled(state, job_id);
        send_admission(admission_tx, Ok(("cancelled", None)));
        return Ok(None);
    }

    {
        let mut queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
        if queue.is_empty() {
            match try_reserve(enqueued_at_ms) {
                Ok(permit) => {
                    drop(queue);
                    mark_job_running(state, job_id, 0);
                    send_admission(admission_tx, Ok(("running", None)));
                    return Ok(Some((permit, 0)));
                }
                Err(AdmissionCheck::PermanentUnavailable(msg)) => {
                    drop(queue);
                    finish_failed(state, job_id, msg);
                    send_admission(admission_tx, Ok(("failed", None)));
                    return Ok(None);
                }
                Err(AdmissionCheck::BusyWaitable | AdmissionCheck::ReadyNow) => {}
            }
        }

        if max_queue_depth == 0 || queue_wait_ms == 0 {
            drop(queue);
            remove_job(state, job_id);
            let msg = "all eligible slots are busy (queueing disabled)".to_string();
            send_admission(admission_tx, Err(msg.clone()));
            return Err(msg);
        }
        if queue.len() >= max_queue_depth {
            let len = queue.len();
            drop(queue);
            remove_job(state, job_id);
            let msg = format!("dispatch queue is full ({len}/{max_queue_depth})");
            send_admission(admission_tx, Err(msg.clone()));
            return Err(msg);
        }

        queue.push_back(QueuedEntry {
            job_id: job_id.to_string(),
            role,
            enqueued_at_ms,
        });
        let pos = queue.len();
        drop(queue);
        send_admission(admission_tx, Ok(("queued", Some(pos))));
    }

    let wait_t0 = Instant::now();
    let deadline = wait_t0 + Duration::from_millis(queue_wait_ms);
    loop {
        if state.shutdown.load(Ordering::Acquire) {
            remove_from_queue(state, job_id);
            finish_failed(state, job_id, "daemon shutting down".into());
            sched.notify_all_waiters();
            return Ok(None);
        }
        if cancel_flag.load(Ordering::Acquire) {
            remove_from_queue(state, job_id);
            finish_cancelled(state, job_id);
            sched.notify_all_waiters();
            return Ok(None);
        }
        if Instant::now() >= deadline {
            remove_from_queue(state, job_id);
            finish_failed(
                state,
                job_id,
                format!("queue wait timeout after {queue_wait_ms}ms"),
            );
            sched.notify_all_waiters();
            return Ok(None);
        }

        let epoch = sched.slot_release_epoch();
        let now_ms = wall_now_ms();
        {
            let mut queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
            let fast_lane_free = has_fast_lane_free(now_ms);
            if is_queue_turn(&queue, job_id, role, fast_lane_free) {
                match try_reserve(now_ms) {
                    Ok(permit) => {
                        queue.retain(|e| e.job_id != job_id);
                        drop(queue);
                        let waited = wait_t0.elapsed().as_millis() as u64;
                        mark_job_running(state, job_id, waited);
                        sched.notify_all_waiters();
                        return Ok(Some((permit, waited)));
                    }
                    Err(AdmissionCheck::PermanentUnavailable(msg)) => {
                        queue.retain(|e| e.job_id != job_id);
                        drop(queue);
                        finish_failed(state, job_id, msg);
                        sched.notify_all_waiters();
                        return Ok(None);
                    }
                    Err(AdmissionCheck::BusyWaitable | AdmissionCheck::ReadyNow) => {}
                }
            }
        }

        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            continue;
        }
        let _ = sched.wait_for_slot_release(epoch, rem.min(Duration::from_millis(200)));
    }
}

fn finish_failed(state: &DaemonState, job_id: &str, error: String) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id) {
        job.status = "failed";
        job.stage = "failed".to_string();
        job.error = Some(error);
        job.finished_at_ms = Some(now);
        job.stage_changed_at_ms = now;
        job.last_activity_at_ms = now;
        job.last_event = Some("执行失败".into());
    }
    state.job_events.notify_all();
}

fn finish_cancelled(state: &DaemonState, job_id: &str) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id) {
        job.status = "cancelled";
        job.stage = "cancelled".to_string();
        job.error = Some("cancelled by user".into());
        job.finished_at_ms = Some(now);
        job.stage_changed_at_ms = now;
        job.last_activity_at_ms = now;
        job.last_event = Some("任务已取消".into());
    }
    state.job_events.notify_all();
}

fn make_job_title(prompt: &str) -> String {
    let (redacted, _, _) = axon_security::l0_redact::redact_text_lossless(prompt);
    let collapsed = redacted.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= MAX_TITLE_CHARS {
        collapsed
    } else {
        let mut out: String = collapsed
            .chars()
            .take(MAX_TITLE_CHARS.saturating_sub(1))
            .collect();
        out.push('…');
        out
    }
}

fn stage_label_zh(stage: &str) -> &'static str {
    match stage {
        "queued" => "排队中",
        "creating_worktree" => "创建隔离工作树",
        "probing_slots" => "探测可用槽位",
        "models" => "读取模型列表",
        "usage" => "检查账号额度",
        "running_model" | "running" => "模型执行中",
        "thinking" => "思考中",
        "tool" => "调用工具",
        "text" => "生成输出",
        "verifying" => "运行验证命令",
        "quota_after" => "收尾额度采样",
        "inspecting_changes" => "核查工作树改动",
        "cancelling" => "终止中",
        "completed" => "已完成",
        "failed" => "失败",
        "cancelled" => "已取消",
        _ => "执行中",
    }
}

fn set_job_stage(state: &DaemonState, job_id: &str, stage: &str, last_event: Option<&str>) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id) {
        if job.stage != stage {
            job.stage = stage.to_string();
            job.stage_changed_at_ms = now;
        }
        job.last_activity_at_ms = now;
        if let Some(ev) = last_event {
            job.last_event = Some(ev.to_string());
        }
    }
}

fn make_live_observer(state: &Arc<DaemonState>, job_id: &str) -> DispatchLiveCallback {
    let state_bg = Arc::clone(state);
    let job_id_owned = job_id.to_string();
    Arc::new(move |event: DispatchLiveEvent| {
        let now = wall_now_ms();
        let mut jobs = state_bg.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = jobs.map.get_mut(&job_id_owned) else {
            return;
        };
        match event {
            DispatchLiveEvent::Stage { stage, detail } => {
                if job.cancel_requested_at_ms.is_none() && job.stage != stage {
                    job.stage = stage.to_string();
                    job.stage_changed_at_ms = now;
                }
                job.last_activity_at_ms = now;
                job.heartbeat_count = job.heartbeat_count.saturating_add(1);
                job.last_event = Some(detail.unwrap_or_else(|| stage_label_zh(stage).to_string()));
            }
            DispatchLiveEvent::SlotSelected {
                slot_id,
                display_name,
                family,
                model,
                cost_tier,
                backend_kind,
            } => {
                job.slot_id = Some(slot_id);
                job.slot_display_name = Some(display_name.clone());
                job.family = Some(family);
                job.model = Some(model.clone());
                job.cost_tier = Some(cost_tier.as_str().to_string());
                job.backend_kind = Some(backend_kind);
                job.last_activity_at_ms = now;
                job.heartbeat_count = job.heartbeat_count.saturating_add(1);
                job.last_event = Some(format!("已分配 {display_name} ({model})"));
            }
            DispatchLiveEvent::Progress(ev) => {
                job.heartbeat_count = job.heartbeat_count.saturating_add(1);
                job.last_activity_at_ms = now;
                if let Some(m) = ev.model.filter(|s| !s.is_empty()) {
                    job.model = Some(m);
                }
                if let Some(tc) = ev.tool_calls {
                    job.tool_calls = job.tool_calls.max(tc);
                }
                if let Some(b) = ev.bytes {
                    job.stream_bytes = job.stream_bytes.max(b);
                }
                if let Some(tn) = ev.tool_name.filter(|s| !s.is_empty()) {
                    job.last_tool_name = Some(tn);
                }
                let next_stage = ev
                    .stage
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or(ev.step_state.as_deref().filter(|s| !s.is_empty()));
                if let Some(st) = next_stage
                    && job.cancel_requested_at_ms.is_none()
                    && job.stage != st
                {
                    job.stage = st.to_string();
                    job.stage_changed_at_ms = now;
                }
                let readable = if next_stage == Some("tool") {
                    match (job.tool_calls > 0, job.last_tool_name.as_deref()) {
                        (true, Some(tool)) => format!("调用工具 #{} · {tool}", job.tool_calls),
                        (false, Some(tool)) => format!("调用工具 {tool}"),
                        (true, None) => format!("调用工具 #{}", job.tool_calls),
                        (false, None) => stage_label_zh("tool").to_string(),
                    }
                } else if let Some(st) = next_stage {
                    stage_label_zh(st).to_string()
                } else if ev.bytes.is_some() {
                    format!("已接收 {} B", job.stream_bytes)
                } else {
                    "收到执行心跳".to_string()
                };
                job.last_event = Some(readable);
            }
        }
    })
}

fn compute_activity_state(
    status: &str,
    role: &str,
    cancel_requested: bool,
    heartbeat_count: u64,
    touched_recently: bool,
    elapsed_ms: u64,
    idle_ms: u64,
) -> &'static str {
    if cancel_requested || status == "cancelling" {
        return "cancelling";
    }
    if status == "queued" {
        return "queued";
    }
    if status != "running" {
        return "working";
    }
    if touched_recently || (heartbeat_count > 0 && idle_ms <= 30_000) {
        return "active";
    }
    if elapsed_ms <= 15_000 {
        return "starting";
    }
    let stall_threshold_ms = if role == "writer" { 180_000 } else { 120_000 };
    if idle_ms >= stall_threshold_ms {
        return "possibly_stalled";
    }
    "working"
}

struct JobSnapshot {
    job_id: String,
    role: &'static str,
    status: &'static str,
    stage: String,
    slot_id: Option<String>,
    model: Option<String>,
    enqueued_at_ms: u64,
    started_at_ms: Option<u64>,
    queue_wait_ms: u64,
    last_activity_at_ms: u64,
    tool_calls: u64,
    heartbeat_count: u64,
    last_event: Option<String>,
    cancel_requested_at_ms: Option<u64>,
    result: Option<Value>,
    error: Option<String>,
}

impl JobSnapshot {
    fn from_job(job: &DaemonJob) -> Self {
        Self {
            job_id: job.job_id.clone(),
            role: job.role,
            status: job.status,
            stage: job.stage.clone(),
            slot_id: job.slot_id.clone(),
            model: job.model.clone(),
            enqueued_at_ms: job.enqueued_at_ms,
            started_at_ms: job.started_at_ms,
            queue_wait_ms: job.queue_wait_ms,
            last_activity_at_ms: job.last_activity_at_ms,
            tool_calls: job.tool_calls,
            heartbeat_count: job.heartbeat_count,
            last_event: job.last_event.clone(),
            cancel_requested_at_ms: job.cancel_requested_at_ms,
            result: job.result.clone(),
            error: job.error.clone(),
        }
    }
}

fn snapshot_job_for_json(state: &DaemonState, snap: JobSnapshot) -> Value {
    match snap.status {
        "queued" => {
            let queue_pos = queue_position(state, &snap.job_id);
            let queued_ms = wall_now_ms().saturating_sub(snap.enqueued_at_ms);
            json!({
                "jobId": snap.job_id,
                "status": "queued",
                "queuePosition": queue_pos,
                "queuedMs": queued_ms,
            })
        }
        "running" => {
            let now = wall_now_ms();
            let elapsed_ms = snap
                .started_at_ms
                .map(|s| now.saturating_sub(s))
                .unwrap_or_else(|| now.saturating_sub(snap.enqueued_at_ms));
            let idle_ms = now.saturating_sub(snap.last_activity_at_ms);
            let activity_state = compute_activity_state(
                snap.status,
                snap.role,
                snap.cancel_requested_at_ms.is_some(),
                snap.heartbeat_count,
                false,
                elapsed_ms,
                idle_ms,
            );
            json!({
                "jobId": snap.job_id,
                "role": snap.role,
                "status": "running",
                "stage": snap.stage,
                "activityState": activity_state,
                "slotId": snap.slot_id,
                "model": snap.model,
                "queueWaitMs": snap.queue_wait_ms,
                "elapsedMs": elapsed_ms,
                "idleMs": idle_ms,
                "toolCalls": snap.tool_calls,
                "lastEvent": snap.last_event,
            })
        }
        "completed" => json!({
            "jobId": snap.job_id,
            "status": "completed",
            "result": snap.result.unwrap_or(Value::Null),
        }),
        "cancelled" => json!({
            "jobId": snap.job_id,
            "status": "cancelled",
            "error": snap.error.unwrap_or_else(|| "cancelled by user".into()),
        }),
        _ => json!({
            "jobId": snap.job_id,
            "status": "failed",
            "error": snap.error.unwrap_or_else(|| "job failed".into()),
        }),
    }
}

fn is_valid_job_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn parse_job_subroute<'a>(path: &'a str, suffix: &str) -> Option<&'a str> {
    let rest = path.strip_prefix("/api/jobs/")?.strip_suffix(suffix)?;
    if !rest.contains('/') && is_valid_job_id(rest) {
        Some(rest)
    } else {
        None
    }
}

fn parse_query_u64(req_path: &str, key: &str) -> Option<u64> {
    let (_, query) = req_path.split_once('?')?;
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == key {
            return v.trim().parse::<u64>().ok();
        }
    }
    None
}

fn has_query_param(req_path: &str, key: &str) -> bool {
    let Some((_, query)) = req_path.split_once('?') else {
        return false;
    };
    query.split('&').filter(|s| !s.is_empty()).any(|pair| {
        let (k, _) = pair.split_once('=').unwrap_or((pair, ""));
        k == key
    })
}

struct ListJobItem {
    job_id: String,
    role: &'static str,
    title: String,
    status: &'static str,
    stage: String,
    slot_id: Option<String>,
    slot_display_name: Option<String>,
    family: Option<String>,
    model: Option<String>,
    cost_tier: Option<String>,
    backend_kind: Option<&'static str>,
    result: Option<Value>,
    error: Option<String>,
    owned_files: Vec<String>,
    worktree_path: Option<PathBuf>,
    enqueued_at_ms: u64,
    started_at_ms: Option<u64>,
    queue_wait_ms: u64,
    finished_at_ms: Option<u64>,
    stage_changed_at_ms: u64,
    last_activity_at_ms: u64,
    tool_calls: u64,
    last_tool_name: Option<String>,
    stream_bytes: u64,
    heartbeat_count: u64,
    last_event: Option<String>,
    cancel_requested_at_ms: Option<u64>,
}

fn handle_list_jobs(req_path: &str, state: &DaemonState) -> Result<Value, String> {
    let limit = parse_query_u64(req_path, "limit")
        .unwrap_or(50)
        .clamp(1, 200) as usize;
    let now_ms = wall_now_ms();

    let queue_positions: HashMap<String, usize> = {
        let queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
        queue
            .iter()
            .enumerate()
            .map(|(idx, e)| (e.job_id.clone(), idx + 1))
            .collect()
    };

    let (active_items, recent_items, active_count, running_count, queued_count, total_jobs) = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let mut active = Vec::new();
        let mut recent = Vec::new();
        for job in jobs.map.values() {
            let item = ListJobItem {
                job_id: job.job_id.clone(),
                role: job.role,
                title: job.title.clone(),
                status: job.status,
                stage: job.stage.clone(),
                slot_id: job.slot_id.clone(),
                slot_display_name: job.slot_display_name.clone(),
                family: job.family.clone(),
                model: job.model.clone(),
                cost_tier: job.cost_tier.clone(),
                backend_kind: job.backend_kind,
                result: job.result.clone(),
                error: job.error.clone(),
                owned_files: job.owned_files.clone(),
                worktree_path: job.worktree_path.clone(),
                enqueued_at_ms: job.enqueued_at_ms,
                started_at_ms: job.started_at_ms,
                queue_wait_ms: job.queue_wait_ms,
                finished_at_ms: job.finished_at_ms,
                stage_changed_at_ms: job.stage_changed_at_ms,
                last_activity_at_ms: job.last_activity_at_ms,
                tool_calls: job.tool_calls,
                last_tool_name: job.last_tool_name.clone(),
                stream_bytes: job.stream_bytes,
                heartbeat_count: job.heartbeat_count,
                last_event: job.last_event.clone(),
                cancel_requested_at_ms: job.cancel_requested_at_ms,
            };
            if matches!(job.status, "running" | "queued") {
                active.push(item);
            } else {
                recent.push(item);
            }
        }
        (
            active,
            recent,
            jobs.active_count(),
            jobs.running_count(),
            jobs.queued_count(),
            jobs.map.len(),
        )
    };

    let mut seen_ids: HashSet<String> =
        HashSet::with_capacity(active_items.len() + recent_items.len());
    for item in &active_items {
        seen_ids.insert(item.job_id.clone());
    }
    for item in &recent_items {
        seen_ids.insert(item.job_id.clone());
    }

    let mut running_items: Vec<ListJobItem> = Vec::new();
    let mut queued_items: Vec<ListJobItem> = Vec::new();
    for item in active_items {
        if item.status == "queued" {
            queued_items.push(item);
        } else {
            running_items.push(item);
        }
    }
    running_items.sort_by(|a, b| {
        b.started_at_ms
            .unwrap_or(b.enqueued_at_ms)
            .cmp(&a.started_at_ms.unwrap_or(a.enqueued_at_ms))
    });
    queued_items.sort_by_key(|item| {
        (
            queue_positions
                .get(&item.job_id)
                .copied()
                .unwrap_or(usize::MAX),
            item.enqueued_at_ms,
        )
    });

    let mut active_json = Vec::with_capacity(running_items.len() + queued_items.len());
    for item in running_items {
        let mut touched_files = Vec::new();
        let mut touched_recently = false;
        let mut last_activity_ms = item.last_activity_at_ms;
        if item.role == "writer"
            && let Some(ref wt) = item.worktree_path
        {
            let started = item.started_at_ms.unwrap_or(item.enqueued_at_ms);
            for rel in &item.owned_files {
                if let Ok(meta) = fs::metadata(wt.join(rel))
                    && let Ok(modified) = meta.modified()
                    && let Ok(dur) = modified.duration_since(UNIX_EPOCH)
                {
                    let mtime_ms = dur.as_millis() as u64;
                    if mtime_ms > started {
                        touched_files.push(rel.clone());
                        if mtime_ms > last_activity_ms {
                            last_activity_ms = mtime_ms;
                        }
                        if now_ms.saturating_sub(mtime_ms) <= 30_000 {
                            touched_recently = true;
                        }
                    }
                }
            }
        }
        let effective_status = if item.cancel_requested_at_ms.is_some() {
            "cancelling"
        } else {
            item.status
        };
        let elapsed_ms = item
            .started_at_ms
            .map(|s| now_ms.saturating_sub(s))
            .unwrap_or_else(|| now_ms.saturating_sub(item.enqueued_at_ms));
        let idle_ms = now_ms.saturating_sub(last_activity_ms);
        let activity_state = compute_activity_state(
            item.status,
            item.role,
            item.cancel_requested_at_ms.is_some(),
            item.heartbeat_count,
            touched_recently,
            elapsed_ms,
            idle_ms,
        );
        active_json.push(json!({
            "jobId": item.job_id,
            "role": item.role,
            "title": item.title,
            "status": effective_status,
            "stage": item.stage,
            "stageLabel": stage_label_zh(&item.stage),
            "activityState": activity_state,
            "slotId": item.slot_id,
            "slotDisplayName": item.slot_display_name,
            "family": item.family,
            "model": item.model,
            "costTier": item.cost_tier,
            "backendKind": item.backend_kind,
            "enqueuedAtMs": item.enqueued_at_ms,
            "startedAtMs": item.started_at_ms,
            "queueWaitMs": item.queue_wait_ms,
            "stageChangedAtMs": item.stage_changed_at_ms,
            "lastActivityAtMs": last_activity_ms,
            "elapsedMs": elapsed_ms,
            "idleMs": idle_ms,
            "toolCalls": item.tool_calls,
            "lastToolName": item.last_tool_name,
            "streamBytes": item.stream_bytes,
            "heartbeatCount": item.heartbeat_count,
            "lastEvent": item.last_event,
            "ownedFiles": item.owned_files,
            "touchedFiles": touched_files,
        }));
    }
    for item in queued_items {
        let queue_pos = queue_positions.get(&item.job_id).copied();
        let queued_ms = now_ms.saturating_sub(item.enqueued_at_ms);
        active_json.push(json!({
            "jobId": item.job_id,
            "role": item.role,
            "title": item.title,
            "status": "queued",
            "stage": item.stage,
            "stageLabel": stage_label_zh(&item.stage),
            "activityState": "queued",
            "slotId": item.slot_id,
            "slotDisplayName": item.slot_display_name,
            "family": item.family,
            "model": item.model,
            "costTier": item.cost_tier,
            "backendKind": item.backend_kind,
            "enqueuedAtMs": item.enqueued_at_ms,
            "queuePosition": queue_pos,
            "queuedMs": queued_ms,
            "stageChangedAtMs": item.stage_changed_at_ms,
            "lastActivityAtMs": item.last_activity_at_ms,
            "lastEvent": item.last_event,
            "ownedFiles": item.owned_files,
        }));
    }

    let mut recent_entries: Vec<(u64, Value)> = Vec::with_capacity(recent_items.len() + limit);
    for item in recent_items {
        let sort_ts = item.finished_at_ms.unwrap_or(item.enqueued_at_ms);
        let summary_preview = item
            .result
            .as_ref()
            .and_then(|r| r.get("fullText"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .and_then(|txt| slice_utf16(txt, 0, SUMMARY_PREVIEW_UTF16 as u64).ok())
            .map(|(chunk, _, has_more, _)| {
                if has_more {
                    format!("{chunk}…")
                } else {
                    chunk
                }
            });
        let latency_ms = item
            .result
            .as_ref()
            .and_then(|r| r.get("latencyMs"))
            .and_then(Value::as_u64)
            .or_else(|| {
                item.finished_at_ms.map(|fin| {
                    fin.saturating_sub(item.started_at_ms.unwrap_or(item.enqueued_at_ms))
                })
            });
        let worktree_obj = item
            .result
            .as_ref()
            .and_then(|r| r.get("worktree"))
            .cloned();
        let changed_files = worktree_obj
            .as_ref()
            .and_then(|w| w.get("changedFiles"))
            .cloned();
        let untracked_files = worktree_obj
            .as_ref()
            .and_then(|w| w.get("untrackedFiles"))
            .cloned();
        let worktree_path_val = worktree_obj
            .as_ref()
            .and_then(|w| w.get("worktreePath"))
            .cloned()
            .or_else(|| {
                item.worktree_path
                    .as_ref()
                    .map(|p| json!(p.display().to_string()))
            });
        let usage = item.result.as_ref().and_then(|r| r.get("usage")).cloned();
        let routing_reason = item
            .result
            .as_ref()
            .and_then(|r| r.get("routingReason"))
            .cloned();
        let has_output = item
            .result
            .as_ref()
            .and_then(|r| r.get("output"))
            .and_then(|o| o.get("handle"))
            .and_then(Value::as_str)
            .is_some();

        recent_entries.push((
            sort_ts,
            json!({
                "jobId": item.job_id,
                "role": item.role,
                "title": item.title,
                "status": item.status,
                "stage": item.stage,
                "stageLabel": stage_label_zh(&item.stage),
                "slotId": item.slot_id,
                "slotDisplayName": item.slot_display_name,
                "family": item.family,
                "model": item.model,
                "costTier": item.cost_tier,
                "backendKind": item.backend_kind,
                "enqueuedAtMs": item.enqueued_at_ms,
                "startedAtMs": item.started_at_ms,
                "finishedAtMs": item.finished_at_ms,
                "queueWaitMs": item.queue_wait_ms,
                "latencyMs": latency_ms,
                "toolCalls": item.tool_calls,
                "streamBytes": item.stream_bytes,
                "error": item.error,
                "summaryPreview": summary_preview,
                "hasOutput": has_output,
                "usage": usage,
                "routingReason": routing_reason,
                "worktree": worktree_obj,
                "worktreePath": worktree_path_val,
                "changedFiles": changed_files,
                "untrackedFiles": untracked_files,
                "ownedFiles": item.owned_files,
                "source": "memory",
            }),
        ));
    }

    let sched = state.scheduler();
    if let Ok(rows) = sched.recent_dispatches(limit) {
        for row in rows {
            if seen_ids.contains(&row.request_id) {
                continue;
            }
            seen_ids.insert(row.request_id.clone());
            let sort_ts = row.finished_at_ms.unwrap_or(row.created_at_ms);
            let mapped_status = match row.status.as_str() {
                "ok" | "completed" => "completed",
                "cancelled" => "cancelled",
                "error" | "failed" => "failed",
                other => other,
            };
            let inferred_role = if row.backend_kind.contains("writer")
                || row
                    .task_profile_key
                    .as_deref()
                    .is_some_and(|k| k.starts_with("writer"))
            {
                "writer"
            } else {
                "readonly"
            };
            recent_entries.push((
                sort_ts,
                json!({
                    "jobId": row.request_id,
                    "role": inferred_role,
                    "title": row.request_id,
                    "status": mapped_status,
                    "stage": mapped_status,
                    "stageLabel": stage_label_zh(mapped_status),
                    "slotId": row.slot_id,
                    "family": row.family,
                    "model": row.model,
                    "costTier": row.cost_tier,
                    "backendKind": row.backend_kind,
                    "createdAtMs": row.created_at_ms,
                    "finishedAtMs": row.finished_at_ms,
                    "latencyMs": row.latency_ms,
                    "error": row.failure_reason.or(row.error_code),
                    "routingReason": row.routing_reason,
                    "timings": row.timings,
                    "usage": {
                        "promptTokens": row.prompt_tokens,
                        "cachedPromptTokens": row.cached_prompt_tokens,
                        "completionTokens": row.completion_tokens,
                        "totalTokens": row.total_tokens,
                        "costKnown": row.cost_known,
                    },
                    "source": "ledger",
                }),
            ));
        }
    }

    recent_entries.sort_by_key(|a| std::cmp::Reverse(a.0));
    recent_entries.truncate(limit);
    let recent_json: Vec<Value> = recent_entries.into_iter().map(|(_, v)| v).collect();

    let pool = sched.status(now_ms).map_err(|e| e.to_string())?;
    let max_queue_depth = sched.config().policy.max_queue_depth;
    let uptime_ms = now_ms.saturating_sub(state.started_at_ms);

    Ok(json!({
        "ok": true,
        "nowMs": now_ms,
        "daemon": {
            "port": state.bind_addr.port(),
            "pid": std::process::id(),
            "startedAtMs": state.started_at_ms,
            "uptimeMs": uptime_ms,
            "writerEnabled": state.writer_enabled,
            "activeJobs": active_count,
            "runningJobs": running_count,
            "queuedJobs": queued_count,
            "maxQueueDepth": max_queue_depth,
            "totalJobs": total_jobs,
            "startupReapedWorktrees": state.startup_reaped_worktrees,
        },
        "active": active_json,
        "recent": recent_json,
        "slots": {
            "cliAccounts": pool.cli_accounts,
            "endpoints": pool.endpoints,
            "readyForDispatch": pool.ready_for_dispatch,
            "maxGlobalConcurrency": pool.max_global_concurrency,
            "globalInFlight": pool.global_in_flight,
            "maxCostTier": pool.max_cost_tier,
        },
        "hostGuard": pool.host_guard,
        "ledger": pool.ledger,
    }))
}

fn handle_job_output(
    job_id: &str,
    req_path: &str,
    state: &DaemonState,
) -> (u16, &'static str, Value) {
    let offset = if has_query_param(req_path, "offset") {
        match parse_query_u64(req_path, "offset") {
            Some(v) => v,
            None => {
                return (
                    400,
                    "Bad Request",
                    json!({"ok": false, "error": "invalid offset query parameter"}),
                );
            }
        }
    } else {
        0
    };
    let limit = parse_query_u64(req_path, "limit")
        .unwrap_or(65_536)
        .clamp(1, 65_536);

    let handle = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = jobs.map.get(job_id) else {
            return (
                404,
                "Not Found",
                json!({"ok": false, "error": format!("unknown jobId `{job_id}`")}),
            );
        };
        job.result
            .as_ref()
            .and_then(|r| r.get("output"))
            .and_then(|o| o.get("handle"))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let Some(handle) = handle else {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "job output handle not available"}),
        );
    };
    let text = {
        let outputs = state.outputs.lock().unwrap_or_else(|e| e.into_inner());
        outputs.get(&handle)
    };
    let Some(text) = text else {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "output handle not found"}),
        );
    };
    if text.is_empty() && offset == 0 {
        return (
            200,
            "OK",
            json!({
                "ok": true,
                "jobId": job_id,
                "handle": handle,
                "offset": 0,
                "totalChars": 0,
                "hasMore": false,
                "nextOffset": Value::Null,
                "chunk": "",
            }),
        );
    }
    match slice_utf16(&text, offset, limit) {
        Ok((chunk, total_chars, has_more, next_offset)) => (
            200,
            "OK",
            json!({
                "ok": true,
                "jobId": job_id,
                "handle": handle,
                "offset": offset,
                "totalChars": total_chars,
                "hasMore": has_more,
                "nextOffset": next_offset,
                "chunk": chunk,
            }),
        ),
        Err(e) => (
            400,
            "Bad Request",
            json!({"ok": false, "error": e.to_string()}),
        ),
    }
}

fn run_git_readonly(wt_dir: &str, args: &[&str]) -> Result<String, String> {
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(wt_dir).args(args);
    cmd.stdin(Stdio::null());
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);
    let out = cmd
        .output()
        .map_err(|e| format!("failed spawning git: {e}"))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(if err.is_empty() {
            format!("git exited with status {}", out.status)
        } else {
            err
        });
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn handle_job_diff(job_id: &str, state: &DaemonState) -> (u16, &'static str, Value) {
    let wt_path = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        jobs.map.get(job_id).and_then(|j| j.worktree_path.clone())
    };
    let Some(wt_path) = wt_path else {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "job has no worktree"}),
        );
    };
    if !wt_path.is_dir() {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "worktree directory no longer exists"}),
        );
    }
    let Ok(canon_wt) = wt_path.canonicalize() else {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "cannot resolve worktree directory"}),
        );
    };
    let Ok(canon_base) = state.worktree_dir.canonicalize() else {
        return (
            403,
            "Forbidden",
            json!({"ok": false, "error": "cannot resolve daemon worktree root"}),
        );
    };
    if !canon_wt.starts_with(&canon_base) {
        return (
            403,
            "Forbidden",
            json!({"ok": false, "error": "worktree path escapes daemon worktree root"}),
        );
    }
    let wt_git = match dos_git_path(&canon_wt) {
        Ok(p) => p,
        Err(e) => {
            return (
                500,
                "Internal Server Error",
                json!({"ok": false, "error": e.to_string()}),
            );
        }
    };

    let stat = match run_git_readonly(&wt_git, &["diff", "--no-ext-diff", "--stat"]) {
        Ok(s) => s,
        Err(e) => {
            return (
                500,
                "Internal Server Error",
                json!({"ok": false, "error": e}),
            );
        }
    };
    let raw_diff = match run_git_readonly(&wt_git, &["diff", "--no-ext-diff"]) {
        Ok(s) => s,
        Err(e) => {
            return (
                500,
                "Internal Server Error",
                json!({"ok": false, "error": e}),
            );
        }
    };
    let raw_changed = match run_git_readonly(&wt_git, &["diff", "--name-only"]) {
        Ok(s) => s,
        Err(e) => {
            return (
                500,
                "Internal Server Error",
                json!({"ok": false, "error": e}),
            );
        }
    };
    let raw_untracked =
        match run_git_readonly(&wt_git, &["ls-files", "--others", "--exclude-standard"]) {
            Ok(s) => s,
            Err(e) => {
                return (
                    500,
                    "Internal Server Error",
                    json!({"ok": false, "error": e}),
                );
            }
        };

    let (diff, truncated) = if raw_diff.len() > MAX_DIFF_BYTES {
        let mut end = MAX_DIFF_BYTES;
        while end > 0 && !raw_diff.is_char_boundary(end) {
            end -= 1;
        }
        (raw_diff[..end].to_string(), true)
    } else {
        (raw_diff, false)
    };
    let changed_files: Vec<String> = raw_changed
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    let untracked_files: Vec<String> = raw_untracked
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();

    (
        200,
        "OK",
        json!({
            "ok": true,
            "jobId": job_id,
            "stat": stat,
            "diff": diff,
            "truncated": truncated,
            "changedFiles": changed_files,
            "untrackedFiles": untracked_files,
        }),
    )
}

fn handle_job_cancel(
    job_id: &str,
    headers: &HashMap<String, String>,
    state: &DaemonState,
) -> (u16, &'static str, Value) {
    if let Err(err) = check_ui_or_control_auth(headers, state) {
        return err;
    }

    let now = wall_now_ms();
    let transition = {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = jobs.map.get_mut(job_id) else {
            return (
                404,
                "Not Found",
                json!({"ok": false, "error": format!("unknown jobId `{job_id}`")}),
            );
        };
        match job.status {
            "queued" => {
                job.cancel_flag.store(true, Ordering::Release);
                Some("queued")
            }
            "running" => {
                job.cancel_flag.store(true, Ordering::Release);
                job.cancel_requested_at_ms = Some(now);
                job.stage = "cancelling".to_string();
                job.stage_changed_at_ms = now;
                job.last_activity_at_ms = now;
                job.last_event = Some("已请求终止，等待子进程退出".into());
                state.job_events.notify_all();
                Some("running")
            }
            terminal => {
                return (
                    200,
                    "OK",
                    json!({
                        "ok": true,
                        "jobId": job_id,
                        "cancelled": false,
                        "alreadyTerminal": true,
                        "status": terminal,
                    }),
                );
            }
        }
    };

    match transition {
        Some("queued") => {
            remove_from_queue(state, job_id);
            finish_cancelled(state, job_id);
            state.scheduler().notify_all_waiters();
            (
                200,
                "OK",
                json!({
                    "ok": true,
                    "jobId": job_id,
                    "cancelled": true,
                    "status": "cancelled",
                }),
            )
        }
        _ => (
            200,
            "OK",
            json!({
                "ok": true,
                "jobId": job_id,
                "cancelled": true,
                "status": "cancelling",
            }),
        ),
    }
}

fn handle_wait_jobs(req_path: &str, state: &DaemonState) -> Result<Value, String> {
    let query = req_path.split_once('?').map(|(_, q)| q).unwrap_or("");
    let mut ids_param: Option<&str> = None;
    let mut mode_param: Option<&str> = None;
    let mut timeout_param: Option<&str> = None;
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match k {
            "ids" => ids_param = Some(v),
            "mode" => mode_param = Some(v),
            "timeoutMs" => timeout_param = Some(v),
            _ => {}
        }
    }

    let raw_ids_str =
        ids_param.ok_or_else(|| "missing required query parameter `ids`".to_string())?;
    let decoded_ids = raw_ids_str.replace("%2C", ",").replace("%2c", ",");
    let raw_ids: Vec<String> = decoded_ids
        .split(',')
        .map(|part| part.trim().to_string())
        .collect();
    let mode = mode_param.unwrap_or("any");
    let timeout_ms = match timeout_param {
        None => 300_000u64,
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|_| format!("invalid timeoutMs `{raw}`"))?
            .min(600_000),
    };

    wait_for_jobs(state, &raw_ids, mode, timeout_ms)
}

fn wait_for_jobs(
    state: &DaemonState,
    raw_ids: &[String],
    mode: &str,
    timeout_ms: u64,
) -> Result<Value, String> {
    let ids = validate_wait_job_ids(raw_ids).map_err(|e| e.to_string())?;
    let mode = match mode {
        "any" => "any",
        "all" => "all",
        other => {
            return Err(format!("invalid mode `{other}` (expected `any` or `all`)"));
        }
    };
    let timeout_ms = timeout_ms.min(600_000);

    let t0 = Instant::now();
    let deadline = t0 + Duration::from_millis(timeout_ms);
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let (ready_snaps, pending_snaps, unknown, shutting_down, timed_out) = loop {
        let mut ready_count = 0usize;
        let mut pending_count = 0usize;
        let mut unknown_count = 0usize;
        for id in &ids {
            match jobs.map.get(id) {
                Some(job) if matches!(job.status, "queued" | "running") => pending_count += 1,
                Some(_) => ready_count += 1,
                None => unknown_count += 1,
            }
        }
        let satisfied = if mode == "any" {
            ready_count > 0 || unknown_count > 0 || pending_count == 0
        } else {
            pending_count == 0
        };
        let shutting_down = state.shutdown.load(Ordering::Acquire);
        let now = Instant::now();
        if satisfied || shutting_down || now >= deadline {
            let mut ready = Vec::with_capacity(ready_count);
            let mut pending = Vec::with_capacity(pending_count);
            let mut unknown = Vec::with_capacity(unknown_count);
            for id in &ids {
                match jobs.map.get(id) {
                    Some(job) if matches!(job.status, "queued" | "running") => {
                        pending.push(JobSnapshot::from_job(job));
                    }
                    Some(job) => {
                        ready.push(JobSnapshot::from_job(job));
                    }
                    None => unknown.push(id.clone()),
                }
            }
            let timed_out = !satisfied && !shutting_down && now >= deadline;
            break (ready, pending, unknown, shutting_down, timed_out);
        }
        let slice = (deadline - now).min(Duration::from_millis(250));
        let (g, _) = state
            .job_events
            .wait_timeout(jobs, slice)
            .unwrap_or_else(|e| e.into_inner());
        jobs = g;
    };
    drop(jobs);

    let ready_json: Vec<Value> = ready_snaps
        .into_iter()
        .map(|snap| snapshot_job_for_json(state, snap))
        .collect();
    let pending_json: Vec<Value> = pending_snaps
        .into_iter()
        .map(|snap| snapshot_job_for_json(state, snap))
        .collect();

    Ok(json!({
        "ok": true,
        "mode": mode,
        "timedOut": timed_out,
        "shuttingDown": shutting_down,
        "waitedMs": t0.elapsed().as_millis() as u64,
        "ready": ready_json,
        "pending": pending_json,
        "unknown": unknown,
    }))
}

fn tool_wait(args: &Value, state: &DaemonState) -> Result<Value, String> {
    let raw_items = args
        .get("jobIds")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing or invalid `jobIds` (expected array of strings)".to_string())?;
    let mut raw_ids = Vec::with_capacity(raw_items.len());
    for item in raw_items {
        let Some(id) = item.as_str() else {
            return Err("invalid `jobIds` item (expected string)".to_string());
        };
        raw_ids.push(id.to_string());
    }

    let mode = match args.get("mode") {
        None => "any",
        Some(v) => match v.as_str() {
            Some("any") => "any",
            Some("all") => "all",
            Some(other) => {
                return Err(format!("invalid mode `{other}` (expected `any` or `all`)"));
            }
            None => {
                return Err("invalid `mode` (expected `any` or `all`)".to_string());
            }
        },
    };

    let timeout_ms = match args.get("timeoutMs") {
        None => 30_000u64,
        Some(v) => v
            .as_u64()
            .ok_or_else(|| "invalid `timeoutMs` (expected non-negative integer)".to_string())?
            .min(600_000),
    };

    wait_for_jobs(state, &raw_ids, mode, timeout_ms)
}

fn tool_job_status(args: &Value, state: &DaemonState) -> Result<Value, String> {
    let job_id = args
        .get("jobId")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "missing jobId".to_string())?;
    let snap = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let job = jobs
            .map
            .get(job_id)
            .ok_or_else(|| format!("unknown jobId `{job_id}`"))?;
        JobSnapshot::from_job(job)
    };
    let job_json = snapshot_job_for_json(state, snap);
    Ok(json!({
        "ok": true,
        "job": job_json,
    }))
}

fn tool_read_output(args: &Value, state: &DaemonState) -> Result<Value, String> {
    let handle = args
        .get("handle")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "missing handle".to_string())?;
    let offset = args.get("offset").and_then(Value::as_u64).unwrap_or(0);
    let limit = args
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(16_000)
        .clamp(1, 65_536);
    let text = state
        .outputs
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(handle)
        .ok_or_else(|| format!("unknown output handle `{handle}`"))?;
    let (chunk, total_chars, has_more, next_offset) =
        slice_utf16(&text, offset, limit).map_err(|e| e.to_string())?;
    Ok(json!({
        "ok": true,
        "handle": handle,
        "offset": offset,
        "totalChars": total_chars,
        "hasMore": has_more,
        "nextOffset": next_offset,
        "chunk": chunk,
    }))
}

fn store_and_truncate(
    store: &Mutex<OutputStore>,
    text: String,
    inline_utf16_limit: usize,
) -> (String, u64, bool, String) {
    let total_utf16 = text.encode_utf16().count() as u64;
    let (prefix, _, has_more, _) = slice_utf16(&text, 0, inline_utf16_limit as u64)
        .unwrap_or_else(|_| (String::new(), total_utf16, false, None));
    let handle = store.lock().unwrap_or_else(|e| e.into_inner()).put(text);
    (prefix, total_utf16, has_more, handle)
}

/// Slice `text` strictly by UTF-16 code units without ever splitting a surrogate pair.
pub fn slice_utf16(
    text: &str,
    offset: u64,
    limit: u64,
) -> Result<(String, u64, bool, Option<u64>), PoolError> {
    if limit == 0 {
        return Err(PoolError::InvalidRequest("limit must be >= 1".into()));
    }
    let total = text.encode_utf16().count() as u64;
    if total == 0 || offset >= total {
        return Err(PoolError::InvalidRequest(
            "output offset is out of range".into(),
        ));
    }

    let mut utf16_pos = 0u64;
    let mut start_byte: Option<usize> = None;
    let mut end_byte: usize = text.len();
    let mut taken_utf16 = 0u64;

    for (byte_idx, ch) in text.char_indices() {
        let width = ch.len_utf16() as u64;
        if start_byte.is_none() {
            if utf16_pos == offset {
                start_byte = Some(byte_idx);
            } else if utf16_pos + width > offset {
                return Err(PoolError::InvalidRequest(
                    "offset splits a UTF-16 surrogate pair".into(),
                ));
            }
        }
        if start_byte.is_some() {
            if taken_utf16 > 0 && taken_utf16 + width > limit {
                end_byte = byte_idx;
                break;
            }
            taken_utf16 += width;
            end_byte = byte_idx + ch.len_utf8();
        }
        utf16_pos += width;
    }

    let start = start_byte
        .ok_or_else(|| PoolError::InvalidRequest("output offset is out of range".into()))?;
    let chunk = text[start..end_byte].to_string();
    let next = offset + taken_utf16;
    let has_more = next < total;
    Ok((chunk, total, has_more, has_more.then_some(next)))
}

fn check_ui_or_control_auth(
    headers: &HashMap<String, String>,
    state: &DaemonState,
) -> Result<(), (u16, &'static str, Value)> {
    if !check_bearer_header(headers, &state.control_token) {
        if !check_ui_token_header(headers, &state.ui_token) {
            return Err((
                401,
                "Unauthorized",
                json!({"ok": false, "error": "invalid or missing UI token"}),
            ));
        }
        if !is_safe_loopback_origin(headers, state.bind_addr.port()) {
            return Err((
                403,
                "Forbidden",
                json!({"ok": false, "error": "cross-origin request rejected"}),
            ));
        }
    }
    Ok(())
}

fn reload_daemon_scheduler(
    state: &DaemonState,
    next_cfg: crate::config::PoolConfig,
) -> Result<(), String> {
    crate::config::save_config(&state.config_path, &next_cfg)
        .map_err(|e| format!("保存配置失败: {e}"))?;
    let ledger = crate::ledger::PoolLedger::open(&state.db_path)
        .map_err(|e| format!("打开账本数据库失败: {e}"))?;
    let old = state.scheduler();
    let new_sched = PoolScheduler::with_cli_driver(next_cfg, ledger, old.cli_driver().clone())
        .map_err(|e| format!("重建调度器失败: {e}"))?
        .with_scheduling_mode(old.scheduling_mode())
        .with_online_policy(old.online_policy().clone())
        .with_secret_store(Arc::clone(&state.secret_store));
    new_sched.inherit_runtime_state_from(&old);
    if new_sched.config().policy.host_guard_enabled {
        let snapshot = crate::host_guard::probe_host_resources(None, wall_now_ms());
        let _ = new_sched.update_host_snapshot(snapshot);
    }
    *state.scheduler.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(new_sched);
    old.notify_all_waiters();
    state.job_events.notify_all();
    Ok(())
}

fn percent_decode_path_segment(raw: &str) -> Result<String, String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("无效的 URL 编码".into());
            }
            let hi = (bytes[i + 1] as char)
                .to_digit(16)
                .ok_or_else(|| "无效的 URL 编码".to_string())?;
            let lo = (bytes[i + 2] as char)
                .to_digit(16)
                .ok_or_else(|| "无效的 URL 编码".to_string())?;
            out.push(((hi << 4) | lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "端点 ID 不是有效的 UTF-8".to_string())
}

fn check_bearer_header(headers: &HashMap<String, String>, expected_token: &str) -> bool {
    let Some(val) = headers.get("authorization") else {
        return false;
    };
    let Some(tok) = val
        .strip_prefix("Bearer ")
        .or_else(|| val.strip_prefix("bearer "))
    else {
        return false;
    };
    constant_time_eq(tok.trim().as_bytes(), expected_token.as_bytes())
}

fn check_ui_token_header(headers: &HashMap<String, String>, expected: &str) -> bool {
    let Some(val) = headers.get("x-axon-ui-token") else {
        return false;
    };
    constant_time_eq(val.trim().as_bytes(), expected.as_bytes())
}

fn is_safe_loopback_origin(headers: &HashMap<String, String>, port: u16) -> bool {
    if let Some(origin) = headers.get("origin") {
        let trimmed = origin.trim().trim_end_matches('/');
        let allowed_ip = format!("http://127.0.0.1:{port}");
        let allowed_host = format!("http://localhost:{port}");
        if !trimmed.eq_ignore_ascii_case(&allowed_ip)
            && !trimmed.eq_ignore_ascii_case(&allowed_host)
        {
            return false;
        }
    }
    if let Some(sfs) = headers.get("sec-fetch-site") {
        let lower = sfs.trim().to_ascii_lowercase();
        if lower != "same-origin" && lower != "none" {
            return false;
        }
    }
    true
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = (a.len() != b.len()) as u8;
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= x ^ y;
    }
    diff == 0
}

fn rpc_error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn read_http_request(stream: &mut TcpStream) -> Result<Option<HttpRequest>, String> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 2048];
    let header_end = loop {
        match stream.read(&mut chunk) {
            Ok(0) => {
                if buf.is_empty() {
                    return Ok(None);
                }
                return Err("truncated HTTP headers".into());
            }
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
                if buf.len() > MAX_HEADER_BYTES {
                    return Err("HTTP headers exceed 32 KiB".into());
                }
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(_) => return Err("failed reading HTTP headers".into()),
        }
    };

    let header_text = std::str::from_utf8(&buf[..header_end - 4])
        .map_err(|_| "HTTP headers are not valid UTF-8".to_string())?;
    let mut lines = header_text.split("\r\n");
    let req_line = lines
        .next()
        .ok_or_else(|| "empty request line".to_string())?;
    let mut parts = req_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| "missing HTTP method".to_string())?
        .to_ascii_uppercase();
    let path = parts
        .next()
        .ok_or_else(|| "missing HTTP path".to_string())?
        .to_string();

    let mut headers = HashMap::new();
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    for line in lines {
        let Some((k, v)) = line.split_once(':') else {
            return Err("malformed HTTP header".into());
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim().to_string();
        if key == "content-length" {
            let parsed = val
                .parse::<usize>()
                .map_err(|_| "invalid Content-Length".to_string())?;
            if parsed > MAX_BODY_BYTES {
                return Err("request body exceeds 4 MiB".into());
            }
            content_length = Some(parsed);
        } else if key == "transfer-encoding" && val.to_ascii_lowercase().contains("chunked") {
            is_chunked = true;
        }
        headers.insert(key, val);
    }

    let mut body = buf[header_end..].to_vec();
    if is_chunked {
        while !body.windows(5).any(|w| w == b"0\r\n\r\n") {
            let n = stream
                .read(&mut chunk)
                .map_err(|_| "failed reading chunked body".to_string())?;
            if n == 0 {
                return Err("truncated chunked body".into());
            }
            body.extend_from_slice(&chunk[..n]);
            if body.len() > MAX_BODY_BYTES + 8192 {
                return Err("chunked body exceeds limit".into());
            }
        }
        body = decode_chunked(&body)?;
    } else if let Some(len) = content_length {
        while body.len() < len {
            let n = stream
                .read(&mut chunk)
                .map_err(|_| "failed reading request body".to_string())?;
            if n == 0 {
                return Err("truncated request body".into());
            }
            body.extend_from_slice(&chunk[..n]);
        }
        body.truncate(len);
    }

    Ok(Some(HttpRequest {
        method,
        path,
        headers,
        body,
    }))
}

fn decode_chunked(raw: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        let Some(rel) = raw[pos..].windows(2).position(|w| w == b"\r\n") else {
            return Err("invalid chunk header".into());
        };
        let size_line = std::str::from_utf8(&raw[pos..pos + rel])
            .map_err(|_| "non-UTF-8 chunk header".to_string())?;
        let len = usize::from_str_radix(size_line.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_| "invalid chunk size".to_string())?;
        pos += rel + 2;
        if len == 0 {
            return Ok(out);
        }
        if pos + len + 2 > raw.len() {
            return Err("truncated chunk payload".into());
        }
        if out.len() + len > MAX_BODY_BYTES {
            return Err("decoded chunked body exceeds 4 MiB".into());
        }
        out.extend_from_slice(&raw[pos..pos + len]);
        pos += len;
        if &raw[pos..pos + 2] != b"\r\n" {
            return Err("invalid chunk terminator".into());
        }
        pos += 2;
    }
}

fn send_json_response(stream: &mut TcpStream, status: u16, reason: &str, body: &Value) {
    send_json_response_with_headers(stream, status, reason, "", body);
}

fn send_json_response_with_headers(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    extra_headers: &str,
    body: &Value,
) {
    let payload = serde_json::to_vec(body).unwrap_or_else(|_| br#"{"ok":false}"#.to_vec());
    send_raw_response(
        stream,
        status,
        reason,
        "application/json",
        extra_headers,
        &payload,
    );
}

fn send_raw_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    extra_headers: &str,
    payload: &[u8],
) {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\n{extra_headers}Content-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.write_all(payload);
    let _ = stream.flush();
    // Graceful half-close + drain prevents Winsock RST (os error 10054).
    let _ = stream.shutdown(Shutdown::Write);
    let mut drain = [0u8; 256];
    while stream.read(&mut drain).is_ok_and(|n| n > 0) {}
}

fn send_empty_response(stream: &mut TcpStream, status: u16, reason: &str) {
    let header =
        format!("HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Write);
    let mut drain = [0u8; 256];
    while stream.read(&mut drain).is_ok_and(|n| n > 0) {}
}

/// Query `GET /health` on `127.0.0.1:<port>`.
pub fn query_daemon_health(port: u16) -> Result<Value, PoolError> {
    loopback_http_json(port, "GET", "/health", None, None)
}

/// Query `GET /api/status` on `127.0.0.1:<port>`.
pub fn query_daemon_status(port: u16) -> Result<Value, PoolError> {
    loopback_http_json(port, "GET", "/api/status", None, None)
}

/// Validate and deduplicate job IDs for `GET /api/jobs/wait` (1..=32 ASCII `[A-Za-z0-9_-]+` IDs).
pub fn validate_wait_job_ids(job_ids: &[String]) -> Result<Vec<String>, PoolError> {
    let mut unique = Vec::new();
    for raw in job_ids {
        let id = raw.trim();
        if id.is_empty() {
            return Err(PoolError::InvalidRequest("job id must not be empty".into()));
        }
        if !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(PoolError::InvalidRequest(format!(
                "invalid job id `{id}`: only ASCII alphanumeric, `_`, and `-` are allowed"
            )));
        }
        if !unique.iter().any(|existing: &String| existing == id) {
            unique.push(id.to_string());
        }
    }
    if unique.is_empty() {
        return Err(PoolError::InvalidRequest(
            "ids must contain at least 1 job id".into(),
        ));
    }
    if unique.len() > 32 {
        return Err(PoolError::InvalidRequest(format!(
            "ids must contain at most 32 unique job ids (got {})",
            unique.len()
        )));
    }
    Ok(unique)
}

/// Long-poll `GET /api/jobs/wait` on `127.0.0.1:<port>` until any/all tracked jobs reach a terminal state.
pub fn wait_daemon_jobs(
    port: u16,
    job_ids: &[String],
    wait_all: bool,
    timeout_ms: u64,
) -> Result<Value, PoolError> {
    let clean_ids = validate_wait_job_ids(job_ids)?;
    let mode = if wait_all { "all" } else { "any" };
    let clamped = timeout_ms.min(600_000);
    let path = format!(
        "/api/jobs/wait?ids={}&mode={mode}&timeoutMs={clamped}",
        clean_ids.join(",")
    );
    loopback_http_json_with_timeout(
        port,
        "GET",
        &path,
        None,
        None,
        Duration::from_millis(clamped.saturating_add(15_000)),
    )
}

/// Request graceful `POST /shutdown` using the `controlToken` stored in `daemon-<port>.json`.
pub fn request_daemon_shutdown(port: u16, state_dir: &Path) -> Result<Value, PoolError> {
    let meta_path = runtime_meta_path(state_dir, port);
    let raw = fs::read_to_string(&meta_path)
        .map_err(|e| PoolError::Daemon(format!("cannot read daemon metadata: {e}")))?;
    let meta: DaemonRuntimeMeta = serde_json::from_str(&raw)?;
    loopback_http_json(
        port,
        "POST",
        "/shutdown",
        Some(&meta.control_token),
        Some(&json!({})),
    )
}

fn loopback_http_json(
    port: u16,
    method: &str,
    path: &str,
    bearer_token: Option<&str>,
    body: Option<&Value>,
) -> Result<Value, PoolError> {
    loopback_http_json_with_timeout(
        port,
        method,
        path,
        bearer_token,
        body,
        Duration::from_secs(5),
    )
}

fn loopback_http_json_with_timeout(
    port: u16,
    method: &str,
    path: &str,
    bearer_token: Option<&str>,
    body: Option<&Value>,
    read_timeout: Duration,
) -> Result<Value, PoolError> {
    let addr = ("127.0.0.1", port)
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| PoolError::Daemon("failed resolving loopback".into()))?;
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(3))
        .map_err(|e| PoolError::Daemon(format!("connect 127.0.0.1:{port}: {e}")))?;
    let _ = stream.set_read_timeout(Some(read_timeout));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let body_bytes = match body {
        Some(v) => serde_json::to_vec(v)?,
        None => Vec::new(),
    };
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body_bytes.len()
    );
    if !body_bytes.is_empty() {
        req.push_str("Content-Type: application/json\r\n");
    }
    if let Some(tok) = bearer_token {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    if !body_bytes.is_empty() {
        stream.write_all(&body_bytes)?;
    }
    stream.flush()?;

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp)?;
    let Some(split) = resp.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(PoolError::Daemon("invalid HTTP response".into()));
    };
    let status_line = std::str::from_utf8(&resp[..split])
        .unwrap_or("")
        .lines()
        .next()
        .unwrap_or("");
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let parsed: Value = serde_json::from_slice(&resp[split + 4..])?;
    if !(200..300).contains(&code) {
        return Err(PoolError::Daemon(format!(
            "daemon returned HTTP {code}: {}",
            parsed
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("request rejected")
        )));
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utf16_slicing_preserves_surrogate_pairs_and_cjk() {
        let s = "A中😀B界🚀C";
        let total = s.encode_utf16().count() as u64;
        // 'A'(1) + '中'(1) + '😀'(2) + 'B'(1) + '界'(1) + '🚀'(2) + 'C'(1) = 9 UTF-16 units
        assert_eq!(total, 9);

        let mut reassembled = String::new();
        let mut offset = 0u64;
        loop {
            let (chunk, tot, has_more, next) = slice_utf16(s, offset, 3).unwrap();
            assert_eq!(tot, total);
            assert!(!chunk.is_empty());
            reassembled.push_str(&chunk);
            if !has_more {
                assert_eq!(next, None);
                break;
            }
            offset = next.unwrap();
        }
        assert_eq!(reassembled, s);
        // Offset 3 sits inside '😀' (units 2..4) and must be rejected.
        assert!(slice_utf16(s, 3, 2).is_err());
    }
}
