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

use std::collections::{HashMap, VecDeque};
use std::env;
use std::fs;
use std::io::Write;
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, mpsc};
use std::thread;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tempfile::NamedTempFile;
use uuid::Uuid;

use axon_pool_scheduler::scheduler::{PoolScheduler, wall_now_ms};
use axon_pool_transport::PoolError;
use axon_pool_worktree::worktree::paths_overlap;

mod client;
mod compute_api_state;
pub use compute_api_state::ComputeDaemonOptions;
use compute_api_state::{ComputeBarrier, ComputeCaseContext, ComputeTestControl};
mod dispatch;
mod http_api;
mod jobs_api;
mod mcp;
mod mission_http;
mod mission_mcp;
mod miton_client;
mod openai_gateway;
mod readonly_guard;
mod retry;
mod sandbox_api;
mod slot_ledger_api;

pub use client::{
    query_daemon_health, query_daemon_status, request_daemon_shutdown,
    request_daemon_shutdown_with_drain, validate_wait_job_ids, wait_daemon_jobs,
};
pub use jobs_api::slice_utf16;

pub const DEFAULT_DAEMON_PORT: u16 = 4771;
pub const DEFAULT_INLINE_UTF16_LIMIT: usize = 16_000;

mod lifecycle;

pub use lifecycle::{
    ServerBlockingState, StartupReconciliationReport, reconcile_managed_jobs_on_startup,
};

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
(`role: \"readonly\"`, `maxCostTier: \"free_pool\"`, `async: true`) or `axon_dispatch_batch` \
(sharing `workspaceKey`/`swarmId`/`maxCostTier`) to offload multi-file investigation, independent \
review, or parallel analysis and save lead quota. Note: `readonly` slots (especially CLI readonly \
slots) have NO disk/file-reading tools by default; pass `referenceFiles` (supports \
`path:start-end` line slices) or `contextSymbols`, OR pass `enableReadonlyTools: true` with \
`workspaceKey` to run zero-worktree explorer mode (`read_file` + `search_text` + `list_files` \
only, tiered L0 placeholder redaction with high-confidence secrets hard-blocked). Pass optional \
`taskKind`/`minCapability` (`light`/`standard`/`deep`) for semantic capability-tier routing, and \
`outputSchema` on readonly calls for JSON validation with automatic 1x slot-rotation retry. Use \
`role: \"writer\"` (`isolation: \"worktree\"`, disjoint `ownedFiles`, `keepWorktree: true`) only \
when `writerEnabled` is true; always attach precise `contextSymbols` and a minimal single-crate \
`verifyCommand` so writers finish cleanly without over-running verification. Writers never \
auto-merge: for multi-job concurrency, drive a rolling streaming pipeline with \
`axon_wait(mode=\"any\")` — as each job completes, inspect `axon_read_diff` / `worktree.diffBrief`, \
refine completed worktrees if needed with `axon_retry(allowCompleted=true)`, enqueue verified \
slices into `axon_apply_batch`, and refill idle slots immediately instead of blocking on \
`mode=\"all\"`. Free-pool writers automatically enable adaptive tail-latency hedging (override \
with `hedgeAfterMs`, or pass `0` to disable). Read truncated outputs with `axon_read_output`, \
and never accept empty receipts. Never transmit secrets or credentials, forbid worker recursion, \
never escalate past `free_pool` without explicit user approval, and fall back locally if \
unavailable or L0-blocked.";

/// Optional test/runtime hook overriding the native OS sandbox probe for isolated writers.
pub type SandboxProbeHook = Arc<dyn Fn() -> axon_security::SandboxProbeReport + Send + Sync>;

/// Optional daemon hardening policy (scope projection + pre-isolation sandbox probe gate).
#[derive(Clone)]
pub struct DaemonHardeningConfig {
    pub restricted_scopes: Vec<String>,
    pub enforce_sandbox_probe: bool,
    pub sandbox_probe_hook: Option<SandboxProbeHook>,
}

impl std::fmt::Debug for DaemonHardeningConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DaemonHardeningConfig")
            .field("restricted_scopes", &self.restricted_scopes)
            .field("enforce_sandbox_probe", &self.enforce_sandbox_probe)
            .field("sandbox_probe_hook", &self.sandbox_probe_hook.is_some())
            .finish()
    }
}

impl Default for DaemonHardeningConfig {
    fn default() -> Self {
        Self {
            restricted_scopes: Vec::new(),
            enforce_sandbox_probe: true,
            sandbox_probe_hook: None,
        }
    }
}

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

    /// Block until the daemon stops (e.g. via `POST /shutdown`) without triggering stop.
    pub fn wait(mut self) {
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
    pinned_slot: Option<String>,
    #[allow(dead_code)]
    enqueued_at_ms: u64,
    blocked_epoch: Option<u64>,
    blocked_at_ms: Option<u64>,
}

type AdmissionOutcome = Result<(&'static str, Option<usize>), String>;
type AdmissionSender = mpsc::SyncSender<AdmissionOutcome>;

#[derive(Debug)]
struct DaemonState {
    scheduler: RwLock<Arc<PoolScheduler>>,
    config_path: PathBuf,
    db_path: PathBuf,
    secret_store: Arc<axon_pool_transport::secrets::SecretStore>,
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
    #[allow(dead_code)]
    daemon_epoch: String,
    #[allow(dead_code)]
    build_cache: Arc<axon_pool_worktree::build_cache::BuildCachePool>,
    worktree_pool: Arc<axon_pool_worktree::worktree_pool::StandbyWorktreePool>,
    #[allow(dead_code)]
    merge_queues: Arc<axon_pool_worktree::merge_queue::RepoMergeQueueRegistry>,
    missions: Arc<axon_pool_scheduler::mission::MissionManager>,
    compute: Arc<axon_pool_scheduler::compute::ComputeOrchestrator>,
    compute_db_path: Option<PathBuf>,
    compute_test_control: Arc<ComputeTestControl>,
    compute_barrier: Arc<ComputeBarrier>,
    compute_case_context: Arc<ComputeCaseContext>,
    compute_test_control_enabled: bool,
    compute_run_id: String,
    compute_instance_id: String,
    policy_profile: Arc<axon_pool_transport::policy_profile::PolicyProfileStore>,
    startup_reaped_worktrees: usize,
    shutdown: Arc<AtomicBool>,
    in_flight_http: Arc<std::sync::atomic::AtomicUsize>,
    shutdown_drain_ms: Arc<std::sync::atomic::AtomicU64>,
    drain_mu: Mutex<()>,
    drain_cv: Arc<Condvar>,
    queue: Mutex<VecDeque<QueuedEntry>>,
    queue_turn_seq: std::sync::atomic::AtomicU64,
    jobs: Mutex<JobStore>,
    job_events: Arc<Condvar>,
    outputs: Mutex<OutputStore>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
    hardening: DaemonHardeningConfig,
    swarms: lifecycle::SwarmRetirementRegistry,
    sandbox_exec_inflight: Arc<std::sync::atomic::AtomicUsize>,
    sandbox_exec_cancels: Mutex<HashMap<String, Arc<AtomicBool>>>,
    sandbox_rate_window: Mutex<VecDeque<u64>>,
    miton_client: Option<Arc<miton_client::MitonClient>>,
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
    retry_meta: Option<Box<retry::WriterRetryMeta>>,
    blocking_state: Option<lifecycle::ServerBlockingState>,
    blocking_reason: Option<String>,
    archived: bool,
    swarm_id: Option<String>,
    parent_job_id: Option<String>,
    prefill_elapsed_ms: Option<u64>,
    estimated_context_tokens: Option<u64>,
    warnings: Vec<String>,
}

impl DaemonState {
    fn scheduler(&self) -> Arc<PoolScheduler> {
        Arc::clone(&self.scheduler.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub(super) fn compute_now_ms(&self) -> u64 {
        if self.compute_test_control_enabled {
            self.compute_test_control.now_ms()
        } else {
            wall_now_ms()
        }
    }

    fn active_default_hedge_ms(&self) -> Option<u64> {
        let cfg = self.scheduler().config().policy.default_hedge_after_ms;
        self.policy_profile
            .snapshot()
            .profile
            .effective_default_hedge_ms(cfg)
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
    spawn_daemon_with_hooks(
        opts,
        scheduler,
        axon_pool_transport::context_pack::DaemonHooks::default(),
    )
}

/// Spawn the daemon on a background thread with explicit context-pack hooks.
pub fn spawn_daemon_with_hooks(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
) -> Result<DaemonHandle, PoolError> {
    spawn_daemon_with_hardening(opts, scheduler, hooks, DaemonHardeningConfig::default())
}

/// Spawn the daemon with explicit R2 [`ComputeDaemonOptions`] (loopback-only).
pub fn spawn_daemon_with_compute_options(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    compute_opts: ComputeDaemonOptions,
) -> Result<DaemonHandle, PoolError> {
    spawn_daemon_inner(
        opts,
        scheduler,
        axon_pool_transport::context_pack::DaemonHooks::default(),
        DaemonHardeningConfig::default(),
        compute_opts,
    )
}

/// Spawn the daemon delegating compute-pool and OpenAI gateway calls to a standalone Miton process.
pub fn spawn_daemon_with_miton(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    miton_url: String,
    miton_token_file: Option<PathBuf>,
) -> Result<DaemonHandle, PoolError> {
    spawn_daemon_with_compute_options(
        opts,
        scheduler,
        ComputeDaemonOptions {
            miton_url: Some(miton_url),
            miton_token_file,
            ..ComputeDaemonOptions::default()
        },
    )
}

/// Spawn the daemon with explicit AECP test-control flag and optional `run_id` (loopback-only).
pub fn spawn_daemon_with_compute_test_control(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    enable_compute_test_control: bool,
    compute_run_id: Option<String>,
) -> Result<DaemonHandle, PoolError> {
    spawn_daemon_with_compute_options(
        opts,
        scheduler,
        ComputeDaemonOptions {
            enable_test_control: enable_compute_test_control,
            run_id: compute_run_id,
            ..ComputeDaemonOptions::default()
        },
    )
}

/// Spawn the daemon on a background thread with explicit context-pack hooks and hardening policy.
pub fn spawn_daemon_with_hardening(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
    hardening: DaemonHardeningConfig,
) -> Result<DaemonHandle, PoolError> {
    spawn_daemon_inner(opts, scheduler, hooks, hardening, ComputeDaemonOptions::default())
}

fn spawn_daemon_inner(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
    hardening: DaemonHardeningConfig,
    compute_opts: ComputeDaemonOptions,
) -> Result<DaemonHandle, PoolError> {
    let probe_on_start = opts.probe_on_start;
    let (listener, meta, state) =
        prepare_daemon_inner(opts, scheduler, hooks, hardening, compute_opts)?;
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
            run_accept_loop(listener, Arc::clone(&state));
            wait_for_graceful_drain(&state);
            state.worktree_pool.drain_all();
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
    serve_daemon_with_hooks(
        opts,
        scheduler,
        axon_pool_transport::context_pack::DaemonHooks::default(),
    )
}

/// Serve the daemon synchronously on the current thread with explicit context-pack hooks.
pub fn serve_daemon_with_hooks(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
) -> Result<(), PoolError> {
    serve_daemon_with_hardening(opts, scheduler, hooks, DaemonHardeningConfig::default())
}

/// Serve the daemon synchronously with explicit R2 [`ComputeDaemonOptions`] (loopback-only).
pub fn serve_daemon_with_compute_options(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    compute_opts: ComputeDaemonOptions,
) -> Result<(), PoolError> {
    serve_daemon_inner(
        opts,
        scheduler,
        axon_pool_transport::context_pack::DaemonHooks::default(),
        DaemonHardeningConfig::default(),
        compute_opts,
    )
}

/// Serve the daemon synchronously with hooks and optional Miton proxy delegation.
pub fn serve_daemon_with_miton(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
    miton_url: Option<String>,
    miton_token_file: Option<PathBuf>,
) -> Result<(), PoolError> {
    serve_daemon_inner(
        opts,
        scheduler,
        hooks,
        DaemonHardeningConfig::default(),
        ComputeDaemonOptions {
            miton_url,
            miton_token_file,
            ..ComputeDaemonOptions::default()
        },
    )
}

/// Serve the daemon synchronously with explicit AECP test-control flag and optional `run_id` (loopback-only).
pub fn serve_daemon_with_compute_test_control(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    enable_compute_test_control: bool,
    compute_run_id: Option<String>,
) -> Result<(), PoolError> {
    serve_daemon_with_compute_options(
        opts,
        scheduler,
        ComputeDaemonOptions {
            enable_test_control: enable_compute_test_control,
            run_id: compute_run_id,
            ..ComputeDaemonOptions::default()
        },
    )
}

/// Serve the daemon synchronously on the current thread with explicit hooks and hardening policy.
pub fn serve_daemon_with_hardening(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
    hardening: DaemonHardeningConfig,
) -> Result<(), PoolError> {
    serve_daemon_inner(opts, scheduler, hooks, hardening, ComputeDaemonOptions::default())
}

fn serve_daemon_inner(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
    hardening: DaemonHardeningConfig,
    compute_opts: ComputeDaemonOptions,
) -> Result<(), PoolError> {
    let probe_on_start = opts.probe_on_start;
    let (listener, meta, state) =
        prepare_daemon_inner(opts.clone(), scheduler, hooks, hardening, compute_opts)?;
    let meta_path = runtime_meta_path(&opts.state_dir, meta.port);
    if probe_on_start {
        spawn_startup_probe(&state);
    }
    let host_monitor = spawn_daemon_host_monitor(&state);
    run_accept_loop(listener, Arc::clone(&state));
    wait_for_graceful_drain(&state);
    state.worktree_pool.drain_all();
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
            let mut prev = axon_pool_transport::host_guard::CpuTickSample {
                idle_ticks: 0,
                total_ticks: 0,
            };
            while !state_bg.shutdown.load(Ordering::Relaxed) {
                let snapshot = axon_pool_transport::host_guard::probe_host_resources(
                    Some(&mut prev),
                    wall_now_ms(),
                );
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
    let state_bg = Arc::clone(state);
    let shutdown_bg = Arc::clone(&state.shutdown);
    let _ = thread::Builder::new()
        .name("axon-daemon-startup-probe".into())
        .spawn(move || {
            while !shutdown_bg.load(Ordering::Acquire) {
                let _ = state_bg.scheduler().probe_cli_if_needed(true, &shutdown_bg);
                let mut slept_ms = 0u64;
                while slept_ms < 45_000 && !shutdown_bg.load(Ordering::Acquire) {
                    let step = 500u64.min(45_000 - slept_ms);
                    thread::sleep(Duration::from_millis(step));
                    slept_ms = slept_ms.saturating_add(step);
                }
            }
        });
}

fn reap_startup_state(worktree_dir: &Path, scheduler: &PoolScheduler, daemon_epoch: &str) -> usize {
    let now = wall_now_ms();
    if let Ok(mut ledger) = scheduler.ledger.lock() {
        let _ = ledger.reap_stale_epoch_leases(daemon_epoch);
        let _ = lifecycle::reconcile_managed_jobs_on_startup(&mut ledger, now);
    }
    let mut removed = scheduler
        .reap_abandoned_worktrees(worktree_dir, now)
        .map(|items| items.iter().filter(|o| o.worktree_removed).count())
        .unwrap_or(0);
    let standby = axon_pool_worktree::worktree_pool::standby_base_dir(worktree_dir);
    if standby.is_dir() {
        removed += scheduler
            .reap_abandoned_worktrees(&standby, now)
            .map(|items| items.iter().filter(|o| o.worktree_removed).count())
            .unwrap_or(0);
    }
    removed
}

fn build_daemon_cache_pool(
    state_dir: &Path,
    scheduler: &PoolScheduler,
) -> Arc<axon_pool_worktree::build_cache::BuildCachePool> {
    let cache_slots = scheduler
        .config()
        .policy
        .max_writer_concurrency
        .unwrap_or(scheduler.config().policy.max_global_concurrency)
        .max(1);
    Arc::new(axon_pool_worktree::build_cache::BuildCachePool::new(
        axon_pool_worktree::build_cache::default_build_cache_dir(state_dir),
        cache_slots,
    ))
}

#[cfg(test)]
fn prepare_daemon(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
    hardening: DaemonHardeningConfig,
) -> Result<(TcpListener, DaemonRuntimeMeta, Arc<DaemonState>), PoolError> {
    prepare_daemon_inner(opts, scheduler, hooks, hardening, ComputeDaemonOptions::default())
}

fn init_compute_test_control(
    db_path: &Path,
    state_dir: &Path,
    enable_compute_test_control: bool,
) -> (Arc<ComputeTestControl>, u64) {
    let clock_path = (enable_compute_test_control && db_path != Path::new(":memory:")).then(|| {
        db_path
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or(state_dir)
            .join("aecp-virtual-clock.ms")
    });
    let ctrl = Arc::new(ComputeTestControl::load(clock_path));
    let initial_now = if enable_compute_test_control { ctrl.now_ms() } else { wall_now_ms() };
    (ctrl, initial_now)
}

fn resolve_compute_opts(
    compute_opts: ComputeDaemonOptions,
) -> Result<(bool, String, String, axon_pool_scheduler::compute::VerifierMode, Arc<ComputeCaseContext>), PoolError> {
    let verifier_mode = match compute_opts.verifier_mode.as_deref() {
        Some(raw) => axon_pool_scheduler::compute::parse_verifier_mode(raw)
            .map_err(|e| PoolError::Daemon(e.to_string()))?,
        None => axon_pool_scheduler::compute::VerifierMode::Simulated,
    };
    let case_ctx = Arc::new(ComputeCaseContext::new(
        compute_opts.seed,
        compute_opts.contract_manifest_sha256,
        compute_opts.binary_sha256,
    ));
    let run_id = compute_opts.run_id.unwrap_or_else(|| "default".to_string());
    let instance_id = compute_opts
        .instance_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("inst-{}", &Uuid::new_v4().simple().to_string()[..8]));
    Ok((compute_opts.enable_test_control, run_id, instance_id, verifier_mode, case_ctx))
}

fn hydrate_compute_active_context(
    compute: &axon_pool_scheduler::compute::ComputeOrchestrator,
    case_ctx: &ComputeCaseContext,
    explicit_run_id: Option<&str>,
    fallback_run_id: &str,
    now_ms: u64,
) {
    if let Ok((existing_run, existing_round, existing_case)) = compute.get_active_context() {
        let run_to_persist = explicit_run_id
            .or_else(|| existing_run.is_none().then_some(fallback_run_id));
        if let Some(rid) = run_to_persist {
            let _ = compute.merge_active_context(Some(rid), None, None, now_ms);
        }
        case_ctx.hydrate_persisted(existing_round, existing_case);
    }
}

struct ComputeRuntimeBoot {
    test_control_enabled: bool,
    run_id: String,
    instance_id: String,
    case_context: Arc<ComputeCaseContext>,
    test_control: Arc<ComputeTestControl>,
    orchestrator: Arc<axon_pool_scheduler::compute::ComputeOrchestrator>,
    db_path: Option<PathBuf>,
}

fn init_compute_runtime(
    db_path: &Path,
    state_dir: &Path,
    compute_opts: ComputeDaemonOptions,
) -> Result<ComputeRuntimeBoot, PoolError> {
    let explicit_run_id = compute_opts.run_id.clone();
    let (test_control_enabled, run_id, instance_id, verifier_mode, case_context) =
        resolve_compute_opts(compute_opts)?;
    let (test_control, initial_now_ms) =
        init_compute_test_control(db_path, state_dir, test_control_enabled);
    let (orchestrator, compute_db_path) =
        open_compute_orchestrator(db_path, state_dir, initial_now_ms)?;
    orchestrator.set_verifier_mode(verifier_mode);
    hydrate_compute_active_context(
        &orchestrator,
        &case_context,
        explicit_run_id.as_deref(),
        &run_id,
        initial_now_ms,
    );
    Ok(ComputeRuntimeBoot {
        test_control_enabled,
        run_id,
        instance_id,
        case_context,
        test_control,
        orchestrator,
        db_path: compute_db_path,
    })
}

fn prepare_daemon_inner(
    opts: DaemonOptions,
    scheduler: Arc<PoolScheduler>,
    hooks: axon_pool_transport::context_pack::DaemonHooks,
    hardening: DaemonHardeningConfig,
    compute_opts: ComputeDaemonOptions,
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
    let daemon_epoch = Uuid::new_v4().to_string();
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

    let startup_reaped_worktrees =
        reap_startup_state(&opts.worktree_dir, &scheduler, &daemon_epoch);
    axon_pool_worktree::retry_support::sweep_expired_failed_worktrees(
        &opts.worktree_dir,
        wall_now_ms(),
    );
    let build_cache = build_daemon_cache_pool(&opts.state_dir, &scheduler);
    let worktree_pool = Arc::new(axon_pool_worktree::worktree_pool::StandbyWorktreePool::new());
    let merge_queues = Arc::new(axon_pool_worktree::merge_queue::RepoMergeQueueRegistry::new());

    if !scheduler.secret_store().is_persistent() {
        scheduler.secret_store().bind_path_and_load(
            axon_pool_transport::secrets::secrets_path_for_state_dir(&opts.state_dir),
        )?;
    }
    axon_pool_transport::set_default_connect_policy(
        scheduler.config().policy.network_connect_policy(),
    );
    let secret_store = Arc::clone(scheduler.secret_store());
    let miton_url = compute_opts
        .miton_url
        .clone()
        .or_else(|| env::var("AXON_MITON_URL").ok())
        .filter(|s| !s.trim().is_empty());
    let miton_token_file = compute_opts
        .miton_token_file
        .clone()
        .or_else(|| env::var_os("AXON_MITON_TOKEN_FILE").map(PathBuf::from));
    let miton_client = match miton_url {
        Some(url) => Some(Arc::new(miton_client::MitonClient::from_url_and_token_file(
            &url,
            miton_token_file.as_deref(),
        )?)),
        None => None,
    };

    let cboot = init_compute_runtime(&opts.db_path, &opts.state_dir, compute_opts)?;
    let policy_profile = Arc::clone(scheduler.policy_profile_store());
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
        daemon_epoch,
        build_cache,
        worktree_pool,
        merge_queues,
        missions: Arc::new(axon_pool_scheduler::mission::MissionManager::new()),
        compute: cboot.orchestrator,
        compute_db_path: cboot.db_path,
        compute_test_control: cboot.test_control,
        compute_barrier: Arc::new(ComputeBarrier::default()),
        compute_case_context: cboot.case_context,
        compute_test_control_enabled: cboot.test_control_enabled,
        compute_run_id: cboot.run_id,
        compute_instance_id: cboot.instance_id,
        policy_profile,
        startup_reaped_worktrees,
        shutdown: Arc::new(AtomicBool::new(false)),
        in_flight_http: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        shutdown_drain_ms: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        drain_mu: Mutex::new(()),
        drain_cv: Arc::new(Condvar::new()),
        queue: Mutex::new(VecDeque::new()),
        queue_turn_seq: std::sync::atomic::AtomicU64::new(0),
        jobs: Mutex::new(JobStore::default()),
        job_events: Arc::new(Condvar::new()),
        outputs: Mutex::new(OutputStore::default()),
        hooks,
        hardening,
        swarms: lifecycle::SwarmRetirementRegistry::default(),
        sandbox_exec_inflight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        sandbox_exec_cancels: Mutex::new(HashMap::new()),
        sandbox_rate_window: Mutex::new(VecDeque::new()),
        miton_client,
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
            http_api::handle_connection(stream, state_bg);
        });
    }
}

fn wait_for_graceful_drain(state: &DaemonState) {
    let drain_ms = state.shutdown_drain_ms.load(Ordering::Acquire).min(30_000);
    if drain_ms == 0 {
        return;
    }
    let deadline = std::time::Instant::now() + Duration::from_millis(drain_ms);
    while state.in_flight_http.load(Ordering::Acquire) > 0
        || state
            .jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_count()
            > 0
    {
        let now = std::time::Instant::now();
        let Some(rem) = deadline.checked_duration_since(now) else {
            break;
        };
        if rem.is_zero() {
            break;
        }
        let g = state.drain_mu.lock().unwrap_or_else(|e| e.into_inner());
        let _ = state
            .drain_cv
            .wait_timeout(g, rem.min(Duration::from_millis(50)));
    }
}

fn open_compute_orchestrator(
    db_path: &Path,
    state_dir: &Path,
    initial_now_ms: u64,
) -> Result<(Arc<axon_pool_scheduler::compute::ComputeOrchestrator>, Option<PathBuf>), PoolError> {
    let (store, path) = if db_path == Path::new(":memory:") {
        (axon_store::compute::ComputeStore::open_in_memory(), None)
    } else {
        let p = db_path
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or(state_dir)
            .join("aecp-compute.sqlite");
        (axon_store::compute::ComputeStore::open(&p), Some(p))
    };
    let store = store.map_err(|e| PoolError::Daemon(format!("failed to open AECP store: {e}")))?;
    let orch = axon_pool_scheduler::compute::ComputeOrchestrator::new_at(
        store,
        axon_pool_scheduler::compute::OrchestratorConfig::default(),
        initial_now_ms,
    );
    Ok((Arc::new(orch), path))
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

fn reload_daemon_scheduler(
    state: &DaemonState,
    next_cfg: axon_pool_transport::config::PoolConfig,
) -> Result<(), String> {
    axon_pool_transport::config::save_config(&state.config_path, &next_cfg)
        .map_err(|e| format!("保存配置失败: {e}"))?;
    let ledger = axon_pool_transport::ledger::PoolLedger::open(&state.db_path)
        .map_err(|e| format!("打开账本数据库失败: {e}"))?;
    let old = state.scheduler();
    let new_sched = PoolScheduler::with_cli_driver(next_cfg, ledger, old.cli_driver().clone())
        .map_err(|e| format!("重建调度器失败: {e}"))?
        .with_scheduling_mode(old.scheduling_mode())
        .with_online_policy(old.online_policy().clone())
        .with_policy_profile(Arc::clone(&state.policy_profile))
        .with_secret_store(Arc::clone(&state.secret_store));
    new_sched.inherit_runtime_state_from(&old);
    axon_pool_transport::set_default_connect_policy(
        new_sched.config().policy.network_connect_policy(),
    );
    if new_sched.config().policy.host_guard_enabled {
        let snapshot = axon_pool_transport::host_guard::probe_host_resources(None, wall_now_ms());
        let _ = new_sched.update_host_snapshot(snapshot);
    }
    *state.scheduler.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(new_sched);
    old.notify_all_waiters();
    state.job_events.notify_all();
    Ok(())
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
