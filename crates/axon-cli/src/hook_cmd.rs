//! Native cross-harness hook gate (`axon hook`).
//!
//! Reads a single bounded JSON event (<= 2 MiB) from `stdin`, evaluates unified
//! free-pool-first policy (and optional `strict` source-edit blocking), and
//! writes one valid host-specific JSON line to `stdout`. Any error, timeout,
//! malformed input, or unreachable daemon is strictly fail-open.

use std::env;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axon_core::sha256_hex;
use clap::{Args, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tempfile::Builder;

/// Default loopback port of the Axon compute pool daemon.
pub const DEFAULT_PORT: u16 = 4771;
/// Default loopback probe timeout in milliseconds.
pub const DEFAULT_TIMEOUT_MS: u64 = 800;
/// Default fair-share ratio (allowed overflow subagents per Axon dispatch).
pub const DEFAULT_RATIO: u32 = 2;
/// Maximum allowed stdin event size (2 MiB).
pub const MAX_STDIN_BYTES: usize = 2 * 1024 * 1024;
/// Maximum HTTP response size accepted from `/api/status` (512 KiB).
const MAX_STATUS_BYTES: usize = 512 * 1024;
/// Maximum bytes read from a single hook state JSON file during load/prune.
const MAX_STATE_FILE_BYTES: u64 = 8 * 1024;
/// Maximum number of pending Axon job IDs retained per session state.
const MAX_PENDING_JOB_IDS: usize = 32;
/// Window (ms) after recent Axon activity during which live active jobs trigger a Stop guard.
const RECENT_AXON_WINDOW_MS: u64 = 600_000;
/// Job statuses considered terminal for pending-job Stop tracking.
const TERMINAL_JOB_STATUSES: &[&str] = &[
    "completed",
    "failed",
    "needs_evidence",
    "cancelled",
    "canceled",
    "errored",
    "error",
    "timeout",
    "timed_out",
    "aborted",
    "rejected",
    "done",
    "succeeded",
];
/// TTL for session state files (24 hours in milliseconds).
pub const STATE_TTL_MS: u64 = 24 * 60 * 60 * 1000;
/// Maximum number of session state JSON files retained in the state directory.
pub const DEFAULT_MAX_STATE_FILES: usize = 128;
/// Stamp filename written in a parent `wt_*` directory to mark an Axon worker worktree.
const WORKTREE_OWNER_STAMP_FILE: &str = "axon-pool-worktree-owner.json";
/// Maximum ancestor depth walked when checking for a stamped Axon worker worktree.
const MAX_WORKTREE_ANCESTOR_DEPTH: usize = 16;
/// Maximum bytes accepted for a worktree owner stamp JSON file.
const MAX_WORKTREE_STAMP_BYTES: u64 = 64 * 1024;

const GATED_ANTIGRAVITY_TYPES: &[&str] = &["scout", "worker", "research", "self"];
const EXEMPT_SUBAGENT_TYPES: &[&str] = &["browser", "image-generator", "runner"];
const DSH_SUBAGENT_TOOLS: &[&str] = &[
    "subagent",
    "invoke_subagent",
    "spawn_subagent",
    "spawn_agent",
    "agent",
    "task",
];

const DIRECT_EDIT_TOOLS: &[&str] = &[
    "write_file",
    "edit_file",
    "write_to_file",
    "replace_file_content",
    "multi_replace_file_content",
    "write",
    "edit",
    "multiedit",
    "multi_edit",
    "notebookedit",
    "notebook_edit",
    "create_file",
    "str_replace_editor",
    "patch_file",
];

const DIRECT_EDIT_PATH_KEYS: &[&str] = &[
    "Path",
    "path",
    "file_path",
    "filePath",
    "TargetFile",
    "target_file",
    "targetFile",
    "filename",
    "file",
    "notebook_path",
];

const SHELL_TOOL_NAMES: &[&str] = &[
    "bash",
    "shell",
    "powershell",
    "pwsh",
    "exec_command",
    "run_command",
    "terminal",
    "local_shell",
];

const PS_PATH_FLAGS: &[&str] = &["-path", "-literalpath", "-filepath", "-p", "-lp"];
const PS_VALUE_FLAGS: &[&str] = &[
    "-value",
    "-encoding",
    "-delimiter",
    "-stream",
    "-width",
    "-inputobject",
    "-credential",
    "-filter",
    "-include",
    "-exclude",
    "-variable",
    "-itemtype",
    "-name",
];

const DEV_EXTENSIONS: &[&str] = &[
    ".js", ".cjs", ".mjs", ".ts", ".tsx", ".jsx", ".vue", ".svelte", ".astro", ".css", ".scss",
    ".sass", ".less", ".html", ".htm", ".py", ".pyi", ".rs", ".go", ".java", ".kt", ".kts",
    ".scala", ".groovy", ".c", ".h", ".cc", ".cpp", ".cxx", ".hpp", ".hh", ".hxx", ".cs", ".fs",
    ".vb", ".rb", ".php", ".swift", ".m", ".mm", ".dart", ".lua", ".zig", ".nim", ".ex", ".exs",
    ".erl", ".hrl", ".hs", ".ml", ".mli", ".clj", ".cljs", ".cljc", ".r", ".jl", ".sol", ".sql",
    ".graphql", ".gql", ".proto", ".wat", ".sh", ".bash", ".zsh", ".fish", ".ps1", ".psm1",
    ".psd1", ".bat", ".cmd", ".cmake", ".gradle", ".mk", ".mak", ".nix", ".tf", ".hcl", ".bzl",
    ".csproj", ".fsproj", ".vbproj", ".sln", ".vcxproj",
];

const DEV_EXACT_FILENAMES: &[&str] = &[
    "makefile",
    "gnumakefile",
    "cmakelists.txt",
    "dockerfile",
    "containerfile",
    "rakefile",
    "gemfile",
    "podfile",
    "justfile",
    "meson.build",
    "build",
    "build.bazel",
    "workspace",
    "workspace.bazel",
    "package.json",
    "tsconfig.json",
    "jsconfig.json",
    "cargo.toml",
    "pyproject.toml",
    "setup.cfg",
    "go.mod",
    "pom.xml",
    "build.gradle",
    "build.gradle.kts",
    "settings.gradle",
    "settings.gradle.kts",
    "taskfile.yml",
    "taskfile.yaml",
];

const CONFIG_TOOL_PREFIXES: &[&str] = &[
    "vite",
    "webpack",
    "rollup",
    "esbuild",
    "jest",
    "vitest",
    "babel",
    "eslint",
    "prettier",
    "playwright",
    "next",
    "nuxt",
    "svelte",
    "astro",
    "tailwind",
    "postcss",
];

const NULL_TARGETS: &[&str] = &["/dev/null", "nul", "$null", "null", "&1", "&2", "-"];

/// Supported host harnesses for `axon hook`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HookHost {
    #[value(name = "antigravity")]
    Antigravity,
    #[value(name = "codex")]
    Codex,
    #[value(name = "claude")]
    Claude,
    #[value(name = "dsh")]
    Dsh,
}

impl HookHost {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Antigravity => "antigravity",
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Dsh => "dsh",
        }
    }
}

/// Gate enforcement mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HookMode {
    #[value(name = "fill-pool")]
    FillPool,
    #[value(name = "strict")]
    Strict,
}

impl HookMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FillPool => "fill-pool",
            Self::Strict => "strict",
        }
    }
}

/// CLI arguments for `axon hook`.
#[derive(Debug, Clone, Args)]
pub struct HookOptions {
    /// Target host harness defining input parsing and output JSON schema.
    #[arg(long, value_enum)]
    pub host: HookHost,
    /// Enforcement mode (`fill-pool` gates subagents; `strict` also blocks direct source edits).
    #[arg(long, value_enum, default_value_t = HookMode::FillPool)]
    pub mode: HookMode,
    /// Loopback port of the Axon compute pool daemon (defaults to `AXON_POOL_PORT` or `4771`).
    #[arg(long)]
    pub port: Option<u16>,
    /// Timeout in milliseconds for probing `http://127.0.0.1:<port>/api/status`.
    #[arg(long = "timeout-ms", default_value_t = DEFAULT_TIMEOUT_MS)]
    pub timeout_ms: u64,
    /// Overflow subagent fair-share ratio per successful Axon dispatch (`1:ratio`).
    #[arg(long, default_value_t = DEFAULT_RATIO)]
    pub ratio: u32,
}

/// Environment snapshot controlling bypass flags and default overrides.
#[derive(Debug, Clone, Default)]
pub struct EvalEnv {
    pub axon_hook_off: bool,
    pub axon_worker: bool,
    pub pool_port: Option<u16>,
    pub state_dir_override: Option<PathBuf>,
}

impl EvalEnv {
    pub fn from_process() -> Self {
        let pool_port = env::var("AXON_POOL_PORT")
            .ok()
            .and_then(|s| s.trim().parse::<u16>().ok())
            .filter(|&p| p > 0);
        let state_dir_override = env::var_os("AXON_HOOK_STATE_DIR")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        Self {
            axon_hook_off: env::var("AXON_HOOK_OFF").ok().as_deref() == Some("1"),
            axon_worker: env::var("AXON_WORKER").ok().as_deref() == Some("1"),
            pool_port,
            state_dir_override,
        }
    }
}

/// Fully resolved evaluation configuration (injectable for unit tests).
#[derive(Debug, Clone)]
pub struct EvalConfig {
    pub host: HookHost,
    pub mode: HookMode,
    pub port: u16,
    pub timeout_ms: u64,
    pub ratio: u32,
    pub state_dir: Option<PathBuf>,
    pub max_state_files: usize,
    pub now_ms: u64,
    pub env: EvalEnv,
}

impl EvalConfig {
    pub fn from_options(options: HookOptions, env: EvalEnv) -> Self {
        let port = resolve_port(options.port, env.pool_port);
        let timeout_ms = if options.timeout_ms == 0 {
            DEFAULT_TIMEOUT_MS
        } else {
            options.timeout_ms
        };
        let state_dir = env.state_dir_override.clone().or_else(default_state_dir);
        Self {
            host: options.host,
            mode: options.mode,
            port,
            timeout_ms,
            ratio: options.ratio,
            state_dir,
            max_state_files: DEFAULT_MAX_STATE_FILES,
            now_ms: wall_now_ms(),
            env,
        }
    }
}

/// Resolve the daemon loopback port from CLI flag, env override, or default `4771`.
pub fn resolve_port(arg_port: Option<u16>, env_port: Option<u16>) -> u16 {
    if let Some(p) = arg_port {
        return if p > 0 { p } else { DEFAULT_PORT };
    }
    if let Some(p) = env_port {
        return if p > 0 { p } else { DEFAULT_PORT };
    }
    DEFAULT_PORT
}

/// Default persistent state directory (`~/.axon-rs/hooks/state`).
pub fn default_state_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    let candidates = ["USERPROFILE", "HOME"];
    #[cfg(not(windows))]
    let candidates = ["HOME", "USERPROFILE"];

    for var in candidates {
        if let Some(raw) = env::var_os(var)
            && !raw.is_empty()
        {
            return Some(
                PathBuf::from(raw)
                    .join(".axon-rs")
                    .join("hooks")
                    .join("state"),
            );
        }
    }
    None
}

fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Fail-open JSON response for a host when stdin is unreadable, oversized, or corrupted.
pub fn fail_open_output(host: HookHost) -> Value {
    allow_output(host, true)
}

fn allow_output(host: HookHost, is_pre_tool_use: bool) -> Value {
    match host {
        HookHost::Antigravity => {
            if is_pre_tool_use {
                json!({ "decision": "allow" })
            } else {
                json!({})
            }
        }
        HookHost::Claude | HookHost::Codex => json!({}),
        HookHost::Dsh => json!({ "allow": true }),
    }
}

fn deny_output(host: HookHost, reason: String) -> Value {
    match host {
        HookHost::Antigravity => json!({
            "decision": "deny",
            "reason": reason,
        }),
        HookHost::Claude | HookHost::Codex => json!({
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": "deny",
                "permissionDecisionReason": reason,
            }
        }),
        HookHost::Dsh => json!({
            "allow": false,
            "reason": reason,
        }),
    }
}

fn stop_allow_output(host: HookHost) -> Value {
    match host {
        HookHost::Dsh => json!({ "allow": true }),
        HookHost::Antigravity | HookHost::Claude | HookHost::Codex => json!({}),
    }
}

fn stop_block_output(host: HookHost, reason: String) -> Value {
    match host {
        HookHost::Antigravity => json!({
            "decision": "continue",
            "reason": reason,
        }),
        HookHost::Claude | HookHost::Codex => json!({
            "decision": "block",
            "reason": reason,
        }),
        HookHost::Dsh => json!({
            "allow": false,
            "reason": reason,
        }),
    }
}

/// Entrypoint for `axon hook`: reads bounded stdin, evaluates, prints one JSON line.
pub fn run_cli(options: HookOptions) {
    let host = options.host;
    let out = match read_stdin_bounded() {
        Some(raw) if !raw.is_empty() => match serde_json::from_str::<Value>(&raw) {
            Ok(payload) => {
                let cfg = EvalConfig::from_options(options, EvalEnv::from_process());
                evaluate_event(Some(&payload), &cfg)
            }
            Err(_) => fail_open_output(host),
        },
        _ => fail_open_output(host),
    };

    let line = serde_json::to_string(&out).unwrap_or_else(|_| match host {
        HookHost::Antigravity => r#"{"decision":"allow"}"#.to_string(),
        HookHost::Claude | HookHost::Codex => "{}".to_string(),
        HookHost::Dsh => r#"{"allow":true}"#.to_string(),
    });
    let mut stdout = io::stdout().lock();
    let _ = writeln!(stdout, "{line}");
    let _ = stdout.flush();
}

fn read_stdin_bounded() -> Option<String> {
    let mut buf = Vec::new();
    let limit = (MAX_STDIN_BYTES as u64).saturating_add(1);
    let mut handle = io::stdin().lock().take(limit);
    handle.read_to_end(&mut buf).ok()?;
    if buf.len() > MAX_STDIN_BYTES {
        return None;
    }
    let text = String::from_utf8(buf).ok()?;
    Some(text.trim().to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HookEventKind {
    PreToolUse,
    PostToolUse,
    Stop,
    Other,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionState {
    #[serde(default)]
    axon_dispatches: u64,
    #[serde(default)]
    subagent_allowed: u64,
    #[serde(default)]
    unpolled_async_dispatches: u64,
    #[serde(default)]
    pending_job_ids: Vec<String>,
    #[serde(default)]
    last_axon_activity_at: u64,
    #[serde(default)]
    stop_nudged: bool,
    #[serde(default)]
    updated_at: u64,
}

#[derive(Debug, Clone, Copy)]
struct PoolProbe {
    ready: bool,
    max_conc: u64,
    free_slots: u64,
    active_jobs: u64,
}

/// Evaluate a single decoded hook event payload using the unified cross-harness policy.
pub fn evaluate_event(payload: Option<&Value>, cfg: &EvalConfig) -> Value {
    let Some(obj) = payload.and_then(Value::as_object) else {
        return fail_open_output(cfg.host);
    };

    let (event_kind, synthetic_tool) = extract_event_kind(cfg.host, obj);
    let is_pre = matches!(event_kind, HookEventKind::PreToolUse);
    let fallback = allow_output(cfg.host, is_pre);

    match event_kind {
        HookEventKind::PreToolUse | HookEventKind::PostToolUse => {}
        HookEventKind::Stop => return evaluate_stop_event(obj, cfg),
        HookEventKind::Other => return allow_output(cfg.host, false),
    }

    if is_child_or_bypassed(obj, &cfg.env) {
        return fallback;
    }

    let (raw_tool_name, tool_args) = extract_tool_info(obj);
    let tool_name = if raw_tool_name.is_empty() {
        synthetic_tool.unwrap_or("")
    } else {
        raw_tool_name
    };
    let session_id = extract_session_id(obj);

    if matches!(event_kind, HookEventKind::PostToolUse) {
        if let Some(state_dir) = cfg.state_dir.as_deref()
            && !session_id.is_empty()
        {
            if is_axon_dispatch_call(cfg.host, tool_name, tool_args) && !response_is_error(obj) {
                let mut state = load_state(state_dir, &session_id, cfg.now_ms);
                state.axon_dispatches = state.axon_dispatches.saturating_add(1);
                state.last_axon_activity_at = cfg.now_ms;
                state.stop_nudged = false;
                if let Some((resp_job_id, resp_status)) = extract_axon_job_response(obj) {
                    let is_terminal = resp_status.as_deref().is_some_and(is_terminal_job_status);
                    if let Some(job_id) = resp_job_id {
                        if !is_terminal && !state.pending_job_ids.iter().any(|id| id == &job_id) {
                            state.pending_job_ids.push(job_id);
                        }
                    } else if !is_terminal && is_async_dispatch_args(tool_args) {
                        state.unpolled_async_dispatches =
                            state.unpolled_async_dispatches.saturating_add(1);
                    }
                } else if is_async_dispatch_args(tool_args) {
                    state.unpolled_async_dispatches =
                        state.unpolled_async_dispatches.saturating_add(1);
                }
                state.updated_at = cfg.now_ms;
                save_state(
                    state_dir,
                    &session_id,
                    &state,
                    cfg.now_ms,
                    cfg.max_state_files,
                );
            } else if is_axon_job_status_call(cfg.host, tool_name, tool_args)
                && !response_is_error(obj)
            {
                let mut state = load_state(state_dir, &session_id, cfg.now_ms);
                state.last_axon_activity_at = cfg.now_ms;
                state.stop_nudged = false;
                let arg_job_id = extract_job_id_arg(tool_args);
                let parsed = extract_axon_job_response(obj);
                let resp_job_id = parsed.as_ref().and_then(|(id, _)| id.clone());
                let resp_status = parsed.and_then(|(_, st)| st);

                if let Some(status) = resp_status {
                    if is_terminal_job_status(&status) {
                        let before = state.pending_job_ids.len();
                        if let Some(ref id) = resp_job_id {
                            state.pending_job_ids.retain(|x| x != id);
                        }
                        if let Some(ref id) = arg_job_id {
                            state.pending_job_ids.retain(|x| x != id);
                        }
                        if state.pending_job_ids.len() == before {
                            state.unpolled_async_dispatches =
                                state.unpolled_async_dispatches.saturating_sub(1);
                        }
                    }
                } else {
                    if let Some(ref id) = arg_job_id {
                        state.pending_job_ids.retain(|x| x != id);
                    }
                    if let Some(ref id) = resp_job_id {
                        state.pending_job_ids.retain(|x| x != id);
                    }
                    state.unpolled_async_dispatches =
                        state.unpolled_async_dispatches.saturating_sub(1);
                }
                state.updated_at = cfg.now_ms;
                save_state(
                    state_dir,
                    &session_id,
                    &state,
                    cfg.now_ms,
                    cfg.max_state_files,
                );
            } else if is_axon_wait_call(cfg.host, tool_name, tool_args) && !response_is_error(obj) {
                let mut state = load_state(state_dir, &session_id, cfg.now_ms);
                state.last_axon_activity_at = cfg.now_ms;
                state.stop_nudged = false;
                let finished_ids = extract_axon_wait_finished_ids(obj);
                let before = state.pending_job_ids.len();
                for id in &finished_ids {
                    state.pending_job_ids.retain(|x| x != id);
                }
                let removed = before.saturating_sub(state.pending_job_ids.len());
                let excess = finished_ids.len().saturating_sub(removed) as u64;
                state.unpolled_async_dispatches =
                    state.unpolled_async_dispatches.saturating_sub(excess);
                state.updated_at = cfg.now_ms;
                save_state(
                    state_dir,
                    &session_id,
                    &state,
                    cfg.now_ms,
                    cfg.max_state_files,
                );
            } else if is_gated_subagent(cfg.host, tool_name, tool_args) {
                let mut state = load_state(state_dir, &session_id, cfg.now_ms);
                state.subagent_allowed = state.subagent_allowed.saturating_add(1);
                state.updated_at = cfg.now_ms;
                save_state(
                    state_dir,
                    &session_id,
                    &state,
                    cfg.now_ms,
                    cfg.max_state_files,
                );
            }
        }
        return allow_output(cfg.host, false);
    }

    // PreToolUse
    let gated_subagent = is_gated_subagent(cfg.host, tool_name, tool_args);
    let strict_edit_reason = if cfg.mode == HookMode::Strict {
        inspect_strict_source_edit(tool_name, tool_args)
    } else {
        None
    };

    if !gated_subagent && strict_edit_reason.is_none() {
        return fallback;
    }

    let Some(pool) = probe_pool(cfg.port, cfg.timeout_ms) else {
        return fallback;
    };
    if !pool.ready || pool.free_slots == 0 {
        return fallback;
    }

    if let Some(edit_reason) = strict_edit_reason {
        return deny_output(
            cfg.host,
            build_strict_deny_reason(cfg.host, &pool, &edit_reason),
        );
    }

    let state = match cfg.state_dir.as_deref() {
        Some(dir) if !session_id.is_empty() => load_state(dir, &session_id, cfg.now_ms),
        _ => SessionState {
            updated_at: cfg.now_ms,
            ..SessionState::default()
        },
    };

    let allowance = state.axon_dispatches.saturating_mul(u64::from(cfg.ratio));
    if state.axon_dispatches >= 1 && state.subagent_allowed < allowance {
        return fallback;
    }

    deny_output(
        cfg.host,
        build_subagent_deny_reason(cfg.host, &pool, &state, cfg.ratio),
    )
}

fn evaluate_stop_event(obj: &serde_json::Map<String, Value>, cfg: &EvalConfig) -> Value {
    if is_child_or_bypassed(obj, &cfg.env) {
        return stop_allow_output(cfg.host);
    }
    if obj
        .get("continuationActive")
        .or_else(|| obj.get("continuation_active"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return stop_allow_output(cfg.host);
    }
    if obj
        .get("stop_hook_active")
        .or_else(|| obj.get("stopHookActive"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return stop_allow_output(cfg.host);
    }
    if let Some(reason) = obj
        .get("terminationReason")
        .or_else(|| obj.get("termination_reason"))
        .and_then(Value::as_str)
        .map(str::trim)
        && !reason.is_empty()
        && reason != "NO_TOOL_CALL"
    {
        return stop_allow_output(cfg.host);
    }
    if obj
        .get("fullyIdle")
        .or_else(|| obj.get("fully_idle"))
        .and_then(Value::as_bool)
        == Some(false)
    {
        return stop_allow_output(cfg.host);
    }

    let Some(state_dir) = cfg.state_dir.as_deref() else {
        return stop_allow_output(cfg.host);
    };
    let session_id = extract_session_id(obj);
    if session_id.is_empty() {
        return stop_allow_output(cfg.host);
    }

    let mut state = load_state(state_dir, &session_id, cfg.now_ms);
    if state.axon_dispatches == 0 || state.stop_nudged {
        return stop_allow_output(cfg.host);
    }

    let tracked_pending =
        (state.pending_job_ids.len() as u64).saturating_add(state.unpolled_async_dispatches);
    let recent_axon = state.last_axon_activity_at > 0
        && cfg.now_ms.saturating_sub(state.last_axon_activity_at) <= RECENT_AXON_WINDOW_MS;
    let live_active = if tracked_pending == 0 && recent_axon {
        probe_pool(cfg.port, cfg.timeout_ms)
            .map(|p| p.active_jobs)
            .unwrap_or(0)
    } else {
        0
    };

    if tracked_pending > 0 || (recent_axon && live_active > 0) {
        state.stop_nudged = true;
        state.updated_at = cfg.now_ms;
        save_state(
            state_dir,
            &session_id,
            &state,
            cfg.now_ms,
            cfg.max_state_files,
        );
        return stop_block_output(
            cfg.host,
            build_stop_block_reason(cfg.host, &state, tracked_pending, live_active),
        );
    }

    stop_allow_output(cfg.host)
}

fn extract_event_kind(
    host: HookHost,
    obj: &serde_json::Map<String, Value>,
) -> (HookEventKind, Option<&'static str>) {
    let raw = obj
        .get("hookEventName")
        .or_else(|| obj.get("hook_event_name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");

    match raw {
        "PreToolUse" => return (HookEventKind::PreToolUse, None),
        "PostToolUse" => return (HookEventKind::PostToolUse, None),
        "Stop" => return (HookEventKind::Stop, None),
        _ => {}
    }

    if host == HookHost::Dsh {
        let dsh_event = obj
            .get("event")
            .or_else(|| obj.get("hookEventName"))
            .or_else(|| obj.get("hook_event_name"))
            .or_else(|| obj.get("type"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if dsh_event.eq_ignore_ascii_case("stop") {
            return (HookEventKind::Stop, None);
        }
        if dsh_event.eq_ignore_ascii_case("subagent") {
            let phase = obj
                .get("phase")
                .or_else(|| obj.get("stage"))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if phase.eq_ignore_ascii_case("after") || phase.eq_ignore_ascii_case("post") {
                return (HookEventKind::PostToolUse, Some("subagent"));
            }
            return (HookEventKind::PreToolUse, Some("subagent"));
        }
    }

    (HookEventKind::Other, None)
}

fn extract_session_id(obj: &serde_json::Map<String, Value>) -> String {
    for key in ["conversationId", "session_id", "sessionId"] {
        if let Some(s) = obj.get(key).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    String::new()
}

fn extract_tool_info(obj: &serde_json::Map<String, Value>) -> (&str, Option<&Value>) {
    if let Some(tc) = obj.get("toolCall").and_then(Value::as_object) {
        let name = tc
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let args = tc.get("args");
        return (name, args);
    }
    let name = obj
        .get("tool_name")
        .or_else(|| obj.get("toolName"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let args = obj.get("tool_input").or_else(|| obj.get("toolInput"));
    (name, args)
}

fn is_child_or_bypassed(obj: &serde_json::Map<String, Value>, env: &EvalEnv) -> bool {
    if env.axon_hook_off || env.axon_worker {
        return true;
    }
    if obj.get("isSubagent").and_then(Value::as_bool) == Some(true)
        || obj.get("is_subagent").and_then(Value::as_bool) == Some(true)
    {
        return true;
    }

    let cid = obj
        .get("conversationId")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let parent_cid = obj
        .get("parentConversationId")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if !parent_cid.is_empty() && parent_cid != cid {
        return true;
    }

    let sid = obj
        .get("session_id")
        .or_else(|| obj.get("sessionId"))
        .or_else(|| obj.get("conversationId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let parent_sid = obj
        .get("parent_conversation_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if !parent_sid.is_empty() && parent_sid != sid {
        return true;
    }

    if is_axon_worker_worktree(obj) {
        return true;
    }

    false
}

fn is_axon_worker_worktree(obj: &serde_json::Map<String, Value>) -> bool {
    if let Some(cwd) = obj.get("cwd").and_then(Value::as_str).map(str::trim)
        && !cwd.is_empty()
        && path_is_stamped_axon_worktree(Path::new(cwd))
    {
        return true;
    }

    if let Some(paths) = obj
        .get("workspacePaths")
        .or_else(|| obj.get("workspace_paths"))
        .and_then(Value::as_array)
    {
        for raw in paths {
            if let Some(p) = raw.as_str().map(str::trim)
                && !p.is_empty()
                && path_is_stamped_axon_worktree(Path::new(p))
            {
                return true;
            }
        }
    }

    false
}

fn path_is_stamped_axon_worktree(path: &Path) -> bool {
    if path.as_os_str().is_empty() {
        return false;
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return false;
    }

    for anc in path.ancestors().take(MAX_WORKTREE_ANCESTOR_DEPTH) {
        if anc.file_name().and_then(|s| s.to_str()) != Some("repo") {
            continue;
        }
        let Some(parent) = anc.parent() else {
            continue;
        };
        if !parent
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|n| n.starts_with("wt_"))
        {
            continue;
        }
        let stamp_path = parent.join(WORKTREE_OWNER_STAMP_FILE);
        let Ok(meta) = fs::symlink_metadata(&stamp_path) else {
            continue;
        };
        if !meta.is_file() || meta.len() > MAX_WORKTREE_STAMP_BYTES {
            continue;
        }
        let Ok(bytes) = fs::read(&stamp_path) else {
            continue;
        };
        let Ok(val) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        let Some(map) = val.as_object() else {
            continue;
        };
        let has_attempt_id = map
            .get("attemptId")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        let has_worktree_path = map
            .get("worktreePath")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        if has_attempt_id && has_worktree_path {
            return true;
        }
    }

    false
}

fn normalize_tool_leaf(tool_name: &str) -> String {
    let lower = tool_name.trim().to_ascii_lowercase();
    let after_dunder = lower.rsplit("__").next().unwrap_or(&lower);
    after_dunder
        .rsplit(':')
        .next()
        .unwrap_or(after_dunder)
        .to_string()
}

fn lookup_str_arg<'a>(args: Option<&'a Value>, keys: &[&str]) -> &'a str {
    let Some(map) = args.and_then(Value::as_object) else {
        return "";
    };
    for key in keys {
        if let Some(s) = map.get(*key).and_then(Value::as_str) {
            return s.trim();
        }
    }
    ""
}

fn is_gated_subagent(host: HookHost, tool_name: &str, tool_args: Option<&Value>) -> bool {
    if tool_name.is_empty() {
        return false;
    }
    match host {
        HookHost::Antigravity => {
            if !tool_name.eq_ignore_ascii_case("invoke_subagent") {
                return false;
            }
            let ty = lookup_str_arg(tool_args, &["TypeName", "typeName"]).to_ascii_lowercase();
            GATED_ANTIGRAVITY_TYPES.contains(&ty.as_str())
        }
        HookHost::Claude => {
            if !tool_name.eq_ignore_ascii_case("agent") && !tool_name.eq_ignore_ascii_case("task") {
                return false;
            }
            let sub =
                lookup_str_arg(tool_args, &["subagent_type", "subagentType"]).to_ascii_lowercase();
            sub.is_empty() || !EXEMPT_SUBAGENT_TYPES.contains(&sub.as_str())
        }
        HookHost::Codex => {
            let lower = tool_name.trim().to_ascii_lowercase();
            lower == "spawn_agent"
                || lower == "fork_thread"
                || lower.ends_with("__spawn_agent")
                || lower.ends_with("__fork_thread")
        }
        HookHost::Dsh => {
            let leaf = normalize_tool_leaf(tool_name);
            if !DSH_SUBAGENT_TOOLS.contains(&leaf.as_str()) {
                return false;
            }
            let sub = lookup_str_arg(
                tool_args,
                &[
                    "TypeName",
                    "typeName",
                    "subagent_type",
                    "subagentType",
                    "type",
                    "kind",
                ],
            )
            .to_ascii_lowercase();
            sub.is_empty() || !EXEMPT_SUBAGENT_TYPES.contains(&sub.as_str())
        }
    }
}

fn is_axon_tool_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    matches!(lower.as_str(), "axon_dispatch" | "axon_phase")
        || lower.ends_with("__axon_dispatch")
        || lower.ends_with(":axon_dispatch")
        || lower.ends_with("__axon_phase")
        || lower.ends_with(":axon_phase")
}

fn is_axon_dispatch_call(host: HookHost, tool_name: &str, tool_args: Option<&Value>) -> bool {
    if tool_name.is_empty() {
        return false;
    }
    if matches!(host, HookHost::Antigravity | HookHost::Dsh)
        && tool_name.eq_ignore_ascii_case("call_mcp_tool")
    {
        let inner = lookup_str_arg(tool_args, &["ToolName", "toolName"]);
        let server = lookup_str_arg(tool_args, &["ServerName", "serverName"]).to_ascii_lowercase();
        if is_axon_tool_name(inner) && (server.is_empty() || server.contains("axon")) {
            return true;
        }
    }
    is_axon_tool_name(tool_name)
}

fn is_axon_job_status_tool_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    lower == "axon_job_status"
        || lower.ends_with("__axon_job_status")
        || lower.ends_with(":axon_job_status")
}

fn is_axon_job_status_call(host: HookHost, tool_name: &str, tool_args: Option<&Value>) -> bool {
    if tool_name.is_empty() {
        return false;
    }
    if matches!(host, HookHost::Antigravity | HookHost::Dsh)
        && tool_name.eq_ignore_ascii_case("call_mcp_tool")
    {
        let inner = lookup_str_arg(tool_args, &["ToolName", "toolName"]);
        let server = lookup_str_arg(tool_args, &["ServerName", "serverName"]).to_ascii_lowercase();
        if is_axon_job_status_tool_name(inner) && (server.is_empty() || server.contains("axon")) {
            return true;
        }
    }
    is_axon_job_status_tool_name(tool_name)
}

fn is_axon_wait_tool_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    lower == "axon_wait" || lower.ends_with("__axon_wait") || lower.ends_with(":axon_wait")
}

fn is_axon_wait_call(host: HookHost, tool_name: &str, tool_args: Option<&Value>) -> bool {
    if tool_name.is_empty() {
        return false;
    }
    if matches!(host, HookHost::Antigravity | HookHost::Dsh)
        && tool_name.eq_ignore_ascii_case("call_mcp_tool")
    {
        let inner = lookup_str_arg(tool_args, &["ToolName", "toolName"]);
        let server = lookup_str_arg(tool_args, &["ServerName", "serverName"]).to_ascii_lowercase();
        if is_axon_wait_tool_name(inner) && (server.is_empty() || server.contains("axon")) {
            return true;
        }
    }
    is_axon_wait_tool_name(tool_name)
}

fn nested_mcp_args(tool_args: Option<&Value>) -> Option<&Value> {
    if let Some(map) = tool_args.and_then(Value::as_object)
        && let Some(nested) = map.get("Arguments").or_else(|| map.get("arguments"))
        && nested.is_object()
    {
        return Some(nested);
    }
    tool_args
}

fn is_async_dispatch_args(tool_args: Option<&Value>) -> bool {
    nested_mcp_args(tool_args)
        .and_then(Value::as_object)
        .and_then(|map| map.get("async"))
        .and_then(Value::as_bool)
        != Some(false)
}

fn extract_job_id_arg(tool_args: Option<&Value>) -> Option<String> {
    let raw = lookup_str_arg(nested_mcp_args(tool_args), &["jobId", "job_id"]);
    if raw.is_empty() {
        None
    } else {
        Some(raw.to_string())
    }
}

fn is_terminal_job_status(status: &str) -> bool {
    let lower = status.trim().to_ascii_lowercase();
    TERMINAL_JOB_STATUSES.contains(&lower.as_str())
}

fn extract_job_fields_from_map(
    map: &serde_json::Map<String, Value>,
) -> (Option<String>, Option<String>) {
    let job_id = map
        .get("jobId")
        .or_else(|| map.get("job_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let status = map
        .get("status")
        .or_else(|| map.get("state"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    (job_id, status)
}

fn extract_job_from_value(val: &Value, depth: u8) -> Option<(Option<String>, Option<String>)> {
    if depth > 4 {
        return None;
    }
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if !(trimmed.starts_with('{') || trimmed.starts_with('[')) {
                return None;
            }
            let parsed = serde_json::from_str::<Value>(trimmed).ok()?;
            extract_job_from_value(&parsed, depth + 1)
        }
        Value::Array(arr) => {
            for item in arr {
                if let Some(found) = extract_job_from_value(item, depth + 1) {
                    return Some(found);
                }
            }
            None
        }
        Value::Object(map) => {
            let (mut job_id, mut status) = extract_job_fields_from_map(map);
            if let Some(job_obj) = map.get("job").and_then(Value::as_object) {
                let (nested_id, nested_status) = extract_job_fields_from_map(job_obj);
                if job_id.is_none() {
                    job_id = nested_id;
                }
                if status.is_none() {
                    status = nested_status;
                }
            }
            if job_id.is_some() || status.is_some() {
                return Some((job_id, status));
            }
            for key in ["structuredContent", "output", "content", "text", "job"] {
                if let Some(child) = map.get(key)
                    && let Some(found) = extract_job_from_value(child, depth + 1)
                {
                    return Some(found);
                }
            }
            None
        }
        _ => None,
    }
}

fn extract_axon_job_response(
    obj: &serde_json::Map<String, Value>,
) -> Option<(Option<String>, Option<String>)> {
    for key in ["toolResponse", "tool_response", "toolResult"] {
        if let Some(raw) = obj.get(key)
            && let Some(found) = extract_job_from_value(raw, 0)
        {
            return Some(found);
        }
    }
    None
}

fn push_unique_id(out: &mut Vec<String>, raw: &str) {
    let trimmed = raw.trim();
    if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
        out.push(trimmed.to_string());
    }
}

fn collect_axon_wait_finished_ids(val: &Value, depth: u8, out: &mut Vec<String>) {
    if depth > 4 {
        return;
    }
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if (trimmed.starts_with('{') || trimmed.starts_with('['))
                && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
            {
                collect_axon_wait_finished_ids(&parsed, depth + 1, out);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                collect_axon_wait_finished_ids(item, depth + 1, out);
            }
        }
        Value::Object(map) => {
            if let Some(ready) = map.get("ready").and_then(Value::as_array) {
                for entry in ready {
                    let Some(entry_map) = entry.as_object() else {
                        continue;
                    };
                    let (job_id, status) = extract_job_fields_from_map(entry_map);
                    let terminal = status.as_deref().is_none_or(is_terminal_job_status);
                    if terminal && let Some(id) = job_id {
                        push_unique_id(out, &id);
                    }
                }
            }
            if let Some(unknown) = map.get("unknown").and_then(Value::as_array) {
                for entry in unknown {
                    if let Some(id) = entry.as_str() {
                        push_unique_id(out, id);
                    }
                }
            }
            for key in ["structuredContent", "output", "content", "text"] {
                if let Some(child) = map.get(key) {
                    collect_axon_wait_finished_ids(child, depth + 1, out);
                }
            }
        }
        _ => {}
    }
}

fn extract_axon_wait_finished_ids(obj: &serde_json::Map<String, Value>) -> Vec<String> {
    let mut out = Vec::new();
    for key in ["toolResponse", "tool_response", "toolResult"] {
        if let Some(raw) = obj.get(key) {
            collect_axon_wait_finished_ids(raw, 0, &mut out);
        }
    }
    out
}

fn value_indicates_error(val: &Value, depth: u8) -> bool {
    if depth > 3 {
        return false;
    }
    match val {
        Value::Object(map) => {
            if map.get("isError").and_then(Value::as_bool) == Some(true)
                || map.get("ok").and_then(Value::as_bool) == Some(false)
            {
                return true;
            }
            for key in ["output", "structuredContent"] {
                if let Some(nested) = map.get(key)
                    && value_indicates_error(nested, depth + 1)
                {
                    return true;
                }
            }
            false
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if !trimmed.starts_with('{') {
                return false;
            }
            serde_json::from_str::<Value>(trimmed)
                .ok()
                .is_some_and(|v| value_indicates_error(&v, depth + 1))
        }
        _ => false,
    }
}

fn response_is_error(obj: &serde_json::Map<String, Value>) -> bool {
    if obj.get("isError").and_then(Value::as_bool) == Some(true) {
        return true;
    }
    if obj
        .get("error")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty())
    {
        return true;
    }
    for key in ["toolResponse", "tool_response", "toolResult"] {
        if let Some(raw) = obj.get(key)
            && value_indicates_error(raw, 0)
        {
            return true;
        }
    }
    false
}

fn state_file_hash(session_id: &str) -> String {
    let full = sha256_hex(session_id.as_bytes());
    full[..24].to_string()
}

fn state_file_path(state_dir: &Path, session_id: &str) -> PathBuf {
    state_dir.join(format!("{}.json", state_file_hash(session_id)))
}

#[cfg(windows)]
fn is_symlink_or_reparse_point(meta: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    meta.file_type().is_symlink() || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
}

#[cfg(not(windows))]
fn is_symlink_or_reparse_point(meta: &fs::Metadata) -> bool {
    meta.file_type().is_symlink()
}

fn load_state(state_dir: &Path, session_id: &str, now_ms: u64) -> SessionState {
    let empty = SessionState {
        updated_at: now_ms,
        ..SessionState::default()
    };
    if session_id.is_empty() {
        return empty;
    }
    let path = state_file_path(state_dir, session_id);
    let Ok(meta) = fs::symlink_metadata(&path) else {
        return empty;
    };
    if is_symlink_or_reparse_point(&meta) || !meta.is_file() || meta.len() > MAX_STATE_FILE_BYTES {
        return empty;
    }
    let Ok(raw) = fs::read_to_string(&path) else {
        return empty;
    };
    let Ok(mut parsed) = serde_json::from_str::<SessionState>(&raw) else {
        return empty;
    };
    if parsed.updated_at > 0 && now_ms.saturating_sub(parsed.updated_at) > STATE_TTL_MS {
        return empty;
    }
    if parsed.pending_job_ids.len() > MAX_PENDING_JOB_IDS {
        let excess = parsed.pending_job_ids.len() - MAX_PENDING_JOB_IDS;
        parsed.pending_job_ids.drain(..excess);
    }
    parsed.updated_at = now_ms;
    parsed
}

fn save_state(
    state_dir: &Path,
    session_id: &str,
    state: &SessionState,
    now_ms: u64,
    max_state_files: usize,
) {
    if session_id.is_empty() {
        return;
    }
    if fs::create_dir_all(state_dir).is_err() {
        return;
    }
    let target = state_file_path(state_dir, session_id);
    let mut pending_job_ids = state.pending_job_ids.clone();
    if pending_job_ids.len() > MAX_PENDING_JOB_IDS {
        let excess = pending_job_ids.len() - MAX_PENDING_JOB_IDS;
        pending_job_ids.drain(..excess);
    }
    let payload = SessionState {
        axon_dispatches: state.axon_dispatches,
        subagent_allowed: state.subagent_allowed,
        unpolled_async_dispatches: state.unpolled_async_dispatches,
        pending_job_ids,
        last_axon_activity_at: state.last_axon_activity_at,
        stop_nudged: state.stop_nudged,
        updated_at: now_ms,
    };
    let Ok(mut bytes) = serde_json::to_vec(&payload) else {
        return;
    };
    bytes.push(b'\n');

    let persisted = match Builder::new()
        .prefix(".axon-hook-")
        .suffix(".tmp")
        .tempfile_in(state_dir)
    {
        Ok(mut tmp) => {
            if tmp.write_all(&bytes).is_ok() && tmp.flush().is_ok() {
                tmp.persist(&target).is_ok()
            } else {
                false
            }
        }
        Err(_) => false,
    };

    if !persisted {
        // Best-effort fallback if Windows transient sharing prevented atomic rename.
        if let Ok(meta) = fs::symlink_metadata(&target)
            && (is_symlink_or_reparse_point(&meta) || !meta.is_file())
        {
            return;
        }
        let _ = fs::write(&target, &bytes);
    }

    prune_state_dir(state_dir, now_ms, max_state_files);
}

/// Clear completed or unknown job IDs returned by `axon wait` from the active session's hook state.
pub fn record_waited_jobs_from_env(done_job_ids: &[String]) {
    if done_job_ids.is_empty() {
        return;
    }
    let session_id = [
        "ANTIGRAVITY_CONVERSATION_ID",
        "CLAUDE_SESSION_ID",
        "CODEX_SESSION_ID",
    ]
    .into_iter()
    .find_map(|key| {
        env::var(key)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    });
    let Some(session_id) = session_id else {
        return;
    };
    let state_dir = env::var_os("AXON_HOOK_STATE_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(default_state_dir);
    let Some(state_dir) = state_dir else {
        return;
    };
    record_waited_jobs(&state_dir, &session_id, done_job_ids, wall_now_ms());
}

fn record_waited_jobs(state_dir: &Path, session_id: &str, done_job_ids: &[String], now_ms: u64) {
    if session_id.is_empty() || done_job_ids.is_empty() {
        return;
    }
    let mut state = load_state(state_dir, session_id, now_ms);
    state
        .pending_job_ids
        .retain(|id| !done_job_ids.iter().any(|done| done == id));
    state.unpolled_async_dispatches = state
        .unpolled_async_dispatches
        .saturating_sub(done_job_ids.len() as u64);
    state.last_axon_activity_at = now_ms;
    state.stop_nudged = false;
    state.updated_at = now_ms;
    save_state(
        state_dir,
        session_id,
        &state,
        now_ms,
        DEFAULT_MAX_STATE_FILES,
    );
}

fn state_entry_timestamp_ms(path: &Path, meta: &fs::Metadata) -> u64 {
    if meta.len() <= MAX_STATE_FILE_BYTES
        && let Ok(mut file) = File::open(path)
    {
        let mut raw = String::new();
        if file.read_to_string(&mut raw).is_ok()
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
            && let Some(ts) = val.get("updatedAt").and_then(Value::as_u64)
            && ts > 0
        {
            return ts;
        }
    }
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Remove expired (>24h TTL) and excess (> `max_state_files`) JSON state files.
pub fn prune_state_dir(state_dir: &Path, now_ms: u64, max_state_files: usize) {
    let Ok(read_dir) = fs::read_dir(state_dir) else {
        return;
    };
    let mut alive: Vec<(u64, String, PathBuf)> = Vec::new();
    for entry in read_dir.flatten() {
        let name_os = entry.file_name();
        let Some(name) = name_os.to_str() else {
            continue;
        };
        if !name.ends_with(".json") || name.starts_with(".axon-hook-") {
            continue;
        }
        let full = entry.path();
        let Ok(meta) = fs::symlink_metadata(&full) else {
            continue;
        };
        if is_symlink_or_reparse_point(&meta) || !meta.is_file() {
            continue;
        }
        let ts = state_entry_timestamp_ms(&full, &meta);
        if ts > 0 && now_ms.saturating_sub(ts) > STATE_TTL_MS {
            let _ = fs::remove_file(&full);
        } else {
            alive.push((ts, name.to_string(), full));
        }
    }
    if alive.len() > max_state_files {
        alive.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let excess = alive.len() - max_state_files;
        for (_, _, path) in alive.into_iter().take(excess) {
            let _ = fs::remove_file(path);
        }
    }
}

fn remaining_budget(deadline: Instant) -> Option<Duration> {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() { None } else { Some(rem) }
}

fn probe_pool(port: u16, timeout_ms: u64) -> Option<PoolProbe> {
    if port == 0 || timeout_ms == 0 {
        return None;
    }
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let timeout = Duration::from_millis(timeout_ms);
    let deadline = Instant::now() + timeout;

    let mut stream = TcpStream::connect_timeout(&addr, timeout).ok()?;
    let req =
        format!("GET /api/status HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");

    let rem = remaining_budget(deadline)?;
    stream.set_write_timeout(Some(rem)).ok()?;
    stream.write_all(req.as_bytes()).ok()?;
    let _ = stream.flush();

    let mut raw = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let mut header_end: Option<usize> = None;
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;

    loop {
        if raw.len() >= MAX_STATUS_BYTES {
            let _ = stream.shutdown(Shutdown::Both);
            return None;
        }
        let rem = remaining_budget(deadline)?;
        stream.set_read_timeout(Some(rem)).ok()?;

        let max_read = (MAX_STATUS_BYTES - raw.len()).min(chunk.len());
        match stream.read(&mut chunk[..max_read]) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&chunk[..n]);
                if header_end.is_none()
                    && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    let end = pos + 4;
                    let headers = std::str::from_utf8(&raw[..pos]).ok()?;
                    let mut lines = headers.split("\r\n");
                    let status_line = lines.next()?;
                    if !is_http_200(status_line) {
                        return None;
                    }
                    for line in lines {
                        if let Some((name, value)) = line.split_once(':') {
                            if name.trim().eq_ignore_ascii_case("content-length") {
                                content_length = value.trim().parse::<usize>().ok();
                            } else if name.trim().eq_ignore_ascii_case("transfer-encoding")
                                && value.to_ascii_lowercase().contains("chunked")
                            {
                                is_chunked = true;
                            }
                        }
                    }
                    header_end = Some(end);
                }
                if let Some(end) = header_end {
                    let body_so_far = &raw[end..];
                    if let Some(expected) = content_length
                        && body_so_far.len() >= expected
                    {
                        break;
                    }
                    if is_chunked && decode_chunked_body(body_so_far).is_some() {
                        break;
                    }
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }

    let end = header_end?;
    let body_bytes = if is_chunked {
        decode_chunked_body(&raw[end..])?
    } else if let Some(expected) = content_length {
        if raw[end..].len() < expected {
            return None;
        }
        raw[end..end + expected].to_vec()
    } else {
        raw[end..].to_vec()
    };

    let body: Value = serde_json::from_slice(&body_bytes).ok()?;
    let ready = body.get("ok").and_then(Value::as_bool) == Some(true)
        && body
            .get("pool")
            .and_then(|p| p.get("readyForDispatch"))
            .and_then(Value::as_bool)
            == Some(true);
    let max_conc = body
        .get("pool")
        .and_then(|p| p.get("maxGlobalConcurrency"))
        .and_then(value_as_u64_lossy)
        .unwrap_or(0);
    let in_flight = body
        .get("pool")
        .and_then(|p| p.get("globalInFlight"))
        .and_then(value_as_u64_lossy)
        .unwrap_or(0);
    let active_jobs = body
        .get("activeJobs")
        .and_then(value_as_u64_lossy)
        .unwrap_or(0);
    let effective_in_flight = in_flight.max(active_jobs);
    let free_slots = max_conc.saturating_sub(effective_in_flight);
    Some(PoolProbe {
        ready,
        max_conc,
        free_slots,
        active_jobs,
    })
}

fn is_http_200(status_line: &str) -> bool {
    let rest = status_line
        .strip_prefix("HTTP/1.1 ")
        .or_else(|| status_line.strip_prefix("HTTP/1.0 "));
    let Some(rest) = rest else {
        return false;
    };
    rest == "200" || rest.starts_with("200 ")
}

fn value_as_u64_lossy(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| {
        v.as_f64()
            .filter(|f| f.is_finite() && *f >= 0.0)
            .map(|f| f as u64)
    })
}

fn decode_chunked_body(input: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        let rel_crlf = input[pos..].windows(2).position(|w| w == b"\r\n")?;
        let size_line = std::str::from_utf8(&input[pos..pos + rel_crlf]).ok()?;
        let size_hex = size_line.split(';').next()?.trim();
        let size = usize::from_str_radix(size_hex, 16).ok()?;
        pos += rel_crlf + 2;
        if size == 0 {
            if input[pos..].len() < 2 {
                return None;
            }
            return Some(out);
        }
        if input[pos..].len() < size + 2 {
            return None;
        }
        out.extend_from_slice(&input[pos..pos + size]);
        if &input[pos + size..pos + size + 2] != b"\r\n" {
            return None;
        }
        pos += size + 2;
        if out.len() > MAX_STATUS_BYTES {
            return None;
        }
    }
}

fn build_subagent_deny_reason(
    host: HookHost,
    pool: &PoolProbe,
    state: &SessionState,
    ratio: u32,
) -> String {
    let ratio_note = if state.axon_dispatches > 0 {
        format!(
            "（当前会话已派 Axon {} 单，已放行溢出子代理 {} 次，配比 1:{ratio}）",
            state.axon_dispatches, state.subagent_allowed
        )
    } else {
        "（当前会话尚未向 Axon 派工）".to_string()
    };

    if host == HookHost::Antigravity {
        format!(
            "[Axon 免费池优先门禁] 本机 Axon 算力池有 {}/{} 个空闲槽位{ratio_note}。请先将独立调研、复核或可拆分的并行修改派给 Axon 以积累真实自举数据：\n\
             call_mcp_tool(ServerName=\"axon-rs_pool\", ToolName=\"axon_dispatch\", Arguments={{ prompt: \"...\", role: \"readonly\"|\"writer\", workspaceKey: \"<repo_root>\", maxCostTier: \"free_pool\", async: true }})（writer 须附 isolation: \"worktree\", keepWorktree: true, ownedFiles: [...]）。\n\
             槽位打满或服务不可用时将自动放行；确需临时旁路可设 AXON_HOOK_OFF=1。",
            pool.free_slots, pool.max_conc
        )
    } else {
        format!(
            "[Axon 免费池优先门禁] 本机 Axon 算力池有 {}/{} 个空闲槽位{ratio_note}。请先调用 axon_status / axon_dispatch（maxCostTier=\"free_pool\", async=true, workspaceKey=\"<repo_root>\"；writer 须附 isolation=\"worktree\", keepWorktree=true, ownedFiles=[...]）将独立调研、复核或可拆分修改派给 Axon。槽位打满或服务不可用时自动放行；临时旁路可设 AXON_HOOK_OFF=1。",
            pool.free_slots, pool.max_conc
        )
    }
}

fn build_strict_deny_reason(host: HookHost, pool: &PoolProbe, detail: &str) -> String {
    if host == HookHost::Antigravity {
        format!(
            "[Axon 严格主控门禁] 本机 Axon 算力池有 {}/{} 个空闲槽位。{detail}请改用 call_mcp_tool(ServerName=\"axon-rs_pool\", ToolName=\"axon_dispatch\", Arguments={{ role: \"writer\", isolation: \"worktree\", keepWorktree: true, ownedFiles: [...], maxCostTier: \"free_pool\", async: true }})，验收后可用 axon_apply_worktree 合入；.local/runs/、.local/scratch/、.local/tmp/ 下的临时验证脚本可直接写入。临时旁路可设 AXON_HOOK_OFF=1。",
            pool.free_slots, pool.max_conc
        )
    } else {
        format!(
            "[Axon 严格主控门禁] 本机 Axon 算力池有 {}/{} 个空闲槽位。{detail}请改用 axon_status / axon_dispatch（role=\"writer\", isolation=\"worktree\", keepWorktree=true, ownedFiles=[...], maxCostTier=\"free_pool\", async=true），验收后可用 axon_apply_worktree 合入；.local/runs/、.local/scratch/、.local/tmp/ 下的临时验证脚本可直接写入。临时旁路可设 AXON_HOOK_OFF=1。",
            pool.free_slots, pool.max_conc
        )
    }
}

fn build_stop_block_reason(
    host: HookHost,
    state: &SessionState,
    tracked_pending: u64,
    live_active: u64,
) -> String {
    let summary = if !state.pending_job_ids.is_empty() {
        let ids = state.pending_job_ids.join(", ");
        format!("当前会话仍有未收口的 Axon 异步任务（{tracked_pending} 个，jobId: {ids}）")
    } else if tracked_pending > 0 {
        format!("当前会话仍有 {tracked_pending} 个未轮询收口的 Axon 异步派工")
    } else {
        format!("本机 Axon 算力池仍有 {live_active} 个运行中的任务且当前会话刚派过单")
    };

    if host == HookHost::Antigravity {
        format!(
            "[Axon 异步任务未收口提醒] {summary}。请优先以后台命令运行 `axon wait <jobId...>`（默认 --any，任一任务返回即刻唤醒；建议设 WaitMsBeforeAsync=500），或先调用 axon_job_status 查询并收口结果，不要直接结束回合。"
        )
    } else {
        format!(
            "[Axon 异步任务未收口提醒] {summary}。请优先运行 `axon wait <jobId...>` 等待任一任务完成，或调用 axon_job_status 查询并收口结果后再结束回合；若确需直接结束，下一次停止将自动放行。"
        )
    }
}

// ---------------------------------------------------------------------------
// Strict mode source-edit detection (aligned with Codex gate.cjs, zero regex)
// ---------------------------------------------------------------------------

fn strip_quotes(s: &str) -> &str {
    let trimmed = s.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        return &trimmed[1..trimmed.len() - 1];
    }
    trimmed
}

fn normalize_path_str(raw: &str, from_diff: bool) -> String {
    let mut s = strip_quotes(raw).replace('\r', "").trim().to_string();
    if from_diff {
        if let Some((before_tab, _)) = s.split_once('\t') {
            s = before_tab.trim().to_string();
        }
        s = strip_quotes(&s).to_string();
    }
    s = s.replace('\\', "/");
    if from_diff && let Some(stripped) = s.strip_prefix("a/").or_else(|| s.strip_prefix("b/")) {
        s = stripped.to_string();
    }
    while let Some(stripped) = s.strip_prefix("./") {
        s = stripped.to_string();
    }
    s
}

fn matches_config_filename(base_lower: &str) -> bool {
    if let Some(rest) = base_lower.strip_prefix("tsconfig.")
        && let Some(mid) = rest.strip_suffix(".json")
        && !mid.is_empty()
        && mid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return true;
    }
    if let Some(ext) = base_lower.strip_prefix("dockerfile.")
        && !ext.is_empty()
        && ext
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'-')
    {
        return true;
    }
    for prefix in CONFIG_TOOL_PREFIXES {
        if let Some(rest) = base_lower.strip_prefix(prefix)
            && let Some(ext) = rest.strip_prefix(".config.")
            && !ext.is_empty()
            && ext.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return true;
        }
    }
    false
}

fn is_github_workflow_yaml(normalized_lower: &str) -> bool {
    let Some(idx) = normalized_lower
        .strip_prefix(".github/workflows/")
        .or_else(|| {
            normalized_lower
                .find("/.github/workflows/")
                .map(|pos| &normalized_lower[pos + "/.github/workflows/".len()..])
        })
    else {
        return false;
    };
    !idx.is_empty() && !idx.contains('/') && (idx.ends_with(".yml") || idx.ends_with(".yaml"))
}

fn is_ephemeral_scratch_path(lower: &str) -> bool {
    let segs: Vec<&str> = lower.split('/').filter(|s| !s.is_empty()).collect();
    if segs
        .iter()
        .any(|s| matches!(*s, ".." | "worktrees" | ".axon-worktrees"))
    {
        return false;
    }
    for (i, seg) in segs.iter().enumerate() {
        if *seg == ".local"
            && matches!(segs.get(i + 1).copied(), Some("runs" | "scratch" | "tmp"))
            && i + 2 < segs.len()
        {
            return true;
        }
        if *seg == ".gemini"
            && segs.get(i + 1).copied() == Some("antigravity")
            && segs.get(i + 2).copied() == Some("brain")
            && segs.get(i + 3).is_some_and(|s| !s.is_empty())
            && segs.get(i + 4).copied() == Some("scratch")
            && i + 5 < segs.len()
        {
            return true;
        }
    }
    false
}

/// Returns `true` when `raw_path` represents a source, test, or build file.
pub fn is_dev_code_path(raw_path: &str, from_diff: bool) -> bool {
    let normalized = normalize_path_str(raw_path, from_diff);
    if normalized.is_empty() {
        return false;
    }
    let lower = normalized.to_ascii_lowercase();
    if NULL_TARGETS.contains(&lower.as_str()) {
        return false;
    }
    if is_ephemeral_scratch_path(&lower) {
        return false;
    }
    if is_github_workflow_yaml(&lower) {
        return true;
    }
    let base = lower.rsplit('/').next().unwrap_or(&lower);
    if base.is_empty() || base == "." || base == ".." {
        return false;
    }
    if DEV_EXACT_FILENAMES.contains(&base) || matches_config_filename(base) {
        return true;
    }
    if let Some(dot) = base.rfind('.')
        && dot > 0
    {
        let ext = &base[dot..];
        if DEV_EXTENSIONS.contains(&ext) {
            return true;
        }
    }
    false
}

fn inspect_strict_source_edit(tool_name: &str, tool_args: Option<&Value>) -> Option<String> {
    if tool_name.is_empty() {
        return None;
    }
    let lower = tool_name.trim().to_ascii_lowercase();
    if lower == "apply_patch" || lower.ends_with("__apply_patch") {
        return inspect_apply_patch(tool_args);
    }
    let leaf = normalize_tool_leaf(tool_name);
    if SHELL_TOOL_NAMES.contains(&leaf.as_str()) {
        return inspect_shell_tool(tool_args);
    }
    if DIRECT_EDIT_TOOLS.contains(&leaf.as_str()) {
        return inspect_direct_edit_tool(tool_args, &leaf);
    }
    None
}

fn inspect_direct_edit_tool(tool_args: Option<&Value>, tool_leaf: &str) -> Option<String> {
    let map = tool_args.and_then(Value::as_object)?;
    for key in DIRECT_EDIT_PATH_KEYS {
        if let Some(path) = map.get(*key).and_then(Value::as_str)
            && is_dev_code_path(path, false)
        {
            return Some(format!(
                "strict 模式禁止主控直接通过 {tool_leaf} 修改源码/测试/构建文件（{path}）。"
            ));
        }
    }
    if let Some(files) = map.get("files").and_then(Value::as_array) {
        for item in files {
            if let Some(path) = item.as_str()
                && is_dev_code_path(path, false)
            {
                return Some(format!(
                    "strict 模式禁止主控直接通过 {tool_leaf} 修改源码/测试/构建文件（{path}）。"
                ));
            }
            if let Some(obj) = item.as_object() {
                for key in DIRECT_EDIT_PATH_KEYS {
                    if let Some(path) = obj.get(*key).and_then(Value::as_str)
                        && is_dev_code_path(path, false)
                    {
                        return Some(format!(
                            "strict 模式禁止主控直接通过 {tool_leaf} 修改源码/测试/构建文件（{path}）。"
                        ));
                    }
                }
            }
        }
    }
    None
}

#[derive(Debug)]
struct PatchTarget {
    path: String,
    from_diff: bool,
}

fn extract_patch_targets(patch_text: &str) -> Vec<PatchTarget> {
    let mut targets = Vec::new();
    for line in patch_text.lines() {
        if let Some(rest) = line.strip_prefix("*** ") {
            for prefix in ["Update File:", "Add File:", "Delete File:", "Move to:"] {
                if let Some(p) = rest.strip_prefix(prefix) {
                    targets.push(PatchTarget {
                        path: p.trim().to_string(),
                        from_diff: false,
                    });
                    break;
                }
            }
            continue;
        }
        if let Some(p) = line
            .strip_prefix("+++ ")
            .or_else(|| line.strip_prefix("--- "))
        {
            targets.push(PatchTarget {
                path: p.trim().to_string(),
                from_diff: true,
            });
            continue;
        }
        if let Some(rest) = line.strip_prefix("diff --git ")
            && let Some((a, b)) = split_two_diff_paths(rest.trim())
        {
            targets.push(PatchTarget {
                path: a.to_string(),
                from_diff: true,
            });
            targets.push(PatchTarget {
                path: b.to_string(),
                from_diff: true,
            });
        }
    }
    targets
}

fn split_two_diff_paths(rest: &str) -> Option<(&str, &str)> {
    let (first, tail) = if let Some(after_quote) = rest.strip_prefix('"') {
        let end = after_quote.find('"')? + 2;
        (&rest[..end], rest[end..].trim_start())
    } else {
        let idx = rest.find(char::is_whitespace)?;
        (&rest[..idx], rest[idx..].trim_start())
    };
    let second = if let Some(after_quote) = tail.strip_prefix('"') {
        let end = after_quote.find('"')? + 2;
        &tail[..end]
    } else {
        tail.split_whitespace().next()?
    };
    Some((first, second))
}

fn inspect_apply_patch(tool_args: Option<&Value>) -> Option<String> {
    let patch_text = match tool_args? {
        Value::String(s) => s.clone(),
        Value::Object(map) => {
            if let Some(s) = map.get("patch").and_then(Value::as_str) {
                s.to_string()
            } else if let Some(s) = map.get("input").and_then(Value::as_str) {
                s.to_string()
            } else if let Some(s) = map.get("command").and_then(Value::as_str) {
                s.to_string()
            } else {
                let arr = map.get("command").and_then(Value::as_array)?;
                arr.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("\n")
            }
        }
        _ => return None,
    };

    for t in extract_patch_targets(&patch_text) {
        if is_dev_code_path(&t.path, t.from_diff) {
            return Some(format!(
                "strict 模式禁止直接通过 apply_patch 修改源码、测试或构建脚本（{}）。",
                t.path
            ));
        }
    }
    None
}

#[derive(Debug, Clone)]
struct ShellToken {
    value: String,
    quoted: bool,
    op: bool,
}

fn tokenize_command_segments(cmd: &str) -> Vec<Vec<ShellToken>> {
    let mut segments = Vec::new();
    let mut current: Vec<ShellToken> = Vec::new();
    let mut buf = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut token_quoted = false;

    let chars: Vec<char> = cmd.chars().collect();
    let mut i = 0;

    let flush_buf = |current: &mut Vec<ShellToken>, buf: &mut String, quoted: &mut bool| {
        if !buf.is_empty() || *quoted {
            current.push(ShellToken {
                value: std::mem::take(buf),
                quoted: *quoted,
                op: false,
            });
            *quoted = false;
        }
    };

    while i < chars.len() {
        let ch = chars[i];
        let next = chars.get(i + 1).copied();

        if in_single {
            if ch == '\'' && next == Some('\'') {
                buf.push('\'');
                i += 2;
                continue;
            }
            if ch == '\'' {
                in_single = false;
            } else {
                buf.push(ch);
            }
            i += 1;
            continue;
        }

        if in_double {
            if (ch == '\\' || ch == '`') && next == Some('"') {
                buf.push('"');
                i += 2;
                continue;
            }
            if ch == '"' {
                in_double = false;
            } else {
                buf.push(ch);
            }
            i += 1;
            continue;
        }

        match ch {
            '\'' => {
                in_single = true;
                token_quoted = true;
                i += 1;
            }
            '"' => {
                in_double = true;
                token_quoted = true;
                i += 1;
            }
            '\r' | '\n' | ';' => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
                i += 1;
            }
            '&' if next == Some('&') => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
                i += 2;
            }
            '|' if next == Some('|') => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
                i += 2;
            }
            '|' => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
                i += 1;
            }
            c if c.is_whitespace() => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                i += 1;
            }
            '<' => {
                flush_buf(&mut current, &mut buf, &mut token_quoted);
                if next == Some('<') {
                    let op = match chars.get(i + 2).copied() {
                        Some('<') => {
                            i += 3;
                            "<<<"
                        }
                        Some('-') => {
                            i += 3;
                            "<<-"
                        }
                        _ => {
                            i += 2;
                            "<<"
                        }
                    };
                    current.push(ShellToken {
                        value: op.to_string(),
                        quoted: false,
                        op: true,
                    });
                } else {
                    current.push(ShellToken {
                        value: "<".to_string(),
                        quoted: false,
                        op: true,
                    });
                    i += 1;
                }
            }
            '>' => {
                let prefix = if !token_quoted && matches!(buf.as_str(), "1" | "2" | "&" | "*") {
                    std::mem::take(&mut buf)
                } else {
                    flush_buf(&mut current, &mut buf, &mut token_quoted);
                    String::new()
                };
                if next == Some('&')
                    && let Some(digit) = chars.get(i + 2).copied()
                    && digit.is_ascii_digit()
                {
                    current.push(ShellToken {
                        value: format!("{prefix}>&{digit}"),
                        quoted: false,
                        op: true,
                    });
                    i += 3;
                } else if next == Some('>') {
                    current.push(ShellToken {
                        value: format!("{prefix}>>"),
                        quoted: false,
                        op: true,
                    });
                    i += 2;
                } else if next == Some('|') {
                    current.push(ShellToken {
                        value: format!("{prefix}>|"),
                        quoted: false,
                        op: true,
                    });
                    i += 2;
                } else {
                    current.push(ShellToken {
                        value: format!("{prefix}>"),
                        quoted: false,
                        op: true,
                    });
                    i += 1;
                }
            }
            _ => {
                buf.push(ch);
                i += 1;
            }
        }
    }

    flush_buf(&mut current, &mut buf, &mut token_quoted);
    if !current.is_empty() {
        segments.push(current);
    }
    segments
}

fn is_output_redirect_op(tok: &ShellToken) -> bool {
    if !tok.op {
        return false;
    }
    matches!(
        tok.value.as_str(),
        ">" | ">>"
            | ">|"
            | "1>"
            | "1>>"
            | "1>|"
            | "2>"
            | "2>>"
            | "2>|"
            | "&>"
            | "&>>"
            | "&>|"
            | "*>"
            | "*>>"
            | "*>|"
    )
}

fn is_env_assignment(s: &str) -> bool {
    let Some((name, _)) = s.split_once('=') else {
        return false;
    };
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn extract_command_name(value: &str) -> String {
    let normalized = value.replace('\\', "/");
    let leaf = normalized.rsplit('/').next().unwrap_or(&normalized);
    let lower = leaf.to_ascii_lowercase();
    lower.strip_suffix(".exe").unwrap_or(&lower).to_string()
}

fn extract_ps_target_paths(tokens: &[ShellToken], start_idx: usize) -> Vec<&str> {
    let mut targets = Vec::new();
    let mut positional = Vec::new();
    let mut i = start_idx;
    while i < tokens.len() {
        let tok = &tokens[i];
        if tok.op {
            i += 2;
            continue;
        }
        let lower = tok.value.to_ascii_lowercase();
        if lower.starts_with('-')
            && let Some(colon) = lower.find(':')
            && colon > 1
        {
            let flag = &lower[..colon];
            let inline_val = &tok.value[colon + 1..];
            if PS_PATH_FLAGS.contains(&flag) && !inline_val.is_empty() {
                targets.push(inline_val);
            }
            i += 1;
            continue;
        }
        if PS_PATH_FLAGS.contains(&lower.as_str()) {
            if let Some(next) = tokens.get(i + 1)
                && !next.op
            {
                targets.push(next.value.as_str());
                i += 2;
                continue;
            }
            i += 1;
            continue;
        }
        if PS_VALUE_FLAGS.contains(&lower.as_str()) {
            if tokens.get(i + 1).is_some_and(|n| !n.op) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if lower.starts_with('-') {
            i += 1;
            continue;
        }
        positional.push(tok.value.as_str());
        i += 1;
    }
    if targets.is_empty()
        && let Some(first) = positional.first()
    {
        targets.push(first);
    }
    targets
}

fn inspect_inline_write_string(script: &str) -> bool {
    if script.is_empty() {
        return false;
    }
    let lower = script.to_ascii_lowercase();
    let has_write_api = [
        "writefilesync",
        "writefile",
        "appendfilesync",
        "appendfile",
        "createwritestream",
        "write_text",
        "write_bytes",
        "::writealltext",
        "::writealllines",
        "::writeallbytes",
        "::appendalltext",
        "::appendalllines",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
        || has_open_write_call(&lower);

    if !has_write_api {
        return false;
    }

    let bytes = script.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let q = bytes[i];
        if q == b'\'' || q == b'"' {
            let start = i + 1;
            let mut j = start;
            while j < bytes.len() && bytes[j] != q && bytes[j] != b'\r' && bytes[j] != b'\n' {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == q && j > start && j - start <= 260 {
                let candidate = &script[start..j];
                if is_dev_code_path(candidate, false) {
                    return true;
                }
            }
            i = if j < bytes.len() { j + 1 } else { j };
        } else {
            i += 1;
        }
    }
    false
}

fn has_open_write_call(lower: &str) -> bool {
    let mut search = lower;
    while let Some(pos) = search.find("open") {
        let before_ok = pos == 0
            || !search.as_bytes()[pos - 1].is_ascii_alphanumeric()
                && search.as_bytes()[pos - 1] != b'_';
        let after = &search[pos + 4..];
        let trimmed = after.trim_start();
        if before_ok
            && let Some(inner) = trimmed.strip_prefix('(')
            && let Some(close) = inner.find(')')
        {
            let args = &inner[..close];
            if contains_write_mode_quote(args) {
                return true;
            }
        }
        search = after;
    }
    false
}

fn contains_write_mode_quote(args: &str) -> bool {
    let bytes = args.as_bytes();
    for i in 0..bytes.len().saturating_sub(1) {
        if (bytes[i] == b'\'' || bytes[i] == b'"') && matches!(bytes[i + 1], b'w' | b'a' | b'+') {
            return true;
        }
    }
    false
}

fn inspect_shell_segment(tokens: &[ShellToken], full_cmd: &str) -> Option<String> {
    if tokens.is_empty() {
        return None;
    }

    for (idx, tok) in tokens.iter().enumerate() {
        if is_output_redirect_op(tok)
            && let Some(target) = tokens.get(idx + 1)
            && !target.op
            && is_dev_code_path(&target.value, false)
        {
            return Some(format!(
                "strict 模式禁止通过 shell 重定向直接写入源码、测试或构建脚本（{}）。",
                target.value
            ));
        }
    }

    let mut cmd_idx = 0;
    while cmd_idx < tokens.len() {
        let tok = &tokens[cmd_idx];
        if !tok.quoted && (tok.value == "&" || tok.value == "." || is_env_assignment(&tok.value)) {
            cmd_idx += 1;
            continue;
        }
        break;
    }
    let cmd_tok = tokens.get(cmd_idx)?;
    let cmd_name = extract_command_name(&cmd_tok.value);

    if matches!(
        cmd_name.as_str(),
        "set-content" | "add-content" | "out-file" | "tee-object"
    ) {
        for p in extract_ps_target_paths(tokens, cmd_idx + 1) {
            if is_dev_code_path(p, false) {
                return Some(format!(
                    "strict 模式禁止通过 {} 直接写入源码、测试或构建脚本（{p}）。",
                    cmd_tok.value
                ));
            }
        }
        return None;
    }

    if cmd_name == "new-item" || cmd_name == "ni" {
        let mut is_dir = false;
        let mut is_file_or_value = false;
        let mut i = cmd_idx + 1;
        while i < tokens.len() {
            let lower = tokens[i].value.to_ascii_lowercase();
            if lower == "-itemtype"
                && let Some(next) = tokens.get(i + 1)
            {
                let v = next.value.to_ascii_lowercase();
                if v == "directory" || v == "dir" {
                    is_dir = true;
                }
                if v == "file" {
                    is_file_or_value = true;
                }
                i += 2;
                continue;
            } else if let Some(v) = lower.strip_prefix("-itemtype:") {
                if v == "directory" || v == "dir" {
                    is_dir = true;
                }
                if v == "file" {
                    is_file_or_value = true;
                }
            } else if lower == "-value" || lower.starts_with("-value:") {
                is_file_or_value = true;
            }
            i += 1;
        }
        if !is_dir && is_file_or_value {
            for p in extract_ps_target_paths(tokens, cmd_idx + 1) {
                if is_dev_code_path(p, false) {
                    return Some(format!(
                        "strict 模式禁止通过 New-Item 直接创建源码、测试或构建脚本（{p}）。"
                    ));
                }
            }
        }
        return None;
    }

    if cmd_name == "tee" {
        let mut i = cmd_idx + 1;
        while i < tokens.len() {
            let t = &tokens[i];
            if t.op {
                i += 2;
                continue;
            }
            if !t.quoted && t.value.starts_with('-') {
                i += 1;
                continue;
            }
            if is_dev_code_path(&t.value, false) {
                return Some(format!(
                    "strict 模式禁止通过 tee 直接写入源码、测试或构建脚本（{}）。",
                    t.value
                ));
            }
            i += 1;
        }
        return None;
    }

    if cmd_name == "sed" || cmd_name == "perl" {
        let in_place = tokens[cmd_idx + 1..].iter().any(|t| {
            !t.quoted
                && t.value.starts_with('-')
                && t.value[1..]
                    .chars()
                    .take_while(|c| c.is_ascii_alphabetic())
                    .any(|c| c == 'i')
        });
        if in_place {
            let mut i = cmd_idx + 1;
            while i < tokens.len() {
                let t = &tokens[i];
                if t.op {
                    i += 2;
                    continue;
                }
                if !t.quoted && t.value.starts_with('-') {
                    i += 1;
                    continue;
                }
                if is_dev_code_path(&t.value, false) {
                    return Some(format!(
                        "strict 模式禁止通过 {cmd_name} 原地修改源码、测试或构建脚本（{}）。",
                        t.value
                    ));
                }
                i += 1;
            }
        }
        return None;
    }

    if cmd_name == "apply_patch" {
        for t in extract_patch_targets(full_cmd) {
            if is_dev_code_path(&t.path, t.from_diff) {
                return Some(format!(
                    "strict 模式禁止通过 shell 调用 apply_patch 直接修改源码、测试或构建脚本（{}）。",
                    t.path
                ));
            }
        }
        return None;
    }

    if matches!(cmd_name.as_str(), "node" | "python" | "python3" | "py") {
        for i in cmd_idx + 1..tokens.len() {
            let tok = &tokens[i];
            if !tok.quoted
                && matches!(tok.value.as_str(), "-e" | "--eval" | "-c")
                && let Some(script_tok) = tokens.get(i + 1)
                && inspect_inline_write_string(&script_tok.value)
            {
                return Some(
                    "strict 模式禁止通过内联脚本直接写入源码、测试或构建脚本。".to_string(),
                );
            }
        }
    }

    None
}

const DOTNET_WRITE_METHODS: &[&str] = &[
    "::writealltext",
    "::writealllines",
    "::writeallbytes",
    "::appendalltext",
    "::appendalllines",
];

fn extract_first_call_arg(s: &str) -> String {
    let trimmed = s.trim_start();
    let bytes = trimmed.as_bytes();
    let Some(&first) = bytes.first() else {
        return String::new();
    };
    if first == b'\'' {
        let mut out = String::new();
        let mut i = 1;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                break;
            }
            out.push(bytes[i] as char);
            i += 1;
        }
        return out;
    }
    if first == b'"' {
        let mut out = String::new();
        let mut i = 1;
        while i < bytes.len() {
            if (bytes[i] == b'`' || bytes[i] == b'\\') && bytes.get(i + 1) == Some(&b'"') {
                out.push('"');
                i += 2;
                continue;
            }
            if bytes[i] == b'"' {
                break;
            }
            out.push(bytes[i] as char);
            i += 1;
        }
        return out;
    }
    let end = trimmed.find([',', ')']).unwrap_or(trimmed.len());
    trimmed[..end].trim().to_string()
}

fn match_dotnet_file_write_prefix(slice: &str) -> Option<usize> {
    let lower = slice.to_ascii_lowercase();
    let rest = lower
        .strip_prefix("[system.io.file]")
        .or_else(|| lower.strip_prefix("[io.file]"))?;
    let prefix_len = lower.len() - rest.len();
    for method in DOTNET_WRITE_METHODS {
        if let Some(after_method) = rest.strip_prefix(method) {
            let ws_len = after_method.len() - after_method.trim_start().len();
            if after_method[ws_len..].starts_with('(') {
                return Some(prefix_len + method.len() + ws_len + 1);
            }
        }
    }
    None
}

fn inspect_dotnet_file_write(raw_cmd: &str) -> Option<String> {
    let mut in_single = false;
    let mut in_double = false;
    let chars: Vec<(usize, char)> = raw_cmd.char_indices().collect();
    let mut idx = 0;

    while idx < chars.len() {
        let (byte_pos, ch) = chars[idx];
        let next = chars.get(idx + 1).map(|&(_, c)| c);
        if in_single {
            if ch == '\'' && next == Some('\'') {
                idx += 2;
                continue;
            }
            if ch == '\'' {
                in_single = false;
            }
            idx += 1;
            continue;
        }
        if in_double {
            if (ch == '\\' || ch == '`') && next == Some('"') {
                idx += 2;
                continue;
            }
            if ch == '"' {
                in_double = false;
            }
            idx += 1;
            continue;
        }
        if ch == '\'' {
            in_single = true;
            idx += 1;
            continue;
        }
        if ch == '"' {
            in_double = true;
            idx += 1;
            continue;
        }
        if ch == '['
            && let Some(arg_offset) = match_dotnet_file_write_prefix(&raw_cmd[byte_pos..])
        {
            let first_arg = extract_first_call_arg(&raw_cmd[byte_pos + arg_offset..]);
            if is_dev_code_path(&first_arg, false) {
                return Some(format!(
                    "strict 模式禁止通过 .NET File API 直接写入源码、测试或构建脚本（{first_arg}）。"
                ));
            }
        }
        idx += 1;
    }
    None
}

enum UnwrappedCommand {
    Empty,
    String(String),
    Argv(Vec<ShellToken>, String),
}

fn unwrap_command_array(arr: &[Value]) -> UnwrappedCommand {
    let parts: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
    if parts.is_empty() {
        return UnwrappedCommand::Empty;
    }
    let first = extract_command_name(parts[0]);
    if matches!(
        first.as_str(),
        "pwsh" | "powershell" | "bash" | "sh" | "zsh" | "cmd"
    ) {
        for (i, part) in parts.iter().enumerate().skip(1) {
            let flag = part.to_ascii_lowercase();
            if matches!(flag.as_str(), "-c" | "-lc" | "-command" | "/c") && i + 1 < parts.len() {
                return UnwrappedCommand::String(parts[i + 1..].join(" "));
            }
        }
    }
    let text = parts.join(" ");
    let tokens = parts
        .into_iter()
        .map(|p| ShellToken {
            value: p.to_string(),
            quoted: false,
            op: false,
        })
        .collect();
    UnwrappedCommand::Argv(tokens, text)
}

fn inspect_shell_tool(tool_args: Option<&Value>) -> Option<String> {
    let owned_cmd: String;
    let raw_cmd = match tool_args? {
        Value::String(s) => s.as_str(),
        Value::Object(map) => {
            let val = map
                .get("CommandLine")
                .or_else(|| map.get("command"))
                .or_else(|| map.get("cmd"))
                .or_else(|| map.get("script"))?;
            match val {
                Value::String(s) => s.as_str(),
                Value::Array(arr) => match unwrap_command_array(arr) {
                    UnwrappedCommand::Empty => return None,
                    UnwrappedCommand::Argv(tokens, text) => {
                        return inspect_shell_segment(&tokens, &text);
                    }
                    UnwrappedCommand::String(text) => {
                        owned_cmd = text;
                        owned_cmd.as_str()
                    }
                },
                _ => return None,
            }
        }
        _ => return None,
    };

    if raw_cmd.trim().is_empty() {
        return None;
    }
    if let Some(reason) = inspect_dotnet_file_write(raw_cmd) {
        return Some(reason);
    }
    for seg in tokenize_command_segments(raw_cmd) {
        if let Some(reason) = inspect_shell_segment(&seg, raw_cmd) {
            return Some(reason);
        }
    }
    None
}

#[cfg(test)]
mod tests {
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
            inspect_strict_source_edit("edit_file", Some(&json!({ "Path": "src/main.rs" })))
                .is_some()
        );
        assert!(
            inspect_strict_source_edit("Write", Some(&json!({ "file_path": "lib/a.ts" })))
                .is_some()
        );
        assert!(
            inspect_strict_source_edit("edit_file", Some(&json!({ "Path": "README.md" })))
                .is_none()
        );

        let patch = "*** Begin Patch\n*** Update File: crates/axon-cli/src/main.rs\n@@\n";
        assert!(
            inspect_strict_source_edit("apply_patch", Some(&json!({ "patch": patch }))).is_some()
        );
        let md_patch = "*** Begin Patch\n*** Update File: docs/GUIDE.md\n@@\n";
        assert!(
            inspect_strict_source_edit("apply_patch", Some(&json!({ "patch": md_patch })))
                .is_none()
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
}
