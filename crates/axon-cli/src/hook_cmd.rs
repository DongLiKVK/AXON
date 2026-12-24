//! Native cross-harness hook gate (`axon hook`).
//!
//! Reads a single bounded JSON event (<= 2 MiB) from `stdin`, evaluates unified
//! free-pool-first policy (and optional `strict` source-edit blocking), and
//! writes one valid host-specific JSON line to `stdout`. Any error, timeout,
//! malformed input, or unreachable daemon is strictly fail-open.

use std::env;
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use clap::{Args, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Default loopback port of the Axon compute pool daemon.
pub const DEFAULT_PORT: u16 = 4771;
/// Default loopback probe timeout in milliseconds.
pub const DEFAULT_TIMEOUT_MS: u64 = 800;
/// Default fair-share ratio (allowed overflow subagents per Axon dispatch).
pub const DEFAULT_RATIO: u32 = 2;
/// Maximum allowed stdin event size (2 MiB).
pub const MAX_STDIN_BYTES: usize = 2 * 1024 * 1024;
/// Maximum HTTP response size accepted from `/api/status` (512 KiB).
pub(super) const MAX_STATUS_BYTES: usize = 512 * 1024;
/// Maximum bytes read from a single hook state JSON file during load/prune.
pub(super) const MAX_STATE_FILE_BYTES: u64 = 8 * 1024;
/// Maximum number of pending Axon job IDs retained per session state.
pub(super) const MAX_PENDING_JOB_IDS: usize = 32;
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
pub(super) const WORKTREE_OWNER_STAMP_FILE: &str = "axon-pool-worktree-owner.json";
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

pub(super) const DIRECT_EDIT_TOOLS: &[&str] = &[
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

pub(super) const DIRECT_EDIT_PATH_KEYS: &[&str] = &[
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

pub(super) const SHELL_TOOL_NAMES: &[&str] = &[
    "bash",
    "shell",
    "powershell",
    "pwsh",
    "exec_command",
    "run_command",
    "terminal",
    "local_shell",
];

pub(super) const PS_PATH_FLAGS: &[&str] = &["-path", "-literalpath", "-filepath", "-p", "-lp"];
pub(super) const PS_VALUE_FLAGS: &[&str] = &[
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

pub(super) const DEV_EXTENSIONS: &[&str] = &[
    ".js", ".cjs", ".mjs", ".ts", ".tsx", ".jsx", ".vue", ".svelte", ".astro", ".css", ".scss",
    ".sass", ".less", ".html", ".htm", ".py", ".pyi", ".rs", ".go", ".java", ".kt", ".kts",
    ".scala", ".groovy", ".c", ".h", ".cc", ".cpp", ".cxx", ".hpp", ".hh", ".hxx", ".cs", ".fs",
    ".vb", ".rb", ".php", ".swift", ".m", ".mm", ".dart", ".lua", ".zig", ".nim", ".ex", ".exs",
    ".erl", ".hrl", ".hs", ".ml", ".mli", ".clj", ".cljs", ".cljc", ".r", ".jl", ".sol", ".sql",
    ".graphql", ".gql", ".proto", ".wat", ".sh", ".bash", ".zsh", ".fish", ".ps1", ".psm1",
    ".psd1", ".bat", ".cmd", ".cmake", ".gradle", ".mk", ".mak", ".nix", ".tf", ".hcl", ".bzl",
    ".csproj", ".fsproj", ".vbproj", ".sln", ".vcxproj",
];

pub(super) const DEV_EXACT_FILENAMES: &[&str] = &[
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

pub(super) const CONFIG_TOOL_PREFIXES: &[&str] = &[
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

pub(super) const NULL_TARGETS: &[&str] = &["/dev/null", "nul", "$null", "null", "&1", "&2", "-"];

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
    pub cwd: Option<PathBuf>,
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
            cwd: env::current_dir().ok(),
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

pub(super) fn wall_now_ms() -> u64 {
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
pub(super) struct SessionState {
    #[serde(default)]
    pub(super) axon_dispatches: u64,
    #[serde(default)]
    pub(super) subagent_allowed: u64,
    #[serde(default)]
    pub(super) unpolled_async_dispatches: u64,
    #[serde(default)]
    pub(super) pending_job_ids: Vec<String>,
    #[serde(default)]
    pub(super) last_axon_activity_at: u64,
    #[serde(default)]
    pub(super) stop_nudged: bool,
    #[serde(default)]
    pub(super) updated_at: u64,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct PoolProbe {
    pub(super) ready: bool,
    pub(super) max_conc: u64,
    pub(super) free_slots: u64,
    pub(super) active_jobs: u64,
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
        let (workspace_roots, effective_cwd) = extract_workspace_roots(obj, cfg.env.cwd.as_deref());
        inspect_strict_source_edit_in_workspace(
            tool_name,
            tool_args,
            &workspace_roots,
            effective_cwd.as_deref(),
        )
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

pub(super) fn is_child_or_bypassed(obj: &serde_json::Map<String, Value>, env: &EvalEnv) -> bool {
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

fn resolve_git_root(path: &Path) -> PathBuf {
    if path.as_os_str().is_empty() || path.components().any(|c| matches!(c, Component::ParentDir)) {
        return path.to_path_buf();
    }
    for anc in path.ancestors() {
        if anc.as_os_str().is_empty() {
            continue;
        }
        let git_marker = anc.join(".git");
        if fs::symlink_metadata(&git_marker)
            .map(|m| m.is_dir() || m.is_file())
            .unwrap_or(false)
        {
            return anc.to_path_buf();
        }
    }
    path.to_path_buf()
}

pub(super) fn extract_workspace_roots(
    obj: &serde_json::Map<String, Value>,
    fallback_cwd: Option<&Path>,
) -> (Vec<PathBuf>, Option<PathBuf>) {
    let mut collected: Vec<PathBuf> = Vec::new();
    if let Some(paths) = obj
        .get("workspacePaths")
        .or_else(|| obj.get("workspace_paths"))
        .and_then(Value::as_array)
    {
        for raw in paths {
            if let Some(p) = raw.as_str().map(str::trim)
                && !p.is_empty()
            {
                collected.push(PathBuf::from(p));
            }
        }
    }

    let event_cwd = obj
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    if let Some(ref cwd) = event_cwd {
        collected.push(cwd.clone());
    }

    let effective_cwd = event_cwd.or_else(|| {
        fallback_cwd
            .filter(|p| !p.as_os_str().is_empty())
            .map(Path::to_path_buf)
    });

    if collected.is_empty()
        && let Some(fallback) = fallback_cwd
        && !fallback.as_os_str().is_empty()
    {
        collected.push(fallback.to_path_buf());
    }

    let mut roots: Vec<PathBuf> = Vec::new();
    let mut seen_keys: Vec<String> = Vec::new();
    for path in collected {
        let resolved = resolve_git_root(&path);
        let key = workspace_root_dedup_key(&resolved);
        if !key.is_empty() && !seen_keys.iter().any(|existing| existing == &key) {
            seen_keys.push(key);
            roots.push(resolved);
        }
    }

    (roots, effective_cwd)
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

pub(super) fn normalize_tool_leaf(tool_name: &str) -> String {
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

pub(super) fn extract_axon_job_response(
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

pub(super) fn response_is_error(obj: &serde_json::Map<String, Value>) -> bool {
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

mod source_guard;
mod state_probe;
#[cfg(test)]
mod tests;

#[cfg(test)]
use source_guard::inspect_strict_source_edit;
use source_guard::{inspect_strict_source_edit_in_workspace, workspace_root_dedup_key};
pub use source_guard::{is_dev_code_path, is_dev_code_path_in_workspace};
#[cfg(test)]
use state_probe::*;
use state_probe::{
    build_stop_block_reason, build_strict_deny_reason, build_subagent_deny_reason, load_state,
    probe_pool, save_state,
};
pub use state_probe::{prune_state_dir, record_waited_jobs_from_env};
