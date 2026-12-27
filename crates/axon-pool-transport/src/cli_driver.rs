//! Standalone external CLI worker adapter configured explicitly via `cli_dispatch_script`
//! in `pool.toml` or the `AXON_CLI_DISPATCH_SCRIPT` environment variable.
//!
//! Communicates strictly across a sanitized process boundary without auto-discovering
//! private user directories. Enforces prompt/model safety guards, 10% reserve hold /
//! 25% conserve `-low` downgrade, and human-intervention error classification without
//! ever exposing credentials or raw diagnostics.

use std::collections::BTreeMap;
use std::env;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::PoolError;

pub const CLI_RESERVE_THRESHOLD: f64 = 0.10;
pub const CLI_CONSERVE_THRESHOLD: f64 = 0.25;
pub const DEFAULT_CLI_MODEL: &str = "gemini-4-neon-low";
pub const AXON_PROGRESS_PREFIX: &str = "@@AXON_PROGRESS ";
pub const AXON_PROGRESS_ENV: &str = "AXON_PROGRESS_STDERR";
/// `dispatch.mjs task` disables filesystem/disk tools for readonly CLI workers.
/// Callers asking about repository files must pass `referenceFiles` or `contextSymbols`
/// (or inline relevant code snippets) to avoid wasting a turn on "cannot read file".
pub const CLI_READONLY_HAS_DISK_TOOLS: bool = false;

/// Rust-side CLI readonly prompt cap (64 KiB); external host `protocol.mjs` may enforce a tighter cap.
pub const CLI_READONLY_MAX_PROMPT_BYTES: usize = 65_536;
pub const CLI_WRITER_MAX_PROMPT_BYTES: usize = 65_536;
const MAX_READONLY_PROMPT_BYTES: usize = CLI_READONLY_MAX_PROMPT_BYTES;
const MAX_WRITER_PROMPT_BYTES: usize = CLI_WRITER_MAX_PROMPT_BYTES;
const MAX_CHILD_STREAM_BYTES: usize = 4 * 1024 * 1024;
const MAX_PROGRESS_LINE_BYTES: usize = 1024;
const MAX_PROGRESS_LINE_SCRATCH_BYTES: usize = 4096;
const PROBE_TIMEOUT_MS: u64 = 60_000;
const POLL_INTERVAL: Duration = Duration::from_millis(25);

const SAFE_ENV_VARS: &[&str] = &[
    "PATH",
    "PATHEXT",
    "SYSTEMROOT",
    "WINDIR",
    "COMSPEC",
    "OS",
    "USERPROFILE",
    "HOME",
    "HOMEDRIVE",
    "HOMEPATH",
    "APPDATA",
    "LOCALAPPDATA",
    "TEMP",
    "TMP",
    "DSH_HOME",
    "NODE_PATH",
    "COMPUTERNAME",
    "USERNAME",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
    "WSLENV",
    "WSL_DISTRO_NAME",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
];

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Local admission/quota state derived from `dispatch.mjs` probes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CliBudgetState {
    Normal,
    Conserve,
    Hold,
    BlockedHuman,
    Unavailable,
    Unknown,
}

impl CliBudgetState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Conserve => "conserve",
            Self::Hold => "hold",
            Self::BlockedHuman => "blocked_human",
            Self::Unavailable => "unavailable",
            Self::Unknown => "unknown",
        }
    }
}

/// Sanitized health/quota snapshot for one CLI account returned by `dispatch.mjs report`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CliAccountProbe {
    pub account: String,
    pub ok: bool,
    pub signed_in: bool,
    pub budget_state: CliBudgetState,
    pub min_remaining: Option<f64>,
    pub remaining: BTreeMap<String, f64>,
    pub reset_at: BTreeMap<String, String>,
    pub models: Vec<String>,
    pub error: Option<String>,
    pub stage: Option<String>,
}

/// Structured result of invoking `dispatch.mjs task` or `dispatch.mjs write`.
#[derive(Debug, Clone)]
pub struct CliDriverRunResult {
    pub account: String,
    pub model: String,
    pub ok: bool,
    pub submitted: bool,
    pub text: String,
    pub truncated: bool,
    pub tool_calls: u64,
    pub elapsed_ms: u64,
    pub remaining: BTreeMap<String, f64>,
    pub budget_state: CliBudgetState,
    pub min_remaining: Option<f64>,
    pub error: Option<String>,
    pub stage: Option<String>,
}

/// Sanitized streaming progress event emitted on `stderr` with prefix `@@AXON_PROGRESS `.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CliProgressEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts_ms: Option<u64>,
}

/// Thread-safe callback invoked live while `dispatch.mjs` emits progress events on `stderr`.
pub type CliProgressCallback = Arc<dyn Fn(CliProgressEvent) + Send + Sync>;

/// Process-boundary driver for the standalone `dispatch.mjs` CLI dispatcher.
#[derive(Debug, Clone)]
pub struct CliDriver {
    node_exe: PathBuf,
    script_path: Option<PathBuf>,
}

impl CliDriver {
    /// Discover `node` and `dispatch.mjs` automatically.
    pub fn discover(configured_script: Option<&str>) -> Self {
        Self {
            node_exe: resolve_node_exe(),
            script_path: resolve_dispatch_script(configured_script),
        }
    }

    /// Construct a driver pointing at an explicit script and Node binary (useful in tests).
    pub fn with_paths(node_exe: PathBuf, script_path: Option<PathBuf>) -> Self {
        Self {
            node_exe,
            script_path: script_path.filter(|p| p.is_file()),
        }
    }

    pub fn script_path(&self) -> Option<&Path> {
        self.script_path.as_deref()
    }

    pub fn is_available(&self) -> bool {
        self.script_path.as_ref().is_some_and(|p| p.is_file())
    }

    /// Probe all accounts via `node dispatch.mjs report`.
    ///
    /// Parses `accounts[]` even when `dispatch.mjs` exits non-zero because a single degraded
    /// account causes `report` to return exit code `1`.
    pub fn probe_all(
        &self,
        cancel: &AtomicBool,
    ) -> Result<BTreeMap<String, CliAccountProbe>, PoolError> {
        let script = self
            .script_path
            .as_deref()
            .ok_or_else(|| PoolError::CliDriver("dispatch.mjs not found".into()))?;
        let (doc, exit_code) = spawn_dispatch_json(
            &self.node_exe,
            script,
            &["report"],
            None,
            PROBE_TIMEOUT_MS,
            cancel,
            None,
        )?;
        let Some(arr) = doc.get("accounts").and_then(Value::as_array) else {
            let err = doc
                .get("error")
                .and_then(Value::as_str)
                .map(sanitize_error_token)
                .unwrap_or_else(|| format!("BAD_REPORT_EXIT_{}", exit_code.unwrap_or(-1)));
            return Err(PoolError::CliDriver(format!("report failed: {err}")));
        };
        let mut out = BTreeMap::new();
        for item in arr {
            if let Some(probe) = parse_account_probe(item) {
                out.insert(probe.account.clone(), probe);
            }
        }
        Ok(out)
    }

    /// Run a read-only CLI prompt via `node dispatch.mjs task <account> <model>`.
    pub fn run_readonly(
        &self,
        account: &str,
        model: &str,
        prompt: &str,
        timeout_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<CliDriverRunResult, PoolError> {
        self.run_readonly_with_progress(account, model, prompt, timeout_ms, cancel, None)
    }

    /// Run a read-only CLI prompt via `node dispatch.mjs task <account> <model>`, optionally
    /// streaming sanitized progress events from `stderr`.
    pub fn run_readonly_with_progress(
        &self,
        account: &str,
        model: &str,
        prompt: &str,
        timeout_ms: u64,
        cancel: &AtomicBool,
        progress: Option<CliProgressCallback>,
    ) -> Result<CliDriverRunResult, PoolError> {
        validate_account_name(account)?;
        validate_cli_model(model)?;
        validate_cli_prompt(prompt, false)?;
        let script = self
            .script_path
            .as_deref()
            .ok_or_else(|| PoolError::CliDriver("dispatch.mjs not found".into()))?;
        let args = ["task", account, model];
        let t0 = Instant::now();
        let (doc, exit_code) = spawn_dispatch_json(
            &self.node_exe,
            script,
            &args,
            Some(prompt),
            timeout_ms,
            cancel,
            progress,
        )?;
        Ok(parse_run_result(
            account,
            model,
            &doc,
            exit_code,
            t0.elapsed().as_millis() as u64,
        ))
    }

    /// Run an isolated workspace writer prompt via `node dispatch.mjs write <account> <model> <dir>`.
    pub fn run_writer(
        &self,
        account: &str,
        model: &str,
        workspace_dir: &Path,
        prompt: &str,
        timeout_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<CliDriverRunResult, PoolError> {
        self.run_writer_with_progress(
            account,
            model,
            workspace_dir,
            prompt,
            timeout_ms,
            cancel,
            None,
        )
    }

    /// Run an isolated workspace writer prompt via `node dispatch.mjs write <account> <model> <dir>`,
    /// optionally streaming sanitized progress events from `stderr`.
    #[allow(clippy::too_many_arguments)]
    pub fn run_writer_with_progress(
        &self,
        account: &str,
        model: &str,
        workspace_dir: &Path,
        prompt: &str,
        timeout_ms: u64,
        cancel: &AtomicBool,
        progress: Option<CliProgressCallback>,
    ) -> Result<CliDriverRunResult, PoolError> {
        validate_account_name(account)?;
        validate_cli_model(model)?;
        validate_cli_prompt(prompt, true)?;
        let script = self
            .script_path
            .as_deref()
            .ok_or_else(|| PoolError::CliDriver("dispatch.mjs not found".into()))?;
        let clean_dir = dos_git_path(workspace_dir)?;
        let args = ["write", account, model, clean_dir.as_str()];
        let t0 = Instant::now();
        let (doc, exit_code) = spawn_dispatch_json(
            &self.node_exe,
            script,
            &args,
            Some(prompt),
            timeout_ms,
            cancel,
            progress,
        )?;
        Ok(parse_run_result(
            account,
            model,
            &doc,
            exit_code,
            t0.elapsed().as_millis() as u64,
        ))
    }
}

/// Locate the external CLI adapter script solely from explicit config (`cli_dispatch_script`)
/// or `AXON_CLI_DISPATCH_SCRIPT`. Never auto-discovers private home directories.
pub fn resolve_dispatch_script(configured: Option<&str>) -> Option<PathBuf> {
    let env_val = env::var("AXON_CLI_DISPATCH_SCRIPT").ok();
    resolve_dispatch_script_from(configured, env_val.as_deref())
}

fn resolve_dispatch_script_from(
    configured: Option<&str>,
    env_override: Option<&str>,
) -> Option<PathBuf> {
    for candidate in [configured, env_override] {
        if let Some(raw) = candidate.map(str::trim).filter(|s| !s.is_empty()) {
            let p = PathBuf::from(raw);
            if p.is_file() {
                return Some(p);
            }
            // Explicit config takes precedence; don't fall through to env if it was set.
            if candidate == configured {
                return None;
            }
        }
    }
    None
}

/// Locate the Node.js runtime executable.
pub fn resolve_node_exe() -> PathBuf {
    if let Some(val) = env::var_os("AXON_NODE_EXE").filter(|v| !v.is_empty()) {
        let p = PathBuf::from(val);
        if p.is_file() {
            return p;
        }
    }
    #[cfg(windows)]
    {
        let standard = PathBuf::from(r"C:\Program Files\nodejs\node.exe");
        if standard.is_file() {
            return standard;
        }
    }
    PathBuf::from("node")
}

/// Return true if a sanitized error code requires human account intervention.
pub fn is_blocked_human_error(code: &str) -> bool {
    matches!(
        code.trim().to_ascii_uppercase().as_str(),
        "AUTH_REQUIRED" | "VERIFY_ACCOUNT" | "KEYRING" | "ACCESS_DENIED"
    )
}

/// Validate a CLI account identifier.
fn validate_account_name(account: &str) -> Result<(), PoolError> {
    let trimmed = account.trim();
    if trimmed.is_empty()
        || trimmed != account
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(PoolError::InvalidRequest("invalid cli account name".into()));
    }
    Ok(())
}

/// Validate a CLI model identifier matching `protocol.mjs`.
pub fn validate_cli_model(model: &str) -> Result<(), PoolError> {
    let lower = model.to_ascii_lowercase();
    if lower.contains("orchestrator") {
        return Err(PoolError::InvalidRequest(
            "orchestrator models are forbidden on CLI pool".into(),
        ));
    }
    if lower == "auto" {
        return Ok(());
    }
    let Some((prefix, rest)) = lower.split_once('-') else {
        return Err(PoolError::InvalidRequest("invalid CLI model format".into()));
    };
    if !matches!(prefix, "gemini" | "claude" | "gpt") {
        return Err(PoolError::InvalidRequest(
            "unsupported CLI model prefix".into(),
        ));
    }
    let mut bytes = rest.bytes();
    let Some(first) = bytes.next() else {
        return Err(PoolError::InvalidRequest("invalid CLI model suffix".into()));
    };
    if !first.is_ascii_alphanumeric()
        || !(2..=71).contains(&rest.len())
        || !bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
    {
        return Err(PoolError::InvalidRequest("invalid CLI model suffix".into()));
    }
    Ok(())
}

/// Validate a prompt before passing it to `dispatch.mjs`, mirroring `protocol.mjs`.
pub fn validate_cli_prompt(prompt: &str, is_writer: bool) -> Result<(), PoolError> {
    if prompt.trim().is_empty() {
        return Err(PoolError::InvalidRequest("prompt must not be empty".into()));
    }
    let max_bytes = if is_writer {
        MAX_WRITER_PROMPT_BYTES
    } else {
        MAX_READONLY_PROMPT_BYTES
    };
    if prompt.len() > max_bytes {
        return Err(PoolError::InvalidRequest(format!(
            "prompt exceeds {max_bytes} UTF-8 bytes"
        )));
    }
    if prompt.trim_start().starts_with('/') {
        return Err(PoolError::InvalidRequest(
            "prompt must not start with a slash command".into(),
        ));
    }
    for b in prompt.bytes() {
        if b == b'\r' || b == b'\t' || b == b'\n' {
            continue;
        }
        if b <= 0x08 || (0x0b..=0x1f).contains(&b) {
            return Err(PoolError::InvalidRequest(
                "prompt contains disallowed control characters".into(),
            ));
        }
    }
    if !axon_security::l0_redact::scan_outbound_text(
        prompt,
        axon_security::l0_redact::OutboundSecretPolicy::Block,
    )
    .is_clean()
        || contains_secret_pattern(prompt)
    {
        return Err(PoolError::InvalidRequest(
            "prompt rejected by CLI secret/token safety guard".into(),
        ));
    }
    Ok(())
}

fn contains_secret_pattern(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    let bytes = lower.as_bytes();

    if lower.contains("accounts.google.com/") {
        return true;
    }
    // -----BEGIN [^\n]*PRIVATE KEY
    let mut search = lower.as_str();
    while let Some(idx) = search.find("-----begin ") {
        let tail = &search[idx + "-----begin ".len()..];
        let line = tail.split('\n').next().unwrap_or(tail);
        if line.contains("private key") {
            return true;
        }
        search = tail;
    }
    // \bBearer\s+\S+
    if has_word_token_value(bytes, b"bearer") {
        return true;
    }
    // \b(?:access_token|refresh_token|client_secret|api[_-]?key|password)\s*[:=]
    for key in [
        "access_token",
        "refresh_token",
        "client_secret",
        "api_key",
        "api-key",
        "apikey",
        "password",
    ] {
        if has_word_key_assign(bytes, key.as_bytes()) {
            return true;
        }
    }
    // \b4\/0[A-Za-z0-9_-]{20,}
    if has_prefixed_token(text.as_bytes(), b"4/0", 20) {
        return true;
    }
    // \bAIza[\w-]{30,}
    if has_prefixed_token(text.as_bytes(), b"AIza", 30) {
        return true;
    }
    // [?&](?:code|token|state)=
    for q in [
        "?code=", "&code=", "?token=", "&token=", "?state=", "&state=",
    ] {
        if lower.contains(q) {
            return true;
        }
    }
    false
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn has_word_token_value(bytes: &[u8], word: &[u8]) -> bool {
    let mut i = 0;
    while i + word.len() < bytes.len() {
        if bytes[i..].starts_with(word) {
            let left_ok = i == 0 || !is_word_byte(bytes[i - 1]);
            let mut j = i + word.len();
            if left_ok && j < bytes.len() && bytes[j].is_ascii_whitespace() {
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j < bytes.len() && !bytes[j].is_ascii_whitespace() {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

fn has_word_key_assign(bytes: &[u8], key: &[u8]) -> bool {
    let mut i = 0;
    while i + key.len() < bytes.len() {
        if bytes[i..].starts_with(key) {
            let left_ok = i == 0 || !is_word_byte(bytes[i - 1]);
            let mut j = i + key.len();
            if left_ok {
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j < bytes.len() && matches!(bytes[j], b':' | b'=') {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

fn has_prefixed_token(bytes: &[u8], prefix: &[u8], min_tail: usize) -> bool {
    let mut i = 0;
    while i + prefix.len() + min_tail <= bytes.len() {
        if bytes[i..].starts_with(prefix) {
            let left_ok = i == 0 || !is_word_byte(bytes[i - 1]);
            if left_ok {
                let tail = &bytes[i + prefix.len()..];
                let mut count = 0usize;
                for &b in tail {
                    if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-') {
                        count += 1;
                    } else {
                        break;
                    }
                }
                if count >= min_tail {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

/// Select a model respecting `conserve` (`-low` preference) and available live models.
pub fn pick_effective_cli_model(
    preferred: &str,
    live_models: &[String],
    budget_state: CliBudgetState,
    is_writer: bool,
) -> String {
    let usable: Vec<&str> = live_models
        .iter()
        .map(String::as_str)
        .filter(|m| !m.to_ascii_lowercase().contains("orchestrator"))
        .collect();
    let gemini_pool: Vec<&str> = usable
        .iter()
        .copied()
        .filter(|m| m.to_ascii_lowercase().starts_with("gemini-"))
        .collect();
    let pool = if gemini_pool.is_empty() {
        &usable
    } else {
        &gemini_pool
    };

    if budget_state == CliBudgetState::Conserve {
        if preferred.to_ascii_lowercase().ends_with("-low") {
            return preferred.to_string();
        }
        if let Some(low) = pool
            .iter()
            .find(|m| m.to_ascii_lowercase().ends_with("-low"))
        {
            return (*low).to_string();
        }
        return DEFAULT_CLI_MODEL.to_string();
    }
    if preferred.eq_ignore_ascii_case("auto") {
        if is_writer {
            if let Some(m) = pool
                .iter()
                .find(|m| m.to_ascii_lowercase().ends_with("-medium"))
                .or_else(|| {
                    pool.iter()
                        .find(|m| m.to_ascii_lowercase().ends_with("-high"))
                })
                .or_else(|| {
                    pool.iter()
                        .find(|m| m.to_ascii_lowercase().ends_with("-low"))
                })
                .or_else(|| pool.first())
            {
                return (*m).to_string();
            }
        } else if let Some(m) = pool
            .iter()
            .find(|m| m.to_ascii_lowercase().ends_with("-low"))
            .or_else(|| {
                pool.iter()
                    .find(|m| m.to_ascii_lowercase().ends_with("-medium"))
            })
            .or_else(|| pool.first())
        {
            return (*m).to_string();
        }
        return DEFAULT_CLI_MODEL.to_string();
    }
    preferred.to_string()
}

fn assess_quota(
    remaining: &BTreeMap<String, f64>,
    model: &str,
    error: Option<&str>,
) -> (CliBudgetState, Option<f64>) {
    if let Some(code) = error
        && is_blocked_human_error(code)
    {
        return (
            CliBudgetState::BlockedHuman,
            min_for_model(remaining, model),
        );
    }
    let min_val = min_for_model(remaining, model);
    if let Some(code) = error {
        let upper = code.to_ascii_uppercase();
        if matches!(upper.as_str(), "QUOTA_RESERVE" | "QUOTA_EMPTY") {
            return (CliBudgetState::Hold, min_val);
        }
    }
    let Some(min_f) = min_val else {
        return (
            if error.is_some() {
                CliBudgetState::Unavailable
            } else {
                CliBudgetState::Unknown
            },
            None,
        );
    };
    if min_f <= CLI_RESERVE_THRESHOLD {
        (CliBudgetState::Hold, Some(min_f))
    } else if min_f <= CLI_CONSERVE_THRESHOLD {
        (CliBudgetState::Conserve, Some(min_f))
    } else {
        (CliBudgetState::Normal, Some(min_f))
    }
}

fn min_for_model(remaining: &BTreeMap<String, f64>, model: &str) -> Option<f64> {
    let lower = model.to_ascii_lowercase();
    let is_3p = lower.starts_with("claude-") || lower.starts_with("gpt-");
    let primary = if is_3p {
        ["3p-weekly", "3p-5h"]
    } else {
        ["gemini-weekly", "gemini-5h"]
    };
    if let (Some(&a), Some(&b)) = (remaining.get(primary[0]), remaining.get(primary[1]))
        && is_unit_fraction(a)
        && is_unit_fraction(b)
    {
        return Some(a.min(b));
    }
    if is_3p
        && let (Some(&a), Some(&b)) = (remaining.get("gemini-weekly"), remaining.get("gemini-5h"))
        && is_unit_fraction(a)
        && is_unit_fraction(b)
    {
        return Some(a.min(b));
    }
    None
}

fn is_unit_fraction(v: f64) -> bool {
    v.is_finite() && (0.0..=1.0).contains(&v)
}

fn extract_remaining(val: Option<&Value>) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    if let Some(obj) = val.and_then(Value::as_object) {
        for (k, v) in obj {
            if let Some(f) = v.as_f64()
                && is_unit_fraction(f)
            {
                out.insert(k.clone(), f);
            }
        }
    }
    out
}

fn extract_reset_at(val: Option<&Value>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    if let Some(obj) = val.and_then(Value::as_object) {
        for (k, v) in obj {
            if let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                out.insert(k.clone(), s.to_string());
            }
        }
    }
    out
}

fn parse_account_probe(doc: &Value) -> Option<CliAccountProbe> {
    let account = doc
        .get("account")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let ok = doc.get("ok").and_then(Value::as_bool).unwrap_or(false);
    let signed_in = doc.get("signedIn").and_then(Value::as_bool).unwrap_or(ok);
    let error = doc
        .get("error")
        .and_then(Value::as_str)
        .map(sanitize_error_token);
    let stage = doc
        .get("stage")
        .and_then(Value::as_str)
        .map(sanitize_error_token);
    let remaining = extract_remaining(doc.get("remaining"));
    let reset_at = extract_reset_at(doc.get("resetAt"));
    let models = doc
        .get("models")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let model_hint = doc
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or(DEFAULT_CLI_MODEL);
    let (mut budget_state, min_remaining) = assess_quota(&remaining, model_hint, error.as_deref());
    if !ok && budget_state == CliBudgetState::Normal && error.is_some() {
        budget_state = CliBudgetState::Unavailable;
    }
    // Check explicit budget.state from dispatch.mjs when present and no overriding error.
    if let Some(state_str) = doc
        .get("budget")
        .and_then(|b| b.get("state"))
        .and_then(Value::as_str)
        && !matches!(
            budget_state,
            CliBudgetState::BlockedHuman | CliBudgetState::Hold
        )
    {
        match state_str {
            "hold" => budget_state = CliBudgetState::Hold,
            "conserve" => budget_state = CliBudgetState::Conserve,
            "normal" if ok => budget_state = CliBudgetState::Normal,
            _ => {}
        }
    }
    Some(CliAccountProbe {
        account,
        ok,
        signed_in,
        budget_state,
        min_remaining,
        remaining,
        reset_at,
        models,
        error,
        stage,
    })
}

fn parse_run_result(
    account: &str,
    requested_model: &str,
    doc: &Value,
    exit_code: Option<i32>,
    wall_elapsed_ms: u64,
) -> CliDriverRunResult {
    let ok = doc.get("ok").and_then(Value::as_bool).unwrap_or(false);
    let submitted = doc
        .get("submitted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let model = doc
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(requested_model)
        .to_string();
    let text = doc
        .get("response")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let truncated = doc
        .get("truncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let tool_calls = doc.get("toolCalls").and_then(Value::as_u64).unwrap_or(0);
    let elapsed_ms = doc
        .get("elapsedMs")
        .and_then(Value::as_u64)
        .unwrap_or(wall_elapsed_ms);
    let remaining = extract_remaining(doc.get("remaining"));
    let error = doc
        .get("error")
        .and_then(Value::as_str)
        .map(sanitize_error_token)
        .or_else(|| {
            if !ok {
                Some(format!("CLI_EXIT_{}", exit_code.unwrap_or(-1)))
            } else {
                None
            }
        });
    let stage = doc
        .get("stage")
        .and_then(Value::as_str)
        .map(sanitize_error_token);
    let (budget_state, min_remaining) = assess_quota(&remaining, &model, error.as_deref());
    CliDriverRunResult {
        account: account.to_string(),
        model,
        ok,
        submitted,
        text,
        truncated,
        tool_calls,
        elapsed_ms,
        remaining,
        budget_state,
        min_remaining,
        error,
        stage,
    }
}

fn sanitize_error_token(raw: &str) -> String {
    let token: String = raw
        .trim()
        .chars()
        .take(64)
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        .collect();
    if token.is_empty() {
        "CLI_ERROR".into()
    } else {
        token
    }
}

/// Parse and strictly sanitize a single `stderr` progress line prefixed with `@@AXON_PROGRESS `.
pub fn parse_progress_line(line: &str) -> Option<CliProgressEvent> {
    let trimmed = line.trim_end_matches(['\r', '\n']);
    if !trimmed.starts_with(AXON_PROGRESS_PREFIX) || trimmed.len() > MAX_PROGRESS_LINE_BYTES {
        return None;
    }
    let val = serde_json::from_str::<Value>(&trimmed[AXON_PROGRESS_PREFIX.len()..]).ok()?;
    let obj = val.as_object()?;
    let stage = obj
        .get("stage")
        .and_then(Value::as_str)
        .and_then(|s| sanitize_progress_token(s, 32, false));
    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| validate_cli_model(m).is_ok())
        .map(str::to_string);
    let tool_calls = obj.get("toolCalls").and_then(Value::as_u64);
    let tool_name = obj
        .get("toolName")
        .and_then(Value::as_str)
        .and_then(|s| sanitize_progress_token(s, 48, true));
    let step_state = obj
        .get("stepState")
        .and_then(Value::as_str)
        .and_then(|s| sanitize_progress_token(s, 24, false));
    let bytes = obj.get("bytes").and_then(Value::as_u64);
    let ts_ms = obj.get("tsMs").and_then(Value::as_u64);
    Some(CliProgressEvent {
        stage,
        model,
        tool_calls,
        tool_name,
        step_state,
        bytes,
        ts_ms,
    })
}

fn sanitize_progress_token(raw: &str, max_len: usize, allow_dot_colon: bool) -> Option<String> {
    let token: String = raw
        .trim()
        .chars()
        .filter(|c| {
            c.is_ascii_alphanumeric()
                || matches!(c, '_' | '-')
                || (allow_dot_colon && matches!(c, '.' | ':'))
        })
        .take(max_len)
        .collect();
    if token.is_empty() { None } else { Some(token) }
}

fn kill_child_process(child: &mut std::process::Child) {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        let _ = Command::new("taskkill")
            .args(["/PID", &child.id().to_string(), "/T", "/F"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status();
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn spawn_dispatch_json(
    node_exe: &Path,
    script_path: &Path,
    args: &[&str],
    stdin_prompt: Option<&str>,
    timeout_ms: u64,
    cancel: &AtomicBool,
    progress: Option<CliProgressCallback>,
) -> Result<(Value, Option<i32>), PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    let mut cmd = Command::new(node_exe);
    cmd.arg(script_path)
        .args(args)
        .stdin(if stdin_prompt.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear();
    for key in SAFE_ENV_VARS {
        if let Some(val) = env::var_os(key) {
            cmd.env(key, val);
        }
    }
    for key in ["HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY"] {
        if let Ok(val) = env::var(key)
            && !val.contains('@')
        {
            cmd.env(key, val);
        }
    }
    // Mark spawned CLI workers so host PreToolUse/Stop hooks never self-block.
    cmd.env("AXON_WORKER", "1")
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env("AXON_CLI_TIMEOUT_MS", timeout_ms.to_string());
    if progress.is_some() {
        cmd.env(AXON_PROGRESS_ENV, "1");
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| PoolError::CliDriver(format!("failed to spawn node dispatch.mjs: {e}")))?;

    if let Some(prompt) = stdin_prompt {
        let payload = serde_json::to_vec(prompt)?;
        if let Some(mut stdin) = child.stdin.take() {
            let write_res = stdin.write_all(&payload).and_then(|()| stdin.flush());
            drop(stdin);
            if let Err(e) = write_res {
                kill_child_process(&mut child);
                return Err(PoolError::CliDriver(format!(
                    "failed writing prompt to dispatch.mjs stdin: {e}"
                )));
            }
        }
    }

    let stdout_handle = child.stdout.take().map(spawn_bounded_reader);
    let stderr_handle = child
        .stderr
        .take()
        .map(|r| spawn_stderr_progress_reader(r, progress));
    let deadline = Instant::now() + Duration::from_millis(timeout_ms.max(100));

    let status = loop {
        if cancel.load(Ordering::Acquire) {
            kill_child_process(&mut child);
            return Err(PoolError::Cancelled);
        }
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => {
                if Instant::now() >= deadline {
                    kill_child_process(&mut child);
                    return Err(PoolError::Timeout);
                }
                thread::sleep(POLL_INTERVAL);
            }
            Err(e) => {
                kill_child_process(&mut child);
                return Err(PoolError::CliDriver(format!("wait failed: {e}")));
            }
        }
    };

    let stdout_bytes = stdout_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    let _stderr_bytes = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();

    let stdout_str = String::from_utf8_lossy(&stdout_bytes);
    // Always scan from the bottom for a JSON object even when exit code != 0 (e.g. `report` with partial failure).
    for line in stdout_str.lines().rev() {
        let trimmed = line.trim();
        if trimmed.starts_with('{')
            && let Ok(val) = serde_json::from_str::<Value>(trimmed)
            && val.is_object()
        {
            return Ok((val, status.code()));
        }
    }
    Err(PoolError::CliDriver(format!(
        "dispatch.mjs emitted no valid JSON object (exit={:?})",
        status.code()
    )))
}

fn spawn_bounded_reader<R: Read + Send + 'static>(mut reader: R) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut out = Vec::new();
        let mut buf = [0u8; 8192];
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let remaining = MAX_CHILD_STREAM_BYTES.saturating_sub(out.len());
                    if remaining > 0 {
                        out.extend_from_slice(&buf[..n.min(remaining)]);
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        out
    })
}

fn spawn_stderr_progress_reader<R: Read + Send + 'static>(
    mut reader: R,
    progress: Option<CliProgressCallback>,
) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut out = Vec::new();
        let mut buf = [0u8; 8192];
        let mut line_buf = Vec::new();
        let mut discard_line = false;
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let chunk = &buf[..n];
                    let remaining = MAX_CHILD_STREAM_BYTES.saturating_sub(out.len());
                    if remaining > 0 {
                        out.extend_from_slice(&chunk[..n.min(remaining)]);
                    }
                    if let Some(cb) = progress.as_ref() {
                        for &b in chunk {
                            if b == b'\n' {
                                if !discard_line && !line_buf.is_empty() {
                                    let line = String::from_utf8_lossy(&line_buf);
                                    if let Some(ev) = parse_progress_line(&line) {
                                        cb(ev);
                                    }
                                }
                                line_buf.clear();
                                discard_line = false;
                            } else if !discard_line {
                                if line_buf.len() < MAX_PROGRESS_LINE_SCRATCH_BYTES {
                                    line_buf.push(b);
                                } else {
                                    line_buf.clear();
                                    discard_line = true;
                                }
                            }
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        if let Some(cb) = progress.as_ref()
            && !discard_line
            && !line_buf.is_empty()
        {
            let line = String::from_utf8_lossy(&line_buf);
            if let Some(ev) = parse_progress_line(&line) {
                cb(ev);
            }
        }
        out
    })
}

/// Convert a canonical path to DOS/UNC syntax on Windows for Git and WSL `winPathToWsl`.
pub fn dos_git_path(path: &Path) -> Result<String, PoolError> {
    axon_store::worktree_git::dos_git_path(path).map_err(PoolError::Worktree)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompt_and_model_guards_match_protocol() {
        assert!(validate_cli_prompt("Summarize crates/axon-pool.", false).is_ok());
        assert!(validate_cli_prompt("", false).is_err());
        assert!(validate_cli_prompt("   \n\t ", false).is_err());
        assert!(validate_cli_prompt(" /help", false).is_err());
        assert!(validate_cli_prompt("hi\x07there", false).is_err());
        assert!(validate_cli_prompt(&"a".repeat(CLI_READONLY_MAX_PROMPT_BYTES), false).is_ok());
        assert!(
            validate_cli_prompt(&"a".repeat(CLI_READONLY_MAX_PROMPT_BYTES + 1), false).is_err()
        );
        assert!(validate_cli_prompt(&"a".repeat(CLI_WRITER_MAX_PROMPT_BYTES), true).is_ok());
        assert!(validate_cli_prompt(&"a".repeat(CLI_WRITER_MAX_PROMPT_BYTES + 1), true).is_err());

        // Construct secret-like test fixtures dynamically to stay clean of static secret scanners.
        let bearer = format!("{} abc123", "Bearer");
        let priv_key = format!("-----BEGIN RSA {}-----", "PRIVATE KEY");
        let api_assign = format!("{}_KEY = xyz", "api");
        let g_key = format!("{}{}", "AIza", "0123456789abcdefghij0123456789ab");
        let oauth_code = format!("{}{}", "4/0", "abcdefghijklmnopqrstuv");
        for bad in [
            bearer,
            priv_key,
            api_assign,
            g_key,
            oauth_code,
            "https://accounts.google.com/o/oauth2/auth".to_string(),
            "https://example.com/cb?code=123".to_string(),
        ] {
            assert!(
                validate_cli_prompt(&bad, false).is_err(),
                "expected rejection for guarded pattern"
            );
        }

        assert!(validate_cli_model("auto").is_ok());
        assert!(validate_cli_model("gemini-4-neon-low").is_ok());
        assert!(validate_cli_model("claude-sonnet-4").is_ok());
        assert!(validate_cli_model("gpt-4o-mini").is_ok());
        assert!(validate_cli_model("orchestrator-neon").is_err());
        assert!(validate_cli_model("gemini-orchestrator-low").is_err());
        assert!(validate_cli_model("unknown-model-1").is_err());
        assert!(validate_cli_model("gemini-").is_err());
    }

    #[test]
    fn quota_assessment_and_model_selection() {
        let mut r = BTreeMap::new();
        r.insert("gemini-5h".to_string(), 0.80);
        r.insert("gemini-weekly".to_string(), 0.20);
        let (st, min_v) = assess_quota(&r, "gemini-4-neon-medium", None);
        assert_eq!(st, CliBudgetState::Conserve);
        assert_eq!(min_v, Some(0.20));

        let picked = pick_effective_cli_model(
            "gemini-4-neon-medium",
            &["gemini-4-neon-high".into(), "gemini-4-neon-low".into()],
            st,
            true,
        );
        assert_eq!(picked, "gemini-4-neon-low");

        r.insert("gemini-5h".to_string(), 0.08);
        let (st2, _) = assess_quota(&r, "gemini-4-neon-low", None);
        assert_eq!(st2, CliBudgetState::Hold);

        let (st3, _) = assess_quota(&BTreeMap::new(), "gemini-4-neon-low", Some("AUTH_REQUIRED"));
        assert_eq!(st3, CliBudgetState::BlockedHuman);
    }

    #[test]
    fn resolve_dispatch_script_requires_explicit_path() {
        let tmp = tempfile::TempDir::new().unwrap();
        let script = tmp.path().join("adapter.mjs");
        std::fs::write(&script, "// mock\n").unwrap();
        let script_str = script.to_string_lossy().into_owned();

        // No config and no env -> None (never auto-discovers private home directories).
        assert_eq!(resolve_dispatch_script_from(None, None), None);
        assert_eq!(resolve_dispatch_script_from(Some("   "), Some("")), None);
        if env::var_os("AXON_CLI_DISPATCH_SCRIPT").is_none() {
            assert_eq!(resolve_dispatch_script(None), None);
        }

        // Explicit config resolves valid file and stops fallback if missing.
        assert_eq!(
            resolve_dispatch_script_from(Some(&script_str), None),
            Some(script.clone())
        );
        let missing = tmp
            .path()
            .join("missing.mjs")
            .to_string_lossy()
            .into_owned();
        assert_eq!(
            resolve_dispatch_script_from(Some(&missing), Some(&script_str)),
            None
        );

        // Env override resolves when config is absent.
        assert_eq!(
            resolve_dispatch_script_from(None, Some(&script_str)),
            Some(script)
        );
    }

    #[test]
    fn spawn_dispatch_json_injects_axon_worker_and_strips_ambient_env() {
        let tmp = tempfile::TempDir::new().unwrap();
        let script = tmp.path().join("echo_env.mjs");
        std::fs::write(
            &script,
            "process.stdout.write(JSON.stringify({ ok: true, worker: process.env.AXON_WORKER || '', leaked: process.env.AXON_TEST_SECRET_LEAK || process.env.CARGO_PKG_NAME || '' }) + '\\n');\n",
        )
        .unwrap();

        let (doc, code) = spawn_dispatch_json(
            &resolve_node_exe(),
            &script,
            &[],
            None,
            10_000,
            &AtomicBool::new(false),
            None,
        )
        .unwrap();

        assert_eq!(code, Some(0));
        assert_eq!(doc["ok"], true);
        assert_eq!(doc["worker"], "1");
        assert_eq!(doc["leaked"], "");
    }

    #[test]
    fn parse_progress_line_valid_and_sanitizes_fields() {
        let valid = r#"@@AXON_PROGRESS {"stage":"tool_exec","model":"gemini-4-neon-low","toolCalls":3,"toolName":"mcp:fs.read_file","stepState":"running","bytes":512,"tsMs":1700000000123,"prompt":"secret","args":{"k":"v"},"response":"hidden"}"#;
        let ev = parse_progress_line(&format!("{valid}\r\n")).expect("valid progress line");
        assert_eq!(
            ev,
            CliProgressEvent {
                stage: Some("tool_exec".into()),
                model: Some("gemini-4-neon-low".into()),
                tool_calls: Some(3),
                tool_name: Some("mcp:fs.read_file".into()),
                step_state: Some("running".into()),
                bytes: Some(512),
                ts_ms: Some(1_700_000_000_123),
            }
        );

        let dirty = format!(
            r#"@@AXON_PROGRESS {{"stage":"bad!@#{}","model":"orchestrator-neon","toolName":"a b/{}","stepState":"ok$%^&{}","toolCalls":-1}}"#,
            "s".repeat(40),
            "t".repeat(60),
            "x".repeat(30),
        );
        let sanitized = parse_progress_line(&dirty).expect("sanitized progress line");
        assert_eq!(sanitized.stage.as_deref().map(str::len), Some(32));
        assert!(sanitized.stage.as_deref().unwrap().starts_with("bads"));
        assert_eq!(sanitized.model, None);
        assert_eq!(sanitized.tool_name.as_deref().map(str::len), Some(48));
        assert!(sanitized.tool_name.as_deref().unwrap().starts_with("abt"));
        assert_eq!(sanitized.step_state.as_deref().map(str::len), Some(24));
        assert!(sanitized.step_state.as_deref().unwrap().starts_with("okx"));
        assert_eq!(sanitized.tool_calls, None);

        // Empty-after-sanitization fields become None.
        let empty_tokens = r#"@@AXON_PROGRESS {"stage":"!!!","model":"unknown-model-1","toolName":"   ","stepState":"$$$"}"#;
        let ev_empty = parse_progress_line(empty_tokens).expect("empty sanitized tokens");
        assert_eq!(ev_empty, CliProgressEvent::default());

        // Non-progress, non-object, and overlong lines are rejected.
        assert_eq!(parse_progress_line(r#"{"stage":"init"}"#), None);
        assert_eq!(parse_progress_line("@@AXON_PROGRESS [1,2,3]"), None);
        assert_eq!(parse_progress_line("@@AXON_PROGRESS not-json"), None);
        let overlong = format!(
            r#"@@AXON_PROGRESS {{"stage":"{}"}}"#,
            "a".repeat(MAX_PROGRESS_LINE_BYTES)
        );
        assert_eq!(parse_progress_line(&overlong), None);
    }

    #[test]
    fn stderr_progress_reader_handles_split_chunks_and_eof() {
        struct ChunkedReader {
            chunks: Vec<Vec<u8>>,
            idx: usize,
        }

        impl Read for ChunkedReader {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.idx >= self.chunks.len() {
                    return Ok(0);
                }
                let src = &self.chunks[self.idx];
                let n = src.len().min(buf.len());
                buf[..n].copy_from_slice(&src[..n]);
                if n == src.len() {
                    self.idx += 1;
                } else {
                    self.chunks[self.idx] = src[n..].to_vec();
                }
                Ok(n)
            }
        }

        let overlong_noise = format!("{}\n", "z".repeat(MAX_PROGRESS_LINE_SCRATCH_BYTES + 128));
        let chunks = vec![
            b"plain stderr noise\n@@AXON_PRO".to_vec(),
            b"GRESS {\"stage\":\"spawn\",\"model\":\"gemini-4-neon-low\",\"tsMs\":10}\r\n".to_vec(),
            overlong_noise.into_bytes(),
            b"@@AXON_PROGRESS {\"stage\":\"tool\",\"toolCalls\":2,\"toolName\":\"fs.read\"}\n"
                .to_vec(),
            b"@@AXON_PROGRESS {\"stage\":\"done\",\"stepState\":\"ok\",\"bytes\":42}".to_vec(),
        ];
        let expected_len: usize = chunks.iter().map(Vec::len).sum();

        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = Arc::clone(&events);
        let cb: CliProgressCallback = Arc::new(move |ev| {
            sink.lock().unwrap().push(ev);
        });

        let handle = spawn_stderr_progress_reader(ChunkedReader { chunks, idx: 0 }, Some(cb));
        let raw = handle.join().unwrap();
        assert_eq!(raw.len(), expected_len);

        let collected = events.lock().unwrap().clone();
        assert_eq!(
            collected,
            vec![
                CliProgressEvent {
                    stage: Some("spawn".into()),
                    model: Some("gemini-4-neon-low".into()),
                    ts_ms: Some(10),
                    ..Default::default()
                },
                CliProgressEvent {
                    stage: Some("tool".into()),
                    tool_calls: Some(2),
                    tool_name: Some("fs.read".into()),
                    ..Default::default()
                },
                CliProgressEvent {
                    stage: Some("done".into()),
                    step_state: Some("ok".into()),
                    bytes: Some(42),
                    ..Default::default()
                },
            ]
        );
    }
}
