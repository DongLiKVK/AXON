//! Managed general-purpose Windows workspace execution inside LPAC + AppContainer + Job Object.
//!
//! Unlike [`crate::Sandbox`] (which mirrors snapshots for Cargo/Node tests), this module executes
//! commands against an existing validated `workspace_root` with:
//! 1. Ephemeral LPAC SID granted RW only on `workspace_root` + isolated scratch dir (revoked &
//!    verified absent on exit, restoring any original mandatory integrity label).
//! 2. Zero network capabilities under [`WorkspaceExecProfile::Strict`].
//! 3. Atomic Job Object (`KILL_ON_JOB_CLOSE`, `ActiveProcessLimit`, `JobMemoryLimit`, hard CPU cap).
//! 4. Minimal UTF-16 environment block with zero host credential inheritance.

use std::collections::BTreeMap;
use std::env;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::Read;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::Limits;
use crate::probe::{SandboxCleanupState, probe_native_sandbox_cached, probe_native_sandbox_fresh};
use crate::windows::{self, DEFAULT_ACL_PRECHECK_MAX_ENTRIES, SavedIntegrityLabel};

const DEFAULT_TIMEOUT_MS: u64 = 15_000;
const MIN_TIMEOUT_MS: u64 = 100;
const MAX_TIMEOUT_MS: u64 = 120_000;
const DEFAULT_MAX_OUTPUT_BYTES: usize = 256 * 1024;
const MIN_MAX_OUTPUT_BYTES: usize = 1024;
const MAX_MAX_OUTPUT_BYTES: usize = 2 * 1024 * 1024;
const POLL_INTERVAL_MS: u64 = 10;

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

fn default_max_output_bytes() -> usize {
    DEFAULT_MAX_OUTPUT_BYTES
}

/// Isolation profile for managed workspace execution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceExecProfile {
    #[default]
    Standard,
    Strict,
}

/// Kernel Job Object resource caps applied to a managed workspace command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceExecLimits {
    pub active_processes: u32,
    pub memory_mib: usize,
    pub cpu_percent: u32,
}

impl Default for WorkspaceExecLimits {
    fn default() -> Self {
        Self {
            active_processes: 32,
            memory_mib: 1024,
            cpu_percent: 50,
        }
    }
}

impl WorkspaceExecLimits {
    /// Clamps caller-requested limits to safe kernel-enforceable bounds.
    pub fn clamped(self) -> Self {
        Self {
            active_processes: self.active_processes.clamp(1, 128),
            memory_mib: self.memory_mib.clamp(64, 8192),
            cpu_percent: self.cpu_percent.clamp(1, 100),
        }
    }

    fn to_job_limits(self) -> Limits {
        let c = self.clamped();
        Limits {
            active_processes: c.active_processes,
            memory_mib: c.memory_mib,
            cpu_percent: c.cpu_percent,
        }
    }
}

/// Request specification for one LPAC + Job Object managed workspace command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceExecSpec {
    pub workspace_root: PathBuf,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub program: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub profile: WorkspaceExecProfile,
    #[serde(default)]
    pub limits: WorkspaceExecLimits,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_output_bytes")]
    pub max_output_bytes: usize,
    #[serde(default)]
    pub env_allowlist: BTreeMap<String, String>,
}

/// Structured execution receipt returned by [`execute_workspace_command`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceExecResult {
    pub ok: bool,
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub truncated: bool,
    pub timed_out: bool,
    pub cancelled: bool,
    pub killed_by_job: bool,
    pub acl_grant_ms: u64,
    pub cleanup_state: String,
    pub backend: String,
    pub limits_applied: WorkspaceExecLimits,
    pub duration_ms: u64,
}

/// Serializable probe payload shared by `axon sandbox-probe --json` and `GET /api/sandbox/probe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceProbeJson {
    pub ok: bool,
    pub kernel_enforced: bool,
    pub backend: String,
    pub host_os: String,
    pub cleanup_state: String,
    pub probe_duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub cached: bool,
    pub limits_default: WorkspaceExecLimits,
}

/// Errors produced while validating or running a managed workspace command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceExecError {
    Validation(String),
    AclLimitExceeded { max_entries: usize, message: String },
    Sandbox(String),
}

impl std::fmt::Display for WorkspaceExecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Validation(msg) => write!(f, "validation error: {msg}"),
            Self::AclLimitExceeded { message, .. } => write!(f, "validation error: {message}"),
            Self::Sandbox(msg) => write!(f, "sandbox error: {msg}"),
        }
    }
}

impl std::error::Error for WorkspaceExecError {}

impl WorkspaceExecError {
    /// Machine-readable error code exposed in HTTP/CLI JSON responses.
    pub fn error_code(&self) -> &'static str {
        match self {
            Self::Validation(_) => "validation_error",
            Self::AclLimitExceeded { .. } => "workspace_too_large_for_acl",
            Self::Sandbox(_) => "sandbox_error",
        }
    }

    /// HTTP status tuple for `axon-pool` `/api/sandbox/exec`.
    pub fn http_status(&self) -> (u16, &'static str, &'static str) {
        match self {
            Self::Validation(_) | Self::AclLimitExceeded { .. } => {
                (400, "Bad Request", "validation_error")
            }
            Self::Sandbox(_) => (500, "Internal Server Error", "sandbox_error"),
        }
    }

    /// CLI exit code for `axon sandbox-exec`.
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Validation(_) | Self::AclLimitExceeded { .. } => 2,
            Self::Sandbox(_) => 4,
        }
    }
}

fn format_cleanup_state(state: &SandboxCleanupState) -> String {
    match state {
        SandboxCleanupState::Clean => "clean".to_string(),
        SandboxCleanupState::Unknown(msg) => format!("unknown: {msg}"),
        SandboxCleanupState::Failed(msg) => format!("failed: {msg}"),
    }
}

fn probe_to_json(report: crate::probe::SandboxProbeReport) -> WorkspaceProbeJson {
    let cleanup_clean = matches!(report.cleanup_state, SandboxCleanupState::Clean);
    let kernel_enforced = report.ok && cleanup_clean;
    WorkspaceProbeJson {
        ok: kernel_enforced,
        kernel_enforced,
        backend: "axon_lpac_job".to_string(),
        host_os: "windows".to_string(),
        cleanup_state: format_cleanup_state(&report.cleanup_state),
        probe_duration_ms: report.probe_duration_ms,
        reason: report.reason,
        cached: report.cached,
        limits_default: WorkspaceExecLimits::default(),
    }
}

/// Fresh native LPAC + Job Object probe serialized for CLI / HTTP callers.
pub fn workspace_probe_fresh() -> WorkspaceProbeJson {
    probe_to_json(probe_native_sandbox_fresh())
}

/// Cached native LPAC + Job Object probe serialized for low-latency HTTP polling.
pub fn workspace_probe_cached() -> WorkspaceProbeJson {
    probe_to_json(probe_native_sandbox_cached())
}

fn strip_extended_prefix(path: PathBuf) -> PathBuf {
    let text = path.to_string_lossy();
    if let Some(rest) = text.strip_prefix(r"\\?\")
        && rest.len() >= 2
        && rest.as_bytes()[1] == b':'
    {
        return PathBuf::from(rest);
    }
    path
}

fn is_forbidden_root(canonical: &Path) -> bool {
    // Reject bare drive roots like `C:\`.
    if canonical.parent().is_none() {
        return true;
    }
    let norm = canonical.to_string_lossy().to_ascii_lowercase();
    let trimmed = norm.trim_end_matches('\\');
    if trimmed == r"c:\users" || trimmed == r"c:\windows" || trimmed == r"c:\program files" {
        return true;
    }
    for env_key in [
        "SYSTEMROOT",
        "WINDIR",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "PROGRAMFILES",
        "PROGRAMFILES(X86)",
    ] {
        if let Some(val) = env::var_os(env_key) {
            let env_norm = strip_extended_prefix(
                fs::canonicalize(&val).unwrap_or_else(|_| PathBuf::from(&val)),
            )
            .to_string_lossy()
            .to_ascii_lowercase();
            let env_trimmed = env_norm.trim_end_matches('\\');
            if !env_trimmed.is_empty() && trimmed == env_trimmed {
                return true;
            }
        }
    }
    false
}

fn reject_escaping_reparse_points(
    root: &Path,
    max_entries: usize,
) -> Result<(), WorkspaceExecError> {
    let mut stack = vec![root.to_path_buf()];
    let mut count = 0usize;
    while let Some(dir) = stack.pop() {
        let entries = fs::read_dir(&dir)
            .map_err(|e| WorkspaceExecError::Validation(format!("read workspace dir: {e}")))?;
        for entry in entries {
            let entry = entry
                .map_err(|e| WorkspaceExecError::Validation(format!("read dir entry: {e}")))?;
            count = count.saturating_add(1);
            if count > max_entries {
                return Err(WorkspaceExecError::AclLimitExceeded {
                    max_entries,
                    message: format!(
                        "workspace exceeds {max_entries} entries; refuse broad ACL grant (narrow workspace_root or move heavy build caches like target/ or node_modules/ out)"
                    ),
                });
            }
            let path = entry.path();
            let md = fs::symlink_metadata(&path)
                .map_err(|e| WorkspaceExecError::Validation(format!("stat entry: {e}")))?;
            if md.file_attributes() & 0x400 != 0 {
                // Reject any reparse point/junction escaping outside workspace_root before
                // SetNamedSecurityInfoW propagates ACLs.
                let target = fs::canonicalize(&path).map(strip_extended_prefix);
                let escapes = match target {
                    Ok(resolved) => !resolved.starts_with(root),
                    Err(_) => true,
                };
                if escapes {
                    return Err(WorkspaceExecError::Validation(
                        "workspace contains reparse point/junction escaping workspace root; refusing ACL grant"
                            .to_string(),
                    ));
                }
                continue;
            }
            if md.is_dir() {
                stack.push(path);
            }
        }
    }
    Ok(())
}

/// Validates and canonicalizes `workspace_root` prior to temporary LPAC ACL grant.
pub fn validate_workspace_root(raw: &Path) -> Result<PathBuf, WorkspaceExecError> {
    validate_workspace_root_with_limit(raw, DEFAULT_ACL_PRECHECK_MAX_ENTRIES)
}

pub(crate) fn validate_workspace_root_with_limit(
    raw: &Path,
    max_entries: usize,
) -> Result<PathBuf, WorkspaceExecError> {
    let text = raw.to_string_lossy();
    if text.trim().is_empty() || text.contains('\0') {
        return Err(WorkspaceExecError::Validation(
            "workspace_root is empty or contains NUL".to_string(),
        ));
    }
    if text.starts_with(r"\\") && !text.starts_with(r"\\?\") {
        return Err(WorkspaceExecError::Validation(
            "UNC workspace paths are forbidden".to_string(),
        ));
    }
    if text.starts_with(r"\\.\") || text.starts_with("//./") || text.starts_with("//?/") {
        return Err(WorkspaceExecError::Validation(
            "device namespace workspace paths are forbidden".to_string(),
        ));
    }
    let meta = fs::symlink_metadata(raw)
        .map_err(|e| WorkspaceExecError::Validation(format!("workspace_root invalid: {e}")))?;
    if !meta.is_dir() {
        return Err(WorkspaceExecError::Validation(
            "workspace_root must be an existing directory".to_string(),
        ));
    }
    if meta.file_attributes() & 0x400 != 0 {
        return Err(WorkspaceExecError::Validation(
            "workspace_root must not be a symlink or NTFS junction".to_string(),
        ));
    }
    let canonical = strip_extended_prefix(
        fs::canonicalize(raw)
            .map_err(|e| WorkspaceExecError::Validation(format!("canonicalize workspace: {e}")))?,
    );
    if is_forbidden_root(&canonical) {
        return Err(WorkspaceExecError::Validation(
            "refusing to grant LPAC ACL on protected system or user-profile root".to_string(),
        ));
    }
    reject_escaping_reparse_points(&canonical, max_entries)?;
    Ok(canonical)
}

fn is_sensitive_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    const FORBIDDEN_PREFIXES: &[&str] = &[
        "AXON_",
        "AWS_",
        "OPENAI_",
        "ANTHROPIC_",
        "GEMINI_",
        "DEEPSEEK_",
        "GITHUB_",
        "GH_",
        "SSH_",
        "GPG_",
        "AZURE_",
        "GOOGLE_",
    ];
    const FORBIDDEN_SUFFIXES: &[&str] = &[
        "_API_KEY",
        "_TOKEN",
        "_SECRET",
        "_PASSWORD",
        "_PRIVATE_KEY",
        "_ACCESS_KEY",
        "_CREDENTIALS",
    ];
    const RESERVED_KEYS: &[&str] = &[
        "SYSTEMROOT",
        "WINDIR",
        "PATH",
        "TEMP",
        "TMP",
        "TMPDIR",
        "HOME",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "COMSPEC",
        "NODE_OPTIONS",
    ];
    RESERVED_KEYS.contains(&upper.as_str())
        || FORBIDDEN_PREFIXES.iter().any(|p| upper.starts_with(p))
        || FORBIDDEN_SUFFIXES.iter().any(|s| upper.ends_with(s))
}

fn is_regular_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|md| md.is_dir() && md.file_attributes() & 0x400 == 0)
}

fn push_regular_dir(dirs: &mut Vec<PathBuf>, candidate: PathBuf) {
    if !is_regular_dir(&candidate) {
        return;
    }
    let key = candidate.to_string_lossy().to_ascii_lowercase();
    if !dirs
        .iter()
        .any(|existing| existing.to_string_lossy().to_ascii_lowercase() == key)
    {
        dirs.push(candidate);
    }
}

fn resolve_rustup_home() -> Option<PathBuf> {
    env::var_os("RUSTUP_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("USERPROFILE").map(|u| PathBuf::from(u).join(".rustup")))
        .filter(|p| is_regular_dir(p))
}

fn resolve_active_rust_toolchain_bin(rustup_home: &Path) -> Option<PathBuf> {
    let toolchains_dir = rustup_home.join("toolchains");
    if !is_regular_dir(&toolchains_dir) {
        return None;
    }
    let has_cargo_and_rustc = |bin: &Path| {
        is_regular_dir(bin) && bin.join("cargo.exe").is_file() && bin.join("rustc.exe").is_file()
    };
    if let Ok(settings) = fs::read_to_string(rustup_home.join("settings.toml")) {
        for line in settings.lines() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("default_toolchain")
                && let Some(val) = rest.trim_start().strip_prefix('=')
            {
                let name = val.trim().trim_matches('"').trim_matches('\'');
                if !name.is_empty() && !name.contains(['/', '\\']) {
                    let bin = toolchains_dir.join(name).join("bin");
                    if has_cargo_and_rustc(&bin) {
                        return Some(bin);
                    }
                }
            }
        }
    }
    let mut entries: Vec<(String, PathBuf)> = fs::read_dir(&toolchains_dir)
        .ok()?
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            let bin = e.path().join("bin");
            has_cargo_and_rustc(&bin).then_some((name, bin))
        })
        .collect();
    entries.sort_by(|a, b| {
        let a_stable = !a.0.to_ascii_lowercase().starts_with("stable-");
        let b_stable = !b.0.to_ascii_lowercase().starts_with("stable-");
        a_stable.cmp(&b_stable).then_with(|| a.0.cmp(&b.0))
    });
    entries.into_iter().next().map(|(_, bin)| bin)
}

fn push_python_dirs(dirs: &mut Vec<PathBuf>, parent: &Path) {
    if !is_regular_dir(parent) {
        return;
    }
    let Ok(read_dir) = fs::read_dir(parent) else {
        return;
    };
    let mut py_dirs: Vec<(String, PathBuf)> = read_dir
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.to_ascii_lowercase().starts_with("python3") {
                return None;
            }
            let path = entry.path();
            (is_regular_dir(&path) && path.join("python.exe").is_file()).then_some((name, path))
        })
        .collect();
    py_dirs.sort_by(|a, b| b.0.cmp(&a.0));
    for (_, dir) in py_dirs {
        let scripts = dir.join("Scripts");
        push_regular_dir(dirs, dir);
        push_regular_dir(dirs, scripts);
    }
}

/// Returns verified, non-reparse system and local toolchain directories for LPAC `PATH`.
/// Does not modify any host ACLs; callers rely on existing OS/user-authorized LPAC RX grants.
fn safe_toolchain_path_dirs(system_root: &Path) -> Vec<PathBuf> {
    let sys32 = system_root.join("System32");
    let pwsh_dir = sys32.join("WindowsPowerShell").join("v1.0");
    let mut dirs = vec![sys32, system_root.to_path_buf(), pwsh_dir];
    for env_key in ["ProgramFiles", "ProgramFiles(x86)"] {
        let Some(base) = env::var_os(env_key) else {
            continue;
        };
        let base_path = PathBuf::from(base);
        push_regular_dir(&mut dirs, base_path.join("Git").join("cmd"));
        push_regular_dir(&mut dirs, base_path.join("nodejs"));
    }
    // Prefer the active Rust toolchain bin before `.cargo\bin` so cargo/rustc run directly
    // without needing rustup proxy writes.
    if let Some(rustup_home) = resolve_rustup_home()
        && let Some(toolchain_bin) = resolve_active_rust_toolchain_bin(&rustup_home)
    {
        push_regular_dir(&mut dirs, toolchain_bin);
    }
    if let Some(cargo_bin) = env::var_os("CARGO_HOME")
        .map(|p| PathBuf::from(p).join("bin"))
        .or_else(|| env::var_os("USERPROFILE").map(|u| PathBuf::from(u).join(".cargo").join("bin")))
    {
        push_regular_dir(&mut dirs, cargo_bin);
    }
    if let Some(local_appdata) = env::var_os("LOCALAPPDATA") {
        push_python_dirs(
            &mut dirs,
            &PathBuf::from(local_appdata).join("Programs").join("Python"),
        );
    }
    if let Some(program_files) = env::var_os("ProgramFiles") {
        push_python_dirs(&mut dirs, &PathBuf::from(program_files));
    }
    dirs
}

fn build_env_block(
    system_root: &Path,
    scratch: &Path,
    allowlist: &BTreeMap<String, String>,
) -> Result<Vec<u16>, WorkspaceExecError> {
    let sys32 = system_root.join("System32");
    let toolchain_dirs = safe_toolchain_path_dirs(system_root);
    let path_val = env::join_paths(&toolchain_dirs)
        .map_err(|e| WorkspaceExecError::Sandbox(format!("join minimal PATH: {e}")))?;

    let mut vars = BTreeMap::<String, OsString>::new();
    vars.insert("SYSTEMROOT".into(), system_root.as_os_str().to_os_string());
    vars.insert("WINDIR".into(), system_root.as_os_str().to_os_string());
    vars.insert("COMSPEC".into(), sys32.join("cmd.exe").into_os_string());
    vars.insert("PATH".into(), path_val);
    for key in [
        "TEMP",
        "TMP",
        "TMPDIR",
        "HOME",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
    ] {
        vars.insert(key.into(), scratch.as_os_str().to_os_string());
    }
    for (k, v) in allowlist {
        let key = k.trim();
        if key.is_empty() || key.contains(['=', '\0']) || v.contains('\0') {
            return Err(WorkspaceExecError::Validation(
                "invalid env_allowlist key or value".to_string(),
            ));
        }
        if is_sensitive_env_key(key) {
            continue;
        }
        vars.insert(key.to_string(), OsString::from(v));
    }
    // Keep Cargo state isolated in writable scratch so host `.cargo/config.toml` (e.g. sccache)
    // and lockfiles are never touched inside LPAC.
    if let Some(rustup_home) = resolve_rustup_home() {
        vars.insert("RUSTUP_HOME".into(), rustup_home.into_os_string());
        vars.insert("CARGO_HOME".into(), scratch.join("cargo").into_os_string());
        vars.insert("RUSTC_WRAPPER".into(), OsString::new());
        vars.insert("CARGO_BUILD_RUSTC_WRAPPER".into(), OsString::new());
    }
    // Avoid Node.js `realpathSync` calling `lstat('C:\')` inside LPAC without weakening `C:\` ACL.
    if toolchain_dirs.iter().any(|d| d.join("node.exe").is_file()) {
        vars.insert(
            "NODE_OPTIONS".into(),
            OsString::from("--preserve-symlinks --preserve-symlinks-main"),
        );
    }

    let mut block = Vec::new();
    for (k, v) in vars {
        block.extend(k.encode_utf16());
        block.push(b'=' as u16);
        block.extend(v.encode_wide());
        block.push(0);
    }
    block.push(0);
    Ok(block)
}

fn quote_windows_arg(arg: &str) -> String {
    if !arg.is_empty() && !arg.chars().any(|c| c == ' ' || c == '\t' || c == '"') {
        return arg.to_string();
    }
    let mut out = String::from("\"");
    let mut backslashes = 0usize;
    for ch in arg.chars() {
        if ch == '\\' {
            backslashes += 1;
        } else if ch == '"' {
            for _ in 0..(backslashes * 2 + 1) {
                out.push('\\');
            }
            out.push('"');
            backslashes = 0;
        } else {
            for _ in 0..backslashes {
                out.push('\\');
            }
            out.push(ch);
            backslashes = 0;
        }
    }
    for _ in 0..(backslashes * 2) {
        out.push('\\');
    }
    out.push('"');
    out
}

fn resolve_command_and_exe(
    spec: &WorkspaceExecSpec,
    system_root: &Path,
    workspace_root: &Path,
) -> Result<(PathBuf, OsString), WorkspaceExecError> {
    let sys32 = system_root.join("System32");
    match (&spec.command, &spec.program) {
        (Some(cmd), None) => {
            if cmd.trim().is_empty() || cmd.contains('\0') {
                return Err(WorkspaceExecError::Validation(
                    "command must be non-empty without NUL bytes".to_string(),
                ));
            }
            let exe = sys32.join("cmd.exe");
            let mut line = OsString::from("cmd.exe /D /C ");
            line.push(cmd);
            Ok((exe, line))
        }
        (None, Some(program)) => {
            if program.trim().is_empty() || program.contains('\0') {
                return Err(WorkspaceExecError::Validation(
                    "program must be non-empty without NUL bytes".to_string(),
                ));
            }
            let exe = resolve_program_exe(program, system_root, workspace_root)?;
            let mut line = quote_windows_arg(&exe.to_string_lossy());
            for arg in &spec.args {
                if arg.contains('\0') {
                    return Err(WorkspaceExecError::Validation(
                        "program arg contains NUL".to_string(),
                    ));
                }
                line.push(' ');
                line.push_str(&quote_windows_arg(arg));
            }
            Ok((exe, OsString::from(line)))
        }
        _ => Err(WorkspaceExecError::Validation(
            "exactly one of 'command' or 'program' must be specified".to_string(),
        )),
    }
}

fn resolve_program_exe(
    program: &str,
    system_root: &Path,
    workspace_root: &Path,
) -> Result<PathBuf, WorkspaceExecError> {
    let p = Path::new(program);
    let candidate = if p.is_absolute() {
        strip_extended_prefix(p.to_path_buf())
    } else if program.contains(['\\', '/']) {
        let joined = workspace_root.join(p);
        let canon = strip_extended_prefix(
            fs::canonicalize(&joined)
                .map_err(|e| WorkspaceExecError::Validation(format!("program not found: {e}")))?,
        );
        if !canon.starts_with(workspace_root) {
            return Err(WorkspaceExecError::Validation(
                "relative program path escapes workspace_root".to_string(),
            ));
        }
        canon
    } else {
        let with_ext = if p.extension().is_none() {
            p.with_extension("exe")
        } else {
            p.to_path_buf()
        };
        let mut found = None;
        for dir in safe_toolchain_path_dirs(system_root) {
            let cand = dir.join(&with_ext);
            if cand.is_file() {
                found = Some(cand);
                break;
            }
        }
        let in_ws = workspace_root.join(&with_ext);
        if let Some(f) = found {
            f
        } else if in_ws.is_file() {
            in_ws
        } else {
            return Err(WorkspaceExecError::Validation(format!(
                "program '{program}' not found in System32, WindowsPowerShell, configured toolchains, or workspace"
            )));
        }
    };
    if !candidate.is_file()
        || !candidate
            .extension()
            .is_some_and(|e| e.eq_ignore_ascii_case("exe"))
    {
        return Err(WorkspaceExecError::Validation(
            "program must resolve to a native .exe file".to_string(),
        ));
    }
    Ok(candidate)
}

fn read_bounded_pipe<R: Read>(reader: Option<R>, max_bytes: usize) -> (Vec<u8>, bool) {
    let Some(mut r) = reader else {
        return (Vec::new(), false);
    };
    let mut out = Vec::new();
    let mut buf = [0u8; 8 * 1024];
    let mut truncated = false;
    loop {
        match r.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if out.len() < max_bytes {
                    let take = n.min(max_bytes - out.len());
                    out.extend_from_slice(&buf[..take]);
                    if take < n {
                        truncated = true;
                    }
                } else {
                    truncated = true;
                }
            }
            Err(_) => break,
        }
    }
    (out, truncated)
}

fn finalize_sandbox_cleanup(
    acl_cleanup: SandboxCleanupState,
    id: windows::Identity,
    scratch: tempfile::TempDir,
    scratch_path: &Path,
) -> String {
    let id_cleanup = id.close_checked();
    drop(scratch);
    let scratch_cleanup = match scratch_path.try_exists() {
        Ok(false) => SandboxCleanupState::Clean,
        Ok(true) => SandboxCleanupState::Unknown("scratch temp dir survived cleanup".to_string()),
        Err(e) => SandboxCleanupState::Unknown(format!("scratch temp dir check: {e}")),
    };
    combine_cleanup_states(&[
        ("workspace_acl", acl_cleanup),
        ("lpac_profile", id_cleanup),
        ("scratch_dir", scratch_cleanup),
    ])
}

fn combine_cleanup_states(states: &[(&str, SandboxCleanupState)]) -> String {
    let mut issues = Vec::new();
    for (label, state) in states {
        match state {
            SandboxCleanupState::Clean => {}
            SandboxCleanupState::Unknown(msg) => issues.push(format!("{label}: unknown: {msg}")),
            SandboxCleanupState::Failed(msg) => issues.push(format!("{label}: failed: {msg}")),
        }
    }
    if issues.is_empty() {
        "clean".to_string()
    } else {
        issues.join("; ")
    }
}

struct ScopedWorkspaceAcl<'a> {
    id: &'a windows::Identity,
    dir: &'a Path,
    saved_label: Option<SavedIntegrityLabel>,
    granted: bool,
}

impl<'a> ScopedWorkspaceAcl<'a> {
    fn grant(id: &'a windows::Identity, dir: &'a Path) -> Result<(Self, u64), WorkspaceExecError> {
        let saved_label = id
            .capture_integrity_label(dir)
            .map_err(|e| WorkspaceExecError::Sandbox(format!("capture workspace label: {e}")))?;
        let metrics = id
            .grant(dir, true)
            .map_err(|e| WorkspaceExecError::Sandbox(format!("grant workspace LPAC ACL: {e}")))?;
        Ok((
            Self {
                id,
                dir,
                saved_label: Some(saved_label),
                granted: true,
            },
            metrics.acl_grant_ms,
        ))
    }

    fn revoke_checked(mut self) -> SandboxCleanupState {
        self.granted = false;
        self.id
            .revoke_and_verify(self.dir, self.saved_label.as_ref())
    }
}

impl Drop for ScopedWorkspaceAcl<'_> {
    fn drop(&mut self) {
        if self.granted {
            let _ = self
                .id
                .revoke_and_verify(self.dir, self.saved_label.as_ref());
            self.granted = false;
        }
    }
}

/// Executes a single command against `spec.workspace_root` inside an ephemeral Windows LPAC +
/// AppContainer + Job Object boundary and guarantees deterministic ACL & profile cleanup.
pub fn execute_workspace_command(
    spec: &WorkspaceExecSpec,
    cancel: Option<&AtomicBool>,
) -> Result<WorkspaceExecResult, WorkspaceExecError> {
    let t0 = Instant::now();
    let workspace_root = validate_workspace_root(&spec.workspace_root)?;
    let system_root = env::var_os("SystemRoot")
        .or_else(|| env::var_os("SYSTEMROOT"))
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .ok_or_else(|| WorkspaceExecError::Sandbox("missing absolute SystemRoot".to_string()))?;
    let (exe, command_line) = resolve_command_and_exe(spec, &system_root, &workspace_root)?;
    let limits_applied = spec.limits.clamped();
    let timeout_ms = spec.timeout_ms.clamp(MIN_TIMEOUT_MS, MAX_TIMEOUT_MS);
    let max_output_bytes = spec
        .max_output_bytes
        .clamp(MIN_MAX_OUTPUT_BYTES, MAX_MAX_OUTPUT_BYTES);

    let scratch = tempfile::Builder::new()
        .prefix("axon-ws-scratch-")
        .tempdir()
        .map_err(|e| WorkspaceExecError::Sandbox(format!("create scratch dir: {e}")))?;
    let scratch_path = scratch.path().to_path_buf();
    let env_block = build_env_block(&system_root, &scratch_path, &spec.env_allowlist)?;

    let id = windows::Identity::new()
        .map_err(|e| WorkspaceExecError::Sandbox(format!("create LPAC identity: {e}")))?;
    let scratch_metrics = id
        .grant(&scratch_path, true)
        .map_err(|e| WorkspaceExecError::Sandbox(format!("grant scratch ACL: {e}")))?;
    let _ = fs::create_dir_all(scratch_path.join(id.temp_subdir()));
    let (ws_acl, ws_acl_ms) = ScopedWorkspaceAcl::grant(&id, &workspace_root)?;
    let acl_grant_ms = scratch_metrics.acl_grant_ms.saturating_add(ws_acl_ms);

    let launch_res = windows::launch_with_options(
        &id,
        windows::LaunchOptions {
            limits: limits_applied.to_job_limits(),
            allow_network: spec.profile == WorkspaceExecProfile::Standard,
            exe: &exe,
            command: OsStr::new(&command_line),
            cwd: &workspace_root,
            env: &env_block,
        },
    );

    let (ok, exit_code, stdout, stderr, truncated, timed_out, cancelled, killed_by_job, run_err) =
        match launch_res {
            Ok(mut child) => {
                let (
                    out_bytes,
                    out_trunc,
                    err_bytes,
                    err_trunc,
                    status,
                    timed_out,
                    cancelled,
                    killed_by_job,
                ) = run_child_loop(
                    &mut child,
                    Duration::from_millis(timeout_ms),
                    max_output_bytes,
                    cancel,
                );
                drop(child);
                let ok = !timed_out && !cancelled && status.is_some_and(|c| c == 0);
                (
                    ok,
                    status,
                    String::from_utf8_lossy(&out_bytes).into_owned(),
                    String::from_utf8_lossy(&err_bytes).into_owned(),
                    out_trunc || err_trunc,
                    timed_out,
                    cancelled,
                    killed_by_job,
                    None,
                )
            }
            Err(e) => (
                false,
                None,
                String::new(),
                String::new(),
                false,
                false,
                false,
                false,
                Some(format!("launch LPAC process failed: {e}")),
            ),
        };

    let acl_cleanup = ws_acl.revoke_checked();
    let cleanup_state = finalize_sandbox_cleanup(acl_cleanup, id, scratch, &scratch_path);

    if let Some(err) = run_err {
        return Err(WorkspaceExecError::Sandbox(format!(
            "{err} (cleanup={cleanup_state})"
        )));
    }

    Ok(WorkspaceExecResult {
        ok,
        exit_code,
        stdout,
        stderr,
        truncated,
        timed_out,
        cancelled,
        killed_by_job,
        acl_grant_ms,
        cleanup_state,
        backend: "axon_lpac_job".to_string(),
        limits_applied,
        duration_ms: t0.elapsed().as_millis() as u64,
    })
}

#[allow(clippy::type_complexity)]
fn run_child_loop(
    child: &mut windows::Child,
    timeout: Duration,
    max_output_bytes: usize,
    cancel: Option<&AtomicBool>,
) -> (Vec<u8>, bool, Vec<u8>, bool, Option<i32>, bool, bool, bool) {
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    std::thread::scope(|scope| {
        let out_handle = scope.spawn(move || read_bounded_pipe(stdout_pipe, max_output_bytes));
        let err_handle = scope.spawn(move || read_bounded_pipe(stderr_pipe, max_output_bytes));
        let started = Instant::now();
        let poll = Duration::from_millis(POLL_INTERVAL_MS);
        let mut timed_out = false;
        let mut cancelled = false;
        let mut killed_by_job = false;
        let mut exit_code = None;

        loop {
            if cancel.is_some_and(|c| c.load(Ordering::Acquire)) {
                cancelled = true;
                let _ = child.kill();
                killed_by_job = true;
                break;
            }
            match child.try_wait() {
                Ok(Some(status)) => {
                    exit_code = status.code();
                    break;
                }
                Ok(None) => {
                    if started.elapsed() >= timeout {
                        timed_out = true;
                        let _ = child.kill();
                        killed_by_job = true;
                        break;
                    }
                    std::thread::sleep(poll);
                }
                Err(_) => {
                    let _ = child.kill();
                    killed_by_job = true;
                    break;
                }
            }
        }
        let (out_bytes, out_trunc) = out_handle.join().unwrap_or_default();
        let (err_bytes, err_trunc) = err_handle.join().unwrap_or_default();
        (
            out_bytes,
            out_trunc,
            err_bytes,
            err_trunc,
            exit_code,
            timed_out,
            cancelled,
            killed_by_job,
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acl_limit_exceeded_returns_structured_code_without_leaking_path() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().join("private_repo_marker");
        fs::create_dir(&ws).unwrap();
        for i in 0..6 {
            fs::write(ws.join(format!("entry_{i}.txt")), "x").unwrap();
        }
        let err = validate_workspace_root_with_limit(&ws, 4).unwrap_err();
        assert_eq!(err.error_code(), "workspace_too_large_for_acl");
        assert_eq!(err.http_status(), (400, "Bad Request", "validation_error"));
        assert_eq!(err.exit_code(), 2);
        let msg = err.to_string();
        assert!(msg.contains("workspace exceeds 4 entries"), "{msg}");
        assert!(msg.contains("refuse broad ACL grant"), "{msg}");
        assert!(
            !msg.contains("private_repo_marker"),
            "error leaked workspace path: {msg}"
        );
    }

    #[test]
    fn git_runs_inside_lpac_when_installed_in_program_files() {
        let git_cmd = env::var_os("ProgramFiles")
            .map(|b| PathBuf::from(b).join("Git").join("cmd").join("git.exe"))
            .filter(|p| p.is_file());
        let Some(_) = git_cmd else {
            return;
        };
        let host = tempfile::tempdir().unwrap();
        let ws = host.path().join("ws");
        fs::create_dir(&ws).unwrap();
        let spec = WorkspaceExecSpec {
            workspace_root: ws,
            command: Some("git --version".to_string()),
            program: None,
            args: Vec::new(),
            profile: WorkspaceExecProfile::Strict,
            limits: WorkspaceExecLimits::default(),
            timeout_ms: 15_000,
            max_output_bytes: 64 * 1024,
            env_allowlist: BTreeMap::new(),
        };
        let res = execute_workspace_command(&spec, None).expect("git exec in LPAC");
        assert!(res.ok, "git failed in LPAC: {res:?}");
        assert!(
            res.stdout.to_ascii_lowercase().contains("git version"),
            "unexpected git stdout: {}",
            res.stdout
        );
        assert_eq!(res.cleanup_state, "clean");
    }

    #[test]
    fn toolchains_run_inside_lpac_when_installed() {
        let sys_root = env::var_os("SystemRoot")
            .or_else(|| env::var_os("SYSTEMROOT"))
            .map(PathBuf::from)
            .expect("SystemRoot");
        let dirs = safe_toolchain_path_dirs(&sys_root);
        let has_exe = |name: &str| dirs.iter().any(|d| d.join(name).is_file());
        let cases = [
            ("node.exe", "node --version", "v"),
            ("python.exe", "python --version", "python "),
            ("cargo.exe", "cargo --version", "cargo "),
            ("rustc.exe", "rustc --version", "rustc "),
        ];
        let mut ran = 0usize;
        for (exe, cmd, expected) in cases {
            if !has_exe(exe) {
                continue;
            }
            let host = tempfile::tempdir().unwrap();
            let ws = host.path().join("ws");
            fs::create_dir(&ws).unwrap();
            let spec = WorkspaceExecSpec {
                workspace_root: ws,
                command: Some(cmd.to_string()),
                program: None,
                args: Vec::new(),
                profile: WorkspaceExecProfile::Strict,
                limits: WorkspaceExecLimits::default(),
                timeout_ms: 15_000,
                max_output_bytes: 64 * 1024,
                env_allowlist: BTreeMap::new(),
            };
            let res = execute_workspace_command(&spec, None).expect(cmd);
            assert!(res.ok, "{cmd} failed in LPAC: {res:?}");
            let combined = format!("{}\n{}", res.stdout, res.stderr).to_ascii_lowercase();
            assert!(
                combined.contains(expected),
                "{cmd} missing '{expected}' in output: {combined}"
            );
            assert_eq!(res.cleanup_state, "clean", "{cmd}: {}", res.cleanup_state);
            ran += 1;
        }
        assert!(ran > 0, "no toolchain binaries found to verify in LPAC");
    }

    #[test]
    fn minimal_rust_crate_compiles_and_tests_inside_lpac() {
        let sys_root = env::var_os("SystemRoot")
            .or_else(|| env::var_os("SYSTEMROOT"))
            .map(PathBuf::from)
            .expect("SystemRoot");
        let dirs = safe_toolchain_path_dirs(&sys_root);
        if !dirs.iter().any(|d| d.join("cargo.exe").is_file())
            || !dirs.iter().any(|d| d.join("rustc.exe").is_file())
        {
            return;
        }
        let host = tempfile::tempdir().unwrap();
        let ws = host.path().join("mini_crate");
        fs::create_dir_all(ws.join("src")).unwrap();
        fs::write(
            ws.join("Cargo.toml"),
            "[package]\nname = \"mini_lpac\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        fs::write(
            ws.join("src/lib.rs"),
            "#[test]\nfn it_works() { assert_eq!(2 + 2, 4); }\n",
        )
        .unwrap();
        let spec = WorkspaceExecSpec {
            workspace_root: ws,
            command: Some("cargo test --offline".to_string()),
            program: None,
            args: Vec::new(),
            profile: WorkspaceExecProfile::Strict,
            limits: WorkspaceExecLimits {
                active_processes: 48,
                memory_mib: 2048,
                cpu_percent: 80,
            },
            timeout_ms: 60_000,
            max_output_bytes: 256 * 1024,
            env_allowlist: BTreeMap::new(),
        };
        let res = execute_workspace_command(&spec, None).expect("cargo test in LPAC");
        assert!(res.ok, "cargo test failed in LPAC: {res:?}");
        assert!(
            res.stdout.contains("test it_works ... ok"),
            "missing test pass in stdout: {}\nstderr: {}",
            res.stdout,
            res.stderr
        );
        assert_eq!(res.cleanup_state, "clean");
    }

    #[test]
    fn npm_runs_inside_lpac_and_caller_node_options_is_blocked() {
        assert!(is_sensitive_env_key("NODE_OPTIONS"));
        assert!(is_sensitive_env_key("node_options"));
        let sys_root = env::var_os("SystemRoot")
            .or_else(|| env::var_os("SYSTEMROOT"))
            .map(PathBuf::from)
            .expect("SystemRoot");
        let dirs = safe_toolchain_path_dirs(&sys_root);
        if !dirs.iter().any(|d| d.join("npm.cmd").is_file()) {
            return;
        }
        let host = tempfile::tempdir().unwrap();
        let ws = host.path().join("ws");
        fs::create_dir(&ws).unwrap();
        let mut env_allowlist = BTreeMap::new();
        // Attempted caller override must be silently stripped by is_sensitive_env_key.
        env_allowlist.insert("NODE_OPTIONS".to_string(), "--version".to_string());
        let spec = WorkspaceExecSpec {
            workspace_root: ws,
            command: Some("npm --version".to_string()),
            program: None,
            args: Vec::new(),
            profile: WorkspaceExecProfile::Strict,
            limits: WorkspaceExecLimits::default(),
            timeout_ms: 20_000,
            max_output_bytes: 64 * 1024,
            env_allowlist,
        };
        let res = execute_workspace_command(&spec, None).expect("npm exec in LPAC");
        assert!(res.ok, "npm failed in LPAC: {res:?}");
        assert!(
            res.stdout
                .trim()
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit()),
            "unexpected npm version stdout: {}\nstderr: {}",
            res.stdout,
            res.stderr
        );
        assert_eq!(res.cleanup_state, "clean");
    }
}
