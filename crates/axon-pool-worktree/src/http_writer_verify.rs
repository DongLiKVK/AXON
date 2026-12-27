//! Bounded verification command execution and output truncation/signature helpers
//! for the constrained HTTP tool writer.

use std::collections::BTreeSet;
use std::fs;
use std::io::Read;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_security::l0_command::check_shell_command;
use axon_security::l0_redact::{OutboundSecretPolicy, redact_text_lossless, scan_outbound_text};

use super::tools::{is_symlink_or_reparse, resolve_safe_worktree_path};
use axon_pool_transport::PoolError;

const MAX_VERIFY_STREAM_BYTES: usize = 64 * 1024;
const MAX_VERIFY_HEAD_BYTES: usize = 4 * 1024;
const MAX_VERIFY_TAIL_BYTES: usize = 8 * 1024;
const MAX_FOCUSED_LOCATIONS: usize = 4;
const FOCUSED_SNIPPET_RADIUS: usize = 5;
const MAX_FOCUSED_CONTEXT_BYTES: usize = 4 * 1024;

/// Output captured from a single bounded verification command execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyRunOutput {
    pub ok: bool,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub elapsed_ms: u64,
    pub redacted_output: String,
}

/// Execute the caller-supplied verification command inside `worktree_path` with bounded output,
/// timeout enforcement, cancellation support, L0 command guard, and lossless secret redaction.
pub fn execute_verify_command(
    worktree_path: &Path,
    command: &str,
    timeout_ms: u64,
    cancel: &AtomicBool,
) -> Result<VerifyRunOutput, PoolError> {
    execute_verify_command_with_target_dir(worktree_path, command, timeout_ms, None, cancel)
}

/// Execute the caller-supplied verification command inside `worktree_path`, optionally forwarding
/// `CARGO_TARGET_DIR` to the child process.
pub fn execute_verify_command_with_target_dir(
    worktree_path: &Path,
    command: &str,
    timeout_ms: u64,
    cargo_target_dir: Option<&Path>,
    cancel: &AtomicBool,
) -> Result<VerifyRunOutput, PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return Err(PoolError::InvalidRequest(
            "verify command must not be empty".into(),
        ));
    }
    let decision = check_shell_command(trimmed);
    if !decision.allowed {
        return Err(PoolError::InvalidRequest(format!(
            "verify command blocked by L0 command guard ({:?}): {}",
            decision.rule_id,
            decision.reason.unwrap_or_default()
        )));
    }

    let mut cmd = build_verify_command(worktree_path, trimmed, cargo_target_dir);
    let t0 = Instant::now();
    let mut child = cmd.spawn()?;
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();

    let stdout_handle = thread::spawn(move || match stdout_pipe {
        Some(r) => drain_bounded(r, MAX_VERIFY_STREAM_BYTES),
        None => Vec::new(),
    });
    let stderr_handle = thread::spawn(move || match stderr_pipe {
        Some(r) => drain_bounded(r, MAX_VERIFY_STREAM_BYTES),
        None => Vec::new(),
    });

    let deadline = t0 + Duration::from_millis(timeout_ms.max(100));
    let (exit_code, timed_out) = match wait_for_verify_child(&mut child, deadline, cancel) {
        Ok(res) => res,
        Err(PoolError::Cancelled) => {
            let _ = stdout_handle.join();
            let _ = stderr_handle.join();
            return Err(PoolError::Cancelled);
        }
        Err(err) => return Err(err),
    };

    let stdout_bytes = stdout_handle.join().unwrap_or_default();
    let stderr_bytes = stderr_handle.join().unwrap_or_default();
    let redacted_output = format_verify_output(&stdout_bytes, &stderr_bytes);
    let ok = !timed_out && exit_code == Some(0);

    Ok(VerifyRunOutput {
        ok,
        exit_code,
        timed_out,
        elapsed_ms: t0.elapsed().as_millis() as u64,
        redacted_output,
    })
}

fn build_verify_command(
    worktree_path: &Path,
    trimmed: &str,
    cargo_target_dir: Option<&Path>,
) -> Command {
    #[cfg(windows)]
    let mut cmd = {
        use std::os::windows::process::CommandExt;
        let mut c = Command::new("cmd");
        c.arg("/S").arg("/C").raw_arg(format!("\"{trimmed}\""));
        axon_store::worktree_git::hide_console_window(&mut c);
        c
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = Command::new("sh");
        c.arg("-c").arg(trimmed);
        c
    };

    cmd.current_dir(worktree_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("AXON_WORKER", "1")
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_COMMON_DIR");
    if let Some(dir) = cargo_target_dir {
        cmd.env("CARGO_TARGET_DIR", dir);
    }
    maybe_inject_windows_gnu_lld(&mut cmd, worktree_path, cargo_target_dir);
    cmd
}

/// Pure helper deciding whether space-free Windows GNU worktrees can safely inject `rust-lld`.
#[allow(dead_code)]
pub(crate) fn resolve_lld_rustflags_for_paths(
    worktree_path: &Path,
    cargo_target_dir: Option<&Path>,
    gcc_ld_dir: Option<&str>,
    has_existing_rustflags: bool,
) -> Option<String> {
    if has_existing_rustflags {
        return None;
    }
    let gcc_ld = gcc_ld_dir?.trim();
    if gcc_ld.is_empty() || gcc_ld.chars().any(char::is_whitespace) {
        return None;
    }
    if worktree_path
        .to_string_lossy()
        .chars()
        .any(char::is_whitespace)
    {
        return None;
    }
    if let Some(target_dir) = cargo_target_dir
        && target_dir
            .to_string_lossy()
            .chars()
            .any(char::is_whitespace)
    {
        return None;
    }
    Some(format!(
        "-C link-arg=-fuse-ld=lld -C link-arg=-B{}",
        gcc_ld.replace('\\', "/")
    ))
}

#[cfg(all(windows, target_env = "gnu"))]
fn detect_rustup_gcc_ld_dir() -> Option<&'static str> {
    static GCC_LD_DIR: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    GCC_LD_DIR
        .get_or_init(|| {
            let home = std::env::var_os("USERPROFILE")?;
            let toolchains = Path::new(&home).join(".rustup").join("toolchains");
            let has_lld =
                |dir: &Path| dir.join("ld.exe").is_file() || dir.join("lld.exe").is_file();
            let preferred = toolchains
                .join("stable-x86_64-pc-windows-gnu")
                .join("lib")
                .join("rustlib")
                .join("x86_64-pc-windows-gnu")
                .join("bin")
                .join("gcc-ld");
            if has_lld(&preferred) {
                return Some(preferred.to_string_lossy().replace('\\', "/"));
            }
            let entries = std::fs::read_dir(toolchains).ok()?;
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_ascii_lowercase();
                if !name.contains("x86_64-pc-windows-gnu") {
                    continue;
                }
                let cand = entry
                    .path()
                    .join("lib")
                    .join("rustlib")
                    .join("x86_64-pc-windows-gnu")
                    .join("bin")
                    .join("gcc-ld");
                if has_lld(&cand) {
                    return Some(cand.to_string_lossy().replace('\\', "/"));
                }
            }
            None
        })
        .as_deref()
}

/// Automatically inject `rust-lld` linker flags for isolated space-free Windows GNU worktrees.
#[doc(hidden)]
pub fn maybe_inject_windows_gnu_lld(
    cmd: &mut Command,
    worktree_path: &Path,
    cargo_target_dir: Option<&Path>,
) {
    #[cfg(all(windows, target_env = "gnu"))]
    {
        let has_existing = std::env::var_os("CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUSTFLAGS")
            .is_some()
            || std::env::var_os("RUSTFLAGS").is_some();
        if let Some(flags) = resolve_lld_rustflags_for_paths(
            worktree_path,
            cargo_target_dir,
            detect_rustup_gcc_ld_dir(),
            has_existing,
        ) {
            cmd.env("CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUSTFLAGS", flags);
        }
    }
    #[cfg(not(all(windows, target_env = "gnu")))]
    {
        let _ = (cmd, worktree_path, cargo_target_dir);
    }
}

fn wait_for_verify_child(
    child: &mut Child,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<(Option<i32>, bool), PoolError> {
    loop {
        if cancel.load(Ordering::Acquire) {
            let _ = child.kill();
            let _ = child.wait();
            return Err(PoolError::Cancelled);
        }
        match child.try_wait()? {
            Some(status) => return Ok((status.code(), false)),
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Ok((None, true));
                }
                thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn format_verify_output(stdout_bytes: &[u8], stderr_bytes: &[u8]) -> String {
    let stdout_str = String::from_utf8_lossy(stdout_bytes);
    let stderr_str = String::from_utf8_lossy(stderr_bytes);
    let combined = match (stdout_str.is_empty(), stderr_str.is_empty()) {
        (false, false) => format!("{stdout_str}\n--- stderr ---\n{stderr_str}"),
        (false, true) => stdout_str.into_owned(),
        (true, false) => stderr_str.into_owned(),
        (true, true) => String::new(),
    };
    let truncated =
        truncate_head_tail_utf8(&combined, MAX_VERIFY_HEAD_BYTES, MAX_VERIFY_TAIL_BYTES);
    let (redacted_output, _, _) = redact_text_lossless(&truncated);
    redacted_output
}

fn drain_bounded<R: Read>(mut reader: R, cap: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                if out.len() < cap {
                    let take = n.min(cap - out.len());
                    out.extend_from_slice(&chunk[..take]);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    out
}

pub(super) fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    if idx >= s.len() {
        return s.len();
    }
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    if idx >= s.len() {
        return s.len();
    }
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

fn truncate_head_tail_utf8(s: &str, head_bytes: usize, tail_bytes: usize) -> String {
    if s.len() <= head_bytes.saturating_add(tail_bytes) {
        return s.to_string();
    }
    let head_end = floor_char_boundary(s, head_bytes);
    let tail_start = ceil_char_boundary(s, s.len().saturating_sub(tail_bytes));
    format!(
        "{}\n...[truncated]...\n{}",
        &s[..head_end],
        &s[tail_start..]
    )
}

const MAX_VERIFY_SIGNATURE_CHARS: usize = 200;

/// Return `true` when a trimmed verification output line is build or test-runner progress noise.
pub fn is_verify_progress_noise(line: &str) -> bool {
    const NOISE_PREFIXES: &[&str] = &[
        "Compiling ",
        "Checking ",
        "Finished ",
        "Running ",
        "Doc-tests ",
        "Blocking waiting",
        "running ",
        "warning: in the working copy",
        "--- stderr ---",
        "...[truncated]...",
    ];
    NOISE_PREFIXES.iter().any(|prefix| line.starts_with(prefix))
        || (line.starts_with("test ")
            && (line.ends_with(" ... ok") || line.ends_with(" ... ignored")))
        || line.starts_with("test result: ok.")
}

/// Return `true` when a trimmed verification output line is a non-noise error diagnostic.
pub fn is_verify_error_diagnostic(line: &str) -> bool {
    const DIAGNOSTIC_MARKERS: &[&str] = &[
        "error[E",
        "error:",
        "panicked at",
        "assertion ",
        "FAILED",
        "AssertionError",
        "SyntaxError",
        "TypeError",
        "Error:",
        "FAIL:",
        "✗",
        "✖",
        "not ok ",
    ];
    !is_verify_progress_noise(line)
        && DIAGNOSTIC_MARKERS
            .iter()
            .any(|marker| line.contains(marker))
}

/// Extract a concise single-line failure signature from redacted verification output.
///
/// Selection priority over trimmed non-empty lines:
/// 1. First line matching [`is_verify_error_diagnostic`].
/// 2. If `timed_out` is `true`, `"verify_timeout (last: <last_non_empty>)"` (or `"verify_timeout"` when empty).
/// 3. First line not matching [`is_verify_progress_noise`].
/// 4. First trimmed non-empty line, or `"verify_failed"` when empty.
///
/// The resulting signature is truncated cleanly to at most 200 Unicode characters.
pub fn extract_verify_failure_signature(redacted_output: &str, timed_out: bool) -> String {
    let mut first_non_empty: Option<&str> = None;
    let mut first_non_noise: Option<&str> = None;
    let mut last_non_empty: Option<&str> = None;

    for line in redacted_output
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
    {
        last_non_empty = Some(line);
        if is_verify_error_diagnostic(line) {
            return line.chars().take(MAX_VERIFY_SIGNATURE_CHARS).collect();
        }
        if first_non_empty.is_none() {
            first_non_empty = Some(line);
        }
        if first_non_noise.is_none() && !is_verify_progress_noise(line) {
            first_non_noise = Some(line);
        }
    }

    if timed_out {
        let msg = match last_non_empty {
            Some(last) => format!("verify_timeout (last: {last})"),
            None => "verify_timeout".to_string(),
        };
        return msg.chars().take(MAX_VERIFY_SIGNATURE_CHARS).collect();
    }
    let selected = first_non_noise
        .or(first_non_empty)
        .unwrap_or("verify_failed");
    selected.chars().take(MAX_VERIFY_SIGNATURE_CHARS).collect()
}

pub(super) fn first_error_signature(text: &str, exit_code: Option<i32>, timed_out: bool) -> String {
    if text.lines().any(|l| !l.trim().is_empty()) {
        extract_verify_failure_signature(text, timed_out)
    } else if timed_out {
        "timeout".to_string()
    } else {
        format!("exit={exit_code:?}")
    }
}

/// Extract compact compiler/test error lines and ±5-line source slices strictly inside `canon_wt`.
pub(super) fn build_focused_verify_context(
    canon_wt: &Path,
    redacted_output: &str,
    policy: OutboundSecretPolicy,
) -> String {
    let mut diag_lines: Vec<&str> = Vec::new();
    let mut locations: Vec<(String, usize)> = Vec::new();
    let mut seen_locs: BTreeSet<(String, usize)> = BTreeSet::new();

    for raw in redacted_output.lines() {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if is_compact_error_line(trimmed) && diag_lines.len() < 8 {
            diag_lines.push(trimmed);
        }
        if locations.len() < MAX_FOCUSED_LOCATIONS
            && let Some((rel, line_no)) = parse_diagnostic_location(trimmed)
            && seen_locs.insert((rel.clone(), line_no))
        {
            locations.push((rel, line_no));
        }
    }

    if diag_lines.is_empty() && locations.is_empty() {
        return String::new();
    }

    let mut out = String::new();
    for d in &diag_lines {
        out.push_str(d);
        out.push('\n');
    }
    for (rel, line_no) in locations {
        if out.len() >= MAX_FOCUSED_CONTEXT_BYTES {
            break;
        }
        if let Some(snippet) = read_snippet_around(canon_wt, &rel, line_no, policy) {
            out.push_str(&format!(
                "\n--- {rel}:{line_no} (±{FOCUSED_SNIPPET_RADIUS} lines) ---\n"
            ));
            out.push_str(&snippet);
        }
    }
    if out.len() > MAX_FOCUSED_CONTEXT_BYTES {
        let cut = floor_char_boundary(&out, MAX_FOCUSED_CONTEXT_BYTES);
        out.truncate(cut);
        out.push_str("\n...[truncated]");
    }
    out
}

fn is_compact_error_line(trimmed: &str) -> bool {
    trimmed.starts_with("error[")
        || trimmed.starts_with("error:")
        || trimmed.starts_with("panicked at ")
        || trimmed.contains("panicked at ")
        || trimmed.starts_with("FAILED")
        || trimmed.starts_with("assertion ")
}

fn parse_diagnostic_location(trimmed: &str) -> Option<(String, usize)> {
    let candidate = if let Some(rest) = trimmed.strip_prefix("-->") {
        rest.trim()
    } else if let Some((_, rest)) = trimmed.split_once("panicked at ") {
        rest.trim()
    } else {
        trimmed
    };
    let candidate = candidate.trim_matches(|c| c == '\'' || c == '"' || c == '`' || c == ':');
    let first_tok = candidate.split_whitespace().next()?;
    let parts: Vec<&str> = first_tok.split(':').collect();
    if parts.len() < 2 {
        return None;
    }
    for idx in 1..parts.len() {
        let line_str = parts[idx].trim_end_matches(|c: char| !c.is_ascii_digit());
        if let Ok(line_no) = line_str.parse::<usize>()
            && line_no > 0
        {
            let raw_path = parts[..idx].join(":");
            let norm = raw_path.replace('\\', "/");
            if norm.contains('.') && !norm.contains("://") && !norm.starts_with('/') {
                return Some((norm, line_no));
            }
        }
    }
    None
}

fn read_snippet_around(
    canon_wt: &Path,
    rel_path: &str,
    target_line: usize,
    policy: OutboundSecretPolicy,
) -> Option<String> {
    let (_, target) = resolve_safe_worktree_path(canon_wt, rel_path, false).ok()?;
    let meta = fs::symlink_metadata(&target).ok()?;
    if is_symlink_or_reparse(&meta) || !meta.file_type().is_file() {
        return None;
    }
    let bytes = fs::read(&target).ok()?;
    if bytes.contains(&0) {
        return None;
    }
    let content = String::from_utf8(bytes).ok()?;
    let lines: Vec<&str> = content.lines().collect();
    if lines.is_empty() || target_line == 0 || target_line > lines.len() {
        return None;
    }
    let start = target_line.saturating_sub(FOCUSED_SNIPPET_RADIUS).max(1);
    let end = target_line
        .saturating_add(FOCUSED_SNIPPET_RADIUS)
        .min(lines.len());
    let mut raw_snippet = String::new();
    for idx in start..=end {
        let marker = if idx == target_line { ">" } else { " " };
        raw_snippet.push_str(&format!("{marker}{idx}: {}\n", lines[idx - 1]));
    }
    let scan = scan_outbound_text(&raw_snippet, policy);
    if scan.hits > 0 {
        return if scan.is_blocked() {
            None
        } else {
            Some(scan.redacted_text.unwrap_or(raw_snippet))
        };
    }
    Some(raw_snippet)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_focused_verify_context_extracts_snippets_and_blocks_escape() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let wt = tmp.path().canonicalize().expect("canon wt");
        fs::create_dir_all(wt.join("src")).expect("mkdir src");
        let mut src = String::new();
        for i in 1..=15 {
            src.push_str(&format!("let v{i} = {i};\n"));
        }
        fs::write(wt.join("src/lib.rs"), &src).expect("write src/lib.rs");

        let diag = "\
error[E0308]: mismatched types
 --> src/lib.rs:8:5
 --> ../secret.rs:1:1
";
        let focused = build_focused_verify_context(&wt, diag, OutboundSecretPolicy::Block);
        assert!(focused.contains("error[E0308]: mismatched types"));
        assert!(focused.contains("--- src/lib.rs:8 (±5 lines) ---"));
        assert!(focused.contains(">8: let v8 = 8;"));
        assert!(focused.contains(" 3: let v3 = 3;"));
        assert!(focused.contains(" 13: let v13 = 13;"));
        assert!(!focused.contains("secret.rs"));
    }

    #[test]
    fn execute_verify_command_with_target_dir_forwards_cargo_target_dir() {
        let worktree = std::env::temp_dir();
        let target_dir = worktree.join("axon_shared_cargo_target_test");
        let cancel = AtomicBool::new(false);
        #[cfg(windows)]
        let cmd = "echo %CARGO_TARGET_DIR%";
        #[cfg(not(windows))]
        let cmd = "echo \"$CARGO_TARGET_DIR\"";

        let out = execute_verify_command_with_target_dir(
            &worktree,
            cmd,
            5_000,
            Some(target_dir.as_path()),
            &cancel,
        )
        .expect("verify command should succeed");

        assert!(out.ok, "unexpected failure: {:?}", out);
        assert!(
            out.redacted_output
                .contains(&target_dir.to_string_lossy().into_owned()),
            "expected CARGO_TARGET_DIR in output, got: {}",
            out.redacted_output
        );
    }

    #[test]
    fn windows_gnu_lld_guard_skips_spaces_and_respects_user_env() {
        let clean_wt = Path::new(r"C:\Users\Admin\.axon-rs\worktrees\wt_1\repo");
        let space_wt = Path::new(r"C:\my workspace\axon-rs");
        let clean_target = Path::new(r"C:\Users\Admin\.axon-rs\build-cache\slot-0");
        let space_target = Path::new(r"D:\My Cache\target");
        let gcc_ld = Some("C:/Users/Admin/.rustup/toolchains/stable/bin/gcc-ld");

        let ok = resolve_lld_rustflags_for_paths(clean_wt, Some(clean_target), gcc_ld, false)
            .expect("space-free paths should inject lld");
        assert!(ok.contains("-fuse-ld=lld"));
        assert!(ok.contains("-BC:/Users/Admin/.rustup/toolchains/stable/bin/gcc-ld"));

        assert_eq!(
            resolve_lld_rustflags_for_paths(space_wt, Some(clean_target), gcc_ld, false),
            None
        );
        assert_eq!(
            resolve_lld_rustflags_for_paths(clean_wt, Some(space_target), gcc_ld, false),
            None
        );
        assert_eq!(
            resolve_lld_rustflags_for_paths(clean_wt, Some(clean_target), gcc_ld, true),
            None
        );
        assert_eq!(
            resolve_lld_rustflags_for_paths(clean_wt, Some(clean_target), None, false),
            None
        );
    }

    #[test]
    fn execute_verify_command_runs_trivial_command_cleanly() {
        let worktree = std::env::temp_dir();
        let cancel = AtomicBool::new(false);
        let out =
            execute_verify_command_with_target_dir(&worktree, "echo ok", 5_000, None, &cancel)
                .expect("trivial verify command should succeed");
        assert!(out.ok, "unexpected failure: {:?}", out);
        assert!(
            out.redacted_output.contains("ok"),
            "expected 'ok' in output, got: {}",
            out.redacted_output
        );
    }
}
