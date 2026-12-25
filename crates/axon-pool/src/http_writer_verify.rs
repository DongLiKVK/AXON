//! Bounded verification command execution and output truncation/signature helpers
//! for the constrained HTTP tool writer.

use std::io::Read;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_security::l0_command::check_shell_command;
use axon_security::l0_redact::redact_text_lossless;

use crate::PoolError;

const MAX_VERIFY_STREAM_BYTES: usize = 64 * 1024;
const MAX_VERIFY_HEAD_BYTES: usize = 4 * 1024;
const MAX_VERIFY_TAIL_BYTES: usize = 8 * 1024;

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
    cmd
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

pub(super) fn first_error_signature(text: &str, exit_code: Option<i32>, timed_out: bool) -> String {
    if text.lines().any(|l| !l.trim().is_empty()) {
        crate::scheduler_writer_policy::extract_verify_failure_signature(text, timed_out)
    } else if timed_out {
        "timeout".to_string()
    } else {
        format!("exit={exit_code:?}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
