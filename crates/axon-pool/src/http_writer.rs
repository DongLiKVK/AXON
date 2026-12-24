//! Constrained OpenAI Function-Calling writer loop inside an isolated detached Git worktree.
//!
//! Provides strict path confinement, `ownedFiles` scope enforcement, lazy-placeholder rejection,
//! L0 secret scanning/redaction, and bounded verification command execution.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_core::sha256_hex;
use axon_provider::UsageReport;
use axon_security::l0_command::check_shell_command;
use axon_security::l0_redact::{OutboundSecretPolicy, redact_text_lossless, scan_outbound_text};
use serde_json::{Value, json};
use tempfile::NamedTempFile;

use crate::PoolError;
use crate::http::{ToolCall, ToolChatMessage, accumulate_usage, post_openai_chat_with_tools};
use crate::worktree::{is_owned_match, normalize_owned_path, validate_owned_files};

const MAX_READ_LINES: usize = 400;
const MAX_READ_BYTES: usize = 48 * 1024;
const MAX_INITIAL_FILE_BYTES: usize = 8 * 1024;
const MAX_INITIAL_TOTAL_BYTES: usize = 24 * 1024;
const MAX_FULL_WRITE_EXISTING_LINES: usize = 300;
const MAX_TOOL_CALLS_PER_TURN: usize = 16;
const MAX_VERIFY_STREAM_BYTES: usize = 64 * 1024;
const MAX_VERIFY_HEAD_BYTES: usize = 4 * 1024;
const MAX_VERIFY_TAIL_BYTES: usize = 8 * 1024;

const FROZEN_WRITER_SYSTEM_PROMPT: &str = "\
You are a constrained code writer operating inside an isolated Git worktree.\n\
Follow these rules strictly:\n\
1. Edit ONLY files listed in ownedFiles using edit_file.\n\
2. Read lines with read_file before editing whenever the needed context is not already shown.\n\
3. Prefer edit_file(mode=\"replace\") with 2-3 unique surrounding context lines; use mode=\"write\" only for new files or existing files with <= 300 lines.\n\
4. Never write lazy placeholders (// ..., /* ... */, # ..., or ... unchanged).\n\
5. Never fabricate test or verification results; call run_verify when available after editing.\n\
6. Stop and return a concise summary once all edits are applied (and verified if run_verify is enabled).";

/// Configuration for [`run_http_tool_writer`].
#[derive(Debug, Clone)]
pub struct HttpWriterConfig {
    pub max_turns: usize,
    pub max_tokens_per_turn: Option<u32>,
    pub total_timeout_ms: u64,
    pub verify_command: Option<String>,
    pub verify_timeout_ms: u64,
    pub outbound_secret_policy: OutboundSecretPolicy,
}

impl Default for HttpWriterConfig {
    fn default() -> Self {
        Self {
            max_turns: 8,
            max_tokens_per_turn: None,
            total_timeout_ms: 180_000,
            verify_command: None,
            verify_timeout_ms: 60_000,
            outbound_secret_policy: OutboundSecretPolicy::Block,
        }
    }
}

/// Output captured from a single bounded verification command execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyRunOutput {
    pub ok: bool,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub elapsed_ms: u64,
    pub redacted_output: String,
}

/// Successful outcome of [`run_http_tool_writer`].
#[derive(Debug, Clone)]
pub struct HttpWriterOutcome {
    pub text: String,
    pub model: String,
    pub finish_reason: String,
    pub usage: UsageReport,
    pub turns_used: usize,
    pub edits_applied: usize,
    pub verify_runs: usize,
    pub verify_passed: bool,
    pub latency_ms: u64,
    pub verify_ms: u64,
    pub redaction_hits: u32,
    pub redaction_categories: Vec<String>,
    pub prefix_hash: Option<String>,
    pub prefix_bytes: u64,
}

/// Failure outcome of [`run_http_tool_writer`], preserving partial usage and mutation state.
#[derive(Debug)]
pub struct HttpWriterError {
    pub error: PoolError,
    pub mutated_worktree: bool,
    pub failure_signature: Option<String>,
    pub failure_reason: &'static str,
    pub usage: UsageReport,
    pub turns_used: usize,
    pub latency_ms: u64,
    pub verify_ms: u64,
    pub redaction_hits: u32,
    pub redaction_categories: Vec<String>,
}

/// Build the OpenAI Function-Calling tool schemas exposed to the constrained HTTP writer.
pub fn build_writer_tools(has_verify: bool) -> Vec<Value> {
    let mut tools = vec![
        json!({
            "type": "function",
            "function": {
                "name": "read_file",
                "description": "Read a bounded 1-indexed line window from a UTF-8 file inside the worktree.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {
                            "type": "string",
                            "description": "Repository-relative file path."
                        },
                        "start_line": {
                            "type": "integer",
                            "minimum": 1,
                            "description": "1-indexed inclusive start line (defaults to 1)."
                        },
                        "end_line": {
                            "type": "integer",
                            "minimum": 1,
                            "description": "1-indexed inclusive end line (clamped to 400 lines per call)."
                        }
                    },
                    "required": ["path"],
                    "additionalProperties": false
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "edit_file",
                "description": "Edit a file listed in ownedFiles using exact single-occurrence replace or full write.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {
                            "type": "string",
                            "description": "Repository-relative file path inside ownedFiles."
                        },
                        "mode": {
                            "type": "string",
                            "enum": ["replace", "write"],
                            "description": "Edit mode: 'replace' for targeted exact replacement, 'write' for new or <=300-line files."
                        },
                        "old_text": {
                            "type": "string",
                            "description": "Exact existing snippet to replace (required when mode='replace')."
                        },
                        "new_text": {
                            "type": "string",
                            "description": "Replacement text (required when mode='replace')."
                        },
                        "content": {
                            "type": "string",
                            "description": "Complete file contents (required when mode='write')."
                        }
                    },
                    "required": ["path", "mode"],
                    "additionalProperties": false
                }
            }
        }),
    ];

    if has_verify {
        tools.push(json!({
            "type": "function",
            "function": {
                "name": "run_verify",
                "description": "Run the caller-supplied verification command inside the isolated worktree (no arguments accepted).",
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false
                }
            }
        }));
    }

    tools
}

/// Execute the caller-supplied verification command inside `worktree_path` with bounded output,
/// timeout enforcement, cancellation support, L0 command guard, and lossless secret redaction.
pub fn execute_verify_command(
    worktree_path: &Path,
    command: &str,
    timeout_ms: u64,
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
    let mut timed_out = false;
    let mut exit_code: Option<i32> = None;

    loop {
        if cancel.load(Ordering::Acquire) {
            let _ = child.kill();
            let _ = child.wait();
            let _ = stdout_handle.join();
            let _ = stderr_handle.join();
            return Err(PoolError::Cancelled);
        }
        match child.try_wait()? {
            Some(status) => {
                exit_code = status.code();
                break;
            }
            None => {
                if Instant::now() >= deadline {
                    timed_out = true;
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
                thread::sleep(Duration::from_millis(20));
            }
        }
    }

    let stdout_bytes = stdout_handle.join().unwrap_or_default();
    let stderr_bytes = stderr_handle.join().unwrap_or_default();

    let stdout_str = String::from_utf8_lossy(&stdout_bytes);
    let stderr_str = String::from_utf8_lossy(&stderr_bytes);
    let combined = match (stdout_str.is_empty(), stderr_str.is_empty()) {
        (false, false) => format!("{stdout_str}\n--- stderr ---\n{stderr_str}"),
        (false, true) => stdout_str.into_owned(),
        (true, false) => stderr_str.into_owned(),
        (true, true) => String::new(),
    };
    let truncated =
        truncate_head_tail_utf8(&combined, MAX_VERIFY_HEAD_BYTES, MAX_VERIFY_TAIL_BYTES);
    let (redacted_output, _, _) = redact_text_lossless(&truncated);
    let ok = !timed_out && exit_code == Some(0);

    Ok(VerifyRunOutput {
        ok,
        exit_code,
        timed_out,
        elapsed_ms: t0.elapsed().as_millis() as u64,
        redacted_output,
    })
}

/// Run the multi-turn OpenAI Function-Calling writer loop inside an isolated worktree.
#[allow(clippy::too_many_arguments)]
#[allow(clippy::result_large_err)]
pub fn run_http_tool_writer(
    base_url: &str,
    key_opt: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    prompt: &str,
    worktree_path: &Path,
    owned_files: &[String],
    cfg: &HttpWriterConfig,
    cancel: &AtomicBool,
) -> Result<HttpWriterOutcome, HttpWriterError> {
    let t0 = Instant::now();
    let mut total_usage = UsageReport::unknown("no provider turns completed");
    let mut turns_used: usize = 0;
    let mut edits_applied: usize = 0;
    let mut verify_runs: usize = 0;
    let mut verify_passed = false;
    let mut verify_ms: u64 = 0;
    let mut mutated_worktree = false;
    let mut dirty_since_last_verify = false;
    let mut last_verify_signature: Option<String> = None;
    let mut redaction_hits: u32 = 0;
    let mut redaction_categories: Vec<String> = Vec::new();

    let build_err = |error: PoolError,
                     failure_reason: &'static str,
                     failure_signature: Option<String>,
                     mutated: bool,
                     usage: UsageReport,
                     turns: usize,
                     v_ms: u64,
                     r_hits: u32,
                     r_cats: Vec<String>| {
        HttpWriterError {
            error,
            mutated_worktree: mutated,
            failure_signature,
            failure_reason,
            usage,
            turns_used: turns,
            latency_ms: t0.elapsed().as_millis() as u64,
            verify_ms: v_ms,
            redaction_hits: r_hits,
            redaction_categories: r_cats,
        }
    };

    // 1. Upfront guards (before turn 1, mutated_worktree = false).
    let normalized_owned = match validate_owned_files(owned_files) {
        Ok(v) => v,
        Err(err) => {
            return Err(build_err(
                err,
                "invalid_request",
                None,
                false,
                total_usage,
                0,
                0,
                0,
                Vec::new(),
            ));
        }
    };

    let canon_wt = match worktree_path.canonicalize() {
        Ok(p) => p,
        Err(err) => {
            return Err(build_err(
                PoolError::Worktree(format!("cannot canonicalize worktree path: {err}")),
                "worktree_error",
                None,
                false,
                total_usage,
                0,
                0,
                0,
                Vec::new(),
            ));
        }
    };

    let verify_cmd_opt = cfg
        .verify_command
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(cmd) = verify_cmd_opt {
        let decision = check_shell_command(cmd);
        if !decision.allowed {
            return Err(build_err(
                PoolError::InvalidRequest(format!(
                    "verify command blocked by L0 command guard ({:?}): {}",
                    decision.rule_id,
                    decision.reason.unwrap_or_default()
                )),
                "l0_rejected",
                None,
                false,
                total_usage,
                0,
                0,
                0,
                Vec::new(),
            ));
        }
    }

    let prompt_scan = scan_outbound_text(prompt, cfg.outbound_secret_policy);
    if prompt_scan.hits > 0 {
        record_redaction(
            &mut redaction_hits,
            &mut redaction_categories,
            prompt_scan.hits,
            &prompt_scan.categories,
        );
        if cfg.outbound_secret_policy == OutboundSecretPolicy::Block {
            return Err(build_err(
                PoolError::L0SecretBlocked {
                    hit_count: prompt_scan.hits,
                    categories: redaction_categories.clone(),
                },
                "l0_rejected",
                None,
                false,
                total_usage,
                0,
                0,
                redaction_hits,
                redaction_categories,
            ));
        }
    }
    let clean_prompt = prompt_scan
        .redacted_text
        .unwrap_or_else(|| prompt.to_string());

    // 2. Pack initial user message with bounded ownedFiles snapshots.
    let initial_user = pack_initial_user_message(
        &canon_wt,
        &normalized_owned,
        verify_cmd_opt.is_some(),
        &clean_prompt,
        cfg.outbound_secret_policy,
        &mut redaction_hits,
        &mut redaction_categories,
    );

    let prefix_hash = Some(sha256_hex(FROZEN_WRITER_SYSTEM_PROMPT.as_bytes()));
    let prefix_bytes = FROZEN_WRITER_SYSTEM_PROMPT.len() as u64;
    let tools = build_writer_tools(verify_cmd_opt.is_some());
    let mut messages = vec![
        ToolChatMessage::system(FROZEN_WRITER_SYSTEM_PROMPT),
        ToolChatMessage::user(initial_user),
    ];

    let max_turns = cfg.max_turns.clamp(1, 32);
    let deadline = t0 + Duration::from_millis(cfg.total_timeout_ms.max(500));
    let mut nudged_no_edits = false;
    let mut last_model = model.to_string();

    for turn in 1..=max_turns {
        if cancel.load(Ordering::Acquire) {
            return Err(build_err(
                PoolError::Cancelled,
                "killed",
                None,
                mutated_worktree,
                total_usage,
                turns_used,
                verify_ms,
                redaction_hits,
                redaction_categories,
            ));
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(build_err(
                PoolError::Timeout,
                "timeout",
                None,
                mutated_worktree,
                total_usage,
                turns_used,
                verify_ms,
                redaction_hits,
                redaction_categories,
            ));
        }
        let remaining_ms = deadline.saturating_duration_since(now).as_millis() as u64;
        if remaining_ms == 0 {
            return Err(build_err(
                PoolError::Timeout,
                "timeout",
                None,
                mutated_worktree,
                total_usage,
                turns_used,
                verify_ms,
                redaction_hits,
                redaction_categories,
            ));
        }

        let step = match post_openai_chat_with_tools(
            base_url,
            key_opt,
            extra_headers,
            model,
            &messages,
            &tools,
            cfg.max_tokens_per_turn,
            remaining_ms,
            cancel,
        ) {
            Ok(s) => s,
            Err(err) => {
                let reason = classify_pool_error(&err);
                return Err(build_err(
                    err,
                    reason,
                    None,
                    mutated_worktree,
                    total_usage,
                    turns_used,
                    verify_ms,
                    redaction_hits,
                    redaction_categories,
                ));
            }
        };

        accumulate_usage(&mut total_usage, &step.usage, turns_used == 0);
        turns_used += 1;
        if !step.model.is_empty() {
            last_model = step.model.clone();
        }

        if step.finish_reason.eq_ignore_ascii_case("length") {
            return Err(build_err(
                PoolError::OutputTruncated {
                    slot_id: model.to_string(),
                },
                "output_truncated",
                None,
                mutated_worktree,
                total_usage,
                turns_used,
                verify_ms,
                redaction_hits,
                redaction_categories,
            ));
        }

        let assistant_calls = (!step.tool_calls.is_empty()).then(|| step.tool_calls.clone());
        messages.push(ToolChatMessage::assistant(
            step.content.clone(),
            assistant_calls,
        ));

        if !step.tool_calls.is_empty() {
            for (idx, call) in step.tool_calls.iter().enumerate() {
                if idx >= MAX_TOOL_CALLS_PER_TURN {
                    let err_json = json!({
                        "ok": false,
                        "error": format!(
                            "exceeded maximum of {MAX_TOOL_CALLS_PER_TURN} tool calls per turn"
                        )
                    });
                    messages.push(ToolChatMessage::tool_result(
                        call.id.clone(),
                        err_json.to_string(),
                    ));
                    continue;
                }

                let tool_output = match dispatch_tool_call(
                    call,
                    &canon_wt,
                    &normalized_owned,
                    verify_cmd_opt,
                    cfg,
                    deadline,
                    cancel,
                    &mut edits_applied,
                    &mut mutated_worktree,
                    &mut dirty_since_last_verify,
                    &mut verify_runs,
                    &mut verify_passed,
                    &mut verify_ms,
                    &mut last_verify_signature,
                    &mut redaction_hits,
                    &mut redaction_categories,
                ) {
                    Ok(val) => val,
                    Err(PoolError::Cancelled) => {
                        return Err(build_err(
                            PoolError::Cancelled,
                            "killed",
                            None,
                            mutated_worktree,
                            total_usage,
                            turns_used,
                            verify_ms,
                            redaction_hits,
                            redaction_categories,
                        ));
                    }
                    Err(err) => json!({
                        "ok": false,
                        "error": err.to_string()
                    }),
                };

                messages.push(ToolChatMessage::tool_result(
                    call.id.clone(),
                    tool_output.to_string(),
                ));
            }
            continue;
        }

        // Model returned no tool calls: check edit & verification invariants before finishing.
        if edits_applied == 0 {
            if !nudged_no_edits && turn < max_turns {
                nudged_no_edits = true;
                messages.push(ToolChatMessage::user(
                    "No edits have been applied yet. Use edit_file to make the required changes in ownedFiles.",
                ));
                continue;
            }
            return Err(build_err(
                PoolError::Worktree("writer finished without applying any edits".into()),
                "no_edits",
                None,
                mutated_worktree,
                total_usage,
                turns_used,
                verify_ms,
                redaction_hits,
                redaction_categories,
            ));
        }

        if let Some(vcmd) = verify_cmd_opt {
            if dirty_since_last_verify {
                let now_v = Instant::now();
                if now_v >= deadline {
                    return Err(build_err(
                        PoolError::Timeout,
                        "timeout",
                        None,
                        mutated_worktree,
                        total_usage,
                        turns_used,
                        verify_ms,
                        redaction_hits,
                        redaction_categories,
                    ));
                }
                let rem_ms = deadline.saturating_duration_since(now_v).as_millis() as u64;
                let v_timeout = cfg.verify_timeout_ms.min(rem_ms.max(100));
                let out = match execute_verify_command(&canon_wt, vcmd, v_timeout, cancel) {
                    Ok(o) => o,
                    Err(PoolError::Cancelled) => {
                        return Err(build_err(
                            PoolError::Cancelled,
                            "killed",
                            None,
                            mutated_worktree,
                            total_usage,
                            turns_used,
                            verify_ms,
                            redaction_hits,
                            redaction_categories,
                        ));
                    }
                    Err(err) => {
                        return Err(build_err(
                            err,
                            "verify_failed",
                            None,
                            mutated_worktree,
                            total_usage,
                            turns_used,
                            verify_ms,
                            redaction_hits,
                            redaction_categories,
                        ));
                    }
                };
                verify_runs += 1;
                verify_ms = verify_ms.saturating_add(out.elapsed_ms);
                verify_passed = out.ok;
                dirty_since_last_verify = false;

                if !out.ok {
                    let sig =
                        first_error_signature(&out.redacted_output, out.exit_code, out.timed_out);
                    last_verify_signature = Some(sig.clone());
                    if turn < max_turns && Instant::now() < deadline {
                        messages.push(ToolChatMessage::user(format!(
                            "Verification failed (exit_code={:?}, timed_out={}). Fix the issue in ownedFiles and re-verify:\n{}",
                            out.exit_code, out.timed_out, out.redacted_output
                        )));
                        continue;
                    }
                    return Err(build_err(
                        PoolError::Worktree(format!("verification failed: {sig}")),
                        "verify_failed",
                        Some(sig),
                        mutated_worktree,
                        total_usage,
                        turns_used,
                        verify_ms,
                        redaction_hits,
                        redaction_categories,
                    ));
                }
            } else if !verify_passed {
                let sig = last_verify_signature
                    .clone()
                    .unwrap_or_else(|| "verify_failed".to_string());
                return Err(build_err(
                    PoolError::Worktree(format!("verification failed: {sig}")),
                    "verify_failed",
                    Some(sig),
                    mutated_worktree,
                    total_usage,
                    turns_used,
                    verify_ms,
                    redaction_hits,
                    redaction_categories,
                ));
            }
        }

        let text = step
            .content
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("Applied {edits_applied} edit(s) in {turns_used} turn(s)."));

        return Ok(HttpWriterOutcome {
            text,
            model: last_model,
            finish_reason: step.finish_reason,
            usage: total_usage,
            turns_used,
            edits_applied,
            verify_runs,
            verify_passed,
            latency_ms: t0.elapsed().as_millis() as u64,
            verify_ms,
            redaction_hits,
            redaction_categories,
            prefix_hash,
            prefix_bytes,
        });
    }

    Err(build_err(
        PoolError::Worktree(format!("writer exceeded max_turns ({max_turns})")),
        "max_turns_exceeded",
        last_verify_signature,
        mutated_worktree,
        total_usage,
        turns_used,
        verify_ms,
        redaction_hits,
        redaction_categories,
    ))
}

fn classify_pool_error(err: &PoolError) -> &'static str {
    match err {
        PoolError::Timeout => "timeout",
        PoolError::Cancelled => "killed",
        PoolError::L0SecretBlocked { .. } => "l0_rejected",
        PoolError::Http {
            status: Some(429), ..
        } => "rate_limited_429",
        PoolError::Http {
            status: Some(401 | 403),
            ..
        } => "auth_error",
        PoolError::Http {
            status: Some(_), ..
        } => "http_error",
        PoolError::Http { status: None, .. } | PoolError::Tls(_) => "network_error",
        PoolError::InvalidResponse(_) | PoolError::EmptyOutput { .. } => "invalid_response",
        PoolError::OutputTruncated { .. } => "output_truncated",
        _ => "provider_error",
    }
}

fn record_redaction(
    hits_acc: &mut u32,
    cats_acc: &mut Vec<String>,
    hits: usize,
    categories: &[&'static str],
) {
    *hits_acc = hits_acc.saturating_add(hits.min(u32::MAX as usize) as u32);
    for &cat in categories {
        if !cats_acc.iter().any(|existing| existing == cat) {
            cats_acc.push(cat.to_string());
        }
    }
    cats_acc.sort();
}

fn pack_initial_user_message(
    canon_wt: &Path,
    normalized_owned: &[String],
    has_verify: bool,
    clean_prompt: &str,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> String {
    let mut out = String::new();
    out.push_str("ownedFiles:\n");
    for rel in normalized_owned {
        out.push_str("- ");
        out.push_str(rel);
        out.push('\n');
    }
    if has_verify {
        out.push_str("\nVerification: run_verify() is enabled. Call it after applying edits.\n");
    }
    out.push_str("\nInitial ownedFiles snapshots:\n");

    let mut total_packed_bytes = 0usize;
    for rel in normalized_owned {
        out.push_str("\n--- ");
        out.push_str(rel);
        out.push_str(" ---\n");

        let Ok((_, target_path)) = resolve_safe_worktree_path(canon_wt, rel, false) else {
            out.push_str("[skipped unsafe target]\n");
            continue;
        };

        let meta = match fs::symlink_metadata(&target_path) {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                out.push_str("[does not exist yet - create with edit_file(mode=\"write\")]\n");
                continue;
            }
            Err(_) => {
                out.push_str("[skipped unsafe target]\n");
                continue;
            }
        };

        if is_symlink_or_reparse(&meta) || !meta.file_type().is_file() {
            out.push_str("[skipped unsafe target]\n");
            continue;
        }

        let Ok(bytes) = fs::read(&target_path) else {
            out.push_str("[skipped unsafe target]\n");
            continue;
        };
        if bytes.contains(&0) {
            out.push_str("[binary or non-UTF8 file]\n");
            continue;
        }
        let Ok(content) = String::from_utf8(bytes) else {
            out.push_str("[binary or non-UTF8 file]\n");
            continue;
        };

        let byte_len = content.len();
        let line_count = content.lines().count();
        if byte_len > MAX_INITIAL_FILE_BYTES
            || total_packed_bytes.saturating_add(byte_len) > MAX_INITIAL_TOTAL_BYTES
        {
            out.push_str(&format!(
                "[exists, {line_count} lines, {byte_len} bytes - use read_file to inspect]\n"
            ));
            continue;
        }

        let scan = scan_outbound_text(&content, policy);
        if scan.hits > 0 {
            match policy {
                OutboundSecretPolicy::Block => {
                    out.push_str("[inline preview blocked by L0 secret guard]\n");
                    continue;
                }
                OutboundSecretPolicy::Redact => {
                    record_redaction(
                        redaction_hits,
                        redaction_categories,
                        scan.hits,
                        &scan.categories,
                    );
                    let redacted = scan.redacted_text.as_deref().unwrap_or(&content);
                    total_packed_bytes = total_packed_bytes.saturating_add(byte_len);
                    append_numbered_lines(&mut out, redacted);
                }
            }
        } else {
            total_packed_bytes = total_packed_bytes.saturating_add(byte_len);
            append_numbered_lines(&mut out, &content);
        }
    }

    out.push_str("\nTask:\n");
    out.push_str(clean_prompt);
    out
}

fn append_numbered_lines(dst: &mut String, text: &str) {
    for (idx, line) in text.lines().enumerate() {
        dst.push_str(&format!("{}: {line}\n", idx + 1));
    }
}

fn is_symlink_or_reparse(meta: &fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    false
}

fn resolve_safe_worktree_path(
    canon_wt: &Path,
    raw_path: &str,
    must_exist: bool,
) -> Result<(String, PathBuf), String> {
    let norm = normalize_owned_path(raw_path).map_err(|e| e.to_string())?;
    let mut components = Vec::new();
    for comp in Path::new(&norm).components() {
        match comp {
            Component::Normal(seg) => components.push(seg),
            _ => return Err(format!("invalid path component in `{norm}`")),
        }
    }
    if components.is_empty() {
        return Err("path must not be empty".to_string());
    }

    let mut cur = canon_wt.to_path_buf();
    let mut deepest_existing = canon_wt.to_path_buf();
    let mut missing_seen = false;

    for (idx, seg) in components.iter().enumerate() {
        cur.push(seg);
        let is_last = idx + 1 == components.len();
        if missing_seen {
            continue;
        }
        match fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) {
                    return Err(format!(
                        "path `{norm}` traverses a symlink or reparse point"
                    ));
                }
                let ft = meta.file_type();
                if !ft.is_file() && !ft.is_dir() {
                    return Err(format!("path `{norm}` targets a special file"));
                }
                if !is_last && !ft.is_dir() {
                    return Err(format!("path `{norm}` traverses a non-directory"));
                }
                deepest_existing = cur.clone();
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                missing_seen = true;
            }
            Err(err) => {
                return Err(format!("cannot inspect path `{norm}`: {err}"));
            }
        }
    }

    if must_exist {
        if missing_seen || !cur.is_file() {
            return Err(format!("file `{norm}` does not exist"));
        }
        let canon_cur = cur
            .canonicalize()
            .map_err(|e| format!("cannot canonicalize `{norm}`: {e}"))?;
        if !canon_cur.starts_with(canon_wt) {
            return Err(format!("path `{norm}` escapes worktree"));
        }
        Ok((norm, canon_cur))
    } else {
        let canon_anc = deepest_existing
            .canonicalize()
            .map_err(|e| format!("cannot canonicalize ancestor of `{norm}`: {e}"))?;
        if !canon_anc.starts_with(canon_wt) {
            return Err(format!("path `{norm}` escapes worktree"));
        }
        if !missing_seen && cur.is_dir() {
            return Err(format!("path `{norm}` is a directory"));
        }
        Ok((norm, cur))
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_tool_call(
    call: &ToolCall,
    canon_wt: &Path,
    normalized_owned: &[String],
    verify_cmd_opt: Option<&str>,
    cfg: &HttpWriterConfig,
    deadline: Instant,
    cancel: &AtomicBool,
    edits_applied: &mut usize,
    mutated_worktree: &mut bool,
    dirty_since_last_verify: &mut bool,
    verify_runs: &mut usize,
    verify_passed: &mut bool,
    verify_ms: &mut u64,
    last_verify_signature: &mut Option<String>,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> Result<Value, PoolError> {
    let args: Value = match serde_json::from_str(&call.function.arguments) {
        Ok(v) => v,
        Err(err) => {
            return Ok(json!({
                "ok": false,
                "error": format!("invalid tool arguments JSON: {err}")
            }));
        }
    };

    match call.function.name.as_str() {
        "read_file" => Ok(handle_read_file(
            canon_wt,
            &args,
            cfg.outbound_secret_policy,
            redaction_hits,
            redaction_categories,
        )),
        "edit_file" => {
            let res = handle_edit_file(canon_wt, normalized_owned, &args);
            if res.get("ok").and_then(Value::as_bool) == Some(true) {
                *edits_applied += 1;
                *mutated_worktree = true;
                *dirty_since_last_verify = true;
            }
            Ok(res)
        }
        "run_verify" => {
            let Some(vcmd) = verify_cmd_opt else {
                return Ok(json!({
                    "ok": false,
                    "error": "run_verify is not enabled for this request"
                }));
            };
            let now = Instant::now();
            if now >= deadline {
                return Ok(json!({
                    "ok": false,
                    "error": "total timeout exceeded before run_verify"
                }));
            }
            let rem_ms = deadline.saturating_duration_since(now).as_millis() as u64;
            let timeout = cfg.verify_timeout_ms.min(rem_ms.max(100));
            let out = execute_verify_command(canon_wt, vcmd, timeout, cancel)?;
            *verify_runs += 1;
            *verify_ms = verify_ms.saturating_add(out.elapsed_ms);
            *verify_passed = out.ok;
            *dirty_since_last_verify = false;
            if out.ok {
                *last_verify_signature = None;
            } else {
                *last_verify_signature = Some(first_error_signature(
                    &out.redacted_output,
                    out.exit_code,
                    out.timed_out,
                ));
            }
            Ok(json!({
                "ok": out.ok,
                "exitCode": out.exit_code,
                "timedOut": out.timed_out,
                "elapsedMs": out.elapsed_ms,
                "output": out.redacted_output
            }))
        }
        other => Ok(json!({
            "ok": false,
            "error": format!("unknown tool `{other}`")
        })),
    }
}

fn handle_read_file(
    canon_wt: &Path,
    args: &Value,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> Value {
    let Some(raw_path) = args.get("path").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "missing required string parameter `path`"});
    };

    let start_line: usize = match args.get("start_line") {
        None | Some(Value::Null) => 1,
        Some(v) => match v.as_u64() {
            Some(n) if n >= 1 => n.min(usize::MAX as u64) as usize,
            _ => return json!({"ok": false, "error": "start_line must be an integer >= 1"}),
        },
    };

    let end_line_opt: Option<usize> = match args.get("end_line") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_u64() {
            Some(n) if n >= 1 => Some(n.min(usize::MAX as u64) as usize),
            _ => return json!({"ok": false, "error": "end_line must be an integer >= 1"}),
        },
    };

    if let Some(end_line) = end_line_opt
        && end_line < start_line
    {
        return json!({"ok": false, "error": "end_line must be >= start_line"});
    }

    let (norm, target) = match resolve_safe_worktree_path(canon_wt, raw_path, true) {
        Ok(pair) => pair,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };

    let bytes = match fs::read(&target) {
        Ok(b) => b,
        Err(err) => return json!({"ok": false, "error": format!("failed to read `{norm}`: {err}")}),
    };
    if bytes.contains(&0) {
        return json!({"ok": false, "error": format!("`{norm}` appears to be a binary file")});
    }
    let text = match String::from_utf8(bytes) {
        Ok(s) => s,
        Err(_) => return json!({"ok": false, "error": format!("`{norm}` is not valid UTF-8")}),
    };

    let lines: Vec<&str> = text.lines().collect();
    let total_lines = lines.len();
    if total_lines == 0 || start_line > total_lines {
        return json!({
            "ok": true,
            "path": norm,
            "startLine": start_line,
            "endLine": 0,
            "totalLines": total_lines,
            "truncated": false,
            "content": ""
        });
    }

    let max_window_end = start_line.saturating_add(MAX_READ_LINES).saturating_sub(1);
    let requested_end = end_line_opt.unwrap_or(max_window_end);
    let clamped_end = requested_end.min(max_window_end).min(total_lines);
    let mut truncated =
        requested_end > max_window_end || (end_line_opt.is_none() && total_lines > clamped_end);

    let mut output = String::new();
    let mut actual_end = start_line.saturating_sub(1);
    for line_no in start_line..=clamped_end {
        let formatted = format!("{line_no}: {}\n", lines[line_no - 1]);
        if !output.is_empty() && output.len() + formatted.len() > MAX_READ_BYTES {
            truncated = true;
            break;
        }
        if output.is_empty() && formatted.len() > MAX_READ_BYTES {
            let cut = floor_char_boundary(&formatted, MAX_READ_BYTES);
            output.push_str(&formatted[..cut]);
            actual_end = line_no;
            truncated = true;
            break;
        }
        output.push_str(&formatted);
        actual_end = line_no;
    }

    let scan = scan_outbound_text(&output, policy);
    if scan.hits > 0 {
        match policy {
            OutboundSecretPolicy::Block => {
                return json!({
                    "ok": false,
                    "error": "read_file blocked by L0 secret guard"
                });
            }
            OutboundSecretPolicy::Redact => {
                record_redaction(
                    redaction_hits,
                    redaction_categories,
                    scan.hits,
                    &scan.categories,
                );
                if let Some(redacted) = scan.redacted_text {
                    output = redacted;
                }
            }
        }
    }

    json!({
        "ok": true,
        "path": norm,
        "startLine": start_line,
        "endLine": actual_end,
        "totalLines": total_lines,
        "truncated": truncated,
        "content": output
    })
}

fn handle_edit_file(canon_wt: &Path, normalized_owned: &[String], args: &Value) -> Value {
    let Some(raw_path) = args.get("path").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "missing required string parameter `path`"});
    };
    let Some(mode) = args.get("mode").and_then(Value::as_str) else {
        return json!({"ok": false, "error": "missing required string parameter `mode`"});
    };

    let norm = match normalize_owned_path(raw_path) {
        Ok(n) => n,
        Err(err) => return json!({"ok": false, "error": err.to_string()}),
    };
    if !is_owned_match(&norm, normalized_owned) {
        return json!({
            "ok": false,
            "error": format!("path `{norm}` is outside ownedFiles")
        });
    }

    let (_, target) = match resolve_safe_worktree_path(canon_wt, &norm, false) {
        Ok(pair) => pair,
        Err(msg) => return json!({"ok": false, "error": msg}),
    };

    match mode {
        "replace" => {
            let Some(old_text) = args.get("old_text").and_then(Value::as_str) else {
                return json!({"ok": false, "error": "mode='replace' requires `old_text`"});
            };
            let Some(new_text) = args.get("new_text").and_then(Value::as_str) else {
                return json!({"ok": false, "error": "mode='replace' requires `new_text`"});
            };
            if old_text.is_empty() {
                return json!({"ok": false, "error": "`old_text` must not be empty"});
            }
            if old_text.contains('\0') || new_text.contains('\0') {
                return json!({"ok": false, "error": "NUL bytes are not allowed in edit_file"});
            }
            if contains_lazy_placeholder(new_text) {
                return json!({
                    "ok": false,
                    "error": "rejected lazy placeholder in `new_text`; write complete code"
                });
            }
            if !target.is_file() {
                return json!({
                    "ok": false,
                    "error": format!("file `{norm}` does not exist; use mode='write' to create it")
                });
            }
            let bytes = match fs::read(&target) {
                Ok(b) => b,
                Err(err) => {
                    return json!({"ok": false, "error": format!("failed to read `{norm}`: {err}")});
                }
            };
            if bytes.contains(&0) {
                return json!({"ok": false, "error": format!("`{norm}` is a binary file")});
            }
            let existing = match String::from_utf8(bytes) {
                Ok(s) => s,
                Err(_) => {
                    return json!({"ok": false, "error": format!("`{norm}` is not valid UTF-8")});
                }
            };

            let mut eff_old = old_text.to_string();
            let mut eff_new = new_text.to_string();
            let mut count = existing.matches(&eff_old).count();
            if count == 0 && existing.contains("\r\n") && !old_text.contains("\r\n") {
                let crlf_old = normalize_lf_to_crlf(old_text);
                let crlf_count = existing.matches(&crlf_old).count();
                if crlf_count > 0 {
                    eff_old = crlf_old;
                    eff_new = normalize_lf_to_crlf(new_text);
                    count = crlf_count;
                }
            }

            if count == 0 {
                return json!({
                    "ok": false,
                    "error": format!("`old_text` was not found in `{norm}`; call read_file to inspect exact lines")
                });
            }
            if count > 1 {
                return json!({
                    "ok": false,
                    "error": format!("`old_text` matched {count} locations in `{norm}`; include more surrounding context lines to make it unique")
                });
            }
            if eff_old == eff_new {
                return json!({
                    "ok": false,
                    "error": "no-op replace: `old_text` and `new_text` are identical"
                });
            }

            let updated = existing.replacen(&eff_old, &eff_new, 1);
            if let Err(msg) = atomic_write_file(&target, updated.as_bytes()) {
                return json!({"ok": false, "error": msg});
            }
            json!({
                "ok": true,
                "path": norm,
                "mode": "replace",
                "totalLines": updated.lines().count()
            })
        }
        "write" => {
            let Some(content) = args.get("content").and_then(Value::as_str) else {
                return json!({"ok": false, "error": "mode='write' requires `content`"});
            };
            if content.trim().is_empty() {
                return json!({"ok": false, "error": "`content` must not be blank"});
            }
            if content.contains('\0') {
                return json!({"ok": false, "error": "NUL bytes are not allowed in edit_file"});
            }
            if contains_lazy_placeholder(content) {
                return json!({
                    "ok": false,
                    "error": "rejected lazy placeholder in `content`; write complete code"
                });
            }
            if target.exists() {
                let bytes = match fs::read(&target) {
                    Ok(b) => b,
                    Err(err) => {
                        return json!({"ok": false, "error": format!("failed to read existing `{norm}`: {err}")});
                    }
                };
                if bytes.contains(&0) {
                    return json!({"ok": false, "error": format!("`{norm}` is a binary file")});
                }
                let existing = match String::from_utf8(bytes) {
                    Ok(s) => s,
                    Err(_) => {
                        return json!({"ok": false, "error": format!("`{norm}` is not valid UTF-8")});
                    }
                };
                let existing_lines = existing.lines().count();
                if existing_lines > MAX_FULL_WRITE_EXISTING_LINES {
                    return json!({
                        "ok": false,
                        "error": format!(
                            "`{norm}` has {existing_lines} lines (> {MAX_FULL_WRITE_EXISTING_LINES}); use mode='replace' instead of full write"
                        )
                    });
                }
            } else if let Some(parent) = target.parent()
                && let Err(err) = fs::create_dir_all(parent)
            {
                return json!({
                    "ok": false,
                    "error": format!("failed to create parent directory for `{norm}`: {err}")
                });
            }

            if let Err(msg) = atomic_write_file(&target, content.as_bytes()) {
                return json!({"ok": false, "error": msg});
            }
            json!({
                "ok": true,
                "path": norm,
                "mode": "write",
                "totalLines": content.lines().count()
            })
        }
        other => json!({
            "ok": false,
            "error": format!("invalid mode `{other}`; expected 'replace' or 'write'")
        }),
    }
}

fn contains_lazy_placeholder(text: &str) -> bool {
    const PHRASES: &[&str] = &[
        "unchanged",
        "omitted",
        "existing code",
        "rest of file",
        "same as before",
        "省略",
        "保持不变",
        "其余不变",
    ];
    for raw_line in text.lines() {
        let trimmed = raw_line.trim();
        if matches!(trimmed, "// ..." | "/* ... */" | "# ..." | "...") {
            return true;
        }
        let is_comment = trimmed.starts_with("//")
            || trimmed.starts_with("/*")
            || trimmed.starts_with('#')
            || trimmed.starts_with("--");
        if is_comment && trimmed.contains("...") {
            let lower = trimmed.to_lowercase();
            if PHRASES.iter().any(|p| lower.contains(p)) {
                return true;
            }
        }
    }
    false
}

fn normalize_lf_to_crlf(s: &str) -> String {
    s.replace("\r\n", "\n").replace('\n', "\r\n")
}

fn atomic_write_file(target: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = target
        .parent()
        .ok_or_else(|| "target path has no parent directory".to_string())?;
    let mut tmp =
        NamedTempFile::new_in(parent).map_err(|e| format!("failed to create temp file: {e}"))?;
    tmp.write_all(bytes)
        .map_err(|e| format!("failed to write temp file: {e}"))?;
    tmp.flush()
        .map_err(|e| format!("failed to flush temp file: {e}"))?;
    tmp.persist(target)
        .map_err(|e| format!("failed to persist file: {}", e.error))?;
    Ok(())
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

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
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

fn first_error_signature(text: &str, exit_code: Option<i32>, timed_out: bool) -> String {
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
    use tempfile::TempDir;

    #[test]
    fn build_writer_tools_toggles_run_verify() {
        let without = build_writer_tools(false);
        assert_eq!(without.len(), 2);
        assert_eq!(without[0]["function"]["name"], "read_file");
        assert_eq!(without[1]["function"]["name"], "edit_file");

        let with = build_writer_tools(true);
        assert_eq!(with.len(), 3);
        assert_eq!(with[2]["function"]["name"], "run_verify");
    }

    #[test]
    fn lazy_placeholder_detector_catches_placeholders_and_allows_real_code() {
        for bad in [
            "fn a() {}\n// ...\nfn b() {}",
            "/* ... */",
            "  # ...  ",
            "...",
            "// ... unchanged",
            "/* ... existing code */",
            "# ... rest of file",
            "-- ... same as before",
            "// ... 省略其余代码",
            "// ... 保持不变",
            "# ... 其余不变",
        ] {
            assert!(
                contains_lazy_placeholder(bad),
                "expected placeholder detection for `{bad}`"
            );
        }

        for good in [
            "fn main() {\n    let range = 1..=10;\n    println!(\"{range:?}\");\n}",
            "// normal comment without ellipsis",
            "let ellipsis = \"...\";",
        ] {
            assert!(
                !contains_lazy_placeholder(good),
                "unexpected placeholder detection for `{good}`"
            );
        }
    }

    #[test]
    fn resolve_safe_worktree_path_blocks_escapes_and_git_paths() {
        let dir = TempDir::new().unwrap();
        let canon = dir.path().canonicalize().unwrap();
        assert!(resolve_safe_worktree_path(&canon, "../outside.txt", false).is_err());
        assert!(resolve_safe_worktree_path(&canon, "/etc/passwd", false).is_err());
        assert!(resolve_safe_worktree_path(&canon, ".git/config", false).is_err());
        assert!(resolve_safe_worktree_path(&canon, "missing.rs", true).is_err());
        assert!(resolve_safe_worktree_path(&canon, "src/new.rs", false).is_ok());

        #[cfg(unix)]
        {
            let outside = TempDir::new().unwrap();
            let outside_file = outside.path().join("secret.txt");
            fs::write(&outside_file, "secret").unwrap();
            std::os::unix::fs::symlink(&outside_file, canon.join("link.txt")).unwrap();
            assert!(resolve_safe_worktree_path(&canon, "link.txt", false).is_err());
            assert!(resolve_safe_worktree_path(&canon, "link.txt", true).is_err());
        }
    }

    #[test]
    fn edit_file_replace_handles_crlf_and_rejects_missing_non_unique_and_noop() {
        let dir = TempDir::new().unwrap();
        let canon = dir.path().canonicalize().unwrap();
        let target = canon.join("sample.txt");
        fs::write(&target, "alpha\r\nbeta\r\ngamma\r\nbeta\r\n").unwrap();
        let owned = vec!["sample.txt".to_string()];

        // Non-unique match
        let dup = handle_edit_file(
            &canon,
            &owned,
            &json!({
                "path": "sample.txt",
                "mode": "replace",
                "old_text": "beta",
                "new_text": "BETA"
            }),
        );
        assert_eq!(dup["ok"], false);

        // Missing match
        let missing = handle_edit_file(
            &canon,
            &owned,
            &json!({
                "path": "sample.txt",
                "mode": "replace",
                "old_text": "delta",
                "new_text": "DELTA"
            }),
        );
        assert_eq!(missing["ok"], false);

        // No-op replace
        let noop = handle_edit_file(
            &canon,
            &owned,
            &json!({
                "path": "sample.txt",
                "mode": "replace",
                "old_text": "alpha\nbeta",
                "new_text": "alpha\nbeta"
            }),
        );
        assert_eq!(noop["ok"], false);

        // CRLF fallback with LF inputs preserves CRLF and does not create \r\r\n
        let ok = handle_edit_file(
            &canon,
            &owned,
            &json!({
                "path": "sample.txt",
                "mode": "replace",
                "old_text": "alpha\nbeta",
                "new_text": "alpha\nBETA"
            }),
        );
        assert_eq!(ok["ok"], true);
        let updated = fs::read_to_string(&target).unwrap();
        assert_eq!(updated, "alpha\r\nBETA\r\ngamma\r\nbeta\r\n");
        assert!(!updated.contains("\r\r\n"));
    }

    #[test]
    fn edit_file_write_enforces_300_line_guard_and_owned_scope() {
        let dir = TempDir::new().unwrap();
        let canon = dir.path().canonicalize().unwrap();
        let owned = vec!["big.txt".to_string(), "nested/new.txt".to_string()];

        // Out-of-scope rejection
        let oos = handle_edit_file(
            &canon,
            &owned,
            &json!({
                "path": "other.txt",
                "mode": "write",
                "content": "hello\n"
            }),
        );
        assert_eq!(oos["ok"], false);
        assert!(!canon.join("other.txt").exists());

        // > 300-line existing file guard
        let big_content: String = (1..=301).map(|i| format!("line {i}\n")).collect();
        fs::write(canon.join("big.txt"), &big_content).unwrap();
        let rejected = handle_edit_file(
            &canon,
            &owned,
            &json!({
                "path": "big.txt",
                "mode": "write",
                "content": "rewritten\n"
            }),
        );
        assert_eq!(rejected["ok"], false);
        assert_eq!(
            fs::read_to_string(canon.join("big.txt")).unwrap(),
            big_content
        );

        // Creating new nested file succeeds
        let created = handle_edit_file(
            &canon,
            &owned,
            &json!({
                "path": "nested/new.txt",
                "mode": "write",
                "content": "fn ok() {}\n"
            }),
        );
        assert_eq!(created["ok"], true);
        assert_eq!(
            fs::read_to_string(canon.join("nested/new.txt")).unwrap(),
            "fn ok() {}\n"
        );
    }

    #[test]
    fn read_file_clamps_window_and_enforces_l0_secret_policy() {
        let dir = TempDir::new().unwrap();
        let canon = dir.path().canonicalize().unwrap();

        let many_lines: String = (1..=450).map(|i| format!("row-{i}\n")).collect();
        fs::write(canon.join("many.txt"), &many_lines).unwrap();

        let mut hits = 0u32;
        let mut cats = Vec::new();
        let res = handle_read_file(
            &canon,
            &json!({"path": "many.txt", "start_line": 1, "end_line": 450}),
            OutboundSecretPolicy::Block,
            &mut hits,
            &mut cats,
        );
        assert_eq!(res["ok"], true);
        assert_eq!(res["startLine"], 1);
        assert_eq!(res["endLine"], MAX_READ_LINES);
        assert_eq!(res["totalLines"], 450);
        assert_eq!(res["truncated"], true);

        let synthetic_key = concat!("sk-", "1234567890abcdef");
        fs::write(
            canon.join("secret.txt"),
            format!("token = {synthetic_key}\n"),
        )
        .unwrap();

        let blocked = handle_read_file(
            &canon,
            &json!({"path": "secret.txt"}),
            OutboundSecretPolicy::Block,
            &mut hits,
            &mut cats,
        );
        assert_eq!(blocked["ok"], false);
        assert!(!blocked.to_string().contains(synthetic_key));

        let redacted = handle_read_file(
            &canon,
            &json!({"path": "secret.txt"}),
            OutboundSecretPolicy::Redact,
            &mut hits,
            &mut cats,
        );
        assert_eq!(redacted["ok"], true);
        assert!(hits >= 1);
        assert!(cats.iter().any(|c| c == "openai_api_key"));
        assert!(
            !redacted["content"]
                .as_str()
                .unwrap()
                .contains(synthetic_key)
        );
    }

    #[test]
    fn execute_verify_command_handles_success_failure_and_l0_block() {
        let dir = TempDir::new().unwrap();
        let canon = dir.path().canonicalize().unwrap();
        let cancel = AtomicBool::new(false);

        let ok = execute_verify_command(&canon, "echo verify-ok", 5_000, &cancel).unwrap();
        assert!(ok.ok);
        assert_eq!(ok.exit_code, Some(0));
        assert!(!ok.timed_out);
        assert!(ok.redacted_output.contains("verify-ok"));

        #[cfg(windows)]
        let fail_cmd = "echo out-line & echo err-line 1>&2 & exit /b 2";
        #[cfg(not(windows))]
        let fail_cmd = "echo out-line; echo err-line >&2; exit 2";

        let fail = execute_verify_command(&canon, fail_cmd, 5_000, &cancel).unwrap();
        assert!(!fail.ok);
        assert_eq!(fail.exit_code, Some(2));
        assert!(!fail.timed_out);
        assert!(fail.redacted_output.contains("out-line"));
        assert!(fail.redacted_output.contains("err-line"));

        let blocked = execute_verify_command(&canon, "git reset --hard", 5_000, &cancel);
        assert!(matches!(blocked, Err(PoolError::InvalidRequest(_))));
    }
}
