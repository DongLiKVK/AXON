//! Constrained OpenAI Function-Calling writer loop inside an isolated detached Git worktree.
//!
//! Provides strict path confinement, `ownedFiles` scope enforcement, lazy-placeholder rejection,
//! L0 secret scanning/redaction, and bounded verification command execution.

#[path = "budget.rs"]
mod budget;
#[path = "http_writer_fold.rs"]
pub mod fold;
#[path = "http_writer_guard.rs"]
pub mod guard;
#[path = "http_writer_search.rs"]
pub mod search;
#[path = "http_writer_symbols.rs"]
pub mod symbols;
#[path = "http_writer_tools.rs"]
mod tools;
#[path = "turns.rs"]
mod turns;
#[path = "http_writer_verify.rs"]
#[doc(hidden)]
pub mod verify;

pub use tools::build_writer_tools;
pub(crate) use tools::{apply_read_delta_cache, handle_read_file, read_file_tool_schema};
pub use verify::{VerifyRunOutput, execute_verify_command, execute_verify_command_with_target_dir};

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axon_core::sha256_hex;
use axon_provider::UsageReport;
use axon_security::l0_command::check_shell_command;
use axon_security::l0_redact::{OutboundSecretPolicy, scan_outbound_text};
use serde_json::{Value, json};

use crate::worktree::validate_owned_files;
use axon_pool_transport::PoolError;
use axon_pool_transport::http::{
    ToolCall, ToolCallResult, ToolChatMessage, accumulate_usage,
    post_openai_chat_with_tools_with_effort,
};
use tools::{dispatch_tool_call, is_symlink_or_reparse, resolve_safe_worktree_path};
use verify::first_error_signature;

#[cfg(test)]
use tools::{MAX_READ_LINES, contains_lazy_placeholder, handle_edit_file};

pub const DEFAULT_INITIAL_FILE_BYTES: usize = 48 * 1024;
pub const DEFAULT_INITIAL_TOTAL_BYTES: usize = 96 * 1024;
pub const HARD_MAX_INITIAL_FILE_BYTES: usize = 128 * 1024;
pub const HARD_MAX_INITIAL_TOTAL_BYTES: usize = 256 * 1024;
const MAX_TOOL_CALLS_PER_TURN: usize = 16;

pub(crate) fn effective_readonly_tool_secret_policy(
    policy: OutboundSecretPolicy,
) -> OutboundSecretPolicy {
    match policy {
        OutboundSecretPolicy::Block => OutboundSecretPolicy::TieredRedact,
        other => other,
    }
}

fn effective_initial_budgets(file_max: usize, total_max: usize) -> (usize, usize) {
    let raw_file = if file_max == 0 {
        DEFAULT_INITIAL_FILE_BYTES
    } else {
        file_max
    };
    let raw_total = if total_max == 0 {
        DEFAULT_INITIAL_TOTAL_BYTES
    } else {
        total_max
    };
    let eff_total = raw_total.min(HARD_MAX_INITIAL_TOTAL_BYTES);
    let eff_file = raw_file.min(HARD_MAX_INITIAL_FILE_BYTES).min(eff_total);
    (eff_file, eff_total)
}

const FROZEN_WRITER_SYSTEM_PROMPT: &str = "\
You are a constrained code writer operating inside an isolated Git worktree.\n\
Follow these rules strictly:\n\
1. Edit ONLY files listed in ownedFiles using edit_file.\n\
2. Use file_outline, find_symbol, read_file, search_text, or list_files ONLY when the needed context is not already shown in the initial snapshots or verification snippets.\n\
3. Prefer edit_file(mode=\"replace\") or edit_file(mode=\"multi_replace\") for multiple atomic replacements in one file; use mode=\"write\" only for new files or existing files with <= 300 lines.\n\
4. Never write lazy placeholders (// ..., /* ... */, # ..., or ... unchanged).\n\
5. Never fabricate test or verification results; call run_verify when available after editing.\n\
6. Stop and return a concise summary once all edits are applied (and verified if run_verify is enabled).\n\
7. When ownedFiles snapshots are already complete, skip read_file and emit edit_file (plus run_verify in the same turn) directly on Turn 1.";

/// Configuration for [`run_http_tool_writer`].
#[derive(Debug, Clone)]
pub struct HttpWriterConfig {
    pub max_turns: usize,
    pub max_tokens_per_turn: Option<u32>,
    pub total_timeout_ms: u64,
    pub verify_command: Option<String>,
    pub verify_timeout_ms: u64,
    pub cargo_target_dir: Option<PathBuf>,
    pub reference_files: Vec<String>,
    pub reference_files_max_count: usize,
    pub reference_files_max_bytes: usize,
    pub initial_file_max_bytes: usize,
    pub initial_total_max_bytes: usize,
    pub read_delta_enabled: bool,
    pub reasoning_effort: Option<String>,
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
            cargo_target_dir: None,
            reference_files: Vec::new(),
            reference_files_max_count: 8,
            reference_files_max_bytes: MAX_REFERENCE_TOTAL_BYTES,
            initial_file_max_bytes: DEFAULT_INITIAL_FILE_BYTES,
            initial_total_max_bytes: DEFAULT_INITIAL_TOTAL_BYTES,
            read_delta_enabled: true,
            reasoning_effort: None,
            outbound_secret_policy: OutboundSecretPolicy::Block,
        }
    }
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
    pub verify_output: Option<String>,
    pub failure_reason: &'static str,
    pub usage: UsageReport,
    pub turns_used: usize,
    pub latency_ms: u64,
    pub verify_ms: u64,
    pub redaction_hits: u32,
    pub redaction_categories: Vec<String>,
}

pub(super) struct WriterState {
    t0: Instant,
    total_usage: UsageReport,
    turns_used: usize,
    pub(super) edits_applied: usize,
    pub(super) verify_runs: usize,
    pub(super) verify_passed: bool,
    pub(super) verify_ms: u64,
    pub(super) mutated_worktree: bool,
    pub(super) dirty_since_last_verify: bool,
    pub(super) last_verify_signature: Option<String>,
    pub(super) last_verify_output: Option<String>,
    pub(super) redaction_hits: u32,
    pub(super) redaction_categories: Vec<String>,
    pub(super) read_cache: std::collections::BTreeMap<(String, usize, Option<usize>), String>,
}

impl WriterState {
    fn new() -> Self {
        Self {
            t0: Instant::now(),
            total_usage: UsageReport::unknown("no provider turns completed"),
            turns_used: 0,
            edits_applied: 0,
            verify_runs: 0,
            verify_passed: false,
            verify_ms: 0,
            mutated_worktree: false,
            dirty_since_last_verify: false,
            last_verify_signature: None,
            last_verify_output: None,
            redaction_hits: 0,
            redaction_categories: Vec::new(),
            read_cache: std::collections::BTreeMap::new(),
        }
    }
}

struct PreparedSession<'a> {
    normalized_owned: Vec<String>,
    canon_wt: PathBuf,
    verify_cmd_opt: Option<&'a str>,
    prefix_hash: Option<String>,
    prefix_bytes: u64,
    tools: Vec<Value>,
    messages: Vec<ToolChatMessage>,
    max_turns: usize,
    deadline: Instant,
}

enum TurnDisposition {
    Continue,
    Done(Box<HttpWriterOutcome>),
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
    run_http_tool_writer_with_limits(
        base_url,
        key_opt,
        extra_headers,
        model,
        prompt,
        worktree_path,
        owned_files,
        cfg,
        cancel,
        None,
        false,
    )
}

/// Enforce a checked phase's remaining allowance between provider turns.
#[allow(clippy::too_many_arguments, clippy::result_large_err)]
pub fn run_http_tool_writer_with_limits(
    base_url: &str,
    key_opt: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    prompt: &str,
    worktree_path: &Path,
    owned_files: &[String],
    cfg: &HttpWriterConfig,
    cancel: &AtomicBool,
    token_limit: Option<u64>,
    exact_model: bool,
) -> Result<HttpWriterOutcome, HttpWriterError> {
    let mut state = WriterState::new();
    let mut session = prepare_writer_session(prompt, worktree_path, owned_files, cfg, &mut state)?;
    let mut nudged_no_edits = false;
    let mut last_model = model.to_string();
    let mut loop_guard = crate::http_writer_loop::WriterLoopGuard::new();
    let mut doom_guard = guard::WriterDoomGuard::new();

    let mut spent = 0u64;
    let mut progress = turns::TurnWindow::new(session.max_turns);
    for turn in 1..=session.max_turns {
        turns::admit(&mut progress, turn, &state)?;
        let step = run_single_writer_turn(
            turn,
            base_url,
            key_opt,
            extra_headers,
            model,
            cfg,
            cancel,
            &mut session,
            &mut state,
            &mut last_model,
            (token_limit, spent),
        )?;

        check_phase_turn(
            &mut state,
            &step,
            model,
            exact_model,
            token_limit,
            &mut spent,
        )?;

        budget::check(&state, token_limit, spent, true)?;
        if !step.tool_calls.is_empty() {
            let obs =
                process_writer_tool_calls(&step.tool_calls, cfg, cancel, &mut session, &mut state)?;
            let called_verify = obs.iter().any(|o| o.tool_name == "run_verify");
            if called_verify
                && state.edits_applied > 0
                && state.verify_runs > 0
                && state.verify_passed
                && !state.dirty_since_last_verify
            {
                return Ok(verified_outcome(&state, &session, last_model));
            }
            match guard::eval_turn_guards(
                &mut doom_guard,
                &mut loop_guard,
                &step.tool_calls,
                &obs,
                session.max_turns.saturating_sub(turn),
                state.edits_applied,
                session.verify_cmd_opt.is_some() && state.dirty_since_last_verify,
            ) {
                guard::GuardAction::Continue => {}
                guard::GuardAction::InjectHint(m) => {
                    session.messages.push(ToolChatMessage::user(m));
                }
                guard::GuardAction::AbortDoomLoop {
                    reason,
                    signature,
                    detail,
                } => {
                    let sig = guard::resolve_abort_signature(
                        reason,
                        signature,
                        state.last_verify_signature.as_deref(),
                    );
                    return Err(build_writer_error(
                        &state,
                        PoolError::Worktree(detail),
                        reason,
                        sig,
                    ));
                }
            }
            continue;
        }

        match finalize_no_tool_turn(
            turn,
            &step,
            &last_model,
            cfg,
            cancel,
            &mut session,
            &mut state,
            &mut nudged_no_edits,
        )? {
            TurnDisposition::Continue => continue,
            TurnDisposition::Done(outcome) => return Ok(*outcome),
        }
    }

    let sig = state.last_verify_signature.clone();
    Err(build_writer_error(
        &state,
        PoolError::Worktree(format!("writer exceeded max_turns ({})", session.max_turns)),
        "max_turns_exceeded",
        sig,
    ))
}

#[allow(clippy::result_large_err)]
fn check_phase_turn(
    state: &mut WriterState,
    step: &ToolCallResult,
    model: &str,
    exact_model: bool,
    token_limit: Option<u64>,
    spent: &mut u64,
) -> Result<(), HttpWriterError> {
    if exact_model && step.model != model {
        return Err(build_writer_error(
            state,
            PoolError::InvalidResponse("writer response model mismatch".into()),
            "model_mismatch",
            None,
        ));
    }
    if token_limit.is_some() {
        let tokens = step.usage.total_tokens.or_else(|| {
            Some(
                step.usage
                    .prompt_tokens?
                    .saturating_add(step.usage.completion_tokens?),
            )
        });
        let Some(n) = tokens.filter(|&n| step.usage.usage_known && n > 0) else {
            state.total_usage.usage_known = false;
            return Err(build_writer_error(
                state,
                PoolError::InvalidResponse("writer token usage missing".into()),
                "unknown_usage",
                None,
            ));
        };
        *spent = spent.saturating_add(n);
        state.total_usage.total_tokens = Some(*spent);
    }

    Ok(())
}

fn verified_outcome(
    state: &WriterState,
    session: &PreparedSession<'_>,
    last_model: String,
) -> HttpWriterOutcome {
    HttpWriterOutcome {
        text: format!(
            "Applied {} edit(s) and verified passing in {} turn(s).",
            state.edits_applied, state.turns_used
        ),
        model: last_model,
        finish_reason: "verified_fast_finish".to_string(),
        usage: state.total_usage.clone(),
        turns_used: state.turns_used,
        edits_applied: state.edits_applied,
        verify_runs: state.verify_runs,
        verify_passed: state.verify_passed,
        latency_ms: state.t0.elapsed().as_millis() as u64,
        verify_ms: state.verify_ms,
        redaction_hits: state.redaction_hits,
        redaction_categories: state.redaction_categories.clone(),
        prefix_hash: session.prefix_hash.clone(),
        prefix_bytes: session.prefix_bytes,
    }
}

fn build_writer_error(
    state: &WriterState,
    error: PoolError,
    failure_reason: &'static str,
    failure_signature: Option<String>,
) -> HttpWriterError {
    HttpWriterError {
        error,
        mutated_worktree: state.mutated_worktree,
        failure_signature,
        verify_output: state.last_verify_output.clone(),
        failure_reason,
        usage: state.total_usage.clone(),
        turns_used: state.turns_used,
        latency_ms: state.t0.elapsed().as_millis() as u64,
        verify_ms: state.verify_ms,
        redaction_hits: state.redaction_hits,
        redaction_categories: state.redaction_categories.clone(),
    }
}

/// Canonical `(sha256_hex, byte_len)` of the frozen system prompt sent by HTTP writers.
pub fn frozen_writer_prefix_digest() -> (String, u64) {
    (
        sha256_hex(FROZEN_WRITER_SYSTEM_PROMPT.as_bytes()),
        FROZEN_WRITER_SYSTEM_PROMPT.len() as u64,
    )
}

#[allow(clippy::result_large_err)]
fn prepare_writer_session<'a>(
    prompt: &str,
    worktree_path: &Path,
    owned_files: &[String],
    cfg: &'a HttpWriterConfig,
    state: &mut WriterState,
) -> Result<PreparedSession<'a>, HttpWriterError> {
    let normalized_owned = validate_owned_files(owned_files)
        .map_err(|err| build_writer_error(state, err, "invalid_request", None))?;

    let canon_wt = worktree_path.canonicalize().map_err(|err| {
        build_writer_error(
            state,
            PoolError::Worktree(format!("cannot canonicalize worktree path: {err}")),
            "worktree_error",
            None,
        )
    })?;

    let verify_cmd_opt = cfg
        .verify_command
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(cmd) = verify_cmd_opt {
        let decision = check_shell_command(cmd);
        if !decision.allowed {
            return Err(build_writer_error(
                state,
                PoolError::InvalidRequest(format!(
                    "verify command blocked by L0 command guard ({:?}): {}",
                    decision.rule_id,
                    decision.reason.unwrap_or_default()
                )),
                "l0_rejected",
                None,
            ));
        }
    }

    let prompt_scan = scan_outbound_text(prompt, cfg.outbound_secret_policy);
    if prompt_scan.hits > 0 {
        record_redaction(
            &mut state.redaction_hits,
            &mut state.redaction_categories,
            prompt_scan.hits,
            &prompt_scan.categories,
        );
        if prompt_scan.is_blocked() {
            return Err(build_writer_error(
                state,
                PoolError::L0SecretBlocked {
                    hit_count: prompt_scan.hits,
                    categories: state.redaction_categories.clone(),
                },
                "l0_rejected",
                None,
            ));
        }
    }
    let clean_prompt = prompt_scan
        .redacted_text
        .unwrap_or_else(|| prompt.to_string());

    let (initial_file_max_bytes, initial_total_max_bytes) =
        effective_initial_budgets(cfg.initial_file_max_bytes, cfg.initial_total_max_bytes);
    let mut initial_user = pack_initial_user_message(
        &canon_wt,
        &normalized_owned,
        verify_cmd_opt.is_some(),
        &clean_prompt,
        initial_file_max_bytes,
        initial_total_max_bytes,
        cfg.outbound_secret_policy,
        &mut state.redaction_hits,
        &mut state.redaction_categories,
    );
    if !cfg.reference_files.is_empty() {
        let refs_block = pack_reference_snapshots(
            &canon_wt,
            &normalized_owned,
            &cfg.reference_files,
            cfg.reference_files_max_count,
            cfg.reference_files_max_bytes,
            effective_readonly_tool_secret_policy(cfg.outbound_secret_policy),
            &mut state.redaction_hits,
            &mut state.redaction_categories,
        );
        if !refs_block.is_empty() {
            if let Some(idx) = initial_user.rfind("\nTask:\n") {
                initial_user.insert_str(idx, &refs_block);
            } else {
                initial_user.push_str(&refs_block);
            }
        }
    }

    let (prefix_hash, prefix_bytes) = frozen_writer_prefix_digest();
    let prefix_hash = Some(prefix_hash);
    let tools = build_writer_tools(verify_cmd_opt.is_some());
    let messages = vec![
        ToolChatMessage::system(FROZEN_WRITER_SYSTEM_PROMPT),
        ToolChatMessage::user(initial_user),
    ];
    let max_turns = cfg.max_turns.clamp(1, 32);
    let deadline = state.t0 + Duration::from_millis(cfg.total_timeout_ms.max(500));

    Ok(PreparedSession {
        normalized_owned,
        canon_wt,
        verify_cmd_opt,
        prefix_hash,
        prefix_bytes,
        tools,
        messages,
        max_turns,
        deadline,
    })
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::result_large_err)]
fn run_single_writer_turn(
    turn: usize,
    base_url: &str,
    key_opt: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    cfg: &HttpWriterConfig,
    cancel: &AtomicBool,
    session: &mut PreparedSession<'_>,
    state: &mut WriterState,
    last_model: &mut String,
    phase_budget: (Option<u64>, u64),
) -> Result<ToolCallResult, HttpWriterError> {
    let _ = fold::fold_stale_tool_outputs(&mut session.messages, turn);
    if cancel.load(Ordering::Acquire) {
        return Err(build_writer_error(
            state,
            PoolError::Cancelled,
            "killed",
            None,
        ));
    }
    let now = Instant::now();
    if now >= session.deadline {
        return Err(build_writer_error(
            state,
            PoolError::Timeout,
            "timeout",
            None,
        ));
    }
    let remaining_ms = session.deadline.saturating_duration_since(now).as_millis() as u64;
    if remaining_ms == 0 {
        return Err(build_writer_error(
            state,
            PoolError::Timeout,
            "timeout",
            None,
        ));
    }

    let max_tokens = budget::resolve_turn_max_tokens(state, phase_budget, &session.messages, cfg.max_tokens_per_turn)?;
    let step = post_openai_chat_with_tools_with_effort(
        base_url,
        key_opt,
        extra_headers,
        model,
        &session.messages,
        &session.tools,
        max_tokens,
        cfg.reasoning_effort.as_deref(),
        remaining_ms,
        cancel,
    )
    .map_err(|err| {
        let reason = classify_pool_error(&err);
        build_writer_error(state, err, reason, None)
    })?;

    accumulate_usage(&mut state.total_usage, &step.usage, state.turns_used == 0);
    state.turns_used += 1;
    if !step.model.is_empty() {
        *last_model = step.model.clone();
    }

    if step.finish_reason.eq_ignore_ascii_case("length") {
        return Err(build_writer_error(
            state,
            PoolError::OutputTruncated {
                slot_id: model.to_string(),
            },
            "output_truncated",
            None,
        ));
    }

    let assistant_calls = (!step.tool_calls.is_empty()).then(|| step.tool_calls.clone());
    session.messages.push(
        ToolChatMessage::assistant(step.content.clone(), assistant_calls)
            .with_extra_content(step.extra_content.clone()),
    );
    Ok(step)
}

#[allow(clippy::result_large_err)]
fn process_writer_tool_calls(
    tool_calls: &[ToolCall],
    cfg: &HttpWriterConfig,
    cancel: &AtomicBool,
    session: &mut PreparedSession<'_>,
    state: &mut WriterState,
) -> Result<Vec<guard::TurnToolObservation>, HttpWriterError> {
    let mut obs = Vec::with_capacity(tool_calls.len());
    for (idx, call) in tool_calls.iter().enumerate() {
        if idx >= MAX_TOOL_CALLS_PER_TURN {
            let err_json = json!({
                "ok": false,
                "error": format!(
                    "exceeded maximum of {MAX_TOOL_CALLS_PER_TURN} tool calls per turn"
                )
            });
            obs.push(guard::TurnToolObservation::from_tool_call(
                call, &err_json, None,
            ));
            session.messages.push(ToolChatMessage::tool_result(
                call.id.clone(),
                err_json.to_string(),
            ));
            continue;
        }

        let tool_output = match dispatch_tool_call(
            call,
            &session.canon_wt,
            &session.normalized_owned,
            session.verify_cmd_opt,
            cfg,
            session.deadline,
            cancel,
            state,
        ) {
            Ok(val) => val,
            Err(PoolError::Cancelled) => {
                return Err(build_writer_error(
                    state,
                    PoolError::Cancelled,
                    "killed",
                    None,
                ));
            }
            Err(err) => json!({
                "ok": false,
                "error": err.to_string()
            }),
        };

        obs.push(guard::TurnToolObservation::from_tool_call(
            call,
            &tool_output,
            state.last_verify_signature.as_deref(),
        ));
        session.messages.push(ToolChatMessage::tool_result(
            call.id.clone(),
            tool_output.to_string(),
        ));
    }
    Ok(obs)
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::result_large_err)]
fn finalize_no_tool_turn(
    turn: usize,
    step: &ToolCallResult,
    last_model: &str,
    cfg: &HttpWriterConfig,
    cancel: &AtomicBool,
    session: &mut PreparedSession<'_>,
    state: &mut WriterState,
    nudged_no_edits: &mut bool,
) -> Result<TurnDisposition, HttpWriterError> {
    if state.edits_applied == 0 {
        if !*nudged_no_edits && turn < session.max_turns {
            *nudged_no_edits = true;
            session.messages.push(ToolChatMessage::user(
                "No edits have been applied yet. Use edit_file to make the required changes in ownedFiles.",
            ));
            return Ok(TurnDisposition::Continue);
        }
        return Err(build_writer_error(
            state,
            PoolError::Worktree("writer finished without applying any edits".into()),
            "no_edits",
            None,
        ));
    }

    if let Some(vcmd) = session.verify_cmd_opt {
        if state.dirty_since_last_verify {
            if run_final_verify(turn, vcmd, cfg, cancel, session, state)? {
                return Ok(TurnDisposition::Continue);
            }
        } else if !state.verify_passed {
            let sig = state
                .last_verify_signature
                .clone()
                .unwrap_or_else(|| "verify_failed".to_string());
            return Err(build_writer_error(
                state,
                PoolError::Worktree(format!("verification failed: {sig}")),
                "verify_failed",
                Some(sig),
            ));
        }
    }

    let text = step
        .content
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            format!(
                "Applied {} edit(s) in {} turn(s).",
                state.edits_applied, state.turns_used
            )
        });

    Ok(TurnDisposition::Done(Box::new(HttpWriterOutcome {
        text,
        model: last_model.to_string(),
        finish_reason: step.finish_reason.clone(),
        usage: state.total_usage.clone(),
        turns_used: state.turns_used,
        edits_applied: state.edits_applied,
        verify_runs: state.verify_runs,
        verify_passed: state.verify_passed,
        latency_ms: state.t0.elapsed().as_millis() as u64,
        verify_ms: state.verify_ms,
        redaction_hits: state.redaction_hits,
        redaction_categories: state.redaction_categories.clone(),
        prefix_hash: session.prefix_hash.clone(),
        prefix_bytes: session.prefix_bytes,
    })))
}

#[allow(clippy::result_large_err)]
fn run_final_verify(
    turn: usize,
    vcmd: &str,
    cfg: &HttpWriterConfig,
    cancel: &AtomicBool,
    session: &mut PreparedSession<'_>,
    state: &mut WriterState,
) -> Result<bool, HttpWriterError> {
    let now_v = Instant::now();
    if now_v >= session.deadline {
        return Err(build_writer_error(
            state,
            PoolError::Timeout,
            "timeout",
            None,
        ));
    }
    let rem_ms = session
        .deadline
        .saturating_duration_since(now_v)
        .as_millis() as u64;
    let v_timeout = cfg.verify_timeout_ms.min(rem_ms.max(100));
    let out = match execute_verify_command_with_target_dir(
        &session.canon_wt,
        vcmd,
        v_timeout,
        cfg.cargo_target_dir.as_deref(),
        cancel,
    ) {
        Ok(o) => o,
        Err(PoolError::Cancelled) => {
            return Err(build_writer_error(
                state,
                PoolError::Cancelled,
                "killed",
                None,
            ));
        }
        Err(err) => {
            return Err(build_writer_error(state, err, "verify_failed", None));
        }
    };
    state.verify_runs += 1;
    state.verify_ms = state.verify_ms.saturating_add(out.elapsed_ms);
    state.verify_passed = out.ok;
    state.dirty_since_last_verify = false;

    if !out.ok {
        let sig = first_error_signature(&out.redacted_output, out.exit_code, out.timed_out);
        state.last_verify_signature = Some(sig.clone());
        state.last_verify_output = Some(out.redacted_output.clone());
        if turn < session.max_turns && Instant::now() < session.deadline {
            let focused = verify::build_focused_verify_context(
                &session.canon_wt,
                &out.redacted_output,
                cfg.outbound_secret_policy,
            );
            let mut msg = format!(
                "Verification failed (exit_code={:?}, timed_out={}). Fix the issue in ownedFiles and re-verify:",
                out.exit_code, out.timed_out
            );
            if !focused.is_empty() {
                msg.push_str("\n\nFocused diagnostics & source context:\n");
                msg.push_str(&focused);
            }
            msg.push_str("\n\nRaw verification output:\n");
            msg.push_str(&out.redacted_output);
            session.messages.push(ToolChatMessage::user(msg));
            return Ok(true);
        }
        return Err(build_writer_error(
            state,
            PoolError::Worktree(format!("verification failed: {sig}")),
            "verify_failed",
            Some(sig),
        ));
    }
    Ok(false)
}

pub(crate) fn classify_pool_error(err: &PoolError) -> &'static str {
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

pub(crate) fn record_redaction(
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

#[allow(clippy::too_many_arguments)]
fn pack_initial_user_message(
    canon_wt: &Path,
    normalized_owned: &[String],
    has_verify: bool,
    clean_prompt: &str,
    initial_file_max_bytes: usize,
    initial_total_max_bytes: usize,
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
    let mut all_inlined = !normalized_owned.is_empty();
    for rel in normalized_owned {
        out.push_str("\n--- ");
        out.push_str(rel);
        out.push_str(" ---\n");

        let Ok((_, target_path)) = resolve_safe_worktree_path(canon_wt, rel, false) else {
            all_inlined = false;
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
                all_inlined = false;
                out.push_str("[skipped unsafe target]\n");
                continue;
            }
        };

        if is_symlink_or_reparse(&meta) || !meta.file_type().is_file() {
            all_inlined = false;
            out.push_str("[skipped unsafe target]\n");
            continue;
        }

        let Ok(bytes) = fs::read(&target_path) else {
            all_inlined = false;
            out.push_str("[skipped unsafe target]\n");
            continue;
        };
        if bytes.contains(&0) {
            all_inlined = false;
            out.push_str("[binary or non-UTF8 file]\n");
            continue;
        }
        let Ok(content) = String::from_utf8(bytes) else {
            all_inlined = false;
            out.push_str("[binary or non-UTF8 file]\n");
            continue;
        };

        let byte_len = content.len();
        let line_count = content.lines().count();
        if byte_len > initial_file_max_bytes
            || total_packed_bytes.saturating_add(byte_len) > initial_total_max_bytes
        {
            all_inlined = false;
            out.push_str(&format!(
                "[exists, {line_count} lines, {byte_len} bytes - use read_file to inspect]\n"
            ));
            continue;
        }

        let scan = scan_outbound_text(&content, policy);
        if scan.hits > 0 {
            if scan.is_blocked() {
                all_inlined = false;
                out.push_str("[inline preview blocked by L0 secret guard]\n");
                continue;
            }
            record_redaction(
                redaction_hits,
                redaction_categories,
                scan.hits,
                &scan.categories,
            );
            let redacted = scan.redacted_text.as_deref().unwrap_or(&content);
            total_packed_bytes = total_packed_bytes.saturating_add(byte_len);
            append_numbered_lines(&mut out, redacted);
        } else {
            total_packed_bytes = total_packed_bytes.saturating_add(byte_len);
            append_numbered_lines(&mut out, &content);
        }
    }

    if all_inlined {
        out.push_str(fast_path_note(has_verify));
    }

    out.push_str("\nTask:\n");
    out.push_str(clean_prompt);
    out
}

fn fast_path_note(has_verify: bool) -> &'static str {
    if has_verify {
        "\nFast-path note: all ownedFiles are shown in full above — skip read_file and emit edit_file + run_verify directly in Turn 1.\n"
    } else {
        "\nFast-path note: all ownedFiles are shown in full above — skip read_file and emit edit_file directly in Turn 1.\n"
    }
}

const MAX_REFERENCE_FILE_BYTES: usize = 16 * 1024;
const MAX_REFERENCE_TOTAL_BYTES: usize = 24 * 1024;

fn pack_reference_snapshots(
    canon_wt: &Path,
    normalized_owned: &[String],
    reference_files: &[String],
    max_count: usize,
    max_total_bytes: usize,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> String {
    let max_per_file = MAX_REFERENCE_FILE_BYTES.min(max_total_bytes);
    let mut seen = std::collections::BTreeSet::new();
    let mut out = String::new();
    let mut total_bytes = 0usize;
    let mut count = 0usize;
    for raw in reference_files {
        if count >= max_count {
            break;
        }
        let Ok(spec) = axon_pool_transport::context_pack::parse_reference_file_spec(raw) else {
            continue;
        };
        if normalized_owned.iter().any(|o| o == &spec.path)
            || !seen.insert((spec.path.clone(), spec.line_range))
        {
            continue;
        }
        let Ok((_, target)) = resolve_safe_worktree_path(canon_wt, &spec.path, false) else {
            continue;
        };
        let Ok(meta) = fs::symlink_metadata(&target) else {
            continue;
        };
        if is_symlink_or_reparse(&meta) || !meta.file_type().is_file() {
            continue;
        }
        let Ok(bytes) = fs::read(&target) else {
            continue;
        };
        if bytes.contains(&0) {
            continue;
        }
        let Ok(content) = String::from_utf8(bytes) else {
            continue;
        };
        let added = append_reference_snapshot_entry(
            &mut out,
            &spec,
            &content,
            count == 0,
            max_per_file,
            max_total_bytes.saturating_sub(total_bytes),
            policy,
            redaction_hits,
            redaction_categories,
        );
        if let Some(n) = added {
            total_bytes = total_bytes.saturating_add(n);
            count += 1;
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn append_reference_snapshot_entry(
    out: &mut String,
    spec: &axon_pool_transport::context_pack::ReferenceFileSpec,
    content: &str,
    is_first: bool,
    max_per_file: usize,
    remaining_bytes: usize,
    policy: OutboundSecretPolicy,
    redaction_hits: &mut u32,
    redaction_categories: &mut Vec<String>,
) -> Option<usize> {
    let (body, header, measured_len) = if spec.line_range.is_some() {
        let sliced =
            axon_pool_transport::context_pack::slice_reference_content(content, spec.line_range);
        let len = sliced.numbered_body.len();
        if len > max_per_file || len > remaining_bytes {
            return None;
        }
        let header = match sliced.actual_range {
            Some((s, e)) => format!("\n--- [REF] {}:{s}-{e} ---\n", spec.path),
            None => format!("\n--- [REF] {} ---\n", spec.path),
        };
        (Some(sliced.numbered_body), header, len)
    } else {
        let len = content.len();
        if len > max_per_file || len > remaining_bytes {
            return None;
        }
        (None, format!("\n--- [REF] {} ---\n", spec.path), len)
    };
    let raw_text = body.as_deref().unwrap_or(content);
    let scan = scan_outbound_text(raw_text, policy);
    let text = if scan.hits > 0 {
        if scan.is_blocked() {
            return None;
        }
        record_redaction(
            redaction_hits,
            redaction_categories,
            scan.hits,
            &scan.categories,
        );
        scan.redacted_text.as_deref().unwrap_or(raw_text)
    } else {
        raw_text
    };
    if is_first {
        out.push_str("\nRead-only referenceFiles snapshots (DO NOT edit these files):\n");
    }
    out.push_str(&header);
    if body.is_some() {
        out.push_str(text);
    } else {
        append_numbered_lines(out, text);
    }
    Some(measured_len)
}

fn append_numbered_lines(dst: &mut String, text: &str) {
    for (idx, line) in text.lines().enumerate() {
        dst.push_str(&format!("{}: {line}\n", idx + 1));
    }
}

#[cfg(test)]
mod landing_budget_tests {
    use super::budget;

    #[test]
    fn rejects_over_budget_or_unknown_writer_usage() {
        let cap = 64000;
        let planner = 2750;
        let writer = 96942;
        assert!(budget::accept(cap, &[Some(planner)]));
        assert!(!budget::accept(cap, &[Some(writer)]));
        for charges in [[Some(planner), Some(writer)], [Some(planner), None]] {
            assert_eq!(budget::allowance(cap, 1024, &charges, 0), None);
            assert!(!budget::accept(cap, &charges));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn build_writer_tools_toggles_run_verify() {
        let without = build_writer_tools(false);
        assert_eq!(without.len(), 6);
        assert_eq!(without[0]["function"]["name"], "read_file");
        assert_eq!(without[1]["function"]["name"], "edit_file");
        assert_eq!(without[2]["function"]["name"], "search_text");
        assert_eq!(without[3]["function"]["name"], "list_files");
        assert_eq!(without[4]["function"]["name"], "file_outline");
        assert_eq!(without[5]["function"]["name"], "find_symbol");

        let with = build_writer_tools(true);
        assert_eq!(with.len(), 7);
        assert_eq!(with[6]["function"]["name"], "run_verify");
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
