//! Read-only multi-turn OpenAI Function-Calling explorer engine (zero worktree, no writes).
//!
//! Exposes strictly read-only repository inspection tools (`read_file`, `search_text`,
//! `list_files`) confined to `workspace_root`, with `OutboundSecretPolicy::TieredRedact`
//! applied on read-only tool outputs while keeping high-confidence credentials hard-blocked.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axon_core::sha256_hex;
use axon_provider::UsageReport;
use axon_security::l0_redact::{OutboundSecretPolicy, scan_outbound_text};
use serde_json::{Value, json};

use crate::http_writer::{
    apply_read_delta_cache, classify_pool_error, effective_readonly_tool_secret_policy,
    handle_read_file, read_file_tool_schema, record_redaction, search,
};
use axon_pool_transport::PoolError;
use axon_pool_transport::http::{
    ToolCall, ToolCallResult, ToolChatMessage, accumulate_usage,
    post_openai_chat_with_tools_with_effort,
};

const MAX_TOOL_CALLS_PER_TURN: usize = 16;

const FROZEN_EXPLORER_SYSTEM_PROMPT: &str = "\
You are a strictly read-only repository explorer.\n\
Follow these rules:\n\
1. Use only list_files, search_text, and read_file to gather facts directly from the workspace.\n\
2. You cannot edit files or run shell commands.\n\
3. Cite exact relative `path:line` evidence for every factual claim.\n\
4. Once you have sufficient evidence, stop calling tools and return a concise, grounded answer.";

/// Configuration for [`run_http_tool_explorer`].
#[derive(Debug, Clone)]
pub struct HttpExplorerConfig {
    pub max_turns: usize,
    pub max_tokens_per_turn: Option<u32>,
    pub total_timeout_ms: u64,
    pub read_delta_enabled: bool,
    pub reasoning_effort: Option<String>,
    pub outbound_secret_policy: OutboundSecretPolicy,
}

impl Default for HttpExplorerConfig {
    fn default() -> Self {
        Self {
            max_turns: 8,
            max_tokens_per_turn: None,
            total_timeout_ms: 180_000,
            read_delta_enabled: true,
            reasoning_effort: None,
            outbound_secret_policy: OutboundSecretPolicy::Block,
        }
    }
}

/// Successful outcome of [`run_http_tool_explorer`].
#[derive(Debug, Clone)]
pub struct HttpExplorerOutcome {
    pub text: String,
    pub model: String,
    pub finish_reason: String,
    pub usage: UsageReport,
    pub turns_used: usize,
    pub tool_calls_used: usize,
    pub latency_ms: u64,
    pub redaction_hits: u32,
    pub redaction_categories: Vec<String>,
    pub prefix_hash: Option<String>,
    pub prefix_bytes: u64,
}

/// Failure outcome of [`run_http_tool_explorer`], preserving partial usage.
#[derive(Debug)]
pub struct HttpExplorerError {
    pub error: PoolError,
    pub failure_reason: &'static str,
    pub usage: UsageReport,
    pub turns_used: usize,
    pub latency_ms: u64,
    pub redaction_hits: u32,
    pub redaction_categories: Vec<String>,
}

struct ExplorerState {
    t0: Instant,
    total_usage: UsageReport,
    turns_used: usize,
    tool_calls_used: usize,
    redaction_hits: u32,
    redaction_categories: Vec<String>,
    read_cache: BTreeMap<(String, usize, Option<usize>), String>,
    last_call_sig: Option<String>,
    repeat_streak: usize,
}

impl ExplorerState {
    fn new() -> Self {
        Self {
            t0: Instant::now(),
            total_usage: UsageReport::unknown("no provider turns completed"),
            turns_used: 0,
            tool_calls_used: 0,
            redaction_hits: 0,
            redaction_categories: Vec::new(),
            read_cache: BTreeMap::new(),
            last_call_sig: None,
            repeat_streak: 0,
        }
    }
}

/// Build the strictly read-only OpenAI function-calling tool list for explorer mode.
pub fn build_explorer_tools() -> Vec<Value> {
    vec![
        read_file_tool_schema(),
        search::search_text_tool_schema(),
        search::list_files_tool_schema(),
    ]
}

/// Canonical `(sha256_hex, byte_len)` of the frozen explorer system prompt.
pub fn frozen_explorer_prefix_digest() -> (String, u64) {
    (
        sha256_hex(FROZEN_EXPLORER_SYSTEM_PROMPT.as_bytes()),
        FROZEN_EXPLORER_SYSTEM_PROMPT.len() as u64,
    )
}

fn build_explorer_error(
    state: &ExplorerState,
    error: PoolError,
    failure_reason: &'static str,
) -> HttpExplorerError {
    HttpExplorerError {
        error,
        failure_reason,
        usage: state.total_usage.clone(),
        turns_used: state.turns_used,
        latency_ms: state.t0.elapsed().as_millis() as u64,
        redaction_hits: state.redaction_hits,
        redaction_categories: state.redaction_categories.clone(),
    }
}

#[allow(clippy::result_large_err)]
fn prepare_explorer_messages(
    prompt: &str,
    workspace_root: &Path,
    cfg: &HttpExplorerConfig,
    state: &mut ExplorerState,
) -> Result<(PathBuf, Vec<ToolChatMessage>), HttpExplorerError> {
    let canon_root = workspace_root.canonicalize().map_err(|err| {
        build_explorer_error(
            state,
            PoolError::InvalidRequest(format!("cannot canonicalize workspace_root: {err}")),
            "invalid_request",
        )
    })?;
    let scan = scan_outbound_text(prompt, cfg.outbound_secret_policy);
    if scan.hits > 0 {
        record_redaction(
            &mut state.redaction_hits,
            &mut state.redaction_categories,
            scan.hits,
            &scan.categories,
        );
        if scan.is_blocked() {
            return Err(build_explorer_error(
                state,
                PoolError::L0SecretBlocked {
                    hit_count: scan.hits,
                    categories: state.redaction_categories.clone(),
                },
                "l0_rejected",
            ));
        }
    }
    let clean_prompt = scan.redacted_text.unwrap_or_else(|| prompt.to_string());
    let messages = vec![
        ToolChatMessage::system(FROZEN_EXPLORER_SYSTEM_PROMPT),
        ToolChatMessage::user(clean_prompt),
    ];
    Ok((canon_root, messages))
}

fn tool_call_signature(calls: &[ToolCall]) -> String {
    let mut parts: BTreeSet<String> = BTreeSet::new();
    for call in calls {
        parts.insert(format!(
            "{}:{}",
            call.function.name, call.function.arguments
        ));
    }
    parts.into_iter().collect::<Vec<_>>().join("|")
}

fn dispatch_explorer_tool_call(
    call: &ToolCall,
    canon_root: &Path,
    cfg: &HttpExplorerConfig,
    state: &mut ExplorerState,
) -> Value {
    let args: Value = match serde_json::from_str(&call.function.arguments) {
        Ok(v) => v,
        Err(err) => {
            return json!({
                "ok": false,
                "error": format!("invalid tool arguments JSON: {err}")
            });
        }
    };
    let tool_policy = effective_readonly_tool_secret_policy(cfg.outbound_secret_policy);
    match call.function.name.as_str() {
        "read_file" => {
            let res = handle_read_file(
                canon_root,
                &args,
                tool_policy,
                &mut state.redaction_hits,
                &mut state.redaction_categories,
            );
            apply_read_delta_cache(res, &args, cfg.read_delta_enabled, &mut state.read_cache)
        }
        "search_text" => search::handle_search_text(
            canon_root,
            &args,
            tool_policy,
            &mut state.redaction_hits,
            &mut state.redaction_categories,
        ),
        "list_files" => search::handle_list_files(canon_root, &args),
        other => json!({
            "ok": false,
            "error": format!("tool `{other}` is disabled in readonly explorer mode")
        }),
    }
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::result_large_err)]
fn run_single_explorer_turn(
    base_url: &str,
    key_opt: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    tools: &[Value],
    messages: &mut Vec<ToolChatMessage>,
    cfg: &HttpExplorerConfig,
    deadline: Instant,
    cancel: &AtomicBool,
    state: &mut ExplorerState,
    last_model: &mut String,
) -> Result<ToolCallResult, HttpExplorerError> {
    if cancel.load(Ordering::Acquire) {
        return Err(build_explorer_error(state, PoolError::Cancelled, "killed"));
    }
    let now = Instant::now();
    if now >= deadline {
        return Err(build_explorer_error(state, PoolError::Timeout, "timeout"));
    }
    let remaining_ms = deadline.saturating_duration_since(now).as_millis() as u64;
    if remaining_ms == 0 {
        return Err(build_explorer_error(state, PoolError::Timeout, "timeout"));
    }
    let step = post_openai_chat_with_tools_with_effort(
        base_url,
        key_opt,
        extra_headers,
        model,
        messages,
        tools,
        cfg.max_tokens_per_turn,
        cfg.reasoning_effort.as_deref(),
        remaining_ms,
        cancel,
    )
    .map_err(|err| {
        let reason = classify_pool_error(&err);
        build_explorer_error(state, err, reason)
    })?;

    accumulate_usage(&mut state.total_usage, &step.usage, state.turns_used == 0);
    state.turns_used += 1;
    if !step.model.is_empty() {
        *last_model = step.model.clone();
    }
    if step.finish_reason.eq_ignore_ascii_case("length") {
        return Err(build_explorer_error(
            state,
            PoolError::OutputTruncated {
                slot_id: model.to_string(),
            },
            "output_truncated",
        ));
    }
    let assistant_calls = (!step.tool_calls.is_empty()).then(|| step.tool_calls.clone());
    messages.push(
        ToolChatMessage::assistant(step.content.clone(), assistant_calls)
            .with_extra_content(step.extra_content.clone()),
    );
    Ok(step)
}

#[allow(clippy::result_large_err)]
fn process_explorer_tool_calls(
    tool_calls: &[ToolCall],
    canon_root: &Path,
    cfg: &HttpExplorerConfig,
    messages: &mut Vec<ToolChatMessage>,
    state: &mut ExplorerState,
) -> Result<(), HttpExplorerError> {
    for (idx, call) in tool_calls.iter().enumerate() {
        if idx >= MAX_TOOL_CALLS_PER_TURN {
            let err_json = json!({
                "ok": false,
                "error": format!("exceeded maximum of {MAX_TOOL_CALLS_PER_TURN} tool calls per turn")
            });
            messages.push(ToolChatMessage::tool_result(
                call.id.clone(),
                err_json.to_string(),
            ));
            continue;
        }
        state.tool_calls_used += 1;
        let output = dispatch_explorer_tool_call(call, canon_root, cfg, state);
        messages.push(ToolChatMessage::tool_result(
            call.id.clone(),
            output.to_string(),
        ));
    }
    let sig = tool_call_signature(tool_calls);
    if state.last_call_sig.as_deref() == Some(sig.as_str()) {
        state.repeat_streak += 1;
    } else {
        state.last_call_sig = Some(sig);
        state.repeat_streak = 1;
    }
    if state.repeat_streak == 2 {
        messages.push(ToolChatMessage::user(
            "You repeated the exact same read-only tool call(s). Stop repeating and synthesize your final answer from the evidence already gathered.",
        ));
    } else if state.repeat_streak >= 3 {
        return Err(build_explorer_error(
            state,
            PoolError::InvalidResponse("explorer tool loop detected".into()),
            "tool_loop_detected",
        ));
    }
    Ok(())
}

/// Run the read-only multi-turn OpenAI Function-Calling explorer directly against `workspace_root`.
#[allow(clippy::too_many_arguments)]
#[allow(clippy::result_large_err)]
pub fn run_http_tool_explorer(
    base_url: &str,
    key_opt: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    prompt: &str,
    workspace_root: &Path,
    cfg: &HttpExplorerConfig,
    cancel: &AtomicBool,
) -> Result<HttpExplorerOutcome, HttpExplorerError> {
    let mut state = ExplorerState::new();
    let (canon_root, mut messages) =
        prepare_explorer_messages(prompt, workspace_root, cfg, &mut state)?;
    let (prefix_hash, prefix_bytes) = frozen_explorer_prefix_digest();
    let tools = build_explorer_tools();
    let max_turns = cfg.max_turns.clamp(1, 32);
    let deadline = state.t0 + Duration::from_millis(cfg.total_timeout_ms.max(500));
    let mut last_model = model.to_string();

    for _turn in 1..=max_turns {
        let step = run_single_explorer_turn(
            base_url,
            key_opt,
            extra_headers,
            model,
            &tools,
            &mut messages,
            cfg,
            deadline,
            cancel,
            &mut state,
            &mut last_model,
        )?;
        if !step.tool_calls.is_empty() {
            process_explorer_tool_calls(
                &step.tool_calls,
                &canon_root,
                cfg,
                &mut messages,
                &mut state,
            )?;
            continue;
        }
        let text = step.content.unwrap_or_default();
        if text.trim().is_empty() {
            return Err(build_explorer_error(
                &state,
                PoolError::EmptyOutput {
                    slot_id: last_model.clone(),
                },
                "empty_output",
            ));
        }
        return Ok(HttpExplorerOutcome {
            text,
            model: last_model,
            finish_reason: step.finish_reason,
            usage: state.total_usage,
            turns_used: state.turns_used,
            tool_calls_used: state.tool_calls_used,
            latency_ms: state.t0.elapsed().as_millis() as u64,
            redaction_hits: state.redaction_hits,
            redaction_categories: state.redaction_categories,
            prefix_hash: Some(prefix_hash),
            prefix_bytes,
        });
    }

    Err(build_explorer_error(
        &state,
        PoolError::InvalidResponse(format!("explorer exceeded max_turns ({max_turns})")),
        "max_turns_exceeded",
    ))
}
