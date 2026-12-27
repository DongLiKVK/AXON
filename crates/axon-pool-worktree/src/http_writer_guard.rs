//! Pure, zero-I/O execution-time doom-loop guard for the constrained HTTP tool writer.
//!
//! Ported from Soma's `DoomLoopGuard` pattern: tracks consecutive identical tool failures,
//! stalled all-fail rounds, repeated `run_verify` error signatures without intervening edits,
//! and remaining-turn convergence hints so stuck writer loops fail fast and emit actionable
//! recovery guidance.

use std::collections::BTreeSet;

use axon_core::sha256_hex;
use serde_json::Value;

use axon_pool_transport::http::ToolCall;

/// Canonical `failure_reason` emitted when the writer is aborted for a stalled doom loop.
pub const DOOM_LOOP_FAILURE_REASON: &str = "doom_loop_stalled";
/// Consecutive identical failures before injecting a recovery hint.
pub const SAME_CALL_HINT_THRESHOLD: usize = 2;
/// Consecutive identical failures before aborting immediately.
pub const SAME_CALL_ABORT_THRESHOLD: usize = 3;
/// Consecutive all-failed rounds with an unchanged combined error signature before aborting.
pub const STALLED_ROUND_ABORT_THRESHOLD: usize = 3;
/// Consecutive `run_verify` failures with the same error signature and no edit before aborting.
pub const SAME_VERIFY_ABORT_THRESHOLD: usize = 2;
/// Remaining turns threshold for emitting the one-time convergence hint on dirty edits.
pub const CONVERGENCE_REMAINING_TURNS: usize = 2;
/// Maximum number of distinct repeat-failure hints emitted per writer session.
pub const MAX_REPEAT_HINTS: usize = 3;

const MAX_ERROR_SIG_CHARS: usize = 200;

/// Single tool-call observation fed into [`WriterDoomGuard`] after a writer turn executes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnToolObservation {
    pub tool_name: String,
    pub args_sha256: String,
    pub ok: bool,
    pub error_sig: Option<String>,
}

impl TurnToolObservation {
    /// Build an observation from an executed tool call, its JSON output, and the latest verify signature.
    pub fn from_tool_call(
        call: &ToolCall,
        tool_output: &Value,
        last_verify_signature: Option<&str>,
    ) -> Self {
        let ok = tool_output
            .get("ok")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let error_sig = (!ok).then(|| {
            extract_tool_error_sig(&call.function.name, tool_output, last_verify_signature)
        });
        Self {
            tool_name: call.function.name.clone(),
            args_sha256: tool_args_sha256(&call.function.arguments),
            ok,
            error_sig,
        }
    }
}

/// Decision produced by [`WriterDoomGuard::observe_turn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuardAction {
    Continue,
    InjectHint(String),
    AbortDoomLoop {
        reason: &'static str,
        signature: String,
        detail: String,
    },
}

/// Compute a canonical SHA-256 hex digest of raw JSON tool arguments.
pub fn tool_args_sha256(raw_arguments: &str) -> String {
    let canonical = serde_json::from_str::<Value>(raw_arguments)
        .ok()
        .and_then(|v| serde_json::to_string(&v).ok())
        .unwrap_or_else(|| raw_arguments.trim().to_string());
    sha256_hex(canonical.as_bytes())
}

/// Extract a compact single-line error signature from a failed tool output payload.
pub fn extract_tool_error_sig(
    tool_name: &str,
    tool_output: &Value,
    last_verify_signature: Option<&str>,
) -> String {
    let field = |k: &str| {
        tool_output
            .get(k)
            .and_then(Value::as_str)
            .and_then(normalize_sig_line)
    };
    if tool_name == "run_verify" {
        return field("error")
            .or_else(|| last_verify_signature.and_then(normalize_sig_line))
            .or_else(|| field("output"))
            .unwrap_or_else(|| "verify_failed".to_string());
    }
    field("error").unwrap_or_else(|| "tool_failed".to_string())
}

fn normalize_sig_line(raw: &str) -> Option<String> {
    raw.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(|line| line.chars().take(MAX_ERROR_SIG_CHARS).collect())
}

fn short_prefix(s: &str, max_chars: usize) -> &str {
    let mut end = s.len().min(max_chars);
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn build_repeat_failure_hint(tool_name: &str) -> String {
    match tool_name {
        "edit_file" => "[Hint] edit_file failed twice with identical arguments; call read_file on a narrow line range to inspect the exact lines and indentation before retrying, and do not guess old_text.".to_string(),
        "run_verify" => "[Hint] run_verify failed repeatedly without intervening edits; inspect the error output and fix the root cause in ownedFiles with edit_file before re-running run_verify.".to_string(),
        _ => format!(
            "[Hint] {tool_name} failed twice with identical arguments; inspect the error above and change arguments or strategy instead of retrying the same call."
        ),
    }
}

/// Progress-aware state machine detecting stalled writer loops and emitting recovery hints.
#[derive(Debug, Default)]
pub struct WriterDoomGuard {
    last_call_key: Option<(String, String)>,
    consecutive_same_fail: usize,
    last_fail_round_sig: Option<String>,
    consecutive_stalled_fail_rounds: usize,
    last_verify_fail_sig: Option<String>,
    consecutive_same_verify_fail: usize,
    last_edits_applied: usize,
    emitted_repeat_hints: BTreeSet<(String, String)>,
    convergence_hint_sent: bool,
}

impl WriterDoomGuard {
    pub fn new() -> Self {
        Self::default()
    }

    /// Observe all tool outcomes from one completed writer turn and decide the next guard action.
    pub fn observe_turn(
        &mut self,
        observations: &[TurnToolObservation],
        remaining_turns: usize,
        edits_applied: usize,
        dirty_since_last_verify: bool,
    ) -> GuardAction {
        let turn_has_edit_progress = edits_applied > self.last_edits_applied;
        if observations.is_empty() {
            self.last_edits_applied = edits_applied;
            return self.maybe_convergence_hint(
                remaining_turns,
                edits_applied,
                dirty_since_last_verify,
            );
        }

        self.record_round_failure_state(observations);
        let mut pending_repeat_hint: Option<(String, String)> = None;
        for obs in observations {
            if let Some(abort) =
                self.record_observation(obs, turn_has_edit_progress, &mut pending_repeat_hint)
            {
                self.last_edits_applied = edits_applied;
                return abort;
            }
        }
        self.last_edits_applied = edits_applied;

        if self.consecutive_stalled_fail_rounds >= STALLED_ROUND_ABORT_THRESHOLD {
            let sig = self.last_fail_round_sig.as_deref().unwrap_or("unknown");
            return GuardAction::AbortDoomLoop {
                reason: DOOM_LOOP_FAILURE_REASON,
                signature: format!("stalled_round:{}", short_prefix(sig, 16)),
                detail: format!(
                    "doom-loop stalled: {} consecutive all-failed tool rounds with unchanged error signature",
                    self.consecutive_stalled_fail_rounds
                ),
            };
        }
        if let Some((tool_name, args_hash)) = pending_repeat_hint
            && self.emitted_repeat_hints.len() < MAX_REPEAT_HINTS
            && self
                .emitted_repeat_hints
                .insert((tool_name.clone(), args_hash))
        {
            return GuardAction::InjectHint(build_repeat_failure_hint(&tool_name));
        }
        self.maybe_convergence_hint(remaining_turns, edits_applied, dirty_since_last_verify)
    }

    fn record_round_failure_state(&mut self, observations: &[TurnToolObservation]) {
        if observations.iter().all(|o| !o.ok) {
            let round_parts: Vec<String> = observations
                .iter()
                .map(|o| format!("{}:{}", o.tool_name, o.error_sig.as_deref().unwrap_or("")))
                .collect();
            let round_sig = sha256_hex(round_parts.join("|").as_bytes());
            if self.last_fail_round_sig.as_deref() == Some(round_sig.as_str()) {
                self.consecutive_stalled_fail_rounds += 1;
            } else {
                self.last_fail_round_sig = Some(round_sig);
                self.consecutive_stalled_fail_rounds = 1;
            }
        } else {
            self.last_fail_round_sig = None;
            self.consecutive_stalled_fail_rounds = 0;
        }
    }

    fn record_observation(
        &mut self,
        obs: &TurnToolObservation,
        turn_has_edit_progress: bool,
        pending_repeat_hint: &mut Option<(String, String)>,
    ) -> Option<GuardAction> {
        let key = (obs.tool_name.clone(), obs.args_sha256.clone());
        if obs.ok {
            self.last_call_key = Some(key);
            self.consecutive_same_fail = 0;
            if (obs.tool_name == "edit_file" && turn_has_edit_progress)
                || obs.tool_name == "run_verify"
            {
                self.last_verify_fail_sig = None;
                self.consecutive_same_verify_fail = 0;
            }
            return None;
        }
        self.consecutive_same_fail = if self.last_call_key.as_ref() == Some(&key) {
            self.consecutive_same_fail + 1
        } else {
            self.last_call_key = Some(key.clone());
            1
        };
        if self.consecutive_same_fail >= SAME_CALL_ABORT_THRESHOLD {
            let pfx = short_prefix(&obs.args_sha256, 12);
            return Some(GuardAction::AbortDoomLoop {
                reason: DOOM_LOOP_FAILURE_REASON,
                signature: format!("repeat_tool:{}:{pfx}", obs.tool_name),
                detail: format!(
                    "doom-loop stalled: tool `{}` failed {} consecutive times with identical arguments",
                    obs.tool_name, self.consecutive_same_fail
                ),
            });
        }
        if obs.tool_name == "run_verify" {
            let sig = obs
                .error_sig
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("verify_failed")
                .to_string();
            self.consecutive_same_verify_fail =
                if self.last_verify_fail_sig.as_deref() == Some(sig.as_str()) {
                    self.consecutive_same_verify_fail + 1
                } else {
                    self.last_verify_fail_sig = Some(sig.clone());
                    1
                };
            if self.consecutive_same_verify_fail >= SAME_VERIFY_ABORT_THRESHOLD {
                return Some(GuardAction::AbortDoomLoop {
                    reason: DOOM_LOOP_FAILURE_REASON,
                    detail: format!(
                        "doom-loop stalled: run_verify failed {} consecutive times with unchanged error signature ({sig}) and no intervening edit",
                        self.consecutive_same_verify_fail
                    ),
                    signature: sig,
                });
            }
        }
        if self.consecutive_same_fail == SAME_CALL_HINT_THRESHOLD {
            *pending_repeat_hint = Some(key);
        }
        None
    }

    fn maybe_convergence_hint(
        &mut self,
        remaining_turns: usize,
        edits_applied: usize,
        dirty_since_last_verify: bool,
    ) -> GuardAction {
        if remaining_turns <= CONVERGENCE_REMAINING_TURNS
            && edits_applied > 0
            && dirty_since_last_verify
            && !self.convergence_hint_sent
        {
            self.convergence_hint_sent = true;
            return GuardAction::InjectHint(format!(
                "[Budget] Only {remaining_turns} turn(s) remaining with unverified edits applied; call run_verify now to verify and conclude."
            ));
        }
        GuardAction::Continue
    }
}

/// Evaluate both [`WriterDoomGuard`] and [`crate::http_writer_loop::WriterLoopGuard`] for one turn,
/// suppressing duplicate recovery nudges when the doom guard already injected a hint.
pub fn eval_turn_guards(
    doom: &mut WriterDoomGuard,
    loop_guard: &mut crate::http_writer_loop::WriterLoopGuard,
    calls: &[ToolCall],
    obs: &[TurnToolObservation],
    remaining_turns: usize,
    edits_applied: usize,
    dirty_unverified: bool,
) -> GuardAction {
    let act = doom.observe_turn(obs, remaining_turns, edits_applied, dirty_unverified);
    let hinted = matches!(&act, GuardAction::InjectHint(_));
    if matches!(&act, GuardAction::AbortDoomLoop { .. }) {
        let _ = loop_guard.observe_turn(calls, edits_applied);
        return act;
    }
    match loop_guard.observe_turn(calls, edits_applied) {
        crate::http_writer_loop::LoopGuardAction::Nudge(msg) if !hinted => {
            GuardAction::InjectHint(msg)
        }
        crate::http_writer_loop::LoopGuardAction::Abort(reason) => GuardAction::AbortDoomLoop {
            reason: "tool_loop_detected",
            signature: String::new(),
            detail: reason,
        },
        _ => act,
    }
}

/// Resolve the final failure signature for an abort emitted by [`eval_turn_guards`].
pub fn resolve_abort_signature(
    reason: &str,
    signature: String,
    last_verify_signature: Option<&str>,
) -> Option<String> {
    if reason == "tool_loop_detected" {
        return last_verify_signature.map(str::to_string);
    }
    (!signature.is_empty()).then_some(signature)
}
