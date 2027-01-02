#![allow(dead_code)]
//! Thread-safe phase budget ledger, capability metadata, and fail-closed usage accounting.
//!
//! Tracks reservations across planner, execute, retry, and review stages without double-counting
//! cached prompt tokens, truncating overruns, or allowing unknown usage to continue unguarded.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Stage within a phase lifecycle that consumes token budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BudgetStage {
    Planner,
    Execute,
    Retry,
    Review,
}

impl BudgetStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Planner => "planner",
            Self::Execute => "execute",
            Self::Retry => "retry",
            Self::Review => "review",
        }
    }
}

/// Honest runtime declaration of what token-budget guarantees a provider path can enforce.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetEnforcementCapability {
    pub per_request_output_cap_supported: bool,
    pub total_token_hard_cap_guaranteed: bool,
    pub input_token_estimation_mode: String,
    pub stream_abort_may_bill: bool,
    pub provider_kind: String,
    pub limitations: Vec<String>,
}

impl BudgetEnforcementCapability {
    /// Native OpenAI-compatible HTTP loopback server.
    pub fn native_openai_loopback() -> Self {
        Self {
            per_request_output_cap_supported: true,
            total_token_hard_cap_guaranteed: false,
            input_token_estimation_mode: "conservative_utf8_bytes".to_string(),
            stream_abort_may_bill: true,
            provider_kind: "native_openai_loopback".to_string(),
            limitations: vec![
                "input tokens are estimated locally rather than tokenized by the provider"
                    .to_string(),
                "provider framing or reasoning tokens may overrun the requested cap".to_string(),
                "aborting an in-flight stream may still bill server-side tokens".to_string(),
            ],
        }
    }

    /// External pool dispatch path.
    pub fn external_pool(exact_model_lock: bool, is_writer: bool) -> Self {
        let mut limitations = vec![
            "external pool cannot guarantee a strict total token hard cap across providers"
                .to_string(),
            "input tokens are estimated locally rather than tokenized by the provider".to_string(),
            "aborting an in-flight request may still bill upstream tokens".to_string(),
        ];
        if !is_writer {
            limitations.push(
                "non-writer external pool calls may not support per-request output token caps"
                    .to_string(),
            );
        }
        if !exact_model_lock {
            limitations.push(
                "model is not exact-locked across external pool retries or routes".to_string(),
            );
        }
        Self {
            per_request_output_cap_supported: is_writer,
            total_token_hard_cap_guaranteed: false,
            input_token_estimation_mode: "conservative_utf8_bytes".to_string(),
            stream_abort_may_bill: true,
            provider_kind: if is_writer {
                "external_pool_writer".to_string()
            } else {
                "external_pool".to_string()
            },
            limitations,
        }
    }

    /// Checked LAN Ollama endpoint.
    pub fn checked_lan_ollama() -> Self {
        Self {
            per_request_output_cap_supported: true,
            total_token_hard_cap_guaranteed: false,
            input_token_estimation_mode: "conservative_utf8_bytes".to_string(),
            stream_abort_may_bill: true,
            provider_kind: "checked_lan_ollama".to_string(),
            limitations: vec![
                "local Ollama tokenizer differs from conservative UTF-8 byte estimation"
                    .to_string(),
                "interrupted requests may still consume or report partial tokens".to_string(),
            ],
        }
    }

    /// Synthetic capability preset for unit and contract tests requiring hard-cap guarantees.
    pub fn guaranteed_hard_cap_for_test() -> Self {
        Self {
            per_request_output_cap_supported: true,
            total_token_hard_cap_guaranteed: true,
            input_token_estimation_mode: "exact_test_oracle".to_string(),
            stream_abort_may_bill: false,
            provider_kind: "test_hard_cap".to_string(),
            limitations: Vec::new(),
        }
    }
}

/// Token usage reported by a single call receipt.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageSample {
    pub prompt_tokens: Option<u64>,
    pub cached_prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub usage_known: bool,
    pub partial_known_floor: Option<u64>,
    #[serde(default)]
    pub field_conflict: bool,
}

/// Request to atomically reserve token allowance before issuing a provider call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReserveRequest {
    pub call_id: String,
    pub stage: BudgetStage,
    pub estimated_input_tokens: u64,
    pub desired_output_cap: Option<u64>,
    pub min_output_tokens: u64,
    pub explicit_reserve: Option<u64>,
}

/// Successful atomic reservation held against the phase budget until settled or aborted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetReservation {
    pub call_id: String,
    pub stage: BudgetStage,
    pub estimated_input_tokens: u64,
    pub max_output_tokens: u64,
    pub reserved_tokens: u64,
    pub remaining_after_reserve: Option<u64>,
}

/// Audit event recorded on budget transitions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetEvent {
    pub call_id: Option<String>,
    pub stage: Option<BudgetStage>,
    pub kind: String,
    pub tokens: u64,
    pub reason_code: Option<String>,
    pub detail: Option<String>,
}

/// Serializable point-in-time snapshot of the phase budget ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetSnapshot {
    pub max_total_tokens: Option<u64>,
    pub known_spent_floor: u64,
    #[serde(default)]
    pub failed_attempts_tokens: u64,
    pub usage_complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unknown_reason: Option<String>,
    pub overrun_tokens: u64,
    pub reserved_tokens: u64,
    pub remaining_available: Option<u64>,
    pub stop_reason: Option<String>,
    pub require_hard_token_cap: bool,
    pub capability: BudgetEnforcementCapability,
    pub events: Vec<BudgetEvent>,
}

/// Serializable state used to persist and restore a [`PhaseBudgetLedger`] across restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerRestoreState {
    pub max_total_tokens: Option<u64>,
    pub known_spent_floor: u64,
    #[serde(default)]
    pub failed_attempts_tokens: u64,
    pub usage_complete: bool,
    #[serde(default)]
    pub unknown_reason: Option<String>,
    pub active_reservations: BTreeMap<String, u64>,
    pub settled_calls: BTreeSet<String>,
    pub stop_reason: Option<String>,
    pub events: Vec<BudgetEvent>,
}

type PersistCallback = Arc<dyn Fn(&LedgerRestoreState) + Send + Sync>;

struct LedgerInner {
    limit: Option<u64>,
    known_spent_floor: u64,
    failed_attempts_tokens: u64,
    usage_complete: bool,
    unknown_reason: Option<String>,
    active_reservations: BTreeMap<String, u64>,
    settled_calls: HashSet<String>,
    stop_reason: Option<String>,
    require_hard_cap: bool,
    capability: BudgetEnforcementCapability,
    events: Vec<BudgetEvent>,
    persist_hook: Option<PersistCallback>,
}

impl fmt::Debug for LedgerInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LedgerInner")
            .field("limit", &self.limit)
            .field("known_spent_floor", &self.known_spent_floor)
            .field("failed_attempts_tokens", &self.failed_attempts_tokens)
            .field("usage_complete", &self.usage_complete)
            .field("unknown_reason", &self.unknown_reason)
            .field("active_reservations", &self.active_reservations)
            .field("settled_calls", &self.settled_calls)
            .field("stop_reason", &self.stop_reason)
            .field("require_hard_cap", &self.require_hard_cap)
            .field("capability", &self.capability)
            .field("events", &self.events)
            .field("has_persist_hook", &self.persist_hook.is_some())
            .finish()
    }
}

/// Fail-closed refusal returned when a reservation cannot be safely admitted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetBlock {
    pub reason_code: String,
    pub message: String,
    pub snapshot: BudgetSnapshot,
}

/// Idempotent result of settling a call's observed token usage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SettlementOutcome {
    pub call_id: String,
    pub stage: BudgetStage,
    pub already_settled: bool,
    pub charged_tokens: u64,
    pub usage_complete: bool,
    pub overrun_tokens: u64,
    pub snapshot: BudgetSnapshot,
}

impl LedgerInner {
    fn total_reserved(&self) -> u64 {
        self.active_reservations
            .values()
            .copied()
            .fold(0u64, u64::saturating_add)
    }

    fn overrun_tokens(&self) -> u64 {
        self.limit
            .map_or(0, |cap| self.known_spent_floor.saturating_sub(cap))
    }

    fn remaining_available(&self) -> Option<u64> {
        self.limit.map(|cap| {
            cap.saturating_sub(self.known_spent_floor)
                .saturating_sub(self.total_reserved())
        })
    }

    fn record_event(
        &mut self,
        call_id: Option<&str>,
        stage: Option<BudgetStage>,
        kind: &str,
        tokens: u64,
        reason_code: Option<&str>,
        detail: Option<String>,
    ) {
        self.events.push(BudgetEvent {
            call_id: call_id.map(str::to_owned),
            stage,
            kind: kind.to_string(),
            tokens,
            reason_code: reason_code.map(str::to_owned),
            detail,
        });
    }

    fn snapshot(&self) -> BudgetSnapshot {
        BudgetSnapshot {
            max_total_tokens: self.limit,
            known_spent_floor: self.known_spent_floor,
            failed_attempts_tokens: self.failed_attempts_tokens,
            usage_complete: self.usage_complete,
            unknown_reason: self.unknown_reason.clone(),
            overrun_tokens: self.overrun_tokens(),
            reserved_tokens: self.total_reserved(),
            remaining_available: self.remaining_available(),
            stop_reason: self.stop_reason.clone(),
            require_hard_token_cap: self.require_hard_cap,
            capability: self.capability.clone(),
            events: self.events.clone(),
        }
    }

    fn export_state(&self) -> LedgerRestoreState {
        LedgerRestoreState {
            max_total_tokens: self.limit,
            known_spent_floor: self.known_spent_floor,
            failed_attempts_tokens: self.failed_attempts_tokens,
            usage_complete: self.usage_complete,
            unknown_reason: self.unknown_reason.clone(),
            active_reservations: self.active_reservations.clone(),
            settled_calls: self.settled_calls.iter().cloned().collect(),
            stop_reason: self.stop_reason.clone(),
            events: self.events.clone(),
        }
    }

    #[allow(clippy::result_large_err)]
    fn compute_capped_allocation(
        &mut self,
        req: &ReserveRequest,
        cap: u64,
    ) -> Result<(u64, u64, Option<u64>), BudgetBlock> {
        if self.known_spent_floor >= cap {
            if self.stop_reason.is_none() {
                self.stop_reason = Some("budget_token_limit_exceeded".to_string());
            }
            let msg = format!(
                "spent floor {} already reached cap {cap}",
                self.known_spent_floor
            );
            return Err(self.block(&req.call_id, req.stage, "budget_token_limit_exceeded", msg));
        }
        let remaining = cap
            .saturating_sub(self.known_spent_floor)
            .saturating_sub(self.total_reserved());
        let min_out = req.min_output_tokens.max(1);
        if remaining < req.estimated_input_tokens.saturating_add(min_out) {
            return Err(self.block(
                &req.call_id,
                req.stage,
                "budget_insufficient_for_next_call",
                format!(
                    "remaining {remaining} cannot cover input {} + min_output {min_out}",
                    req.estimated_input_tokens
                ),
            ));
        }
        let max_output = remaining
            .saturating_sub(req.estimated_input_tokens)
            .min(req.desired_output_cap.unwrap_or(u64::MAX));
        if max_output < min_out {
            return Err(self.block(
                &req.call_id,
                req.stage,
                "budget_insufficient_for_next_call",
                format!("effective max_output {max_output} is below min_output {min_out}"),
            ));
        }
        let reserve_tokens = req
            .explicit_reserve
            .unwrap_or_else(|| req.estimated_input_tokens.saturating_add(max_output));
        if reserve_tokens == 0 || reserve_tokens > remaining {
            return Err(self.block(
                &req.call_id,
                req.stage,
                "budget_insufficient_for_next_call",
                format!("requested reserve {reserve_tokens} invalid for remaining {remaining}"),
            ));
        }
        Ok((
            max_output,
            reserve_tokens,
            Some(remaining.saturating_sub(reserve_tokens)),
        ))
    }

    fn block(
        &mut self,
        call_id: &str,
        stage: BudgetStage,
        reason_code: &'static str,
        message: impl Into<String>,
    ) -> BudgetBlock {
        let message = message.into();
        self.record_event(
            Some(call_id),
            Some(stage),
            "reserve_blocked",
            0,
            Some(reason_code),
            Some(message.clone()),
        );
        BudgetBlock {
            reason_code: reason_code.to_string(),
            message,
            snapshot: self.snapshot(),
        }
    }
}

/// Thread-safe ledger enforcing phase-level token reservations, usage floors, and stop reasons.
#[derive(Debug, Clone)]
pub struct PhaseBudgetLedger {
    inner: Arc<Mutex<LedgerInner>>,
}

impl PhaseBudgetLedger {
    pub fn new(
        limit: Option<u64>,
        require_hard_cap: bool,
        capability: BudgetEnforcementCapability,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(LedgerInner {
                limit,
                known_spent_floor: 0,
                failed_attempts_tokens: 0,
                usage_complete: true,
                unknown_reason: None,
                active_reservations: BTreeMap::new(),
                settled_calls: HashSet::new(),
                stop_reason: None,
                require_hard_cap,
                capability,
                events: Vec::new(),
                persist_hook: None,
            })),
        }
    }

    pub fn from_restored(
        state: LedgerRestoreState,
        require_hard_cap: bool,
        capability: BudgetEnforcementCapability,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(LedgerInner {
                limit: state.max_total_tokens,
                known_spent_floor: state.known_spent_floor,
                failed_attempts_tokens: state.failed_attempts_tokens,
                usage_complete: state.usage_complete,
                unknown_reason: state.unknown_reason,
                active_reservations: state.active_reservations,
                settled_calls: state.settled_calls.into_iter().collect(),
                stop_reason: state.stop_reason,
                require_hard_cap,
                capability,
                events: state.events,
                persist_hook: None,
            })),
        }
    }

    pub fn export_state(&self) -> LedgerRestoreState {
        self.lock_inner().export_state()
    }

    pub fn set_persist_hook(&self, hook: impl Fn(&LedgerRestoreState) + Send + Sync + 'static) {
        self.lock_inner().persist_hook = Some(Arc::new(hook));
    }

    /// Conservative, UTF-8-aware, non-zero input token estimate.
    pub fn estimate_input_tokens(prompt: &str) -> u64 {
        let mut ascii_bytes = 0u64;
        let mut non_ascii_bytes = 0u64;
        for ch in prompt.chars() {
            if ch.is_ascii() {
                ascii_bytes = ascii_bytes.saturating_add(1);
            } else {
                non_ascii_bytes = non_ascii_bytes.saturating_add(ch.len_utf8() as u64);
            }
        }
        ascii_bytes
            .div_ceil(4)
            .saturating_add(non_ascii_bytes.div_ceil(2))
            .max(1)
    }

    #[allow(clippy::result_large_err)]
    pub fn try_reserve(&self, req: ReserveRequest) -> Result<BudgetReservation, BudgetBlock> {
        let mut inner = self.lock_inner();
        if inner.require_hard_cap && !inner.capability.total_token_hard_cap_guaranteed {
            let msg = format!(
                "provider '{}' does not guarantee a hard total token cap",
                inner.capability.provider_kind
            );
            return Err(inner.block(&req.call_id, req.stage, "budget_hard_cap_unsupported", msg));
        }
        if inner.limit.is_some() && !inner.usage_complete {
            return Err(inner.block(
                &req.call_id,
                req.stage,
                "budget_usage_unknown",
                "prior call usage is incomplete or unknown; refusing further calls",
            ));
        }
        if req.call_id.trim().is_empty() {
            return Err(inner.block(
                &req.call_id,
                req.stage,
                "budget_invalid_call_id",
                "call_id must not be empty",
            ));
        }
        if inner.active_reservations.contains_key(&req.call_id)
            || inner.settled_calls.contains(&req.call_id)
        {
            return Err(inner.block(
                &req.call_id,
                req.stage,
                "budget_duplicate_call_id",
                format!("call_id '{}' was already reserved or settled", req.call_id),
            ));
        }

        let (max_output_tokens, reserved_tokens, remaining_after_reserve) = match inner.limit {
            Some(cap) => inner.compute_capped_allocation(&req, cap)?,
            None => {
                let max_output = req.desired_output_cap.unwrap_or(u64::MAX);
                let reserve_tokens = req.explicit_reserve.unwrap_or_else(|| {
                    req.estimated_input_tokens
                        .saturating_add(req.desired_output_cap.unwrap_or(0))
                });
                (max_output, reserve_tokens, None)
            }
        };

        inner
            .active_reservations
            .insert(req.call_id.clone(), reserved_tokens);
        inner.record_event(
            Some(&req.call_id),
            Some(req.stage),
            "reserved",
            reserved_tokens,
            None,
            None,
        );
        let hook_payload = inner.persist_hook.as_ref().map(|h| (Arc::clone(h), inner.export_state()));
        drop(inner);
        if let Some((hook, state)) = hook_payload {
            hook(&state);
        }

        Ok(BudgetReservation {
            call_id: req.call_id,
            stage: req.stage,
            estimated_input_tokens: req.estimated_input_tokens,
            max_output_tokens,
            reserved_tokens,
            remaining_after_reserve,
        })
    }

    pub fn settle(
        &self,
        call_id: &str,
        stage: BudgetStage,
        sample: UsageSample,
    ) -> SettlementOutcome {
        self.settle_with_outcome(call_id, stage, sample, false, false)
    }

    pub fn settle_with_outcome(
        &self,
        call_id: &str,
        stage: BudgetStage,
        sample: UsageSample,
        is_failed_attempt: bool,
        output_nonempty: bool,
    ) -> SettlementOutcome {
        let mut inner = self.lock_inner();
        if inner.settled_calls.contains(call_id) {
            let snapshot = inner.snapshot();
            return SettlementOutcome {
                call_id: call_id.to_owned(),
                stage,
                already_settled: true,
                charged_tokens: 0,
                usage_complete: inner.usage_complete,
                overrun_tokens: inner.overrun_tokens(),
                snapshot,
            };
        }

        inner.active_reservations.remove(call_id);
        inner.settled_calls.insert(call_id.to_owned());

        let (charged_tokens, mut sample_complete) = evaluate_usage_sample(&sample);
        let has_complete_three_tuple = sample.prompt_tokens.is_some()
            && sample.completion_tokens.is_some()
            && sample.total_tokens.is_some();
        let mut detail_reason: Option<&str> = None;
        if !is_failed_attempt {
            if !sample_complete {
                detail_reason = Some("incomplete_or_conflicting_usage");
            } else if output_nonempty && charged_tokens == 0 && !has_complete_three_tuple {
                sample_complete = false;
                detail_reason = Some("zero_claimed_without_complete_metering");
            }
        }
        inner.known_spent_floor = inner.known_spent_floor.saturating_add(charged_tokens);
        if is_failed_attempt {
            inner.failed_attempts_tokens =
                inner.failed_attempts_tokens.saturating_add(charged_tokens);
        }

        let mut reason: Option<&str> = None;
        if !sample_complete {
            inner.usage_complete = false;
            inner.stop_reason = Some("budget_usage_unknown".to_string());
            if inner.unknown_reason.is_none() {
                inner.unknown_reason = Some(
                    detail_reason
                        .unwrap_or("incomplete_or_conflicting_usage")
                        .to_owned(),
                );
            }
            reason = Some(detail_reason.unwrap_or("budget_usage_unknown"));
        } else if inner
            .limit
            .is_some_and(|cap| inner.known_spent_floor >= cap)
            && inner.usage_complete
        {
            inner.stop_reason = Some("budget_token_limit_exceeded".to_string());
            reason = Some("budget_token_limit_exceeded");
        }

        inner.record_event(
            Some(call_id),
            Some(stage),
            "settled",
            charged_tokens,
            reason,
            detail_reason.map(str::to_owned),
        );
        let overrun_tokens = inner.overrun_tokens();
        let usage_complete = inner.usage_complete;
        let snapshot = inner.snapshot();
        let hook_payload = inner.persist_hook.as_ref().map(|h| (Arc::clone(h), inner.export_state()));
        drop(inner);
        if let Some((hook, state)) = hook_payload {
            hook(&state);
        }

        SettlementOutcome {
            call_id: call_id.to_owned(),
            stage,
            already_settled: false,
            charged_tokens,
            usage_complete,
            overrun_tokens,
            snapshot,
        }
    }

    pub fn abort_reservation(&self, call_id: &str, request_sent: bool) -> BudgetSnapshot {
        let mut inner = self.lock_inner();
        let released = inner.active_reservations.remove(call_id).unwrap_or(0);
        if request_sent {
            inner.usage_complete = false;
            inner.stop_reason = Some("budget_usage_unknown".to_string());
            if inner.unknown_reason.is_none() {
                inner.unknown_reason = Some("request_aborted_after_send".to_string());
            }
            inner.record_event(
                Some(call_id),
                None,
                "aborted_sent",
                released,
                Some("budget_usage_unknown"),
                Some("in-flight request aborted after send; usage unknown".to_string()),
            );
        } else {
            inner.record_event(
                Some(call_id),
                None,
                "aborted_unsent",
                released,
                None,
                Some("reservation released before request was sent".to_string()),
            );
        }
        let snapshot = inner.snapshot();
        let hook_payload = inner.persist_hook.as_ref().map(|h| (Arc::clone(h), inner.export_state()));
        drop(inner);
        if let Some((hook, state)) = hook_payload {
            hook(&state);
        }
        snapshot
    }

    pub fn snapshot(&self) -> BudgetSnapshot {
        self.lock_inner().snapshot()
    }

    pub fn remaining_available(&self) -> Option<u64> {
        self.lock_inner().remaining_available()
    }

    pub fn known_spent_floor(&self) -> u64 {
        self.lock_inner().known_spent_floor
    }

    pub fn failed_attempts_tokens(&self) -> u64 {
        self.lock_inner().failed_attempts_tokens
    }

    pub fn unknown_reason(&self) -> Option<String> {
        self.lock_inner().unknown_reason.clone()
    }

    pub fn is_usage_complete(&self) -> bool {
        self.lock_inner().usage_complete
    }

    fn lock_inner(&self) -> std::sync::MutexGuard<'_, LedgerInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Evaluate a usage sample without double-counting cached prompt tokens.
/// Returns `(known_floor_tokens, is_complete_and_consistent)`.
pub fn evaluate_usage_sample(sample: &UsageSample) -> (u64, bool) {
    let sum_pc = match (sample.prompt_tokens, sample.completion_tokens) {
        (Some(p), Some(c)) => Some(p.saturating_add(c)),
        _ => None,
    };
    let sum_cc = match (sample.cached_prompt_tokens, sample.completion_tokens) {
        (Some(cp), Some(c)) => Some(cp.saturating_add(c)),
        _ => None,
    };
    let floor = [
        sample.total_tokens,
        sum_pc,
        sum_cc,
        sample.prompt_tokens,
        sample.completion_tokens,
        sample.cached_prompt_tokens,
        sample.partial_known_floor,
    ]
    .into_iter()
    .flatten()
    .max()
    .unwrap_or(0);

    let cached_conflict = matches!(
        (sample.prompt_tokens, sample.cached_prompt_tokens),
        (Some(p), Some(cp)) if cp > p
    ) || matches!(
        (sample.total_tokens, sample.cached_prompt_tokens),
        (Some(t), Some(cp)) if cp > t
    ) || matches!(
        (
            sample.total_tokens,
            sample.cached_prompt_tokens,
            sample.completion_tokens,
        ),
        (Some(t), Some(cp), Some(c)) if cp.saturating_add(c) > t
    );
    let total_conflict = matches!(
        (sample.total_tokens, sum_pc),
        (Some(t), Some(pc)) if t != pc
    ) || matches!(
        (sample.total_tokens, sample.prompt_tokens),
        (Some(t), Some(p)) if t < p
    ) || matches!(
        (sample.total_tokens, sample.completion_tokens),
        (Some(t), Some(c)) if t < c
    ) || matches!(
        (sample.total_tokens, sample.partial_known_floor),
        (Some(t), Some(pf)) if pf > t
    );

    if sample.field_conflict || !sample.usage_known || cached_conflict || total_conflict {
        return (floor, false);
    }
    let has_complete_count = sample.total_tokens.is_some() || sum_pc.is_some();
    (floor, has_complete_count)
}

fn collect_u64_aliases(candidates: &[Option<&Value>]) -> (Option<u64>, bool) {
    let mut max_seen: Option<u64> = None;
    let mut has_conflict = false;
    for candidate in candidates.iter().copied().flatten() {
        if candidate.is_null() {
            continue;
        }
        match candidate.as_u64() {
            Some(n) => {
                if let Some(prev) = max_seen {
                    if prev != n {
                        has_conflict = true;
                    }
                    max_seen = Some(prev.max(n));
                } else {
                    max_seen = Some(n);
                }
            }
            None => has_conflict = true,
        }
    }
    (max_seen, has_conflict)
}

fn collect_bool_aliases(candidates: &[Option<&Value>]) -> (Option<bool>, bool) {
    let mut seen: Option<bool> = None;
    let mut has_conflict = false;
    for candidate in candidates.iter().copied().flatten() {
        if candidate.is_null() {
            continue;
        }
        match candidate.as_bool() {
            Some(b) => match seen {
                Some(prev) if prev != b => {
                    has_conflict = true;
                    seen = Some(false);
                }
                None => seen = Some(b),
                _ => {}
            },
            None => has_conflict = true,
        }
    }
    (seen, has_conflict)
}

fn extract_nested_cached<'a>(
    obj: &'a serde_json::Map<String, Value>,
    container: &str,
    field: &str,
    field_conflict: &mut bool,
) -> Option<&'a Value> {
    match obj.get(container) {
        Some(d) if d.is_object() => d.get(field),
        Some(Value::Null) | None => None,
        Some(_) => {
            *field_conflict = true;
            None
        }
    }
}

/// Extract a [`UsageSample`] from a receipt or raw usage JSON object (camelCase or snake_case).
pub fn usage_sample_from_value(v: &Value) -> UsageSample {
    let usage = match v.get("usage") {
        Some(u) if u.is_object() => u,
        Some(Value::Null) => {
            return UsageSample {
                usage_known: false,
                ..Default::default()
            };
        }
        Some(_) => {
            return UsageSample {
                usage_known: false,
                field_conflict: true,
                ..Default::default()
            };
        }
        None => v,
    };
    let Some(obj) = usage.as_object() else {
        return UsageSample {
            usage_known: false,
            field_conflict: !usage.is_null(),
            ..Default::default()
        };
    };

    let mut field_conflict = false;
    let snake_details = extract_nested_cached(
        obj,
        "prompt_tokens_details",
        "cached_tokens",
        &mut field_conflict,
    );
    let camel_details = extract_nested_cached(
        obj,
        "promptTokensDetails",
        "cachedTokens",
        &mut field_conflict,
    );

    let (prompt_tokens, p_conf) =
        collect_u64_aliases(&[obj.get("promptTokens"), obj.get("prompt_tokens")]);
    let (cached_prompt_tokens, ca_conf) = collect_u64_aliases(&[
        obj.get("cachedPromptTokens"),
        obj.get("cached_prompt_tokens"),
        obj.get("cachedTokens"),
        obj.get("cached_tokens"),
        snake_details,
        camel_details,
    ]);
    let (completion_tokens, c_conf) =
        collect_u64_aliases(&[obj.get("completionTokens"), obj.get("completion_tokens")]);
    let (total_tokens, t_conf) =
        collect_u64_aliases(&[obj.get("totalTokens"), obj.get("total_tokens")]);
    let (partial_known_floor, pf_conf) =
        collect_u64_aliases(&[obj.get("partialKnownFloor"), obj.get("partial_known_floor")]);
    let (known, k_conf) = collect_bool_aliases(&[obj.get("usageKnown"), obj.get("usage_known")]);
    let (complete, co_conf) =
        collect_bool_aliases(&[obj.get("usageComplete"), obj.get("usage_complete")]);
    let prior_conflict = match obj.get("usageConflict") {
        Some(Value::Bool(b)) => *b,
        Some(Value::Null) | None => false,
        Some(_) => true,
    };
    let cross_flag_conflict = matches!(
        (known, complete),
        (Some(true), Some(false)) | (Some(false), Some(true))
    );
    field_conflict = field_conflict
        || p_conf
        || c_conf
        || t_conf
        || ca_conf
        || pf_conf
        || k_conf
        || co_conf
        || prior_conflict
        || cross_flag_conflict;
    let usage_known = if field_conflict || known == Some(false) || complete == Some(false) {
        false
    } else {
        known.or(complete).unwrap_or_else(|| {
            total_tokens.is_some() || (prompt_tokens.is_some() && completion_tokens.is_some())
        })
    };

    UsageSample {
        prompt_tokens,
        cached_prompt_tokens,
        completion_tokens,
        total_tokens,
        usage_known,
        partial_known_floor,
        field_conflict,
    }
}

/// Strictly parse and canonicalize a raw usage JSON value without hiding conflicts or floors.
pub fn sanitize_strict_usage_value(raw_usage: &Value) -> Value {
    let sample = usage_sample_from_value(raw_usage);
    let (floor, is_complete) = evaluate_usage_sample(&sample);
    let mut out = serde_json::json!({
        "promptTokens": sample.prompt_tokens,
        "cachedPromptTokens": sample.cached_prompt_tokens,
        "completionTokens": sample.completion_tokens,
        "totalTokens": sample.total_tokens,
        "usageKnown": !sample.field_conflict && is_complete,
        "costKnown": false,
    });
    if sample.field_conflict || !is_complete {
        out["usageKnown"] = Value::Bool(false);
        out["usageComplete"] = Value::Bool(false);
        if sample.field_conflict {
            out["usageConflict"] = Value::Bool(true);
        }
        if floor > 0 {
            out["partialKnownFloor"] = serde_json::json!(floor);
        }
    } else if let Some(obj) = raw_usage
        .get("usage")
        .filter(|u| u.is_object())
        .unwrap_or(raw_usage)
        .as_object()
    {
        let (complete_flag, c_conf) =
            collect_bool_aliases(&[obj.get("usageComplete"), obj.get("usage_complete")]);
        if !c_conf && let Some(flag) = complete_flag {
            out["usageComplete"] = Value::Bool(flag);
        }
    }
    out
}

#[cfg(test)]
#[path = "phase_budget_tests.rs"]
mod tests;
