//! Validated, bounded execution of a complete dependency-ordered task phase.
//!
//! The module deliberately accepts an executor callback instead of a command or
//! process description. Integrations must dispatch through the configured Axon
//! pool and return a terminal receipt for every attempt.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;

#[path = "phase_loop.rs"]
mod phase_loop;
#[path = "phase_plan.rs"]
mod phase_plan;
#[path = "phase_receipt.rs"]
mod phase_receipt;

pub(super) use phase_loop::run_loop_with_mode;
#[cfg(test)]
pub(in crate::harness) use phase_plan::parse_generated_plan;
pub(super) use phase_plan::validate_model_hint;
#[cfg(test)]
use phase_plan::validate_plan;
use phase_plan::{ValidatedPlan, truncate_context, validate_plan_with_mode};
pub(in crate::harness) use phase_plan::{
    parse_generated_plan_with_mode, parse_plan, parse_request, planner_prompt,
};
#[allow(dead_code)]
#[cfg(test)]
pub(in crate::harness) use phase_receipt::apply_compact_receipt_to_assembly;
pub(super) use phase_receipt::extract_receipt_tokens;
use phase_receipt::{
    ReceiptState, TaskProvenance, build_dispatch_hints, compact_dependency_receipt,
    compose_prompt_with_budget, evaluate_heterogeneous_review, extract_provenance, inspect_receipt,
    normalize_file_path,
};

#[cfg(test)]
#[path = "phase_loop_tests.rs"]
mod loop_tests;
#[cfg(test)]
#[path = "phase_tests.rs"]
mod tests;

const MAX_TASKS: usize = 32;
const MAX_OWNED_FILES: usize = 32;
const MAX_PROMPT_BYTES: usize = 6_144;
const MAX_PLAN_BYTES: usize = 128 * 1024;
const MAX_TASK_OUTPUT_BYTES: usize = 64 * 1024;
const MAX_RECEIPT_BYTES: usize = 128 * 1024;
const MAX_RETRIES: u8 = 2;
const MAX_PLANNER_CONTEXT_BYTES: usize = 2 * 1024;
const MAX_STOP_CONDITIONS: usize = 16;
const MAX_STOP_CONDITION_BYTES: usize = 512;
pub(super) const COMPACT_RECEIPT_CHAR_BUDGET: usize = 1_200;
pub(super) const COMPACT_RECEIPT_SUFFIX: &str = "\n\nRespond using a compact receipt (<= 1200 chars) with exactly these sections:\n- Conclusion:\n- Paths:\n- Evidence:\n- Disproved hypotheses / gaps:";

type Result<T> = std::result::Result<T, String>;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PhasePlan {
    pub(super) tasks: Vec<PhaseTask>,
    #[serde(default = "free_pool", alias = "costTier")]
    max_cost_tier: String,
    #[serde(default)]
    pub(super) max_retries: u8,
    #[serde(default)]
    pub(super) stop_conditions: Vec<String>,
    #[serde(default)]
    pub(super) max_total_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) phase_id: Option<String>,
    #[serde(default)]
    pub(super) require_hard_token_cap: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) retry_deadline_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) goal_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) expected_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) idempotency_key: Option<String>,
    #[allow(dead_code)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) expires_at: Option<u64>,
    #[serde(rename = "async", default, skip_serializing_if = "Option::is_none")]
    pub(super) async_mode: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) execution_source: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PhaseTask {
    pub(super) task_id: String,
    pub(super) prompt: String,
    #[serde(default)]
    pub(super) depends_on: Vec<String>,
    #[serde(default)]
    pub(super) role: Role,
    #[serde(default)]
    pub(super) owned_files: Vec<String>,
    #[serde(default)]
    pub(super) files: Vec<String>,
    #[serde(default)]
    pub(super) query: String,
    #[serde(default)]
    pub(super) max_retries: Option<u8>,
    #[serde(default = "free_pool", alias = "costTier")]
    pub(super) cost_tier: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) model: Option<String>,
    #[serde(default)]
    pub(super) review_distinct_from: Vec<String>,
    #[serde(default)]
    pub(super) require_distinct_family: bool,
    #[serde(default)]
    pub(super) compact_receipt: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PhaseGoal {
    #[serde(default)]
    pub(super) mode: Option<String>,
    pub(super) goal: String,
    pub(super) acceptance_criteria: Vec<String>,
    #[serde(default)]
    pub(super) context_files: Vec<String>,
    #[serde(default)]
    pub(super) writable_files: Vec<String>,
    #[serde(default = "default_max_tasks")]
    pub(super) max_tasks: usize,
    #[serde(default = "default_goal_retries")]
    pub(super) max_retries: u8,
    #[serde(default = "free_pool", alias = "costTier")]
    max_cost_tier: String,
    #[serde(default)]
    pub(super) planner_model: Option<String>,
    #[serde(default)]
    pub(super) worker_model: Option<String>,
    #[serde(default)]
    pub(super) lock_worker_model: bool,
    #[serde(default)]
    pub(super) stop_conditions: Vec<String>,
    #[serde(default)]
    pub(super) max_total_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) phase_id: Option<String>,
    #[serde(default)]
    pub(super) require_hard_token_cap: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) retry_deadline_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) goal_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) expected_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) idempotency_key: Option<String>,
    #[allow(dead_code)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) expires_at: Option<u64>,
    #[serde(rename = "async", default, skip_serializing_if = "Option::is_none")]
    pub(super) async_mode: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) execution_source: Option<String>,
}

/// Optional exclusion and budget hints forwarded to the dispatcher.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct DispatchHints {
    pub(super) remaining_tokens: Option<u64>,
    pub(super) max_output_tokens: Option<u64>,
    pub(super) idempotency_key: Option<String>,
    pub(super) exclude_slots: Vec<String>,
    pub(super) exclude_models: Vec<String>,
    pub(super) exclude_families: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PhaseLoop {
    pub(super) mode: String,
    pub(super) goal: String,
    pub(super) acceptance_criteria: Vec<String>,
    #[serde(default)]
    pub(super) role: Role,
    #[serde(default)]
    pub(super) files: Vec<String>,
    #[serde(default)]
    pub(super) query: String,
    #[serde(default)]
    pub(super) owned_files: Vec<String>,
    #[serde(default)]
    pub(super) worker_model: Option<String>,
    #[serde(default)]
    pub(super) reviewer_model: Option<String>,
    #[serde(default = "default_max_laps")]
    pub(super) max_laps: u8,
    #[serde(default = "free_pool", alias = "costTier")]
    max_cost_tier: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub(super) enum PhaseRequest {
    Loop(PhaseLoop),
    Goal(PhaseGoal),
    Plan(PhasePlan),
}

fn default_max_tasks() -> usize {
    16
}

fn default_goal_retries() -> u8 {
    1
}

fn default_max_laps() -> u8 {
    2
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LoopLapOutcome {
    lap: u8,
    worker_status: String,
    l0_passed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    l0_issues: Vec<String>,
    reviewer_called: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    reviewer_verdict: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reviewer_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    reviewer_issues: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    changed_files: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_output: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_receipt: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reviewer_receipt: Option<Value>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LoopReport {
    mode: &'static str,
    status: &'static str,
    stop_reason: &'static str,
    verified: bool,
    cost_tier: &'static str,
    laps_completed: u8,
    max_laps: u8,
    laps: Vec<LoopLapOutcome>,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(super) enum Role {
    #[default]
    Readonly,
    Writer,
}

impl Role {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Readonly => "readonly",
            Self::Writer => "writer",
        }
    }
}

fn free_pool() -> String {
    "free_pool".into()
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TaskOutcome {
    task_id: String,
    role: String,
    status: String,
    attempts: u8,
    verified: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    attempt_errors: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    receipt: Option<Value>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    independent_review_degraded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    independent_review_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compact_receipt_char_budget: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compact_receipt_chars: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compact_receipt_within_budget: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum AttemptError {
    /// The executor confirms that this attempt did not create an accepted job.
    Retryable(String),
    /// The result is ambiguous or cannot safely be retried.
    Fatal(String),
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AttemptRecord {
    attempt: u8,
    task_id: String,
    role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    slot_id: Option<String>,
    status: String,
    usage_known: bool,
    tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PhaseReport {
    status: &'static str,
    verified: bool,
    cost_tier: &'static str,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    stop_conditions: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_total_tokens: Option<u64>,
    #[serde(default)]
    pub(super) total_tokens_used: u64,
    usage_complete: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    termination_reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    budget: Option<super::phase_budget::BudgetSnapshot>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    independent_review_degraded: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    attempts: Vec<AttemptRecord>,
    plan: Vec<TaskPlanSummary>,
    tasks: Vec<TaskOutcome>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct TaskPlanSummary {
    task_id: String,
    role: &'static str,
    depends_on: Vec<String>,
    files: Vec<String>,
    owned_files: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}

struct PhaseRunCtx<'a> {
    root: &'a Path,
    native_writer: bool,
    include_pool_wrapper: bool,
    validated: &'a ValidatedPlan,
}

struct PhaseRunState {
    outcomes: Vec<Option<TaskOutcome>>,
    provenances: Vec<Option<TaskProvenance>>,
    attempts: Vec<AttemptRecord>,
    ledger: super::phase_budget::PhaseBudgetLedger,
    termination_reason: Option<&'static str>,
    any_review_degraded: bool,
}

impl PhaseRunState {
    fn budget_stop(&self, limit: Option<u64>) -> Option<&'static str> {
        if !self.ledger.is_usage_complete()
            && self.ledger.unknown_reason().as_deref()
                == Some("zero_claimed_without_complete_metering")
        {
            return Some("budget_usage_unknown");
        }
        let cap = limit?;
        if self.ledger.known_spent_floor() >= cap {
            Some("budget_token_limit_exceeded")
        } else if !self.ledger.is_usage_complete() {
            Some("budget_usage_unknown")
        } else {
            None
        }
    }
}

struct TaskAttemptResult {
    status: &'static str,
    attempts: u8,
    output: Option<String>,
    error: Option<String>,
    attempt_errors: Vec<String>,
    receipt: Option<Value>,
}

/// Parse, validate, and execute a complete phase. The plan is fully validated
/// before `execute` is called for the first task.
#[cfg(test)]
pub(super) fn run_phase(
    root: &Path,
    writer_enabled: bool,
    raw_plan: Value,
    mut execute: impl FnMut(&PhaseTask, u8, &str) -> std::result::Result<Value, AttemptError>,
) -> Result<PhaseReport> {
    run_phase_with_hints(
        root,
        writer_enabled,
        false,
        raw_plan,
        |task, attempt, prompt, _hints| execute(task, attempt, prompt),
    )
}

#[allow(dead_code)]
pub(super) fn run_phase_with_mode(
    root: &Path,
    writer_enabled: bool,
    native_writer: bool,
    raw_plan: Value,
    mut execute: impl FnMut(&PhaseTask, u8, &str) -> std::result::Result<Value, AttemptError>,
) -> Result<PhaseReport> {
    run_phase_with_hints(
        root,
        writer_enabled,
        native_writer,
        raw_plan,
        |task, attempt, prompt, _hints| execute(task, attempt, prompt),
    )
}

pub(super) fn run_phase_with_hints(
    root: &Path,
    writer_enabled: bool,
    native_writer: bool,
    raw_plan: Value,
    execute: impl FnMut(
        &PhaseTask,
        u8,
        &str,
        &DispatchHints,
    ) -> std::result::Result<Value, AttemptError>,
) -> Result<PhaseReport> {
    run_metered_phase(
        root,
        writer_enabled,
        native_writer,
        raw_plan,
        Some(0),
        execute,
    )
}

pub(super) fn run_metered_phase(
    root: &Path,
    writer_enabled: bool,
    native_writer: bool,
    raw_plan: Value,
    planner_tokens: Option<u64>,
    execute: impl FnMut(
        &PhaseTask,
        u8,
        &str,
        &DispatchHints,
    ) -> std::result::Result<Value, AttemptError>,
) -> Result<PhaseReport> {
    let cap = raw_plan.get("maxTotalTokens").and_then(Value::as_u64);
    let require_hard = raw_plan
        .get("requireHardTokenCap")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let ledger = super::phase_budget::PhaseBudgetLedger::new(
        cap,
        require_hard,
        super::phase_budget::BudgetEnforcementCapability::native_openai_loopback(),
    );
    match planner_tokens {
        Some(0) => {}
        Some(n) => {
            ledger.settle(
                "planner",
                super::phase_budget::BudgetStage::Planner,
                super::phase_budget::UsageSample {
                    total_tokens: Some(n),
                    usage_known: true,
                    ..Default::default()
                },
            );
        }
        None => {
            ledger.settle(
                "planner",
                super::phase_budget::BudgetStage::Planner,
                super::phase_budget::UsageSample {
                    usage_known: false,
                    ..Default::default()
                },
            );
        }
    }
    run_metered_phase_inner(
        root,
        writer_enabled,
        native_writer,
        false,
        raw_plan,
        &ledger,
        execute,
    )
}

pub(super) fn run_metered_phase_with_ledger(
    root: &Path,
    writer_enabled: bool,
    native_writer: bool,
    raw_plan: Value,
    ledger: &super::phase_budget::PhaseBudgetLedger,
    execute: impl FnMut(
        &PhaseTask,
        u8,
        &str,
        &DispatchHints,
    ) -> std::result::Result<Value, AttemptError>,
) -> Result<PhaseReport> {
    run_metered_phase_inner(
        root,
        writer_enabled,
        native_writer,
        true,
        raw_plan,
        ledger,
        execute,
    )
}

fn run_metered_phase_inner(
    root: &Path,
    writer_enabled: bool,
    native_writer: bool,
    include_pool_wrapper: bool,
    raw_plan: Value,
    ledger: &super::phase_budget::PhaseBudgetLedger,
    mut execute: impl FnMut(
        &PhaseTask,
        u8,
        &str,
        &DispatchHints,
    ) -> std::result::Result<Value, AttemptError>,
) -> Result<PhaseReport> {
    let plan = parse_plan(raw_plan)?;
    let validated = validate_plan_with_mode(root, writer_enabled, native_writer, plan)?;
    let mut state = PhaseRunState {
        outcomes: vec![None; validated.plan.tasks.len()],
        provenances: vec![None; validated.plan.tasks.len()],
        attempts: Vec::new(),
        ledger: ledger.clone(),
        termination_reason: None,
        any_review_degraded: false,
    };
    let ctx = PhaseRunCtx {
        root,
        native_writer,
        include_pool_wrapper,
        validated: &validated,
    };

    for &index in &validated.order {
        let task = &validated.plan.tasks[index];
        if let Some(reason) = state.budget_stop(validated.plan.max_total_tokens) {
            state.termination_reason = Some(reason);
            state.outcomes[index] = Some(skipped_task_outcome(task, "stopped", reason));
            continue;
        }

        let dependency_outcomes: Vec<TaskOutcome> = validated.dependencies[index]
            .iter()
            .filter_map(|dependency| state.outcomes[*dependency].clone())
            .collect();
        if dependency_outcomes.len() != validated.dependencies[index].len()
            || dependency_outcomes
                .iter()
                .any(|outcome| outcome.status != "completed")
        {
            state.outcomes[index] = Some(skipped_task_outcome(
                task,
                "blocked",
                "one or more dependencies did not complete",
            ));
            continue;
        }

        let result =
            execute_task_attempts(&ctx, &mut state, index, &dependency_outcomes, &mut execute);
        state.outcomes[index] = Some(finalize_task_outcome(&ctx, &mut state, index, result));
    }

    build_phase_report(validated, state)
}

fn skipped_task_outcome(task: &PhaseTask, status: &str, error: &str) -> TaskOutcome {
    TaskOutcome {
        task_id: task.task_id.clone(),
        role: task.role.as_str().into(),
        status: status.into(),
        attempts: 0,
        verified: false,
        output: None,
        error: Some(error.into()),
        attempt_errors: Vec::new(),
        receipt: None,
        independent_review_degraded: false,
        independent_review_note: None,
        compact_receipt_char_budget: task.compact_receipt.then_some(COMPACT_RECEIPT_CHAR_BUDGET),
        compact_receipt_chars: None,
        compact_receipt_within_budget: None,
    }
}

fn execute_task_attempts<F>(
    ctx: &PhaseRunCtx<'_>,
    state: &mut PhaseRunState,
    index: usize,
    dependency_outcomes: &[TaskOutcome],
    execute: &mut F,
) -> TaskAttemptResult
where
    F: FnMut(&PhaseTask, u8, &str, &DispatchHints) -> std::result::Result<Value, AttemptError>,
{
    let task = &ctx.validated.plan.tasks[index];
    let mut hints = build_dispatch_hints(
        task,
        &ctx.validated.review_targets[index],
        &state.provenances,
    );
    let max_attempts = task.max_retries.unwrap_or(ctx.validated.plan.max_retries) + 1;
    let mut res = TaskAttemptResult {
        status: "failed",
        attempts: 0,
        output: None,
        error: None,
        attempt_errors: Vec::new(),
        receipt: None,
    };

    for attempt in 1..=max_attempts {
        if let Some(reason) = state.budget_stop(ctx.validated.plan.max_total_tokens) {
            state.termination_reason = Some(reason);
            res.status = "stopped";
            res.error = Some(reason.into());
            break;
        }
        let prompt = match compose_prompt_with_budget(
            ctx.root,
            task,
            attempt,
            dependency_outcomes,
            ctx.native_writer,
        ) {
            Ok(prompt) => prompt,
            Err(error) => {
                res.error = Some(error);
                break;
            }
        };
        let stage = if attempt > 1 {
            super::phase_budget::BudgetStage::Retry
        } else if !ctx.validated.review_targets[index].is_empty() {
            super::phase_budget::BudgetStage::Review
        } else {
            super::phase_budget::BudgetStage::Execute
        };
        let call_id = format!("task:{}:attempt:{attempt}", task.task_id);
        let native_writer_owned =
            (ctx.native_writer && task.role == Role::Writer).then_some(task.owned_files.as_slice());
        let est_in = match estimate_task_input_tokens(ctx, task, &prompt, native_writer_owned) {
            Ok(n) => n,
            Err(error) => {
                res.error = Some(error);
                break;
            }
        };
        let reservation = match reserve_task_attempt(&state.ledger, &call_id, stage, est_in) {
            Ok(r) => r,
            Err(reason) => {
                state.termination_reason = Some(reason);
                res.status = "stopped";
                res.error = Some(reason.into());
                break;
            }
        };
        let call_headroom = reservation
            .estimated_input_tokens
            .saturating_add(reservation.max_output_tokens);
        hints.remaining_tokens = ctx.validated.plan.max_total_tokens.map(|_| call_headroom);
        hints.max_output_tokens = ctx
            .validated
            .plan
            .max_total_tokens
            .map(|_| reservation.max_output_tokens);
        hints.idempotency_key = Some(call_id.clone());
        res.attempts = attempt;
        let outcome = execute(task, attempt, &prompt, &hints);
        settle_and_record_attempt(state, task, attempt, &call_id, stage, &outcome);
        let done = apply_attempt_result(task, outcome, &mut res);
        if let Some(reason) = state.budget_stop(ctx.validated.plan.max_total_tokens)
            && (res.status != "completed"
                || !state.ledger.is_usage_complete()
                || ctx
                    .validated
                    .plan
                    .max_total_tokens
                    .is_some_and(|l| state.ledger.known_spent_floor() > l))
        {
            state.termination_reason = Some(reason);
        }
        if done {
            break;
        }
    }
    res
}

fn settle_and_record_attempt(
    state: &mut PhaseRunState,
    task: &PhaseTask,
    attempt: u8,
    call_id: &str,
    stage: super::phase_budget::BudgetStage,
    outcome: &std::result::Result<Value, AttemptError>,
) {
    match outcome {
        Ok(receipt) => {
            let is_failed_attempt = receipt.get("status").and_then(Value::as_str)
                != Some("completed")
                || receipt.get("ok") == Some(&Value::Bool(false))
                || receipt.get("isError") == Some(&Value::Bool(true));
            let text_nonempty = receipt
                .get("output")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty());
            let writer_changes = task.role == Role::Writer
                && receipt
                    .get("changedFiles")
                    .and_then(Value::as_array)
                    .is_some_and(|a| !a.is_empty());
            let output_nonempty = text_nonempty || writer_changes;
            let sample = super::phase_budget::usage_sample_from_value(receipt);
            let (charged, complete) = super::phase_budget::evaluate_usage_sample(&sample);
            let attempt_known =
                complete && !(!is_failed_attempt && output_nonempty && charged == 0);
            let settled = state.ledger.settle_with_outcome(
                call_id,
                stage,
                sample,
                is_failed_attempt,
                output_nonempty,
            );
            let prov = extract_provenance(Some(receipt));
            let err_text = receipt
                .get("error")
                .or_else(|| receipt.get("reason"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            state.attempts.push(AttemptRecord {
                attempt,
                task_id: task.task_id.clone(),
                role: task.role.as_str().into(),
                model: prov.model,
                slot_id: prov.slot_id,
                status: receipt
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_owned(),
                usage_known: attempt_known,
                tokens: settled.charged_tokens,
                error: err_text,
            });
        }
        Err(AttemptError::Retryable(err)) => {
            state.ledger.abort_reservation(call_id, false);
            state.attempts.push(AttemptRecord {
                attempt,
                task_id: task.task_id.clone(),
                role: task.role.as_str().into(),
                model: task.model.clone(),
                slot_id: None,
                status: "retryable_error".into(),
                usage_known: true,
                tokens: 0,
                error: Some(err.clone()),
            });
        }
        Err(AttemptError::Fatal(err)) => {
            state.ledger.abort_reservation(call_id, true);
            state.attempts.push(AttemptRecord {
                attempt,
                task_id: task.task_id.clone(),
                role: task.role.as_str().into(),
                model: task.model.clone(),
                slot_id: None,
                status: "fatal_error".into(),
                usage_known: false,
                tokens: 0,
                error: Some(err.clone()),
            });
        }
    }
}

fn estimate_task_input_tokens(
    ctx: &PhaseRunCtx<'_>,
    task: &PhaseTask,
    prompt: &str,
    native_writer_owned: Option<&[String]>,
) -> Result<u64> {
    if ctx.include_pool_wrapper {
        let wire_preview = super::pool::preview_outbound_prompt(
            ctx.root,
            prompt,
            &task.query,
            &task.files,
            task.role == Role::Writer,
            native_writer_owned,
        )?;
        Ok(super::phase_budget::PhaseBudgetLedger::estimate_input_tokens(&wire_preview))
    } else {
        let mut direct = prompt.to_owned();
        if (!task.files.is_empty() || !task.query.is_empty())
            && let Ok(snippets) = super::scan::scan(ctx.root, &task.query, &task.files)
        {
            direct.push_str(&snippets);
        }
        Ok(super::phase_budget::PhaseBudgetLedger::estimate_input_tokens(&direct))
    }
}

fn reserve_task_attempt(
    ledger: &super::phase_budget::PhaseBudgetLedger,
    call_id: &str,
    stage: super::phase_budget::BudgetStage,
    estimated_input_tokens: u64,
) -> std::result::Result<super::phase_budget::BudgetReservation, &'static str> {
    ledger
        .try_reserve(super::phase_budget::ReserveRequest {
            call_id: call_id.to_owned(),
            stage,
            estimated_input_tokens,
            desired_output_cap: None,
            min_output_tokens: 1,
            explicit_reserve: None,
        })
        .map_err(|block| static_budget_reason(&block.reason_code))
}

fn static_budget_reason(code: &str) -> &'static str {
    match code {
        "budget_hard_cap_unsupported" => "budget_hard_cap_unsupported",
        "budget_usage_unknown" => "budget_usage_unknown",
        "budget_insufficient_for_next_call" => "budget_insufficient_for_next_call",
        _ => "budget_token_limit_exceeded",
    }
}

fn apply_attempt_result(
    task: &PhaseTask,
    outcome: std::result::Result<Value, AttemptError>,
    res: &mut TaskAttemptResult,
) -> bool {
    match outcome {
        Ok(mut receipt) => match inspect_receipt(task, &mut receipt) {
            ReceiptState::Completed(output) => {
                res.output = output;
                res.receipt = Some(receipt);
                res.status = "completed";
                res.error = None;
                true
            }
            ReceiptState::Retryable(error) => {
                res.attempt_errors.push(error.clone());
                res.error = Some(error);
                res.receipt = Some(receipt);
                false
            }
            ReceiptState::Fatal(error) => {
                res.attempt_errors.push(error.clone());
                res.error = Some(error);
                res.receipt = (receipt
                    .pointer("/fault/acceptanceState")
                    .and_then(Value::as_str)
                    == Some("unknown"))
                .then_some(receipt);
                true
            }
        },
        Err(AttemptError::Retryable(error)) => {
            res.attempt_errors.push(error.clone());
            res.error = Some(error);
            res.receipt = None;
            false
        }
        Err(AttemptError::Fatal(error)) => {
            res.attempt_errors.push(error.clone());
            res.error = Some(error);
            res.receipt = None;
            true
        }
    }
}

fn finalize_task_outcome(
    ctx: &PhaseRunCtx<'_>,
    state: &mut PhaseRunState,
    index: usize,
    mut result: TaskAttemptResult,
) -> TaskOutcome {
    let task = &ctx.validated.plan.tasks[index];
    let current_prov = extract_provenance(result.receipt.as_ref());
    let (independent_review_degraded, independent_review_note) =
        if result.status == "completed" && !ctx.validated.review_targets[index].is_empty() {
            evaluate_heterogeneous_review(
                task,
                &ctx.validated.plan.tasks,
                &ctx.validated.review_targets[index],
                &state.provenances,
                &current_prov,
            )
        } else {
            (false, None)
        };
    if independent_review_degraded {
        state.any_review_degraded = true;
        if let Some(Value::Object(map)) = result.receipt.as_mut() {
            map.insert("independentReviewDegraded".into(), Value::Bool(true));
            if let Some(note) = independent_review_note.as_ref() {
                map.insert("independentReviewNote".into(), Value::String(note.clone()));
            }
        }
    }
    state.provenances[index] = Some(current_prov);

    let (compact_receipt_char_budget, compact_receipt_chars, compact_receipt_within_budget) =
        if task.compact_receipt {
            let chars = result.output.as_ref().map(|s| s.chars().count());
            let within = chars.map(|c| c <= COMPACT_RECEIPT_CHAR_BUDGET);
            if let Some(Value::Object(map)) = result.receipt.as_mut() {
                map.insert(
                    "compactReceiptCharBudget".into(),
                    json!(COMPACT_RECEIPT_CHAR_BUDGET),
                );
                if let Some(c) = chars {
                    map.insert("compactReceiptChars".into(), json!(c));
                }
                if let Some(ok) = within {
                    map.insert("compactReceiptWithinBudget".into(), Value::Bool(ok));
                }
            }
            (Some(COMPACT_RECEIPT_CHAR_BUDGET), chars, within)
        } else {
            (None, None, None)
        };

    TaskOutcome {
        task_id: task.task_id.clone(),
        role: task.role.as_str().into(),
        status: result.status.into(),
        attempts: result.attempts,
        verified: false,
        output: result.output,
        error: result.error,
        attempt_errors: result.attempt_errors,
        receipt: result.receipt,
        independent_review_degraded,
        independent_review_note,
        compact_receipt_char_budget,
        compact_receipt_chars,
        compact_receipt_within_budget,
    }
}

fn build_phase_report(validated: ValidatedPlan, mut state: PhaseRunState) -> Result<PhaseReport> {
    let tasks: Vec<TaskOutcome> = validated
        .order
        .iter()
        .filter_map(|index| state.outcomes[*index].take())
        .collect();
    if tasks.len() != validated.plan.tasks.len() {
        return Err("phase scheduler did not produce one outcome per task".into());
    }
    let status = if state.termination_reason.is_some() {
        "stopped"
    } else if tasks.iter().all(|task| task.status == "completed") {
        "completed"
    } else {
        "failed"
    };
    let plan = validated
        .plan
        .tasks
        .iter()
        .map(|task| TaskPlanSummary {
            task_id: task.task_id.clone(),
            role: task.role.as_str(),
            depends_on: task.depends_on.clone(),
            files: task.files.clone(),
            owned_files: task.owned_files.clone(),
            model: task.model.clone(),
        })
        .collect();
    let snap = state.ledger.snapshot();
    Ok(PhaseReport {
        status,
        verified: false,
        cost_tier: "free_pool",
        stop_conditions: validated.plan.stop_conditions,
        max_total_tokens: validated.plan.max_total_tokens,
        total_tokens_used: snap.known_spent_floor,
        usage_complete: snap.usage_complete,
        termination_reason: state.termination_reason,
        budget: Some(snap),
        independent_review_degraded: state.any_review_degraded,
        attempts: state.attempts,
        plan,
        tasks,
    })
}
