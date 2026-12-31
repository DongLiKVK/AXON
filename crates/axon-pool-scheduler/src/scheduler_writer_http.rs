//! HTTP tool-calling writer execution shell for PoolScheduler.

use axon_core::ExecutionStatus;

use super::*;
use crate::scheduler::SlotNotifyGuard;
use crate::scheduler_writer_policy::{
    CooldownAction, FailoverDirective, build_attempt_id, build_http_writer_config,
    decide_http_writer_failure_with_cooldown, extract_cost_visibility, format_route_summary,
};
use axon_pool_transport::ledger::{DispatchFinish, StageTimings};
use axon_pool_transport::write_receipt_reconcile::{WriteReceiptVerdict, is_receipt_loss_error};
use axon_pool_worktree::http_writer::{
    HttpWriterError, HttpWriterOutcome, run_http_tool_writer_with_limits,
};
use axon_pool_worktree::retry_support::{WriterFailureDiag, write_writer_failure_diag};

#[allow(clippy::too_many_arguments)]
fn decide_http_failure(
    failure_reason: &'static str,
    error: &PoolError,
    mutated_worktree: bool,
    has_logical_task: bool,
    failure_signature: Option<&str>,
    prev_failures: u32,
    route_event_tag: &str,
    profile: &axon_pool_transport::policy_profile::PolicyProfile,
) -> crate::scheduler_writer_policy::HttpWriterFailureDecision {
    decide_http_writer_failure_with_cooldown(
        failure_reason,
        error,
        mutated_worktree,
        has_logical_task,
        failure_signature,
        prev_failures,
        route_event_tag,
        profile.cooldown_base_ms,
        profile.cooldown_max_ms,
    )
}

fn apply_http_receipt_reconciliation(
    ledger: &mut PoolLedger,
    ctx: &WriterDispatchContext<'_>,
    attempt_id: &str,
    kernel_attempt: Option<&ActiveKernelAttempt>,
    mutated: bool,
    finish_ms: u64,
    decision: &mut crate::scheduler_writer_policy::HttpWriterFailureDecision,
) -> axon_pool_transport::write_receipt_reconcile::WriteReceiptReconciliation {
    let rec = axon_pool_transport::write_receipt_reconcile::reconcile_lost_write_receipt(
        ledger,
        ctx.worktree_path,
        ctx.base_head,
        &ctx.req.request_id,
        attempt_id,
        kernel_attempt.map(|k| k.run_id.as_str()),
        kernel_attempt.map(|k| k.task_id.as_str()),
        mutated,
        mutated,
        finish_ms,
    );
    if matches!(
        rec.verdict,
        axon_pool_transport::write_receipt_reconcile::WriteReceiptVerdict::Indeterminate
            | axon_pool_transport::write_receipt_reconcile::WriteReceiptVerdict::AlreadyCommitted
    ) {
        decision.failover = FailoverDirective::StopAndReturnError;
    }
    if rec.verdict
        == axon_pool_transport::write_receipt_reconcile::WriteReceiptVerdict::Indeterminate
    {
        decision.failure_reason = "write_receipt_indeterminate";
    }
    rec
}

#[allow(clippy::too_many_arguments)]
fn persist_http_failure_diag(
    ctx: &WriterDispatchContext<'_>,
    slot_id: &str,
    resolved_model: String,
    attempt_id: &str,
    werr: &HttpWriterError,
    reconciled: Option<&axon_pool_transport::write_receipt_reconcile::WriteReceiptReconciliation>,
    retain_dirty: bool,
    finish_ms: u64,
) {
    let mut diag = WriterFailureDiag {
        slot_id: Some(slot_id.to_string()),
        failure_reason: werr.failure_reason.to_string(),
        failure_signature: werr.failure_signature.clone(),
        verify_output: werr.verify_output.clone(),
        model: Some(resolved_model),
        usage: Some(werr.usage.clone()),
        reconciliation_verdict: None,
        operation_id: Some(attempt_id.to_string()),
    };
    if let Some(rec) = reconciled {
        diag.reconciliation_verdict = Some(rec.verdict);
        if rec.verdict == WriteReceiptVerdict::Indeterminate {
            diag.failure_reason = "write_receipt_indeterminate".to_string();
        }
        let dirty = rec.worktree_dirty.unwrap_or(werr.mutated_worktree)
            || rec.head_advanced.unwrap_or(false);
        let _ = axon_pool_worktree::worktree_artifact_manifest::apply_failed_worktree_retention(
            ctx.worktree_path,
            &ctx.req.request_id,
            Some(slot_id),
            ctx.base_head,
            &diag.failure_reason,
            dirty,
            retain_dirty,
            finish_ms,
        );
    }
    let _ = write_writer_failure_diag(ctx.worktree_path, &diag);
}

#[allow(clippy::too_many_arguments)]
fn record_http_failure_finish(
    ledger: &PoolLedger,
    attempt_id: &str,
    decision: &crate::scheduler_writer_policy::HttpWriterFailureDecision,
    werr: &HttpWriterError,
    reconciled: Option<&axon_pool_transport::write_receipt_reconcile::WriteReceiptReconciliation>,
    cost_known: bool,
    cost_unit: Option<&str>,
    cost_amount: Option<u64>,
    timings: StageTimings,
    redaction_cats_csv: Option<&str>,
    route: RouteMetaRef<'_>,
    finish_ms: u64,
) {
    let is_unbilled_release = matches!(
        decision.kernel,
        KernelSettlementAction::ReleaseUnbilled { .. }
    ) && reconciled.is_none_or(|r| {
        r.verdict
            != axon_pool_transport::write_receipt_reconcile::WriteReceiptVerdict::Indeterminate
    });
    let fin_cost_known = cost_known || is_unbilled_release;
    let fin_cost_unit = if is_unbilled_release && !cost_known {
        Some("pool_logical_units")
    } else {
        cost_unit
    };
    let fin_cost_amount = if is_unbilled_release && !cost_known {
        Some(0)
    } else {
        cost_amount
    };
    if let Some(sig) = werr.failure_signature.as_deref() {
        let _ = ledger.record_failure_signature(attempt_id, sig, true);
    }
    let _ = ledger.record_finish(&DispatchFinish {
        request_id: attempt_id,
        status: decision.status_label,
        prompt_tokens: werr.usage.prompt_tokens,
        completion_tokens: werr.usage.completion_tokens,
        total_tokens: werr.usage.total_tokens,
        cached_prompt_tokens: werr.usage.cached_tokens,
        finish_reason: None,
        cost_known: fin_cost_known,
        cost_unit: fin_cost_unit,
        cost_amount: fin_cost_amount,
        latency_ms: werr.latency_ms,
        error_code: Some(&decision.err_code),
        finished_at_ms: finish_ms,
        empty_output: false,
        failure_class: Some(decision.failure_class.as_str()),
        failure_reason: Some(decision.failure_reason),
        timings,
        redaction_hits: Some(werr.redaction_hits),
        redaction_categories: redaction_cats_csv,
        routing_reason: route.reason,
        routing_snapshot_sha256: route.snapshot_sha256,
    });
}

#[allow(clippy::too_many_arguments)]
fn settle_and_cool_http_failure(
    ledger: &mut PoolLedger,
    ep_id: &str,
    decision: &crate::scheduler_writer_policy::HttpWriterFailureDecision,
    kernel_attempt: Option<&ActiveKernelAttempt>,
    reconciled: Option<&axon_pool_transport::write_receipt_reconcile::WriteReceiptReconciliation>,
    cost_unit: Option<&str>,
    cost_amount: Option<u64>,
    finish_ms: u64,
) {
    let skip_kernel_release = reconciled.is_some_and(|r| {
        r.verdict
            == axon_pool_transport::write_receipt_reconcile::WriteReceiptVerdict::Indeterminate
            && matches!(
                decision.kernel,
                KernelSettlementAction::ReleaseUnbilled { .. }
            )
    });
    if !skip_kernel_release {
        let _ = settle_kernel_attempt(
            ledger,
            kernel_attempt,
            &decision.kernel,
            cost_unit,
            cost_amount,
            finish_ms,
        );
    }
    if let CooldownAction::ApplyCooldown { cooldown_ms } = decision.cooldown {
        let _ = ledger.record_slot_failure(
            ep_id,
            &decision.err_code,
            finish_ms.saturating_add(cooldown_ms),
            finish_ms,
        );
    }
}

impl PoolScheduler {
    pub(super) fn execute_http_writer_candidate(
        &self,
        ctx: &WriterDispatchContext<'_>,
        ep: &EndpointConfig,
        route: RouteMetaRef<'_>,
        attempt_idx: &mut usize,
    ) -> Result<Option<CandidateOutcome>, PoolError> {
        if ctx.req.slot_id.is_some()
            && let Some(model) = ctx.req.model.as_deref()
            && !Self::exact_http_model(ep, model)
        {
            return Err(PoolError::InvalidRequest(
                "pinned model unavailable on selected slot".into(),
            ));
        }
        let _slot_notify = SlotNotifyGuard(self);
        let guards = &self.guards[&ep.id];
        let Ok(slot_permit) = guards.limiter.try_acquire() else {
            return Ok(None);
        };
        let Ok(is_probe) = guards.breaker.before_call() else {
            drop(slot_permit);
            return Ok(None);
        };
        self.notify_all_waiters();
        let key_opt = match &ep.api_key_env {
            Some(env_name) => match self.resolve_api_key(env_name) {
                Some(v) => Some(v),
                None => {
                    guards.breaker.record_failure(is_probe, false);
                    drop(slot_permit);
                    return Ok(Some(CandidateOutcome::Continue(PoolError::MissingEnvVar(
                        env_name.clone(),
                    ))));
                }
            },
            None => None,
        };

        let total_queue_wait_ms = ctx.total_queue_wait_ms();
        let model = self.resolve_endpoint_model_for(
            ctx.req.model.as_deref(),
            ctx.req.slot_id.as_deref(),
            ep,
        );
        let attempt_id = build_attempt_id(&ctx.req.request_id, *attempt_idx, &ep.id);
        *attempt_idx += 1;

        let kernel_attempt = self.reserve_optional_kernel_attempt(ctx, &attempt_id)?;
        let start_ms = wall_now_ms();
        let (prefix_hash, prefix_bytes) =
            axon_pool_worktree::http_writer::frozen_writer_prefix_digest();
        self.record_writer_dispatch_start(
            ctx,
            &attempt_id,
            "openai_tool_writer",
            &ep.id,
            &ep.family,
            &model,
            ep.cost_tier.as_str(),
            start_ms,
            kernel_attempt.as_ref(),
            0,
            None,
            Some((prefix_hash.as_str(), prefix_bytes)),
            route,
        )?;
        let call = self.announce_and_run_http_writer(ctx, ep, &model, key_opt);
        let finish_ms = wall_now_ms();

        let outcome = match call {
            Ok(out) => CandidateOutcome::Completed(Box::new(self.record_http_writer_success(
                ctx,
                ep,
                guards,
                is_probe,
                attempt_id,
                kernel_attempt.as_ref(),
                route,
                total_queue_wait_ms,
                finish_ms,
                out,
            )?)),
            Err(werr) => self.record_http_writer_failure(
                ctx,
                ep,
                guards,
                is_probe,
                &attempt_id,
                kernel_attempt.as_ref(),
                route,
                total_queue_wait_ms,
                finish_ms,
                *werr,
            ),
        };
        drop(slot_permit);
        Ok(Some(outcome))
    }

    fn announce_and_run_http_writer(
        &self,
        ctx: &WriterDispatchContext<'_>,
        ep: &EndpointConfig,
        model: &str,
        key_opt: Option<String>,
    ) -> Result<HttpWriterOutcome, Box<HttpWriterError>> {
        if let Some(ref cb) = ctx.observer {
            cb(DispatchLiveEvent::SlotSelected {
                slot_id: ep.id.clone(),
                display_name: ep.display_name.clone(),
                family: ep.family.clone(),
                model: model.to_string(),
                cost_tier: ep.cost_tier,
                backend_kind: "openai_http_writer",
            });
            cb(DispatchLiveEvent::Stage {
                stage: "running_model",
                detail: None,
            });
        }
        let mut hw_cfg = build_http_writer_config(
            ctx.req.max_turns.map(|v| v as u32),
            self.config.policy.max_http_writer_turns as u32,
            ctx.req.max_tokens,
            ctx.req.timeout_ms,
            ep.timeout_ms,
            MIN_HTTP_WRITER_TIMEOUT_MS,
            ctx.req.verify_command.clone(),
            ctx.req
                .verify_timeout_ms
                .unwrap_or(DEFAULT_VERIFY_TIMEOUT_MS),
            self.config.policy.outbound_secret_policy,
        );
        let active_profile = self.active_policy_profile();
        let (ref_max_count, ref_max_bytes) = active_profile.reference_file_limits();
        hw_cfg.cargo_target_dir = ctx.req.cargo_target_dir.clone();
        hw_cfg.reference_files = ctx.req.reference_files.clone();
        hw_cfg.reference_files_max_count = ref_max_count;
        hw_cfg.reference_files_max_bytes = ref_max_bytes;
        hw_cfg.read_delta_enabled = active_profile.read_delta_enabled;
        hw_cfg.reasoning_effort = ep.reasoning_effort.clone();
        let mut req_headers = ep.headers.clone();
        if !req_headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("x-axon-affinity"))
        {
            let (prefix_hash, _) =
                axon_pool_worktree::http_writer::frozen_writer_prefix_digest();
            let raw_aff = format!(
                "{}|{}|{}",
                ctx.base_head,
                prefix_hash,
                ctx.req.effective_task_profile_key()
            );
            let aff = &axon_core::sha256_hex(raw_aff.as_bytes())[..16];
            req_headers.insert("X-Axon-Affinity".to_string(), aff.to_string());
        }
        let call = run_http_tool_writer_with_limits(
            &ep.base_url,
            key_opt.as_deref(),
            &req_headers,
            model,
            &ctx.req.prompt,
            ctx.worktree_path,
            &ctx.req.owned_files,
            &hw_cfg,
            ctx.cancel,
            ctx.phase_token_limit,
            ctx.req.slot_id.is_some() && ctx.req.model.is_some(),
        );
        drop(key_opt);
        call.map_err(Box::new)
    }

    #[allow(clippy::too_many_arguments)]
    fn record_http_writer_success(
        &self,
        ctx: &WriterDispatchContext<'_>,
        ep: &EndpointConfig,
        guards: &SlotGuards,
        is_probe: bool,
        attempt_id: String,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        route: RouteMetaRef<'_>,
        total_queue_wait_ms: u64,
        finish_ms: u64,
        out: HttpWriterOutcome,
    ) -> Result<DispatchReceipt, PoolError> {
        apply_breaker_action(guards, is_probe, BreakerAction::RecordSuccess);
        self.record_endpoint_domain_success(ep, finish_ms);
        let (cost_known, cost_unit, cost_amount) = extract_cost_visibility(&out.usage);
        let redaction_cats_csv =
            (!out.redaction_categories.is_empty()).then(|| out.redaction_categories.join(","));
        let timings = StageTimings {
            queue_wait_ms: total_queue_wait_ms,
            worktree_ms: ctx.worktree_ms,
            llm_wait_ms: out.latency_ms,
            verify_ms: out.verify_ms,
            ..StageTimings::default()
        };

        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_finish(&DispatchFinish {
            request_id: &attempt_id,
            status: "completed",
            prompt_tokens: out.usage.prompt_tokens,
            completion_tokens: out.usage.completion_tokens,
            total_tokens: out.usage.total_tokens,
            cached_prompt_tokens: out.usage.cached_tokens,
            finish_reason: Some(out.finish_reason.as_str()),
            cost_known,
            cost_unit,
            cost_amount,
            latency_ms: out.latency_ms,
            error_code: None,
            finished_at_ms: finish_ms,
            empty_output: false,
            failure_class: None,
            failure_reason: None,
            timings,
            redaction_hits: Some(out.redaction_hits),
            redaction_categories: redaction_cats_csv.as_deref(),
            routing_reason: route.reason,
            routing_snapshot_sha256: route.snapshot_sha256,
        })?;
        let action = KernelSettlementAction::Finalize {
            status: ExecutionStatus::Succeeded,
            summary: format_route_summary("http tool writer dispatch completed", route.event_tag),
        };
        settle_kernel_attempt(
            &mut ledger,
            kernel_attempt,
            &action,
            cost_unit,
            cost_amount,
            finish_ms,
        )?;
        ledger.record_slot_ok(&ep.id, finish_ms)?;
        drop(ledger);

        Ok(DispatchReceipt {
            request_id: attempt_id,
            slot_id: ep.id.clone(),
            family: ep.family.clone(),
            model: out.model,
            cost_tier: ep.cost_tier,
            text: out.text,
            finish_reason: out.finish_reason,
            usage: out.usage,
            latency_ms: out.latency_ms,
            run_id: kernel_attempt.map(|ka| ka.run_id.clone()),
            logical_task_id: kernel_attempt
                .map(|ka| ka.logical_task_id.clone())
                .or_else(|| ctx.effective_ltask.map(str::to_string)),
            attempt_id: kernel_attempt.map(|ka| ka.attempt_id.clone()),
            reservation_id: kernel_attempt.map(|ka| ka.reservation_id.clone()),
            prefix_hash: out.prefix_hash,
            prefix_bytes: out.prefix_bytes,
            redaction_hits: out.redaction_hits,
            redaction_categories: redaction_cats_csv,
            routing_reason: route.reason.map(str::to_string),
            routing_snapshot_sha256: route.snapshot_sha256.map(str::to_string),
            timings,
            writer_turns: Some(out.turns_used),
            explorer_turns: None,
            verify_passed: ctx
                .req
                .verify_command
                .is_some()
                .then_some(out.verify_passed),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn record_http_writer_failure(
        &self,
        ctx: &WriterDispatchContext<'_>,
        ep: &EndpointConfig,
        guards: &SlotGuards,
        is_probe: bool,
        attempt_id: &str,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        route: RouteMetaRef<'_>,
        total_queue_wait_ms: u64,
        finish_ms: u64,
        werr: HttpWriterError,
    ) -> CandidateOutcome {
        let resolved_model = self.resolve_endpoint_model_for(
            ctx.req.model.as_deref(),
            ctx.req.slot_id.as_deref(),
            ep,
        );
        let verdict_override =
            is_receipt_loss_error(&werr.error, werr.mutated_worktree, werr.mutated_worktree);
        let (cost_known, cost_unit, cost_amount) = extract_cost_visibility(&werr.usage);
        let redaction_cats_csv =
            (!werr.redaction_categories.is_empty()).then(|| werr.redaction_categories.join(","));
        let timings = StageTimings {
            queue_wait_ms: total_queue_wait_ms,
            worktree_ms: ctx.worktree_ms,
            llm_wait_ms: werr.latency_ms,
            verify_ms: werr.verify_ms,
            ..StageTimings::default()
        };

        let (decision, reconciled) = {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let prev_failures = ledger
                .load_slot_health()
                .ok()
                .and_then(|m| m.get(&ep.id).map(|h| h.consecutive_failures))
                .unwrap_or(0);
            let active_profile = self.active_policy_profile();
            let mut decision = decide_http_failure(
                werr.failure_reason,
                &werr.error,
                werr.mutated_worktree,
                ctx.effective_ltask.is_some(),
                werr.failure_signature.as_deref(),
                prev_failures,
                route.event_tag,
                &active_profile,
            );
            let reconciled = verdict_override.then(|| {
                apply_http_receipt_reconciliation(
                    &mut ledger,
                    ctx,
                    attempt_id,
                    kernel_attempt,
                    werr.mutated_worktree,
                    finish_ms,
                    &mut decision,
                )
            });
            record_http_failure_finish(
                &ledger,
                attempt_id,
                &decision,
                &werr,
                reconciled.as_ref(),
                cost_known,
                cost_unit,
                cost_amount,
                timings,
                redaction_cats_csv.as_deref(),
                route,
                finish_ms,
            );
            record_negative_result_if_needed(
                &ledger,
                &decision.negative_result,
                kernel_attempt,
                ctx.effective_ltask,
                ctx.base_head,
                &werr.error.to_string(),
                &ep.id,
                finish_ms,
            );
            settle_and_cool_http_failure(
                &mut ledger,
                &ep.id,
                &decision,
                kernel_attempt,
                reconciled.as_ref(),
                cost_unit,
                cost_amount,
                finish_ms,
            );
            (decision, reconciled)
        };
        persist_http_failure_diag(
            ctx,
            &ep.id,
            resolved_model,
            attempt_id,
            &werr,
            reconciled.as_ref(),
            self.active_policy_profile().retain_dirty_timeout_artifacts,
            finish_ms,
        );

        apply_breaker_action(guards, is_probe, decision.breaker);
        if decision.status_label != "cancelled" {
            self.record_endpoint_domain_error(ep, &werr.error, &decision.err_code, finish_ms);
        }
        match decision.failover {
            FailoverDirective::ContinueNextCandidate => CandidateOutcome::Continue(werr.error),
            FailoverDirective::StopAndReturnError => CandidateOutcome::Stop(werr.error),
        }
    }
}
