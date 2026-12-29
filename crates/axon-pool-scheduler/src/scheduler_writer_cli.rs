//! CLI account writer execution shell for PoolScheduler.

use std::path::Path;
use std::sync::Arc;

use axon_core::ExecutionStatus;
use axon_provider::UsageReport;
use axon_security::l0_redact::scan_outbound_text;

use super::*;
use crate::scheduler::{SlotNotifyGuard, classify_cli_failure_reason};
use crate::scheduler_writer_policy::{
    CliProbeAction, CliWriterFailureDecision, FailoverDirective, build_attempt_id,
    decide_cli_driver_error, decide_cli_empty_receipt, decide_cli_error_result,
    decide_cli_no_edits_result, extract_verify_failure_signature, format_route_summary,
};
use axon_pool_transport::cli_driver::{
    CliBudgetState, CliDriverRunResult, CliProgressCallback, CliProgressEvent,
    is_blocked_human_error, pick_effective_cli_model,
};
use axon_pool_transport::ledger::{DispatchFailureClass, DispatchFinish, StageTimings};
use axon_pool_worktree::http_writer::execute_verify_command_with_target_dir;

fn worktree_has_any_changes(worktree_path: &Path) -> bool {
    match axon_store::worktree_git::git_text(worktree_path, &["status", "--porcelain"]) {
        Ok(status) => !status.trim().is_empty(),
        Err(_) => true,
    }
}

struct CliAttemptMeta<'a> {
    slot_id: String,
    attempt_id: String,
    redaction_hits: u32,
    redaction_cats_csv: Option<String>,
    route: RouteMetaRef<'a>,
    kernel_attempt: Option<ActiveKernelAttempt>,
}

impl PoolScheduler {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_cli_writer_candidate(
        &self,
        ctx: &WriterDispatchContext<'_>,
        acc: &CliAccountConfig,
        probes_snapshot: &BTreeMap<String, CliAccountProbe>,
        needs_local_cli_permit: bool,
        route: RouteMetaRef<'_>,
        attempt_idx: &mut usize,
    ) -> Result<Option<CandidateOutcome>, PoolError> {
        if ctx.req.slot_id.is_some()
            && let Some(model) = ctx.req.model.as_deref()
            && !Self::exact_cli_model(acc, probes_snapshot, model, true)
        {
            return Err(PoolError::InvalidRequest(
                "pinned model unavailable on selected slot".into(),
            ));
        }
        let hg = self.host_guard_status();
        if needs_local_cli_permit
            && self.cli_global_limiter.in_flight() >= hg.effective_cli_concurrency
        {
            return Ok(None);
        }
        let local_cli_permit = if needs_local_cli_permit {
            let Ok(p) = self.cli_global_limiter.try_acquire() else {
                return Ok(None);
            };
            Some(p)
        } else {
            None
        };

        let _slot_notify = SlotNotifyGuard(self);
        let guards = &self.cli_guards[&acc.account];
        let Ok(slot_permit) = guards.limiter.try_acquire() else {
            drop(local_cli_permit);
            return Ok(None);
        };
        let Ok(is_probe) = guards.breaker.before_call() else {
            drop(slot_permit);
            drop(local_cli_permit);
            return Ok(None);
        };
        self.notify_all_waiters();

        let total_queue_wait_ms = ctx.total_queue_wait_ms();
        let probe = probes_snapshot.get(&acc.account);
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = ctx.req.model.as_deref().unwrap_or(&acc.model);
        let model = pick_effective_cli_model(preferred, live_models, budget_state, true);
        let attempt_id = build_attempt_id(
            &ctx.req.request_id,
            *attempt_idx,
            &format!("cli-{}", acc.account),
        );
        *attempt_idx += 1;
        let slot_id = format!("cli:{}", acc.account);

        let secret_policy = self.config.policy.outbound_secret_policy;
        let scan = scan_outbound_text(&ctx.req.prompt, secret_policy);
        let redaction_hits = scan.hits as u32;
        let redaction_cats: Vec<String> = scan.categories.iter().map(|c| c.to_string()).collect();
        let redaction_cats_csv = (!redaction_cats.is_empty()).then(|| redaction_cats.join(","));
        if scan.is_blocked() {
            let err = self.handle_cli_l0_block(
                ctx,
                &slot_id,
                &attempt_id,
                &model,
                total_queue_wait_ms,
                scan.hits,
                redaction_cats,
                redaction_cats_csv.as_deref(),
                route,
            );
            drop(slot_permit);
            drop(local_cli_permit);
            return Ok(Some(CandidateOutcome::Stop(err)));
        }

        let effective_prompt = scan.redacted_text.as_deref().unwrap_or(&ctx.req.prompt);
        let kernel_attempt = self.reserve_optional_kernel_attempt(ctx, &attempt_id)?;
        let start_ms = wall_now_ms();
        let meta = CliAttemptMeta {
            slot_id,
            attempt_id,
            redaction_hits,
            redaction_cats_csv,
            route,
            kernel_attempt,
        };
        let (call, mut timings) = self.start_and_run_cli_writer(
            ctx,
            acc,
            &meta,
            &model,
            effective_prompt,
            start_ms,
            total_queue_wait_ms,
        )?;
        let finish_ms = wall_now_ms();

        let outcome = self.dispatch_cli_outcome(
            ctx,
            acc,
            guards,
            is_probe,
            meta,
            call,
            start_ms,
            finish_ms,
            &mut timings,
        )?;
        drop(slot_permit);
        drop(local_cli_permit);
        Ok(Some(outcome))
    }

    #[allow(clippy::too_many_arguments)]
    fn start_and_run_cli_writer(
        &self,
        ctx: &WriterDispatchContext<'_>,
        acc: &CliAccountConfig,
        meta: &CliAttemptMeta<'_>,
        model: &str,
        effective_prompt: &str,
        start_ms: u64,
        total_queue_wait_ms: u64,
    ) -> Result<(Result<CliDriverRunResult, PoolError>, StageTimings), PoolError> {
        self.record_writer_dispatch_start(
            ctx,
            &meta.attempt_id,
            "cli_account",
            &meta.slot_id,
            "gemini",
            model,
            CostTier::FreePool.as_str(),
            start_ms,
            meta.kernel_attempt.as_ref(),
            meta.redaction_hits,
            meta.redaction_cats_csv.as_deref(),
            None,
            meta.route,
        )?;
        if let Some(ref cb) = ctx.observer {
            cb(DispatchLiveEvent::SlotSelected {
                slot_id: meta.slot_id.clone(),
                display_name: acc.display_name.clone(),
                family: "gemini".into(),
                model: model.to_string(),
                cost_tier: CostTier::FreePool,
                backend_kind: "cli_account",
            });
            cb(DispatchLiveEvent::Stage {
                stage: "running_model",
                detail: None,
            });
        }
        let progress_cb: Option<CliProgressCallback> = ctx.observer.as_ref().cloned().map(|obs| {
            Arc::new(move |ev: CliProgressEvent| obs(DispatchLiveEvent::Progress(ev)))
                as CliProgressCallback
        });
        let llm_t0 = Instant::now();
        let call = self.cli_driver.run_writer_with_progress(
            &acc.account,
            model,
            ctx.worktree_path,
            effective_prompt,
            ctx.req.timeout_ms.unwrap_or(DEFAULT_CLI_WRITER_TIMEOUT_MS),
            ctx.cancel,
            progress_cb,
        );
        let timings = StageTimings {
            queue_wait_ms: total_queue_wait_ms,
            worktree_ms: ctx.worktree_ms,
            llm_wait_ms: llm_t0.elapsed().as_millis() as u64,
            ..StageTimings::default()
        };
        Ok((call, timings))
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_cli_outcome(
        &self,
        ctx: &WriterDispatchContext<'_>,
        acc: &CliAccountConfig,
        guards: &SlotGuards,
        is_probe: bool,
        meta: CliAttemptMeta<'_>,
        call: Result<CliDriverRunResult, PoolError>,
        start_ms: u64,
        finish_ms: u64,
        timings: &mut StageTimings,
    ) -> Result<CandidateOutcome, PoolError> {
        let route_event_tag = meta.route.event_tag;
        let outcome = match call {
            Ok(res) if res.ok && !res.text.trim().is_empty() => {
                self.update_cli_probe_after_run(&acc.account, &res);
                if !worktree_has_any_changes(ctx.worktree_path) {
                    let decision = decide_cli_no_edits_result(route_event_tag);
                    let err = PoolError::Worktree("writer produced no changes".into());
                    self.handle_cli_writer_failure(
                        acc,
                        guards,
                        is_probe,
                        &meta,
                        &decision,
                        res.elapsed_ms,
                        finish_ms,
                        *timings,
                        err,
                    )
                } else {
                    match self.run_cli_verify_step(ctx, &meta, res.elapsed_ms, timings) {
                        Ok(()) => {
                            CandidateOutcome::Completed(Box::new(self.record_cli_writer_success(
                                ctx,
                                guards,
                                is_probe,
                                meta,
                                res.model,
                                res.text,
                                res.elapsed_ms,
                                *timings,
                            )?))
                        }
                        Err(err) => CandidateOutcome::Stop(err),
                    }
                }
            }
            Ok(res) if res.ok => {
                let decision = decide_cli_empty_receipt(res.submitted, route_event_tag);
                let err = PoolError::EmptyOutput {
                    slot_id: meta.slot_id.clone(),
                };
                self.handle_cli_writer_failure(
                    acc,
                    guards,
                    is_probe,
                    &meta,
                    &decision,
                    res.elapsed_ms,
                    finish_ms,
                    *timings,
                    err,
                )
            }
            Ok(res) => {
                let err_code = res.error.unwrap_or_else(|| "CLI_ERROR".into());
                let decision = decide_cli_error_result(
                    &err_code,
                    is_blocked_human_error(&err_code),
                    res.submitted,
                    classify_cli_failure_reason(&err_code),
                    route_event_tag,
                );
                let err = PoolError::CliDriver(format!("{}: {err_code}", acc.account));
                self.handle_cli_writer_failure(
                    acc,
                    guards,
                    is_probe,
                    &meta,
                    &decision,
                    res.elapsed_ms,
                    finish_ms,
                    *timings,
                    err,
                )
            }
            Err(err) => {
                let mut decision = decide_cli_driver_error(&err, route_event_tag);
                self.reconcile_cli_receipt_loss(ctx, acc, &meta, &err, &mut decision, finish_ms);
                let elapsed_ms = finish_ms.saturating_sub(start_ms);
                self.handle_cli_writer_failure(
                    acc, guards, is_probe, &meta, &decision, elapsed_ms, finish_ms, *timings, err,
                )
            }
        };
        Ok(outcome)
    }

    fn reconcile_cli_receipt_loss(
        &self,
        ctx: &WriterDispatchContext<'_>,
        acc: &CliAccountConfig,
        meta: &CliAttemptMeta<'_>,
        err: &PoolError,
        decision: &mut CliWriterFailureDecision,
        finish_ms: u64,
    ) {
        if !axon_pool_transport::write_receipt_reconcile::is_receipt_loss_error(err, true, false) {
            return;
        }
        let rec = {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            axon_pool_transport::write_receipt_reconcile::reconcile_lost_write_receipt(
                &mut ledger,
                ctx.worktree_path,
                ctx.base_head,
                &ctx.req.request_id,
                &meta.attempt_id,
                meta.kernel_attempt.as_ref().map(|k| k.run_id.as_str()),
                meta.kernel_attempt.as_ref().map(|k| k.task_id.as_str()),
                true,
                false,
                finish_ms,
            )
        };
        let is_indet = rec.verdict
            == axon_pool_transport::write_receipt_reconcile::WriteReceiptVerdict::Indeterminate;
        let dirty = rec.worktree_dirty.unwrap_or_else(|| {
            axon_pool_worktree::worktree_artifact_manifest::is_worktree_dirty(ctx.worktree_path)
        }) || rec.head_advanced.unwrap_or(false);
        let failure_reason = if is_indet {
            "write_receipt_indeterminate"
        } else {
            decision.failure_reason
        };
        let retain_dirty = self.active_policy_profile().retain_dirty_timeout_artifacts;
        let _ = axon_pool_worktree::worktree_artifact_manifest::apply_failed_worktree_retention(
            ctx.worktree_path,
            &ctx.req.request_id,
            Some(&meta.slot_id),
            ctx.base_head,
            failure_reason,
            dirty,
            retain_dirty,
            finish_ms,
        );
        let _ = axon_pool_worktree::retry_support::write_writer_failure_diag(
            ctx.worktree_path,
            &axon_pool_worktree::retry_support::WriterFailureDiag {
                slot_id: Some(meta.slot_id.clone()),
                model: Some(acc.model.clone()),
                failure_reason: failure_reason.to_string(),
                failure_signature: Some(rec.reason.clone()),
                verify_output: None,
                usage: None,
                reconciliation_verdict: Some(rec.verdict),
                operation_id: Some(meta.attempt_id.clone()),
            },
        );
        if matches!(
            rec.verdict,
            axon_pool_transport::write_receipt_reconcile::WriteReceiptVerdict::Indeterminate
                | axon_pool_transport::write_receipt_reconcile::WriteReceiptVerdict::AlreadyCommitted
        ) {
            decision.failover = FailoverDirective::StopAndReturnError;
        }
        if is_indet {
            decision.failure_reason = "write_receipt_indeterminate";
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_cli_l0_block(
        &self,
        ctx: &WriterDispatchContext<'_>,
        slot_id: &str,
        attempt_id: &str,
        model: &str,
        total_queue_wait_ms: u64,
        hit_count: usize,
        redaction_cats: Vec<String>,
        redaction_cats_csv: Option<&str>,
        route: RouteMetaRef<'_>,
    ) -> PoolError {
        let now_block = wall_now_ms();
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut start = DispatchStart::minimal(
            attempt_id,
            "cli_account",
            slot_id,
            "gemini",
            model,
            CostTier::FreePool.as_str(),
            now_block,
        );
        start.logical_task_id = ctx.effective_ltask;
        start.redaction_hits = hit_count as u32;
        start.redaction_categories = redaction_cats_csv;
        start.routing_reason = route.reason;
        start.routing_snapshot_sha256 = route.snapshot_sha256;
        start.task_profile_key = Some(ctx.profile_key.as_str());
        let _ = ledger.record_start(&start);

        let mut fin = DispatchFinish::minimal(attempt_id, "blocked_l0", 0, now_block);
        fin.error_code = Some("l0_secret_blocked");
        fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
        fin.failure_reason = Some("l0_rejected");
        fin.timings.queue_wait_ms = total_queue_wait_ms;
        fin.timings.worktree_ms = ctx.worktree_ms;
        fin.redaction_hits = Some(hit_count as u32);
        fin.redaction_categories = redaction_cats_csv;
        fin.routing_reason = route.reason;
        fin.routing_snapshot_sha256 = route.snapshot_sha256;
        let _ = ledger.record_finish(&fin);
        drop(ledger);

        PoolError::L0SecretBlocked {
            hit_count,
            categories: redaction_cats,
        }
    }

    fn run_cli_verify_step(
        &self,
        ctx: &WriterDispatchContext<'_>,
        meta: &CliAttemptMeta<'_>,
        res_elapsed_ms: u64,
        timings: &mut StageTimings,
    ) -> Result<(), PoolError> {
        let Some(ref vcmd) = ctx.req.verify_command else {
            return Ok(());
        };
        ctx.emit_stage("verifying");
        let (sig, err_msg, kernel_prefix, ret_err) = match execute_verify_command_with_target_dir(
            ctx.worktree_path,
            vcmd,
            ctx.req
                .verify_timeout_ms
                .unwrap_or(DEFAULT_VERIFY_TIMEOUT_MS),
            ctx.req.cargo_target_dir.as_deref(),
            ctx.cancel,
        ) {
            Ok(vout) => {
                timings.verify_ms = vout.elapsed_ms;
                if vout.ok {
                    return Ok(());
                }
                let sig = extract_verify_failure_signature(&vout.redacted_output, vout.timed_out);
                let err_msg = format!(
                    "verification failed (exit_code={:?}, timed_out={}): {sig}",
                    vout.exit_code, vout.timed_out
                );
                (
                    sig,
                    err_msg.clone(),
                    "cli writer verify_failed",
                    PoolError::Worktree(err_msg),
                )
            }
            Err(err) => {
                let err_msg = err.to_string();
                (err_msg.clone(), err_msg, "cli writer verify error", err)
            }
        };

        let v_finish_ms = wall_now_ms();
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut fin =
            DispatchFinish::minimal(&meta.attempt_id, "failed", res_elapsed_ms, v_finish_ms);
        fin.error_code = Some("verify_failed");
        fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
        fin.failure_reason = Some("verify_failed");
        fin.timings = *timings;
        fin.redaction_hits = Some(meta.redaction_hits);
        fin.redaction_categories = meta.redaction_cats_csv.as_deref();
        fin.routing_reason = meta.route.reason;
        fin.routing_snapshot_sha256 = meta.route.snapshot_sha256;
        let _ = ledger.record_finish(&fin);
        record_negative_result_if_needed(
            &ledger,
            &NegativeResultAction::Record {
                failure_stage: "verify_failed",
                failure_class: "capability",
                signature: sig.clone(),
            },
            meta.kernel_attempt.as_ref(),
            ctx.effective_ltask,
            ctx.base_head,
            &err_msg,
            &meta.slot_id,
            v_finish_ms,
        );
        let action = KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary: format_route_summary(&format!("{kernel_prefix}: {sig}"), meta.route.event_tag),
        };
        let _ = settle_kernel_attempt(
            &mut ledger,
            meta.kernel_attempt.as_ref(),
            &action,
            None,
            None,
            v_finish_ms,
        );
        drop(ledger);
        Err(ret_err)
    }

    #[allow(clippy::too_many_arguments)]
    fn record_cli_writer_success(
        &self,
        ctx: &WriterDispatchContext<'_>,
        guards: &SlotGuards,
        is_probe: bool,
        meta: CliAttemptMeta<'_>,
        model: String,
        text: String,
        elapsed_ms: u64,
        timings: StageTimings,
    ) -> Result<DispatchReceipt, PoolError> {
        let done_ms = wall_now_ms();
        apply_breaker_action(guards, is_probe, BreakerAction::RecordSuccess);
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut fin = DispatchFinish::minimal(&meta.attempt_id, "completed", elapsed_ms, done_ms);
        fin.timings = timings;
        fin.redaction_hits = Some(meta.redaction_hits);
        fin.redaction_categories = meta.redaction_cats_csv.as_deref();
        fin.routing_reason = meta.route.reason;
        fin.routing_snapshot_sha256 = meta.route.snapshot_sha256;
        ledger.record_finish(&fin)?;
        let action = KernelSettlementAction::Finalize {
            status: ExecutionStatus::Succeeded,
            summary: format_route_summary("cli writer dispatch completed", meta.route.event_tag),
        };
        settle_kernel_attempt(
            &mut ledger,
            meta.kernel_attempt.as_ref(),
            &action,
            None,
            None,
            done_ms,
        )?;
        ledger.record_slot_ok(&meta.slot_id, done_ms)?;
        drop(ledger);

        Ok(DispatchReceipt {
            request_id: meta.attempt_id,
            slot_id: meta.slot_id,
            family: "gemini".into(),
            model,
            cost_tier: CostTier::FreePool,
            text,
            finish_reason: "stop".into(),
            usage: UsageReport::unknown("CLI subscription quota; token billing unknown"),
            latency_ms: elapsed_ms,
            run_id: meta.kernel_attempt.as_ref().map(|ka| ka.run_id.clone()),
            logical_task_id: meta
                .kernel_attempt
                .as_ref()
                .map(|ka| ka.logical_task_id.clone())
                .or_else(|| ctx.effective_ltask.map(str::to_string)),
            attempt_id: meta.kernel_attempt.as_ref().map(|ka| ka.attempt_id.clone()),
            reservation_id: meta
                .kernel_attempt
                .as_ref()
                .map(|ka| ka.reservation_id.clone()),
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: meta.redaction_hits,
            redaction_categories: meta.redaction_cats_csv,
            routing_reason: meta.route.reason.map(str::to_string),
            routing_snapshot_sha256: meta.route.snapshot_sha256.map(str::to_string),
            timings,
            writer_turns: None,
            explorer_turns: None,
            verify_passed: ctx.req.verify_command.is_some().then_some(true),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_cli_writer_failure(
        &self,
        acc: &CliAccountConfig,
        guards: &SlotGuards,
        is_probe: bool,
        meta: &CliAttemptMeta<'_>,
        decision: &CliWriterFailureDecision,
        elapsed_ms: u64,
        finish_ms: u64,
        timings: StageTimings,
        err: PoolError,
    ) -> CandidateOutcome {
        if matches!(
            decision.kernel,
            KernelSettlementAction::ReleaseUnbilled { .. }
        ) {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let mut fin = DispatchFinish::minimal(
                &meta.attempt_id,
                decision.status_label,
                elapsed_ms,
                finish_ms,
            );
            fin.error_code = Some(&decision.err_code);
            fin.failure_class = Some(decision.failure_class.as_str());
            fin.failure_reason = Some(decision.failure_reason);
            fin.cost_known = true;
            fin.cost_unit = Some("pool_logical_units");
            fin.cost_amount = Some(0);
            fin.timings = timings;
            fin.routing_reason = meta.route.reason;
            fin.routing_snapshot_sha256 = meta.route.snapshot_sha256;
            let _ = ledger.record_finish(&fin);
            let _ = settle_kernel_attempt(
                &mut ledger,
                meta.kernel_attempt.as_ref(),
                &decision.kernel,
                None,
                None,
                finish_ms,
            );
            drop(ledger);
        } else {
            self.record_cli_failure(
                &meta.slot_id,
                &acc.account,
                &meta.attempt_id,
                guards,
                is_probe,
                decision.status_label,
                &decision.err_code,
                decision.counts_as_quota_or_human,
                elapsed_ms,
                finish_ms,
                decision.empty_output,
                Some(decision.failure_class),
                Some(decision.failure_reason),
                timings,
            );
            if meta.kernel_attempt.is_some() {
                let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                let _ = settle_kernel_attempt(
                    &mut ledger,
                    meta.kernel_attempt.as_ref(),
                    &decision.kernel,
                    None,
                    None,
                    finish_ms,
                );
            }
        }
        match decision.probe {
            CliProbeAction::None => {}
            CliProbeAction::MarkBlockedHuman => {
                self.mark_probe_blocked_human(&acc.account, &decision.err_code);
            }
        }
        match decision.failover {
            FailoverDirective::ContinueNextCandidate => CandidateOutcome::Continue(err),
            FailoverDirective::StopAndReturnError => CandidateOutcome::Stop(err),
        }
    }
}
