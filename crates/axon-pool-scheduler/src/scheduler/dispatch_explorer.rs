//! OpenAI HTTP tool-calling readonly explorer scheduling shell (no worktree, no disk writes).

use axon_core::ExecutionStatus;

use super::*;
use axon_pool_transport::ledger::{DispatchFinish, DispatchStart, StageTimings};
use axon_pool_worktree::http_explorer::{
    HttpExplorerConfig, HttpExplorerError, HttpExplorerOutcome, run_http_tool_explorer,
};

struct ExplorerExecMeta<'a> {
    attempt_id: String,
    model: &'a str,
    logical_task_id: Option<&'a str>,
    profile_key: String,
    prefix_hash: String,
    prefix_bytes: u64,
    route_reason: Option<&'a str>,
    route_snap: Option<&'a str>,
}

impl PoolScheduler {
    /// Dispatch a strictly read-only multi-turn explorer request over eligible OpenAI HTTP slots.
    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_explorer_with_permit_and_observer(
        &self,
        req: &DispatchRequest,
        workspace_root: &Path,
        max_turns: Option<usize>,
        permit: ReadonlyPermit<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
        observer: Option<DispatchLiveCallback>,
    ) -> Result<DispatchReceipt, PoolError> {
        let now_ms = wall_now_ms();
        let decision_opt = (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback)
            .then(|| self.evaluate_online_openai_routing(req, now_ms));
        let candidates: Vec<&EndpointConfig> = if let Some(ref dec) = decision_opt {
            dec.ranked
                .iter()
                .filter_map(|item| self.config.endpoints.iter().find(|e| e.id == item.slot_id))
                .collect()
        } else {
            self.select_candidates(req, now_ms)
        };
        if candidates.is_empty() {
            drop(permit);
            let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy OpenAI endpoint for explorer within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

        let mut last_err: Option<PoolError> = None;
        for (idx, ep) in candidates.into_iter().enumerate() {
            let route_meta = decision_opt.as_ref().and_then(|dec| {
                dec.ranked
                    .iter()
                    .find(|r| r.slot_id == ep.id)
                    .map(|r| (r.reason.as_str(), dec.snapshot_sha256.as_str()))
            });
            match self.try_explorer_slot(
                ep,
                req,
                workspace_root,
                max_turns,
                idx,
                now_ms,
                queue_wait_ms,
                cancel,
                route_meta,
                observer.as_ref(),
            ) {
                Ok(Some(receipt)) => {
                    drop(permit);
                    return Ok(receipt);
                }
                Ok(None) => continue,
                Err(err) => {
                    let stop = matches!(
                        err,
                        PoolError::Cancelled | PoolError::L0SecretBlocked { .. }
                    );
                    last_err = Some(err);
                    if stop {
                        break;
                    }
                }
            }
        }
        drop(permit);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint(
                "all eligible explorer endpoints are currently busy".into(),
            )
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn try_explorer_slot(
        &self,
        ep: &EndpointConfig,
        req: &DispatchRequest,
        workspace_root: &Path,
        max_turns: Option<usize>,
        attempt_idx: usize,
        now_ms: u64,
        base_queue_wait_ms: u64,
        cancel: &AtomicBool,
        route_meta: Option<(&str, &str)>,
        observer: Option<&DispatchLiveCallback>,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let queue_t0 = Instant::now();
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
        let queue_wait_ms =
            base_queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);

        let model = req.model.as_deref().unwrap_or(&ep.model);
        let attempt_id = if attempt_idx == 0 {
            req.request_id.clone()
        } else {
            format!("{}-{}", req.request_id, ep.id)
        };
        let (prefix_hash, prefix_bytes) =
            axon_pool_worktree::http_explorer::frozen_explorer_prefix_digest();
        let meta = ExplorerExecMeta {
            attempt_id,
            model,
            logical_task_id: req.effective_logical_task_id(),
            profile_key: req.effective_task_profile_key(TASK_PROFILE_READONLY),
            prefix_hash,
            prefix_bytes,
            route_reason: route_meta.map(|m| m.0),
            route_snap: route_meta.map(|m| m.1),
        };

        let kernel_attempt = self.reserve_explorer_kernel_attempt(req, &meta.attempt_id)?;
        let api_key = self.resolve_explorer_api_key(ep, guards, is_probe, &kernel_attempt)?;
        self.record_explorer_start(ep, &meta, kernel_attempt.as_ref())?;
        Self::emit_explorer_live_events(ep, meta.model, observer);

        let active_profile = self.active_policy_profile();
        let cfg = HttpExplorerConfig {
            max_turns: max_turns
                .unwrap_or(self.config.policy.max_http_writer_turns)
                .clamp(1, 32),
            max_tokens_per_turn: req.max_tokens,
            total_timeout_ms: req.timeout_ms.unwrap_or(ep.timeout_ms).max(500),
            read_delta_enabled: active_profile.read_delta_enabled,
            reasoning_effort: ep.reasoning_effort.clone(),
            outbound_secret_policy: self.config.policy.outbound_secret_policy,
        };
        let prompt = req.prompt_text();
        let llm_t0 = Instant::now();
        let call = run_http_tool_explorer(
            &ep.base_url,
            api_key.as_deref(),
            &ep.headers,
            meta.model,
            &prompt,
            workspace_root,
            &cfg,
            cancel,
        );
        let llm_wait_ms = llm_t0.elapsed().as_millis() as u64;
        drop(api_key);
        let finish_ms = wall_now_ms();
        let timings = StageTimings {
            queue_wait_ms,
            llm_wait_ms,
            ..StageTimings::default()
        };

        let outcome = match call {
            Ok(out) => Ok(Some(self.finish_explorer_success(
                ep,
                guards,
                meta,
                kernel_attempt,
                out,
                finish_ms,
                timings,
            )?)),
            Err(eerr) => Err(self.finish_explorer_error(
                ep,
                guards,
                is_probe,
                &meta,
                kernel_attempt.as_ref(),
                eerr,
                now_ms,
                finish_ms,
                timings,
            )),
        };
        drop(slot_permit);
        outcome
    }

    fn resolve_explorer_api_key(
        &self,
        ep: &EndpointConfig,
        guards: &SlotGuards,
        is_probe: bool,
        kernel_attempt: &Option<ActiveKernelAttempt>,
    ) -> Result<Option<String>, PoolError> {
        let Some(ref env_name) = ep.api_key_env else {
            return Ok(None);
        };
        if let Some(v) = self.resolve_api_key(env_name) {
            return Ok(Some(v));
        }
        guards.breaker.record_failure(is_probe, false);
        if let Some(ka) = kernel_attempt {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let _ = release_kernel_attempt(
                &mut ledger,
                ka,
                "missing required API key env var before explorer send",
                wall_now_ms(),
            );
        }
        Err(PoolError::MissingEnvVar(env_name.clone()))
    }

    fn emit_explorer_live_events(
        ep: &EndpointConfig,
        model: &str,
        observer: Option<&DispatchLiveCallback>,
    ) {
        if let Some(cb) = observer {
            cb(DispatchLiveEvent::SlotSelected {
                slot_id: ep.id.clone(),
                display_name: ep.display_name.clone(),
                family: ep.family.clone(),
                model: model.to_string(),
                cost_tier: ep.cost_tier,
                backend_kind: "openai_tool_explorer",
            });
            cb(DispatchLiveEvent::Stage {
                stage: "running_model",
                detail: Some("explorer".into()),
            });
        }
    }

    fn reserve_explorer_kernel_attempt(
        &self,
        req: &DispatchRequest,
        attempt_id: &str,
    ) -> Result<Option<ActiveKernelAttempt>, PoolError> {
        let Some(spec) = &req.budget else {
            return Ok(None);
        };
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        Ok(Some(reserve_kernel_attempt(
            &mut ledger,
            spec,
            attempt_id,
            wall_now_ms(),
        )?))
    }

    fn record_explorer_start(
        &self,
        ep: &EndpointConfig,
        meta: &ExplorerExecMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
    ) -> Result<(), PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_start(&DispatchStart {
            request_id: &meta.attempt_id,
            backend_kind: "openai_tool_explorer",
            slot_id: &ep.id,
            family: &ep.family,
            model: meta.model,
            cost_tier: ep.cost_tier.as_str(),
            created_at_ms: wall_now_ms(),
            run_id: kernel_attempt.map(|k| k.run_id.as_str()),
            logical_task_id: meta.logical_task_id,
            task_id: kernel_attempt.map(|k| k.task_id.as_str()),
            attempt_id: kernel_attempt.map(|k| k.attempt_id.as_str()),
            reservation_id: kernel_attempt.map(|k| k.reservation_id.as_str()),
            prefix_hash: Some(meta.prefix_hash.as_str()),
            prefix_bytes: meta.prefix_bytes,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: meta.route_reason,
            routing_snapshot_sha256: meta.route_snap,
            task_profile_key: Some(meta.profile_key.as_str()),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_explorer_success(
        &self,
        ep: &EndpointConfig,
        guards: &SlotGuards,
        meta: ExplorerExecMeta<'_>,
        kernel_attempt: Option<ActiveKernelAttempt>,
        out: HttpExplorerOutcome,
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<DispatchReceipt, PoolError> {
        let (cost_known, cost_unit, cost_amount) = match &out.usage.cost {
            axon_provider::CostVisibility::Known { unit, amount } => {
                (true, Some(unit.as_str()), Some(*amount))
            }
            axon_provider::CostVisibility::Unknown { .. } => (false, None, None),
        };
        let cats_csv =
            (!out.redaction_categories.is_empty()).then(|| out.redaction_categories.join(","));
        guards.breaker.record_success();
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_finish(&DispatchFinish {
            request_id: &meta.attempt_id,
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
            redaction_categories: cats_csv.as_deref(),
            routing_reason: meta.route_reason,
            routing_snapshot_sha256: meta.route_snap,
        })?;
        if let Some(ref ka) = kernel_attempt {
            finalize_kernel_attempt(
                &mut ledger,
                ka,
                ExecutionStatus::Succeeded,
                cost_unit,
                cost_amount,
                "explorer dispatch completed",
                finish_ms,
            )?;
        }
        let _ = ledger.record_slot_ok(&ep.id, finish_ms);
        drop(ledger);
        Ok(DispatchReceipt {
            request_id: meta.attempt_id,
            slot_id: ep.id.clone(),
            family: ep.family.clone(),
            model: out.model,
            cost_tier: ep.cost_tier,
            text: out.text,
            finish_reason: out.finish_reason,
            usage: out.usage,
            latency_ms: out.latency_ms,
            run_id: kernel_attempt.as_ref().map(|k| k.run_id.clone()),
            logical_task_id: meta.logical_task_id.map(str::to_string),
            attempt_id: kernel_attempt.as_ref().map(|k| k.attempt_id.clone()),
            reservation_id: kernel_attempt.as_ref().map(|k| k.reservation_id.clone()),
            prefix_hash: out.prefix_hash,
            prefix_bytes: out.prefix_bytes,
            redaction_hits: out.redaction_hits,
            redaction_categories: cats_csv,
            routing_reason: meta.route_reason.map(str::to_string),
            routing_snapshot_sha256: meta.route_snap.map(str::to_string),
            timings,
            writer_turns: None,
            explorer_turns: Some(out.turns_used),
            verify_passed: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_explorer_error(
        &self,
        ep: &EndpointConfig,
        guards: &SlotGuards,
        is_probe: bool,
        meta: &ExplorerExecMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        eerr: HttpExplorerError,
        _now_ms: u64,
        finish_ms: u64,
        timings: StageTimings,
    ) -> PoolError {
        let is_cancelled = matches!(eerr.error, PoolError::Cancelled);
        let is_l0 = matches!(eerr.error, PoolError::L0SecretBlocked { .. });
        let is_empty = matches!(eerr.error, PoolError::EmptyOutput { .. });
        let status_label = if is_cancelled {
            "cancelled"
        } else if is_l0 {
            "blocked_l0"
        } else if matches!(eerr.error, PoolError::Timeout) {
            "timeout"
        } else {
            "error"
        };
        let failure_class = if is_cancelled {
            None
        } else if is_l0 || is_empty {
            Some(DispatchFailureClass::Capability)
        } else {
            Some(classify_error(&eerr.error).3)
        };
        let cats_csv =
            (!eerr.redaction_categories.is_empty()).then(|| eerr.redaction_categories.join(","));
        if !is_cancelled && !is_l0 {
            guards.breaker.record_failure(is_probe, true);
        }
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let _ = ledger.record_finish(&DispatchFinish {
            request_id: &meta.attempt_id,
            status: status_label,
            prompt_tokens: eerr.usage.prompt_tokens,
            completion_tokens: eerr.usage.completion_tokens,
            total_tokens: eerr.usage.total_tokens,
            cached_prompt_tokens: eerr.usage.cached_tokens,
            finish_reason: None,
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms: eerr.latency_ms,
            error_code: Some(eerr.failure_reason),
            finished_at_ms: finish_ms,
            empty_output: is_empty,
            failure_class: failure_class.map(DispatchFailureClass::as_str),
            failure_reason: Some(eerr.failure_reason),
            timings,
            redaction_hits: Some(eerr.redaction_hits),
            redaction_categories: cats_csv.as_deref(),
            routing_reason: meta.route_reason,
            routing_snapshot_sha256: meta.route_snap,
        });
        if let Some(ka) = kernel_attempt {
            let _ = release_kernel_attempt(&mut ledger, ka, eerr.failure_reason, finish_ms);
        }
        if !is_cancelled && !is_l0 {
            let _ = ledger.record_slot_failure(
                &ep.id,
                eerr.failure_reason,
                finish_ms.saturating_add(BASE_COOLDOWN_MS),
                finish_ms,
            );
        }
        eerr.error
    }
}
