use super::super::*;
use crate::scheduler_writer_policy::{
    format_route_summary, is_unbilled_failover_rejection as is_unbilled,
    unbilled_failover_summary as release_summary,
};
use axon_pool_transport::http::EndpointCallResult;

struct OpenAiExecMeta<'a> {
    attempt_id: String,
    model: &'a str,
    logical_task_id: Option<&'a str>,
    profile_key: String,
    prefix_hash: Option<String>,
    prefix_bytes: u64,
    redaction_hits: u32,
    redaction_cats_csv: Option<String>,
    route_reason: Option<&'a str>,
    route_snap: Option<&'a str>,
    route_event_tag: &'a str,
}

fn endpoint_with_affinity(ep: &EndpointConfig, meta: &OpenAiExecMeta<'_>) -> EndpointConfig {
    let mut out = ep.clone();
    if !out
        .headers
        .keys()
        .any(|k| k.eq_ignore_ascii_case("x-axon-affinity"))
    {
        let raw_aff = format!(
            "{}|{}|{}",
            meta.prefix_hash.as_deref().unwrap_or(""),
            meta.profile_key,
            meta.logical_task_id.unwrap_or(meta.model)
        );
        let aff = &axon_core::sha256_hex(raw_aff.as_bytes())[..16];
        out.headers
            .insert("X-Axon-Affinity".to_string(), aff.to_string());
    }
    out
}

fn scan_openai_messages_l0(
    messages: &[axon_provider::ChatMessage],
    policy: axon_security::l0_redact::OutboundSecretPolicy,
) -> (Vec<axon_provider::ChatMessage>, u32, Vec<String>, bool) {
    let mut outgoing = messages.to_vec();
    let mut hits: u32 = 0;
    let mut cats: Vec<String> = Vec::new();
    let mut blocked = false;
    for msg in &mut outgoing {
        let scan = axon_security::l0_redact::scan_outbound_text(&msg.content, policy);
        if scan.hits > 0 {
            hits = hits.saturating_add(scan.hits as u32);
            blocked |= scan.is_blocked();
            cats.extend(scan.categories.into_iter().map(|c| c.to_string()));
            if let Some(redacted) = scan.redacted_text {
                msg.content = redacted;
            }
        }
    }
    cats.sort();
    cats.dedup();
    (outgoing, hits, cats, blocked)
}

impl PoolScheduler {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::scheduler) fn try_openai_slot_with_route(
        &self,
        ep: &EndpointConfig,
        req: &DispatchRequest,
        attempt_idx: usize,
        now_ms: u64,
        base_queue_wait_ms: u64,
        cancel: &AtomicBool,
        route_meta: Option<(&str, &str, &str)>,
        observer: Option<&DispatchLiveCallback>,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        if req.slot_id.is_some()
            && let Some(model) = req.model.as_deref()
            && !Self::exact_http_model(ep, model)
        {
            return Err(PoolError::InvalidRequest(
                "pinned model unavailable on selected slot".into(),
            ));
        }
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

        let model =
            self.resolve_endpoint_model_for(req.model.as_deref(), req.slot_id.as_deref(), ep);
        let timeout_ms = req.timeout_ms.unwrap_or(ep.timeout_ms).max(50);
        let secret_policy = self.config.policy.outbound_secret_policy;
        let (outgoing_messages, redaction_hits, redaction_cats, blocked) =
            scan_openai_messages_l0(&req.messages, secret_policy);
        let meta = Self::build_openai_exec_meta(
            ep,
            req,
            &model,
            attempt_idx,
            route_meta,
            redaction_hits,
            &redaction_cats,
        );

        if blocked {
            self.record_openai_l0_block(ep, &meta, queue_wait_ms);
            drop(slot_permit);
            return Err(PoolError::L0SecretBlocked {
                hit_count: meta.redaction_hits as usize,
                categories: redaction_cats,
            });
        }

        let kernel_attempt = self.reserve_openai_kernel_attempt(req, &meta.attempt_id)?;
        let api_key = match self.resolve_openai_api_key(ep, guards, is_probe, &kernel_attempt) {
            Ok(key) => key,
            Err(err) => {
                drop(slot_permit);
                return Err(err);
            }
        };

        self.record_openai_start(ep, &meta, kernel_attempt.as_ref())?;
        Self::emit_openai_live_events(ep, meta.model, observer);

        let llm_t0 = Instant::now();
        let ep_with_aff = endpoint_with_affinity(ep, &meta);
        let call = axon_pool_transport::prefill_heartbeat::call_openai_with_observer(
            &ep_with_aff,
            api_key.as_deref(),
            meta.model,
            &outgoing_messages,
            req.max_tokens,
            timeout_ms,
            cancel,
            observer,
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
            Ok(res) => self.finish_openai_success(
                ep,
                req,
                guards,
                is_probe,
                meta,
                kernel_attempt,
                res,
                finish_ms,
                timings,
            ),
            Err(err) => self.finish_openai_error(
                ep,
                guards,
                is_probe,
                &meta,
                kernel_attempt.as_ref(),
                err,
                now_ms,
                finish_ms,
                timings,
            ),
        };
        drop(slot_permit);
        outcome
    }

    fn build_openai_exec_meta<'a>(
        ep: &EndpointConfig,
        req: &'a DispatchRequest,
        model: &'a str,
        attempt_idx: usize,
        route_meta: Option<(&'a str, &'a str, &'a str)>,
        redaction_hits: u32,
        redaction_cats: &[String],
    ) -> OpenAiExecMeta<'a> {
        let attempt_id = if attempt_idx == 0 {
            req.request_id.clone()
        } else {
            format!("{}-{}", req.request_id, ep.id)
        };
        let (prefix_hash, prefix_bytes) = req.frozen_prefix_digest();
        OpenAiExecMeta {
            attempt_id,
            model,
            logical_task_id: req.effective_logical_task_id(),
            profile_key: req.effective_task_profile_key(TASK_PROFILE_READONLY),
            prefix_hash,
            prefix_bytes,
            redaction_hits,
            redaction_cats_csv: (!redaction_cats.is_empty()).then(|| redaction_cats.join(",")),
            route_reason: route_meta.map(|m| m.0),
            route_snap: route_meta.map(|m| m.1),
            route_event_tag: route_meta.map(|m| m.2).unwrap_or(""),
        }
    }

    fn reserve_openai_kernel_attempt(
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

    fn emit_openai_live_events(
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
                backend_kind: "openai_http",
            });
            cb(DispatchLiveEvent::Stage {
                stage: "running_model",
                detail: None,
            });
        }
    }

    fn resolve_openai_api_key(
        &self,
        ep: &EndpointConfig,
        guards: &SlotGuards,
        is_probe: bool,
        kernel_attempt: &Option<ActiveKernelAttempt>,
    ) -> Result<Option<String>, PoolError> {
        match &ep.api_key_env {
            Some(env_name) => match self.resolve_api_key(env_name) {
                Some(v) => Ok(Some(v)),
                None => {
                    guards.breaker.record_failure(is_probe, false);
                    if let Some(ka) = kernel_attempt {
                        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                        let _ = release_kernel_attempt(
                            &mut ledger,
                            ka,
                            "missing required API key env var before send",
                            wall_now_ms(),
                        );
                    }
                    Err(PoolError::MissingEnvVar(env_name.clone()))
                }
            },
            None => Ok(None),
        }
    }

    fn record_openai_l0_block(
        &self,
        ep: &EndpointConfig,
        meta: &OpenAiExecMeta<'_>,
        queue_wait_ms: u64,
    ) {
        let now_block = wall_now_ms();
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let _ = ledger.record_start(&DispatchStart {
            request_id: &meta.attempt_id,
            backend_kind: "openai_compat",
            slot_id: &ep.id,
            family: &ep.family,
            model: meta.model,
            cost_tier: ep.cost_tier.as_str(),
            created_at_ms: now_block,
            run_id: None,
            logical_task_id: meta.logical_task_id,
            task_id: None,
            attempt_id: None,
            reservation_id: None,
            prefix_hash: meta.prefix_hash.as_deref(),
            prefix_bytes: meta.prefix_bytes,
            redaction_hits: meta.redaction_hits,
            redaction_categories: meta.redaction_cats_csv.as_deref(),
            routing_reason: None,
            routing_snapshot_sha256: None,
            task_profile_key: Some(meta.profile_key.as_str()),
        });
        let _ = ledger.record_finish(&DispatchFinish {
            request_id: &meta.attempt_id,
            status: "blocked_l0",
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cached_prompt_tokens: None,
            finish_reason: None,
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms: 0,
            error_code: Some("l0_secret_blocked"),
            finished_at_ms: now_block,
            empty_output: false,
            failure_class: Some(DispatchFailureClass::Capability.as_str()),
            failure_reason: Some("l0_rejected"),
            timings: StageTimings {
                queue_wait_ms,
                ..StageTimings::default()
            },
            redaction_hits: Some(meta.redaction_hits),
            redaction_categories: meta.redaction_cats_csv.as_deref(),
            routing_reason: None,
            routing_snapshot_sha256: None,
        });
    }

    fn record_openai_start(
        &self,
        ep: &EndpointConfig,
        meta: &OpenAiExecMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
    ) -> Result<(), PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_start(&DispatchStart {
            request_id: &meta.attempt_id,
            backend_kind: "openai_compat",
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
            prefix_hash: meta.prefix_hash.as_deref(),
            prefix_bytes: meta.prefix_bytes,
            redaction_hits: meta.redaction_hits,
            redaction_categories: meta.redaction_cats_csv.as_deref(),
            routing_reason: meta.route_reason,
            routing_snapshot_sha256: meta.route_snap,
            task_profile_key: Some(meta.profile_key.as_str()),
        })?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_openai_success(
        &self,
        ep: &EndpointConfig,
        req: &DispatchRequest,
        guards: &SlotGuards,
        is_probe: bool,
        meta: OpenAiExecMeta<'_>,
        kernel_attempt: Option<ActiveKernelAttempt>,
        res: EndpointCallResult,
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let (cost_known, cost_unit, cost_amount) = match &res.usage.cost {
            axon_provider::CostVisibility::Known { unit, amount } => {
                (true, Some(unit.as_str()), Some(*amount))
            }
            axon_provider::CostVisibility::Unknown { .. } => (false, None, None),
        };
        if res.text.trim().is_empty() {
            return self.record_openai_empty_output(
                ep,
                guards,
                is_probe,
                &meta,
                kernel_attempt.as_ref(),
                &res,
                (cost_known, cost_unit, cost_amount),
                finish_ms,
                timings,
            );
        }
        if res.finish_reason.eq_ignore_ascii_case("length") && !req.allow_truncated {
            return self.record_openai_truncated(
                ep,
                &meta,
                kernel_attempt.as_ref(),
                &res,
                (cost_known, cost_unit, cost_amount),
                finish_ms,
                timings,
            );
        }

        guards.breaker.record_success();
        self.record_endpoint_domain_success(ep, finish_ms);
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_finish(&DispatchFinish {
            request_id: &meta.attempt_id,
            status: "completed",
            prompt_tokens: res.usage.prompt_tokens,
            completion_tokens: res.usage.completion_tokens,
            total_tokens: res.usage.total_tokens,
            cached_prompt_tokens: res.usage.cached_tokens,
            finish_reason: Some(res.finish_reason.as_str()),
            cost_known,
            cost_unit,
            cost_amount,
            latency_ms: res.latency_ms,
            error_code: None,
            finished_at_ms: finish_ms,
            empty_output: false,
            failure_class: None,
            failure_reason: None,
            timings,
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: meta.route_reason,
            routing_snapshot_sha256: meta.route_snap,
        })?;
        if let Some(ref ka) = kernel_attempt {
            let summary = if meta.route_event_tag.is_empty() {
                "pool dispatch completed".to_string()
            } else {
                format!("pool dispatch completed {}", meta.route_event_tag)
            };
            finalize_kernel_attempt(
                &mut ledger,
                ka,
                ExecutionStatus::Succeeded,
                cost_unit,
                cost_amount,
                &summary,
                finish_ms,
            )?;
        }
        ledger.record_slot_ok(&ep.id, finish_ms)?;
        drop(ledger);
        Ok(Some(Self::build_openai_receipt(
            ep,
            meta,
            kernel_attempt,
            res,
            timings,
        )))
    }

    fn build_openai_receipt(
        ep: &EndpointConfig,
        meta: OpenAiExecMeta<'_>,
        kernel_attempt: Option<ActiveKernelAttempt>,
        res: EndpointCallResult,
        timings: StageTimings,
    ) -> DispatchReceipt {
        DispatchReceipt {
            request_id: meta.attempt_id,
            slot_id: ep.id.clone(),
            family: ep.family.clone(),
            model: res.model,
            cost_tier: ep.cost_tier,
            text: res.text,
            finish_reason: res.finish_reason,
            usage: res.usage,
            latency_ms: res.latency_ms,
            run_id: kernel_attempt.as_ref().map(|k| k.run_id.clone()),
            logical_task_id: meta.logical_task_id.map(str::to_string),
            attempt_id: kernel_attempt.as_ref().map(|k| k.attempt_id.clone()),
            reservation_id: kernel_attempt.as_ref().map(|k| k.reservation_id.clone()),
            prefix_hash: meta.prefix_hash,
            prefix_bytes: meta.prefix_bytes,
            redaction_hits: meta.redaction_hits,
            redaction_categories: meta.redaction_cats_csv,
            routing_reason: meta.route_reason.map(str::to_string),
            routing_snapshot_sha256: meta.route_snap.map(str::to_string),
            timings,
            writer_turns: None,
            explorer_turns: None,
            verify_passed: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_openai_empty_output(
        &self,
        ep: &EndpointConfig,
        guards: &SlotGuards,
        is_probe: bool,
        meta: &OpenAiExecMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        res: &EndpointCallResult,
        cost: (bool, Option<&str>, Option<u64>),
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let (cost_known, cost_unit, cost_amount) = cost;
        guards.breaker.record_failure(is_probe, true);
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let _ = ledger.record_finish(&DispatchFinish {
            request_id: &meta.attempt_id,
            status: "empty_output",
            prompt_tokens: res.usage.prompt_tokens,
            completion_tokens: res.usage.completion_tokens,
            total_tokens: res.usage.total_tokens,
            cached_prompt_tokens: res.usage.cached_tokens,
            finish_reason: Some(res.finish_reason.as_str()),
            cost_known,
            cost_unit,
            cost_amount,
            latency_ms: res.latency_ms,
            error_code: Some("empty_output"),
            finished_at_ms: finish_ms,
            empty_output: true,
            failure_class: Some(DispatchFailureClass::Capability.as_str()),
            failure_reason: Some("empty_receipt"),
            timings,
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: meta.route_reason,
            routing_snapshot_sha256: meta.route_snap,
        });
        if let Some(ka) = kernel_attempt {
            let summary = if meta.route_event_tag.is_empty() {
                "empty receipt from slot".to_string()
            } else {
                format!("empty receipt from slot {}", meta.route_event_tag)
            };
            let _ = finalize_kernel_attempt(
                &mut ledger,
                ka,
                ExecutionStatus::Failed,
                cost_unit,
                cost_amount,
                &summary,
                finish_ms,
            );
        }
        let prev_failures = ledger
            .load_slot_health()
            .ok()
            .and_then(|m| m.get(&ep.id).map(|h| h.consecutive_failures))
            .unwrap_or(0);
        let active_profile = self.active_policy_profile();
        let cooldown_ms = active_profile
            .cooldown_base_ms
            .saturating_mul(1u64 << prev_failures.min(5))
            .min(
                active_profile
                    .cooldown_max_ms
                    .max(active_profile.cooldown_base_ms),
            );
        let _ = ledger.record_slot_failure(
            &ep.id,
            "empty_output",
            finish_ms.saturating_add(cooldown_ms),
            finish_ms,
        );
        Err(PoolError::EmptyOutput {
            slot_id: ep.id.clone(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn record_openai_truncated(
        &self,
        ep: &EndpointConfig,
        meta: &OpenAiExecMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        res: &EndpointCallResult,
        cost: (bool, Option<&str>, Option<u64>),
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        // Fail-closed: truncated output is a capability failure, never a success or
        // transient cooldown trigger, so online routing demotes short-output slots.
        let (cost_known, cost_unit, cost_amount) = cost;
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let _ = ledger.record_finish(&DispatchFinish {
            request_id: &meta.attempt_id,
            status: "truncated",
            prompt_tokens: res.usage.prompt_tokens,
            completion_tokens: res.usage.completion_tokens,
            total_tokens: res.usage.total_tokens,
            cached_prompt_tokens: res.usage.cached_tokens,
            finish_reason: Some(res.finish_reason.as_str()),
            cost_known,
            cost_unit,
            cost_amount,
            latency_ms: res.latency_ms,
            error_code: Some("output_truncated"),
            finished_at_ms: finish_ms,
            empty_output: false,
            failure_class: Some(DispatchFailureClass::Capability.as_str()),
            failure_reason: Some("output_truncated"),
            timings,
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: meta.route_reason,
            routing_snapshot_sha256: meta.route_snap,
        });
        if let Some(ka) = kernel_attempt {
            let summary = if meta.route_event_tag.is_empty() {
                "output truncated (finish_reason=length)".to_string()
            } else {
                format!(
                    "output truncated (finish_reason=length) {}",
                    meta.route_event_tag
                )
            };
            let _ = finalize_kernel_attempt(
                &mut ledger,
                ka,
                ExecutionStatus::Failed,
                cost_unit,
                cost_amount,
                &summary,
                finish_ms,
            );
        }
        Err(PoolError::OutputTruncated {
            slot_id: ep.id.clone(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_openai_error(
        &self,
        ep: &EndpointConfig,
        guards: &SlotGuards,
        is_probe: bool,
        meta: &OpenAiExecMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        err: PoolError,
        now_ms: u64,
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let (status_label, err_code, is_auth, failure_class, failure_reason) = classify_error(&err);
        guards
            .breaker
            .record_failure(is_probe, status_label != "cancelled");
        let unbilled = is_unbilled(ep.cost_tier, failure_reason, &err_code);
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let _ = ledger.record_finish(&DispatchFinish {
            request_id: &meta.attempt_id,
            status: status_label,
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cached_prompt_tokens: None,
            finish_reason: None,
            cost_known: unbilled,
            cost_unit: unbilled.then_some("pool_logical_units"),
            cost_amount: unbilled.then_some(0),
            latency_ms: finish_ms.saturating_sub(now_ms),
            error_code: Some(&err_code),
            finished_at_ms: finish_ms,
            empty_output: false,
            failure_class: Some(failure_class.as_str()),
            failure_reason: Some(failure_reason),
            timings,
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: meta.route_reason,
            routing_snapshot_sha256: meta.route_snap,
        });
        if let Some(ka) = kernel_attempt {
            if unbilled {
                let summary = release_summary(failure_reason, &err_code, meta.route_event_tag);
                let _ = release_kernel_attempt(&mut ledger, ka, &summary, finish_ms);
            } else {
                let exec_status = if matches!(err, PoolError::Timeout) {
                    ExecutionStatus::TimedOut
                } else if matches!(err, PoolError::Cancelled) {
                    ExecutionStatus::Cancelled
                } else {
                    ExecutionStatus::Failed
                };
                let base = format!("upstream error: {err_code}");
                let summary = format_route_summary(&base, meta.route_event_tag);
                let _ = finalize_kernel_attempt(
                    &mut ledger,
                    ka,
                    exec_status,
                    None,
                    None,
                    &summary,
                    finish_ms,
                );
            }
        }
        if status_label != "cancelled" {
            self.record_endpoint_domain_error(ep, &err, &err_code, finish_ms);
            let prev_failures = ledger
                .load_slot_health()
                .ok()
                .and_then(|m| m.get(&ep.id).map(|h| h.consecutive_failures))
                .unwrap_or(0);
            let active_profile = self.active_policy_profile();
            let cooldown_ms = crate::scheduler_writer_policy::compute_error_cooldown_ms_with_bounds(
                &err,
                is_auth,
                failure_reason,
                prev_failures,
                false,
                active_profile.cooldown_base_ms,
                active_profile.cooldown_max_ms,
            );
            let _ = ledger.record_slot_failure(
                &ep.id,
                &err_code,
                finish_ms.saturating_add(cooldown_ms),
                finish_ms,
            );
        }
        Err(err)
    }
}
