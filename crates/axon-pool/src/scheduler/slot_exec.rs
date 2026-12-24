use super::*;

impl PoolScheduler {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_openai_slot_with_route(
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
        let route_reason_opt = route_meta.map(|m| m.0);
        let route_snap_opt = route_meta.map(|m| m.1);
        let route_event_tag = route_meta.map(|m| m.2).unwrap_or("");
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
        let queue_wait_ms =
            base_queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);

        let model = req.model.as_deref().unwrap_or(&ep.model);
        let timeout_ms = req.timeout_ms.unwrap_or(ep.timeout_ms).max(50);
        let attempt_id = if attempt_idx == 0 {
            req.request_id.clone()
        } else {
            format!("{}-{}", req.request_id, ep.id)
        };
        let logical_task_id = req.effective_logical_task_id();
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let (prefix_hash, prefix_bytes) = req.frozen_prefix_digest();

        // L0 outbound credential gate BEFORE reserving budget or opening any socket.
        let secret_policy = self.config.policy.outbound_secret_policy;
        let mut outgoing_messages = req.messages.clone();
        let mut redaction_hits: u32 = 0;
        let mut redaction_cats: Vec<String> = Vec::new();
        for msg in &mut outgoing_messages {
            let scan = axon_security::l0_redact::scan_outbound_text(&msg.content, secret_policy);
            if scan.hits > 0 {
                redaction_hits = redaction_hits.saturating_add(scan.hits as u32);
                for c in scan.categories {
                    let s = c.to_string();
                    if !redaction_cats.contains(&s) {
                        redaction_cats.push(s);
                    }
                }
                if let Some(redacted) = scan.redacted_text {
                    msg.content = redacted;
                }
            }
        }
        redaction_cats.sort();
        let redaction_cats_csv = (!redaction_cats.is_empty()).then(|| redaction_cats.join(","));

        if redaction_hits > 0
            && secret_policy == axon_security::l0_redact::OutboundSecretPolicy::Block
        {
            let now_block = wall_now_ms();
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let _ = ledger.record_start(&DispatchStart {
                request_id: &attempt_id,
                backend_kind: "openai_compat",
                slot_id: &ep.id,
                family: &ep.family,
                model,
                cost_tier: ep.cost_tier.as_str(),
                created_at_ms: now_block,
                run_id: None,
                logical_task_id,
                task_id: None,
                attempt_id: None,
                reservation_id: None,
                prefix_hash: prefix_hash.as_deref(),
                prefix_bytes,
                redaction_hits,
                redaction_categories: redaction_cats_csv.as_deref(),
                routing_reason: None,
                routing_snapshot_sha256: None,
                task_profile_key: Some(profile_key.as_str()),
            });
            let _ = ledger.record_finish(&DispatchFinish {
                request_id: &attempt_id,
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
                redaction_hits: Some(redaction_hits),
                redaction_categories: redaction_cats_csv.as_deref(),
                routing_reason: None,
                routing_snapshot_sha256: None,
            });
            drop(ledger);
            drop(slot_permit);
            return Err(PoolError::L0SecretBlocked {
                hit_count: redaction_hits as usize,
                categories: redaction_cats,
            });
        }

        // Reserve kernel budget strictly AFTER concurrency/cooldown & L0 admission.
        let kernel_attempt = if let Some(spec) = &req.budget {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            Some(reserve_kernel_attempt(
                &mut ledger,
                spec,
                &attempt_id,
                wall_now_ms(),
            )?)
        } else {
            None
        };

        let api_key = match &ep.api_key_env {
            Some(env_name) => match self.resolve_api_key(env_name) {
                Some(v) => Some(v),
                None => {
                    guards.breaker.record_failure(is_probe, false);
                    if let Some(ref ka) = kernel_attempt {
                        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                        let _ = release_kernel_attempt(
                            &mut ledger,
                            ka,
                            "missing required API key env var before send",
                            wall_now_ms(),
                        );
                    }
                    drop(slot_permit);
                    return Err(PoolError::MissingEnvVar(env_name.clone()));
                }
            },
            None => None,
        };

        {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            ledger.record_start(&DispatchStart {
                request_id: &attempt_id,
                backend_kind: "openai_compat",
                slot_id: &ep.id,
                family: &ep.family,
                model,
                cost_tier: ep.cost_tier.as_str(),
                created_at_ms: wall_now_ms(),
                run_id: kernel_attempt.as_ref().map(|k| k.run_id.as_str()),
                logical_task_id,
                task_id: kernel_attempt.as_ref().map(|k| k.task_id.as_str()),
                attempt_id: kernel_attempt.as_ref().map(|k| k.attempt_id.as_str()),
                reservation_id: kernel_attempt.as_ref().map(|k| k.reservation_id.as_str()),
                prefix_hash: prefix_hash.as_deref(),
                prefix_bytes,
                redaction_hits,
                redaction_categories: redaction_cats_csv.as_deref(),
                routing_reason: route_reason_opt,
                routing_snapshot_sha256: route_snap_opt,
                task_profile_key: Some(profile_key.as_str()),
            })?;
        }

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

        let llm_t0 = Instant::now();
        let call = post_openai_chat(
            &ep.base_url,
            api_key.as_deref(),
            &ep.headers,
            model,
            &outgoing_messages,
            req.max_tokens,
            timeout_ms,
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

        match call {
            Ok(res) => {
                let (cost_known, cost_unit, cost_amount) = match &res.usage.cost {
                    axon_provider::CostVisibility::Known { unit, amount } => {
                        (true, Some(unit.as_str()), Some(*amount))
                    }
                    axon_provider::CostVisibility::Unknown { .. } => (false, None, None),
                };
                if res.text.trim().is_empty() {
                    guards.breaker.record_failure(is_probe, true);
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let _ = ledger.record_finish(&DispatchFinish {
                        request_id: &attempt_id,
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
                        routing_reason: route_reason_opt,
                        routing_snapshot_sha256: route_snap_opt,
                    });
                    if let Some(ref ka) = kernel_attempt {
                        let summary = if route_event_tag.is_empty() {
                            "empty receipt from slot".to_string()
                        } else {
                            format!("empty receipt from slot {route_event_tag}")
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
                    let cooldown_ms = BASE_COOLDOWN_MS
                        .saturating_mul(1u64 << prev_failures.min(5))
                        .min(MAX_COOLDOWN_MS);
                    let _ = ledger.record_slot_failure(
                        &ep.id,
                        "empty_output",
                        finish_ms.saturating_add(cooldown_ms),
                        finish_ms,
                    );
                    drop(ledger);
                    drop(slot_permit);
                    return Err(PoolError::EmptyOutput {
                        slot_id: ep.id.clone(),
                    });
                }
                if res.finish_reason.eq_ignore_ascii_case("length") && !req.allow_truncated {
                    // Fail-closed: truncated output is a capability failure, never a success or
                    // transient cooldown trigger, so online routing demotes short-output slots.
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let _ = ledger.record_finish(&DispatchFinish {
                        request_id: &attempt_id,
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
                        routing_reason: route_reason_opt,
                        routing_snapshot_sha256: route_snap_opt,
                    });
                    if let Some(ref ka) = kernel_attempt {
                        let summary = if route_event_tag.is_empty() {
                            "output truncated (finish_reason=length)".to_string()
                        } else {
                            format!("output truncated (finish_reason=length) {route_event_tag}")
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
                    drop(ledger);
                    drop(slot_permit);
                    return Err(PoolError::OutputTruncated {
                        slot_id: ep.id.clone(),
                    });
                }

                guards.breaker.record_success();
                let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                ledger.record_finish(&DispatchFinish {
                    request_id: &attempt_id,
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
                    routing_reason: route_reason_opt,
                    routing_snapshot_sha256: route_snap_opt,
                })?;
                if let Some(ref ka) = kernel_attempt {
                    let summary = if route_event_tag.is_empty() {
                        "pool dispatch completed".to_string()
                    } else {
                        format!("pool dispatch completed {route_event_tag}")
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
                drop(slot_permit);
                Ok(Some(DispatchReceipt {
                    request_id: attempt_id,
                    slot_id: ep.id.clone(),
                    family: ep.family.clone(),
                    model: res.model,
                    cost_tier: ep.cost_tier,
                    text: res.text,
                    finish_reason: res.finish_reason,
                    usage: res.usage,
                    latency_ms: res.latency_ms,
                    run_id: kernel_attempt.as_ref().map(|k| k.run_id.clone()),
                    logical_task_id: logical_task_id.map(str::to_string),
                    attempt_id: kernel_attempt.as_ref().map(|k| k.attempt_id.clone()),
                    reservation_id: kernel_attempt.as_ref().map(|k| k.reservation_id.clone()),
                    prefix_hash,
                    prefix_bytes,
                    redaction_hits,
                    redaction_categories: redaction_cats_csv,
                    routing_reason: route_reason_opt.map(str::to_string),
                    routing_snapshot_sha256: route_snap_opt.map(str::to_string),
                    timings,
                    writer_turns: None,
                    verify_passed: None,
                }))
            }
            Err(err) => {
                let (status_label, err_code, is_auth, failure_class, failure_reason) =
                    classify_error(&err);
                guards
                    .breaker
                    .record_failure(is_probe, status_label != "cancelled");
                {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let _ = ledger.record_finish(&DispatchFinish {
                        request_id: &attempt_id,
                        status: status_label,
                        prompt_tokens: None,
                        completion_tokens: None,
                        total_tokens: None,
                        cached_prompt_tokens: None,
                        finish_reason: None,
                        cost_known: false,
                        cost_unit: None,
                        cost_amount: None,
                        latency_ms: finish_ms.saturating_sub(now_ms),
                        error_code: Some(&err_code),
                        finished_at_ms: finish_ms,
                        empty_output: false,
                        failure_class: Some(failure_class.as_str()),
                        failure_reason: Some(failure_reason),
                        timings,
                        redaction_hits: None,
                        redaction_categories: None,
                        routing_reason: route_reason_opt,
                        routing_snapshot_sha256: route_snap_opt,
                    });
                    if let Some(ref ka) = kernel_attempt {
                        if failure_reason == "rate_limited_429" {
                            let summary = if route_event_tag.is_empty() {
                                "upstream rate_limited_429 (unbilled rejection; safe to fail over)"
                                    .to_string()
                            } else {
                                format!(
                                    "upstream rate_limited_429 (unbilled rejection; safe to fail over) {route_event_tag}"
                                )
                            };
                            let _ = release_kernel_attempt(&mut ledger, ka, &summary, finish_ms);
                        } else {
                            let exec_status = if matches!(err, PoolError::Timeout) {
                                ExecutionStatus::TimedOut
                            } else if matches!(err, PoolError::Cancelled) {
                                ExecutionStatus::Cancelled
                            } else {
                                ExecutionStatus::Failed
                            };
                            let summary = if route_event_tag.is_empty() {
                                format!("upstream error: {err_code}")
                            } else {
                                format!("upstream error: {err_code} {route_event_tag}")
                            };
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
                        let prev_failures = ledger
                            .load_slot_health()
                            .ok()
                            .and_then(|m| m.get(&ep.id).map(|h| h.consecutive_failures))
                            .unwrap_or(0);
                        let cooldown_ms = if is_auth {
                            AUTH_COOLDOWN_MS
                        } else if failure_reason == "rate_limited_429" {
                            RATE_LIMIT_BASE_COOLDOWN_MS
                                .saturating_mul(1u64 << prev_failures.min(4))
                                .min(MAX_COOLDOWN_MS)
                        } else {
                            BASE_COOLDOWN_MS
                                .saturating_mul(1u64 << prev_failures.min(5))
                                .min(MAX_COOLDOWN_MS)
                        };
                        let _ = ledger.record_slot_failure(
                            &ep.id,
                            &err_code,
                            finish_ms.saturating_add(cooldown_ms),
                            finish_ms,
                        );
                    }
                }
                drop(slot_permit);
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_cli_readonly_slot(
        &self,
        acc: &CliAccountConfig,
        req: &DispatchRequest,
        probes_snapshot: &BTreeMap<String, CliAccountProbe>,
        attempt_idx: usize,
        base_queue_wait_ms: u64,
        cancel: &AtomicBool,
        route_meta: Option<(&str, &str, &str)>,
        observer: Option<&DispatchLiveCallback>,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let route_reason_opt = route_meta.map(|m| m.0);
        let route_snap_opt = route_meta.map(|m| m.1);
        let route_event_tag = route_meta.map(|m| m.2).unwrap_or("");
        let queue_t0 = Instant::now();
        let _slot_notify = SlotNotifyGuard(self);
        let Ok(cli_permit) = self.cli_global_limiter.try_acquire() else {
            return Ok(None);
        };
        let guards = &self.cli_guards[&acc.account];
        let Ok(slot_permit) = guards.limiter.try_acquire() else {
            drop(cli_permit);
            return Ok(None);
        };
        let health_snapshot = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let aimd_cap = self.effective_cli_concurrency(&acc.account, &health_snapshot);
        if guards.limiter.in_flight() > aimd_cap {
            drop(slot_permit);
            drop(cli_permit);
            return Ok(None);
        }
        let Ok(is_probe) = guards.breaker.before_call() else {
            drop(slot_permit);
            drop(cli_permit);
            return Ok(None);
        };
        let queue_wait_ms =
            base_queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);
        let prompt = req.prompt_text();
        let probe = probes_snapshot.get(&acc.account);
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = req.model.as_deref().unwrap_or(&acc.model);
        let model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        let attempt_id = if attempt_idx == 0 {
            req.request_id.clone()
        } else {
            format!("{}-cli-{}", req.request_id, acc.account)
        };
        let slot_id = format!("cli:{}", acc.account);
        let logical_task_id = req.effective_logical_task_id();
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let (prefix_hash, prefix_bytes) = req.frozen_prefix_digest();
        let secret_policy = self.config.policy.outbound_secret_policy;
        let scan = axon_security::l0_redact::scan_outbound_text(&prompt, secret_policy);
        let redaction_hits = scan.hits as u32;
        let redaction_cats: Vec<String> = scan.categories.iter().map(|c| c.to_string()).collect();
        let redaction_cats_csv = (!redaction_cats.is_empty()).then(|| redaction_cats.join(","));
        if redaction_hits > 0
            && secret_policy == axon_security::l0_redact::OutboundSecretPolicy::Block
        {
            let now_block = wall_now_ms();
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let mut start = DispatchStart::minimal(
                &attempt_id,
                "cli_account",
                &slot_id,
                "gemini",
                &model,
                CostTier::FreePool.as_str(),
                now_block,
            );
            start.logical_task_id = logical_task_id;
            start.prefix_hash = prefix_hash.as_deref();
            start.prefix_bytes = prefix_bytes;
            start.redaction_hits = redaction_hits;
            start.redaction_categories = redaction_cats_csv.as_deref();
            start.routing_reason = route_reason_opt;
            start.routing_snapshot_sha256 = route_snap_opt;
            start.task_profile_key = Some(profile_key.as_str());
            let _ = ledger.record_start(&start);
            let mut fin = DispatchFinish::minimal(&attempt_id, "blocked_l0", 0, now_block);
            fin.error_code = Some("l0_secret_blocked");
            fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
            fin.failure_reason = Some("l0_rejected");
            fin.timings.queue_wait_ms = queue_wait_ms;
            fin.redaction_hits = Some(redaction_hits);
            fin.redaction_categories = redaction_cats_csv.as_deref();
            fin.routing_reason = route_reason_opt;
            fin.routing_snapshot_sha256 = route_snap_opt;
            let _ = ledger.record_finish(&fin);
            drop(ledger);
            drop(slot_permit);
            drop(cli_permit);
            return Err(PoolError::L0SecretBlocked {
                hit_count: scan.hits,
                categories: redaction_cats,
            });
        }
        let effective_prompt = scan.redacted_text.as_deref().unwrap_or(&prompt);
        let kernel_attempt = if let Some(spec) = &req.budget {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            Some(reserve_kernel_attempt(
                &mut ledger,
                spec,
                &attempt_id,
                wall_now_ms(),
            )?)
        } else {
            None
        };
        let start_ms = wall_now_ms();
        {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let mut start = DispatchStart::minimal(
                &attempt_id,
                "cli_account",
                &slot_id,
                "gemini",
                &model,
                CostTier::FreePool.as_str(),
                start_ms,
            );
            if let Some(ref ka) = kernel_attempt {
                start.run_id = Some(&ka.run_id);
                start.logical_task_id = Some(&ka.logical_task_id);
                start.task_id = Some(&ka.task_id);
                start.attempt_id = Some(&ka.attempt_id);
                start.reservation_id = Some(&ka.reservation_id);
            } else {
                start.logical_task_id = logical_task_id;
            }
            start.prefix_hash = prefix_hash.as_deref();
            start.prefix_bytes = prefix_bytes;
            start.redaction_hits = redaction_hits;
            start.redaction_categories = redaction_cats_csv.as_deref();
            start.routing_reason = route_reason_opt;
            start.routing_snapshot_sha256 = route_snap_opt;
            start.task_profile_key = Some(profile_key.as_str());
            ledger.record_start(&start)?;
        }
        if let Some(cb) = observer {
            cb(DispatchLiveEvent::SlotSelected {
                slot_id: slot_id.clone(),
                display_name: acc.display_name.clone(),
                family: "gemini".into(),
                model: model.clone(),
                cost_tier: CostTier::FreePool,
                backend_kind: "cli_account",
            });
            cb(DispatchLiveEvent::Stage {
                stage: "running_model",
                detail: None,
            });
        }
        let progress_cb: Option<CliProgressCallback> = observer.cloned().map(|obs| {
            Arc::new(move |ev: CliProgressEvent| obs(DispatchLiveEvent::Progress(ev)))
                as CliProgressCallback
        });
        let llm_t0 = Instant::now();
        let call = self.cli_driver.run_readonly_with_progress(
            &acc.account,
            &model,
            effective_prompt,
            req.timeout_ms.unwrap_or(90_000),
            cancel,
            progress_cb,
        );
        let llm_wait_ms = llm_t0.elapsed().as_millis() as u64;
        let finish_ms = wall_now_ms();
        let timings = StageTimings {
            queue_wait_ms,
            llm_wait_ms,
            ..StageTimings::default()
        };
        match call {
            Ok(res) if res.ok && !res.text.trim().is_empty() => {
                guards.breaker.record_success();
                self.update_cli_probe_after_run(&acc.account, &res);
                let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                let mut fin =
                    DispatchFinish::minimal(&attempt_id, "completed", res.elapsed_ms, finish_ms);
                fin.timings = timings;
                ledger.record_finish(&fin)?;
                if let Some(ref ka) = kernel_attempt {
                    let summary = if route_event_tag.is_empty() {
                        "cli readonly dispatch completed".to_string()
                    } else {
                        format!("cli readonly dispatch completed {route_event_tag}")
                    };
                    finalize_kernel_attempt(
                        &mut ledger,
                        ka,
                        ExecutionStatus::Succeeded,
                        None,
                        None,
                        &summary,
                        finish_ms,
                    )?;
                }
                let remaining_pct: Option<u8> = res
                    .min_remaining
                    .map(|v| (v.clamp(0.0, 1.0) * 100.0).round() as u8);
                let prev_health = ledger
                    .load_slot_health()
                    .ok()
                    .and_then(|m| m.get(&slot_id).cloned());
                let base_cap = acc.max_concurrency.max(1);
                let prev_cap = prev_health
                    .as_ref()
                    .and_then(|h| h.aimd_concurrency_cap)
                    .unwrap_or(base_cap);
                let prev_ewma = prev_health.as_ref().and_then(|h| h.last_latency_ewma_ms);
                let latency_spike = axon_router::is_latency_spike(res.elapsed_ms, prev_ewma);
                let next_ewma = axon_router::update_ewma_ms(prev_ewma, res.elapsed_ms);
                let next_cap = axon_router::compute_aimd_concurrency_cap(
                    Some(prev_cap),
                    base_cap,
                    remaining_pct,
                    latency_spike,
                    !latency_spike,
                );
                let _ = ledger.record_slot_aimd_state(
                    &slot_id,
                    next_cap,
                    remaining_pct,
                    Some(next_ewma),
                    finish_ms,
                );
                ledger.record_slot_ok(&slot_id, finish_ms)?;
                drop(ledger);
                drop(slot_permit);
                drop(cli_permit);
                Ok(Some(DispatchReceipt {
                    request_id: attempt_id,
                    slot_id,
                    family: "gemini".into(),
                    model: res.model,
                    cost_tier: CostTier::FreePool,
                    text: res.text,
                    finish_reason: "stop".into(),
                    usage: UsageReport::unknown("CLI subscription quota; token billing unknown"),
                    latency_ms: res.elapsed_ms,
                    run_id: kernel_attempt.as_ref().map(|ka| ka.run_id.clone()),
                    logical_task_id: kernel_attempt
                        .as_ref()
                        .map(|ka| ka.logical_task_id.clone())
                        .or_else(|| logical_task_id.map(str::to_string)),
                    attempt_id: kernel_attempt.as_ref().map(|ka| ka.attempt_id.clone()),
                    reservation_id: kernel_attempt.as_ref().map(|ka| ka.reservation_id.clone()),
                    prefix_hash,
                    prefix_bytes,
                    redaction_hits,
                    redaction_categories: redaction_cats_csv,
                    routing_reason: route_reason_opt.map(str::to_string),
                    routing_snapshot_sha256: route_snap_opt.map(str::to_string),
                    timings,
                    writer_turns: None,
                    verify_passed: None,
                }))
            }
            Ok(res) if res.ok => {
                self.record_cli_failure(
                    &slot_id,
                    &acc.account,
                    &attempt_id,
                    guards,
                    is_probe,
                    "empty_output",
                    "empty_receipt",
                    false,
                    res.elapsed_ms,
                    finish_ms,
                    true,
                    Some(DispatchFailureClass::Capability),
                    Some("empty_receipt"),
                    timings,
                );
                if let Some(ref ka) = kernel_attempt {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let summary = if route_event_tag.is_empty() {
                        "empty receipt from cli slot".to_string()
                    } else {
                        format!("empty receipt from cli slot {route_event_tag}")
                    };
                    let _ = finalize_kernel_attempt(
                        &mut ledger,
                        ka,
                        ExecutionStatus::Failed,
                        None,
                        None,
                        &summary,
                        finish_ms,
                    );
                }
                drop(slot_permit);
                drop(cli_permit);
                Err(PoolError::EmptyOutput { slot_id })
            }
            Ok(res) => {
                let err_code = res.error.clone().unwrap_or_else(|| "CLI_ERROR".into());
                let is_human = is_blocked_human_error(&err_code);
                self.record_cli_failure(
                    &slot_id,
                    &acc.account,
                    &attempt_id,
                    guards,
                    is_probe,
                    "failed",
                    &err_code,
                    is_human || matches!(err_code.as_str(), "QUOTA_RESERVE" | "QUOTA_EMPTY"),
                    res.elapsed_ms,
                    finish_ms,
                    false,
                    Some(DispatchFailureClass::Transient),
                    Some(classify_cli_failure_reason(&err_code)),
                    timings,
                );
                if let Some(ref ka) = kernel_attempt {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let summary = if route_event_tag.is_empty() {
                        format!("cli readonly error: {err_code}")
                    } else {
                        format!("cli readonly error: {err_code} {route_event_tag}")
                    };
                    let _ = finalize_kernel_attempt(
                        &mut ledger,
                        ka,
                        ExecutionStatus::Failed,
                        None,
                        None,
                        &summary,
                        finish_ms,
                    );
                }
                if is_human {
                    self.mark_probe_blocked_human(&acc.account, &err_code);
                }
                drop(slot_permit);
                drop(cli_permit);
                Err(PoolError::CliDriver(format!("{}: {err_code}", acc.account)))
            }
            Err(err) => {
                if matches!(err, PoolError::InvalidRequest(_)) {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let mut fin = DispatchFinish::minimal(
                        &attempt_id,
                        "failed",
                        finish_ms.saturating_sub(start_ms),
                        finish_ms,
                    );
                    fin.error_code = Some("invalid_request");
                    fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
                    fin.failure_reason = Some("l0_rejected");
                    fin.timings = timings;
                    let _ = ledger.record_finish(&fin);
                    if let Some(ref ka) = kernel_attempt {
                        let _ = release_kernel_attempt(
                            &mut ledger,
                            ka,
                            "cli_invalid_request",
                            finish_ms,
                        );
                    }
                    drop(slot_permit);
                    drop(cli_permit);
                    return Err(err);
                }
                let (status_label, err_code, _, fc, fr) = classify_error(&err);
                self.record_cli_failure(
                    &slot_id,
                    &acc.account,
                    &attempt_id,
                    guards,
                    is_probe,
                    status_label,
                    &err_code,
                    false,
                    finish_ms.saturating_sub(start_ms),
                    finish_ms,
                    false,
                    Some(fc),
                    Some(fr),
                    timings,
                );
                if let Some(ref ka) = kernel_attempt {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let summary = if route_event_tag.is_empty() {
                        format!("cli readonly failed: {err_code}")
                    } else {
                        format!("cli readonly failed: {err_code} {route_event_tag}")
                    };
                    let _ = finalize_kernel_attempt(
                        &mut ledger,
                        ka,
                        ExecutionStatus::Failed,
                        None,
                        None,
                        &summary,
                        finish_ms,
                    );
                }
                drop(slot_permit);
                drop(cli_permit);
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_cli_failure(
        &self,
        slot_id: &str,
        account: &str,
        attempt_id: &str,
        guards: &SlotGuards,
        is_probe: bool,
        status_label: &str,
        err_code: &str,
        long_cooldown: bool,
        latency_ms: u64,
        finish_ms: u64,
        empty_output: bool,
        failure_class: Option<DispatchFailureClass>,
        failure_reason: Option<&str>,
        timings: StageTimings,
    ) {
        guards
            .breaker
            .record_failure(is_probe, status_label != "cancelled");
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut fin = DispatchFinish::minimal(attempt_id, status_label, latency_ms, finish_ms);
        fin.error_code = Some(err_code);
        fin.empty_output = empty_output;
        fin.failure_class = failure_class.map(DispatchFailureClass::as_str);
        fin.failure_reason = failure_reason;
        fin.timings = timings;
        let _ = ledger.record_finish(&fin);
        if status_label != "cancelled" {
            let upper = err_code.to_ascii_uppercase();
            let is_risk_24h = upper.contains("24H")
                || upper.contains("RISK")
                || err_code.eq_ignore_ascii_case("BLOCKED_HUMAN")
                || is_blocked_human_error(err_code);
            let is_quota_exhausted = err_code.eq_ignore_ascii_case("QUOTA_EMPTY")
                || err_code.eq_ignore_ascii_case("QUOTA_RESERVE");
            let is_rate_limit =
                err_code.eq_ignore_ascii_case("QUOTA_OR_RATE") || err_code.contains("429");
            let is_hard_failure =
                empty_output || matches!(failure_class, Some(DispatchFailureClass::Capability));

            if is_risk_24h {
                let _ = ledger.record_slot_long_cooldown(
                    slot_id,
                    "risk_control_24h",
                    err_code,
                    finish_ms.saturating_add(axon_router::RISK_CONTROL_24H_COOLDOWN_MS),
                    finish_ms,
                );
                let _ = ledger.record_slot_aimd_state(slot_id, 1, None, None, finish_ms);
            } else if is_quota_exhausted {
                let _ = ledger.record_slot_long_cooldown(
                    slot_id,
                    "quota_exhausted",
                    err_code,
                    finish_ms.saturating_add(axon_router::QUOTA_EXHAUSTED_COOLDOWN_MS),
                    finish_ms,
                );
                let _ = ledger.record_slot_aimd_state(slot_id, 1, None, None, finish_ms);
            } else if is_hard_failure {
                let _ = ledger.record_slot_hard_failure(slot_id, err_code, finish_ms);
                if is_rate_limit {
                    let _ = ledger.record_slot_aimd_state(slot_id, 1, None, None, finish_ms);
                }
            } else {
                let prev_failures = ledger
                    .load_slot_health()
                    .ok()
                    .and_then(|m| m.get(slot_id).map(|h| h.consecutive_failures))
                    .unwrap_or(0);
                let acc_max_conc = self
                    .config
                    .cli_accounts
                    .iter()
                    .find(|a| a.account == account)
                    .map(|a| a.max_concurrency)
                    .unwrap_or(1);
                let is_isolated_timeout = !long_cooldown
                    && !is_rate_limit
                    && acc_max_conc > 1
                    && prev_failures == 0
                    && (err_code.eq_ignore_ascii_case("TIMEOUT") || status_label == "timeout");
                if is_isolated_timeout {
                    let _ = ledger.record_slot_failure(slot_id, err_code, 0, finish_ms);
                } else {
                    let cooldown_ms = if long_cooldown {
                        AUTH_COOLDOWN_MS
                    } else if is_rate_limit {
                        RATE_LIMIT_BASE_COOLDOWN_MS
                            .saturating_mul(1u64 << prev_failures.min(5))
                            .min(MAX_COOLDOWN_MS)
                    } else {
                        BASE_COOLDOWN_MS
                            .saturating_mul(1u64 << prev_failures.min(5))
                            .min(MAX_COOLDOWN_MS)
                    };
                    let _ = ledger.record_slot_failure(
                        slot_id,
                        err_code,
                        finish_ms.saturating_add(cooldown_ms),
                        finish_ms,
                    );
                }
                if is_rate_limit {
                    let _ = ledger.record_slot_aimd_state(slot_id, 1, None, None, finish_ms);
                }
            }
        }
    }

    pub(crate) fn update_cli_probe_after_run(
        &self,
        account: &str,
        res: &crate::cli_driver::CliDriverRunResult,
    ) {
        if res.remaining.is_empty() {
            return;
        }
        let mut cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = cache.probes.get_mut(account) {
            p.remaining = res.remaining.clone();
            p.budget_state = res.budget_state;
            p.min_remaining = res.min_remaining;
            p.error = None;
        }
    }

    pub(crate) fn mark_probe_blocked_human(&self, account: &str, err_code: &str) {
        let mut cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = cache.probes.get_mut(account) {
            p.ok = false;
            p.budget_state = CliBudgetState::BlockedHuman;
            p.error = Some(err_code.to_string());
        }
    }

    pub(crate) fn cli_account_eligible(
        &self,
        acc: &CliAccountConfig,
        health: &BTreeMap<String, SlotHealth>,
        probes: &BTreeMap<String, CliAccountProbe>,
        now_ms: u64,
    ) -> bool {
        if !acc.enabled {
            return false;
        }
        let slot_id = format!("cli:{}", acc.account);
        if let Some(h) = health.get(&slot_id)
            && h.cooldown_until_ms > now_ms
        {
            return false;
        }
        if let Some(g) = self.cli_guards.get(&acc.account)
            && g.breaker.state() == CircuitState::Open
        {
            return false;
        }
        if let Some(p) = probes.get(&acc.account)
            && matches!(
                p.budget_state,
                CliBudgetState::Hold | CliBudgetState::BlockedHuman | CliBudgetState::Unavailable
            )
        {
            return false;
        }
        true
    }

    pub(super) fn cli_account_statically_possible(
        &self,
        acc: &CliAccountConfig,
        req: &DispatchRequest,
        probes: &BTreeMap<String, CliAccountProbe>,
    ) -> bool {
        if !acc.enabled {
            return false;
        }
        let probe = probes.get(&acc.account);
        if let Some(p) = probe
            && matches!(
                p.budget_state,
                CliBudgetState::BlockedHuman | CliBudgetState::Hold | CliBudgetState::Unavailable
            )
        {
            return false;
        }
        let slot_id = format!("cli:{}", acc.account);
        if req
            .exclude_slots
            .iter()
            .any(|s| s.eq_ignore_ascii_case(&slot_id) || s.eq_ignore_ascii_case(&acc.account))
        {
            return false;
        }
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = req.model.as_deref().unwrap_or(&acc.model);
        let effective_model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&effective_model) || m.eq_ignore_ascii_case(&acc.model))
        {
            return false;
        }
        if req
            .exclude_families
            .iter()
            .any(|f| f.eq_ignore_ascii_case("gemini"))
        {
            return false;
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), acc.max_output_tokens)
            && slot_max < req_out
        {
            return false;
        }
        true
    }

    pub(crate) fn cli_skip_reason_for(
        &self,
        acc: &CliAccountConfig,
        req: &DispatchRequest,
        health: &BTreeMap<String, SlotHealth>,
        probes: &BTreeMap<String, CliAccountProbe>,
        now_ms: u64,
    ) -> Option<String> {
        if !self.cli_account_eligible(acc, health, probes, now_ms) {
            return Some("ineligible".into());
        }
        let slot_id = format!("cli:{}", acc.account);
        if req
            .exclude_slots
            .iter()
            .any(|s| s.eq_ignore_ascii_case(&slot_id) || s.eq_ignore_ascii_case(&acc.account))
        {
            return Some("excluded_slot".into());
        }
        let probe = probes.get(&acc.account);
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = req.model.as_deref().unwrap_or(&acc.model);
        let effective_model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&effective_model) || m.eq_ignore_ascii_case(&acc.model))
        {
            return Some("excluded_model".into());
        }
        if req
            .exclude_families
            .iter()
            .any(|f| f.eq_ignore_ascii_case("gemini"))
        {
            return Some("excluded_family".into());
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), acc.max_output_tokens)
            && slot_max < req_out
        {
            return Some("output_limit_exceeded".into());
        }
        None
    }

    pub(crate) fn skip_reason_for(
        &self,
        ep: &EndpointConfig,
        ceiling: CostTier,
        req: &DispatchRequest,
        health: &BTreeMap<String, SlotHealth>,
        now_ms: u64,
    ) -> Option<String> {
        if !ep.enabled {
            return Some("disabled".into());
        }
        if ep.cost_tier > ceiling {
            return Some(format!(
                "cost_tier {} exceeds ceiling {}",
                ep.cost_tier.as_str(),
                ceiling.as_str()
            ));
        }
        if req
            .exclude_slots
            .iter()
            .any(|s| s.eq_ignore_ascii_case(&ep.id))
        {
            return Some("excluded_slot".into());
        }
        let effective_model = req.model.as_deref().unwrap_or(&ep.model);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(effective_model))
        {
            return Some("excluded_model".into());
        }
        if req
            .exclude_families
            .iter()
            .any(|f| f.eq_ignore_ascii_case(&ep.family))
        {
            return Some("excluded_family".into());
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), ep.max_output_tokens)
            && slot_max < req_out
        {
            return Some("output_limit_exceeded".into());
        }
        if let Some(fam) = req.family.as_deref()
            && !ep.family.eq_ignore_ascii_case(fam)
        {
            return Some("family_mismatch".into());
        }
        for cap in &req.required_capabilities {
            if !ep.capabilities.iter().any(|c| c.eq_ignore_ascii_case(cap)) {
                return Some(format!("missing_capability:{cap}"));
            }
        }
        if let Some(env_name) = ep.api_key_env.as_deref()
            && !self.has_api_key(env_name)
        {
            return Some(format!("missing_env:{env_name}"));
        }
        if let Some(h) = health.get(&ep.id)
            && h.cooldown_until_ms > now_ms
        {
            return Some("cooldown".into());
        }
        if let Some(g) = self.guards.get(&ep.id)
            && g.breaker.state() == CircuitState::Open
        {
            return Some("circuit_open".into());
        }
        None
    }
}
