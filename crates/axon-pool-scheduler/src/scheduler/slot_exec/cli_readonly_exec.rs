use super::super::*;
use axon_pool_transport::cli_driver::CliDriverRunResult;

struct CliReadonlyMeta<'a> {
    attempt_id: String,
    slot_id: String,
    model: String,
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

impl PoolScheduler {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::scheduler) fn try_cli_readonly_slot(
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
        if req.slot_id.is_some()
            && let Some(model) = req.model.as_deref()
            && !Self::exact_cli_model(acc, probes_snapshot, model, false)
        {
            return Err(PoolError::InvalidRequest(
                "pinned model unavailable on selected slot".into(),
            ));
        }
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
        if guards.limiter.in_flight()
            > self.effective_cli_concurrency(&acc.account, &health_snapshot)
        {
            drop(slot_permit);
            drop(cli_permit);
            return Ok(None);
        }
        let Ok(is_probe) = guards.breaker.before_call() else {
            drop(slot_permit);
            drop(cli_permit);
            return Ok(None);
        };
        self.notify_all_waiters();
        let queue_wait_ms =
            base_queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);

        let prompt = req.prompt_text();
        let secret_policy = self.config.policy.outbound_secret_policy;
        let scan = axon_security::l0_redact::scan_outbound_text(&prompt, secret_policy);
        let redaction_cats: Vec<String> = scan.categories.iter().map(|c| c.to_string()).collect();
        let meta = Self::build_cli_readonly_meta(
            acc,
            req,
            probes_snapshot,
            attempt_idx,
            route_meta,
            scan.hits as u32,
            &redaction_cats,
        );

        if scan.is_blocked() {
            self.record_cli_readonly_l0_block(&meta, queue_wait_ms);
            drop(slot_permit);
            drop(cli_permit);
            return Err(PoolError::L0SecretBlocked {
                hit_count: scan.hits,
                categories: redaction_cats,
            });
        }

        let effective_prompt = scan.redacted_text.as_deref().unwrap_or(&prompt);
        let kernel_attempt = self.reserve_cli_kernel_attempt(req, &meta.attempt_id)?;
        let start_ms = wall_now_ms();
        self.record_cli_readonly_start(&meta, kernel_attempt.as_ref(), start_ms)?;
        Self::emit_cli_readonly_live_events(acc, &meta, observer);

        let progress_cb: Option<CliProgressCallback> = observer.cloned().map(|obs| {
            Arc::new(move |ev: CliProgressEvent| obs(DispatchLiveEvent::Progress(ev)))
                as CliProgressCallback
        });
        let llm_t0 = Instant::now();
        let call = self.cli_driver.run_readonly_with_progress(
            &acc.account,
            &meta.model,
            effective_prompt,
            req.timeout_ms.unwrap_or(90_000),
            cancel,
            progress_cb,
        );
        let timings = StageTimings {
            queue_wait_ms,
            llm_wait_ms: llm_t0.elapsed().as_millis() as u64,
            ..StageTimings::default()
        };
        let finish_ms = wall_now_ms();
        let outcome = self.dispatch_cli_readonly_outcome(
            acc,
            guards,
            is_probe,
            meta,
            kernel_attempt,
            call,
            start_ms,
            finish_ms,
            timings,
        );
        drop(slot_permit);
        drop(cli_permit);
        outcome
    }

    fn reserve_cli_kernel_attempt(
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

    #[allow(clippy::too_many_arguments)]
    fn dispatch_cli_readonly_outcome(
        &self,
        acc: &CliAccountConfig,
        guards: &SlotGuards,
        is_probe: bool,
        meta: CliReadonlyMeta<'_>,
        kernel_attempt: Option<ActiveKernelAttempt>,
        call: Result<CliDriverRunResult, PoolError>,
        start_ms: u64,
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        match call {
            Ok(res) if res.ok && !res.text.trim().is_empty() => self.finish_cli_readonly_success(
                acc,
                guards,
                meta,
                kernel_attempt,
                res,
                finish_ms,
                timings,
            ),
            Ok(res) if res.ok => self.finish_cli_readonly_empty(
                acc,
                guards,
                is_probe,
                &meta,
                kernel_attempt.as_ref(),
                res.elapsed_ms,
                finish_ms,
                timings,
            ),
            Ok(res) => self.finish_cli_readonly_driver_err(
                acc,
                guards,
                is_probe,
                &meta,
                kernel_attempt.as_ref(),
                res,
                finish_ms,
                timings,
            ),
            Err(err) => self.finish_cli_readonly_call_err(
                acc,
                guards,
                is_probe,
                &meta,
                kernel_attempt.as_ref(),
                err,
                start_ms,
                finish_ms,
                timings,
            ),
        }
    }

    fn build_cli_readonly_meta<'a>(
        acc: &CliAccountConfig,
        req: &'a DispatchRequest,
        probes_snapshot: &BTreeMap<String, CliAccountProbe>,
        attempt_idx: usize,
        route_meta: Option<(&'a str, &'a str, &'a str)>,
        redaction_hits: u32,
        redaction_cats: &[String],
    ) -> CliReadonlyMeta<'a> {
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
        let (prefix_hash, prefix_bytes) = req.frozen_prefix_digest();
        CliReadonlyMeta {
            attempt_id,
            slot_id: format!("cli:{}", acc.account),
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

    fn emit_cli_readonly_live_events(
        acc: &CliAccountConfig,
        meta: &CliReadonlyMeta<'_>,
        observer: Option<&DispatchLiveCallback>,
    ) {
        if let Some(cb) = observer {
            cb(DispatchLiveEvent::SlotSelected {
                slot_id: meta.slot_id.clone(),
                display_name: acc.display_name.clone(),
                family: "gemini".into(),
                model: meta.model.clone(),
                cost_tier: CostTier::FreePool,
                backend_kind: "cli_account",
            });
            cb(DispatchLiveEvent::Stage {
                stage: "running_model",
                detail: None,
            });
        }
    }

    fn record_cli_readonly_l0_block(&self, meta: &CliReadonlyMeta<'_>, queue_wait_ms: u64) {
        let now_block = wall_now_ms();
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut start = DispatchStart::minimal(
            &meta.attempt_id,
            "cli_account",
            &meta.slot_id,
            "gemini",
            &meta.model,
            CostTier::FreePool.as_str(),
            now_block,
        );
        start.logical_task_id = meta.logical_task_id;
        start.prefix_hash = meta.prefix_hash.as_deref();
        start.prefix_bytes = meta.prefix_bytes;
        start.redaction_hits = meta.redaction_hits;
        start.redaction_categories = meta.redaction_cats_csv.as_deref();
        start.routing_reason = meta.route_reason;
        start.routing_snapshot_sha256 = meta.route_snap;
        start.task_profile_key = Some(meta.profile_key.as_str());
        let _ = ledger.record_start(&start);
        let mut fin = DispatchFinish::minimal(&meta.attempt_id, "blocked_l0", 0, now_block);
        fin.error_code = Some("l0_secret_blocked");
        fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
        fin.failure_reason = Some("l0_rejected");
        fin.timings.queue_wait_ms = queue_wait_ms;
        fin.redaction_hits = Some(meta.redaction_hits);
        fin.redaction_categories = meta.redaction_cats_csv.as_deref();
        fin.routing_reason = meta.route_reason;
        fin.routing_snapshot_sha256 = meta.route_snap;
        let _ = ledger.record_finish(&fin);
    }

    fn record_cli_readonly_start(
        &self,
        meta: &CliReadonlyMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        start_ms: u64,
    ) -> Result<(), PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut start = DispatchStart::minimal(
            &meta.attempt_id,
            "cli_account",
            &meta.slot_id,
            "gemini",
            &meta.model,
            CostTier::FreePool.as_str(),
            start_ms,
        );
        if let Some(ka) = kernel_attempt {
            start.run_id = Some(&ka.run_id);
            start.logical_task_id = Some(&ka.logical_task_id);
            start.task_id = Some(&ka.task_id);
            start.attempt_id = Some(&ka.attempt_id);
            start.reservation_id = Some(&ka.reservation_id);
        } else {
            start.logical_task_id = meta.logical_task_id;
        }
        start.prefix_hash = meta.prefix_hash.as_deref();
        start.prefix_bytes = meta.prefix_bytes;
        start.redaction_hits = meta.redaction_hits;
        start.redaction_categories = meta.redaction_cats_csv.as_deref();
        start.routing_reason = meta.route_reason;
        start.routing_snapshot_sha256 = meta.route_snap;
        start.task_profile_key = Some(meta.profile_key.as_str());
        ledger.record_start(&start)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_cli_readonly_success(
        &self,
        acc: &CliAccountConfig,
        guards: &SlotGuards,
        meta: CliReadonlyMeta<'_>,
        kernel_attempt: Option<ActiveKernelAttempt>,
        res: CliDriverRunResult,
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        guards.breaker.record_success();
        self.update_cli_probe_after_run(&acc.account, &res);
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut fin =
            DispatchFinish::minimal(&meta.attempt_id, "completed", res.elapsed_ms, finish_ms);
        fin.timings = timings;
        ledger.record_finish(&fin)?;
        if let Some(ref ka) = kernel_attempt {
            let summary = if meta.route_event_tag.is_empty() {
                "cli readonly dispatch completed".to_string()
            } else {
                format!("cli readonly dispatch completed {}", meta.route_event_tag)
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
            .and_then(|m| m.get(&meta.slot_id).cloned());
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
            &meta.slot_id,
            next_cap,
            remaining_pct,
            Some(next_ewma),
            finish_ms,
        );
        ledger.record_slot_ok(&meta.slot_id, finish_ms)?;
        drop(ledger);
        Ok(Some(DispatchReceipt {
            request_id: meta.attempt_id,
            slot_id: meta.slot_id,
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
                .or_else(|| meta.logical_task_id.map(str::to_string)),
            attempt_id: kernel_attempt.as_ref().map(|ka| ka.attempt_id.clone()),
            reservation_id: kernel_attempt.as_ref().map(|ka| ka.reservation_id.clone()),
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
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_cli_readonly_empty(
        &self,
        acc: &CliAccountConfig,
        guards: &SlotGuards,
        is_probe: bool,
        meta: &CliReadonlyMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        elapsed_ms: u64,
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        self.record_cli_failure(
            &meta.slot_id,
            &acc.account,
            &meta.attempt_id,
            guards,
            is_probe,
            "empty_output",
            "empty_receipt",
            false,
            elapsed_ms,
            finish_ms,
            true,
            Some(DispatchFailureClass::Capability),
            Some("empty_receipt"),
            timings,
        );
        if let Some(ka) = kernel_attempt {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let summary = if meta.route_event_tag.is_empty() {
                "empty receipt from cli slot".to_string()
            } else {
                format!("empty receipt from cli slot {}", meta.route_event_tag)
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
        Err(PoolError::EmptyOutput {
            slot_id: meta.slot_id.clone(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_cli_readonly_driver_err(
        &self,
        acc: &CliAccountConfig,
        guards: &SlotGuards,
        is_probe: bool,
        meta: &CliReadonlyMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        res: CliDriverRunResult,
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let err_code = res.error.clone().unwrap_or_else(|| "CLI_ERROR".into());
        let is_human = is_blocked_human_error(&err_code);
        self.record_cli_failure(
            &meta.slot_id,
            &acc.account,
            &meta.attempt_id,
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
        if let Some(ka) = kernel_attempt {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let summary = if meta.route_event_tag.is_empty() {
                format!("cli readonly error: {err_code}")
            } else {
                format!("cli readonly error: {err_code} {}", meta.route_event_tag)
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
        Err(PoolError::CliDriver(format!("{}: {err_code}", acc.account)))
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_cli_readonly_call_err(
        &self,
        acc: &CliAccountConfig,
        guards: &SlotGuards,
        is_probe: bool,
        meta: &CliReadonlyMeta<'_>,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        err: PoolError,
        start_ms: u64,
        finish_ms: u64,
        timings: StageTimings,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        if matches!(err, PoolError::InvalidRequest(_)) {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let mut fin = DispatchFinish::minimal(
                &meta.attempt_id,
                "failed",
                finish_ms.saturating_sub(start_ms),
                finish_ms,
            );
            fin.error_code = Some("invalid_request");
            fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
            fin.failure_reason = Some("l0_rejected");
            fin.cost_known = true;
            fin.cost_unit = Some("pool_logical_units");
            fin.cost_amount = Some(0);
            fin.routing_reason = meta.route_reason;
            fin.routing_snapshot_sha256 = meta.route_snap;
            fin.timings = timings;
            let _ = ledger.record_finish(&fin);
            if let Some(ka) = kernel_attempt {
                let summary = if meta.route_event_tag.is_empty() {
                    "cli_invalid_request".to_string()
                } else {
                    format!("cli_invalid_request {}", meta.route_event_tag)
                };
                let _ = release_kernel_attempt(&mut ledger, ka, &summary, finish_ms);
            }
            return Err(err);
        }
        let (status_label, err_code, _, fc, fr) = classify_error(&err);
        self.record_cli_failure(
            &meta.slot_id,
            &acc.account,
            &meta.attempt_id,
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
        if let Some(ka) = kernel_attempt {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let summary = if meta.route_event_tag.is_empty() {
                format!("cli readonly failed: {err_code}")
            } else {
                format!("cli readonly failed: {err_code} {}", meta.route_event_tag)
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
        Err(err)
    }
}
