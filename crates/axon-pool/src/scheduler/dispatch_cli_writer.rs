use super::super::*;
use super::{RouteMeta, RoutingLedgerSnapshot};
use crate::cli_driver::CliDriverRunResult;

enum WriterAttemptOutcome {
    Completed(Box<DispatchReceipt>),
    Busy,
    RetryableErr(PoolError),
    TerminalErr(PoolError),
}

struct WriterDispatchCtx<'a> {
    request_id: &'a str,
    prompt: &'a str,
    worktree_path: &'a Path,
    model_override: Option<&'a str>,
    timeout_ms: Option<u64>,
    budget: Option<&'a DispatchBudgetSpec>,
    worktree_ms: u64,
    queue_wait_ms: u64,
    queue_t0: Instant,
    profile_key: &'a str,
    effective_ltask: Option<&'a str>,
    probes_snapshot: &'a BTreeMap<String, CliAccountProbe>,
    cancel: &'a AtomicBool,
}

struct WriterAttemptState<'a> {
    acc: &'a CliAccountConfig,
    guards: &'a SlotGuards,
    is_probe: bool,
    attempt_id: String,
    slot_id: String,
    start_ms: u64,
    kernel_attempt: Option<ActiveKernelAttempt>,
    redaction_hits: u32,
    redaction_cats_csv: Option<String>,
    route_owned: Option<RouteMeta>,
}

impl WriterAttemptState<'_> {
    fn route_reason(&self) -> Option<&str> {
        self.route_owned.as_ref().map(|m| m.0.as_str())
    }

    fn route_snap(&self) -> Option<&str> {
        self.route_owned.as_ref().map(|m| m.1.as_str())
    }

    fn route_event_tag(&self) -> &str {
        self.route_owned
            .as_ref()
            .map(|m| m.2.as_str())
            .unwrap_or("")
    }
}

struct BlockedL0Meta<'a> {
    attempt_id: &'a str,
    slot_id: &'a str,
    model: &'a str,
    redaction_hits: u32,
    redaction_cats_csv: Option<&'a str>,
    route_owned: Option<&'a RouteMeta>,
    total_queue_wait_ms: u64,
}

impl PoolScheduler {
    /// Execute an isolated workspace writer turn on the best eligible CLI account.
    pub fn dispatch_cli_writer(
        &self,
        request_id: &str,
        prompt: &str,
        worktree_path: &Path,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_cli_writer_with_context(
            request_id,
            prompt,
            worktree_path,
            model_override,
            timeout_ms,
            None,
            None,
            0,
            cancel,
        )
    }

    /// Execute an isolated workspace writer turn while persisting kernel task/budget spine context.
    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_cli_writer_with_context(
        &self,
        request_id: &str,
        prompt: &str,
        worktree_path: &Path,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        logical_task_id: Option<&str>,
        budget: Option<&DispatchBudgetSpec>,
        worktree_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_cli_writer_with_profile(
            request_id,
            prompt,
            worktree_path,
            model_override,
            timeout_ms,
            logical_task_id,
            budget,
            worktree_ms,
            None,
            cancel,
        )
    }

    /// Execute an isolated workspace writer turn under a 2D task profile key, using online
    /// feedback ranking when enabled and persisting spine/routing metadata.
    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_cli_writer_with_profile(
        &self,
        request_id: &str,
        prompt: &str,
        worktree_path: &Path,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        logical_task_id: Option<&str>,
        budget: Option<&DispatchBudgetSpec>,
        worktree_ms: u64,
        task_profile_key: Option<&str>,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        if !self.cli_driver.is_available() {
            return Err(PoolError::NoEligibleEndpoint(
                "dispatch.mjs not found".into(),
            ));
        }
        let global_permit = self.global_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("global concurrency limit reached".into())
        })?;
        let writer_permit = self.writer_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("writer concurrency limit reached".into())
        })?;
        let batch_permit = self.batch_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("batch lane concurrency limit reached".into())
        })?;
        let cli_global_permit = self
            .cli_global_limiter
            .try_acquire()
            .map_err(|_| PoolError::NoEligibleEndpoint("CLI concurrency limit reached".into()))?;
        let permits = WriterPermits {
            _global_permit: global_permit,
            _writer_permit: writer_permit,
            _batch_permit: Some(batch_permit),
            cli_global_permit: Some(cli_global_permit),
            _notify: SlotNotifyGuard(self),
        };
        self.dispatch_cli_writer_with_permits(
            request_id,
            prompt,
            worktree_path,
            model_override,
            timeout_ms,
            logical_task_id,
            budget,
            worktree_ms,
            task_profile_key,
            permits,
            0,
            cancel,
        )
    }

    /// Execute an isolated workspace writer turn using pre-reserved [`WriterPermits`].
    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_cli_writer_with_permits(
        &self,
        request_id: &str,
        prompt: &str,
        worktree_path: &Path,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        logical_task_id: Option<&str>,
        budget: Option<&DispatchBudgetSpec>,
        worktree_ms: u64,
        task_profile_key: Option<&str>,
        permits: WriterPermits<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        let queue_t0 = Instant::now();
        let _ = self.probe_cli_if_needed(false, cancel);

        let now_ms = wall_now_ms();
        let profile_key =
            normalize_task_profile_key(task_profile_key.unwrap_or(TASK_PROFILE_WRITER_OTHER));
        let snapshot = self.load_routing_ledger_snapshot(&profile_key, budget)?;
        let ordered_accounts = self.rank_cli_writer_accounts(&profile_key, now_ms, &snapshot);

        if ordered_accounts.is_empty() {
            drop(permits);
            return Err(PoolError::NoEligibleEndpoint(
                "no healthy writer-capable CLI account available".into(),
            ));
        }

        let effective_ltask = logical_task_id
            .filter(|s| !s.trim().is_empty())
            .or_else(|| budget.map(|b| b.logical_task_id.as_str()));
        let ctx = WriterDispatchCtx {
            request_id,
            prompt,
            worktree_path,
            model_override,
            timeout_ms,
            budget,
            worktree_ms,
            queue_wait_ms,
            queue_t0,
            profile_key: &profile_key,
            effective_ltask,
            probes_snapshot: &snapshot.probes_snapshot,
            cancel,
        };

        let mut last_err: Option<PoolError> = None;
        for (idx, (acc, route_owned)) in ordered_accounts.into_iter().enumerate() {
            match self.try_writer_cli_account(idx, acc, route_owned, &ctx)? {
                WriterAttemptOutcome::Completed(receipt) => {
                    drop(permits);
                    return Ok(*receipt);
                }
                WriterAttemptOutcome::Busy => continue,
                WriterAttemptOutcome::RetryableErr(err) => {
                    last_err = Some(err);
                }
                WriterAttemptOutcome::TerminalErr(err) => {
                    last_err = Some(err);
                    break;
                }
            }
        }
        drop(permits);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all writer-capable CLI accounts are busy".into())
        }))
    }

    fn rank_cli_writer_accounts<'a>(
        &'a self,
        profile_key: &str,
        now_ms: u64,
        snapshot: &RoutingLedgerSnapshot,
    ) -> Vec<(&'a CliAccountConfig, Option<RouteMeta>)> {
        let mut demoted_by_id: BTreeMap<String, bool> = BTreeMap::new();
        let mut ordered_accounts = if self.scheduling_mode == PoolSchedulingMode::OnlineFeedback {
            self.rank_cli_writer_online(profile_key, now_ms, snapshot, &mut demoted_by_id)
        } else {
            self.rank_cli_writer_legacy(now_ms, snapshot)
        };
        ordered_accounts.sort_by_key(|(acc, _)| {
            let slot_id = format!("cli:{}", acc.account);
            (
                demoted_by_id.get(&slot_id).copied().unwrap_or(false),
                self.cli_load_key(acc),
            )
        });
        ordered_accounts
    }

    fn rank_cli_writer_online<'a>(
        &'a self,
        profile_key: &str,
        now_ms: u64,
        snapshot: &RoutingLedgerSnapshot,
        demoted_by_id: &mut BTreeMap<String, bool>,
    ) -> Vec<(&'a CliAccountConfig, Option<RouteMeta>)> {
        let mut cli_by_id: BTreeMap<String, &'a CliAccountConfig> = BTreeMap::new();
        let mut online_cands: Vec<OnlineSlotCandidate> = Vec::new();
        for acc in &self.config.cli_accounts {
            if acc.isolation.eq_ignore_ascii_case("readonly") {
                continue;
            }
            let slot_id = format!("cli:{}", acc.account);
            cli_by_id.insert(slot_id.clone(), acc);
            let eligible =
                self.cli_account_eligible(acc, &snapshot.health, &snapshot.probes_snapshot, now_ms);
            let profile = build_slot_profile_from_split(
                &slot_id,
                Some(profile_key),
                OnlineCostTier::FreePool,
                acc.rank,
                &map_observations(snapshot.scoped_obs.get(&slot_id)),
                &map_observations(snapshot.global_obs.get(&slot_id)),
                &to_health_snapshot(snapshot.health.get(&slot_id)),
                now_ms,
                &self.effective_online_policy(),
            )
            .with_max_output_tokens(acc.max_output_tokens);
            online_cands.push(OnlineSlotCandidate {
                profile,
                eligible_now: eligible,
                skip_reason: (!eligible).then(|| "ineligible".to_string()),
            });
        }
        for c in &online_cands {
            demoted_by_id.insert(c.profile.slot_id.clone(), c.profile.capability_demoted);
        }
        let decision = rank_online_slots(
            &online_cands,
            OnlineCostTier::FreePool,
            to_online_tier(self.config.policy.max_cost_tier),
            snapshot.budget_ctx.as_ref(),
            snapshot.total_dispatches,
            &self.effective_online_policy(),
        );
        decision
            .ranked
            .iter()
            .filter_map(|r| {
                cli_by_id.get(&r.slot_id).map(|acc| {
                    (
                        *acc,
                        Some((
                            r.reason.clone(),
                            decision.snapshot_sha256.clone(),
                            decision.compact_event_tag.clone(),
                        )),
                    )
                })
            })
            .collect()
    }

    fn rank_cli_writer_legacy<'a>(
        &'a self,
        now_ms: u64,
        snapshot: &RoutingLedgerSnapshot,
    ) -> Vec<(&'a CliAccountConfig, Option<RouteMeta>)> {
        let mut candidates: Vec<(u8, i32, i64, &'a CliAccountConfig)> = Vec::new();
        for acc in &self.config.cli_accounts {
            if acc.isolation.eq_ignore_ascii_case("readonly") {
                continue;
            }
            if !self.cli_account_eligible(acc, &snapshot.health, &snapshot.probes_snapshot, now_ms)
            {
                continue;
            }
            let probe = snapshot.probes_snapshot.get(&acc.account);
            let conserve_rank =
                probe.is_some_and(|p| p.budget_state == CliBudgetState::Conserve) as u8;
            let rem_score = probe
                .and_then(|p| p.min_remaining)
                .map(|v| -(v * 1000.0) as i64)
                .unwrap_or(0);
            candidates.push((conserve_rank, acc.rank, rem_score, acc));
        }
        candidates
            .sort_by(|a, b| (a.0, a.1, a.2, &a.3.account).cmp(&(b.0, b.1, b.2, &b.3.account)));
        candidates.into_iter().map(|x| (x.3, None)).collect()
    }

    fn try_writer_cli_account(
        &self,
        idx: usize,
        acc: &CliAccountConfig,
        route_owned: Option<RouteMeta>,
        ctx: &WriterDispatchCtx<'_>,
    ) -> Result<WriterAttemptOutcome, PoolError> {
        let _slot_notify = SlotNotifyGuard(self);
        let guards = &self.cli_guards[&acc.account];
        let Ok(slot_permit) = guards.limiter.try_acquire() else {
            return Ok(WriterAttemptOutcome::Busy);
        };
        let Ok(is_probe) = guards.breaker.before_call() else {
            drop(slot_permit);
            return Ok(WriterAttemptOutcome::Busy);
        };
        let total_queue_wait_ms = ctx
            .queue_wait_ms
            .saturating_add(ctx.queue_t0.elapsed().as_millis() as u64);
        let probe = ctx.probes_snapshot.get(&acc.account);
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let model = pick_effective_cli_model(
            ctx.model_override.unwrap_or(&acc.model),
            live_models,
            budget_state,
            true,
        );
        let attempt_id = if idx == 0 {
            ctx.request_id.to_string()
        } else {
            format!("{}-cli-{}", ctx.request_id, acc.account)
        };
        let slot_id = format!("cli:{}", acc.account);
        let secret_policy = self.config.policy.outbound_secret_policy;
        let scan = axon_security::l0_redact::scan_outbound_text(ctx.prompt, secret_policy);
        let redaction_hits = scan.hits as u32;
        let redaction_cats: Vec<String> = scan.categories.iter().map(|c| c.to_string()).collect();
        let redaction_cats_csv = (!redaction_cats.is_empty()).then(|| redaction_cats.join(","));
        if redaction_hits > 0
            && secret_policy == axon_security::l0_redact::OutboundSecretPolicy::Block
        {
            self.record_cli_writer_l0_blocked(
                &BlockedL0Meta {
                    attempt_id: &attempt_id,
                    slot_id: &slot_id,
                    model: &model,
                    redaction_hits,
                    redaction_cats_csv: redaction_cats_csv.as_deref(),
                    route_owned: route_owned.as_ref(),
                    total_queue_wait_ms,
                },
                ctx,
            );
            drop(slot_permit);
            return Ok(WriterAttemptOutcome::TerminalErr(
                PoolError::L0SecretBlocked {
                    hit_count: scan.hits,
                    categories: redaction_cats,
                },
            ));
        }
        let effective_prompt = scan.redacted_text.as_deref().unwrap_or(ctx.prompt);
        let kernel_attempt = if let Some(spec) = ctx.budget {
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
        let state = WriterAttemptState {
            acc,
            guards,
            is_probe,
            attempt_id,
            slot_id,
            start_ms: wall_now_ms(),
            kernel_attempt,
            redaction_hits,
            redaction_cats_csv,
            route_owned,
        };
        self.record_cli_writer_start(&state, &model, ctx)?;

        let llm_t0 = Instant::now();
        let call = self.cli_driver.run_writer(
            &acc.account,
            &model,
            ctx.worktree_path,
            effective_prompt,
            ctx.timeout_ms.unwrap_or(270_000),
            ctx.cancel,
        );
        let timings = StageTimings {
            queue_wait_ms: total_queue_wait_ms,
            worktree_ms: ctx.worktree_ms,
            llm_wait_ms: llm_t0.elapsed().as_millis() as u64,
            ..StageTimings::default()
        };
        let outcome = self.handle_cli_writer_outcome(call, &state, ctx, timings, wall_now_ms())?;
        drop(slot_permit);
        Ok(outcome)
    }

    fn record_cli_writer_l0_blocked(&self, meta: &BlockedL0Meta<'_>, ctx: &WriterDispatchCtx<'_>) {
        let now_block = wall_now_ms();
        let route_reason_opt = meta.route_owned.map(|m| m.0.as_str());
        let route_snap_opt = meta.route_owned.map(|m| m.1.as_str());
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut start = DispatchStart::minimal(
            meta.attempt_id,
            "cli_account",
            meta.slot_id,
            "gemini",
            meta.model,
            CostTier::FreePool.as_str(),
            now_block,
        );
        start.logical_task_id = ctx.effective_ltask;
        start.redaction_hits = meta.redaction_hits;
        start.redaction_categories = meta.redaction_cats_csv;
        start.routing_reason = route_reason_opt;
        start.routing_snapshot_sha256 = route_snap_opt;
        start.task_profile_key = Some(ctx.profile_key);
        let _ = ledger.record_start(&start);

        let mut fin = DispatchFinish::minimal(meta.attempt_id, "blocked_l0", 0, now_block);
        fin.error_code = Some("l0_secret_blocked");
        fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
        fin.failure_reason = Some("l0_rejected");
        fin.timings.queue_wait_ms = meta.total_queue_wait_ms;
        fin.timings.worktree_ms = ctx.worktree_ms;
        fin.redaction_hits = Some(meta.redaction_hits);
        fin.redaction_categories = meta.redaction_cats_csv;
        fin.routing_reason = route_reason_opt;
        fin.routing_snapshot_sha256 = route_snap_opt;
        let _ = ledger.record_finish(&fin);
    }

    fn record_cli_writer_start(
        &self,
        state: &WriterAttemptState<'_>,
        model: &str,
        ctx: &WriterDispatchCtx<'_>,
    ) -> Result<(), PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut start = DispatchStart::minimal(
            &state.attempt_id,
            "cli_account",
            &state.slot_id,
            "gemini",
            model,
            CostTier::FreePool.as_str(),
            state.start_ms,
        );
        if let Some(ref ka) = state.kernel_attempt {
            start.run_id = Some(&ka.run_id);
            start.logical_task_id = Some(&ka.logical_task_id);
            start.task_id = Some(&ka.task_id);
            start.attempt_id = Some(&ka.attempt_id);
            start.reservation_id = Some(&ka.reservation_id);
        } else {
            start.logical_task_id = ctx.effective_ltask;
        }
        start.redaction_hits = state.redaction_hits;
        start.redaction_categories = state.redaction_cats_csv.as_deref();
        start.routing_reason = state.route_reason();
        start.routing_snapshot_sha256 = state.route_snap();
        start.task_profile_key = Some(ctx.profile_key);
        ledger.record_start(&start)
    }

    fn handle_cli_writer_outcome(
        &self,
        call: Result<CliDriverRunResult, PoolError>,
        state: &WriterAttemptState<'_>,
        ctx: &WriterDispatchCtx<'_>,
        timings: StageTimings,
        finish_ms: u64,
    ) -> Result<WriterAttemptOutcome, PoolError> {
        match call {
            Ok(res) if res.ok && !res.text.trim().is_empty() => {
                self.complete_cli_writer_success(res, state, ctx, timings, finish_ms)
            }
            Ok(res) if res.ok => Ok(self.handle_cli_writer_empty(res, state, timings, finish_ms)),
            Ok(res) => Ok(self.handle_cli_writer_driver_error(res, state, timings, finish_ms)),
            Err(err) => Ok(self.handle_cli_writer_call_error(err, state, timings, finish_ms)),
        }
    }

    fn complete_cli_writer_success(
        &self,
        res: CliDriverRunResult,
        state: &WriterAttemptState<'_>,
        ctx: &WriterDispatchCtx<'_>,
        timings: StageTimings,
        finish_ms: u64,
    ) -> Result<WriterAttemptOutcome, PoolError> {
        state.guards.breaker.record_success();
        self.update_cli_probe_after_run(&state.acc.account, &res);
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut fin =
            DispatchFinish::minimal(&state.attempt_id, "completed", res.elapsed_ms, finish_ms);
        fin.timings = timings;
        fin.routing_reason = state.route_reason();
        fin.routing_snapshot_sha256 = state.route_snap();
        ledger.record_finish(&fin)?;
        if let Some(ref ka) = state.kernel_attempt {
            let route_event_tag = state.route_event_tag();
            let summary = if route_event_tag.is_empty() {
                "cli writer dispatch completed".to_string()
            } else {
                format!("cli writer dispatch completed {route_event_tag}")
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
        ledger.record_slot_ok(&state.slot_id, finish_ms)?;
        drop(ledger);
        Ok(WriterAttemptOutcome::Completed(Box::new(DispatchReceipt {
            request_id: state.attempt_id.clone(),
            slot_id: state.slot_id.clone(),
            family: "gemini".into(),
            model: res.model,
            cost_tier: CostTier::FreePool,
            text: res.text,
            finish_reason: "stop".into(),
            usage: UsageReport::unknown("CLI subscription quota; token billing unknown"),
            latency_ms: res.elapsed_ms,
            run_id: state.kernel_attempt.as_ref().map(|ka| ka.run_id.clone()),
            logical_task_id: state
                .kernel_attempt
                .as_ref()
                .map(|ka| ka.logical_task_id.clone())
                .or_else(|| ctx.effective_ltask.map(str::to_string)),
            attempt_id: state
                .kernel_attempt
                .as_ref()
                .map(|ka| ka.attempt_id.clone()),
            reservation_id: state
                .kernel_attempt
                .as_ref()
                .map(|ka| ka.reservation_id.clone()),
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: state.redaction_hits,
            redaction_categories: state.redaction_cats_csv.clone(),
            routing_reason: state.route_reason().map(str::to_string),
            routing_snapshot_sha256: state.route_snap().map(str::to_string),
            timings,
            writer_turns: None,
            verify_passed: None,
        })))
    }

    fn handle_cli_writer_empty(
        &self,
        res: CliDriverRunResult,
        state: &WriterAttemptState<'_>,
        timings: StageTimings,
        finish_ms: u64,
    ) -> WriterAttemptOutcome {
        self.record_cli_failure(
            &state.slot_id,
            &state.acc.account,
            &state.attempt_id,
            state.guards,
            state.is_probe,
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
        self.finalize_writer_kernel_failure(state, "empty receipt from cli writer slot", finish_ms);
        let err = PoolError::EmptyOutput {
            slot_id: state.slot_id.clone(),
        };
        if res.submitted {
            WriterAttemptOutcome::TerminalErr(err)
        } else {
            WriterAttemptOutcome::RetryableErr(err)
        }
    }

    fn handle_cli_writer_driver_error(
        &self,
        res: CliDriverRunResult,
        state: &WriterAttemptState<'_>,
        timings: StageTimings,
        finish_ms: u64,
    ) -> WriterAttemptOutcome {
        let err_code = res.error.clone().unwrap_or_else(|| "CLI_ERROR".into());
        let is_human = is_blocked_human_error(&err_code);
        self.record_cli_failure(
            &state.slot_id,
            &state.acc.account,
            &state.attempt_id,
            state.guards,
            state.is_probe,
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
        self.finalize_writer_kernel_failure(
            state,
            &format!("cli writer error: {err_code}"),
            finish_ms,
        );
        if is_human {
            self.mark_probe_blocked_human(&state.acc.account, &err_code);
        }
        let err = PoolError::CliDriver(format!("{}: {err_code}", state.acc.account));
        // Never resubmit a writer turn on a second account if the turn was already submitted.
        if res.submitted {
            WriterAttemptOutcome::TerminalErr(err)
        } else {
            WriterAttemptOutcome::RetryableErr(err)
        }
    }

    fn handle_cli_writer_call_error(
        &self,
        err: PoolError,
        state: &WriterAttemptState<'_>,
        timings: StageTimings,
        finish_ms: u64,
    ) -> WriterAttemptOutcome {
        if matches!(err, PoolError::InvalidRequest(_)) {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let mut fin = DispatchFinish::minimal(
                &state.attempt_id,
                "failed",
                finish_ms.saturating_sub(state.start_ms),
                finish_ms,
            );
            fin.error_code = Some("invalid_request");
            fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
            fin.failure_reason = Some("l0_rejected");
            fin.cost_known = true;
            fin.cost_unit = Some("pool_logical_units");
            fin.cost_amount = Some(0);
            fin.timings = timings;
            fin.routing_reason = state.route_reason();
            fin.routing_snapshot_sha256 = state.route_snap();
            let _ = ledger.record_finish(&fin);
            if let Some(ref ka) = state.kernel_attempt {
                let route_event_tag = state.route_event_tag();
                let summary = if route_event_tag.is_empty() {
                    "cli_invalid_request".to_string()
                } else {
                    format!("cli_invalid_request {route_event_tag}")
                };
                let _ = release_kernel_attempt(&mut ledger, ka, &summary, finish_ms);
            }
            return WriterAttemptOutcome::TerminalErr(err);
        }
        let (status_label, err_code, _, fc, fr) = classify_error(&err);
        self.record_cli_failure(
            &state.slot_id,
            &state.acc.account,
            &state.attempt_id,
            state.guards,
            state.is_probe,
            status_label,
            &err_code,
            false,
            finish_ms.saturating_sub(state.start_ms),
            finish_ms,
            false,
            Some(fc),
            Some(fr),
            timings,
        );
        self.finalize_writer_kernel_failure(
            state,
            &format!("cli writer failed: {err_code}"),
            finish_ms,
        );
        if matches!(err, PoolError::Cancelled | PoolError::Timeout) {
            WriterAttemptOutcome::TerminalErr(err)
        } else {
            WriterAttemptOutcome::RetryableErr(err)
        }
    }

    fn finalize_writer_kernel_failure(
        &self,
        state: &WriterAttemptState<'_>,
        base_summary: &str,
        finish_ms: u64,
    ) {
        if let Some(ref ka) = state.kernel_attempt {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let route_event_tag = state.route_event_tag();
            let summary = if route_event_tag.is_empty() {
                base_summary.to_string()
            } else {
                format!("{base_summary} {route_event_tag}")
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
    }
}
