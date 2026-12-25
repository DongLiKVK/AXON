use super::*;

impl PoolScheduler {
    /// Compute the deterministic online routing decision snapshot for OpenAI endpoints (read-only).
    pub fn evaluate_online_openai_routing(
        &self,
        req: &DispatchRequest,
        now_ms: u64,
    ) -> OnlineRoutingDecision {
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let (health, scoped_obs, global_obs, total_dispatches, budget_ctx) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health().unwrap_or_default();
            let (scoped, global) = ledger
                .load_scoped_slot_observations(&profile_key, self.online_policy.window_size, None)
                .unwrap_or_default();
            let total = ledger
                .summary_counts()
                .map(|s| s.total_dispatches)
                .unwrap_or(0);
            let bctx = req.budget.as_ref().map(|spec| {
                let mut avail = spec.initial_budget;
                let mut unk = 0u64;
                if let Ok(rows) = ledger.store().query_budget_rows(&spec.run_id)
                    && let Some(row) = rows.iter().find(|r| r.unit == spec.budget_unit)
                {
                    avail = row.available;
                    unk = row.unknown_pending_count;
                }
                OnlineBudgetContext {
                    available_budget: avail,
                    unknown_pending_count: unk,
                    estimated_reserve: spec.reserve_amount,
                }
            });
            (health, scoped, global, total, bctx)
        };
        let mut cands = Vec::with_capacity(self.config.endpoints.len());
        for ep in &self.config.endpoints {
            let skip = self.skip_reason_for(ep, ceiling, req, &health, now_ms);
            let scoped_samples = map_observations(scoped_obs.get(&ep.id));
            let global_samples = map_observations(global_obs.get(&ep.id));
            let hs = to_health_snapshot(health.get(&ep.id));
            let profile = build_slot_profile_from_split(
                &ep.id,
                Some(&profile_key),
                to_online_tier(ep.cost_tier),
                ep.rank,
                &scoped_samples,
                &global_samples,
                &hs,
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(ep.max_output_tokens);
            cands.push(OnlineSlotCandidate {
                profile,
                eligible_now: skip.is_none(),
                skip_reason: skip,
            });
        }
        rank_online_slots(
            &cands,
            to_online_tier(req.max_cost_tier),
            to_online_tier(self.config.policy.max_cost_tier),
            budget_ctx.as_ref(),
            total_dispatches,
            &self.online_policy,
        )
    }

    /// Build a bounded, same-tier, budget-gated Best-of-N execution plan without dispatching.
    pub fn plan_best_of_n(
        &self,
        req: &DispatchRequest,
        now_ms: u64,
    ) -> Result<(BestOfNPlan, OnlineRoutingDecision), PoolError> {
        if req.best_of_n == 0 || req.best_of_n > HARD_MAX_BEST_OF_N {
            return Err(PoolError::InvalidRequest(format!(
                "best_of_n={} out of bounds (must be in 1..={HARD_MAX_BEST_OF_N})",
                req.best_of_n
            )));
        }
        let capped_n = req.best_of_n.min(self.config.policy.max_best_of_n);
        let decision = self.evaluate_online_openai_routing(req, now_ms);
        if decision.ranked.is_empty() {
            let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy endpoint within max_cost_tier={}",
                ceiling.as_str()
            )));
        }
        let top_tier = decision.ranked[0].cost_tier;
        let same_tier: Vec<String> = decision
            .ranked
            .iter()
            .filter(|r| r.cost_tier == top_tier)
            .map(|r| r.slot_id.clone())
            .collect();
        let cost_tier = Some(from_online_tier(top_tier));
        if capped_n == 1 {
            let degraded = req.best_of_n > 1;
            let reason = if degraded {
                "best_of_n_capped_by_policy"
            } else {
                "single_dispatch"
            };
            return Ok((
                BestOfNPlan {
                    requested_n: req.best_of_n,
                    effective_n: 1,
                    degraded_to_single: degraded,
                    reason: reason.to_string(),
                    selected_slots: vec![same_tier[0].clone()],
                    cost_tier,
                },
                decision,
            ));
        }
        if same_tier.len() < 2 {
            return Ok((
                BestOfNPlan {
                    requested_n: req.best_of_n,
                    effective_n: 1,
                    degraded_to_single: true,
                    reason: "best_of_n_degraded_insufficient_slots".to_string(),
                    selected_slots: vec![same_tier[0].clone()],
                    cost_tier,
                },
                decision,
            ));
        }
        let (effective_n, degraded_to_single, reason) = if let Some(spec) = &req.budget {
            let (available, unknown_pending) = {
                let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                let mut avail = spec.initial_budget;
                let mut unk = 0u64;
                if let Ok(rows) = ledger.store().query_budget_rows(&spec.run_id)
                    && let Some(row) = rows.iter().find(|r| r.unit == spec.budget_unit)
                {
                    avail = row.available;
                    unk = row.unknown_pending_count;
                }
                (avail, unk)
            };
            if available < spec.reserve_amount {
                return Err(PoolError::NoEligibleEndpoint(
                    "insufficient budget for even single reservation".into(),
                ));
            }
            if unknown_pending > 0 {
                (1, true, "best_of_n_degraded_unknown_pending")
            } else {
                let affordable_n = (available / spec.reserve_amount.max(1)) as usize;
                let target_n = capped_n.min(same_tier.len());
                if affordable_n < target_n {
                    if affordable_n >= 2 {
                        (affordable_n, false, "best_of_n_reduced_budget")
                    } else {
                        (1, true, "best_of_n_degraded_insufficient_budget")
                    }
                } else {
                    (target_n, false, "best_of_n_active")
                }
            }
        } else {
            (1, true, "best_of_n_degraded_missing_budget")
        };
        Ok((
            BestOfNPlan {
                requested_n: req.best_of_n,
                effective_n,
                degraded_to_single,
                reason: reason.to_string(),
                selected_slots: same_tier.into_iter().take(effective_n).collect(),
                cost_tier,
            },
            decision,
        ))
    }

    /// Execute a bounded, same-tier Best-of-N race across OpenAI endpoints with early loser
    /// cancellation, optional isolated worktrees, persisted verification outcomes, and full cost
    /// accounting (including cancelled/discarded attempts).
    pub fn dispatch_best_of_n<V>(
        &self,
        req: &DispatchRequest,
        repo_root: Option<&Path>,
        worktree_base_dir: Option<&Path>,
        owned_files: &[String],
        cancel: &AtomicBool,
        verifier: V,
    ) -> Result<BestOfNResult, PoolError>
    where
        V: Fn(&DispatchReceipt, Option<&Path>) -> BestOfNCandidateOutcome + Sync,
    {
        let now_ms = wall_now_ms();
        let (mut plan, decision) = self.plan_best_of_n(req, now_ms)?;
        let logical_task_id = req
            .effective_logical_task_id()
            .map(str::to_string)
            .unwrap_or_else(|| format!("ltask_{}", req.request_id));

        let mut permits = Vec::with_capacity(plan.effective_n);
        for _ in 0..plan.effective_n {
            match self.global_limiter.try_acquire() {
                Ok(p) => permits.push(p),
                Err(_) => break,
            }
        }
        if permits.is_empty() {
            return Err(PoolError::NoEligibleEndpoint(
                "global concurrency limit reached".into(),
            ));
        }
        if permits.len() < plan.effective_n {
            plan.effective_n = permits.len();
            plan.selected_slots.truncate(plan.effective_n);
            if plan.effective_n == 1 {
                plan.degraded_to_single = true;
            }
            plan.reason = "best_of_n_reduced_concurrency".to_string();
        }

        let group_cancel = AtomicBool::new(cancel.load(Ordering::Acquire));
        let winner_claimed = AtomicBool::new(false);
        let use_multi_suffix = plan.effective_n >= 2;

        type BestOfNThreadOutcome = (
            BestOfNAttemptSummary,
            Option<(DispatchReceipt, Option<PathBuf>)>,
        );
        let outcomes: Vec<BestOfNThreadOutcome> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(plan.effective_n);
            for (k, slot_id) in plan.selected_slots.iter().enumerate() {
                let mut cand_req = req.clone();
                cand_req.logical_task_id = Some(logical_task_id.clone());
                if use_multi_suffix {
                    cand_req.request_id = format!("{}_bon{}", req.request_id, k + 1);
                    if let Some(ref mut spec) = cand_req.budget {
                        spec.task_id = format!("{}_bon{}", spec.task_id, k + 1);
                        spec.logical_task_id = logical_task_id.clone();
                    }
                } else if let Some(ref mut spec) = cand_req.budget {
                    spec.logical_task_id = logical_task_id.clone();
                }
                let ep_opt = self.config.endpoints.iter().find(|e| e.id == *slot_id);
                let route_owned = decision
                    .ranked
                    .iter()
                    .find(|r| r.slot_id == *slot_id)
                    .map(|r| {
                        (
                            r.reason.clone(),
                            decision.snapshot_sha256.clone(),
                            decision.compact_event_tag.clone(),
                        )
                    });
                let logical_task_ref = &logical_task_id;
                let group_cancel_ref = &group_cancel;
                let winner_claimed_ref = &winner_claimed;
                let verifier_ref = &verifier;
                handles.push(scope.spawn(move || {
                    let Some(ep) = ep_opt else {
                        return (
                            BestOfNAttemptSummary {
                                request_id: cand_req.request_id,
                                slot_id: slot_id.clone(),
                                won: false,
                                cancelled: false,
                                generation_ok: false,
                                verification_outcome: VerificationOutcome::Unverified,
                                error: Some("slot_not_found".into()),
                                worktree_retained: false,
                            },
                            None,
                        );
                    };
                    let mut wt = if let (Some(repo), Some(wt_base)) = (repo_root, worktree_base_dir)
                        && !owned_files.is_empty()
                    {
                        match crate::worktree::IsolatedWorktree::create_for_attempt(
                            repo,
                            wt_base,
                            owned_files,
                            logical_task_ref,
                            &cand_req.request_id,
                            cand_req.budget.as_ref().map(|b| b.run_id.as_str()),
                            None,
                            Some(&ep.id),
                            wall_now_ms(),
                        ) {
                            Ok(w) => {
                                if let Err(e) = w.assert_clean_fresh() {
                                    w.cleanup();
                                    return (
                                        BestOfNAttemptSummary {
                                            request_id: cand_req.request_id,
                                            slot_id: ep.id.clone(),
                                            won: false,
                                            cancelled: false,
                                            generation_ok: false,
                                            verification_outcome: VerificationOutcome::Unverified,
                                            error: Some(e.to_string()),
                                            worktree_retained: false,
                                        },
                                        None,
                                    );
                                }
                                let mut w = w;
                                let _ = w.mark_dispatched(Some(&ep.id));
                                Some(w)
                            }
                            Err(e) => {
                                return (
                                    BestOfNAttemptSummary {
                                        request_id: cand_req.request_id,
                                        slot_id: ep.id.clone(),
                                        won: false,
                                        cancelled: false,
                                        generation_ok: false,
                                        verification_outcome: VerificationOutcome::Unverified,
                                        error: Some(e.to_string()),
                                        worktree_retained: false,
                                    },
                                    None,
                                );
                            }
                        }
                    } else {
                        None
                    };

                    let route_meta = route_owned
                        .as_ref()
                        .map(|(r, s, t)| (r.as_str(), s.as_str(), t.as_str()));
                    let call = self.try_openai_slot_with_route(
                        ep,
                        &cand_req,
                        0,
                        now_ms,
                        0,
                        group_cancel_ref,
                        route_meta,
                        None,
                    );
                    match call {
                        Ok(Some(receipt)) => {
                            if group_cancel_ref.load(Ordering::Acquire) {
                                if let Some(w) = wt.take() {
                                    w.cleanup();
                                }
                                return (
                                    BestOfNAttemptSummary {
                                        request_id: receipt.request_id,
                                        slot_id: ep.id.clone(),
                                        won: false,
                                        cancelled: true,
                                        generation_ok: true,
                                        verification_outcome: VerificationOutcome::Unverified,
                                        error: Some("cancelled_after_winner".into()),
                                        worktree_retained: false,
                                    },
                                    None,
                                );
                            }
                            let wt_path = wt.as_ref().map(|w| w.worktree_path());
                            let v_out = verifier_ref(&receipt, wt_path);
                            let _ = self.record_verification(
                                &receipt.request_id,
                                &StoredDispatchVerification {
                                    outcome: v_out.outcome,
                                    failure_signature: v_out.failure_signature.as_deref(),
                                    tests_run: v_out.tests_run,
                                    baseline_tests_run: v_out.baseline_tests_run,
                                    verify_ms: v_out.verify_ms,
                                },
                            );
                            if v_out.outcome == VerificationOutcome::VerifiedOk {
                                if winner_claimed_ref
                                    .compare_exchange(
                                        false,
                                        true,
                                        Ordering::AcqRel,
                                        Ordering::Acquire,
                                    )
                                    .is_ok()
                                {
                                    group_cancel_ref.store(true, Ordering::Release);
                                    let (retained, winner_wt_path) = match wt.take() {
                                        Some(mut w) => {
                                            let ok = w.mark_retained_completed().is_ok();
                                            let p = w.worktree_path().to_path_buf();
                                            (ok, Some(p))
                                        }
                                        None => (false, None),
                                    };
                                    (
                                        BestOfNAttemptSummary {
                                            request_id: receipt.request_id.clone(),
                                            slot_id: ep.id.clone(),
                                            won: true,
                                            cancelled: false,
                                            generation_ok: true,
                                            verification_outcome: v_out.outcome,
                                            error: None,
                                            worktree_retained: retained,
                                        },
                                        Some((receipt, winner_wt_path)),
                                    )
                                } else {
                                    if let Some(w) = wt.take() {
                                        w.cleanup();
                                    }
                                    (
                                        BestOfNAttemptSummary {
                                            request_id: receipt.request_id,
                                            slot_id: ep.id.clone(),
                                            won: false,
                                            cancelled: true,
                                            generation_ok: true,
                                            verification_outcome: v_out.outcome,
                                            error: Some("lost_race_after_verify".into()),
                                            worktree_retained: false,
                                        },
                                        None,
                                    )
                                }
                            } else {
                                if let Some(w) = wt.take() {
                                    w.cleanup();
                                }
                                (
                                    BestOfNAttemptSummary {
                                        request_id: receipt.request_id,
                                        slot_id: ep.id.clone(),
                                        won: false,
                                        cancelled: false,
                                        generation_ok: true,
                                        verification_outcome: v_out.outcome,
                                        error: v_out.failure_signature,
                                        worktree_retained: false,
                                    },
                                    None,
                                )
                            }
                        }
                        Ok(None) => {
                            if let Some(w) = wt.take() {
                                w.cleanup();
                            }
                            (
                                BestOfNAttemptSummary {
                                    request_id: cand_req.request_id,
                                    slot_id: ep.id.clone(),
                                    won: false,
                                    cancelled: false,
                                    generation_ok: false,
                                    verification_outcome: VerificationOutcome::Unverified,
                                    error: Some("slot_busy_or_circuit_open".into()),
                                    worktree_retained: false,
                                },
                                None,
                            )
                        }
                        Err(err) => {
                            if let Some(w) = wt.take() {
                                w.cleanup();
                            }
                            let is_cancelled = matches!(err, PoolError::Cancelled);
                            (
                                BestOfNAttemptSummary {
                                    request_id: cand_req.request_id,
                                    slot_id: ep.id.clone(),
                                    won: false,
                                    cancelled: is_cancelled,
                                    generation_ok: false,
                                    verification_outcome: VerificationOutcome::Unverified,
                                    error: Some(err.to_string()),
                                    worktree_retained: false,
                                },
                                None,
                            )
                        }
                    }
                }));
            }
            handles
                .into_iter()
                .map(|h| match h.join() {
                    Ok(res) => res,
                    Err(_) => (
                        BestOfNAttemptSummary {
                            request_id: String::new(),
                            slot_id: String::new(),
                            won: false,
                            cancelled: false,
                            generation_ok: false,
                            verification_outcome: VerificationOutcome::Unverified,
                            error: Some("candidate_thread_panicked".into()),
                            worktree_retained: false,
                        },
                        None,
                    ),
                })
                .collect()
        });
        drop(permits);

        let mut attempts = Vec::with_capacity(outcomes.len());
        let mut winner_receipt = None;
        let mut winner_worktree_path = None;
        for (summary, maybe_win) in outcomes {
            if let Some((rec, wt_path)) = maybe_win {
                winner_receipt = Some(rec);
                winner_worktree_path = wt_path;
            }
            attempts.push(summary);
        }
        let delivery_cost = self.summarize_logical_task_cost(&logical_task_id)?;
        Ok(BestOfNResult {
            plan,
            logical_task_id,
            winner_receipt,
            winner_worktree_path,
            attempts,
            delivery_cost,
        })
    }

    /// Return eligible enabled OpenAI endpoints under the strict cost ceiling.
    /// In `OnlineFeedback` mode, uses capability-only profiles, exploration protection, and
    /// budget-gated escalation; in `LegacyStatic` mode, orders by `(cost_tier, rank, id)`.
    pub fn select_candidates(&self, req: &DispatchRequest, now_ms: u64) -> Vec<&EndpointConfig> {
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let health = self
            .ledger
            .lock()
            .ok()
            .and_then(|l| l.load_slot_health().ok())
            .unwrap_or_default();
        if self.scheduling_mode == PoolSchedulingMode::OnlineFeedback {
            let decision = self.evaluate_online_openai_routing(req, now_ms);
            let mut out = Vec::with_capacity(decision.ranked.len());
            for item in &decision.ranked {
                if let Some(ep) = self.config.endpoints.iter().find(|e| e.id == item.slot_id) {
                    out.push(ep);
                }
            }
            return out;
        }
        let mut out: Vec<&EndpointConfig> = self
            .config
            .endpoints
            .iter()
            .filter(|ep| {
                self.skip_reason_for(ep, ceiling, req, &health, now_ms)
                    .is_none()
            })
            .collect();
        out.sort_by(|a, b| {
            a.cost_tier
                .cmp(&b.cost_tier)
                .then_with(|| a.rank.cmp(&b.rank))
                .then_with(|| a.id.cmp(&b.id))
        });
        out
    }

    /// Return `(free_readonly_idle, free_writer_idle)` for `axon_status` under `free_pool`.
    pub fn free_lane_counts(
        &self,
        now_ms: u64,
        allow_writer: bool,
    ) -> Result<(u64, u64), PoolError> {
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused {
            return Ok((0, 0));
        }
        let eff_global = hg.effective_global_concurrency;
        let eff_writer = hg.effective_writer_concurrency;
        let eff_cli = hg.effective_cli_concurrency;

        let global_free = eff_global.saturating_sub(self.global_limiter.in_flight());
        if global_free == 0 {
            return Ok((0, 0));
        }
        let writer_free = eff_writer.saturating_sub(self.writer_limiter.in_flight());

        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()?;
        let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let dummy = DispatchRequest::simple("", CostTier::FreePool);
        let ceiling = CostTier::FreePool.min(self.config.policy.max_cost_tier);

        let mut openai_free = 0usize;
        let mut http_write_free = 0usize;
        for ep in &self.config.endpoints {
            if self
                .skip_reason_for(ep, ceiling, &dummy, &health, now_ms)
                .is_some()
            {
                continue;
            }
            let g = &self.guards[&ep.id];
            let avail = ep.max_concurrency.saturating_sub(g.limiter.in_flight());
            openai_free = openai_free.saturating_add(avail);
            if allow_writer && ep.supports_tools {
                http_write_free = http_write_free.saturating_add(avail);
            }
        }

        let cli_global_free = eff_cli.saturating_sub(self.cli_global_limiter.in_flight());
        let mut cli_read_free = 0usize;
        let mut cli_write_free = 0usize;
        if cli_global_free > 0 && self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                if !self.cli_account_eligible(acc, &health, &cache.probes, now_ms) {
                    continue;
                }
                let g = &self.cli_guards[&acc.account];
                let avail = acc.max_concurrency.saturating_sub(g.limiter.in_flight());
                if avail > 0 {
                    cli_read_free = cli_read_free.saturating_add(avail);
                    if allow_writer && !acc.isolation.eq_ignore_ascii_case("readonly") {
                        cli_write_free = cli_write_free.saturating_add(avail);
                    }
                }
            }
        }
        let cli_read_capped = cli_read_free.min(cli_global_free);
        let cli_write_capped = cli_write_free.min(cli_global_free);

        let total_read = openai_free.saturating_add(cli_read_capped).min(global_free);
        let total_write = http_write_free
            .saturating_add(cli_write_capped)
            .min(writer_free)
            .min(global_free);
        Ok((total_read as u64, total_write as u64))
    }

    /// Return idle `free_pool` writer slots excluding `capability_demoted` HTTP endpoints.
    pub fn healthy_free_writer_idle(
        &self,
        now_ms: u64,
        allow_writer: bool,
    ) -> Result<u64, PoolError> {
        if !allow_writer {
            return Ok(0);
        }
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused {
            return Ok(0);
        }
        let global_free = hg
            .effective_global_concurrency
            .saturating_sub(self.global_limiter.in_flight());
        let writer_free = hg
            .effective_writer_concurrency
            .saturating_sub(self.writer_limiter.in_flight());
        if global_free == 0 || writer_free == 0 {
            return Ok(0);
        }

        let (health, observations) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health()?;
            let obs = ledger
                .load_slot_observations(self.online_policy.window_size, None)
                .unwrap_or_default();
            (health, obs)
        };
        let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let dummy = DispatchRequest::simple("", CostTier::FreePool);
        let ceiling = CostTier::FreePool.min(self.config.policy.max_cost_tier);

        let mut http_write_free = 0usize;
        for ep in &self.config.endpoints {
            if !ep.supports_tools
                || self
                    .skip_reason_for(ep, ceiling, &dummy, &health, now_ms)
                    .is_some()
            {
                continue;
            }
            let samples = map_observations(observations.get(&ep.id));
            let hs = to_health_snapshot(health.get(&ep.id));
            let profile = build_slot_profile(
                &ep.id,
                to_online_tier(ep.cost_tier),
                ep.rank,
                &samples,
                &hs,
                now_ms,
                &self.online_policy,
            );
            if profile.capability_demoted {
                continue;
            }
            let g = &self.guards[&ep.id];
            let avail = ep.max_concurrency.saturating_sub(g.limiter.in_flight());
            http_write_free = http_write_free.saturating_add(avail);
        }

        let cli_global_free = hg
            .effective_cli_concurrency
            .saturating_sub(self.cli_global_limiter.in_flight());
        let mut cli_write_free = 0usize;
        if cli_global_free > 0 && self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                if acc.isolation.eq_ignore_ascii_case("readonly")
                    || !self.cli_account_eligible(acc, &health, &cache.probes, now_ms)
                {
                    continue;
                }
                let g = &self.cli_guards[&acc.account];
                let avail = acc.max_concurrency.saturating_sub(g.limiter.in_flight());
                cli_write_free = cli_write_free.saturating_add(avail);
            }
        }
        let total_write = http_write_free
            .saturating_add(cli_write_free.min(cli_global_free))
            .min(writer_free)
            .min(global_free);
        Ok(total_write as u64)
    }

    /// Return the most recent persisted dispatch log entries from the ledger.
    pub fn recent_dispatches(
        &self,
        limit: usize,
    ) -> Result<Vec<crate::ledger::DispatchLogEntry>, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.recent_dispatches(limit)
    }

    /// Build a sanitized status report with zero secret values (uses cached CLI probes).
    pub fn status(&self, now_ms: u64) -> Result<PoolStatusReport, PoolError> {
        self.status_with_probe(now_ms, false)
    }

    /// Build a sanitized status report, optionally live-probing CLI accounts via `dispatch.mjs`.
    pub fn status_with_probe(
        &self,
        now_ms: u64,
        probe_cli: bool,
    ) -> Result<PoolStatusReport, PoolError> {
        if probe_cli {
            let _ = self.probe_cli_if_needed(true, &AtomicBool::new(false));
        }
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let health = ledger.load_slot_health()?;
        let observations = ledger
            .load_slot_observations(self.online_policy.window_size, None)
            .unwrap_or_default();
        let summary = ledger.summary_counts()?;
        drop(ledger);

        let hg = self.host_guard_status();
        let dummy = DispatchRequest::simple("", self.config.policy.max_cost_tier);
        let mut eligible_openai_slots = 0usize;
        let mut eligible_http_writer_slots = 0usize;
        let mut endpoints = Vec::with_capacity(self.config.endpoints.len());
        let mut online_cands = Vec::with_capacity(self.config.endpoints.len());
        for ep in &self.config.endpoints {
            let guards = &self.guards[&ep.id];
            let slot_health = health.get(&ep.id);
            let skip_reason = self.skip_reason_for(
                ep,
                self.config.policy.max_cost_tier,
                &dummy,
                &health,
                now_ms,
            );
            let eligible = skip_reason.is_none();
            if eligible {
                eligible_openai_slots += 1;
                if ep.writer_capable() {
                    eligible_http_writer_slots =
                        eligible_http_writer_slots.saturating_add(ep.max_concurrency);
                }
            }
            let key_present = ep
                .api_key_env
                .as_deref()
                .is_none_or(|name| self.has_api_key(name));
            let samples = map_observations(observations.get(&ep.id));
            let hs = to_health_snapshot(slot_health);
            let profile = build_slot_profile(
                &ep.id,
                to_online_tier(ep.cost_tier),
                ep.rank,
                &samples,
                &hs,
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(ep.max_output_tokens);
            online_cands.push(OnlineSlotCandidate {
                profile: profile.clone(),
                eligible_now: eligible,
                skip_reason: skip_reason.clone(),
            });
            endpoints.push(EndpointSlotStatus {
                id: ep.id.clone(),
                display_name: ep.display_name.clone(),
                enabled: ep.enabled,
                family: ep.family.clone(),
                model: ep.model.clone(),
                cost_tier: ep.cost_tier,
                host_kind: if is_loopback_host(&ep.base_url) {
                    "loopback"
                } else {
                    "remote"
                },
                key_env: ep.api_key_env.clone(),
                key_present,
                in_flight: guards.limiter.in_flight(),
                max_concurrency: ep.max_concurrency,
                circuit_state: circuit_state_str(guards.breaker.state()),
                consecutive_failures: slot_health.map_or(0, |h| h.consecutive_failures),
                cooldown_until_ms: slot_health.map_or(0, |h| h.cooldown_until_ms),
                eligible_under_policy: eligible,
                skip_reason,
                writer_capable: ep.writer_capable(),
                max_output_tokens: ep.max_output_tokens,
                profile: Some(profile),
            });
        }
        let online_routing =
            (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback).then(|| {
                rank_online_slots(
                    &online_cands,
                    to_online_tier(self.config.policy.max_cost_tier),
                    to_online_tier(self.config.policy.max_cost_tier),
                    None,
                    summary.total_dispatches,
                    &self.online_policy,
                )
            });

        let script_found = self.cli_driver.is_available();
        let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let mut eligible_cli_readonly_slots = 0usize;
        let mut eligible_cli_writer_slots = 0usize;
        let mut cli_accounts = Vec::with_capacity(self.config.cli_accounts.len());
        for acc in &self.config.cli_accounts {
            let slot_id = format!("cli:{}", acc.account);
            let guards = &self.cli_guards[&acc.account];
            let slot_health = health.get(&slot_id);
            let probe = cache.probes.get(&acc.account);
            let writer_capable = acc.enabled && !acc.isolation.eq_ignore_ascii_case("readonly");
            let driver_state = if !acc.enabled {
                "disabled"
            } else if !script_found {
                "script_missing"
            } else if slot_health.is_some_and(|h| h.cooldown_until_ms > now_ms) {
                "cooldown"
            } else if let Some(p) = probe {
                match p.budget_state {
                    CliBudgetState::BlockedHuman => "blocked_human",
                    CliBudgetState::Hold => "hold",
                    CliBudgetState::Conserve => "conserve",
                    CliBudgetState::Normal => "ready",
                    CliBudgetState::Unavailable => "unavailable",
                    CliBudgetState::Unknown => "unprobed",
                }
            } else {
                "unprobed"
            };
            if self.cli_account_eligible(acc, &health, &cache.probes, now_ms) {
                eligible_cli_readonly_slots =
                    eligible_cli_readonly_slots.saturating_add(acc.max_concurrency);
                if writer_capable {
                    eligible_cli_writer_slots =
                        eligible_cli_writer_slots.saturating_add(acc.max_concurrency);
                }
            }
            let cli_profile = build_slot_profile(
                &slot_id,
                OnlineCostTier::FreePool,
                acc.rank,
                &map_observations(observations.get(&slot_id)),
                &to_health_snapshot(slot_health),
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(acc.max_output_tokens);
            cli_accounts.push(CliSlotStatus {
                account: acc.account.clone(),
                display_name: acc.display_name.clone(),
                enabled: acc.enabled,
                model: acc.model.clone(),
                isolation: acc.isolation.clone(),
                driver_state,
                writer_capable,
                in_flight: guards.limiter.in_flight(),
                max_concurrency: acc.max_concurrency,
                budget_state: probe.map(|p| p.budget_state.as_str().to_string()),
                min_remaining: probe.and_then(|p| p.min_remaining),
                remaining: probe.map(|p| p.remaining.clone()).unwrap_or_default(),
                reset_at: probe.map(|p| p.reset_at.clone()).unwrap_or_default(),
                models_count: probe.map_or(0, |p| p.models.len()),
                last_error: probe
                    .and_then(|p| p.error.clone())
                    .or_else(|| slot_health.and_then(|h| h.last_error_code.clone())),
                max_output_tokens: acc.max_output_tokens,
                profile: Some(cli_profile),
            });
        }
        let eligible_cli_readonly_slots =
            eligible_cli_readonly_slots.min(self.config.policy.max_cli_concurrency);
        let eligible_cli_writer_slots =
            eligible_cli_writer_slots.min(self.config.policy.max_cli_concurrency);
        let writer_cap = if hg.enabled {
            hg.effective_writer_concurrency
        } else {
            self.config
                .policy
                .max_writer_concurrency
                .unwrap_or(self.config.policy.max_global_concurrency)
                .max(1)
        };
        let eligible_http_writer_slots = eligible_http_writer_slots.min(writer_cap);

        Ok(PoolStatusReport {
            mode: "rust_pool",
            schema_version: self.config.schema_version,
            max_cost_tier: self.config.policy.max_cost_tier,
            max_global_concurrency: self.config.policy.max_global_concurrency,
            global_in_flight: self.global_limiter.in_flight(),
            max_cli_concurrency: self.config.policy.max_cli_concurrency,
            cli_in_flight: self.cli_global_limiter.in_flight(),
            ready_for_dispatch: eligible_openai_slots > 0 || eligible_cli_readonly_slots > 0,
            eligible_openai_slots,
            eligible_http_writer_slots,
            eligible_cli_readonly_slots,
            eligible_cli_writer_slots,
            cli_dispatch_script_found: script_found,
            endpoints,
            cli_accounts,
            ledger: summary,
            scheduling_mode: self.scheduling_mode,
            online_routing,
            host_guard: Some(hg),
        })
    }

    /// Evaluate deterministic v4.1 slot routing across OpenAI endpoints and CLI accounts.
    pub fn evaluate_v41_routing(
        &self,
        req: &axon_router::V41RoutingRequest,
        now_ms: u64,
    ) -> axon_router::V41RoutingDecision {
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let probes = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let mut candidates: Vec<axon_router::V41SlotCandidate> = Vec::new();

        for ep in &self.config.endpoints {
            let key_ok = ep
                .api_key_env
                .as_deref()
                .is_none_or(|name| self.has_api_key(name));
            let eligible_now = ep.enabled
                && key_ok
                && self
                    .guards
                    .get(&ep.id)
                    .is_none_or(|g| g.breaker.state() != CircuitState::Open);
            let h = health.get(&ep.id);
            let in_cooldown = h.is_some_and(|s| s.cooldown_until_ms > now_ms);
            let cooldown_reason = h
                .and_then(|s| s.cooldown_reason.as_deref())
                .and_then(axon_router::CooldownReason::parse)
                .unwrap_or(axon_router::CooldownReason::None);
            let active_in_flight = self
                .guards
                .get(&ep.id)
                .map(|g| g.limiter.in_flight())
                .unwrap_or(0);
            for (effort, model) in ep.effort_tier_entries() {
                candidates.push(axon_router::V41SlotCandidate {
                    slot_id: ep.id.clone(),
                    family: ep.effective_family().to_string(),
                    model,
                    effort,
                    pool_tier: ep.effective_pool_tier(),
                    billing: ep.effective_billing(),
                    base_rank: ep.rank,
                    active_in_flight,
                    is_relay: ep.is_relay,
                    eligible_now,
                    in_cooldown,
                    cooldown_reason,
                    capabilities: ep.capabilities.clone(),
                });
            }
        }

        for acc in &self.config.cli_accounts {
            let slot_id = format!("cli:{}", acc.account);
            let probe_blocked = probes.get(&acc.account).is_some_and(|p| {
                matches!(
                    p.budget_state,
                    CliBudgetState::Hold
                        | CliBudgetState::BlockedHuman
                        | CliBudgetState::Unavailable
                )
            });
            let eligible_now = acc.enabled
                && !probe_blocked
                && self
                    .cli_guards
                    .get(&acc.account)
                    .is_none_or(|g| g.breaker.state() != CircuitState::Open);
            let h = health.get(&slot_id);
            let in_cooldown = h.is_some_and(|s| s.cooldown_until_ms > now_ms);
            let cooldown_reason = h
                .and_then(|s| s.cooldown_reason.as_deref())
                .and_then(axon_router::CooldownReason::parse)
                .unwrap_or(axon_router::CooldownReason::None);
            let active_in_flight = self
                .cli_guards
                .get(&acc.account)
                .map(|g| g.limiter.in_flight())
                .unwrap_or(0);
            for (effort, model) in acc.effort_tier_entries() {
                candidates.push(axon_router::V41SlotCandidate {
                    slot_id: slot_id.clone(),
                    family: acc.effective_family().to_string(),
                    model,
                    effort,
                    pool_tier: acc.effective_pool_tier(),
                    billing: acc.effective_billing(),
                    base_rank: acc.rank,
                    active_in_flight,
                    is_relay: false,
                    eligible_now,
                    in_cooldown,
                    cooldown_reason,
                    capabilities: acc.capabilities.clone(),
                });
            }
        }

        axon_router::select_v41_slots(&candidates, req)
    }

    /// Record post-execution verification outcome without mutating dispatch status, cost, or latency.
    pub fn record_verification(
        &self,
        request_id: &str,
        update: &StoredDispatchVerification<'_>,
    ) -> Result<bool, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_verification(request_id, update)
    }

    /// Enforce exact `slot_id` pin and `exclude_slots` filters for endpoints and CLI accounts.
    pub(super) fn slot_filter_skip_reason(
        &self,
        req: &DispatchRequest,
        slot_id: &str,
        account: Option<&str>,
    ) -> Option<String> {
        if let Some(target) = req
            .slot_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let matches_id = slot_id.eq_ignore_ascii_case(target);
            let matches_acc = account.is_some_and(|a| a.eq_ignore_ascii_case(target));
            if !matches_id && !matches_acc {
                return Some("slot_mismatch".into());
            }
        }
        let excluded = req.exclude_slots.iter().any(|s| {
            s.eq_ignore_ascii_case(slot_id) || account.is_some_and(|a| s.eq_ignore_ascii_case(a))
        });
        excluded.then(|| "excluded_slot".into())
    }

    /// Summarize cumulative delivery cost across all attempts of `logical_task_id`.
    pub fn summarize_logical_task_cost(
        &self,
        logical_task_id: &str,
    ) -> Result<LogicalTaskDeliveryCost, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.summarize_logical_task_cost(logical_task_id)
    }

    /// Estimate writer admission capacity across HTTP endpoints and CLI accounts.
    pub(super) fn evaluate_writer_admission_capacity(
        &self, req: &WriterDispatchRequest, now_ms: u64,
        health: &BTreeMap<String, SlotHealth>, probes: &BTreeMap<String, CliAccountProbe>,
        eff_cli: usize,
    ) -> WriterAdmissionCapacity {
        let profile_key = req.effective_task_profile_key();
        let (scoped, global) = self.ledger.lock().unwrap_or_else(|e| e.into_inner())
            .load_scoped_slot_observations(&profile_key, self.online_policy.window_size, None)
            .unwrap_or_default();
        let online = self.scheduling_mode == PoolSchedulingMode::OnlineFeedback;
        let is_degraded = |sid: &str, tier: OnlineCostTier, rank: i32| -> bool {
            if !online { return false; }
            let (sc, gl, hs) = (scoped.get(sid), global.get(sid), health.get(sid));
            let prof = build_slot_profile_from_split(
                sid, Some(&profile_key), tier, rank, &map_observations(sc),
                &map_observations(gl), &to_health_snapshot(hs), now_ms, &self.online_policy);
            crate::scheduler_writer_policy::evaluate_writer_slot_efficiency(
                &prof, sc.map_or(&[][..], Vec::as_slice), gl.map_or(&[][..], Vec::as_slice),
                hs.map_or(0, |h| h.consecutive_failures)).soft_degraded
        };
        let filter_req = req.to_filter_request();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let (mut pos_h, mut pos_t, mut free_hh, mut free_ht, mut sum_in_flight) = (0, 0, 0, 0, 0);
        for ep in self.config.endpoints.iter().filter(|e| e.writer_capable()) {
            let skip = self.skip_reason_for(ep, ceiling, &filter_req, health, now_ms);
            let in_fl = self.guards[&ep.id].limiter.in_flight();
            sum_in_flight += in_fl;
            let deg = is_degraded(&ep.id, to_online_tier(ep.cost_tier), ep.rank);
            if skip.is_none() {
                let avail = ep.max_concurrency.saturating_sub(in_fl);
                pos_t += 1; free_ht += avail;
                if !deg { pos_h += 1; free_hh += avail; }
            } else if matches!(skip.as_deref(), Some("cooldown") | Some("circuit_open")) {
                pos_t += 1; if !deg { pos_h += 1; }
            }
        }
        let (mut free_ch, mut free_ct) = (0, 0);
        let gemini = req.family.as_deref().is_none_or(|f| f.eq_ignore_ascii_case("gemini"));
        if gemini && self.cli_driver.is_available() {
            for acc in self.config.cli_accounts.iter()
                .filter(|a| !a.isolation.eq_ignore_ascii_case("readonly")) {
                let sid = format!("cli:{}", acc.account);
                let in_fl = self.cli_guards[&acc.account].limiter.in_flight();
                sum_in_flight += in_fl;
                let deg = is_degraded(&sid, OnlineCostTier::FreePool, acc.rank);
                if self.cli_account_statically_possible(acc, &filter_req, probes) {
                    pos_t += 1; if !deg { pos_h += 1; }
                }
                let cli_skip = self.cli_skip_reason_for(acc, &filter_req, health, probes, now_ms);
                if cli_skip.is_none() {
                    let avail = self.effective_cli_concurrency(&acc.account, health)
                        .saturating_sub(in_fl);
                    free_ct += avail; if !deg { free_ch += avail; }
                }
            }
        }
        let cli_rem = eff_cli.saturating_sub(self.cli_global_limiter.in_flight());
        let pending = self.writer_limiter.in_flight().saturating_sub(sum_in_flight);
        WriterAdmissionCapacity { possible_healthy: pos_h, possible_total: pos_t,
            effective_free_healthy: free_hh.saturating_add(free_ch.min(cli_rem))
                .saturating_sub(pending),
            effective_free_total: free_ht.saturating_add(free_ct.min(cli_rem))
                .saturating_sub(pending) }
    }
}

pub(super) struct WriterAdmissionCapacity {
    pub(super) possible_healthy: usize,
    pub(super) possible_total: usize,
    pub(super) effective_free_healthy: usize,
    pub(super) effective_free_total: usize,
}

#[cfg(test)]
mod slot_pin_tests {
    use super::*;

    fn make_scheduler_with_paid_ep() -> (PoolScheduler, EndpointConfig) {
        let paid_ep = EndpointConfig {
            id: "relay-axon-audit-ctrl".into(),
            family: "openai".into(),
            base_url: "https://example.com/v1".into(),
            model: "gpt-test".into(),
            cost_tier: CostTier::PaidLow,
            ..EndpointConfig::default()
        };
        let mut cfg = PoolConfig::default();
        cfg.endpoints.push(paid_ep.clone());
        let ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
        let sched = PoolScheduler::with_cli_driver(cfg, ledger, CliDriver::discover(None))
            .expect("scheduler");
        (sched, paid_ep)
    }

    #[test]
    fn slot_pin_matches_endpoint_and_rejects_others() {
        let (sched, _) = make_scheduler_with_paid_ep();
        let mut req = DispatchRequest::simple("hi", CostTier::FreePool);
        req.slot_id = Some("relay-axon-audit-ctrl".into());

        assert_eq!(
            sched.slot_filter_skip_reason(&req, "relay-axon-audit-ctrl", None),
            None
        );
        assert_eq!(
            sched.slot_filter_skip_reason(&req, "other-endpoint", None),
            Some("slot_mismatch".into())
        );
        assert_eq!(
            sched.slot_filter_skip_reason(&req, "cli:jie", Some("jie")),
            Some("slot_mismatch".into())
        );
    }

    #[test]
    fn slot_pin_matches_cli_slot_id_and_account() {
        let (sched, _) = make_scheduler_with_paid_ep();

        let mut req_prefixed = DispatchRequest::simple("hi", CostTier::FreePool);
        req_prefixed.slot_id = Some("cli:jie".into());
        assert_eq!(
            sched.slot_filter_skip_reason(&req_prefixed, "cli:jie", Some("jie")),
            None
        );

        let mut req_account = DispatchRequest::simple("hi", CostTier::FreePool);
        req_account.slot_id = Some("jie".into());
        assert_eq!(
            sched.slot_filter_skip_reason(&req_account, "cli:jie", Some("jie")),
            None
        );
    }

    #[test]
    fn exclude_slots_overrides_matching_slot_pin() {
        let (sched, _) = make_scheduler_with_paid_ep();
        let mut req = DispatchRequest::simple("hi", CostTier::FreePool);
        req.slot_id = Some("relay-axon-audit-ctrl".into());
        req.exclude_slots = vec!["relay-axon-audit-ctrl".into()];

        assert_eq!(
            sched.slot_filter_skip_reason(&req, "relay-axon-audit-ctrl", None),
            Some("excluded_slot".into())
        );
    }

    #[test]
    fn cost_tier_ceiling_still_blocks_pinned_paid_endpoint() {
        let (sched, paid_ep) = make_scheduler_with_paid_ep();
        let mut req = DispatchRequest::simple("hi", CostTier::FreePool);
        req.slot_id = Some("relay-axon-audit-ctrl".into());

        assert_eq!(
            sched.skip_reason_for(&paid_ep, CostTier::FreePool, &req, &BTreeMap::new(), 1_000),
            Some("cost_tier paid_low exceeds ceiling free_pool".into())
        );
    }
}
