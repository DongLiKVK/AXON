use super::*;

#[path = "v41_routing.rs"]
mod v41_routing;
pub use v41_routing::TaskCapabilityTier;

#[path = "routing_status.rs"]
mod routing_status;

type BestOfNThreadOutcome = (
    BestOfNAttemptSummary,
    Option<(DispatchReceipt, Option<PathBuf>)>,
);

struct BonRaceContext<'a, V> {
    logical_task_id: &'a str,
    repo_root: Option<&'a Path>,
    worktree_base_dir: Option<&'a Path>,
    owned_files: &'a [String],
    now_ms: u64,
    group_cancel: &'a AtomicBool,
    winner_claimed: &'a AtomicBool,
    verifier: &'a V,
}

impl PoolScheduler {
    /// Compute the deterministic online routing decision snapshot for OpenAI endpoints (read-only).
    pub fn evaluate_online_openai_routing(
        &self,
        req: &DispatchRequest,
        now_ms: u64,
    ) -> OnlineRoutingDecision {
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let online_policy = self.effective_online_policy();
        let (health, scoped_obs, global_obs, total_dispatches, budget_ctx) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health().unwrap_or_default();
            let (scoped, global) = ledger
                .load_scoped_slot_observations(&profile_key, online_policy.window_size, None)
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
                &online_policy,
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
            &online_policy,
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
        if capped_n == 1 || same_tier.len() < 2 {
            let (degraded, reason) = if capped_n == 1 && req.best_of_n <= 1 {
                (false, "single_dispatch")
            } else if capped_n == 1 {
                (true, "best_of_n_capped_by_policy")
            } else {
                (true, "best_of_n_degraded_insufficient_slots")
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
        let race_ctx = BonRaceContext {
            logical_task_id: &logical_task_id,
            repo_root,
            worktree_base_dir,
            owned_files,
            now_ms,
            group_cancel: &group_cancel,
            winner_claimed: &winner_claimed,
            verifier: &verifier,
        };

        let outcomes: Vec<BestOfNThreadOutcome> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(plan.effective_n);
            for (k, slot_id) in plan.selected_slots.iter().enumerate() {
                let cand_req =
                    build_bon_candidate_request(req, &logical_task_id, use_multi_suffix, k);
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
                let ctx_ref = &race_ctx;
                handles.push(scope.spawn(move || {
                    self.run_bon_candidate(slot_id, ep_opt, cand_req, route_owned, ctx_ref)
                }));
            }
            handles
                .into_iter()
                .map(|h| match h.join() {
                    Ok(res) => res,
                    Err(_) => (
                        bon_err(String::new(), String::new(), "candidate_thread_panicked"),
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

    fn run_bon_candidate<V>(
        &self,
        slot_id: &str,
        ep_opt: Option<&EndpointConfig>,
        cand_req: DispatchRequest,
        route_owned: Option<(String, String, String)>,
        ctx: &BonRaceContext<'_, V>,
    ) -> BestOfNThreadOutcome
    where
        V: Fn(&DispatchReceipt, Option<&Path>) -> BestOfNCandidateOutcome + Sync,
    {
        let Some(ep) = ep_opt else {
            return (
                bon_err(cand_req.request_id, slot_id.to_string(), "slot_not_found"),
                None,
            );
        };
        let mut wt = match prepare_bon_worktree(
            ctx.repo_root,
            ctx.worktree_base_dir,
            ctx.owned_files,
            ctx.logical_task_id,
            &cand_req,
            &ep.id,
        ) {
            Ok(w) => w,
            Err(err) => return (bon_err(cand_req.request_id, ep.id.clone(), err), None),
        };

        let route_meta = route_owned
            .as_ref()
            .map(|(r, s, t)| (r.as_str(), s.as_str(), t.as_str()));
        let call = self.try_openai_slot_with_route(
            ep,
            &cand_req,
            0,
            ctx.now_ms,
            0,
            ctx.group_cancel,
            route_meta,
            None,
        );
        match call {
            Ok(Some(receipt)) => self.finalize_bon_receipt(ep, receipt, wt, ctx),
            Ok(None) => {
                if let Some(w) = wt.take() {
                    w.cleanup();
                }
                (
                    bon_err(
                        cand_req.request_id,
                        ep.id.clone(),
                        "slot_busy_or_circuit_open",
                    ),
                    None,
                )
            }
            Err(err) => {
                if let Some(w) = wt.take() {
                    w.cleanup();
                }
                let mut s = bon_err(cand_req.request_id, ep.id.clone(), err.to_string());
                s.cancelled = matches!(err, PoolError::Cancelled);
                (s, None)
            }
        }
    }

    fn finalize_bon_receipt<V>(
        &self,
        ep: &EndpointConfig,
        receipt: DispatchReceipt,
        mut wt: Option<crate::worktree::IsolatedWorktree>,
        ctx: &BonRaceContext<'_, V>,
    ) -> BestOfNThreadOutcome
    where
        V: Fn(&DispatchReceipt, Option<&Path>) -> BestOfNCandidateOutcome + Sync,
    {
        if ctx.group_cancel.load(Ordering::Acquire) {
            if let Some(w) = wt.take() {
                w.cleanup();
            }
            return (
                bon_miss(
                    receipt.request_id,
                    ep.id.clone(),
                    true,
                    true,
                    VerificationOutcome::Unverified,
                    Some("cancelled_after_winner".into()),
                ),
                None,
            );
        }
        let wt_path = wt.as_ref().map(|w| w.worktree_path());
        let v_out = (ctx.verifier)(&receipt, wt_path);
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
        if v_out.outcome != VerificationOutcome::VerifiedOk {
            if let Some(w) = wt.take() {
                w.cleanup();
            }
            return (
                bon_miss(
                    receipt.request_id,
                    ep.id.clone(),
                    false,
                    true,
                    v_out.outcome,
                    v_out.failure_signature,
                ),
                None,
            );
        }
        if ctx
            .winner_claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            ctx.group_cancel.store(true, Ordering::Release);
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
                bon_miss(
                    receipt.request_id,
                    ep.id.clone(),
                    true,
                    true,
                    v_out.outcome,
                    Some("lost_race_after_verify".into()),
                ),
                None,
            )
        }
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

    /// Evaluate deterministic v4.1 slot routing across OpenAI endpoints and CLI accounts.
    pub fn evaluate_v41_routing(
        &self,
        req: &axon_router::V41RoutingRequest,
        now_ms: u64,
    ) -> axon_router::V41RoutingDecision {
        self.evaluate_v41_routing_impl(req, now_ms)
    }

    /// Evaluate deterministic v4.1 slot routing with prompt-byte cap avoidance and
    /// semantic capability-tier filtering (`light` / `standard` / `deep`).
    pub fn evaluate_v41_routing_with_prompt_and_tier(
        &self,
        req: &axon_router::V41RoutingRequest,
        prompt_bytes: usize,
        capability_tier: Option<&str>,
        allow_light_degrade: bool,
        now_ms: u64,
    ) -> axon_router::V41RoutingDecision {
        self.evaluate_v41_routing_with_prompt_and_tier_impl(
            req,
            prompt_bytes,
            capability_tier,
            allow_light_degrade,
            now_ms,
        )
    }

    /// Return the inferred semantic capability tier (`"light"`, `"standard"`, or `"deep"`)
    /// for an endpoint ID or CLI slot (`"cli:<account>"` / `"<account>"`).
    pub fn infer_slot_capability_tier_str(&self, slot_id: &str) -> Option<&'static str> {
        self.infer_slot_capability_tier_str_impl(slot_id)
    }

    /// Return the effective maximum UTF-8 prompt byte limit for a slot, if bounded.
    pub fn slot_max_prompt_bytes(&self, slot_id: &str) -> Option<usize> {
        self.slot_max_prompt_bytes_impl(slot_id)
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

    /// Enforce exact `slot_id` pin, `exclude_slots`, prompt byte cap, and semantic capability tier.
    pub(super) fn slot_filter_skip_reason(
        &self,
        req: &DispatchRequest,
        slot_id: &str,
        account: Option<&str>,
    ) -> Option<String> {
        let pinned_target = req
            .slot_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(target) = pinned_target {
            let matches_id = slot_id.eq_ignore_ascii_case(target);
            let matches_acc = account.is_some_and(|a| a.eq_ignore_ascii_case(target));
            if !matches_id && !matches_acc {
                return Some("slot_mismatch".into());
            }
        }
        let excluded = req.exclude_slots.iter().any(|s| {
            s.eq_ignore_ascii_case(slot_id) || account.is_some_and(|a| s.eq_ignore_ascii_case(a))
        });
        if excluded {
            return Some("excluded_slot".into());
        }
        let prompt_bytes = v41_routing::dispatch_prompt_bytes(req);
        if prompt_bytes > 0 {
            let max_bytes = if let Some(acc_name) = account {
                self.config
                    .cli_accounts
                    .iter()
                    .find(|a| a.account.eq_ignore_ascii_case(acc_name))
                    .map(v41_routing::effective_cli_max_prompt_bytes)
                    .or(Some(crate::cli_driver::CLI_READONLY_MAX_PROMPT_BYTES))
            } else {
                self.config
                    .endpoints
                    .iter()
                    .find(|e| e.id.eq_ignore_ascii_case(slot_id))
                    .and_then(v41_routing::effective_endpoint_max_prompt_bytes)
            };
            if let Some(reason) = v41_routing::prompt_cap_skip_reason(prompt_bytes, max_bytes) {
                return Some(reason);
            }
        }
        if pinned_target.is_none()
            && TaskCapabilityTier::from_dispatch_request(req) == TaskCapabilityTier::Deep
        {
            let slot_tier = if let Some(acc_name) = account {
                self.config
                    .cli_accounts
                    .iter()
                    .find(|a| a.account.eq_ignore_ascii_case(acc_name))
                    .map(v41_routing::infer_cli_capability_tier)
            } else {
                self.config
                    .endpoints
                    .iter()
                    .find(|e| e.id.eq_ignore_ascii_case(slot_id))
                    .map(v41_routing::infer_endpoint_capability_tier)
            };
            if slot_tier == Some(TaskCapabilityTier::Light)
                && self.has_eligible_non_light_slot_for_request(req, slot_id, None, wall_now_ms())
            {
                return Some("capability_tier_too_low:slot=light,required=deep".into());
            }
        }
        None
    }

    /// Summarize cumulative delivery cost across all attempts of `logical_task_id`.
    pub fn summarize_logical_task_cost(
        &self,
        logical_task_id: &str,
    ) -> Result<LogicalTaskDeliveryCost, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.summarize_logical_task_cost(logical_task_id)
    }

    fn writer_degradation_check<'a>(
        &'a self,
        req: &'a WriterDispatchRequest,
        now_ms: u64,
        health: &'a BTreeMap<String, SlotHealth>,
    ) -> impl Fn(&str, OnlineCostTier, i32) -> (bool, bool) + 'a {
        let online_policy = self.effective_online_policy();
        let profile_key = req.effective_task_profile_key();
        let (scoped, global) = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_scoped_slot_observations(&profile_key, online_policy.window_size, None)
            .unwrap_or_default();
        move |sid, tier, rank| {
            if self.scheduling_mode != PoolSchedulingMode::OnlineFeedback {
                return (false, false);
            }
            let (sc, gl, hs) = (scoped.get(sid), global.get(sid), health.get(sid));
            let prof = build_slot_profile_from_split(
                sid,
                Some(&profile_key),
                tier,
                rank,
                &map_observations(sc),
                &map_observations(gl),
                &to_health_snapshot(hs),
                now_ms,
                &online_policy,
            );
            let soft = crate::scheduler_writer_policy::evaluate_writer_slot_efficiency(
                &prof,
                sc.map_or(&[][..], Vec::as_slice),
                gl.map_or(&[][..], Vec::as_slice),
                hs.map_or(0, |h| h.consecutive_failures),
            )
            .soft_degraded;
            (soft, prof.capability_demoted)
        }
    }

    /// Estimate writer admission capacity across HTTP endpoints and CLI accounts.
    pub(super) fn evaluate_writer_admission_capacity(
        &self,
        req: &WriterDispatchRequest,
        now_ms: u64,
        health: &BTreeMap<String, SlotHealth>,
        probes: &BTreeMap<String, CliAccountProbe>,
        eff_cli: usize,
    ) -> WriterAdmissionCapacity {
        let is_degraded = self.writer_degradation_check(req, now_ms, health);
        let probe = crate::scheduler_writer_policy::half_open_recovery_probe_slot;
        let filter_req = req.to_filter_request();
        let unfiltered_req = crate::scheduler::DispatchRequest {
            slot_id: None,
            family: None,
            exclude_slots: Vec::new(),
            exclude_families: Vec::new(),
            ..filter_req.clone()
        };
        let policy_ceiling = self.config.policy.max_cost_tier;
        let ceiling = req.max_cost_tier.min(policy_ceiling);
        let (
            mut pos_h,
            mut pos_t,
            mut free_hh,
            mut free_ht,
            mut probe_h,
            mut sum_in_flight,
            mut excl_free_h,
            mut excl_free_t,
        ) = (0, 0, 0, 0, 0, 0, 0, 0);
        for ep in self.config.endpoints.iter().filter(|e| e.writer_capable()) {
            let skip = self.skip_reason_for(ep, ceiling, &filter_req, health, now_ms);
            let in_fl = self.guards[&ep.id].limiter.in_flight();
            sum_in_flight += in_fl;
            let (deg, cap_dem) = is_degraded(&ep.id, to_online_tier(ep.cost_tier), ep.rank);
            if matches!(skip.as_deref(), None | Some("cooldown" | "circuit_open")) {
                pos_t += 1;
                pos_h += usize::from(!deg);
            }
            if skip.is_none() {
                let avail = ep.max_concurrency.saturating_sub(in_fl);
                free_ht += avail;
                free_hh += avail * usize::from(!deg);
                probe_h += probe(deg, cap_dem, false, false, in_fl);
            } else if matches!(
                skip.as_deref(),
                Some("slot_mismatch" | "excluded_slot" | "excluded_family" | "family_mismatch")
            ) && self
                .skip_reason_for(ep, policy_ceiling, &unfiltered_req, health, now_ms)
                .is_none()
            {
                let avail = ep.max_concurrency.saturating_sub(in_fl);
                excl_free_t += avail;
                excl_free_h += avail * usize::from(!deg);
            }
        }
        let (mut free_ch, mut free_ct, mut probe_c) = (0, 0, 0);
        let gemini = req
            .family
            .as_deref()
            .is_none_or(|f| f.eq_ignore_ascii_case("gemini"));
        if gemini && self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                if acc.isolation.eq_ignore_ascii_case("readonly") {
                    continue;
                }
                let sid = format!("cli:{}", acc.account);
                let in_fl = self.cli_guards[&acc.account].limiter.in_flight();
                sum_in_flight += in_fl;
                let (deg, cap_dem) = is_degraded(&sid, OnlineCostTier::FreePool, acc.rank);
                if self.cli_account_statically_possible(acc, &filter_req, probes) {
                    pos_t += 1;
                    pos_h += usize::from(!deg);
                }
                if self
                    .cli_skip_reason_for(acc, &filter_req, health, probes, now_ms)
                    .is_none()
                {
                    let cap = self.effective_cli_concurrency(&acc.account, health);
                    let avail = cap.saturating_sub(in_fl);
                    free_ct += avail;
                    free_ch += avail * usize::from(!deg);
                    probe_c += probe(deg, cap_dem, false, false, in_fl);
                }
            }
        }
        let cli_rem = eff_cli.saturating_sub(self.cli_global_limiter.in_flight());
        let pending = self
            .writer_limiter
            .in_flight()
            .saturating_sub(sum_in_flight);
        let spillover_h = pending.saturating_sub(excl_free_h);
        let spillover_t = pending.saturating_sub(excl_free_t);
        let mut free_h = free_hh.saturating_add(free_ch.min(cli_rem));
        if free_h <= spillover_h {
            free_h = free_h.saturating_add(probe_h.saturating_add(probe_c.min(cli_rem)));
        }
        WriterAdmissionCapacity {
            possible_healthy: pos_h,
            possible_total: pos_t,
            effective_free_healthy: free_h.saturating_sub(spillover_h),
            effective_free_total: free_ht
                .saturating_add(free_ct.min(cli_rem))
                .saturating_sub(spillover_t),
        }
    }
}

pub(super) struct WriterAdmissionCapacity {
    pub(super) possible_healthy: usize,
    pub(super) possible_total: usize,
    pub(super) effective_free_healthy: usize,
    pub(super) effective_free_total: usize,
}

fn build_bon_candidate_request(
    req: &DispatchRequest,
    logical_task_id: &str,
    use_multi_suffix: bool,
    index: usize,
) -> DispatchRequest {
    let mut cand_req = req.clone();
    cand_req.logical_task_id = Some(logical_task_id.to_string());
    if use_multi_suffix {
        cand_req.request_id = format!("{}_bon{}", req.request_id, index + 1);
        if let Some(ref mut spec) = cand_req.budget {
            spec.task_id = format!("{}_bon{}", spec.task_id, index + 1);
            spec.logical_task_id = logical_task_id.to_string();
        }
    } else if let Some(ref mut spec) = cand_req.budget {
        spec.logical_task_id = logical_task_id.to_string();
    }
    cand_req
}

fn prepare_bon_worktree(
    repo_root: Option<&Path>,
    worktree_base_dir: Option<&Path>,
    owned_files: &[String],
    logical_task_id: &str,
    cand_req: &DispatchRequest,
    slot_id: &str,
) -> Result<Option<crate::worktree::IsolatedWorktree>, String> {
    let (Some(repo), Some(wt_base)) = (repo_root, worktree_base_dir) else {
        return Ok(None);
    };
    if owned_files.is_empty() {
        return Ok(None);
    }
    let mut w = crate::worktree::IsolatedWorktree::create_for_attempt(
        repo,
        wt_base,
        owned_files,
        logical_task_id,
        &cand_req.request_id,
        cand_req.budget.as_ref().map(|b| b.run_id.as_str()),
        None,
        Some(slot_id),
        wall_now_ms(),
    )
    .map_err(|e| e.to_string())?;
    if let Err(e) = w.assert_clean_fresh() {
        w.cleanup();
        return Err(e.to_string());
    }
    let _ = w.mark_dispatched(Some(slot_id));
    Ok(Some(w))
}

fn bon_err(request_id: String, slot_id: String, err: impl Into<String>) -> BestOfNAttemptSummary {
    bon_miss(
        request_id,
        slot_id,
        false,
        false,
        VerificationOutcome::Unverified,
        Some(err.into()),
    )
}

fn bon_miss(
    request_id: String,
    slot_id: String,
    cancelled: bool,
    generation_ok: bool,
    verification_outcome: VerificationOutcome,
    error: Option<String>,
) -> BestOfNAttemptSummary {
    BestOfNAttemptSummary {
        request_id,
        slot_id,
        won: false,
        cancelled,
        generation_ok,
        verification_outcome,
        error,
        worktree_retained: false,
    }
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
            sched.slot_filter_skip_reason(&req, "cli:slot-b", Some("slot-b")),
            Some("slot_mismatch".into())
        );
    }

    #[test]
    fn slot_pin_matches_cli_slot_id_and_account() {
        let (sched, _) = make_scheduler_with_paid_ep();

        let mut req_prefixed = DispatchRequest::simple("hi", CostTier::FreePool);
        req_prefixed.slot_id = Some("cli:slot-b".into());
        assert_eq!(
            sched.slot_filter_skip_reason(&req_prefixed, "cli:slot-b", Some("slot-b")),
            None
        );

        let mut req_account = DispatchRequest::simple("hi", CostTier::FreePool);
        req_account.slot_id = Some("slot-b".into());
        assert_eq!(
            sched.slot_filter_skip_reason(&req_account, "cli:slot-b", Some("slot-b")),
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

    #[test]
    fn capability_tier_parsing_and_profile_inference() {
        assert_eq!(TaskCapabilityTier::parse("light"), Some(TaskCapabilityTier::Light));
        assert_eq!(TaskCapabilityTier::parse("fast"), Some(TaskCapabilityTier::Light));
        assert_eq!(TaskCapabilityTier::parse("standard"), Some(TaskCapabilityTier::Standard));
        assert_eq!(TaskCapabilityTier::parse("DEEP"), Some(TaskCapabilityTier::Deep));
        assert_eq!(TaskCapabilityTier::parse("reasoning"), Some(TaskCapabilityTier::Deep));
        assert_eq!(TaskCapabilityTier::parse("unknown"), None);
        assert_eq!(TaskCapabilityTier::Light.as_str(), "light");
        assert_eq!(TaskCapabilityTier::Standard.as_str(), "standard");
        assert_eq!(TaskCapabilityTier::Deep.as_str(), "deep");
        assert_eq!(
            TaskCapabilityTier::from_task_risk(axon_router::TaskRisk::Standard),
            TaskCapabilityTier::Standard
        );
        assert_eq!(
            TaskCapabilityTier::from_task_risk(axon_router::TaskRisk::HighRisk),
            TaskCapabilityTier::Deep
        );
        assert_eq!(
            TaskCapabilityTier::from_task_profile(Some("writer_rust_deep")),
            TaskCapabilityTier::Deep
        );
        assert_eq!(
            TaskCapabilityTier::from_task_profile(Some("high-risk-audit")),
            TaskCapabilityTier::Deep
        );
        assert_eq!(
            TaskCapabilityTier::from_task_profile(Some("light_summary")),
            TaskCapabilityTier::Light
        );
        assert_eq!(
            TaskCapabilityTier::from_task_profile(None),
            TaskCapabilityTier::Standard
        );
    }

    #[test]
    fn slot_capability_tier_inference_covers_local_tiny_and_cloud_models() {
        use axon_router::PoolTier;
        assert_eq!(
            v41_routing::infer_slot_capability_tier(
                "lan-qwen35-4b",
                "qwen3.5-4b",
                PoolTier::Workhorse,
                &[],
                true
            ),
            TaskCapabilityTier::Light
        );
        assert_eq!(
            v41_routing::infer_slot_capability_tier(
                "lan-gemma",
                "gemma-3n-e4b",
                PoolTier::Workhorse,
                &[],
                true
            ),
            TaskCapabilityTier::Light
        );
        assert_eq!(
            v41_routing::infer_slot_capability_tier(
                "local-small",
                "qwen3-1.7b",
                PoolTier::Workhorse,
                &[],
                true
            ),
            TaskCapabilityTier::Light
        );
        assert_eq!(
            v41_routing::infer_slot_capability_tier(
                "cloud-mini",
                "gpt-4o-mini",
                PoolTier::Workhorse,
                &[],
                false
            ),
            TaskCapabilityTier::Standard
        );
        assert_eq!(
            v41_routing::infer_slot_capability_tier(
                "ds",
                "deepseek-chat",
                PoolTier::Workhorse,
                &[],
                false
            ),
            TaskCapabilityTier::Standard
        );
        assert_eq!(
            v41_routing::infer_slot_capability_tier(
                "lan-coder",
                "qwen2.5-coder-32b",
                PoolTier::Workhorse,
                &[],
                true
            ),
            TaskCapabilityTier::Standard
        );
        assert_eq!(
            v41_routing::infer_slot_capability_tier(
                "lan-qwen35-4b",
                "qwen3.5-4b",
                PoolTier::Workhorse,
                &["tier:deep".into()],
                true
            ),
            TaskCapabilityTier::Deep
        );
        assert_eq!(
            v41_routing::infer_slot_capability_tier(
                "big-model",
                "deepseek-chat",
                PoolTier::Workhorse,
                &["tier:light".into()],
                false
            ),
            TaskCapabilityTier::Light
        );
        assert_eq!(
            v41_routing::infer_slot_capability_tier(
                "reasoner",
                "deepseek-reasoner",
                PoolTier::Reasoning,
                &[],
                false
            ),
            TaskCapabilityTier::Deep
        );
    }

    #[test]
    fn dispatch_prompt_bytes_matches_prompt_text_len() {
        let mut empty = DispatchRequest::simple("", CostTier::FreePool);
        empty.messages.clear();
        assert_eq!(v41_routing::dispatch_prompt_bytes(&empty), 0);
        let single = DispatchRequest::simple("hello 中文", CostTier::FreePool);
        assert_eq!(
            v41_routing::dispatch_prompt_bytes(&single),
            single.prompt_text().len()
        );
        let multi = DispatchRequest::with_frozen_prefix("sys 前缀", "user 问题", CostTier::FreePool);
        assert_eq!(
            v41_routing::dispatch_prompt_bytes(&multi),
            multi.prompt_text().len()
        );
    }

    #[test]
    fn slot_filter_skips_cli_over_64kb_and_light_slot_for_deep_when_standard_exists() {
        let mut cfg = PoolConfig::default();
        cfg.endpoints.push(EndpointConfig {
            id: "lan-qwen35-4b".into(),
            family: "qwen".into(),
            base_url: "http://127.0.0.1:8080/v1".into(),
            model: "qwen3.5-4b".into(),
            cost_tier: CostTier::FreePool,
            ..EndpointConfig::default()
        });
        let ledger = PoolLedger::open_in_memory().expect("ledger");
        let only_light = PoolScheduler::with_cli_driver(cfg.clone(), ledger, CliDriver::discover(None))
            .expect("scheduler");
        let mut deep_req = DispatchRequest::simple("analyze", CostTier::FreePool);
        deep_req.task_profile_key = Some("deep".into());
        assert_eq!(
            only_light.slot_filter_skip_reason(&deep_req, "lan-qwen35-4b", None),
            None
        );

        cfg.endpoints.push(EndpointConfig {
            id: "http-std".into(),
            family: "deepseek".into(),
            base_url: "https://example.invalid/v1".into(),
            model: "deepseek-chat".into(),
            cost_tier: CostTier::FreePool,
            ..EndpointConfig::default()
        });
        let with_std = PoolScheduler::with_cli_driver(
            cfg,
            PoolLedger::open_in_memory().expect("ledger"),
            CliDriver::discover(None),
        )
        .expect("scheduler");
        assert_eq!(
            with_std.slot_filter_skip_reason(&deep_req, "lan-qwen35-4b", None),
            Some("capability_tier_too_low:slot=light,required=deep".into())
        );

        let large_req = DispatchRequest::simple(
            "a".repeat(crate::cli_driver::CLI_READONLY_MAX_PROMPT_BYTES + 1),
            CostTier::FreePool,
        );
        assert_eq!(
            with_std.slot_filter_skip_reason(&large_req, "cli:slot-a", Some("slot-a")),
            Some("prompt_bytes_exceeded:65537>65536".into())
        );
        assert_eq!(
            with_std.slot_filter_skip_reason(&large_req, "http-std", None),
            None
        );
    }
}
