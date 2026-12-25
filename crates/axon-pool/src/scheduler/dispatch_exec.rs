use super::*;

#[path = "dispatch_cli_writer.rs"]
mod dispatch_cli_writer;

pub(super) type RouteMeta = (String, String, String);
type ScopedObservations = BTreeMap<String, Vec<crate::ledger::SlotObservation>>;
type FreeReadonlyEntry<'a> = (i32, u8, u8, String, ReadonlyCandidate<'a>);
type PaidReadonlyEntry<'a> = (CostTier, i32, String, &'a EndpointConfig);

pub(super) struct RoutingLedgerSnapshot {
    pub(super) health: BTreeMap<String, SlotHealth>,
    pub(super) scoped_obs: ScopedObservations,
    pub(super) global_obs: ScopedObservations,
    pub(super) total_dispatches: u64,
    pub(super) budget_ctx: Option<OnlineBudgetContext>,
    pub(super) probes_snapshot: BTreeMap<String, CliAccountProbe>,
}

struct ReadonlyCandidatePool<'a> {
    cands: Vec<OnlineSlotCandidate>,
    free_candidates: Vec<FreeReadonlyEntry<'a>>,
    paid_candidates: Vec<PaidReadonlyEntry<'a>>,
    ep_by_id: BTreeMap<String, &'a EndpointConfig>,
    cli_by_id: BTreeMap<String, &'a CliAccountConfig>,
}

struct ReadonlyAttemptCtx<'a> {
    req: &'a DispatchRequest,
    probes_snapshot: &'a BTreeMap<String, CliAccountProbe>,
    now_ms: u64,
    queue_wait_ms: u64,
    cancel: &'a AtomicBool,
    observer: Option<&'a DispatchLiveCallback>,
}

impl PoolScheduler {
    /// Dispatch a read-only request across free OpenAI endpoints and CLI accounts (and paid tiers only if authorized).
    pub fn dispatch_readonly(
        &self,
        req: &DispatchRequest,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        let global_permit = self.global_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("global concurrency limit reached".into())
        })?;
        let permit = ReadonlyPermit {
            _global_permit: global_permit,
            _notify: SlotNotifyGuard(self),
        };
        self.dispatch_readonly_with_permit(req, permit, 0, cancel)
    }

    /// Dispatch a read-only request using a pre-reserved [`ReadonlyPermit`].
    pub fn dispatch_readonly_with_permit(
        &self,
        req: &DispatchRequest,
        permit: ReadonlyPermit<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_readonly_with_permit_and_observer(req, permit, queue_wait_ms, cancel, None)
    }

    /// Dispatch a read-only request using a pre-reserved [`ReadonlyPermit`] and an optional live observer.
    pub fn dispatch_readonly_with_permit_and_observer(
        &self,
        req: &DispatchRequest,
        permit: ReadonlyPermit<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
        observer: Option<DispatchLiveCallback>,
    ) -> Result<DispatchReceipt, PoolError> {
        if req.family.is_some() || !req.required_capabilities.is_empty() {
            return self.dispatch_openai_with_permit_and_observer(
                req,
                permit,
                queue_wait_ms,
                cancel,
                observer,
            );
        }
        if let Some(ref cb) = observer {
            cb(DispatchLiveEvent::Stage {
                stage: "probing_slots",
                detail: None,
            });
        }
        // Opportunistically refresh CLI probe cache once per TTL; never block OpenAI fallback on probe error.
        let _ = self.probe_cli_if_needed(false, cancel);

        let now_ms = wall_now_ms();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let snapshot = self.load_routing_ledger_snapshot(&profile_key, req.budget.as_ref())?;
        let ordered = self.rank_readonly_candidates(req, &profile_key, ceiling, now_ms, &snapshot);

        if ordered.is_empty() {
            drop(permit);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

        let ctx = ReadonlyAttemptCtx {
            req,
            probes_snapshot: &snapshot.probes_snapshot,
            now_ms,
            queue_wait_ms,
            cancel,
            observer: observer.as_ref(),
        };
        let result = self.execute_readonly_attempts(ordered, &ctx);
        drop(permit);
        result
    }

    pub(super) fn load_routing_ledger_snapshot(
        &self,
        profile_key: &str,
        budget: Option<&DispatchBudgetSpec>,
    ) -> Result<RoutingLedgerSnapshot, PoolError> {
        let (health, scoped_obs, global_obs, total_dispatches, budget_ctx) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health()?;
            let (scoped, global) = ledger
                .load_scoped_slot_observations(profile_key, self.online_policy.window_size, None)
                .unwrap_or_default();
            let total = ledger
                .summary_counts()
                .map(|s| s.total_dispatches)
                .unwrap_or(0);
            let bctx = budget.map(|spec| {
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
        let probes_snapshot = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();
        Ok(RoutingLedgerSnapshot {
            health,
            scoped_obs,
            global_obs,
            total_dispatches,
            budget_ctx,
            probes_snapshot,
        })
    }

    fn collect_readonly_openai_candidates<'a>(
        &'a self,
        req: &DispatchRequest,
        profile_key: &str,
        ceiling: CostTier,
        now_ms: u64,
        snapshot: &RoutingLedgerSnapshot,
        pool: &mut ReadonlyCandidatePool<'a>,
    ) {
        for ep in &self.config.endpoints {
            let skip = self.skip_reason_for(ep, ceiling, req, &snapshot.health, now_ms);
            pool.ep_by_id.insert(ep.id.clone(), ep);
            let profile = build_slot_profile_from_split(
                &ep.id,
                Some(profile_key),
                to_online_tier(ep.cost_tier),
                ep.rank,
                &map_observations(snapshot.scoped_obs.get(&ep.id)),
                &map_observations(snapshot.global_obs.get(&ep.id)),
                &to_health_snapshot(snapshot.health.get(&ep.id)),
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(ep.max_output_tokens);
            pool.cands.push(OnlineSlotCandidate {
                profile,
                eligible_now: skip.is_none(),
                skip_reason: skip.clone(),
            });
            if skip.is_some() {
                continue;
            }
            if ep.cost_tier == CostTier::FreePool {
                pool.free_candidates.push((
                    ep.rank,
                    0,
                    0,
                    ep.id.clone(),
                    ReadonlyCandidate::OpenAi(ep),
                ));
            } else {
                pool.paid_candidates
                    .push((ep.cost_tier, ep.rank, ep.id.clone(), ep));
            }
        }
    }

    fn collect_readonly_cli_candidates<'a>(
        &'a self,
        req: &DispatchRequest,
        profile_key: &str,
        now_ms: u64,
        snapshot: &RoutingLedgerSnapshot,
        pool: &mut ReadonlyCandidatePool<'a>,
    ) {
        if !self.cli_driver.is_available() {
            return;
        }
        for acc in &self.config.cli_accounts {
            let slot_id = format!("cli:{}", acc.account);
            let cli_skip = self.cli_skip_reason_for(
                acc,
                req,
                &snapshot.health,
                &snapshot.probes_snapshot,
                now_ms,
            );
            let eligible = cli_skip.is_none();
            pool.cli_by_id.insert(slot_id.clone(), acc);
            let profile = build_slot_profile_from_split(
                &slot_id,
                Some(profile_key),
                OnlineCostTier::FreePool,
                acc.rank,
                &map_observations(snapshot.scoped_obs.get(&slot_id)),
                &map_observations(snapshot.global_obs.get(&slot_id)),
                &to_health_snapshot(snapshot.health.get(&slot_id)),
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(acc.max_output_tokens);
            pool.cands.push(OnlineSlotCandidate {
                profile,
                eligible_now: eligible,
                skip_reason: cli_skip,
            });
            if !eligible {
                continue;
            }
            let conserve_rank = snapshot
                .probes_snapshot
                .get(&acc.account)
                .is_some_and(|p| p.budget_state == CliBudgetState::Conserve)
                as u8;
            pool.free_candidates.push((
                acc.rank,
                conserve_rank,
                1,
                acc.account.clone(),
                ReadonlyCandidate::Cli(acc),
            ));
        }
    }

    fn rank_readonly_candidates<'a>(
        &'a self,
        req: &DispatchRequest,
        profile_key: &str,
        ceiling: CostTier,
        now_ms: u64,
        snapshot: &RoutingLedgerSnapshot,
    ) -> Vec<(ReadonlyCandidate<'a>, Option<RouteMeta>)> {
        let mut pool = ReadonlyCandidatePool {
            cands: Vec::new(),
            free_candidates: Vec::new(),
            paid_candidates: Vec::new(),
            ep_by_id: BTreeMap::new(),
            cli_by_id: BTreeMap::new(),
        };
        self.collect_readonly_openai_candidates(
            req,
            profile_key,
            ceiling,
            now_ms,
            snapshot,
            &mut pool,
        );
        self.collect_readonly_cli_candidates(req, profile_key, now_ms, snapshot, &mut pool);

        pool.free_candidates
            .sort_by(|a, b| (a.0, a.1, a.2, &a.3).cmp(&(b.0, b.1, b.2, &b.3)));
        pool.paid_candidates
            .sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));

        let decision_opt =
            (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback).then(|| {
                rank_online_slots(
                    &pool.cands,
                    to_online_tier(req.max_cost_tier),
                    to_online_tier(self.config.policy.max_cost_tier),
                    snapshot.budget_ctx.as_ref(),
                    snapshot.total_dispatches,
                    &self.online_policy,
                )
            });
        let demoted_by_id: BTreeMap<String, bool> = pool
            .cands
            .iter()
            .map(|c| (c.profile.slot_id.clone(), c.profile.capability_demoted))
            .collect();

        let mut ordered = self.order_readonly_candidates(pool, decision_opt.as_ref());
        ordered.sort_by_key(|(candidate, _)| match candidate {
            ReadonlyCandidate::OpenAi(ep) => (
                demoted_by_id.get(&ep.id).copied().unwrap_or(false),
                ep.cost_tier,
                self.openai_load_key(ep),
            ),
            ReadonlyCandidate::Cli(acc) => {
                let slot_id = format!("cli:{}", acc.account);
                (
                    demoted_by_id.get(&slot_id).copied().unwrap_or(false),
                    CostTier::FreePool,
                    self.cli_load_key(acc),
                )
            }
        });
        ordered
    }

    fn order_readonly_candidates<'a>(
        &self,
        pool: ReadonlyCandidatePool<'a>,
        decision_opt: Option<&OnlineRoutingDecision>,
    ) -> Vec<(ReadonlyCandidate<'a>, Option<RouteMeta>)> {
        if let Some(dec) = decision_opt {
            dec.ranked
                .iter()
                .filter_map(|r| {
                    let meta = (
                        r.reason.clone(),
                        dec.snapshot_sha256.clone(),
                        dec.compact_event_tag.clone(),
                    );
                    if let Some(ep) = pool.ep_by_id.get(&r.slot_id) {
                        Some((ReadonlyCandidate::OpenAi(ep), Some(meta)))
                    } else {
                        pool.cli_by_id
                            .get(&r.slot_id)
                            .map(|acc| (ReadonlyCandidate::Cli(acc), Some(meta)))
                    }
                })
                .collect()
        } else {
            pool.free_candidates
                .into_iter()
                .map(|x| (x.4, None))
                .chain(
                    pool.paid_candidates
                        .into_iter()
                        .map(|x| (ReadonlyCandidate::OpenAi(x.3), None)),
                )
                .collect()
        }
    }

    fn execute_readonly_attempts(
        &self,
        ordered: Vec<(ReadonlyCandidate<'_>, Option<RouteMeta>)>,
        ctx: &ReadonlyAttemptCtx<'_>,
    ) -> Result<DispatchReceipt, PoolError> {
        let mut last_err: Option<PoolError> = None;
        let mut attempt_idx = 0usize;

        for (candidate, route_owned) in ordered {
            let route_meta = route_owned
                .as_ref()
                .map(|(r, s, t)| (r.as_str(), s.as_str(), t.as_str()));
            match candidate {
                ReadonlyCandidate::OpenAi(ep) => {
                    let res = self.try_openai_slot_with_route(
                        ep,
                        ctx.req,
                        attempt_idx,
                        ctx.now_ms,
                        ctx.queue_wait_ms,
                        ctx.cancel,
                        route_meta,
                        ctx.observer,
                    );
                    attempt_idx += 1;
                    match res {
                        Ok(Some(receipt)) => return Ok(receipt),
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
                ReadonlyCandidate::Cli(acc) => {
                    let res = self.try_cli_readonly_slot(
                        acc,
                        ctx.req,
                        ctx.probes_snapshot,
                        attempt_idx,
                        ctx.queue_wait_ms,
                        ctx.cancel,
                        route_meta,
                        ctx.observer,
                    );
                    attempt_idx += 1;
                    match res {
                        Ok(Some(receipt)) => return Ok(receipt),
                        Ok(None) => continue,
                        Err(err) => {
                            // Never silently forward secret-rejected prompts to another backend.
                            let stop = matches!(
                                err,
                                PoolError::Cancelled | PoolError::L0SecretBlocked { .. }
                            ) || matches!(&err, PoolError::InvalidRequest(m) if m.contains("secret"));
                            last_err = Some(err);
                            if stop {
                                break;
                            }
                        }
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all eligible endpoints and CLI accounts are busy".into())
        }))
    }

    /// Dispatch a single OpenAI-compatible request with hard cost gating and circuit failover.
    pub fn dispatch_openai(
        &self,
        req: &DispatchRequest,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        let global_permit = self.global_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("global concurrency limit reached".into())
        })?;
        let permit = ReadonlyPermit {
            _global_permit: global_permit,
            _notify: SlotNotifyGuard(self),
        };
        self.dispatch_openai_with_permit(req, permit, 0, cancel)
    }

    /// Dispatch a single OpenAI-compatible request using a pre-reserved [`ReadonlyPermit`].
    pub fn dispatch_openai_with_permit(
        &self,
        req: &DispatchRequest,
        permit: ReadonlyPermit<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_openai_with_permit_and_observer(req, permit, queue_wait_ms, cancel, None)
    }

    /// Dispatch a single OpenAI-compatible request using a pre-reserved [`ReadonlyPermit`] and an optional live observer.
    pub fn dispatch_openai_with_permit_and_observer(
        &self,
        req: &DispatchRequest,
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
                "no healthy endpoint within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

        let mut last_err: Option<PoolError> = None;
        for (idx, ep) in candidates.into_iter().enumerate() {
            let route_meta = decision_opt.as_ref().and_then(|dec| {
                dec.ranked.iter().find(|r| r.slot_id == ep.id).map(|r| {
                    (
                        r.reason.as_str(),
                        dec.snapshot_sha256.as_str(),
                        dec.compact_event_tag.as_str(),
                    )
                })
            });
            match self.try_openai_slot_with_route(
                ep,
                req,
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
            PoolError::NoEligibleEndpoint("all eligible endpoints are currently busy".into())
        }))
    }
}
