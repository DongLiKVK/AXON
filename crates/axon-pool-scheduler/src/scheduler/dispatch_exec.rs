use super::*;

#[path = "dispatch_cli_writer.rs"]
mod dispatch_cli_writer;

pub(super) type RouteMeta = (String, String, String);
type ScopedObservations = BTreeMap<String, Vec<axon_pool_transport::ledger::SlotObservation>>;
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
    pub(super) fn readonly_overflow_non_cli(
        req: &DispatchRequest,
        pending_non_cli: usize,
        free_openai: usize,
    ) -> usize {
        if req
            .slot_id
            .as_deref()
            .is_some_and(|s| s.starts_with("cli:"))
        {
            0
        } else {
            pending_non_cli.saturating_sub(free_openai)
        }
    }

    pub(crate) fn has_warm_cli_probes(&self) -> bool {
        self.cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probed_at_ms
            > 0
    }

    /// Wake waiters sleeping on turn/queue changes without advancing the slot-release epoch.
    pub fn wake_waiters_same_epoch(&self) {
        let _guard = self
            .slot_notify_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.slot_notify_cv.notify_all();
    }

    /// Wait until either `slot_notify_epoch` changes, a same-epoch wakeup fires, or `timeout` elapses.
    pub fn wait_for_slot_or_turn(&self, observed_epoch: u64, timeout: Duration) -> u64 {
        let guard = self
            .slot_notify_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if *guard != observed_epoch {
            return *guard;
        }
        let (guard, _) = self
            .slot_notify_cv
            .wait_timeout(guard, timeout)
            .unwrap_or_else(|e| e.into_inner());
        *guard
    }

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
        let pinned_non_cli = req
            .slot_id
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty() && !s.starts_with("cli:"));
        if !pinned_non_cli && !self.has_warm_cli_probes() {
            let _ = self.probe_cli_if_needed(false, cancel);
        }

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
        let online_policy = self.effective_online_policy();
        let (health, scoped_obs, global_obs, total_dispatches, budget_ctx) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health()?;
            let (scoped, global) = ledger
                .load_scoped_slot_observations(profile_key, online_policy.window_size, None)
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
                &self.effective_online_policy(),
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
                &self.effective_online_policy(),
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

    fn readonly_sort_key(
        &self,
        candidate: &ReadonlyCandidate<'_>,
        prof_map: &BTreeMap<&str, &SlotProfile>,
        online_meta: &BTreeMap<&str, (i64, bool)>,
        snapshot: &RoutingLedgerSnapshot,
    ) -> crate::scheduler_writer_policy::ReadonlyFastLaneSortKey {
        match candidate {
            ReadonlyCandidate::OpenAi(ep) => {
                let prof = prof_map.get(ep.id.as_str()).copied();
                let (online_score, is_recovery_probe) = online_meta
                    .get(ep.id.as_str())
                    .copied()
                    .unwrap_or((0, false));
                let sc = snapshot
                    .scoped_obs
                    .get(&ep.id)
                    .map_or(&[][..], Vec::as_slice);
                let gl = snapshot
                    .global_obs
                    .get(&ep.id)
                    .map_or(&[][..], Vec::as_slice);
                let consec = snapshot
                    .health
                    .get(&ep.id)
                    .map_or(0, |h| h.consecutive_failures);
                let (demoted, soft_degraded) = prof.map_or((false, consec >= 2), |p| {
                    (
                        p.capability_demoted || !p.is_protocol_healthy(),
                        crate::scheduler_writer_policy::evaluate_writer_slot_efficiency(
                            p, sc, gl, consec,
                        )
                        .soft_degraded,
                    )
                });
                let (saturated, load_permille) = self.openai_load_key(ep);
                let is_local_or_lan = is_loopback_host(&ep.base_url)
                    || ep.allow_private_network
                    || ep.capabilities.iter().any(|c| {
                        c.eq_ignore_ascii_case("local-gpu") || c.eq_ignore_ascii_case("fast-bulk")
                    });
                let is_fast_http = axon_pool_transport::slot_profile::is_fast_readonly_latency(
                    prof.and_then(|p| p.latency_p95_ms),
                    is_local_or_lan,
                );
                let tail_demoted = prof.is_some_and(|p| p.tail_demoted) && !is_recovery_probe;
                crate::scheduler_writer_policy::ReadonlyFastLaneSortKey {
                    demoted,
                    soft_degraded,
                    cost_tier: ep.cost_tier,
                    lane_tier: crate::scheduler_writer_policy::readonly_lane_tier(
                        true,
                        is_fast_http,
                        saturated,
                    ),
                    tail_demoted,
                    load_permille,
                    neg_online_score: -online_score,
                }
            }
            ReadonlyCandidate::Cli(acc) => {
                let slot_id = format!("cli:{}", acc.account);
                let prof = prof_map.get(slot_id.as_str()).copied();
                let (online_score, is_recovery_probe) = online_meta
                    .get(slot_id.as_str())
                    .copied()
                    .unwrap_or((0, false));
                let sc = snapshot
                    .scoped_obs
                    .get(&slot_id)
                    .map_or(&[][..], Vec::as_slice);
                let gl = snapshot
                    .global_obs
                    .get(&slot_id)
                    .map_or(&[][..], Vec::as_slice);
                let consec = snapshot
                    .health
                    .get(&slot_id)
                    .map_or(0, |h| h.consecutive_failures);
                let (demoted, soft_degraded) = prof.map_or((false, consec >= 2), |p| {
                    (
                        p.capability_demoted || !p.is_protocol_healthy(),
                        crate::scheduler_writer_policy::evaluate_writer_slot_efficiency(
                            p, sc, gl, consec,
                        )
                        .soft_degraded,
                    )
                });
                let (saturated, load_permille) = self.cli_load_key(acc);
                let tail_demoted = prof.is_some_and(|p| p.tail_demoted) && !is_recovery_probe;
                crate::scheduler_writer_policy::ReadonlyFastLaneSortKey {
                    demoted,
                    soft_degraded,
                    cost_tier: CostTier::FreePool,
                    lane_tier: crate::scheduler_writer_policy::readonly_lane_tier(
                        false, false, saturated,
                    ),
                    tail_demoted,
                    load_permille,
                    neg_online_score: -online_score,
                }
            }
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

        let has_slot_pin = req
            .slot_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        let decision_opt = (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback
            && !has_slot_pin)
            .then(|| {
                rank_online_slots(
                    &pool.cands,
                    to_online_tier(req.max_cost_tier),
                    to_online_tier(self.config.policy.max_cost_tier),
                    snapshot.budget_ctx.as_ref(),
                    snapshot.total_dispatches,
                    &self.effective_online_policy(),
                )
            });
        let cands = std::mem::take(&mut pool.cands);
        let prof_map: BTreeMap<&str, &SlotProfile> = cands
            .iter()
            .map(|c| (c.profile.slot_id.as_str(), &c.profile))
            .collect();

        let online_meta: BTreeMap<&str, (i64, bool)> = decision_opt
            .as_ref()
            .map(|dec| {
                dec.ranked
                    .iter()
                    .map(|r| {
                        (
                            r.slot_id.as_str(),
                            (r.score, r.reason.starts_with("tail_recovery_probe ")),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();

        let mut ordered = self.order_readonly_candidates(pool, decision_opt.as_ref());
        ordered.sort_by_key(|(candidate, _)| {
            self.readonly_sort_key(candidate, &prof_map, &online_meta, snapshot)
        });
        if !has_slot_pin && ordered.len() >= 2 {
            let seed = axon_pool_transport::burst_rotation::resolve_burst_rotation_seed(
                req.effective_logical_task_id(),
            );
            axon_pool_transport::burst_rotation::rotate_equivalent_prefix(
                &mut ordered,
                seed,
                |(c, _)| self.readonly_sort_key(c, &prof_map, &online_meta, snapshot),
            );
        }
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
                    if self.failure_domain_skip_reason(ep, wall_now_ms()).is_some() {
                        continue;
                    }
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
                            let stop =
                                matches!(
                                    err,
                                    PoolError::Cancelled | PoolError::L0SecretBlocked { .. }
                                ) || ctx.req.budget.as_ref().is_some_and(|spec| {
                                    self.is_budget_reconciliation_pending(spec)
                                });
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
                            ) || matches!(&err, PoolError::InvalidRequest(m) if m.contains("secret"))
                                || ctx.req.budget.as_ref().is_some_and(|spec| {
                                    self.is_budget_reconciliation_pending(spec)
                                });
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
            if self.failure_domain_skip_reason(ep, wall_now_ms()).is_some() {
                continue;
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_paid_slot_returns_authorized_candidate_without_auto_escalation() {
        let mut cfg = PoolConfig::default();
        cfg.policy.max_cost_tier = CostTier::PaidLow;
        cfg.endpoints.push(EndpointConfig {
            id: "relay-axon-audit-ctrl".into(),
            enabled: true,
            family: "openai".into(),
            base_url: "https://example.invalid/v1".into(),
            api_key_env: None,
            model: "gpt-4o-mini".into(),
            cost_tier: CostTier::PaidLow,
            ..EndpointConfig::default()
        });

        let sched = PoolScheduler::with_cli_driver(
            cfg,
            PoolLedger::open_in_memory().unwrap(),
            CliDriver::discover(None),
        )
        .unwrap();
        let now_ms = wall_now_ms();
        let profile_key = TASK_PROFILE_READONLY;
        let snapshot = sched
            .load_routing_ledger_snapshot(profile_key, None)
            .unwrap();

        let unpinned_req = DispatchRequest::simple("hi", CostTier::PaidLow);
        let unpinned_ceiling = unpinned_req
            .max_cost_tier
            .min(sched.config.policy.max_cost_tier);
        let unpinned = sched.rank_readonly_candidates(
            &unpinned_req,
            profile_key,
            unpinned_ceiling,
            now_ms,
            &snapshot,
        );
        assert!(
            unpinned.is_empty(),
            "unpinned request must not auto-escalate to paid_low"
        );

        let mut pinned_req = DispatchRequest::simple("hi", CostTier::PaidLow);
        pinned_req.slot_id = Some("relay-axon-audit-ctrl".into());
        let pinned_ceiling = pinned_req
            .max_cost_tier
            .min(sched.config.policy.max_cost_tier);
        let pinned = sched.rank_readonly_candidates(
            &pinned_req,
            profile_key,
            pinned_ceiling,
            now_ms,
            &snapshot,
        );
        assert_eq!(pinned.len(), 1);
        match &pinned[0].0 {
            ReadonlyCandidate::OpenAi(ep) => assert_eq!(ep.id, "relay-axon-audit-ctrl"),
            ReadonlyCandidate::Cli(_) => panic!("expected OpenAi candidate"),
        }

        let mut blocked_req = DispatchRequest::simple("hi", CostTier::FreePool);
        blocked_req.slot_id = Some("relay-axon-audit-ctrl".into());
        let blocked_ceiling = blocked_req
            .max_cost_tier
            .min(sched.config.policy.max_cost_tier);
        let blocked = sched.rank_readonly_candidates(
            &blocked_req,
            profile_key,
            blocked_ceiling,
            now_ms,
            &snapshot,
        );
        assert!(
            blocked.is_empty(),
            "pinned paid_low slot must still be blocked when max_cost_tier=free_pool"
        );
    }
}
