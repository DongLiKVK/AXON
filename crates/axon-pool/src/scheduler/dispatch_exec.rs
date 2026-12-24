use super::*;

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
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()?;
        let probes_snapshot = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let mut cands: Vec<OnlineSlotCandidate> = Vec::new();
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let (scoped_obs, global_obs) = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_scoped_slot_observations(&profile_key, self.online_policy.window_size, None)
            .unwrap_or_default();
        let total_dispatches = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .summary_counts()
            .map(|s| s.total_dispatches)
            .unwrap_or(0);
        let budget_ctx = req.budget.as_ref().map(|spec| {
            let mut avail = spec.initial_budget;
            let mut unk = 0u64;
            if let Ok(ledger) = self.ledger.lock()
                && let Ok(rows) = ledger.store().query_budget_rows(&spec.run_id)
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

        let mut free_candidates: Vec<(i32, u8, u8, String, ReadonlyCandidate<'_>)> = Vec::new();
        let mut paid_candidates: Vec<(CostTier, i32, String, &EndpointConfig)> = Vec::new();
        let mut ep_by_id: BTreeMap<String, &EndpointConfig> = BTreeMap::new();
        let mut cli_by_id: BTreeMap<String, &CliAccountConfig> = BTreeMap::new();
        for ep in &self.config.endpoints {
            let skip = self.skip_reason_for(ep, ceiling, req, &health, now_ms);
            ep_by_id.insert(ep.id.clone(), ep);
            let profile = build_slot_profile_from_split(
                &ep.id,
                Some(&profile_key),
                to_online_tier(ep.cost_tier),
                ep.rank,
                &map_observations(scoped_obs.get(&ep.id)),
                &map_observations(global_obs.get(&ep.id)),
                &to_health_snapshot(health.get(&ep.id)),
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(ep.max_output_tokens);
            cands.push(OnlineSlotCandidate {
                profile,
                eligible_now: skip.is_none(),
                skip_reason: skip.clone(),
            });
            if skip.is_some() {
                continue;
            }
            if ep.cost_tier == CostTier::FreePool {
                free_candidates.push((ep.rank, 0, 0, ep.id.clone(), ReadonlyCandidate::OpenAi(ep)));
            } else {
                paid_candidates.push((ep.cost_tier, ep.rank, ep.id.clone(), ep));
            }
        }
        if self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                let slot_id = format!("cli:{}", acc.account);
                let cli_skip =
                    self.cli_skip_reason_for(acc, req, &health, &probes_snapshot, now_ms);
                let eligible = cli_skip.is_none();
                cli_by_id.insert(slot_id.clone(), acc);
                let profile = build_slot_profile_from_split(
                    &slot_id,
                    Some(&profile_key),
                    OnlineCostTier::FreePool,
                    acc.rank,
                    &map_observations(scoped_obs.get(&slot_id)),
                    &map_observations(global_obs.get(&slot_id)),
                    &to_health_snapshot(health.get(&slot_id)),
                    now_ms,
                    &self.online_policy,
                )
                .with_max_output_tokens(acc.max_output_tokens);
                cands.push(OnlineSlotCandidate {
                    profile,
                    eligible_now: eligible,
                    skip_reason: cli_skip,
                });
                if !eligible {
                    continue;
                }
                let conserve_rank = probes_snapshot
                    .get(&acc.account)
                    .is_some_and(|p| p.budget_state == CliBudgetState::Conserve)
                    as u8;
                free_candidates.push((
                    acc.rank,
                    conserve_rank,
                    1,
                    acc.account.clone(),
                    ReadonlyCandidate::Cli(acc),
                ));
            }
        }
        free_candidates.sort_by(|a, b| (a.0, a.1, a.2, &a.3).cmp(&(b.0, b.1, b.2, &b.3)));
        paid_candidates.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));

        let decision_opt =
            (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback).then(|| {
                rank_online_slots(
                    &cands,
                    to_online_tier(req.max_cost_tier),
                    to_online_tier(self.config.policy.max_cost_tier),
                    budget_ctx.as_ref(),
                    total_dispatches,
                    &self.online_policy,
                )
            });

        let demoted_by_id: BTreeMap<String, bool> = cands
            .iter()
            .map(|c| (c.profile.slot_id.clone(), c.profile.capability_demoted))
            .collect();

        type RouteMeta = (String, String, String);
        let mut ordered: Vec<(ReadonlyCandidate<'_>, Option<RouteMeta>)> =
            if let Some(ref dec) = decision_opt {
                dec.ranked
                    .iter()
                    .filter_map(|r| {
                        let meta = (
                            r.reason.clone(),
                            dec.snapshot_sha256.clone(),
                            dec.compact_event_tag.clone(),
                        );
                        if let Some(ep) = ep_by_id.get(&r.slot_id) {
                            Some((ReadonlyCandidate::OpenAi(ep), Some(meta)))
                        } else {
                            cli_by_id
                                .get(&r.slot_id)
                                .map(|acc| (ReadonlyCandidate::Cli(acc), Some(meta)))
                        }
                    })
                    .collect()
            } else {
                free_candidates
                    .into_iter()
                    .map(|x| (x.4, None))
                    .chain(
                        paid_candidates
                            .into_iter()
                            .map(|x| (ReadonlyCandidate::OpenAi(x.3), None)),
                    )
                    .collect()
            };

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

        if ordered.is_empty() {
            drop(permit);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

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
                        req,
                        attempt_idx,
                        now_ms,
                        queue_wait_ms,
                        cancel,
                        route_meta,
                        observer.as_ref(),
                    );
                    attempt_idx += 1;
                    match res {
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
                ReadonlyCandidate::Cli(acc) => {
                    let res = self.try_cli_readonly_slot(
                        acc,
                        req,
                        &probes_snapshot,
                        attempt_idx,
                        queue_wait_ms,
                        cancel,
                        route_meta,
                        observer.as_ref(),
                    );
                    attempt_idx += 1;
                    match res {
                        Ok(Some(receipt)) => {
                            drop(permit);
                            return Ok(receipt);
                        }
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
        drop(permit);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all eligible endpoints and CLI accounts are busy".into())
        }))
    }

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
        let (health, scoped_obs, global_obs, total_dispatches, budget_ctx) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health()?;
            let (scoped, global) = ledger
                .load_scoped_slot_observations(&profile_key, self.online_policy.window_size, None)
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

        type RouteMeta = (String, String, String);
        let mut demoted_by_id: BTreeMap<String, bool> = BTreeMap::new();
        let mut ordered_accounts: Vec<(&CliAccountConfig, Option<RouteMeta>)> = if self
            .scheduling_mode
            == PoolSchedulingMode::OnlineFeedback
        {
            let mut cli_by_id: BTreeMap<String, &CliAccountConfig> = BTreeMap::new();
            let mut online_cands: Vec<OnlineSlotCandidate> = Vec::new();
            for acc in &self.config.cli_accounts {
                if acc.isolation.eq_ignore_ascii_case("readonly") {
                    continue;
                }
                let slot_id = format!("cli:{}", acc.account);
                cli_by_id.insert(slot_id.clone(), acc);
                let eligible = self.cli_account_eligible(acc, &health, &probes_snapshot, now_ms);
                let profile = build_slot_profile_from_split(
                    &slot_id,
                    Some(&profile_key),
                    OnlineCostTier::FreePool,
                    acc.rank,
                    &map_observations(scoped_obs.get(&slot_id)),
                    &map_observations(global_obs.get(&slot_id)),
                    &to_health_snapshot(health.get(&slot_id)),
                    now_ms,
                    &self.online_policy,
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
                budget_ctx.as_ref(),
                total_dispatches,
                &self.online_policy,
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
        } else {
            let mut candidates: Vec<(u8, i32, i64, &CliAccountConfig)> = Vec::new();
            for acc in &self.config.cli_accounts {
                if acc.isolation.eq_ignore_ascii_case("readonly") {
                    continue;
                }
                if !self.cli_account_eligible(acc, &health, &probes_snapshot, now_ms) {
                    continue;
                }
                let probe = probes_snapshot.get(&acc.account);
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
        };

        ordered_accounts.sort_by_key(|(acc, _)| {
            let slot_id = format!("cli:{}", acc.account);
            (
                demoted_by_id.get(&slot_id).copied().unwrap_or(false),
                self.cli_load_key(acc),
            )
        });

        if ordered_accounts.is_empty() {
            drop(permits);
            return Err(PoolError::NoEligibleEndpoint(
                "no healthy writer-capable CLI account available".into(),
            ));
        }

        let effective_ltask = logical_task_id
            .filter(|s| !s.trim().is_empty())
            .or_else(|| budget.map(|b| b.logical_task_id.as_str()));

        let mut last_err: Option<PoolError> = None;
        for (idx, (acc, route_owned)) in ordered_accounts.into_iter().enumerate() {
            let route_reason_opt = route_owned.as_ref().map(|m| m.0.as_str());
            let route_snap_opt = route_owned.as_ref().map(|m| m.1.as_str());
            let route_event_tag = route_owned.as_ref().map(|m| m.2.as_str()).unwrap_or("");
            let _slot_notify = SlotNotifyGuard(self);
            let guards = &self.cli_guards[&acc.account];
            let Ok(slot_permit) = guards.limiter.try_acquire() else {
                continue;
            };
            let Ok(is_probe) = guards.breaker.before_call() else {
                drop(slot_permit);
                continue;
            };
            let total_queue_wait_ms =
                queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);
            let probe = probes_snapshot.get(&acc.account);
            let budget_state = probe
                .map(|p| p.budget_state)
                .unwrap_or(CliBudgetState::Unknown);
            let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
            let preferred = model_override.unwrap_or(&acc.model);
            let model = pick_effective_cli_model(preferred, live_models, budget_state, true);
            let attempt_id = if idx == 0 {
                request_id.to_string()
            } else {
                format!("{request_id}-cli-{}", acc.account)
            };
            let slot_id = format!("cli:{}", acc.account);
            let secret_policy = self.config.policy.outbound_secret_policy;
            let scan = axon_security::l0_redact::scan_outbound_text(prompt, secret_policy);
            let redaction_hits = scan.hits as u32;
            let redaction_cats: Vec<String> =
                scan.categories.iter().map(|c| c.to_string()).collect();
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
                start.logical_task_id = effective_ltask;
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
                fin.timings.queue_wait_ms = total_queue_wait_ms;
                fin.timings.worktree_ms = worktree_ms;
                fin.redaction_hits = Some(redaction_hits);
                fin.redaction_categories = redaction_cats_csv.as_deref();
                fin.routing_reason = route_reason_opt;
                fin.routing_snapshot_sha256 = route_snap_opt;
                let _ = ledger.record_finish(&fin);
                drop(ledger);
                drop(slot_permit);
                drop(permits);
                return Err(PoolError::L0SecretBlocked {
                    hit_count: scan.hits,
                    categories: redaction_cats,
                });
            }
            let effective_prompt = scan.redacted_text.as_deref().unwrap_or(prompt);
            let kernel_attempt = if let Some(spec) = budget {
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
                    start.logical_task_id = effective_ltask;
                }
                start.redaction_hits = redaction_hits;
                start.redaction_categories = redaction_cats_csv.as_deref();
                start.routing_reason = route_reason_opt;
                start.routing_snapshot_sha256 = route_snap_opt;
                start.task_profile_key = Some(profile_key.as_str());
                ledger.record_start(&start)?;
            }

            let llm_t0 = Instant::now();
            let call = self.cli_driver.run_writer(
                &acc.account,
                &model,
                worktree_path,
                effective_prompt,
                timeout_ms.unwrap_or(270_000),
                cancel,
            );
            let llm_wait_ms = llm_t0.elapsed().as_millis() as u64;
            let finish_ms = wall_now_ms();
            let timings = StageTimings {
                queue_wait_ms: total_queue_wait_ms,
                worktree_ms,
                llm_wait_ms,
                ..StageTimings::default()
            };
            match call {
                Ok(res) if res.ok && !res.text.trim().is_empty() => {
                    guards.breaker.record_success();
                    self.update_cli_probe_after_run(&acc.account, &res);
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let mut fin = DispatchFinish::minimal(
                        &attempt_id,
                        "completed",
                        res.elapsed_ms,
                        finish_ms,
                    );
                    fin.timings = timings;
                    fin.routing_reason = route_reason_opt;
                    fin.routing_snapshot_sha256 = route_snap_opt;
                    ledger.record_finish(&fin)?;
                    if let Some(ref ka) = kernel_attempt {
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
                    ledger.record_slot_ok(&slot_id, finish_ms)?;
                    drop(ledger);
                    drop(slot_permit);
                    drop(permits);
                    return Ok(DispatchReceipt {
                        request_id: attempt_id,
                        slot_id,
                        family: "gemini".into(),
                        model: res.model,
                        cost_tier: CostTier::FreePool,
                        text: res.text,
                        finish_reason: "stop".into(),
                        usage: UsageReport::unknown(
                            "CLI subscription quota; token billing unknown",
                        ),
                        latency_ms: res.elapsed_ms,
                        run_id: kernel_attempt.as_ref().map(|ka| ka.run_id.clone()),
                        logical_task_id: kernel_attempt
                            .as_ref()
                            .map(|ka| ka.logical_task_id.clone())
                            .or_else(|| effective_ltask.map(str::to_string)),
                        attempt_id: kernel_attempt.as_ref().map(|ka| ka.attempt_id.clone()),
                        reservation_id: kernel_attempt.as_ref().map(|ka| ka.reservation_id.clone()),
                        prefix_hash: None,
                        prefix_bytes: 0,
                        redaction_hits,
                        redaction_categories: redaction_cats_csv,
                        routing_reason: route_reason_opt.map(str::to_string),
                        routing_snapshot_sha256: route_snap_opt.map(str::to_string),
                        timings,
                        writer_turns: None,
                        verify_passed: None,
                    });
                }
                Ok(res) if res.ok => {
                    let err_code = "empty_receipt";
                    self.record_cli_failure(
                        &slot_id,
                        &acc.account,
                        &attempt_id,
                        guards,
                        is_probe,
                        "empty_output",
                        err_code,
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
                            "empty receipt from cli writer slot".to_string()
                        } else {
                            format!("empty receipt from cli writer slot {route_event_tag}")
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
                    last_err = Some(PoolError::EmptyOutput { slot_id });
                    drop(slot_permit);
                    if res.submitted {
                        break;
                    }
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
                            format!("cli writer error: {err_code}")
                        } else {
                            format!("cli writer error: {err_code} {route_event_tag}")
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
                    let submitted = res.submitted;
                    last_err = Some(PoolError::CliDriver(format!("{}: {err_code}", acc.account)));
                    drop(slot_permit);
                    // Never resubmit a writer turn on a second account if the turn was already submitted.
                    if submitted {
                        break;
                    }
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
                        fin.routing_reason = route_reason_opt;
                        fin.routing_snapshot_sha256 = route_snap_opt;
                        let _ = ledger.record_finish(&fin);
                        if let Some(ref ka) = kernel_attempt {
                            let summary = if route_event_tag.is_empty() {
                                "cli_invalid_request".to_string()
                            } else {
                                format!("cli_invalid_request {route_event_tag}")
                            };
                            let _ = release_kernel_attempt(&mut ledger, ka, &summary, finish_ms);
                        }
                        drop(slot_permit);
                        drop(permits);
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
                            format!("cli writer failed: {err_code}")
                        } else {
                            format!("cli writer failed: {err_code} {route_event_tag}")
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
                    let stop = matches!(err, PoolError::Cancelled | PoolError::Timeout);
                    last_err = Some(err);
                    drop(slot_permit);
                    if stop {
                        break;
                    }
                }
            }
        }
        drop(permits);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all writer-capable CLI accounts are busy".into())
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
