//! Unified constrained writer dispatch across HTTP tool-calling endpoints and CLI accounts.

#[path = "scheduler_writer_bon.rs"]
pub mod bon;
#[path = "scheduler_writer_cli.rs"]
mod cli_exec;
#[path = "scheduler_writer_http.rs"]
mod http_exec;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use axon_core::sha256_hex;
use axon_provider::ChatMessage;
use axon_router::{
    OnlineBudgetContext, OnlineCostTier, OnlineSlotCandidate, build_slot_profile_from_split,
    normalize_task_profile_key, rank_online_slots,
};

use crate::scheduler::{
    ActiveKernelAttempt, DispatchLiveCallback, DispatchLiveEvent, DispatchReceipt, DispatchRequest,
    PoolScheduler, PoolSchedulingMode, SlotGuards, WriterDispatchRequest, WriterPermits,
    finalize_kernel_attempt, map_observations, release_kernel_attempt, reserve_kernel_attempt,
    to_health_snapshot, to_online_tier, wall_now_ms,
};
use crate::scheduler_writer_policy::{
    BreakerAction, KernelSettlementAction, NegativeResultAction, WriterCandidateSortKey,
    WriterHealthSortKey, evaluate_writer_slot_efficiency, is_cli_family_allowed,
    prefers_http_writer_fast_lane, rank_writer_candidate_indices,
};
use axon_pool_transport::PoolError;
use axon_pool_transport::cli_driver::CliAccountProbe;
use axon_pool_transport::config::{CliAccountConfig, CostTier, EndpointConfig};
use axon_pool_transport::ledger::{
    DispatchStart, NewNegativeResult, PoolLedger, SlotHealth, SlotObservation,
};

pub(super) const DEFAULT_VERIFY_TIMEOUT_MS: u64 = 120_000;
pub(super) const MIN_HTTP_WRITER_TIMEOUT_MS: u64 = 120_000;
pub(super) const DEFAULT_CLI_WRITER_TIMEOUT_MS: u64 = 270_000;

impl WriterDispatchRequest {
    pub fn simple(
        request_id: impl Into<String>,
        prompt: impl Into<String>,
        owned_files: Vec<String>,
        max_cost_tier: CostTier,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            prompt: prompt.into(),
            owned_files,
            max_cost_tier,
            model: None,
            family: None,
            slot_id: None,
            max_tokens: None,
            min_output_tokens: None,
            exclude_slots: Vec::new(),
            exclude_models: Vec::new(),
            exclude_families: Vec::new(),
            timeout_ms: None,
            verify_command: None,
            verify_timeout_ms: None,
            cargo_target_dir: None,
            reference_files: Vec::new(),
            max_turns: None,
            logical_task_id: None,
            budget: None,
            task_profile_key: None,
            task_kind: None,
            min_capability: None,
            best_of_n: 1,
            bon_strategy: bon::WriterBonStrategy::FirstPass,
        }
    }

    pub fn to_filter_request(&self) -> DispatchRequest {
        DispatchRequest {
            request_id: self.request_id.clone(),
            messages: vec![ChatMessage {
                role: "user".into(),
                content: self.prompt.clone(),
            }],
            model: self.model.clone(),
            family: self.family.clone(),
            slot_id: self.slot_id.clone(),
            required_capabilities: Vec::new(),
            max_cost_tier: self.max_cost_tier,
            max_tokens: self.max_tokens,
            min_output_tokens: self.min_output_tokens,
            allow_truncated: false,
            exclude_slots: self.exclude_slots.clone(),
            exclude_models: self.exclude_models.clone(),
            exclude_families: self.exclude_families.clone(),
            timeout_ms: self.timeout_ms,
            logical_task_id: self.logical_task_id.clone(),
            budget: self.budget.clone(),
            task_profile_key: self.task_profile_key.clone(),
            task_kind: self.task_kind.clone(),
            min_capability: self.min_capability,
            best_of_n: self.best_of_n.max(1),
        }
    }

    pub fn effective_task_profile_key(&self) -> String {
        normalize_task_profile_key(
            self.task_profile_key
                .as_deref()
                .unwrap_or_else(|| axon_router::infer_writer_task_profile_key(&self.owned_files)),
        )
    }

    pub fn effective_logical_task_id(&self) -> Option<&str> {
        self.logical_task_id
            .as_deref()
            .or_else(|| self.budget.as_ref().map(|b| b.logical_task_id.as_str()))
    }
}

pub(super) type RouteMeta = (String, String, String);

#[derive(Debug)]
enum WriterCandidate<'a> {
    Http(&'a EndpointConfig),
    Cli(&'a CliAccountConfig),
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RouteMetaRef<'a> {
    pub(super) reason: Option<&'a str>,
    pub(super) snapshot_sha256: Option<&'a str>,
    pub(super) event_tag: &'a str,
}

impl<'a> RouteMetaRef<'a> {
    fn from_owned(meta: Option<&'a RouteMeta>) -> Self {
        match meta {
            Some((reason, snap, tag)) => Self {
                reason: Some(reason.as_str()),
                snapshot_sha256: Some(snap.as_str()),
                event_tag: tag.as_str(),
            },
            None => Self::default(),
        }
    }
}

pub(super) struct WriterDispatchContext<'a> {
    pub(super) phase_token_limit: Option<u64>,
    pub(super) req: &'a WriterDispatchRequest,
    pub(super) worktree_path: &'a Path,
    pub(super) base_head: &'a str,
    pub(super) worktree_ms: u64,
    pub(super) queue_wait_ms: u64,
    pub(super) queue_t0: Instant,
    pub(super) ceiling: CostTier,
    pub(super) profile_key: String,
    pub(super) effective_ltask: Option<&'a str>,
    pub(super) cancel: &'a AtomicBool,
    pub(super) observer: Option<DispatchLiveCallback>,
}

impl WriterDispatchContext<'_> {
    pub(super) fn total_queue_wait_ms(&self) -> u64 {
        self.queue_wait_ms
            .saturating_add(self.queue_t0.elapsed().as_millis() as u64)
    }

    pub(super) fn emit_stage(&self, stage: &'static str) {
        if let Some(ref cb) = self.observer {
            cb(DispatchLiveEvent::Stage {
                stage,
                detail: None,
            });
        }
    }
}

struct WriterRoutingState {
    health: BTreeMap<String, SlotHealth>,
    scoped_obs: BTreeMap<String, Vec<SlotObservation>>,
    global_obs: BTreeMap<String, Vec<SlotObservation>>,
    total_dispatches: u64,
    budget_ctx: Option<OnlineBudgetContext>,
    probes_snapshot: BTreeMap<String, CliAccountProbe>,
    now_ms: u64,
}

pub(super) enum CandidateOutcome {
    Completed(Box<DispatchReceipt>),
    Continue(PoolError),
    Stop(PoolError),
}

impl PoolScheduler {
    /// Execute an isolated workspace writer turn across eligible HTTP tool-calling endpoints
    /// and writer-capable CLI accounts using pre-reserved [`WriterPermits`].
    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_writer_with_permits(
        &self,
        req: &WriterDispatchRequest,
        worktree_path: &Path,
        base_head: &str,
        worktree_ms: u64,
        permits: WriterPermits<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_writer_with_permits_and_observer(
            req,
            worktree_path,
            base_head,
            worktree_ms,
            permits,
            queue_wait_ms,
            cancel,
            None,
        )
    }

    /// Execute an isolated workspace writer turn across eligible HTTP tool-calling endpoints
    /// and writer-capable CLI accounts using pre-reserved [`WriterPermits`], emitting live
    /// execution transitions to an optional observer callback.
    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_writer_with_permits_and_observer(
        &self,
        req: &WriterDispatchRequest,
        worktree_path: &Path,
        base_head: &str,
        worktree_ms: u64,
        permits: WriterPermits<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
        observer: Option<DispatchLiveCallback>,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_writer_with_phase_limit(
            req,
            worktree_path,
            base_head,
            worktree_ms,
            permits,
            queue_wait_ms,
            cancel,
            observer,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_writer_with_phase_limit(
        &self,
        req: &WriterDispatchRequest,
        worktree_path: &Path,
        base_head: &str,
        worktree_ms: u64,
        permits: WriterPermits<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
        observer: Option<DispatchLiveCallback>,
        phase_token_limit: Option<u64>,
    ) -> Result<DispatchReceipt, PoolError> {
        let ctx = WriterDispatchContext {
            phase_token_limit,
            req,
            worktree_path,
            base_head,
            worktree_ms,
            queue_wait_ms,
            queue_t0: Instant::now(),
            ceiling: req.max_cost_tier.min(self.config.policy.max_cost_tier),
            profile_key: req.effective_task_profile_key(),
            effective_ltask: req.effective_logical_task_id(),
            cancel,
            observer,
        };
        ctx.emit_stage("probing_slots");
        let cli_family_allowed = is_cli_family_allowed(req.family.as_deref());
        let pinned_non_cli = req
            .slot_id
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty() && !s.trim().starts_with("cli:"));
        if self.cli_driver.is_available()
            && cli_family_allowed
            && !pinned_non_cli
            && !self.has_warm_cli_probes()
        {
            let _ = self.probe_cli_if_needed(false, cancel);
        }

        let routing = self.load_writer_routing_state(&ctx)?;
        let ordered = self.collect_and_order_writer_candidates(&ctx, &routing, cli_family_allowed);
        if ordered.is_empty() {
            drop(permits);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy writer-capable endpoint or CLI account within max_cost_tier={}",
                ctx.ceiling.as_str()
            )));
        }

        let mut last_err: Option<PoolError> = None;
        let mut attempt_idx = 0usize;
        for (candidate, route_owned) in ordered {
            let route = RouteMetaRef::from_owned(route_owned.as_ref());
            let outcome = match candidate {
                WriterCandidate::Http(ep) => {
                    if self.failure_domain_skip_reason(ep, wall_now_ms()).is_some() {
                        continue;
                    }
                    self.execute_http_writer_candidate(&ctx, ep, route, &mut attempt_idx)?
                }
                WriterCandidate::Cli(acc) => self.execute_cli_writer_candidate(
                    &ctx,
                    acc,
                    &routing.probes_snapshot,
                    permits.cli_global_permit.is_none(),
                    route,
                    &mut attempt_idx,
                )?,
            };
            match outcome {
                None => continue,
                Some(CandidateOutcome::Completed(receipt)) => {
                    drop(permits);
                    return Ok(*receipt);
                }
                Some(CandidateOutcome::Continue(err)) if ctx.phase_token_limit.is_some() => {
                    return Err(err);
                }
                Some(CandidateOutcome::Continue(err)) => {
                    if ctx
                        .req
                        .budget
                        .as_ref()
                        .is_some_and(|spec| self.is_budget_reconciliation_pending(spec))
                    {
                        drop(permits);
                        return Err(err);
                    }
                    last_err = Some(err);
                }
                Some(CandidateOutcome::Stop(err)) => {
                    drop(permits);
                    return Err(err);
                }
            }
        }

        drop(permits);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint(
                "all writer-capable endpoints and CLI accounts are busy".into(),
            )
        }))
    }

    fn load_writer_routing_state(
        &self,
        ctx: &WriterDispatchContext<'_>,
    ) -> Result<WriterRoutingState, PoolError> {
        let now_ms = wall_now_ms();
        let (health, scoped_obs, global_obs, total_dispatches, budget_ctx) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health()?;
            let (scoped, global) = ledger
                .load_scoped_slot_observations(
                    &ctx.profile_key,
                    self.effective_online_policy().window_size,
                    None,
                )
                .unwrap_or_default();
            let total = ledger
                .summary_counts()
                .map(|s| s.total_dispatches)
                .unwrap_or(0);
            let bctx = ctx.req.budget.as_ref().map(|spec| {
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
        Ok(WriterRoutingState {
            health,
            scoped_obs,
            global_obs,
            total_dispatches,
            budget_ctx,
            probes_snapshot,
            now_ms,
        })
    }

    fn build_http_online_candidate(
        &self,
        ep: &EndpointConfig,
        ctx: &WriterDispatchContext<'_>,
        filter_req: &crate::scheduler::DispatchRequest,
        routing: &WriterRoutingState,
    ) -> OnlineSlotCandidate {
        let skip =
            self.skip_reason_for(ep, ctx.ceiling, filter_req, &routing.health, routing.now_ms);
        let profile = build_slot_profile_from_split(
            &ep.id,
            Some(&ctx.profile_key),
            to_online_tier(ep.cost_tier),
            ep.rank,
            &map_observations(routing.scoped_obs.get(&ep.id)),
            &map_observations(routing.global_obs.get(&ep.id)),
            &to_health_snapshot(routing.health.get(&ep.id)),
            routing.now_ms,
            &self.effective_online_policy(),
        )
        .with_max_output_tokens(ep.max_output_tokens);
        OnlineSlotCandidate {
            profile,
            eligible_now: skip.is_none(),
            skip_reason: skip,
        }
    }

    fn build_cli_online_candidate(
        &self,
        acc: &CliAccountConfig,
        slot_id: &str,
        ctx: &WriterDispatchContext<'_>,
        filter_req: &crate::scheduler::DispatchRequest,
        routing: &WriterRoutingState,
    ) -> OnlineSlotCandidate {
        let cli_skip = self.cli_skip_reason_for(
            acc,
            filter_req,
            &routing.health,
            &routing.probes_snapshot,
            routing.now_ms,
        );
        let profile = build_slot_profile_from_split(
            slot_id,
            Some(&ctx.profile_key),
            OnlineCostTier::FreePool,
            acc.rank,
            &map_observations(routing.scoped_obs.get(slot_id)),
            &map_observations(routing.global_obs.get(slot_id)),
            &to_health_snapshot(routing.health.get(slot_id)),
            routing.now_ms,
            &self.effective_online_policy(),
        )
        .with_max_output_tokens(acc.max_output_tokens);
        OnlineSlotCandidate {
            profile,
            eligible_now: cli_skip.is_none(),
            skip_reason: cli_skip,
        }
    }

    fn collect_and_order_writer_candidates<'a>(
        &'a self,
        ctx: &WriterDispatchContext<'_>,
        routing: &WriterRoutingState,
        cli_family_allowed: bool,
    ) -> Vec<(WriterCandidate<'a>, Option<RouteMeta>)> {
        let filter_req = ctx.req.to_filter_request();
        let mut cands = Vec::new();
        let mut static_candidates = Vec::new();
        let mut ep_by_id = BTreeMap::new();
        let mut cli_by_id = BTreeMap::new();

        for ep in self.config.endpoints.iter().filter(|e| e.writer_capable()) {
            ep_by_id.insert(ep.id.clone(), ep);
            let cand = self.build_http_online_candidate(ep, ctx, &filter_req, routing);
            if cand.eligible_now {
                static_candidates.push((
                    ep.cost_tier,
                    ep.rank,
                    ep.id.clone(),
                    WriterCandidate::Http(ep),
                ));
            }
            cands.push(cand);
        }
        if self.cli_driver.is_available() && cli_family_allowed {
            for acc in self
                .config
                .cli_accounts
                .iter()
                .filter(|a| !a.isolation.eq_ignore_ascii_case("readonly"))
            {
                let slot_id = format!("cli:{}", acc.account);
                cli_by_id.insert(slot_id.clone(), acc);
                let cand =
                    self.build_cli_online_candidate(acc, &slot_id, ctx, &filter_req, routing);
                if cand.eligible_now {
                    static_candidates.push((
                        CostTier::FreePool,
                        acc.rank,
                        slot_id,
                        WriterCandidate::Cli(acc),
                    ));
                }
                cands.push(cand);
            }
        }

        static_candidates.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
        let has_slot_pin = ctx
            .req
            .slot_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        let decision_opt = (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback
            && !has_slot_pin)
            .then(|| {
                rank_online_slots(
                    &cands,
                    to_online_tier(ctx.req.max_cost_tier),
                    to_online_tier(self.config.policy.max_cost_tier),
                    routing.budget_ctx.as_ref(),
                    routing.total_dispatches,
                    &self.effective_online_policy(),
                )
            });
        let demoted_by_id: BTreeMap<String, bool> = cands
            .iter()
            .map(|c| {
                (
                    c.profile.slot_id.clone(),
                    c.profile.capability_demoted || !c.profile.is_protocol_healthy(),
                )
            })
            .collect();

        let ordered: Vec<(WriterCandidate<'a>, Option<RouteMeta>)> =
            if let Some(ref dec) = decision_opt {
                dec.ranked
                    .iter()
                    .filter_map(|r| {
                        let meta = (
                            r.reason.clone(),
                            dec.snapshot_sha256.clone(),
                            dec.compact_event_tag.clone(),
                        );
                        ep_by_id
                            .get(&r.slot_id)
                            .map(|ep| (WriterCandidate::Http(ep), Some(meta.clone())))
                            .or_else(|| {
                                cli_by_id
                                    .get(&r.slot_id)
                                    .map(|acc| (WriterCandidate::Cli(acc), Some(meta)))
                            })
                    })
                    .collect()
            } else {
                static_candidates.into_iter().map(|x| (x.3, None)).collect()
            };

        self.sort_writer_candidates(ctx, ordered, &cands, &demoted_by_id, routing, has_slot_pin)
    }

    fn sort_writer_candidates<'a>(
        &self,
        ctx: &WriterDispatchContext<'_>,
        ordered: Vec<(WriterCandidate<'a>, Option<RouteMeta>)>,
        cands: &[OnlineSlotCandidate],
        demoted_by_id: &BTreeMap<String, bool>,
        routing: &WriterRoutingState,
        has_slot_pin: bool,
    ) -> Vec<(WriterCandidate<'a>, Option<RouteMeta>)> {
        let prefer_http_fast_lane = prefers_http_writer_fast_lane(ctx.req.owned_files.len());
        let speed_first =
            self.config.policy.routing_objective == axon_router::RoutingObjective::SpeedFirst;
        let order = if self.scheduling_mode == PoolSchedulingMode::OnlineFeedback {
            let prof_map: BTreeMap<&str, &axon_router::SlotProfile> = cands
                .iter()
                .map(|c| (c.profile.slot_id.as_str(), &c.profile))
                .collect();
            let keys: Vec<WriterHealthSortKey> = ordered
                .iter()
                .map(|(candidate, _)| {
                    let (sid, tier, (saturated, load_permille)) = match candidate {
                        WriterCandidate::Http(ep) => {
                            (ep.id.clone(), ep.cost_tier, self.openai_load_key(ep))
                        }
                        WriterCandidate::Cli(acc) => (
                            format!("cli:{}", acc.account),
                            CostTier::FreePool,
                            self.cli_load_key(acc),
                        ),
                    };
                    let sc = routing.scoped_obs.get(&sid).map_or(&[][..], Vec::as_slice);
                    let gl = routing.global_obs.get(&sid).map_or(&[][..], Vec::as_slice);
                    let consec = routing
                        .health
                        .get(&sid)
                        .map_or(0, |h| h.consecutive_failures);
                    let (demoted, soft_degraded, neg_eff) = prof_map
                        .get(sid.as_str())
                        .map(|p| {
                            let e = evaluate_writer_slot_efficiency(p, sc, gl, consec);
                            (
                                p.capability_demoted || !p.is_protocol_healthy(),
                                e.soft_degraded,
                                -e.efficiency_score,
                            )
                        })
                        .unwrap_or((false, consec >= 2, 0));
                    WriterHealthSortKey {
                        demoted,
                        soft_degraded,
                        cost_tier: if speed_first {
                            CostTier::FreePool
                        } else {
                            tier
                        },
                        saturated,
                        lane_rank: u8::from(
                            prefer_http_fast_lane && matches!(candidate, WriterCandidate::Cli(_)),
                        ),
                        neg_efficiency_score: neg_eff,
                        load_permille,
                    }
                })
                .collect();
            let mut ranked = rank_writer_candidate_indices(&keys);
            if !has_slot_pin && ranked.len() >= 2 {
                let seed = axon_pool_transport::burst_rotation::resolve_burst_rotation_seed(
                    ctx.effective_ltask,
                );
                axon_pool_transport::burst_rotation::rotate_equivalent_prefix(
                    &mut ranked,
                    seed,
                    |&idx| keys[idx],
                );
            }
            ranked
        } else {
            let keys: Vec<WriterCandidateSortKey> = ordered
                .iter()
                .map(|(candidate, _)| match candidate {
                    WriterCandidate::Http(ep) => WriterCandidateSortKey {
                        demoted: demoted_by_id.get(&ep.id).copied().unwrap_or(false),
                        cost_tier: if speed_first {
                            CostTier::FreePool
                        } else {
                            ep.cost_tier
                        },
                        load_key: self.openai_load_key(ep),
                    },
                    WriterCandidate::Cli(acc) => WriterCandidateSortKey {
                        demoted: demoted_by_id
                            .get(&format!("cli:{}", acc.account))
                            .copied()
                            .unwrap_or(false),
                        cost_tier: CostTier::FreePool,
                        load_key: self.cli_load_key(acc),
                    },
                })
                .collect();
            let mut ranked = rank_writer_candidate_indices(&keys);
            if !has_slot_pin && ranked.len() >= 2 {
                let seed = axon_pool_transport::burst_rotation::resolve_burst_rotation_seed(
                    ctx.effective_ltask,
                );
                axon_pool_transport::burst_rotation::rotate_equivalent_prefix(
                    &mut ranked,
                    seed,
                    |&idx| keys[idx],
                );
            }
            ranked
        };
        let mut slots: Vec<Option<_>> = ordered.into_iter().map(Some).collect();
        order
            .into_iter()
            .filter_map(|i| slots.get_mut(i).and_then(Option::take))
            .collect()
    }

    pub(super) fn reserve_optional_kernel_attempt(
        &self,
        ctx: &WriterDispatchContext<'_>,
        attempt_id: &str,
    ) -> Result<Option<ActiveKernelAttempt>, PoolError> {
        let Some(ref spec) = ctx.req.budget else {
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
    pub(super) fn record_writer_dispatch_start(
        &self,
        ctx: &WriterDispatchContext<'_>,
        attempt_id: &str,
        backend_kind: &str,
        slot_id: &str,
        family: &str,
        model: &str,
        cost_tier: &str,
        start_ms: u64,
        kernel_attempt: Option<&ActiveKernelAttempt>,
        redaction_hits: u32,
        redaction_categories: Option<&str>,
        prefix_digest: Option<(&str, u64)>,
        route: RouteMetaRef<'_>,
    ) -> Result<(), PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut start = DispatchStart::minimal(
            attempt_id,
            backend_kind,
            slot_id,
            family,
            model,
            cost_tier,
            start_ms,
        );
        if let Some(ka) = kernel_attempt {
            start.run_id = Some(&ka.run_id);
            start.logical_task_id = Some(&ka.logical_task_id);
            start.task_id = Some(&ka.task_id);
            start.attempt_id = Some(&ka.attempt_id);
            start.reservation_id = Some(&ka.reservation_id);
        } else {
            start.logical_task_id = ctx.effective_ltask;
        }
        if let Some((hash, bytes)) = prefix_digest {
            start.prefix_hash = Some(hash);
            start.prefix_bytes = bytes;
        }
        start.redaction_hits = redaction_hits;
        start.redaction_categories = redaction_categories;
        start.routing_reason = route.reason;
        start.routing_snapshot_sha256 = route.snapshot_sha256;
        start.task_profile_key = Some(ctx.profile_key.as_str());
        ledger.record_start(&start)
    }
}

pub(super) fn apply_breaker_action(guards: &SlotGuards, is_probe: bool, action: BreakerAction) {
    match action {
        BreakerAction::RecordSuccess => guards.breaker.record_success(),
        BreakerAction::RecordFailure { counts_toward_trip } => {
            guards.breaker.record_failure(is_probe, counts_toward_trip);
        }
        BreakerAction::Skip => {}
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn record_negative_result_if_needed(
    ledger: &PoolLedger,
    action: &NegativeResultAction,
    kernel_attempt: Option<&ActiveKernelAttempt>,
    effective_ltask: Option<&str>,
    base_head: &str,
    summary: &str,
    slot_id: &str,
    created_at_ms: u64,
) {
    match action {
        NegativeResultAction::Skip => {}
        NegativeResultAction::Record {
            failure_stage,
            failure_class,
            signature,
        } => {
            if let Some(lt) = effective_ltask {
                let patch_hash = sha256_hex(signature.as_bytes());
                let _ = ledger.record_negative_result(&NewNegativeResult {
                    run_id: kernel_attempt.map(|k| k.run_id.as_str()),
                    logical_task_id: Some(lt),
                    repo_baseline: base_head,
                    patch_sha256: &patch_hash,
                    failure_stage,
                    failure_class,
                    failure_signature: signature,
                    summary,
                    slot_id: Some(slot_id),
                    created_at_ms,
                });
            }
        }
    }
}

pub(super) fn settle_kernel_attempt(
    ledger: &mut PoolLedger,
    kernel_attempt: Option<&ActiveKernelAttempt>,
    action: &KernelSettlementAction,
    cost_unit: Option<&str>,
    cost_amount: Option<u64>,
    now_ms: u64,
) -> Result<(), PoolError> {
    let Some(ka) = kernel_attempt else {
        return Ok(());
    };
    match action {
        KernelSettlementAction::ReleaseUnbilled { summary } => {
            release_kernel_attempt(ledger, ka, summary, now_ms)
        }
        KernelSettlementAction::Finalize { status, summary } => {
            finalize_kernel_attempt(ledger, ka, *status, cost_unit, cost_amount, summary, now_ms)
        }
    }
}
