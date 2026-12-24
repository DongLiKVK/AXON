//! Unified constrained writer dispatch across HTTP tool-calling endpoints and CLI accounts.

use std::collections::BTreeMap;
use std::env;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use axon_core::{ExecutionStatus, sha256_hex};
use axon_provider::{CostVisibility, UsageReport};
use axon_router::{
    OnlineBudgetContext, OnlineCostTier, OnlineSlotCandidate, build_slot_profile_from_split,
    rank_online_slots,
};
use axon_security::l0_redact::{OutboundSecretPolicy, scan_outbound_text};

use crate::PoolError;
use crate::cli_driver::{
    CliBudgetState, CliProgressCallback, CliProgressEvent, is_blocked_human_error,
    pick_effective_cli_model,
};
use crate::config::{CliAccountConfig, CostTier, EndpointConfig};
use crate::http_writer::{HttpWriterConfig, execute_verify_command, run_http_tool_writer};
use crate::ledger::{
    DispatchFailureClass, DispatchFinish, DispatchStart, NewNegativeResult, StageTimings,
};
use crate::scheduler::{
    AUTH_COOLDOWN_MS, BASE_COOLDOWN_MS, DispatchLiveCallback, DispatchLiveEvent, DispatchReceipt,
    MAX_COOLDOWN_MS, PoolScheduler, PoolSchedulingMode, RATE_LIMIT_BASE_COOLDOWN_MS,
    SlotNotifyGuard, WriterDispatchRequest, WriterPermits, classify_cli_failure_reason,
    classify_error, finalize_kernel_attempt, map_observations, release_kernel_attempt,
    reserve_kernel_attempt, to_health_snapshot, to_online_tier, wall_now_ms,
};

const DEFAULT_VERIFY_TIMEOUT_MS: u64 = 60_000;
const MIN_HTTP_WRITER_TIMEOUT_MS: u64 = 120_000;
const DEFAULT_CLI_WRITER_TIMEOUT_MS: u64 = 270_000;

#[derive(Debug)]
enum WriterCandidate<'a> {
    Http(&'a EndpointConfig),
    Cli(&'a CliAccountConfig),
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
        let queue_t0 = Instant::now();
        let filter_req = req.to_filter_request();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let profile_key = req.effective_task_profile_key();
        let effective_ltask = req.effective_logical_task_id();
        let now_ms = wall_now_ms();

        if let Some(ref cb) = observer {
            cb(DispatchLiveEvent::Stage {
                stage: "probing_slots",
                detail: None,
            });
        }

        let cli_family_allowed = req
            .family
            .as_deref()
            .is_none_or(|f| f.eq_ignore_ascii_case("gemini"));
        if self.cli_driver.is_available() && cli_family_allowed {
            let _ = self.probe_cli_if_needed(false, cancel);
        }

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
        let probes_snapshot = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let mut cands: Vec<OnlineSlotCandidate> = Vec::new();
        let mut static_candidates: Vec<(CostTier, i32, String, WriterCandidate<'_>)> = Vec::new();
        let mut ep_by_id: BTreeMap<String, &EndpointConfig> = BTreeMap::new();
        let mut cli_by_id: BTreeMap<String, &CliAccountConfig> = BTreeMap::new();

        for ep in &self.config.endpoints {
            if !ep.writer_capable() {
                continue;
            }
            let skip = self.skip_reason_for(ep, ceiling, &filter_req, &health, now_ms);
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
            if skip.is_none() {
                static_candidates.push((
                    ep.cost_tier,
                    ep.rank,
                    ep.id.clone(),
                    WriterCandidate::Http(ep),
                ));
            }
        }

        if self.cli_driver.is_available() && cli_family_allowed {
            for acc in &self.config.cli_accounts {
                if acc.isolation.eq_ignore_ascii_case("readonly") {
                    continue;
                }
                let slot_id = format!("cli:{}", acc.account);
                let cli_skip =
                    self.cli_skip_reason_for(acc, &filter_req, &health, &probes_snapshot, now_ms);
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
                if eligible {
                    static_candidates.push((
                        CostTier::FreePool,
                        acc.rank,
                        slot_id,
                        WriterCandidate::Cli(acc),
                    ));
                }
            }
        }

        static_candidates.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));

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
        let mut ordered: Vec<(WriterCandidate<'_>, Option<RouteMeta>)> =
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
                            Some((WriterCandidate::Http(ep), Some(meta)))
                        } else {
                            cli_by_id
                                .get(&r.slot_id)
                                .map(|acc| (WriterCandidate::Cli(acc), Some(meta)))
                        }
                    })
                    .collect()
            } else {
                static_candidates.into_iter().map(|x| (x.3, None)).collect()
            };

        ordered.sort_by_key(|(candidate, _)| match candidate {
            WriterCandidate::Http(ep) => (
                demoted_by_id.get(&ep.id).copied().unwrap_or(false),
                ep.cost_tier,
                self.openai_load_key(ep),
            ),
            WriterCandidate::Cli(acc) => {
                let slot_id = format!("cli:{}", acc.account);
                (
                    demoted_by_id.get(&slot_id).copied().unwrap_or(false),
                    CostTier::FreePool,
                    self.cli_load_key(acc),
                )
            }
        });

        if ordered.is_empty() {
            drop(permits);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy writer-capable endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

        let mut last_err: Option<PoolError> = None;
        let mut attempt_idx = 0usize;

        for (candidate, route_owned) in ordered {
            let route_reason_opt = route_owned.as_ref().map(|m| m.0.as_str());
            let route_snap_opt = route_owned.as_ref().map(|m| m.1.as_str());
            let route_event_tag = route_owned.as_ref().map(|m| m.2.as_str()).unwrap_or("");

            match candidate {
                WriterCandidate::Http(ep) => {
                    let _slot_notify = SlotNotifyGuard(self);
                    let guards = &self.guards[&ep.id];
                    let Ok(slot_permit) = guards.limiter.try_acquire() else {
                        continue;
                    };
                    let Ok(is_probe) = guards.breaker.before_call() else {
                        drop(slot_permit);
                        continue;
                    };

                    let key_opt = match &ep.api_key_env {
                        Some(env_name) => match env::var(env_name) {
                            Ok(v) if !v.is_empty() => Some(v),
                            _ => {
                                guards.breaker.record_failure(is_probe, false);
                                last_err = Some(PoolError::MissingEnvVar(env_name.clone()));
                                drop(slot_permit);
                                continue;
                            }
                        },
                        None => None,
                    };

                    let total_queue_wait_ms =
                        queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);
                    let model = req.model.as_deref().unwrap_or(&ep.model);
                    let attempt_id = if attempt_idx == 0 {
                        req.request_id.clone()
                    } else {
                        format!("{}-{}", req.request_id, ep.id)
                    };
                    attempt_idx += 1;

                    let kernel_attempt = if let Some(ref spec) = req.budget {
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
                            "openai_tool_writer",
                            &ep.id,
                            &ep.family,
                            model,
                            ep.cost_tier.as_str(),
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
                        start.routing_reason = route_reason_opt;
                        start.routing_snapshot_sha256 = route_snap_opt;
                        start.task_profile_key = Some(profile_key.as_str());
                        ledger.record_start(&start)?;
                    }

                    if let Some(ref cb) = observer {
                        cb(DispatchLiveEvent::SlotSelected {
                            slot_id: ep.id.clone(),
                            display_name: ep.display_name.clone(),
                            family: ep.family.clone(),
                            model: model.to_string(),
                            cost_tier: ep.cost_tier,
                            backend_kind: "openai_http_writer",
                        });
                        cb(DispatchLiveEvent::Stage {
                            stage: "running_model",
                            detail: None,
                        });
                    }

                    let hw_cfg = HttpWriterConfig {
                        max_turns: req
                            .max_turns
                            .unwrap_or(self.config.policy.max_http_writer_turns),
                        max_tokens_per_turn: req.max_tokens,
                        total_timeout_ms: req
                            .timeout_ms
                            .unwrap_or(ep.timeout_ms.max(MIN_HTTP_WRITER_TIMEOUT_MS)),
                        verify_command: req.verify_command.clone(),
                        verify_timeout_ms: DEFAULT_VERIFY_TIMEOUT_MS,
                        outbound_secret_policy: self.config.policy.outbound_secret_policy,
                    };

                    let call = run_http_tool_writer(
                        &ep.base_url,
                        key_opt.as_deref(),
                        &ep.headers,
                        model,
                        &req.prompt,
                        worktree_path,
                        &req.owned_files,
                        &hw_cfg,
                        cancel,
                    );
                    drop(key_opt);
                    let finish_ms = wall_now_ms();

                    match call {
                        Ok(out) => {
                            guards.breaker.record_success();
                            let (cost_known, cost_unit, cost_amount) = match &out.usage.cost {
                                CostVisibility::Known { unit, amount } => {
                                    (true, Some(unit.as_str()), Some(*amount))
                                }
                                CostVisibility::Unknown { .. } => (false, None, None),
                            };
                            let redaction_cats_csv = (!out.redaction_categories.is_empty())
                                .then(|| out.redaction_categories.join(","));
                            let timings = StageTimings {
                                queue_wait_ms: total_queue_wait_ms,
                                worktree_ms,
                                llm_wait_ms: out.latency_ms,
                                verify_ms: out.verify_ms,
                                ..StageTimings::default()
                            };

                            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                            ledger.record_finish(&DispatchFinish {
                                request_id: &attempt_id,
                                status: "completed",
                                prompt_tokens: out.usage.prompt_tokens,
                                completion_tokens: out.usage.completion_tokens,
                                total_tokens: out.usage.total_tokens,
                                cached_prompt_tokens: out.usage.cached_tokens,
                                finish_reason: Some(out.finish_reason.as_str()),
                                cost_known,
                                cost_unit,
                                cost_amount,
                                latency_ms: out.latency_ms,
                                error_code: None,
                                finished_at_ms: finish_ms,
                                empty_output: false,
                                failure_class: None,
                                failure_reason: None,
                                timings,
                                redaction_hits: Some(out.redaction_hits),
                                redaction_categories: redaction_cats_csv.as_deref(),
                                routing_reason: route_reason_opt,
                                routing_snapshot_sha256: route_snap_opt,
                            })?;
                            if let Some(ref ka) = kernel_attempt {
                                let summary = if route_event_tag.is_empty() {
                                    "http tool writer dispatch completed".to_string()
                                } else {
                                    format!("http tool writer dispatch completed {route_event_tag}")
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
                            drop(permits);
                            return Ok(DispatchReceipt {
                                request_id: attempt_id,
                                slot_id: ep.id.clone(),
                                family: ep.family.clone(),
                                model: out.model,
                                cost_tier: ep.cost_tier,
                                text: out.text,
                                finish_reason: out.finish_reason,
                                usage: out.usage,
                                latency_ms: out.latency_ms,
                                run_id: kernel_attempt.as_ref().map(|ka| ka.run_id.clone()),
                                logical_task_id: kernel_attempt
                                    .as_ref()
                                    .map(|ka| ka.logical_task_id.clone())
                                    .or_else(|| effective_ltask.map(str::to_string)),
                                attempt_id: kernel_attempt.as_ref().map(|ka| ka.attempt_id.clone()),
                                reservation_id: kernel_attempt
                                    .as_ref()
                                    .map(|ka| ka.reservation_id.clone()),
                                prefix_hash: out.prefix_hash,
                                prefix_bytes: out.prefix_bytes,
                                redaction_hits: out.redaction_hits,
                                redaction_categories: redaction_cats_csv,
                                routing_reason: route_reason_opt.map(str::to_string),
                                routing_snapshot_sha256: route_snap_opt.map(str::to_string),
                                timings,
                                writer_turns: Some(out.turns_used),
                                verify_passed: req
                                    .verify_command
                                    .is_some()
                                    .then_some(out.verify_passed),
                            });
                        }
                        Err(werr) => {
                            let is_capability = matches!(
                                werr.failure_reason,
                                "no_edits"
                                    | "verify_failed"
                                    | "max_turns_exceeded"
                                    | "output_truncated"
                                    | "l0_rejected"
                                    | "invalid_response"
                            );
                            let (status_label, err_code, is_auth, base_fc, base_fr) =
                                classify_error(&werr.error);
                            let (failure_class, failure_reason) = if is_capability {
                                (DispatchFailureClass::Capability, werr.failure_reason)
                            } else {
                                (base_fc, base_fr)
                            };
                            if !is_capability {
                                guards
                                    .breaker
                                    .record_failure(is_probe, status_label != "cancelled");
                            }
                            let (cost_known, cost_unit, cost_amount) = match &werr.usage.cost {
                                CostVisibility::Known { unit, amount } => {
                                    (true, Some(unit.as_str()), Some(*amount))
                                }
                                CostVisibility::Unknown { .. } => (false, None, None),
                            };
                            let redaction_cats_csv = (!werr.redaction_categories.is_empty())
                                .then(|| werr.redaction_categories.join(","));
                            let timings = StageTimings {
                                queue_wait_ms: total_queue_wait_ms,
                                worktree_ms,
                                llm_wait_ms: werr.latency_ms,
                                verify_ms: werr.verify_ms,
                                ..StageTimings::default()
                            };

                            {
                                let mut ledger =
                                    self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                                let _ = ledger.record_finish(&DispatchFinish {
                                    request_id: &attempt_id,
                                    status: status_label,
                                    prompt_tokens: werr.usage.prompt_tokens,
                                    completion_tokens: werr.usage.completion_tokens,
                                    total_tokens: werr.usage.total_tokens,
                                    cached_prompt_tokens: werr.usage.cached_tokens,
                                    finish_reason: None,
                                    cost_known,
                                    cost_unit,
                                    cost_amount,
                                    latency_ms: werr.latency_ms,
                                    error_code: Some(&err_code),
                                    finished_at_ms: finish_ms,
                                    empty_output: false,
                                    failure_class: Some(failure_class.as_str()),
                                    failure_reason: Some(failure_reason),
                                    timings,
                                    redaction_hits: Some(werr.redaction_hits),
                                    redaction_categories: redaction_cats_csv.as_deref(),
                                    routing_reason: route_reason_opt,
                                    routing_snapshot_sha256: route_snap_opt,
                                });

                                if matches!(
                                    werr.failure_reason,
                                    "verify_failed" | "no_edits" | "max_turns_exceeded"
                                ) && let Some(lt) = effective_ltask
                                {
                                    let sig = werr
                                        .failure_signature
                                        .as_deref()
                                        .unwrap_or(werr.failure_reason);
                                    let patch_hash = sha256_hex(sig.as_bytes());
                                    let summary_str = werr.error.to_string();
                                    let _ = ledger.record_negative_result(&NewNegativeResult {
                                        run_id: kernel_attempt.as_ref().map(|k| k.run_id.as_str()),
                                        logical_task_id: Some(lt),
                                        repo_baseline: base_head,
                                        patch_sha256: &patch_hash,
                                        failure_stage: werr.failure_reason,
                                        failure_class: "capability",
                                        failure_signature: sig,
                                        summary: &summary_str,
                                        slot_id: Some(&ep.id),
                                        created_at_ms: finish_ms,
                                    });
                                }

                                if let Some(ref ka) = kernel_attempt {
                                    if matches!(
                                        failure_reason,
                                        "rate_limited_429" | "l0_rejected" | "invalid_request"
                                    ) || matches!(werr.error, PoolError::InvalidRequest(_))
                                    {
                                        let summary = if route_event_tag.is_empty() {
                                            format!(
                                                "http writer unbilled rejection: {failure_reason}"
                                            )
                                        } else {
                                            format!(
                                                "http writer unbilled rejection: {failure_reason} {route_event_tag}"
                                            )
                                        };
                                        let _ = release_kernel_attempt(
                                            &mut ledger,
                                            ka,
                                            &summary,
                                            finish_ms,
                                        );
                                    } else {
                                        let exec_status =
                                            if matches!(werr.error, PoolError::Timeout) {
                                                ExecutionStatus::TimedOut
                                            } else if matches!(werr.error, PoolError::Cancelled) {
                                                ExecutionStatus::Cancelled
                                            } else {
                                                ExecutionStatus::Failed
                                            };
                                        let summary = if route_event_tag.is_empty() {
                                            format!("http writer error: {err_code}")
                                        } else {
                                            format!(
                                                "http writer error: {err_code} {route_event_tag}"
                                            )
                                        };
                                        let _ = finalize_kernel_attempt(
                                            &mut ledger,
                                            ka,
                                            exec_status,
                                            cost_unit,
                                            cost_amount,
                                            &summary,
                                            finish_ms,
                                        );
                                    }
                                }

                                if !is_capability && status_label != "cancelled" {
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
                            let stop = werr.mutated_worktree
                                || matches!(
                                    werr.error,
                                    PoolError::Cancelled
                                        | PoolError::L0SecretBlocked { .. }
                                        | PoolError::InvalidRequest(_)
                                );
                            last_err = Some(werr.error);
                            if stop {
                                break;
                            }
                        }
                    }
                }

                WriterCandidate::Cli(acc) => {
                    let hg = self.host_guard_status();
                    if permits.cli_global_permit.is_none()
                        && self.cli_global_limiter.in_flight() >= hg.effective_cli_concurrency
                    {
                        continue;
                    }
                    let local_cli_permit = if permits.cli_global_permit.is_none() {
                        let Ok(p) = self.cli_global_limiter.try_acquire() else {
                            continue;
                        };
                        Some(p)
                    } else {
                        None
                    };

                    let _slot_notify = SlotNotifyGuard(self);
                    let guards = &self.cli_guards[&acc.account];
                    let Ok(slot_permit) = guards.limiter.try_acquire() else {
                        drop(local_cli_permit);
                        continue;
                    };
                    let Ok(is_probe) = guards.breaker.before_call() else {
                        drop(slot_permit);
                        drop(local_cli_permit);
                        continue;
                    };

                    let total_queue_wait_ms =
                        queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);
                    let probe = probes_snapshot.get(&acc.account);
                    let budget_state = probe
                        .map(|p| p.budget_state)
                        .unwrap_or(CliBudgetState::Unknown);
                    let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
                    let preferred = req.model.as_deref().unwrap_or(&acc.model);
                    let model =
                        pick_effective_cli_model(preferred, live_models, budget_state, true);
                    let attempt_id = if attempt_idx == 0 {
                        req.request_id.clone()
                    } else {
                        format!("{}-cli-{}", req.request_id, acc.account)
                    };
                    attempt_idx += 1;
                    let slot_id = format!("cli:{}", acc.account);

                    let secret_policy = self.config.policy.outbound_secret_policy;
                    let scan = scan_outbound_text(&req.prompt, secret_policy);
                    let redaction_hits = scan.hits as u32;
                    let redaction_cats: Vec<String> =
                        scan.categories.iter().map(|c| c.to_string()).collect();
                    let redaction_cats_csv =
                        (!redaction_cats.is_empty()).then(|| redaction_cats.join(","));
                    if redaction_hits > 0 && secret_policy == OutboundSecretPolicy::Block {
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
                        let mut fin =
                            DispatchFinish::minimal(&attempt_id, "blocked_l0", 0, now_block);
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
                        drop(local_cli_permit);
                        drop(permits);
                        return Err(PoolError::L0SecretBlocked {
                            hit_count: scan.hits,
                            categories: redaction_cats,
                        });
                    }
                    let effective_prompt = scan.redacted_text.as_deref().unwrap_or(&req.prompt);

                    let kernel_attempt = if let Some(ref spec) = req.budget {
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

                    if let Some(ref cb) = observer {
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

                    let progress_cb: Option<CliProgressCallback> =
                        observer.as_ref().cloned().map(|obs| {
                            Arc::new(move |ev: CliProgressEvent| {
                                obs(DispatchLiveEvent::Progress(ev))
                            }) as CliProgressCallback
                        });

                    let llm_t0 = Instant::now();
                    let call = self.cli_driver.run_writer_with_progress(
                        &acc.account,
                        &model,
                        worktree_path,
                        effective_prompt,
                        req.timeout_ms.unwrap_or(DEFAULT_CLI_WRITER_TIMEOUT_MS),
                        cancel,
                        progress_cb,
                    );
                    let llm_wait_ms = llm_t0.elapsed().as_millis() as u64;
                    let finish_ms = wall_now_ms();
                    let mut timings = StageTimings {
                        queue_wait_ms: total_queue_wait_ms,
                        worktree_ms,
                        llm_wait_ms,
                        ..StageTimings::default()
                    };

                    match call {
                        Ok(res) if res.ok && !res.text.trim().is_empty() => {
                            self.update_cli_probe_after_run(&acc.account, &res);
                            if let Some(ref vcmd) = req.verify_command {
                                if let Some(ref cb) = observer {
                                    cb(DispatchLiveEvent::Stage {
                                        stage: "verifying",
                                        detail: None,
                                    });
                                }
                                match execute_verify_command(
                                    worktree_path,
                                    vcmd,
                                    DEFAULT_VERIFY_TIMEOUT_MS,
                                    cancel,
                                ) {
                                    Ok(vout) => {
                                        timings.verify_ms = vout.elapsed_ms;
                                        if !vout.ok {
                                            let v_finish_ms = wall_now_ms();
                                            let sig = vout
                                                .redacted_output
                                                .lines()
                                                .map(str::trim)
                                                .find(|l| !l.is_empty())
                                                .unwrap_or(if vout.timed_out {
                                                    "verify_timeout"
                                                } else {
                                                    "verify_failed"
                                                })
                                                .to_string();
                                            let err_msg = format!(
                                                "verification failed (exit_code={:?}, timed_out={}): {sig}",
                                                vout.exit_code, vout.timed_out
                                            );
                                            let mut ledger = self
                                                .ledger
                                                .lock()
                                                .unwrap_or_else(|e| e.into_inner());
                                            let mut fin = DispatchFinish::minimal(
                                                &attempt_id,
                                                "failed",
                                                res.elapsed_ms,
                                                v_finish_ms,
                                            );
                                            fin.error_code = Some("verify_failed");
                                            fin.failure_class =
                                                Some(DispatchFailureClass::Capability.as_str());
                                            fin.failure_reason = Some("verify_failed");
                                            fin.timings = timings;
                                            fin.redaction_hits = Some(redaction_hits);
                                            fin.redaction_categories =
                                                redaction_cats_csv.as_deref();
                                            fin.routing_reason = route_reason_opt;
                                            fin.routing_snapshot_sha256 = route_snap_opt;
                                            let _ = ledger.record_finish(&fin);
                                            if let Some(lt) = effective_ltask {
                                                let patch_hash = sha256_hex(sig.as_bytes());
                                                let _ = ledger.record_negative_result(
                                                    &NewNegativeResult {
                                                        run_id: kernel_attempt
                                                            .as_ref()
                                                            .map(|k| k.run_id.as_str()),
                                                        logical_task_id: Some(lt),
                                                        repo_baseline: base_head,
                                                        patch_sha256: &patch_hash,
                                                        failure_stage: "verify_failed",
                                                        failure_class: "capability",
                                                        failure_signature: &sig,
                                                        summary: &err_msg,
                                                        slot_id: Some(&slot_id),
                                                        created_at_ms: v_finish_ms,
                                                    },
                                                );
                                            }
                                            if let Some(ref ka) = kernel_attempt {
                                                let summary = if route_event_tag.is_empty() {
                                                    format!("cli writer verify_failed: {sig}")
                                                } else {
                                                    format!(
                                                        "cli writer verify_failed: {sig} {route_event_tag}"
                                                    )
                                                };
                                                let _ = finalize_kernel_attempt(
                                                    &mut ledger,
                                                    ka,
                                                    ExecutionStatus::Failed,
                                                    None,
                                                    None,
                                                    &summary,
                                                    v_finish_ms,
                                                );
                                            }
                                            drop(ledger);
                                            drop(slot_permit);
                                            drop(local_cli_permit);
                                            drop(permits);
                                            return Err(PoolError::Worktree(err_msg));
                                        }
                                    }
                                    Err(err) => {
                                        let v_finish_ms = wall_now_ms();
                                        let err_msg = err.to_string();
                                        let mut ledger =
                                            self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                                        let mut fin = DispatchFinish::minimal(
                                            &attempt_id,
                                            "failed",
                                            res.elapsed_ms,
                                            v_finish_ms,
                                        );
                                        fin.error_code = Some("verify_failed");
                                        fin.failure_class =
                                            Some(DispatchFailureClass::Capability.as_str());
                                        fin.failure_reason = Some("verify_failed");
                                        fin.timings = timings;
                                        fin.redaction_hits = Some(redaction_hits);
                                        fin.redaction_categories = redaction_cats_csv.as_deref();
                                        fin.routing_reason = route_reason_opt;
                                        fin.routing_snapshot_sha256 = route_snap_opt;
                                        let _ = ledger.record_finish(&fin);
                                        if let Some(lt) = effective_ltask {
                                            let patch_hash = sha256_hex(err_msg.as_bytes());
                                            let _ =
                                                ledger.record_negative_result(&NewNegativeResult {
                                                    run_id: kernel_attempt
                                                        .as_ref()
                                                        .map(|k| k.run_id.as_str()),
                                                    logical_task_id: Some(lt),
                                                    repo_baseline: base_head,
                                                    patch_sha256: &patch_hash,
                                                    failure_stage: "verify_failed",
                                                    failure_class: "capability",
                                                    failure_signature: &err_msg,
                                                    summary: &err_msg,
                                                    slot_id: Some(&slot_id),
                                                    created_at_ms: v_finish_ms,
                                                });
                                        }
                                        if let Some(ref ka) = kernel_attempt {
                                            let summary = if route_event_tag.is_empty() {
                                                format!("cli writer verify error: {err_msg}")
                                            } else {
                                                format!(
                                                    "cli writer verify error: {err_msg} {route_event_tag}"
                                                )
                                            };
                                            let _ = finalize_kernel_attempt(
                                                &mut ledger,
                                                ka,
                                                ExecutionStatus::Failed,
                                                None,
                                                None,
                                                &summary,
                                                v_finish_ms,
                                            );
                                        }
                                        drop(ledger);
                                        drop(slot_permit);
                                        drop(local_cli_permit);
                                        drop(permits);
                                        return Err(err);
                                    }
                                }
                            }

                            let done_ms = wall_now_ms();
                            guards.breaker.record_success();
                            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                            let mut fin = DispatchFinish::minimal(
                                &attempt_id,
                                "completed",
                                res.elapsed_ms,
                                done_ms,
                            );
                            fin.timings = timings;
                            fin.redaction_hits = Some(redaction_hits);
                            fin.redaction_categories = redaction_cats_csv.as_deref();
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
                                    done_ms,
                                )?;
                            }
                            ledger.record_slot_ok(&slot_id, done_ms)?;
                            drop(ledger);
                            drop(slot_permit);
                            drop(local_cli_permit);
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
                                reservation_id: kernel_attempt
                                    .as_ref()
                                    .map(|ka| ka.reservation_id.clone()),
                                prefix_hash: None,
                                prefix_bytes: 0,
                                redaction_hits,
                                redaction_categories: redaction_cats_csv,
                                routing_reason: route_reason_opt.map(str::to_string),
                                routing_snapshot_sha256: route_snap_opt.map(str::to_string),
                                timings,
                                writer_turns: None,
                                verify_passed: req.verify_command.is_some().then_some(true),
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
                                let mut ledger =
                                    self.ledger.lock().unwrap_or_else(|e| e.into_inner());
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
                            drop(local_cli_permit);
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
                                is_human
                                    || matches!(err_code.as_str(), "QUOTA_RESERVE" | "QUOTA_EMPTY"),
                                res.elapsed_ms,
                                finish_ms,
                                false,
                                Some(DispatchFailureClass::Transient),
                                Some(classify_cli_failure_reason(&err_code)),
                                timings,
                            );
                            if let Some(ref ka) = kernel_attempt {
                                let mut ledger =
                                    self.ledger.lock().unwrap_or_else(|e| e.into_inner());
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
                            last_err =
                                Some(PoolError::CliDriver(format!("{}: {err_code}", acc.account)));
                            drop(slot_permit);
                            drop(local_cli_permit);
                            if submitted {
                                break;
                            }
                        }
                        Err(err) => {
                            if matches!(err, PoolError::InvalidRequest(_)) {
                                let mut ledger =
                                    self.ledger.lock().unwrap_or_else(|e| e.into_inner());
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
                                    let _ = release_kernel_attempt(
                                        &mut ledger,
                                        ka,
                                        &summary,
                                        finish_ms,
                                    );
                                }
                                drop(ledger);
                                drop(slot_permit);
                                drop(local_cli_permit);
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
                                let mut ledger =
                                    self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                                let exec_status = if matches!(err, PoolError::Timeout) {
                                    ExecutionStatus::TimedOut
                                } else if matches!(err, PoolError::Cancelled) {
                                    ExecutionStatus::Cancelled
                                } else {
                                    ExecutionStatus::Failed
                                };
                                let summary = if route_event_tag.is_empty() {
                                    format!("cli writer failed: {err_code}")
                                } else {
                                    format!("cli writer failed: {err_code} {route_event_tag}")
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
                            let stop = matches!(err, PoolError::Cancelled | PoolError::Timeout);
                            last_err = Some(err);
                            drop(slot_permit);
                            drop(local_cli_permit);
                            if stop {
                                break;
                            }
                        }
                    }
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
}
