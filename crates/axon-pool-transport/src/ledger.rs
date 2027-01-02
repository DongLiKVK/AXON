//! Unified SQLite WAL dispatch and slot-health ledger backed by `axon_store::SqliteStore`.
//!
//! Preserves the existing `PoolLedger` API while unifying storage onto `SqliteStore`
//! (single SQLite WAL connection compatible with legacy 18-column `pool.db` and `v0.1.x` DBs).
//! Never persists prompts, completion texts, API keys, or authorization headers.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use axon_store::{
    SqliteStore, StoredDispatchFinish, StoredDispatchRow, StoredDispatchStart, StoredLedgerSummary,
    StoredSlotHealth, StoredSlotObservation,
};

pub use axon_store::{
    DispatchFailureClass, LogicalTaskDeliveryCost, NewNegativeResult, StageTimings,
    StoredDispatchVerification, StoredNegativeResult, StoredSlotLedgerPage,
    StoredSlotLedgerPage as SlotLedgerPage, StoredSlotUsageSummary,
    StoredSlotUsageSummary as SlotUsageSummary, StoredSlotUsageWindows,
    StoredSlotUsageWindows as SlotUsageWindows, TokenUsageBreakdown, VerificationOutcome,
};

use crate::PoolError;

/// Start record inserted before executing a backend request.
#[derive(Debug, Clone)]
pub struct DispatchStart<'a> {
    pub request_id: &'a str,
    pub backend_kind: &'a str,
    pub slot_id: &'a str,
    pub family: &'a str,
    pub model: &'a str,
    pub cost_tier: &'a str,
    pub created_at_ms: u64,
    pub run_id: Option<&'a str>,
    pub logical_task_id: Option<&'a str>,
    pub task_id: Option<&'a str>,
    pub attempt_id: Option<&'a str>,
    pub reservation_id: Option<&'a str>,
    pub prefix_hash: Option<&'a str>,
    pub prefix_bytes: u64,
    pub redaction_hits: u32,
    pub redaction_categories: Option<&'a str>,
    pub routing_reason: Option<&'a str>,
    pub routing_snapshot_sha256: Option<&'a str>,
    pub task_profile_key: Option<&'a str>,
}

impl<'a> DispatchStart<'a> {
    pub fn minimal(
        request_id: &'a str,
        backend_kind: &'a str,
        slot_id: &'a str,
        family: &'a str,
        model: &'a str,
        cost_tier: &'a str,
        created_at_ms: u64,
    ) -> Self {
        Self {
            request_id,
            backend_kind,
            slot_id,
            family,
            model,
            cost_tier,
            created_at_ms,
            run_id: None,
            logical_task_id: None,
            task_id: None,
            attempt_id: None,
            reservation_id: None,
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
            task_profile_key: None,
        }
    }
}

/// Terminal update written after a backend request finishes.
#[derive(Debug, Clone)]
pub struct DispatchFinish<'a> {
    pub request_id: &'a str,
    pub status: &'a str,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub cached_prompt_tokens: Option<u64>,
    pub finish_reason: Option<&'a str>,
    pub cost_known: bool,
    pub cost_unit: Option<&'a str>,
    pub cost_amount: Option<u64>,
    pub latency_ms: u64,
    pub error_code: Option<&'a str>,
    pub finished_at_ms: u64,
    pub empty_output: bool,
    pub failure_class: Option<&'a str>,
    pub failure_reason: Option<&'a str>,
    pub timings: StageTimings,
    pub redaction_hits: Option<u32>,
    pub redaction_categories: Option<&'a str>,
    pub routing_reason: Option<&'a str>,
    pub routing_snapshot_sha256: Option<&'a str>,
}

impl<'a> DispatchFinish<'a> {
    pub fn minimal(
        request_id: &'a str,
        status: &'a str,
        latency_ms: u64,
        finished_at_ms: u64,
    ) -> Self {
        Self {
            request_id,
            status,
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cached_prompt_tokens: None,
            finish_reason: None,
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms,
            error_code: None,
            finished_at_ms,
            empty_output: false,
            failure_class: None,
            failure_reason: None,
            timings: StageTimings::default(),
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        }
    }
}

/// Persisted cooldown and consecutive-failure state for one slot.
pub type SlotHealth = StoredSlotHealth;
/// Sanitized dispatch row returned by queries.
pub type DispatchLogEntry = StoredDispatchRow;
/// Aggregate ledger counts surfaced in `axon pool status`.
pub type LedgerSummary = StoredLedgerSummary;
/// Compact observation row for online slot profiling.
pub type SlotObservation = StoredSlotObservation;

/// Unified SQLite WAL-backed dispatch, health, and deterministic kernel store.
#[derive(Debug)]
pub struct PoolLedger {
    store: SqliteStore,
}

impl PoolLedger {
    pub fn open(path: &Path) -> Result<Self, PoolError> {
        let store = SqliteStore::open(path)?;
        Ok(Self { store })
    }

    pub fn open_in_memory() -> Result<Self, PoolError> {
        let store = SqliteStore::open_in_memory()?;
        Ok(Self { store })
    }

    pub fn from_store(store: SqliteStore) -> Self {
        Self { store }
    }

    pub fn store(&self) -> &SqliteStore {
        &self.store
    }

    pub fn store_mut(&mut self) -> &mut SqliteStore {
        &mut self.store
    }

    pub fn checkpoint_wal(&self) -> Result<(), PoolError> {
        self.store.checkpoint_wal()?;
        Ok(())
    }

    pub fn record_start(&self, entry: &DispatchStart<'_>) -> Result<(), PoolError> {
        self.store.record_dispatch_start(&StoredDispatchStart {
            request_id: entry.request_id,
            backend_kind: entry.backend_kind,
            slot_id: entry.slot_id,
            family: entry.family,
            model: entry.model,
            cost_tier: entry.cost_tier,
            created_at_ms: entry.created_at_ms,
            run_id: entry.run_id,
            logical_task_id: entry.logical_task_id,
            task_id: entry.task_id,
            attempt_id: entry.attempt_id,
            reservation_id: entry.reservation_id,
            prefix_hash: entry.prefix_hash,
            prefix_bytes: entry.prefix_bytes,
            redaction_hits: entry.redaction_hits,
            redaction_categories: entry.redaction_categories,
            routing_reason: entry.routing_reason,
            routing_snapshot_sha256: entry.routing_snapshot_sha256,
            task_profile_key: entry.task_profile_key,
        })?;
        Ok(())
    }

    pub fn has_dispatch_request(&self, request_id: &str) -> Result<bool, PoolError> {
        Ok(self.store.has_dispatch_request(request_id)?)
    }

    pub fn record_verification(
        &self,
        request_id: &str,
        update: &StoredDispatchVerification<'_>,
    ) -> Result<bool, PoolError> {
        let redacted_sig = update
            .failure_signature
            .map(|sig| axon_security::l0_redact::redact_text_lossless(sig).0);
        let sanitized = StoredDispatchVerification {
            outcome: update.outcome,
            failure_signature: redacted_sig.as_deref(),
            tests_run: update.tests_run,
            baseline_tests_run: update.baseline_tests_run,
            verify_ms: update.verify_ms,
        };
        Ok(self
            .store
            .record_dispatch_verification(request_id, &sanitized)?)
    }

    /// Persist a sanitized `failure_signature` on `dispatch_log` without changing `verification_outcome`.
    pub fn record_failure_signature(
        &self,
        request_id: &str,
        signature: &str,
        overwrite: bool,
    ) -> Result<bool, PoolError> {
        let (redacted, _, _) = axon_security::l0_redact::redact_text_lossless(signature);
        Ok(self
            .store
            .record_dispatch_failure_signature(request_id, &redacted, overwrite)?)
    }

    pub fn record_negative_result(&self, entry: &NewNegativeResult<'_>) -> Result<i64, PoolError> {
        let (summary, _, _) = axon_security::l0_redact::redact_text_lossless(entry.summary);
        let (failure_signature, _, _) =
            axon_security::l0_redact::redact_text_lossless(entry.failure_signature);
        let (failure_stage, _, _) =
            axon_security::l0_redact::redact_text_lossless(entry.failure_stage);
        let (failure_class, _, _) =
            axon_security::l0_redact::redact_text_lossless(entry.failure_class);
        let slot_id = entry
            .slot_id
            .map(|s| axon_security::l0_redact::redact_text_lossless(s).0);
        let sanitized = NewNegativeResult {
            run_id: entry.run_id,
            logical_task_id: entry.logical_task_id,
            repo_baseline: entry.repo_baseline,
            patch_sha256: entry.patch_sha256,
            failure_stage: &failure_stage,
            failure_class: &failure_class,
            failure_signature: &failure_signature,
            summary: &summary,
            slot_id: slot_id.as_deref(),
            created_at_ms: entry.created_at_ms,
        };
        Ok(self.store.record_negative_result(&sanitized)?)
    }

    pub fn find_failed_patch(
        &self,
        repo_baseline: &str,
        patch_sha256: &str,
    ) -> Result<Option<StoredNegativeResult>, PoolError> {
        Ok(self.store.find_failed_patch(repo_baseline, patch_sha256)?)
    }

    pub fn recent_negative_results(
        &self,
        logical_task_id: &str,
        limit: usize,
    ) -> Result<Vec<StoredNegativeResult>, PoolError> {
        Ok(self.store.recent_negative_results(logical_task_id, limit)?)
    }

    pub fn record_finish(&self, entry: &DispatchFinish<'_>) -> Result<(), PoolError> {
        self.store.record_dispatch_finish(&StoredDispatchFinish {
            request_id: entry.request_id,
            status: entry.status,
            prompt_tokens: entry.prompt_tokens,
            completion_tokens: entry.completion_tokens,
            total_tokens: entry.total_tokens,
            cached_prompt_tokens: entry.cached_prompt_tokens,
            finish_reason: entry.finish_reason,
            cost_known: entry.cost_known,
            cost_unit: entry.cost_unit,
            cost_amount: entry.cost_amount,
            latency_ms: entry.latency_ms,
            error_code: entry.error_code,
            finished_at_ms: entry.finished_at_ms,
            empty_output: entry.empty_output,
            failure_class: entry.failure_class,
            failure_reason: entry.failure_reason,
            timings: entry.timings,
            redaction_hits: entry.redaction_hits,
            redaction_categories: entry.redaction_categories,
            routing_reason: entry.routing_reason,
            routing_snapshot_sha256: entry.routing_snapshot_sha256,
        })?;
        if !matches!(entry.status, "completed" | "cancelled")
            && let Some(raw_sig) = entry.failure_reason.or(entry.error_code)
            && !raw_sig.trim().is_empty()
        {
            let _ = self.record_failure_signature(entry.request_id, raw_sig, false);
        }
        Ok(())
    }

    pub fn record_slot_ok(&self, slot_id: &str, now_ms: u64) -> Result<(), PoolError> {
        self.store.record_slot_ok(slot_id, now_ms)?;
        Ok(())
    }

    pub fn record_slot_failure(
        &self,
        slot_id: &str,
        error_code: &str,
        cooldown_until_ms: u64,
        now_ms: u64,
    ) -> Result<u32, PoolError> {
        Ok(self
            .store
            .record_slot_failure(slot_id, error_code, cooldown_until_ms, now_ms)?)
    }

    pub fn record_slot_hard_failure(
        &self,
        slot_id: &str,
        error_code: &str,
        now_ms: u64,
    ) -> Result<(u32, u64), PoolError> {
        Ok(self
            .store
            .record_slot_hard_failure(slot_id, error_code, now_ms)?)
    }

    pub fn record_slot_long_cooldown(
        &self,
        slot_id: &str,
        reason: &str,
        error_code: &str,
        cooldown_until_ms: u64,
        now_ms: u64,
    ) -> Result<(), PoolError> {
        self.store.record_slot_long_cooldown(
            slot_id,
            reason,
            error_code,
            cooldown_until_ms,
            now_ms,
        )?;
        Ok(())
    }

    pub fn record_slot_aimd_state(
        &self,
        slot_id: &str,
        aimd_cap: usize,
        remaining_pct: Option<u8>,
        latency_ewma_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<(), PoolError> {
        self.store.record_slot_aimd_state(
            slot_id,
            aimd_cap,
            remaining_pct,
            latency_ewma_ms,
            now_ms,
        )?;
        Ok(())
    }

    pub fn load_slot_health(&self) -> Result<BTreeMap<String, SlotHealth>, PoolError> {
        Ok(self.store.load_slot_health()?)
    }

    pub fn prune_orphan_slot_health(&self, active_slot_ids: &[String]) -> Result<usize, PoolError> {
        Ok(self.store.prune_orphan_slot_health(active_slot_ids)?)
    }

    pub fn recent_dispatches(&self, limit: usize) -> Result<Vec<DispatchLogEntry>, PoolError> {
        Ok(self.store.recent_dispatches(limit)?)
    }

    pub fn query_dispatches_for_run(
        &self,
        run_id: &str,
    ) -> Result<Vec<DispatchLogEntry>, PoolError> {
        Ok(self.store.query_dispatch_logs_for_run(run_id)?)
    }

    pub fn summarize_logical_task_cost(
        &self,
        logical_task_id: &str,
    ) -> Result<LogicalTaskDeliveryCost, PoolError> {
        Ok(self.store.summarize_logical_task_cost(logical_task_id)?)
    }

    pub fn load_slot_observations(
        &self,
        window_per_slot: usize,
        since_ms: Option<u64>,
    ) -> Result<BTreeMap<String, Vec<SlotObservation>>, PoolError> {
        Ok(self
            .store
            .load_slot_observations(window_per_slot, since_ms)?)
    }

    #[allow(clippy::type_complexity)]
    pub fn load_scoped_slot_observations(
        &self,
        task_profile_key: &str,
        window_per_slot: usize,
        since_ms: Option<u64>,
    ) -> Result<
        (
            BTreeMap<String, Vec<SlotObservation>>,
            BTreeMap<String, Vec<SlotObservation>>,
        ),
        PoolError,
    > {
        Ok(self
            .store
            .load_scoped_slot_observations(task_profile_key, window_per_slot, since_ms)?)
    }

    pub fn summary_counts(&self) -> Result<LedgerSummary, PoolError> {
        Ok(self.store.pool_summary_counts()?)
    }

    pub fn summarize_slot_usage_windows(
        &self,
        since_today_ms: u64,
        since_7d_ms: u64,
    ) -> Result<BTreeMap<String, SlotUsageWindows>, PoolError> {
        Ok(self
            .store
            .summarize_slot_usage_windows(since_today_ms, since_7d_ms)?)
    }

    pub fn query_slot_ledger(
        &self,
        slot_id: &str,
        since_ms: Option<u64>,
        limit: usize,
    ) -> Result<SlotLedgerPage, PoolError> {
        Ok(self.store.query_slot_ledger(slot_id, since_ms, limit)?)
    }

    pub fn acquire_wave_leases_atomic(
        &mut self,
        repo_root: &Path,
        paths: &[String],
        mission_id: &str,
        wave_idx: u32,
        daemon_epoch: &str,
        now_ms: u64,
    ) -> Result<axon_store::WaveLeaseAcquisition, PoolError> {
        Ok(self.store_mut().acquire_wave_leases_atomic(
            repo_root,
            paths,
            mission_id,
            wave_idx,
            daemon_epoch,
            now_ms,
        )?)
    }

    pub fn release_wave_leases(
        &self,
        mission_id: &str,
        wave_idx: u32,
        daemon_epoch: &str,
    ) -> Result<usize, PoolError> {
        Ok(self
            .store()
            .release_wave_leases(mission_id, wave_idx, daemon_epoch)?)
    }

    pub fn release_mission_leases(
        &self,
        mission_id: &str,
        daemon_epoch: &str,
    ) -> Result<usize, PoolError> {
        Ok(self
            .store()
            .release_mission_leases(mission_id, daemon_epoch)?)
    }

    pub fn reap_stale_epoch_leases(&self, current_daemon_epoch: &str) -> Result<usize, PoolError> {
        Ok(self.store().reap_stale_epoch_leases(current_daemon_epoch)?)
    }

    pub fn list_active_leases(
        &self,
        repo_root: Option<&Path>,
    ) -> Result<Vec<axon_store::WaveLeaseRecord>, PoolError> {
        Ok(self.store().list_active_leases(repo_root)?)
    }

    pub fn save_mission_checkpoint_and_release_leases(
        &mut self,
        checkpoint: &axon_store::MissionCheckpointRow,
        daemon_epoch: &str,
    ) -> Result<usize, PoolError> {
        Ok(self
            .store_mut()
            .save_mission_checkpoint_and_release_leases(checkpoint, daemon_epoch)?)
    }

    pub fn load_mission_checkpoint(
        &self,
        mission_id: &str,
    ) -> Result<Option<axon_store::MissionCheckpointRow>, PoolError> {
        Ok(self.store().load_mission_checkpoint(mission_id)?)
    }

    pub fn list_mission_checkpoints(
        &self,
        status_filter: Option<&str>,
    ) -> Result<Vec<axon_store::MissionCheckpointRow>, PoolError> {
        Ok(self.store().list_mission_checkpoints(status_filter)?)
    }

    pub fn delete_mission_checkpoint(&self, mission_id: &str) -> Result<bool, PoolError> {
        Ok(self.store().delete_mission_checkpoint(mission_id)?)
    }

    /// Query paginated, filtered, newest-first per-call usage rows across `dispatch_log`.
    pub fn query_usage_calls(&self, query: &UsageCallsQuery) -> Result<UsageCallsPage, PoolError> {
        validate_time_bounds(query.since_ms, query.until_ms)?;
        let limit = if query.limit == 0 {
            50
        } else {
            query.limit.clamp(1, 500)
        };
        let cursor_pair = match query.cursor.as_deref() {
            Some(raw) => Some(parse_usage_cursor(raw)?),
            None => None,
        };
        let status_filter = query
            .status
            .as_deref()
            .map(canonical_usage_status)
            .filter(|s| !s.is_empty());
        let slot_filter = query
            .slot_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let model_filter = query
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let mut filtered: Vec<DispatchLogEntry> = self
            .store
            .query_dispatch_logs(None)?
            .into_iter()
            .filter(|row| {
                if let Some(since) = query.since_ms
                    && row.created_at_ms < since
                {
                    return false;
                }
                if let Some(until) = query.until_ms
                    && row.created_at_ms > until
                {
                    return false;
                }
                if let Some(slot) = slot_filter
                    && row.slot_id != slot
                {
                    return false;
                }
                if let Some(model) = model_filter
                    && row.model != model
                {
                    return false;
                }
                if let Some(status) = status_filter.as_deref()
                    && canonical_usage_status(&row.status) != status
                {
                    return false;
                }
                true
            })
            .collect();

        filtered.sort_by(|a, b| {
            b.created_at_ms
                .cmp(&a.created_at_ms)
                .then_with(|| b.request_id.cmp(&a.request_id))
        });

        let total = filtered.len();
        let start = if let Some((cursor_ts, cursor_id)) = cursor_pair {
            if let Some(idx) = filtered
                .iter()
                .position(|r| r.created_at_ms == cursor_ts && r.request_id == cursor_id)
            {
                idx.saturating_add(1)
            } else {
                filtered
                    .iter()
                    .position(|r| {
                        r.created_at_ms < cursor_ts
                            || (r.created_at_ms == cursor_ts && r.request_id.as_str() < cursor_id)
                    })
                    .unwrap_or(total)
            }
        } else {
            query.offset.min(total)
        };

        let items: Vec<DispatchLogEntry> = filtered.into_iter().skip(start).take(limit).collect();
        let has_more = start.saturating_add(items.len()) < total;
        let next_cursor = if has_more {
            items
                .last()
                .map(|last| format!("{}:{}", last.created_at_ms, last.request_id))
        } else {
            None
        };

        Ok(UsageCallsPage {
            total,
            limit,
            offset: start,
            has_more,
            next_cursor,
            items,
        })
    }

    /// Aggregate global, per-slot, and per-model usage, cache, cost, and latency metrics.
    pub fn query_usage_summary(
        &self,
        filter: &UsageSummaryFilter,
    ) -> Result<UsageSummaryReport, PoolError> {
        validate_time_bounds(filter.since_ms, filter.until_ms)?;
        let slot_filter = filter
            .slot_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let mut global = BucketAcc::default();
        let mut by_slot: BTreeMap<String, BucketAcc> = BTreeMap::new();
        let mut by_model: BTreeMap<String, BucketAcc> = BTreeMap::new();

        for row in self.store.query_dispatch_logs(None)? {
            if let Some(since) = filter.since_ms
                && row.created_at_ms < since
            {
                continue;
            }
            if let Some(until) = filter.until_ms
                && row.created_at_ms > until
            {
                continue;
            }
            if let Some(slot) = slot_filter
                && row.slot_id != slot
            {
                continue;
            }
            global.push(&row);
            by_slot.entry(row.slot_id.clone()).or_default().push(&row);
            by_model.entry(row.model.clone()).or_default().push(&row);
        }

        Ok(UsageSummaryReport {
            global: global.finish(),
            by_slot: by_slot.into_iter().map(|(k, v)| (k, v.finish())).collect(),
            by_model: by_model.into_iter().map(|(k, v)| (k, v.finish())).collect(),
        })
    }
}

/// Filter and pagination specification for `PoolLedger::query_usage_calls`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UsageCallsQuery {
    pub limit: usize,
    pub offset: usize,
    pub cursor: Option<String>,
    pub slot_id: Option<String>,
    pub model: Option<String>,
    pub status: Option<String>,
    pub since_ms: Option<u64>,
    pub until_ms: Option<u64>,
}

/// Paginated result returned by `PoolLedger::query_usage_calls`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageCallsPage {
    pub total: usize,
    pub limit: usize,
    pub offset: usize,
    pub has_more: bool,
    pub next_cursor: Option<String>,
    pub items: Vec<DispatchLogEntry>,
}

/// Filter specification for `PoolLedger::query_usage_summary`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UsageSummaryFilter {
    pub since_ms: Option<u64>,
    pub until_ms: Option<u64>,
    pub slot_id: Option<String>,
}

/// Aggregated invocation, token, cache, cost, and latency metrics for one slice.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageAggregateBucket {
    pub calls: u64,
    pub completed: u64,
    pub failed: u64,
    pub running: u64,
    pub cancelled: u64,
    pub success_rate: f64,
    pub prompt_tokens: u64,
    pub uncached_prompt_tokens: u64,
    pub cached_prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
    pub token_known_calls: u64,
    pub cache_known_calls: u64,
    pub cache_hit_rate: Option<f64>,
    pub cache_hit_rate_pct: Option<f64>,
    pub cost_known_calls: u64,
    pub cost_unknown_calls: u64,
    pub known_cost_by_unit: BTreeMap<String, u64>,
    pub avg_latency_ms: Option<u64>,
    pub p50_latency_ms: Option<u64>,
    pub p95_latency_ms: Option<u64>,
}

/// Global, per-slot, and per-model summary returned by `PoolLedger::query_usage_summary`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageSummaryReport {
    pub global: UsageAggregateBucket,
    pub by_slot: BTreeMap<String, UsageAggregateBucket>,
    pub by_model: BTreeMap<String, UsageAggregateBucket>,
}

/// Normalize dispatch status strings for consistent filtering and aggregation.
pub fn canonical_usage_status(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "ok" | "completed" => "completed".to_string(),
        "error" | "failed" => "failed".to_string(),
        other => other.to_string(),
    }
}

fn validate_time_bounds(since_ms: Option<u64>, until_ms: Option<u64>) -> Result<(), PoolError> {
    if let (Some(since), Some(until)) = (since_ms, until_ms)
        && since > until
    {
        return Err(PoolError::InvalidConfig(
            "since_ms must be <= until_ms".into(),
        ));
    }
    Ok(())
}

fn parse_usage_cursor(raw: &str) -> Result<(u64, &str), PoolError> {
    let trimmed = raw.trim();
    let (ts_raw, req_id) = trimmed
        .split_once(':')
        .ok_or_else(|| PoolError::InvalidConfig("invalid cursor format".into()))?;
    let ts = ts_raw
        .parse::<u64>()
        .map_err(|_| PoolError::InvalidConfig("invalid cursor format".into()))?;
    if req_id.is_empty() {
        return Err(PoolError::InvalidConfig("invalid cursor format".into()));
    }
    Ok((ts, req_id))
}

#[derive(Default)]
struct BucketAcc {
    calls: u64,
    completed: u64,
    failed: u64,
    running: u64,
    cancelled: u64,
    prompt_tokens: u64,
    uncached_prompt_tokens: u64,
    cached_prompt_tokens: u64,
    completion_tokens: u64,
    total_tokens: u64,
    token_known_calls: u64,
    cache_known_calls: u64,
    cost_known_calls: u64,
    cost_unknown_calls: u64,
    known_cost_by_unit: BTreeMap<String, u64>,
    latencies: Vec<u64>,
}

impl BucketAcc {
    fn push(&mut self, row: &DispatchLogEntry) {
        self.calls = self.calls.saturating_add(1);
        let status = canonical_usage_status(&row.status);
        match status.as_str() {
            "completed" => self.completed = self.completed.saturating_add(1),
            "cancelled" => self.cancelled = self.cancelled.saturating_add(1),
            "running" => self.running = self.running.saturating_add(1),
            "failed" | "timeout" | "empty_output" | "truncated" | "blocked_l0" => {
                self.failed = self.failed.saturating_add(1);
            }
            _ => {}
        }
        if status != "running" {
            self.latencies.push(row.latency_ms);
        }

        if row.prompt_tokens.is_some()
            || row.completion_tokens.is_some()
            || row.total_tokens.is_some()
        {
            self.token_known_calls = self.token_known_calls.saturating_add(1);
        }
        let cached = row.cached_prompt_tokens.unwrap_or(0);
        if let Some(prompt) = row.prompt_tokens {
            self.prompt_tokens = self.prompt_tokens.saturating_add(prompt);
            self.uncached_prompt_tokens = self
                .uncached_prompt_tokens
                .saturating_add(prompt.saturating_sub(cached));
        }
        if let Some(c) = row.cached_prompt_tokens {
            self.cached_prompt_tokens = self.cached_prompt_tokens.saturating_add(c);
            self.cache_known_calls = self.cache_known_calls.saturating_add(1);
        }
        if let Some(completion) = row.completion_tokens {
            self.completion_tokens = self.completion_tokens.saturating_add(completion);
        }
        let row_total = row.total_tokens.unwrap_or_else(|| {
            row.prompt_tokens
                .unwrap_or(0)
                .saturating_add(row.completion_tokens.unwrap_or(0))
        });
        self.total_tokens = self.total_tokens.saturating_add(row_total);

        if row.cost_known
            && let (Some(unit), Some(amount)) = (&row.cost_unit, row.cost_amount)
        {
            self.cost_known_calls = self.cost_known_calls.saturating_add(1);
            let cur = self.known_cost_by_unit.get(unit).copied().unwrap_or(0);
            self.known_cost_by_unit
                .insert(unit.clone(), cur.saturating_add(amount));
        } else {
            self.cost_unknown_calls = self.cost_unknown_calls.saturating_add(1);
        }
    }

    fn finish(mut self) -> UsageAggregateBucket {
        let success_rate = if self.calls == 0 {
            0.0
        } else {
            self.completed as f64 / self.calls as f64
        };
        let cache_hit_rate = if self.prompt_tokens > 0 && self.cache_known_calls > 0 {
            Some((self.cached_prompt_tokens as f64 / self.prompt_tokens as f64).clamp(0.0, 1.0))
        } else {
            None
        };
        let cache_hit_rate_pct = cache_hit_rate.map(|r| (r * 10_000.0).round() / 100.0);

        self.latencies.sort_unstable();
        let (avg_latency_ms, p50_latency_ms, p95_latency_ms) = if self.latencies.is_empty() {
            (None, None, None)
        } else {
            let sum: u128 = self.latencies.iter().map(|v| *v as u128).sum();
            let avg = (sum / self.latencies.len() as u128) as u64;
            (
                Some(avg),
                nearest_rank_percentile(&self.latencies, 50.0),
                nearest_rank_percentile(&self.latencies, 95.0),
            )
        };

        UsageAggregateBucket {
            calls: self.calls,
            completed: self.completed,
            failed: self.failed,
            running: self.running,
            cancelled: self.cancelled,
            success_rate,
            prompt_tokens: self.prompt_tokens,
            uncached_prompt_tokens: self.uncached_prompt_tokens,
            cached_prompt_tokens: self.cached_prompt_tokens,
            completion_tokens: self.completion_tokens,
            total_tokens: self.total_tokens,
            token_known_calls: self.token_known_calls,
            cache_known_calls: self.cache_known_calls,
            cache_hit_rate,
            cache_hit_rate_pct,
            cost_known_calls: self.cost_known_calls,
            cost_unknown_calls: self.cost_unknown_calls,
            known_cost_by_unit: self.known_cost_by_unit,
            avg_latency_ms,
            p50_latency_ms,
            p95_latency_ms,
        }
    }
}

fn nearest_rank_percentile(sorted: &[u64], pct: f64) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = (((pct / 100.0) * sorted.len() as f64).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    Some(sorted[idx])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[allow(clippy::too_many_arguments)]
    fn seed_row(
        ledger: &PoolLedger,
        req_id: &str,
        slot_id: &str,
        model: &str,
        status: &str,
        created_at_ms: u64,
        latency_ms: u64,
        prompt_tokens: Option<u64>,
        cached_prompt_tokens: Option<u64>,
        completion_tokens: Option<u64>,
        total_tokens: Option<u64>,
        cost_known: bool,
        cost_unit: Option<&str>,
        cost_amount: Option<u64>,
    ) {
        ledger
            .record_start(&DispatchStart::minimal(
                req_id,
                "openai_http",
                slot_id,
                "openai",
                model,
                "free_pool",
                created_at_ms,
            ))
            .unwrap();
        if status == "running" {
            return;
        }
        ledger
            .record_finish(&DispatchFinish {
                request_id: req_id,
                status,
                prompt_tokens,
                completion_tokens,
                total_tokens,
                cached_prompt_tokens,
                finish_reason: Some("stop"),
                cost_known,
                cost_unit,
                cost_amount,
                latency_ms,
                error_code: None,
                finished_at_ms: created_at_ms + latency_ms,
                empty_output: false,
                failure_class: None,
                failure_reason: None,
                timings: StageTimings::default(),
                redaction_hits: None,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
            })
            .unwrap();
    }

    #[test]
    fn usage_queries_handle_empty_db_and_invalid_inputs() {
        let ledger = PoolLedger::open_in_memory().unwrap();
        let page = ledger
            .query_usage_calls(&UsageCallsQuery::default())
            .unwrap();
        assert_eq!(page.total, 0);
        assert_eq!(page.limit, 50);
        assert!(!page.has_more);
        assert!(page.next_cursor.is_none());
        assert!(page.items.is_empty());

        let summary = ledger
            .query_usage_summary(&UsageSummaryFilter::default())
            .unwrap();
        assert_eq!(summary.global.calls, 0);
        assert_eq!(summary.global.success_rate, 0.0);
        assert!(summary.global.avg_latency_ms.is_none());
        assert!(summary.by_slot.is_empty());
        assert!(summary.by_model.is_empty());

        let bad_cursor = UsageCallsQuery {
            cursor: Some("not-a-cursor".into()),
            ..Default::default()
        };
        assert!(matches!(
            ledger.query_usage_calls(&bad_cursor),
            Err(PoolError::InvalidConfig(_))
        ));
        let bad_bounds = UsageSummaryFilter {
            since_ms: Some(200),
            until_ms: Some(100),
            ..Default::default()
        };
        assert!(matches!(
            ledger.query_usage_summary(&bad_bounds),
            Err(PoolError::InvalidConfig(_))
        ));
    }

    #[test]
    fn usage_calls_cursor_pagination_and_summary_edge_cases() {
        let ledger = PoolLedger::open_in_memory().unwrap();
        seed_row(
            &ledger,
            "r1",
            "s1",
            "m1",
            "ok",
            1000,
            0,
            Some(100),
            Some(150),
            Some(20),
            None,
            true,
            Some("usd_micros"),
            Some(12),
        );
        seed_row(
            &ledger,
            "r2",
            "s1",
            "m1",
            "completed",
            1000,
            100,
            Some(100),
            Some(50),
            Some(30),
            Some(130),
            true,
            Some("usd_micros"),
            None,
        );
        seed_row(
            &ledger, "r3", "s2", "m2", "error", 2000, 200, None, None, None, None, false, None,
            None,
        );
        seed_row(
            &ledger,
            "r4",
            "s2",
            "m2",
            "cancelled",
            3000,
            300,
            Some(200),
            None,
            Some(50),
            Some(250),
            true,
            Some("credits"),
            Some(5),
        );
        seed_row(
            &ledger, "r5", "s1", "m2", "running", 4000, 9999, None, None, None, None, false, None,
            None,
        );

        let p1 = ledger
            .query_usage_calls(&UsageCallsQuery {
                limit: 2,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(p1.total, 5);
        assert!(p1.has_more);
        assert_eq!(
            p1.items
                .iter()
                .map(|r| r.request_id.as_str())
                .collect::<Vec<_>>(),
            vec!["r5", "r4"]
        );

        let p2 = ledger
            .query_usage_calls(&UsageCallsQuery {
                limit: 2,
                cursor: p1.next_cursor,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            p2.items
                .iter()
                .map(|r| r.request_id.as_str())
                .collect::<Vec<_>>(),
            vec!["r3", "r2"]
        );

        let p3 = ledger
            .query_usage_calls(&UsageCallsQuery {
                limit: 2,
                cursor: p2.next_cursor,
                ..Default::default()
            })
            .unwrap();
        assert!(!p3.has_more);
        assert_eq!(
            p3.items
                .iter()
                .map(|r| r.request_id.as_str())
                .collect::<Vec<_>>(),
            vec!["r1"]
        );

        let clamped = ledger
            .query_usage_calls(&UsageCallsQuery {
                limit: 9999,
                status: Some("completed".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(clamped.limit, 500);
        assert_eq!(clamped.total, 2);

        let sum = ledger
            .query_usage_summary(&UsageSummaryFilter::default())
            .unwrap();
        assert_eq!(sum.global.calls, 5);
        assert_eq!(sum.global.completed, 2);
        assert_eq!(sum.global.failed, 1);
        assert_eq!(sum.global.cancelled, 1);
        assert_eq!(sum.global.running, 1);
        assert_eq!(sum.global.prompt_tokens, 400);
        assert_eq!(sum.global.uncached_prompt_tokens, 250);
        assert_eq!(sum.global.cached_prompt_tokens, 200);
        assert_eq!(sum.global.cache_known_calls, 2);
        assert_eq!(sum.global.cache_hit_rate, Some(0.5));
        assert_eq!(sum.global.cache_hit_rate_pct, Some(50.0));
        assert_eq!(sum.global.cost_known_calls, 2);
        assert_eq!(sum.global.cost_unknown_calls, 3);
        assert_eq!(sum.global.known_cost_by_unit.get("usd_micros"), Some(&12));
        assert_eq!(sum.global.known_cost_by_unit.get("credits"), Some(&5));
        assert_eq!(sum.global.avg_latency_ms, Some(150));
        assert_eq!(sum.global.p50_latency_ms, Some(100));
        assert_eq!(sum.global.p95_latency_ms, Some(300));
    }
}
