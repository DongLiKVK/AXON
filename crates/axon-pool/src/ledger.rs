//! Unified SQLite WAL dispatch and slot-health ledger backed by `axon_store::SqliteStore`.
//!
//! Preserves the existing `PoolLedger` API while unifying storage onto `SqliteStore`
//! (single SQLite WAL connection compatible with legacy 18-column `pool.db` and `v0.1.x` DBs).
//! Never persists prompts, completion texts, API keys, or authorization headers.

use std::collections::BTreeMap;
use std::path::Path;

use axon_store::{
    SqliteStore, StoredDispatchFinish, StoredDispatchRow, StoredDispatchStart, StoredLedgerSummary,
    StoredSlotHealth, StoredSlotObservation,
};

pub use axon_store::{
    DispatchFailureClass, LogicalTaskDeliveryCost, NewNegativeResult, StageTimings,
    StoredDispatchVerification, StoredNegativeResult,
    StoredSlotLedgerPage, StoredSlotLedgerPage as SlotLedgerPage,
    StoredSlotUsageSummary, StoredSlotUsageSummary as SlotUsageSummary,
    StoredSlotUsageWindows, StoredSlotUsageWindows as SlotUsageWindows,
    TokenUsageBreakdown, VerificationOutcome,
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

    pub fn release_wave_leases(&self, mission_id: &str, wave_idx: u32) -> Result<usize, PoolError> {
        Ok(self.store().release_wave_leases(mission_id, wave_idx)?)
    }

    pub fn release_mission_leases(&self, mission_id: &str) -> Result<usize, PoolError> {
        Ok(self.store().release_mission_leases(mission_id)?)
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
    ) -> Result<usize, PoolError> {
        Ok(self
            .store_mut()
            .save_mission_checkpoint_and_release_leases(checkpoint)?)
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
}
