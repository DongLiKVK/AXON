//! Minimal deterministic regression tests targeting S1 mutation-kill survivors in `axon-store`.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use axon_store::{
    MAX_NEGATIVE_SUMMARY_BYTES, SqliteStore, StageTimings, StoredDispatchRow, WaveLeaseAcquisition,
    accumulate_logical_task_cost, sanitize_and_truncate_summary,
};

struct TempDbGuard(PathBuf);

impl TempDbGuard {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let name = format!("axon-s1-{tag}-{}-{seq}.db", std::process::id());
        Self(std::env::temp_dir().join(name))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDbGuard {
    fn drop(&mut self) {
        let base = self.0.to_string_lossy();
        let _ = std::fs::remove_file(&self.0);
        let _ = std::fs::remove_file(format!("{base}-wal"));
        let _ = std::fs::remove_file(format!("{base}-shm"));
    }
}

/// Kills `crates/axon-store/src/negative_results.rs:245` (`idx >= bytes.len()` -> `idx > bytes.len()`).
#[test]
fn sanitize_summary_handles_aws_key_at_exact_end_of_input() {
    let sample = ["AK", "IA", "0123456789ABCDEF"].concat();
    let redacted = sanitize_and_truncate_summary(&sample, MAX_NEGATIVE_SUMMARY_BYTES);
    assert_eq!(redacted, "<REDACTED:aws_access_key>");
}

/// Kills `crates/axon-store/src/pool_ledger/queries.rs:397` (`.saturating_sub(cached)` -> `.saturating_sub(0)`).
#[test]
fn accumulate_logical_task_cost_subtracts_cached_prompt_tokens() {
    let row = StoredDispatchRow {
        request_id: "req-s1-1".into(),
        backend_kind: "http".into(),
        slot_id: "slot-s1".into(),
        family: "test".into(),
        model: "model".into(),
        cost_tier: "free_pool".into(),
        status: "ok".into(),
        prompt_tokens: Some(1_000),
        completion_tokens: Some(50),
        total_tokens: Some(1_050),
        cost_known: true,
        cost_unit: Some("logical_units".into()),
        cost_amount: Some(0),
        latency_ms: 10,
        error_code: None,
        created_at_ms: 1_000,
        finished_at_ms: Some(1_010),
        run_id: None,
        logical_task_id: Some("lt-s1".into()),
        task_id: None,
        attempt_id: None,
        reservation_id: None,
        empty_output: false,
        failure_class: None,
        failure_reason: None,
        timings: StageTimings::default(),
        prefix_hash: None,
        prefix_bytes: 0,
        redaction_hits: 0,
        redaction_categories: None,
        routing_reason: None,
        routing_snapshot_sha256: None,
        cached_prompt_tokens: Some(400),
        finish_reason: Some("stop".into()),
        verification_outcome: "unverified".into(),
        failure_signature: None,
        tests_run: None,
        baseline_tests_run: None,
        task_profile_key: None,
    };

    let summary = accumulate_logical_task_cost("lt-s1", &[row]);
    assert_eq!(summary.token_breakdown.uncached_prompt_tokens, Some(600));
    assert_eq!(summary.token_breakdown.cached_prompt_tokens, Some(400));
    assert_eq!(summary.token_breakdown.known_cache_split_rows, 1);
}

/// Kills `crates/axon-store/src/mission_leases.rs:123` (`if self.read_only` -> `if !self.read_only`).
#[test]
fn acquire_wave_leases_enforces_read_only_guard() {
    let db = TempDbGuard::new("lease-ro");
    let mut writable = SqliteStore::open(db.path()).expect("open writable store");
    let acq = writable
        .acquire_wave_leases_atomic(
            Path::new("repo"),
            &["src/lib.rs".to_string()],
            "m1",
            0,
            "ep1",
            1_000,
        )
        .expect("writable acquire must succeed");
    assert!(matches!(acq, WaveLeaseAcquisition::Acquired(_)));
    drop(writable);

    let mut ro = SqliteStore::open_read_only(db.path()).expect("open read-only store");
    let err = ro
        .acquire_wave_leases_atomic(
            Path::new("repo"),
            &["src/other.rs".to_string()],
            "m2",
            0,
            "ep1",
            1_001,
        )
        .expect_err("read-only acquire must fail");
    assert!(err.is_read_only(), "expected read-only error, got {err:?}");
}
