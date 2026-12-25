//! Pure, zero-I/O 4-round zero-progress spin circuit breaker for `axon-swarm`.
//!
//! Strips volatile scheduling metadata before hashing progress observations so
//! heartbeat churn, timestamps, and poll sequence numbers never mask a stalled wave.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

/// Default number of consecutive unchanged observation rounds before tripping.
pub const DEFAULT_ZERO_PROGRESS_ROUNDS: usize = 4;

const SCHEDULING_METADATA_KEYS: &[&str] = &[
    "timestampMs",
    "timestamp_ms",
    "tsMs",
    "ts_ms",
    "elapsedMs",
    "elapsed_ms",
    "idleMs",
    "idle_ms",
    "queueWaitMs",
    "queue_wait_ms",
    "heartbeatCount",
    "heartbeat_count",
    "pollSeq",
    "poll_seq",
    "lastActivityAtMs",
    "last_activity_at_ms",
    "stageChangedAtMs",
    "stage_changed_at_ms",
    "requestId",
    "request_id",
    "attemptId",
    "attempt_id",
    "slotId",
    "slot_id",
    "startedAtMs",
    "started_at_ms",
    "generation",
    "seq",
];

fn is_scheduling_metadata_key(key: &str) -> bool {
    SCHEDULING_METADATA_KEYS.contains(&key)
}

/// Recursively remove volatile scheduling metadata keys from JSON objects while
/// preserving arrays and primitives and ordering object keys deterministically.
pub fn strip_scheduling_metadata(val: &Value) -> Value {
    match val {
        Value::Object(map) => {
            let mut sorted: BTreeMap<&str, Value> = BTreeMap::new();
            for (k, v) in map {
                if !is_scheduling_metadata_key(k) {
                    sorted.insert(k.as_str(), strip_scheduling_metadata(v));
                }
            }
            let mut out = Map::with_capacity(sorted.len());
            for (k, v) in sorted {
                out.insert(k.to_owned(), v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(strip_scheduling_metadata).collect()),
        primitive => primitive.clone(),
    }
}

/// Snapshot of observable worker/wave progress for spin detection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressObservation {
    pub source_digest: String,
    pub result_payload: Value,
}

/// Decision returned after evaluating a [`ProgressObservation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpinBreakerDecision {
    Baseline,
    Progress,
    Stale {
        consecutive_rounds: usize,
    },
    TripToIndependentVerify {
        consecutive_rounds: usize,
        frozen_fingerprint: String,
    },
}

/// Stateful zero-progress spin circuit breaker.
#[derive(Debug, Clone)]
pub struct SpinCircuitBreaker {
    threshold: usize,
    last_fingerprint: Option<String>,
    stale_rounds: usize,
    tripped: bool,
}

impl SpinCircuitBreaker {
    /// Construct a circuit breaker tripping after `threshold` consecutive unchanged rounds.
    /// `threshold` is clamped to at least 1.
    pub fn new(threshold: usize) -> Self {
        Self {
            threshold: threshold.max(1),
            last_fingerprint: None,
            stale_rounds: 0,
            tripped: false,
        }
    }

    /// Number of consecutive stale rounds observed since the last progress change.
    pub fn stale_rounds(&self) -> usize {
        self.stale_rounds
    }

    /// Whether the breaker has tripped at least once.
    pub fn is_tripped(&self) -> bool {
        self.tripped
    }

    /// Record a new progress observation and decide whether progress was made or the wave is spinning.
    pub fn observe(&mut self, obs: &ProgressObservation) -> SpinBreakerDecision {
        let fp = canonical_fingerprint(obs);
        match self.last_fingerprint.as_deref() {
            None => {
                self.last_fingerprint = Some(fp);
                SpinBreakerDecision::Baseline
            }
            Some(prev) if prev != fp.as_str() => {
                self.stale_rounds = 0;
                self.last_fingerprint = Some(fp);
                SpinBreakerDecision::Progress
            }
            Some(_) => {
                self.stale_rounds = self.stale_rounds.saturating_add(1);
                if self.stale_rounds >= self.threshold {
                    self.tripped = true;
                    SpinBreakerDecision::TripToIndependentVerify {
                        consecutive_rounds: self.stale_rounds,
                        frozen_fingerprint: fp,
                    }
                } else {
                    SpinBreakerDecision::Stale {
                        consecutive_rounds: self.stale_rounds,
                    }
                }
            }
        }
    }
}

fn canonical_fingerprint(obs: &ProgressObservation) -> String {
    let stripped = strip_scheduling_metadata(&obs.result_payload);
    let canonical_json = serde_json::to_string(&stripped).unwrap_or_default();
    let mut bytes = Vec::with_capacity(obs.source_digest.len() + 1 + canonical_json.len());
    bytes.extend_from_slice(obs.source_digest.as_bytes());
    bytes.push(0);
    bytes.extend_from_slice(canonical_json.as_bytes());
    axon_core::sha256_hex(&bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn strip_scheduling_metadata_removes_volatile_fields_recursively() {
        let raw = json!({
            "b": 2,
            "a": 1,
            "timestampMs": 1000,
            "timestamp_ms": 1001,
            "tsMs": 1002,
            "ts_ms": 1003,
            "elapsedMs": 50,
            "elapsed_ms": 51,
            "idleMs": 10,
            "idle_ms": 11,
            "queueWaitMs": 5,
            "queue_wait_ms": 6,
            "heartbeatCount": 7,
            "heartbeat_count": 8,
            "pollSeq": 9,
            "poll_seq": 10,
            "lastActivityAtMs": 11,
            "last_activity_at_ms": 12,
            "stageChangedAtMs": 13,
            "stage_changed_at_ms": 14,
            "requestId": "req-1",
            "request_id": "req-2",
            "attemptId": "att-1",
            "attempt_id": "att-2",
            "slotId": "slot-1",
            "slot_id": "slot-2",
            "startedAtMs": 15,
            "started_at_ms": 16,
            "generation": 3,
            "seq": 42,
            "nested": {
                "status": "running",
                "heartbeatCount": 99,
                "seq": 100
            },
            "items": [
                {"ok": true, "elapsedMs": 123},
                "keep"
            ]
        });

        let stripped = strip_scheduling_metadata(&raw);
        assert_eq!(
            stripped,
            json!({
                "a": 1,
                "b": 2,
                "items": [{"ok": true}, "keep"],
                "nested": {"status": "running"}
            })
        );
    }

    #[test]
    fn four_unchanged_rounds_after_baseline_trip_despite_metadata_churn() {
        let mut breaker = SpinCircuitBreaker::new(DEFAULT_ZERO_PROGRESS_ROUNDS);
        let obs = |poll: u64, ts: u64| ProgressObservation {
            source_digest: "tree-abc123".into(),
            result_payload: json!({
                "completed": 1,
                "active": 2,
                "timestampMs": ts,
                "pollSeq": poll,
                "heartbeatCount": poll,
                "requestId": format!("req-{poll}"),
                "nested": {
                    "elapsed_ms": ts,
                    "detail": "waiting"
                }
            }),
        };

        assert_eq!(breaker.observe(&obs(0, 100)), SpinBreakerDecision::Baseline);
        assert_eq!(breaker.stale_rounds(), 0);
        assert!(!breaker.is_tripped());

        assert_eq!(
            breaker.observe(&obs(1, 200)),
            SpinBreakerDecision::Stale {
                consecutive_rounds: 1
            }
        );
        assert_eq!(
            breaker.observe(&obs(2, 300)),
            SpinBreakerDecision::Stale {
                consecutive_rounds: 2
            }
        );
        assert_eq!(
            breaker.observe(&obs(3, 400)),
            SpinBreakerDecision::Stale {
                consecutive_rounds: 3
            }
        );
        assert!(!breaker.is_tripped());

        let decision = breaker.observe(&obs(4, 500));
        match decision {
            SpinBreakerDecision::TripToIndependentVerify {
                consecutive_rounds,
                frozen_fingerprint,
            } => {
                assert_eq!(consecutive_rounds, 4);
                assert_eq!(frozen_fingerprint.len(), 64);
            }
            other => panic!("expected TripToIndependentVerify, got {other:?}"),
        }
        assert!(breaker.is_tripped());
        assert_eq!(breaker.stale_rounds(), 4);
    }

    #[test]
    fn real_source_digest_or_payload_change_resets_to_progress() {
        let mut breaker = SpinCircuitBreaker::new(DEFAULT_ZERO_PROGRESS_ROUNDS);
        let base = ProgressObservation {
            source_digest: "tree-1".into(),
            result_payload: json!({"completed": 0, "pollSeq": 1}),
        };
        assert_eq!(breaker.observe(&base), SpinBreakerDecision::Baseline);
        assert_eq!(
            breaker.observe(&ProgressObservation {
                source_digest: "tree-1".into(),
                result_payload: json!({"completed": 0, "pollSeq": 2}),
            }),
            SpinBreakerDecision::Stale {
                consecutive_rounds: 1
            }
        );

        // Source digest change resets stale rounds to 0.
        assert_eq!(
            breaker.observe(&ProgressObservation {
                source_digest: "tree-2".into(),
                result_payload: json!({"completed": 0, "pollSeq": 3}),
            }),
            SpinBreakerDecision::Progress
        );
        assert_eq!(breaker.stale_rounds(), 0);

        // Real payload change also resets stale rounds to 0.
        assert_eq!(
            breaker.observe(&ProgressObservation {
                source_digest: "tree-2".into(),
                result_payload: json!({"completed": 0, "pollSeq": 4}),
            }),
            SpinBreakerDecision::Stale {
                consecutive_rounds: 1
            }
        );
        assert_eq!(
            breaker.observe(&ProgressObservation {
                source_digest: "tree-2".into(),
                result_payload: json!({"completed": 1, "pollSeq": 5}),
            }),
            SpinBreakerDecision::Progress
        );
        assert_eq!(breaker.stale_rounds(), 0);
        assert!(!breaker.is_tripped());
    }

    #[test]
    fn threshold_zero_is_clamped_to_one() {
        let mut breaker = SpinCircuitBreaker::new(0);
        let obs = ProgressObservation {
            source_digest: "d".into(),
            result_payload: json!({"x": 1}),
        };
        assert_eq!(breaker.observe(&obs), SpinBreakerDecision::Baseline);
        assert!(matches!(
            breaker.observe(&obs),
            SpinBreakerDecision::TripToIndependentVerify {
                consecutive_rounds: 1,
                ..
            }
        ));
    }
}
