//! Commands (inputs), events (immutable facts), and effects (external actions) for `axon-core`.

use serde::{Deserialize, Serialize};

use crate::budget::BudgetUnitSpec;
use crate::error::CoreError;
use crate::types::{ExecutionStatus, MergeStatus, VerificationStatus, validate_id};

/// External command handed to [`crate::KernelState::transition`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    InitializeRun {
        budgets: Vec<BudgetUnitSpec>,
    },
    CreateTask {
        task_id: String,
        title: String,
    },
    ReserveBudget {
        reservation_id: String,
        task_id: String,
        unit: String,
        amount: u64,
    },
    DispatchAttempt {
        task_id: String,
        attempt_id: String,
        reservation_id: String,
        baseline_commit: String,
    },
    FinishExecution {
        task_id: String,
        attempt_id: String,
        status: ExecutionStatus,
        summary: String,
    },
    RecordVerification {
        task_id: String,
        attempt_id: String,
        status: VerificationStatus,
        exit_code: Option<i32>,
        tests_run: u32,
        tests_failed: u32,
        summary: String,
    },
    RecordBaselineCheck {
        task_id: String,
        attempt_id: String,
        observed_commit: String,
        clean: bool,
        reason: Option<String>,
    },
    RecordMerge {
        task_id: String,
        attempt_id: String,
        status: MergeStatus,
        merged_commit: Option<String>,
        patch_path: Option<String>,
        diagnostic: Option<String>,
    },
    RecordPostMergeVerification {
        task_id: String,
        attempt_id: String,
        status: VerificationStatus,
        exit_code: Option<i32>,
        tests_run: u32,
        tests_failed: u32,
        summary: String,
    },
    RecordDelivery {
        task_id: String,
        attempt_id: String,
    },
    SettleBudget {
        reservation_id: String,
        actual_amount: u64,
        note: Option<String>,
    },
    MarkBudgetUnknown {
        reservation_id: String,
        reason: String,
    },
    ReconcileBudgetUnknown {
        reservation_id: String,
        actual_amount: u64,
        note: Option<String>,
    },
    ReleaseBudget {
        reservation_id: String,
        reason: String,
    },
    CancelTask {
        task_id: String,
        reason: String,
    },
}

/// Pure side-effect descriptor returned by the kernel for outer layers to perform.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "effect", rename_all = "snake_case")]
pub enum Effect {
    ExecuteCandidate {
        task_id: String,
        attempt_id: String,
        baseline_commit: String,
    },
    RunVerification {
        task_id: String,
        attempt_id: String,
    },
    CheckBaseline {
        task_id: String,
        attempt_id: String,
        expected_commit: String,
    },
    MergeCandidate {
        task_id: String,
        attempt_id: String,
    },
    RunPostMergeVerification {
        task_id: String,
        attempt_id: String,
        merged_commit: String,
    },
    RollbackMerge {
        task_id: String,
        attempt_id: String,
        merged_commit: Option<String>,
    },
    PreservePatch {
        task_id: String,
        attempt_id: String,
        patch_path: Option<String>,
        reason: String,
    },
    AwaitReconciliation {
        task_id: String,
        reservation_id: String,
        unit: String,
        held_amount: u64,
        reason: String,
    },
}

/// Immutable fact appended to a run's event stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum EventPayload {
    RunInitialized {
        budgets: Vec<BudgetUnitSpec>,
    },
    TaskCreated {
        task_id: String,
        title: String,
    },
    BudgetReserved {
        reservation_id: String,
        task_id: String,
        unit: String,
        amount: u64,
    },
    AttemptDispatched {
        task_id: String,
        attempt_id: String,
        reservation_id: String,
        attempt_number: u32,
        baseline_commit: String,
    },
    ExecutionFinished {
        task_id: String,
        attempt_id: String,
        status: ExecutionStatus,
        summary: String,
    },
    VerificationRecorded {
        task_id: String,
        attempt_id: String,
        status: VerificationStatus,
        exit_code: Option<i32>,
        tests_run: u32,
        tests_failed: u32,
        summary: String,
    },
    BaselineChecked {
        task_id: String,
        attempt_id: String,
        observed_commit: String,
        clean: bool,
        reason: Option<String>,
    },
    MergeRecorded {
        task_id: String,
        attempt_id: String,
        status: MergeStatus,
        merged_commit: Option<String>,
        patch_path: Option<String>,
        diagnostic: Option<String>,
    },
    PostMergeVerificationRecorded {
        task_id: String,
        attempt_id: String,
        status: VerificationStatus,
        exit_code: Option<i32>,
        tests_run: u32,
        tests_failed: u32,
        summary: String,
    },
    DeliveryRecorded {
        task_id: String,
        attempt_id: String,
    },
    BudgetSettled {
        reservation_id: String,
        task_id: String,
        unit: String,
        reserved_amount: u64,
        actual_amount: u64,
        note: Option<String>,
    },
    BudgetMarkedUnknown {
        reservation_id: String,
        task_id: String,
        unit: String,
        held_amount: u64,
        reason: String,
    },
    BudgetUnknownReconciled {
        reservation_id: String,
        task_id: String,
        unit: String,
        held_amount: u64,
        actual_amount: u64,
        note: Option<String>,
    },
    BudgetReleased {
        reservation_id: String,
        task_id: String,
        unit: String,
        released_amount: u64,
        reason: String,
    },
    TaskCancelled {
        task_id: String,
        reason: String,
    },
}

/// Sequenced envelope around an [`EventPayload`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventEnvelope {
    pub seq: u64,
    pub run_id: String,
    pub event_id: String,
    pub idempotency_key: Option<String>,
    pub timestamp_ms: u64,
    pub payload: EventPayload,
}

impl EventPayload {
    /// Serialize this event payload into canonical JSON.
    pub fn to_canonical_json(&self) -> Result<String, CoreError> {
        serde_json::to_string(self).map_err(|e| CoreError::Serialization(e.to_string()))
    }

    /// Deserialize an [`EventPayload`] from JSON, explicitly rejecting empty or whitespace-only input.
    pub fn from_json_str(raw: &str) -> Result<Self, CoreError> {
        if raw.trim().is_empty() {
            return Err(CoreError::Serialization(
                "event payload JSON must not be empty".to_string(),
            ));
        }
        serde_json::from_str(raw).map_err(|e| CoreError::Serialization(e.to_string()))
    }
}

impl EventEnvelope {
    /// Validate envelope identifiers and ensure the sequence number is strictly positive (`>= 1`).
    pub fn validate_boundary(&self) -> Result<(), CoreError> {
        validate_id("run_id", &self.run_id)?;
        validate_id("event_id", &self.event_id)?;
        if let Some(key) = self.idempotency_key.as_deref() {
            validate_id("idempotency_key", key)?;
        }
        if self.seq == 0 {
            return Err(CoreError::OutOfOrderSequence {
                run_id: self.run_id.clone(),
                expected: 1,
                actual: 0,
            });
        }
        Ok(())
    }

    /// Validate that this envelope's sequence is the exact checked successor of `last_seq`.
    pub fn validate_sequence_after(&self, last_seq: u64) -> Result<(), CoreError> {
        self.validate_boundary()?;
        let expected = last_seq
            .checked_add(1)
            .ok_or_else(|| CoreError::ArithmeticOverflow {
                context: "event sequence".to_string(),
            })?;
        if self.seq != expected {
            return Err(CoreError::OutOfOrderSequence {
                run_id: self.run_id.clone(),
                expected,
                actual: self.seq,
            });
        }
        Ok(())
    }

    /// Return the next sequence number after this envelope, guarding against `u64::MAX` overflow.
    pub fn next_seq(&self) -> Result<u64, CoreError> {
        if self.seq == 0 {
            return Err(CoreError::OutOfOrderSequence {
                run_id: self.run_id.clone(),
                expected: 1,
                actual: 0,
            });
        }
        self.seq
            .checked_add(1)
            .ok_or_else(|| CoreError::ArithmeticOverflow {
                context: "event sequence".to_string(),
            })
    }

    /// Validate boundary invariants and serialize this envelope into canonical JSON.
    pub fn to_canonical_json(&self) -> Result<String, CoreError> {
        self.validate_boundary()?;
        serde_json::to_string(self).map_err(|e| CoreError::Serialization(e.to_string()))
    }

    /// Deserialize an [`EventEnvelope`] from JSON, rejecting empty payloads and invalid sequence boundaries.
    pub fn from_json_str(raw: &str) -> Result<Self, CoreError> {
        if raw.trim().is_empty() {
            return Err(CoreError::Serialization(
                "event envelope JSON must not be empty".to_string(),
            ));
        }
        let env: Self =
            serde_json::from_str(raw).map_err(|e| CoreError::Serialization(e.to_string()))?;
        env.validate_boundary()?;
        Ok(env)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_envelope(seq: u64, payload: EventPayload) -> EventEnvelope {
        EventEnvelope {
            seq,
            run_id: "run-1".to_string(),
            event_id: format!("ev-{seq}"),
            idempotency_key: Some("idem-1".to_string()),
            timestamp_ms: 1_700_000_000_000,
            payload,
        }
    }

    #[test]
    fn events_seq_boundary_edge_rejects_empty_and_whitespace_payloads() {
        for raw in ["", "   ", "\n\t  ", "{}"] {
            assert!(
                matches!(
                    EventPayload::from_json_str(raw),
                    Err(CoreError::Serialization(_))
                ),
                "expected serialization error for raw payload {raw:?}"
            );
            assert!(
                matches!(
                    EventEnvelope::from_json_str(raw),
                    Err(CoreError::Serialization(_))
                ),
                "expected serialization error for raw envelope {raw:?}"
            );
        }

        // An empty budget list inside a valid RunInitialized payload still round-trips cleanly.
        let empty_budgets = EventPayload::RunInitialized {
            budgets: Vec::new(),
        };
        let payload_json = empty_budgets
            .to_canonical_json()
            .expect("empty budgets payload should serialize");
        let decoded_payload = EventPayload::from_json_str(&payload_json)
            .expect("empty budgets payload should deserialize");
        assert_eq!(decoded_payload, empty_budgets);

        let env = sample_envelope(1, empty_budgets);
        let env_json = env
            .to_canonical_json()
            .expect("envelope with empty budgets should serialize");
        let decoded_env = EventEnvelope::from_json_str(&env_json)
            .expect("envelope with empty budgets should deserialize");
        assert_eq!(decoded_env, env);
    }

    #[test]
    fn events_seq_boundary_edge_large_and_zero_sequence_numbers() {
        let zero_env = sample_envelope(
            0,
            EventPayload::RunInitialized {
                budgets: Vec::new(),
            },
        );
        assert_eq!(
            zero_env.validate_boundary(),
            Err(CoreError::OutOfOrderSequence {
                run_id: "run-1".to_string(),
                expected: 1,
                actual: 0,
            })
        );
        assert!(matches!(
            zero_env.to_canonical_json(),
            Err(CoreError::OutOfOrderSequence {
                expected: 1,
                actual: 0,
                ..
            })
        ));
        assert!(matches!(
            zero_env.next_seq(),
            Err(CoreError::OutOfOrderSequence {
                expected: 1,
                actual: 0,
                ..
            })
        ));

        let raw_zero_json = serde_json::to_string(&zero_env).expect("raw serde_json succeeds");
        assert_eq!(
            EventEnvelope::from_json_str(&raw_zero_json),
            Err(CoreError::OutOfOrderSequence {
                run_id: "run-1".to_string(),
                expected: 1,
                actual: 0,
            })
        );

        let near_max = sample_envelope(
            u64::MAX - 1,
            EventPayload::DeliveryRecorded {
                task_id: "task-1".to_string(),
                attempt_id: "att-1".to_string(),
            },
        );
        let near_max_json = near_max
            .to_canonical_json()
            .expect("u64::MAX - 1 envelope should serialize");
        let decoded_near_max = EventEnvelope::from_json_str(&near_max_json)
            .expect("u64::MAX - 1 envelope should deserialize");
        assert_eq!(decoded_near_max, near_max);
        assert_eq!(
            decoded_near_max.validate_sequence_after(u64::MAX - 2),
            Ok(())
        );
        assert_eq!(decoded_near_max.next_seq(), Ok(u64::MAX));

        let max_env = sample_envelope(
            u64::MAX,
            EventPayload::TaskCancelled {
                task_id: "task-1".to_string(),
                reason: "boundary".to_string(),
            },
        );
        let max_json = max_env
            .to_canonical_json()
            .expect("u64::MAX envelope should serialize");
        let decoded_max =
            EventEnvelope::from_json_str(&max_json).expect("u64::MAX envelope should deserialize");
        assert_eq!(decoded_max, max_env);
        assert_eq!(decoded_max.validate_sequence_after(u64::MAX - 1), Ok(()));
        assert!(matches!(
            decoded_max.next_seq(),
            Err(CoreError::ArithmeticOverflow { .. })
        ));
        assert!(matches!(
            decoded_max.validate_sequence_after(u64::MAX),
            Err(CoreError::ArithmeticOverflow { .. })
        ));

        let gap_env = sample_envelope(
            5,
            EventPayload::TaskCancelled {
                task_id: "task-1".to_string(),
                reason: "gap".to_string(),
            },
        );
        assert_eq!(
            gap_env.validate_sequence_after(2),
            Err(CoreError::OutOfOrderSequence {
                run_id: "run-1".to_string(),
                expected: 3,
                actual: 5,
            })
        );
    }

    #[test]
    fn events_seq_boundary_edge_rejects_invalid_envelope_identifiers() {
        let mut empty_run = sample_envelope(
            1,
            EventPayload::RunInitialized {
                budgets: Vec::new(),
            },
        );
        empty_run.run_id = String::new();
        assert!(matches!(
            empty_run.validate_boundary(),
            Err(CoreError::InvalidIdentifier {
                field: "run_id",
                ..
            })
        ));

        let mut empty_event_id = sample_envelope(
            1,
            EventPayload::RunInitialized {
                budgets: Vec::new(),
            },
        );
        empty_event_id.event_id = "  ".to_string();
        assert!(matches!(
            empty_event_id.validate_boundary(),
            Err(CoreError::InvalidIdentifier {
                field: "event_id",
                ..
            })
        ));

        let mut bad_idem = sample_envelope(
            1,
            EventPayload::RunInitialized {
                budgets: Vec::new(),
            },
        );
        bad_idem.idempotency_key = Some(String::new());
        assert!(matches!(
            bad_idem.validate_boundary(),
            Err(CoreError::InvalidIdentifier {
                field: "idempotency_key",
                ..
            })
        ));
    }
}
