//! Cross-task failure attribution, joint rework evidence, and hard auto-rework caps
//! (V1.1.2 §12.2–12.4, MAX_AUTO_REWORKS = 2, no automatic paid escalation).

use std::collections::{BTreeMap, BTreeSet};

use axon_core::{
    BlockReason, MAX_AUTO_REWORKS, ManagedTaskRecord, ManagedTaskStateMachine, sha256_hex,
};
use serde::{Deserialize, Serialize};

/// Attribution classification for a verification or integration failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FailureAttribution {
    /// Baseline regression or environment failure; never consumes auto-rework quota.
    BaselineOrEnv { reason: String },
    /// Isolated failure belonging to a single task.
    SingleTask { task_id: String, reason: String },
    /// Both tasks passed independently, but failed when composed on latest target HEAD.
    CrossTaskSemanticConflict {
        owner_task_id: String,
        later_task_id: String,
        reason: String,
    },
}

/// Snapshot of one task's commit, tree, diff summary, files, and interface symbols.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct TaskEvidenceSnapshot {
    pub task_id: String,
    pub commit_sha: String,
    pub tree_digest: String,
    pub diff_summary: String,
    pub touched_files: Vec<String>,
    pub interface_symbols: Vec<String>,
}

/// Immutable evidence bundle attached to a single or joint rework assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ReworkEvidence {
    pub owner: TaskEvidenceSnapshot,
    pub later: Option<TaskEvidenceSnapshot>,
    pub diagnostic_output: String,
    pub related_files: BTreeSet<String>,
    pub interface_symbols: BTreeSet<String>,
    pub evidence_digest: String,
}

impl ReworkEvidence {
    /// Construct evidence and compute a deterministic SHA-256 digest over both sides and diagnostics.
    #[must_use]
    pub fn build(
        owner: TaskEvidenceSnapshot,
        later: Option<TaskEvidenceSnapshot>,
        diagnostic_output: impl Into<String>,
    ) -> Self {
        let diagnostic_output = diagnostic_output.into();
        let mut related_files: BTreeSet<String> = owner.touched_files.iter().cloned().collect();
        let mut interface_symbols: BTreeSet<String> =
            owner.interface_symbols.iter().cloned().collect();
        if let Some(ref other) = later {
            related_files.extend(other.touched_files.iter().cloned());
            interface_symbols.extend(other.interface_symbols.iter().cloned());
        }
        let mut material = format!(
            "owner:{}|{}|{}|{}\n",
            owner.task_id, owner.commit_sha, owner.tree_digest, owner.diff_summary
        );
        if let Some(ref other) = later {
            material.push_str(&format!(
                "later:{}|{}|{}|{}\n",
                other.task_id, other.commit_sha, other.tree_digest, other.diff_summary
            ));
        }
        material.push_str(&diagnostic_output);
        let evidence_digest = sha256_hex(material.as_bytes());
        Self {
            owner,
            later,
            diagnostic_output,
            related_files,
            interface_symbols,
            evidence_digest,
        }
    }
}

/// Joint rework task produced when two individually green tasks conflict on integration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct JointReworkTask {
    pub rework_task_id: String,
    pub owner_task_id: String,
    pub later_task_id: String,
    pub rework_attempt_index: u32,
    pub evidence: ReworkEvidence,
    pub requires_decision_block: bool,
    /// Hard invariant: always `false`. Automatic paid tier escalation is forbidden.
    pub paid_escalation_allowed: bool,
}

/// Outcome returned by [`ReworkCoordinator::plan_rework`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ReworkAction {
    RetryWithoutQuota {
        task_id: String,
        reason: String,
    },
    ScheduleSingleRework {
        task_id: String,
        rework_attempt_index: u32,
        evidence: ReworkEvidence,
        paid_escalation_allowed: bool,
    },
    ScheduleJointRework {
        task: JointReworkTask,
    },
    BlockedDecision {
        task_id: String,
        block_reason: BlockReason,
        reworks_used: u32,
        max_auto_reworks: u32,
        reason: String,
        paid_escalation_allowed: bool,
    },
}

/// Recorded history entry for auditing rework quota and attribution decisions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ReworkHistoryEntry {
    pub attribution: FailureAttribution,
    pub quota_key: String,
    pub quota_consumed: bool,
    pub reworks_used_after: u32,
    pub evidence_digest: String,
    pub action: ReworkAction,
}

/// Enforces `MAX_AUTO_REWORKS` (= 2), free-only escalation, and cross-task joint rework planning.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ReworkCoordinator {
    reworks_used: BTreeMap<String, u32>,
    history: Vec<ReworkHistoryEntry>,
}

impl ReworkCoordinator {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Hard invariant: automatic escalation to paid tiers is never allowed.
    #[must_use]
    pub const fn is_paid_escalation_allowed(&self) -> bool {
        false
    }

    #[must_use]
    pub fn reworks_used(&self, task_id: &str) -> u32 {
        self.reworks_used.get(task_id).copied().unwrap_or(0)
    }

    #[must_use]
    pub fn pair_reworks_used(&self, owner_task_id: &str, later_task_id: &str) -> u32 {
        let key = pair_quota_key(owner_task_id, later_task_id);
        self.reworks_used.get(&key).copied().unwrap_or(0)
    }

    #[must_use]
    pub fn history(&self) -> &[ReworkHistoryEntry] {
        &self.history
    }

    /// Deterministically classify an integration or verification failure.
    #[must_use]
    pub fn attribute_failure(
        owner_passed_individually: bool,
        later_passed_individually: bool,
        integration_failed: bool,
        baseline_or_env_error: bool,
        owner_task_id: &str,
        later_task_id: Option<&str>,
        reason: impl Into<String>,
    ) -> FailureAttribution {
        let reason = reason.into();
        if baseline_or_env_error {
            return FailureAttribution::BaselineOrEnv { reason };
        }
        if owner_passed_individually
            && later_passed_individually
            && integration_failed
            && let Some(later) = later_task_id
        {
            return FailureAttribution::CrossTaskSemanticConflict {
                owner_task_id: owner_task_id.to_string(),
                later_task_id: later.to_string(),
                reason,
            };
        }
        FailureAttribution::SingleTask {
            task_id: later_task_id.unwrap_or(owner_task_id).to_string(),
            reason,
        }
    }

    /// Plan the next rework action, strictly enforcing `MAX_AUTO_REWORKS` and zero paid escalation.
    pub fn plan_rework(
        &mut self,
        attribution: FailureAttribution,
        evidence: ReworkEvidence,
        state_record: Option<&mut ManagedTaskRecord>,
    ) -> ReworkAction {
        let evidence_digest = evidence.evidence_digest.clone();
        match &attribution {
            FailureAttribution::BaselineOrEnv { reason } => {
                let task_id = evidence.owner.task_id.clone();
                let used = self.reworks_used(&task_id);
                let action = ReworkAction::RetryWithoutQuota {
                    task_id: task_id.clone(),
                    reason: reason.clone(),
                };
                self.history.push(ReworkHistoryEntry {
                    attribution,
                    quota_key: task_id,
                    quota_consumed: false,
                    reworks_used_after: used,
                    evidence_digest,
                    action: action.clone(),
                });
                action
            }
            FailureAttribution::SingleTask { task_id, reason } => {
                let next_count = self.reworks_used(task_id).saturating_add(1);
                let action = if next_count <= MAX_AUTO_REWORKS {
                    self.reworks_used.insert(task_id.clone(), next_count);
                    ReworkAction::ScheduleSingleRework {
                        task_id: task_id.clone(),
                        rework_attempt_index: next_count,
                        evidence,
                        paid_escalation_allowed: false,
                    }
                } else {
                    if let Some(rec) = state_record {
                        ManagedTaskStateMachine::add_block_reason(rec, BlockReason::Decision);
                    }
                    let used = self.reworks_used(task_id);
                    ReworkAction::BlockedDecision {
                        task_id: task_id.clone(),
                        block_reason: BlockReason::Decision,
                        reworks_used: used,
                        max_auto_reworks: MAX_AUTO_REWORKS,
                        reason: format!(
                            "auto-rework limit ({MAX_AUTO_REWORKS}) exhausted: {reason}"
                        ),
                        paid_escalation_allowed: false,
                    }
                };
                let used_after = self.reworks_used(task_id);
                self.history.push(ReworkHistoryEntry {
                    attribution: attribution.clone(),
                    quota_key: task_id.clone(),
                    quota_consumed: next_count <= MAX_AUTO_REWORKS,
                    reworks_used_after: used_after,
                    evidence_digest,
                    action: action.clone(),
                });
                action
            }
            FailureAttribution::CrossTaskSemanticConflict {
                owner_task_id,
                later_task_id,
                reason,
            } => {
                let key = pair_quota_key(owner_task_id, later_task_id);
                let current = self.reworks_used.get(&key).copied().unwrap_or(0);
                let next_count = current.saturating_add(1);
                let within_cap = next_count <= MAX_AUTO_REWORKS;
                let action = if within_cap {
                    self.reworks_used.insert(key.clone(), next_count);
                    let rework_task_id =
                        format!("rework-{owner_task_id}-{later_task_id}-{next_count}");
                    ReworkAction::ScheduleJointRework {
                        task: JointReworkTask {
                            rework_task_id,
                            owner_task_id: owner_task_id.clone(),
                            later_task_id: later_task_id.clone(),
                            rework_attempt_index: next_count,
                            evidence,
                            requires_decision_block: false,
                            paid_escalation_allowed: false,
                        },
                    }
                } else {
                    if let Some(rec) = state_record {
                        ManagedTaskStateMachine::add_block_reason(rec, BlockReason::Decision);
                    }
                    ReworkAction::BlockedDecision {
                        task_id: key.clone(),
                        block_reason: BlockReason::Decision,
                        reworks_used: current,
                        max_auto_reworks: MAX_AUTO_REWORKS,
                        reason: format!(
                            "joint auto-rework limit ({MAX_AUTO_REWORKS}) exhausted for `{owner_task_id}` + `{later_task_id}`: {reason}"
                        ),
                        paid_escalation_allowed: false,
                    }
                };
                let used_after = self.reworks_used.get(&key).copied().unwrap_or(0);
                self.history.push(ReworkHistoryEntry {
                    attribution: attribution.clone(),
                    quota_key: key,
                    quota_consumed: within_cap,
                    reworks_used_after: used_after,
                    evidence_digest,
                    action: action.clone(),
                });
                action
            }
        }
    }
}

fn pair_quota_key(owner_task_id: &str, later_task_id: &str) -> String {
    format!("{owner_task_id}::{later_task_id}")
}
