//! Acceptance receipt validation, generation monotonicity, and anti-replay registry.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::dag::SwarmError;

/// Cryptographically bound verification receipt authorizing a candidate tree for merge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcceptanceReceipt {
    pub run_id: String,
    pub task_id: String,
    pub attempt_id: String,
    pub candidate_tree_digest: String,
    pub generation: u64,
    pub verifier_passed: bool,
    pub issued_at_ms: u64,
}

/// Expected execution and candidate-tree identity that an [`AcceptanceReceipt`] must match.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcceptanceBinding {
    pub run_id: String,
    pub task_id: String,
    pub attempt_id: String,
    pub expected_tree_digest: String,
    pub expected_generation: u64,
}

/// Typed reasons why an [`AcceptanceReceipt`] is rejected before merge.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AcceptanceRejection {
    #[error("acceptance identity mismatch: expected `{expected}`, got `{actual}`")]
    IdentityMismatch { expected: String, actual: String },

    #[error("acceptance receipt did not pass verification")]
    NotPassed,

    #[error("invalid tree digest `{0}`: expected 40 or 64 lowercase hex characters")]
    InvalidDigest(String),

    #[error("candidate tree digest mismatch: expected `{expected}`, got `{actual}`")]
    TreeDigestMismatch { expected: String, actual: String },

    #[error("stale acceptance generation: expected {expected}, got {actual}")]
    StaleGeneration { expected: u64, actual: u64 },

    #[error(
        "replayed acceptance receipt for task `{task_id}` (digest `{digest}`, generation {generation})"
    )]
    ReplayedReceipt {
        task_id: String,
        digest: String,
        generation: u64,
    },
}

/// Anti-replay and generation-tracking registry for merge authorization receipts.
#[derive(Debug, Default, Clone)]
pub struct AcceptanceRegistry {
    min_generation: BTreeMap<String, u64>,
    consumed: BTreeSet<(String, String, u64)>,
}

impl AcceptanceRegistry {
    /// Create an empty acceptance registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Monotonically raise the minimum accepted generation floor for `task_id`.
    pub fn advance_min_generation(&mut self, task_id: &str, generation: u64) {
        let floor = self.min_generation.entry(task_id.to_string()).or_insert(0);
        if generation > *floor {
            *floor = generation;
        }
    }

    /// Authorize merging a candidate tree against `binding`, consuming the receipt to block replays.
    pub fn authorize_merge(
        &mut self,
        receipt: &AcceptanceReceipt,
        binding: &AcceptanceBinding,
    ) -> Result<(), AcceptanceRejection> {
        if receipt.run_id != binding.run_id
            || receipt.task_id != binding.task_id
            || receipt.attempt_id != binding.attempt_id
        {
            return Err(AcceptanceRejection::IdentityMismatch {
                expected: format!(
                    "{}/{}/{}",
                    binding.run_id, binding.task_id, binding.attempt_id
                ),
                actual: format!(
                    "{}/{}/{}",
                    receipt.run_id, receipt.task_id, receipt.attempt_id
                ),
            });
        }

        if !receipt.verifier_passed {
            return Err(AcceptanceRejection::NotPassed);
        }

        if !is_valid_tree_digest(&receipt.candidate_tree_digest) {
            return Err(AcceptanceRejection::InvalidDigest(
                receipt.candidate_tree_digest.clone(),
            ));
        }

        if !is_valid_tree_digest(&binding.expected_tree_digest) {
            return Err(AcceptanceRejection::InvalidDigest(
                binding.expected_tree_digest.clone(),
            ));
        }

        if receipt.candidate_tree_digest != binding.expected_tree_digest {
            return Err(AcceptanceRejection::TreeDigestMismatch {
                expected: binding.expected_tree_digest.clone(),
                actual: receipt.candidate_tree_digest.clone(),
            });
        }

        let min_gen = self
            .min_generation
            .get(&receipt.task_id)
            .copied()
            .unwrap_or(0);
        if receipt.generation < min_gen {
            return Err(AcceptanceRejection::StaleGeneration {
                expected: binding.expected_generation.max(min_gen),
                actual: receipt.generation,
            });
        }

        if receipt.generation != binding.expected_generation {
            return Err(AcceptanceRejection::StaleGeneration {
                expected: binding.expected_generation,
                actual: receipt.generation,
            });
        }

        let key = (
            receipt.task_id.clone(),
            receipt.candidate_tree_digest.clone(),
            receipt.generation,
        );
        if !self.consumed.insert(key) {
            return Err(AcceptanceRejection::ReplayedReceipt {
                task_id: receipt.task_id.clone(),
                digest: receipt.candidate_tree_digest.clone(),
                generation: receipt.generation,
            });
        }

        Ok(())
    }
}

/// Resolve the Git tree object digest for `rev` inside `repo_dir`.
pub fn resolve_tree_digest(repo_dir: &Path, rev: &str) -> Result<String, SwarmError> {
    if rev.trim().is_empty() {
        return Err(SwarmError::Invariant(
            "git revision must not be empty".to_string(),
        ));
    }
    let spec = format!("{rev}^{{tree}}");
    let raw = crate::worktree::git(repo_dir, &["rev-parse", "--verify", &spec])?;
    let digest = raw.trim().to_string();
    if !is_valid_tree_digest(&digest) {
        return Err(SwarmError::Invariant(format!(
            "unexpected tree digest `{digest}` resolved for revision `{rev}`"
        )));
    }
    Ok(digest)
}

fn is_valid_tree_digest(digest: &str) -> bool {
    matches!(digest.len(), 40 | 64)
        && digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHA1_A: &str = "0123456789abcdef0123456789abcdef01234567";
    const SHA1_B: &str = "fedcba9876543210fedcba9876543210fedcba98";
    const SHA256_A: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn sample_receipt(digest: &str, generation: u64) -> AcceptanceReceipt {
        AcceptanceReceipt {
            run_id: "run-1".to_string(),
            task_id: "task-a".to_string(),
            attempt_id: "attempt-1".to_string(),
            candidate_tree_digest: digest.to_string(),
            generation,
            verifier_passed: true,
            issued_at_ms: 1_700_000_000_000,
        }
    }

    fn sample_binding(digest: &str, generation: u64) -> AcceptanceBinding {
        AcceptanceBinding {
            run_id: "run-1".to_string(),
            task_id: "task-a".to_string(),
            attempt_id: "attempt-1".to_string(),
            expected_tree_digest: digest.to_string(),
            expected_generation: generation,
        }
    }

    #[test]
    fn authorizes_valid_receipt_and_blocks_replay() {
        let mut reg = AcceptanceRegistry::new();
        let receipt = sample_receipt(SHA1_A, 1);
        let binding = sample_binding(SHA1_A, 1);

        reg.authorize_merge(&receipt, &binding)
            .expect("first authorization should pass");

        assert_eq!(
            reg.authorize_merge(&receipt, &binding),
            Err(AcceptanceRejection::ReplayedReceipt {
                task_id: "task-a".to_string(),
                digest: SHA1_A.to_string(),
                generation: 1,
            })
        );
    }

    #[test]
    fn accepts_sha256_tree_digest() {
        let mut reg = AcceptanceRegistry::new();
        let receipt = sample_receipt(SHA256_A, 0);
        let binding = sample_binding(SHA256_A, 0);
        assert!(reg.authorize_merge(&receipt, &binding).is_ok());
    }

    #[test]
    fn rejects_identity_mismatch() {
        let mut reg = AcceptanceRegistry::new();
        let binding = sample_binding(SHA1_A, 1);

        for mut receipt in [
            sample_receipt(SHA1_A, 1),
            sample_receipt(SHA1_A, 1),
            sample_receipt(SHA1_A, 1),
        ]
        .into_iter()
        .enumerate()
        .map(|(idx, mut r)| {
            match idx {
                0 => r.run_id = "run-other".to_string(),
                1 => r.task_id = "task-other".to_string(),
                _ => r.attempt_id = "attempt-other".to_string(),
            }
            r
        }) {
            receipt.verifier_passed = true;
            assert!(matches!(
                reg.authorize_merge(&receipt, &binding),
                Err(AcceptanceRejection::IdentityMismatch { .. })
            ));
        }
    }

    #[test]
    fn rejects_unpassed_without_consuming() {
        let mut reg = AcceptanceRegistry::new();
        let mut receipt = sample_receipt(SHA1_A, 1);
        receipt.verifier_passed = false;
        let binding = sample_binding(SHA1_A, 1);

        assert_eq!(
            reg.authorize_merge(&receipt, &binding),
            Err(AcceptanceRejection::NotPassed)
        );

        receipt.verifier_passed = true;
        assert!(reg.authorize_merge(&receipt, &binding).is_ok());
    }

    #[test]
    fn rejects_invalid_and_mismatched_digests() {
        let mut reg = AcceptanceRegistry::new();
        let binding = sample_binding(SHA1_A, 1);

        for bad in [
            "abc123",
            "0123456789ABCDEF0123456789abcdef01234567",
            "0123456789abcdef0123456789abcdef0123456g",
            "0123456789abcdef0123456789abcdef012345670",
        ] {
            let receipt = sample_receipt(bad, 1);
            assert_eq!(
                reg.authorize_merge(&receipt, &binding),
                Err(AcceptanceRejection::InvalidDigest(bad.to_string()))
            );
        }

        let wrong_digest = sample_receipt(SHA1_B, 1);
        assert_eq!(
            reg.authorize_merge(&wrong_digest, &binding),
            Err(AcceptanceRejection::TreeDigestMismatch {
                expected: SHA1_A.to_string(),
                actual: SHA1_B.to_string(),
            })
        );
    }

    #[test]
    fn enforces_exact_and_monotonic_generation() {
        let mut reg = AcceptanceRegistry::new();
        let receipt_g1 = sample_receipt(SHA1_A, 1);
        let binding_g2 = sample_binding(SHA1_A, 2);

        assert_eq!(
            reg.authorize_merge(&receipt_g1, &binding_g2),
            Err(AcceptanceRejection::StaleGeneration {
                expected: 2,
                actual: 1,
            })
        );

        reg.advance_min_generation("task-a", 3);
        reg.advance_min_generation("task-a", 1);

        let receipt_g2 = sample_receipt(SHA1_A, 2);
        assert_eq!(
            reg.authorize_merge(&receipt_g2, &binding_g2),
            Err(AcceptanceRejection::StaleGeneration {
                expected: 3,
                actual: 2,
            })
        );

        let receipt_g3 = sample_receipt(SHA1_A, 3);
        let binding_g3 = sample_binding(SHA1_A, 3);
        assert!(reg.authorize_merge(&receipt_g3, &binding_g3).is_ok());
    }

    #[test]
    fn serializes_receipt_in_camel_case() {
        let receipt = sample_receipt(SHA1_A, 4);
        let json = serde_json::to_string(&receipt).expect("serialize receipt");
        assert!(json.contains("\"runId\":\"run-1\""));
        assert!(json.contains("\"candidateTreeDigest\""));
        assert!(json.contains("\"verifierPassed\":true"));
        assert!(json.contains("\"issuedAtMs\":1700000000000"));
        let decoded: AcceptanceReceipt = serde_json::from_str(&json).expect("deserialize receipt");
        assert_eq!(decoded, receipt);
    }

    #[test]
    fn resolves_tree_digest_from_git_repo() {
        let dir = std::env::temp_dir().join(format!("axon-acceptance-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create temp repo");

        crate::worktree::git(&dir, &["init"]).expect("git init");
        crate::worktree::git(&dir, &["config", "user.email", "test@axon.local"])
            .expect("git config email");
        crate::worktree::git(&dir, &["config", "user.name", "Axon Test"]).expect("git config name");
        std::fs::write(dir.join("hello.txt"), "hello world\n").expect("write file");
        crate::worktree::git(&dir, &["add", "hello.txt"]).expect("git add");
        crate::worktree::git(
            &dir,
            &["-c", "commit.gpgsign=false", "commit", "-m", "init"],
        )
        .expect("git commit");

        let digest = resolve_tree_digest(&dir, "HEAD").expect("resolve tree digest");
        assert!(is_valid_tree_digest(&digest));
        assert!(resolve_tree_digest(&dir, "nonexistent-ref-xyz").is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
