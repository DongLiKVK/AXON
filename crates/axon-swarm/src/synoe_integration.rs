//! Bounded build slots, isolated multi-writer DAG execution, serial temp integration
//! against latest target HEAD, baseline-drift requeue, L03 controlled edits/undo,
//! and versioned `ArtifactOnly` terminal patch export (V1.1.2 §12.1–12.5, L03).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axon_core::{
    DeliveryContract, DeliveryStatus, InteractiveEditResult, ManagedTaskRecord,
    ManagedTaskStateMachine, SynoeStateError, normalize_owned_path, sha256_hex,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::dag::{DagTaskSpec, SwarmDag, SwarmError, verify_diff_within_ownership};
use crate::git_support;
use crate::synoe_acceptance::{
    AcceptanceContract, AcceptanceVerdict, IndependentAcceptor, SynoeAcceptanceRejection,
    TrustedVerificationOutput, compute_tree_sha256,
};
use crate::worktree;

/// Default free-disk watermark before granting a build slot (100 GiB).
pub const DEFAULT_MIN_FREE_DISK_BYTES: u64 = 100 * 1024 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum IntegrationError {
    #[error("swarm error: {0}")]
    Swarm(#[from] SwarmError),
    #[error("git error: {0}")]
    Git(#[from] crate::git_support::GitError),
    #[error("state machine error: {0}")]
    State(#[from] SynoeStateError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error(
        "insufficient disk space for build slot: available={available_bytes} < required={required_bytes}"
    )]
    DiskSpaceLow {
        available_bytes: u64,
        required_bytes: u64,
    },
    #[error("build slot exhausted: {kind} (capacity={capacity})")]
    BuildSlotExhausted { kind: &'static str, capacity: usize },
    #[error("invalid build pool configuration: {0}")]
    InvalidConfig(String),
    #[error("writer `{task_id}` failed in isolated worktree: {reason}")]
    WriterFailed { task_id: String, reason: String },
    #[error("controlled edit rejected invalid path `{path}`: {reason}")]
    InvalidPath { path: String, reason: String },
    #[error("artifact export refused: {0}")]
    ArtifactExportRefused(String),
    #[error("artifact integrity verification failed: {0}")]
    ArtifactIntegrityFailed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuildSlotKind {
    Candidate,
    Integration,
}

type DiskProbeFn = Arc<dyn Fn(&Path) -> Result<u64, String> + Send + Sync>;

#[derive(Debug, Default)]
struct SlotCounters {
    candidate_in_use: usize,
    integration_in_use: usize,
}

/// Bounded build-slot pool enforcing concurrency caps, isolated `target_dir`,
/// bounded `cargo_build_jobs`, and the disk-space watermark gate.
#[derive(Clone)]
pub struct BuildSlotPool {
    candidate_slots: usize,
    integration_slots: usize,
    cargo_build_jobs: usize,
    target_dir: PathBuf,
    min_free_bytes: u64,
    counters: Arc<Mutex<SlotCounters>>,
    disk_probe: DiskProbeFn,
}

impl fmt::Debug for BuildSlotPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BuildSlotPool")
            .field("candidate_slots", &self.candidate_slots)
            .field("integration_slots", &self.integration_slots)
            .field("cargo_build_jobs", &self.cargo_build_jobs)
            .field("target_dir", &self.target_dir)
            .field("min_free_bytes", &self.min_free_bytes)
            .finish()
    }
}

impl BuildSlotPool {
    pub fn new_with_probe<F>(
        candidate_slots: usize,
        integration_slots: usize,
        cargo_build_jobs: usize,
        target_dir: PathBuf,
        min_free_bytes: u64,
        probe: F,
    ) -> Result<Self, IntegrationError>
    where
        F: Fn(&Path) -> Result<u64, String> + Send + Sync + 'static,
    {
        if candidate_slots == 0 || integration_slots == 0 || cargo_build_jobs == 0 {
            return Err(IntegrationError::InvalidConfig(
                "slot capacities and cargo_build_jobs must be >= 1".into(),
            ));
        }
        Ok(Self {
            candidate_slots,
            integration_slots,
            cargo_build_jobs,
            target_dir,
            min_free_bytes,
            counters: Arc::new(Mutex::new(SlotCounters::default())),
            disk_probe: Arc::new(probe),
        })
    }

    pub fn default_with_probe<F>(target_dir: PathBuf, probe: F) -> Result<Self, IntegrationError>
    where
        F: Fn(&Path) -> Result<u64, String> + Send + Sync + 'static,
    {
        Self::new_with_probe(1, 1, 1, target_dir, DEFAULT_MIN_FREE_DISK_BYTES, probe)
    }

    pub fn acquire_candidate(&self) -> Result<BuildSlotGuard, IntegrationError> {
        self.acquire(BuildSlotKind::Candidate)
    }
    pub fn acquire_integration(&self) -> Result<BuildSlotGuard, IntegrationError> {
        self.acquire(BuildSlotKind::Integration)
    }
    #[must_use]
    pub fn target_dir(&self) -> &Path {
        &self.target_dir
    }
    #[must_use]
    pub const fn cargo_build_jobs(&self) -> usize {
        self.cargo_build_jobs
    }

    fn acquire(&self, kind: BuildSlotKind) -> Result<BuildSlotGuard, IntegrationError> {
        let avail = (self.disk_probe)(&self.target_dir).map_err(IntegrationError::InvalidConfig)?;
        if avail < self.min_free_bytes {
            return Err(IntegrationError::DiskSpaceLow {
                available_bytes: avail,
                required_bytes: self.min_free_bytes,
            });
        }
        let mut guard = self
            .counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (used, cap, label) = match kind {
            BuildSlotKind::Candidate => (
                &mut guard.candidate_in_use,
                self.candidate_slots,
                "candidate",
            ),
            BuildSlotKind::Integration => (
                &mut guard.integration_in_use,
                self.integration_slots,
                "integration",
            ),
        };
        if *used >= cap {
            return Err(IntegrationError::BuildSlotExhausted {
                kind: label,
                capacity: cap,
            });
        }
        *used += 1;
        Ok(BuildSlotGuard {
            kind,
            target_dir: self.target_dir.clone(),
            cargo_build_jobs: self.cargo_build_jobs,
            counters: Arc::clone(&self.counters),
        })
    }
}

/// RAII lease releasing a build slot on drop.
#[derive(Debug)]
pub struct BuildSlotGuard {
    kind: BuildSlotKind,
    target_dir: PathBuf,
    cargo_build_jobs: usize,
    counters: Arc<Mutex<SlotCounters>>,
}

impl BuildSlotGuard {
    #[must_use]
    pub const fn kind(&self) -> BuildSlotKind {
        self.kind
    }
    #[must_use]
    pub fn target_dir(&self) -> &Path {
        &self.target_dir
    }
    #[must_use]
    pub const fn cargo_build_jobs(&self) -> usize {
        self.cargo_build_jobs
    }
}

impl Drop for BuildSlotGuard {
    fn drop(&mut self) {
        let mut guard = self
            .counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match self.kind {
            BuildSlotKind::Candidate => {
                guard.candidate_in_use = guard.candidate_in_use.saturating_sub(1)
            }
            BuildSlotKind::Integration => {
                guard.integration_in_use = guard.integration_in_use.saturating_sub(1)
            }
        }
    }
}

/// Pure serializable metadata for one isolated writer task inside a DAG.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct IsolatedWriterTask {
    pub task_id: String,
    pub depends_on: Vec<String>,
    pub owned_files: BTreeSet<String>,
    pub interface_symbols: Vec<String>,
    pub commit_message: String,
}

/// Executable writer closure executed inside an isolated Git worktree.
pub type WriterApplyFn = Box<dyn FnOnce(&Path) -> Result<(), String> + Send>;

/// Result of executing a validated isolated writer DAG: `(waves, outputs_by_task_id)`.
pub type DagRunResult = (Vec<Vec<String>>, BTreeMap<String, IsolatedWriterOutput>);

/// Executable writer task binding metadata with its isolated worktree mutation closure.
pub struct IsolatedWriterJob {
    pub spec: IsolatedWriterTask,
    pub apply_fn: WriterApplyFn,
}

impl fmt::Debug for IsolatedWriterJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IsolatedWriterJob")
            .field("spec", &self.spec)
            .finish()
    }
}

/// Output captured after one isolated writer finishes, commits, and passes ownership check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct IsolatedWriterOutput {
    pub task_id: String,
    pub branch_name: String,
    pub base_commit: String,
    pub commit_sha: String,
    pub tree_digest: String,
    pub changed_files: Vec<String>,
    pub diff_summary: String,
    pub interface_symbols: Vec<String>,
}

/// Execute a DAG of isolated writers wave-by-wave without ever modifying the target branch.
pub fn run_isolated_writer_dag(
    repo_dir: &Path,
    base_commit: &str,
    worktree_root_dir: &Path,
    run_id: &str,
    jobs: Vec<IsolatedWriterJob>,
) -> Result<DagRunResult, IntegrationError> {
    let dag = SwarmDag {
        tasks: jobs
            .iter()
            .map(|j| DagTaskSpec {
                task_id: j.spec.task_id.clone(),
                title: j.spec.commit_message.clone(),
                depends_on: j.spec.depends_on.clone(),
                owned_files: j.spec.owned_files.clone(),
                budget_unit: "tokens".into(),
                reserve_amount: 0,
            })
            .collect(),
    };
    let waves = dag.validate()?;
    let base_sha = git_support::resolve_commit(repo_dir, base_commit)?;
    let base_sha_ref = base_sha.as_str();
    fs::create_dir_all(worktree_root_dir)?;

    let mut job_map: BTreeMap<String, IsolatedWriterJob> = jobs
        .into_iter()
        .map(|j| (j.spec.task_id.clone(), j))
        .collect();
    let mut outputs: BTreeMap<String, IsolatedWriterOutput> = BTreeMap::new();
    for wave in &waves {
        let wave_jobs: Vec<_> = wave
            .iter()
            .filter_map(|id| {
                let job = job_map.remove(id)?;
                let deps: Vec<String> = job
                    .spec
                    .depends_on
                    .iter()
                    .filter_map(|d| outputs.get(d).map(|o| o.commit_sha.clone()))
                    .collect();
                Some((job, deps))
            })
            .collect();
        let results: Vec<Result<IsolatedWriterOutput, IntegrationError>> =
            std::thread::scope(|scope| {
                let handles: Vec<_> = wave_jobs
                    .into_iter()
                    .map(|(job, deps)| {
                        scope.spawn(move || {
                            execute_single_writer(
                                repo_dir,
                                base_sha_ref,
                                worktree_root_dir,
                                run_id,
                                job,
                                &deps,
                            )
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| {
                        h.join().unwrap_or_else(|_| {
                            Err(IntegrationError::WriterFailed {
                                task_id: "<panic>".into(),
                                reason: "writer thread panicked".into(),
                            })
                        })
                    })
                    .collect()
            });
        for res in results {
            let out = res?;
            outputs.insert(out.task_id.clone(), out);
        }
    }
    Ok((waves, outputs))
}

fn execute_single_writer(
    repo_dir: &Path,
    base_sha: &str,
    worktree_root_dir: &Path,
    run_id: &str,
    job: IsolatedWriterJob,
    dep_commits: &[String],
) -> Result<IsolatedWriterOutput, IntegrationError> {
    let task_id = job.spec.task_id.clone();
    let branch_name = format!("synoe/{run_id}/{task_id}-{}", Uuid::new_v4().simple());
    let wt_dir = worktree_root_dir.join(format!("wt-{task_id}-{}", Uuid::new_v4().simple()));
    let owner = worktree::create_owned_worktree(
        repo_dir,
        &wt_dir,
        &branch_name,
        base_sha,
        run_id,
        &task_id,
    )?;
    let res = (|| -> Result<IsolatedWriterOutput, IntegrationError> {
        for dep_sha in dep_commits {
            worktree::git(&wt_dir, &["merge", "--no-ff", "--no-edit", dep_sha])?;
        }
        let effective_base = worktree::head_commit(&wt_dir)?;
        (job.apply_fn)(&wt_dir).map_err(|reason| IntegrationError::WriterFailed {
            task_id: task_id.clone(),
            reason,
        })?;
        let commit_sha = worktree::commit_all(&wt_dir, &job.spec.commit_message)?;
        let changed_files = worktree::capture_changed_files(&wt_dir, &effective_base, &commit_sha)?;
        verify_diff_within_ownership(&task_id, &changed_files, &job.spec.owned_files)?;
        let tree_digest = compute_tree_sha256(&wt_dir, "HEAD")?;
        let range = format!("{effective_base}..{commit_sha}");
        let diff_summary = worktree::git(&wt_dir, &["diff", "--stat", &range])?;
        Ok(IsolatedWriterOutput {
            task_id,
            branch_name,
            base_commit: effective_base,
            commit_sha,
            tree_digest,
            changed_files,
            diff_summary,
            interface_symbols: job.spec.interface_symbols,
        })
    })();
    let _ = worktree::remove_owned_worktree(repo_dir, &owner, true);
    res
}

/// Recorded event when target HEAD advances during serial temporary integration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct DriftRequeueEvent {
    pub attempt: usize,
    pub expected_target_head: String,
    pub observed_target_head: String,
}

/// Context passed into the real verification callback inside a clean temp integration worktree.
#[derive(Debug, Clone)]
pub struct TempIntegrationContext {
    pub worktree_dir: PathBuf,
    pub expected_target_head: String,
    pub candidate_tree_digest: String,
    pub attempt: usize,
    pub target_dir: PathBuf,
    pub cargo_build_jobs: usize,
    pub diff_text: String,
}

/// Outcome of serially integrating candidate commits on top of the latest target HEAD.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TempIntegrationOutcome {
    Verified {
        expected_target_head: String,
        observed_target_head: String,
        candidate_tree_digest: String,
        drift_requeues: usize,
        drift_events: Vec<DriftRequeueEvent>,
        patch_bytes: Vec<u8>,
        verification_output: TrustedVerificationOutput,
        verdict: AcceptanceVerdict,
    },
    VerificationRejected {
        expected_target_head: String,
        observed_target_head: String,
        candidate_tree_digest: String,
        drift_requeues: usize,
        drift_events: Vec<DriftRequeueEvent>,
        verification_output: TrustedVerificationOutput,
        diff_text: String,
        reasons: Vec<SynoeAcceptanceRejection>,
    },
    MergeConflict {
        expected_target_head: String,
        failed_commit_sha: String,
        diagnostic: String,
        drift_requeues: usize,
        drift_events: Vec<DriftRequeueEvent>,
    },
    DriftExhausted {
        drift_requeues: usize,
        drift_events: Vec<DriftRequeueEvent>,
    },
}

/// Serial temporary integrator with baseline-drift requeue and independent acceptance checks.
#[derive(Debug, Clone)]
pub struct SerialIntegrator {
    pub max_drift_requeues: usize,
    pub contract: AcceptanceContract,
    pub build_pool: BuildSlotPool,
    pub worktree_root_dir: PathBuf,
    acceptor: IndependentAcceptor,
}

impl SerialIntegrator {
    #[must_use]
    pub fn new(
        contract: AcceptanceContract,
        build_pool: BuildSlotPool,
        worktree_root_dir: PathBuf,
        max_drift_requeues: usize,
    ) -> Self {
        Self {
            max_drift_requeues,
            contract,
            build_pool,
            worktree_root_dir,
            acceptor: IndependentAcceptor::new(),
        }
    }

    /// Replay `candidate_commits` serially on a clean temp worktree rooted at latest `target_ref`.
    /// Never modifies `target_ref` or any developer branch.
    #[allow(clippy::too_many_arguments)]
    pub fn integrate_and_verify<F>(
        &self,
        repo_dir: &Path,
        target_ref: &str,
        expected_task_id: &str,
        expected_generation: u64,
        candidate_commits: &[String],
        mut verify_fn: F,
    ) -> Result<TempIntegrationOutcome, IntegrationError>
    where
        F: FnMut(&TempIntegrationContext) -> Result<TrustedVerificationOutput, String>,
    {
        fs::create_dir_all(&self.worktree_root_dir)?;
        let (mut drift_events, mut drift_requeues) = (Vec::new(), 0usize);
        loop {
            let attempt = drift_requeues + 1;
            let slot = self.build_pool.acquire_integration()?;
            let expected_head = git_support::resolve_commit(repo_dir, target_ref)?;
            let temp_branch = format!("synoe/temp-int-{}", Uuid::new_v4().simple());
            let wt_dir = self
                .worktree_root_dir
                .join(format!("temp-int-{}", Uuid::new_v4().simple()));
            let owner = worktree::create_owned_worktree(
                repo_dir,
                &wt_dir,
                &temp_branch,
                &expected_head,
                "temp-integration",
                expected_task_id,
            )?;
            let step = self.run_temp_attempt(
                repo_dir,
                target_ref,
                &wt_dir,
                &expected_head,
                expected_task_id,
                expected_generation,
                candidate_commits,
                &slot,
                attempt,
                drift_requeues,
                &mut drift_events,
                &mut verify_fn,
            );
            let _ = worktree::remove_owned_worktree(repo_dir, &owner, true);
            let _ = worktree::git(repo_dir, &["branch", "-D", &temp_branch]);
            drop(slot);
            match step? {
                Some(outcome) => return Ok(outcome),
                None => {
                    drift_requeues += 1;
                    if drift_requeues > self.max_drift_requeues {
                        return Ok(TempIntegrationOutcome::DriftExhausted {
                            drift_requeues,
                            drift_events,
                        });
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_temp_attempt<F>(
        &self,
        repo_dir: &Path,
        target_ref: &str,
        wt_dir: &Path,
        expected_head: &str,
        expected_task_id: &str,
        expected_generation: u64,
        candidate_commits: &[String],
        slot: &BuildSlotGuard,
        attempt: usize,
        drift_requeues: usize,
        drift_events: &mut Vec<DriftRequeueEvent>,
        verify_fn: &mut F,
    ) -> Result<Option<TempIntegrationOutcome>, IntegrationError>
    where
        F: FnMut(&TempIntegrationContext) -> Result<TrustedVerificationOutput, String>,
    {
        for sha in candidate_commits {
            if let Err(err) = worktree::git(wt_dir, &["merge", "--no-ff", "--no-edit", sha]) {
                return Ok(Some(TempIntegrationOutcome::MergeConflict {
                    expected_target_head: expected_head.into(),
                    failed_commit_sha: sha.clone(),
                    diagnostic: err.to_string(),
                    drift_requeues,
                    drift_events: drift_events.clone(),
                }));
            }
        }
        let tree_digest = compute_tree_sha256(wt_dir, "HEAD")?;
        let range = format!("{expected_head}..HEAD");
        let diff_raw =
            git_support::git_bytes(wt_dir, &["diff", "--unified=0", "--no-renames", &range])?;
        let diff_text = String::from_utf8_lossy(&diff_raw).into_owned();
        let patch_bytes = git_support::git_bytes(wt_dir, &["diff", "--binary", &range])?;
        let ctx = TempIntegrationContext {
            worktree_dir: wt_dir.to_path_buf(),
            expected_target_head: expected_head.into(),
            candidate_tree_digest: tree_digest.clone(),
            attempt,
            target_dir: slot.target_dir().to_path_buf(),
            cargo_build_jobs: slot.cargo_build_jobs(),
            diff_text: diff_text.clone(),
        };
        let verification_output =
            verify_fn(&ctx).map_err(|reason| IntegrationError::WriterFailed {
                task_id: expected_task_id.into(),
                reason,
            })?;
        let observed_head = git_support::resolve_commit(repo_dir, target_ref)?;
        if observed_head != expected_head {
            drift_events.push(DriftRequeueEvent {
                attempt,
                expected_target_head: expected_head.into(),
                observed_target_head: observed_head,
            });
            return Ok(None);
        }
        let verdict = self.acceptor.evaluate(
            expected_task_id,
            expected_generation,
            &tree_digest,
            &self.contract,
            &verification_output,
            &diff_text,
        );
        if verdict.is_accepted() {
            Ok(Some(TempIntegrationOutcome::Verified {
                expected_target_head: expected_head.into(),
                observed_target_head: observed_head,
                candidate_tree_digest: tree_digest,
                drift_requeues,
                drift_events: drift_events.clone(),
                patch_bytes,
                verification_output,
                verdict,
            }))
        } else {
            let reasons = verdict.rejection_reasons().to_vec();
            Ok(Some(TempIntegrationOutcome::VerificationRejected {
                expected_target_head: expected_head.into(),
                observed_target_head: observed_head,
                candidate_tree_digest: tree_digest,
                drift_requeues,
                drift_events: drift_events.clone(),
                verification_output,
                diff_text,
                reasons,
            }))
        }
    }
}

/// Recorded metadata for one L03 controlled local edit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ControlledEditRecord {
    pub op_id: String,
    pub relative_path: String,
    pub digest_before: String,
    pub digest_after: String,
    pub diff_digest: String,
    pub policy_version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ControlledEditOutcome {
    Applied {
        record: ControlledEditRecord,
        interactive: InteractiveEditResult,
    },
    Conflict {
        interactive: InteractiveEditResult,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ControlledUndoOutcome {
    Undone {
        relative_path: String,
        restored_digest: String,
    },
    PreservedOnExternalEdit {
        relative_path: String,
        expected_digest_after: String,
        actual_digest: String,
        reverse_patch: String,
    },
}

/// Apply a local edit only when the on-disk file digest matches `expected_digest_before` (L03).
pub fn apply_controlled_edit(
    workspace_root: &Path,
    relative_path: &str,
    expected_digest_before: &str,
    new_content: &[u8],
    op_id: &str,
    policy_version: u64,
) -> Result<ControlledEditOutcome, IntegrationError> {
    let norm =
        normalize_owned_path(relative_path).map_err(|reason| IntegrationError::InvalidPath {
            path: relative_path.into(),
            reason,
        })?;
    let abs = workspace_root.join(&norm);
    let actual_before = sha256_hex(&fs::read(&abs)?);
    if actual_before != expected_digest_before {
        return Ok(ControlledEditOutcome::Conflict {
            interactive: InteractiveEditResult::EditConflict {
                expected_digest: expected_digest_before.into(),
                actual_digest: actual_before,
                affected_path: norm,
                stopped_at: "pre_write_digest_check".into(),
            },
        });
    }
    fs::write(&abs, new_content)?;
    let digest_after = sha256_hex(new_content);
    let diff_digest = sha256_hex(format!("{actual_before}->{digest_after}").as_bytes());
    let record = ControlledEditRecord {
        op_id: op_id.into(),
        relative_path: norm,
        digest_before: actual_before.clone(),
        digest_after: digest_after.clone(),
        diff_digest: diff_digest.clone(),
        policy_version,
    };
    Ok(ControlledEditOutcome::Applied {
        record,
        interactive: InteractiveEditResult::EditApplied {
            op_id: op_id.into(),
            policy_version,
            digest_before: actual_before,
            digest_after,
            diff_digest,
        },
    })
}

/// Undo a controlled edit only if the current digest still equals `record.digest_after` (L03).
pub fn undo_controlled_edit(
    workspace_root: &Path,
    record: &ControlledEditRecord,
    original_content: &[u8],
) -> Result<ControlledUndoOutcome, IntegrationError> {
    let abs = workspace_root.join(&record.relative_path);
    let actual_digest = sha256_hex(&fs::read(&abs)?);
    if actual_digest != record.digest_after {
        let reverse_patch = format!(
            "--- a/{p}\n+++ b/{p}\n# external edit detected; user content preserved\n# expected digest_before={before}\n# actual_digest={actual_digest}\n",
            p = record.relative_path,
            before = record.digest_before,
        );
        return Ok(ControlledUndoOutcome::PreservedOnExternalEdit {
            relative_path: record.relative_path.clone(),
            expected_digest_after: record.digest_after.clone(),
            actual_digest,
            reverse_patch,
        });
    }
    let restored_digest = sha256_hex(original_content);
    if restored_digest != record.digest_before {
        return Err(IntegrationError::ArtifactIntegrityFailed(
            "original_content digest mismatch".into(),
        ));
    }
    fs::write(&abs, original_content)?;
    Ok(ControlledUndoOutcome::Undone {
        relative_path: record.relative_path.clone(),
        restored_digest,
    })
}

/// Versioned manifest written alongside an exported `ArtifactOnly` patch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ArtifactManifest {
    pub schema_version: u32,
    pub contract_version: String,
    pub task_id: String,
    pub generation: u64,
    pub expected_target_head: String,
    pub candidate_tree_digest: String,
    pub patch_filename: String,
    pub patch_rel_path: String,
    pub patch_sha256: String,
    pub patch_bytes: u64,
    pub verification_log_digest: String,
    pub exported_at_ms: u64,
    pub merged_to_target: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ArtifactExportOutcome {
    pub patch_path: PathBuf,
    pub manifest_path: PathBuf,
    pub manifest: ArtifactManifest,
    pub verified_patch_sha256: String,
    pub verified_manifest_sha256: String,
}

/// Export a verified candidate patch + manifest for an `ArtifactOnly` task, re-read and verify
/// SHA-256 digests, and transition `record` to `SynoeTerminalState::ArtifactExported`.
pub fn export_verified_artifact(
    output_dir: &Path,
    rel_prefix: &str,
    record: &mut ManagedTaskRecord,
    integration: &TempIntegrationOutcome,
    exported_at_ms: u64,
) -> Result<ArtifactExportOutcome, IntegrationError> {
    let DeliveryContract::ArtifactOnly {
        ref contract_version,
    } = record.delivery_contract
    else {
        return Err(IntegrationError::ArtifactExportRefused(
            "task delivery_contract must be ArtifactOnly".into(),
        ));
    };
    let TempIntegrationOutcome::Verified {
        expected_target_head,
        candidate_tree_digest,
        patch_bytes,
        verification_output,
        ..
    } = integration
    else {
        return Err(IntegrationError::ArtifactExportRefused(
            "only a Verified outcome may be exported".into(),
        ));
    };
    if patch_bytes.is_empty() {
        return Err(IntegrationError::ArtifactExportRefused(
            "patch_bytes must not be empty".into(),
        ));
    }
    fs::create_dir_all(output_dir)?;
    let patch_filename = format!("{}-{}.patch", record.task_id, contract_version);
    let patch_rel_path =
        normalize_owned_path(&format!("{rel_prefix}/{patch_filename}")).map_err(|reason| {
            IntegrationError::InvalidPath {
                path: patch_filename.clone(),
                reason,
            }
        })?;
    let (patch_path, manifest_path) = (
        output_dir.join(&patch_filename),
        output_dir.join("artifact_manifest.json"),
    );
    let patch_sha256 = sha256_hex(patch_bytes);
    let manifest = ArtifactManifest {
        schema_version: 1,
        contract_version: contract_version.clone(),
        task_id: record.task_id.clone(),
        generation: record.generation,
        expected_target_head: expected_target_head.clone(),
        candidate_tree_digest: candidate_tree_digest.clone(),
        patch_filename,
        patch_rel_path: patch_rel_path.clone(),
        patch_sha256: patch_sha256.clone(),
        patch_bytes: patch_bytes.len() as u64,
        verification_log_digest: verification_output.log_digest.clone(),
        exported_at_ms,
        merged_to_target: false,
    };
    fs::write(&patch_path, patch_bytes)?;
    fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;

    let verified_patch_sha256 = sha256_hex(&fs::read(&patch_path)?);
    if verified_patch_sha256 != patch_sha256 {
        return Err(IntegrationError::ArtifactIntegrityFailed(format!(
            "patch digest mismatch: {verified_patch_sha256} != {patch_sha256}"
        )));
    }
    let reread_manifest_bytes = fs::read(&manifest_path)?;
    let verified_manifest_sha256 = sha256_hex(&reread_manifest_bytes);
    let reread_manifest: ArtifactManifest = serde_json::from_slice(&reread_manifest_bytes)?;
    if reread_manifest != manifest {
        return Err(IntegrationError::ArtifactIntegrityFailed(
            "re-read manifest mismatch".into(),
        ));
    }
    ManagedTaskStateMachine::export_artifact(
        record,
        record.generation,
        &patch_rel_path,
        &verified_patch_sha256,
        expected_target_head,
        exported_at_ms,
    )?;
    if record.four_state.delivery_status == DeliveryStatus::Delivered {
        return Err(IntegrationError::ArtifactIntegrityFailed(
            "ArtifactOnly must never set DeliveryStatus::Delivered".into(),
        ));
    }
    Ok(ArtifactExportOutcome {
        patch_path,
        manifest_path,
        manifest,
        verified_patch_sha256,
        verified_manifest_sha256,
    })
}
