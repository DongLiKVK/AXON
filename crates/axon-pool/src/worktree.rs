//! Isolated Git worktree creation, ownership stamping, strict `ownedFiles` scope verification,
//! dirty-tree non-reuse guards, and external reaper recovery for daemon writers.
//!
//! Converged onto `axon_core::path` (pure path validation & overlap) and `axon_store::worktree_git`
//! (sanitized Git execution, in-progress operation guards, and dirty-tree overlap checks).
//! Never modifies the user's main working tree, never auto-applies changes, and removes tainted
//! worktrees on out-of-scope or empty writer results.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use axon_core::Command;
use axon_store::SqliteStore;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::PoolError;
pub use crate::worktree_conflict_cache as conflict_cache;

pub(crate) use worktree_hygiene::overlay_owned_files_into_worktree as overlay_owned_into_worktree;
pub(crate) fn write_stamp_file(
    parent_dir: &Path,
    stamp: &WorktreeOwnerStamp,
) -> Result<(), PoolError> {
    write_owner_stamp(parent_dir, stamp)
}
pub(crate) fn run_git_in_wt(dir: &Path, label: &str, args: &[&str]) -> Result<String, PoolError> {
    git_out(dir, label, args)
}

#[path = "worktree_add_guard.rs"]
mod worktree_add_guard;
#[path = "worktree_hygiene.rs"]
mod worktree_hygiene;
use worktree_hygiene::{
    ensure_no_symlink_components, is_symlink_or_reparse, snapshot_target_files,
    tracked_numstat_paths,
};

pub use axon_core::path::{
    MAX_OWNED_FILES, normalize_owned_path as core_normalize_owned_path, paths_overlap,
};

/// Ownership stamp persisted inside the wrapper `parent_dir` of every isolated pool worktree.
pub const WORKTREE_OWNER_STAMP_FILE: &str = "axon-pool-worktree-owner.json";

/// Metadata binding one detached writer worktree to its logical task and single attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeOwnerStamp {
    pub logical_task_id: String,
    pub attempt_id: String,
    pub run_id: Option<String>,
    #[serde(default)]
    pub task_id: Option<String>,
    pub reservation_id: Option<String>,
    pub slot_id: Option<String>,
    pub repo_root: String,
    pub worktree_path: String,
    pub base_head: String,
    pub owner_pid: u32,
    pub created_at_ms: u64,
    pub dispatched: bool,
    #[serde(default)]
    pub retained_completed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_failed_until_ms: Option<u64>,
    #[serde(default)]
    pub overlay_uncommitted: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub overlay_source_hashes: BTreeMap<String, Option<String>>,
}

/// Result returned by [`reap_abandoned_writer_worktree`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReaperOutcome {
    pub stamp: Option<WorktreeOwnerStamp>,
    pub worktree_removed: bool,
    pub leases_reclaimed: usize,
    pub budget_action: String,
    pub slot_releasable: bool,
}

/// Verified change summary returned for a retained isolated writer worktree.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeChangeReport {
    pub ok: bool,
    pub has_changes: bool,
    pub worktree_path: String,
    pub base_head: String,
    pub changed_files: Vec<String>,
    pub untracked_files: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub overlay_uncommitted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_brief: Option<crate::diff_brief::DiffBrief>,
}

/// Summary returned after applying verified candidate changes back to a target workspace.
///
/// Always reports `verified: false`; the caller must run independent tests and diff review.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeApplyReport {
    pub ok: bool,
    pub workspace_key: String,
    pub worktree_path: String,
    pub repo_head: String,
    pub applied_files: Vec<String>,
    pub deleted_files: Vec<String>,
    pub cleaned_up: bool,
    pub verified: bool,
    pub verify_status: String,
    pub verify_detail: String,
}

/// Handle to a detached Git worktree created strictly for one writer attempt.
#[derive(Debug, Clone)]
pub struct IsolatedWorktree {
    repo_root: PathBuf,
    parent_dir: PathBuf,
    worktree_path: PathBuf,
    base_head: String,
    stamp: Option<WorktreeOwnerStamp>,
    overlay_uncommitted: bool,
}

impl IsolatedWorktree {
    /// Create a fresh detached worktree from `repo_root`'s `HEAD` under `worktree_base_dir`.
    /// Refuses repositories with an in-progress merge/rebase/cherry-pick/revert/bisect.
    pub fn create(repo_root: &Path, worktree_base_dir: &Path) -> Result<Self, PoolError> {
        Self::create_inner(repo_root, worktree_base_dir, None, None)
    }

    /// Create a detached worktree after verifying `owned_files` are valid, disjoint, no Git
    /// merge/rebase is in progress, and no uncommitted user edits overlap `owned_files`.
    pub fn create_for_owned(
        repo_root: &Path,
        worktree_base_dir: &Path,
        owned_files: &[String],
    ) -> Result<Self, PoolError> {
        let normalized_owned = validate_owned_files(owned_files)?;
        let canonical_repo = repo_root
            .canonicalize()
            .map_err(|_| PoolError::Worktree("cannot resolve workspace root".into()))?;
        if let Some(op) = axon_store::worktree_git::has_in_progress_git_op(&canonical_repo)
            .map_err(|e| PoolError::Worktree(format!("git state check failed: {e}")))?
        {
            return Err(PoolError::Worktree(format!(
                "refusing isolated worktree during in-progress git operation: {op}"
            )));
        }
        let overlapping =
            axon_store::worktree_git::check_no_dirty_overlap(&canonical_repo, &normalized_owned)
                .map_err(|e| PoolError::Worktree(format!("dirty overlap check failed: {e}")))?;
        if !overlapping.is_empty() {
            return Err(PoolError::Worktree(format!(
                "uncommitted edits overlap ownedFiles: {}",
                overlapping.join(", ")
            )));
        }
        Self::create_inner(&canonical_repo, worktree_base_dir, None, None)
    }

    /// Create a fresh stamped worktree for one writer attempt of `logical_task_id`.
    /// Every retry allocates a brand-new worktree path and preserves `logical_task_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn create_for_attempt(
        repo_root: &Path,
        worktree_base_dir: &Path,
        owned_files: &[String],
        logical_task_id: &str,
        attempt_id: &str,
        run_id: Option<&str>,
        reservation_id: Option<&str>,
        slot_id: Option<&str>,
        created_at_ms: u64,
    ) -> Result<Self, PoolError> {
        Self::create_for_attempt_with_overlay(
            repo_root,
            worktree_base_dir,
            owned_files,
            logical_task_id,
            attempt_id,
            run_id,
            reservation_id,
            slot_id,
            created_at_ms,
            false,
        )
    }

    /// Create a fresh stamped worktree for one writer attempt, optionally overlaying the
    /// uncommitted main-tree contents of `owned_files` into the isolated worktree.
    #[allow(clippy::too_many_arguments)]
    pub fn create_for_attempt_with_overlay(
        repo_root: &Path,
        worktree_base_dir: &Path,
        owned_files: &[String],
        logical_task_id: &str,
        attempt_id: &str,
        run_id: Option<&str>,
        reservation_id: Option<&str>,
        slot_id: Option<&str>,
        created_at_ms: u64,
        overlay_uncommitted: bool,
    ) -> Result<Self, PoolError> {
        let normalized_owned = validate_owned_files(owned_files)?;
        let canonical_repo = repo_root
            .canonicalize()
            .map_err(|_| PoolError::Worktree("cannot resolve workspace root".into()))?;
        if let Some(op) = axon_store::worktree_git::has_in_progress_git_op(&canonical_repo)
            .map_err(|e| PoolError::Worktree(format!("git state check failed: {e}")))?
        {
            return Err(PoolError::Worktree(format!(
                "refusing isolated worktree during in-progress git operation: {op}"
            )));
        }
        if overlay_uncommitted {
            crate::file_budget::validate_referee_protection(&normalized_owned)?;
        } else {
            let overlapping = axon_store::worktree_git::check_no_dirty_overlap(
                &canonical_repo,
                &normalized_owned,
            )
            .map_err(|e| PoolError::Worktree(format!("dirty overlap check failed: {e}")))?;
            if !overlapping.is_empty() {
                return Err(PoolError::Worktree(format!(
                    "uncommitted edits overlap ownedFiles: {}",
                    overlapping.join(", ")
                )));
            }
        }
        let safe_att: String = attempt_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
            .take(24)
            .collect();
        let meta = (
            logical_task_id.to_string(),
            attempt_id.to_string(),
            run_id.map(str::to_string),
            reservation_id.map(str::to_string),
            slot_id.map(str::to_string),
            created_at_ms,
        );
        let mut wt = Self::create_inner(
            &canonical_repo,
            worktree_base_dir,
            (!safe_att.is_empty()).then_some(safe_att.as_str()),
            Some(meta),
        )?;
        if overlay_uncommitted {
            let hashes = match worktree_hygiene::overlay_owned_files_into_worktree(
                &canonical_repo,
                &wt.worktree_path,
                &normalized_owned,
            ) {
                Ok(hashes) => hashes,
                Err(err) => {
                    wt.cleanup();
                    return Err(err);
                }
            };
            wt.overlay_uncommitted = true;
            if let Some(stamp) = wt.stamp.as_mut() {
                stamp.overlay_uncommitted = true;
                stamp.overlay_source_hashes = hashes;
                write_owner_stamp(&wt.parent_dir, stamp)?;
            }
        }
        Ok(wt)
    }

    #[allow(clippy::type_complexity)]
    fn create_inner(
        repo_root: &Path,
        worktree_base_dir: &Path,
        attempt_prefix: Option<&str>,
        stamp_meta: Option<(
            String,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            u64,
        )>,
    ) -> Result<Self, PoolError> {
        let canonical_repo = repo_root
            .canonicalize()
            .map_err(|_| PoolError::Worktree("cannot resolve workspace root".into()))?;
        let toplevel = git_out(
            &canonical_repo,
            "toplevel",
            &["rev-parse", "--path-format=absolute", "--show-toplevel"],
        )?;
        let canonical_top = Path::new(toplevel.trim_end_matches(['\r', '\n']))
            .canonicalize()
            .map_err(|_| PoolError::Worktree("cannot resolve git toplevel".into()))?;
        if canonical_top != canonical_repo || canonical_repo.parent().is_none() {
            return Err(PoolError::Worktree(
                "workspaceKey must be a Git repository root".into(),
            ));
        }

        if let Some(op) = axon_store::worktree_git::has_in_progress_git_op(&canonical_repo)
            .map_err(|e| PoolError::Worktree(format!("git state check failed: {e}")))?
        {
            return Err(PoolError::Worktree(format!(
                "refusing isolated worktree during in-progress git operation: {op}"
            )));
        }

        let base_head = git_out(
            &canonical_repo,
            "HEAD",
            &["rev-parse", "--verify", "HEAD^{commit}"],
        )?
        .trim()
        .to_string();
        if !matches!(base_head.len(), 40 | 64) || !base_head.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(PoolError::Worktree("invalid repository HEAD".into()));
        }

        fs::create_dir_all(worktree_base_dir)?;
        let base_canon = worktree_base_dir
            .canonicalize()
            .map_err(|_| PoolError::Worktree("cannot resolve worktree base dir".into()))?;
        let short_id = Uuid::new_v4().simple().to_string();
        let dir_name = match attempt_prefix {
            Some(prefix) => format!("wt_{prefix}_{}", &short_id[..8]),
            None => format!("wt_{}", &short_id[..12]),
        };
        let parent_dir = base_canon.join(dir_name);
        let worktree_path = parent_dir.join("repo");
        fs::create_dir(&parent_dir)?;

        let dos_wt = dos_git_path(&worktree_path)?;
        if let Err(err) =
            worktree_add_guard::git_worktree_add_with_retry(&canonical_repo, &dos_wt, &base_head)
        {
            let _ = fs::remove_dir_all(&parent_dir);
            return Err(err);
        }

        let stamp = if let Some((
            logical_task_id,
            attempt_id,
            run_id,
            reservation_id,
            slot_id,
            created_at_ms,
        )) = stamp_meta
        {
            let rec = WorktreeOwnerStamp {
                logical_task_id,
                attempt_id,
                run_id,
                task_id: None,
                reservation_id,
                slot_id,
                repo_root: dos_git_path(&canonical_repo)?,
                worktree_path: dos_wt,
                base_head: base_head.clone(),
                owner_pid: std::process::id(),
                created_at_ms,
                dispatched: false,
                retained_completed: false,
                retained_failed_until_ms: None,
                overlay_uncommitted: false,
                overlay_source_hashes: BTreeMap::new(),
            };
            write_owner_stamp(&parent_dir, &rec)?;
            Some(rec)
        } else {
            None
        };

        Ok(Self {
            repo_root: canonical_repo,
            parent_dir,
            worktree_path,
            base_head,
            stamp,
            overlay_uncommitted: false,
        })
    }

    /// Assert that this worktree is completely clean before running a writer attempt.
    /// Guarantees a dirty worktree is never reused.
    pub fn assert_clean_fresh(&self) -> Result<(), PoolError> {
        let raw_status = git_out(
            &self.worktree_path,
            "status",
            &[
                "status",
                "--porcelain=v1",
                "-z",
                "--untracked-files=all",
                "--ignore-submodules=none",
            ],
        )?;
        if !raw_status.is_empty() {
            return Err(PoolError::Worktree(
                "refusing to reuse dirty isolated worktree".into(),
            ));
        }
        Ok(())
    }

    /// Persist `dispatched = true` on the ownership stamp before sending the writer request.
    pub fn mark_dispatched(&mut self, slot_id: Option<&str>) -> Result<(), PoolError> {
        if let Some(stamp) = &mut self.stamp {
            stamp.dispatched = true;
            if let Some(slot) = slot_id {
                stamp.slot_id = Some(slot.to_string());
            }
            write_owner_stamp(&self.parent_dir, stamp)?;
        }
        Ok(())
    }

    /// Persist the exact kernel `task_id` on this worktree's ownership stamp.
    pub fn set_stamp_task_id(&mut self, task_id: impl Into<String>) -> Result<(), PoolError> {
        if let Some(ref mut stamp) = self.stamp {
            stamp.task_id = Some(task_id.into());
            write_owner_stamp(&self.parent_dir, stamp)?;
        }
        Ok(())
    }

    /// Mark a completed writer worktree as intentionally retained (`keepWorktree: true`)
    /// so startup orphan reaping will never delete it.
    pub fn mark_retained_completed(&mut self) -> Result<(), PoolError> {
        if let Some(ref mut stamp) = self.stamp {
            stamp.retained_completed = true;
            write_owner_stamp(&self.parent_dir, stamp)?;
        }
        Ok(())
    }

    /// Mark a failed writer worktree as temporarily retained until `until_ms` for `axon_retry`.
    pub fn mark_retained_failed(&mut self, until_ms: u64) -> Result<(), PoolError> {
        if let Some(ref mut stamp) = self.stamp {
            stamp.retained_failed_until_ms = Some(until_ms);
            write_owner_stamp(&self.parent_dir, stamp)?;
        }
        Ok(())
    }

    pub(crate) fn create_standby(
        canonical_repo: &Path,
        worktree_base_dir: &Path,
    ) -> Result<Self, PoolError> {
        let meta = (
            "__standby__".to_string(),
            "standby".to_string(),
            None,
            None,
            None,
            crate::scheduler::wall_now_ms(),
        );
        Self::create_inner(
            canonical_repo,
            worktree_base_dir,
            Some("standby"),
            Some(meta),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn adopt_standby(
        &mut self,
        current_head: &str,
        normalized_owned: &[String],
        logical_task_id: &str,
        attempt_id: &str,
        run_id: Option<&str>,
        reservation_id: Option<&str>,
        slot_id: Option<&str>,
        created_at_ms: u64,
        overlay_uncommitted: bool,
    ) -> Result<(), PoolError> {
        let mut stamp = crate::worktree_pool::make_owner_stamp(
            logical_task_id,
            attempt_id,
            run_id,
            reservation_id,
            slot_id,
            &self.repo_root,
            &self.worktree_path,
            current_head,
            created_at_ms,
        )?;
        crate::worktree_pool::reset_standby_checkout(
            &self.repo_root,
            &self.worktree_path,
            &self.parent_dir,
            &self.base_head,
            current_head,
            normalized_owned,
            overlay_uncommitted,
            &mut stamp,
        )?;
        self.base_head = current_head.to_string();
        self.overlay_uncommitted = stamp.overlay_uncommitted;
        self.stamp = Some(stamp);
        Ok(())
    }

    pub fn parent_dir(&self) -> &Path {
        &self.parent_dir
    }

    pub fn worktree_path(&self) -> &Path {
        &self.worktree_path
    }

    pub fn base_head(&self) -> &str {
        &self.base_head
    }

    pub fn stamp(&self) -> Option<&WorktreeOwnerStamp> {
        self.stamp.as_ref()
    }

    /// Inspect `git status` and `git diff --numstat` in the isolated worktree and enforce `owned_files`.
    pub fn inspect_changes(
        &self,
        owned_files: &[String],
    ) -> Result<WorktreeChangeReport, PoolError> {
        let normalized_owned = validate_owned_files(owned_files)?;
        let raw_status = git_out(
            &self.worktree_path,
            "status",
            &[
                "status",
                "--porcelain=v1",
                "-z",
                "--no-renames",
                "--untracked-files=all",
                "--ignore-submodules=none",
            ],
        )?;
        let mut changed_files = Vec::new();
        let mut untracked_files = Vec::new();
        for entry in raw_status.split_terminator('\0') {
            if entry.len() < 4 || entry.as_bytes()[2] != b' ' {
                return Err(PoolError::Worktree("unexpected git status entry".into()));
            }
            let code = &entry[..2];
            let raw_path = &entry[3..];
            let norm = normalize_owned_path(raw_path)?;
            if worktree_hygiene::filter_and_clean_build_artifact(
                &self.worktree_path,
                code,
                &norm,
                &normalized_owned,
            ) {
                continue;
            }
            if !is_owned_match(&norm, &normalized_owned) {
                return Err(PoolError::Worktree(format!(
                    "writer modified out-of-scope file `{norm}`"
                )));
            }
            if code == "??" {
                untracked_files.push(norm);
            } else {
                changed_files.push(norm);
            }
        }
        changed_files.sort();
        changed_files.dedup();
        untracked_files.sort();
        untracked_files.dedup();

        if !changed_files.is_empty() {
            let diff_paths = tracked_numstat_paths(&self.worktree_path)?;
            for path in &changed_files {
                if !diff_paths.contains(path) {
                    return Err(PoolError::Worktree(format!(
                        "tracked file `{path}` has no content change"
                    )));
                }
            }
        }

        if changed_files.is_empty() && untracked_files.is_empty() {
            return Err(PoolError::Worktree("writer produced no changes".into()));
        }

        let diff_preview = if self.overlay_uncommitted {
            worktree_hygiene::build_bounded_diff_preview(
                &self.worktree_path,
                &changed_files,
                &untracked_files,
            )
        } else {
            None
        };

        let diff_brief = Some(crate::diff_brief::compute_worktree_diff_brief(
            &self.repo_root,
            &self.base_head,
            &self.worktree_path,
            &changed_files,
            &untracked_files,
        ));

        Ok(WorktreeChangeReport {
            ok: true,
            has_changes: true,
            worktree_path: dos_git_path(&self.worktree_path)?,
            base_head: self.base_head.clone(),
            changed_files,
            untracked_files,
            overlay_uncommitted: self.overlay_uncommitted,
            diff_preview,
            diff_brief,
        })
    }

    /// Best-effort removal of this isolated worktree and its wrapper directory.
    pub fn cleanup(&self) {
        if let Ok(wt_str) = dos_git_path(&self.worktree_path) {
            let _ = git_out(
                &self.repo_root,
                "worktree remove",
                &["worktree", "remove", "--force", &wt_str],
            );
        }
        let _ = fs::remove_dir_all(&self.parent_dir);
    }
}

fn write_owner_stamp(parent_dir: &Path, stamp: &WorktreeOwnerStamp) -> Result<(), PoolError> {
    let bytes = serde_json::to_vec_pretty(stamp)?;
    fs::write(parent_dir.join(WORKTREE_OWNER_STAMP_FILE), bytes)?;
    Ok(())
}

/// External crash-recovery reaper for an abandoned isolated writer worktree.
///
/// Order of guarantees:
/// 1. Read ownership stamp (if present) and verify worktree cleanup (never releases early).
/// 2. Reclaim expired leases via `SqliteStore::reclaim_expired_leases` so fencing epoch advances.
/// 3. ONLY after cleanup and lease advancement succeed:
///    - if `dispatched == false` (confirmed pre-send abort), execute `ReleaseBudget`;
///    - if `dispatched == true`, execute `MarkBudgetUnknown` (keeping `unknown_pending` held).
pub fn reap_abandoned_writer_worktree(
    store: &mut SqliteStore,
    worktree_parent_dir: &Path,
    run_id: &str,
    task_id: &str,
    now_ms: u64,
) -> Result<ReaperOutcome, PoolError> {
    let stamp_path = worktree_parent_dir.join(WORKTREE_OWNER_STAMP_FILE);
    let stamp: Option<WorktreeOwnerStamp> = if stamp_path.is_file() {
        let raw = fs::read(&stamp_path)?;
        Some(serde_json::from_slice(&raw)?)
    } else {
        None
    };

    // Step 1: confirm worktree directory cleanup (or already absent), keeping stamp in memory first.
    let wt_dir = stamp
        .as_ref()
        .map(|s| PathBuf::from(&s.worktree_path))
        .unwrap_or_else(|| worktree_parent_dir.join("repo"));
    let worktree_removed = if wt_dir.exists() {
        if let Some(ref s) = stamp {
            let repo_root = Path::new(&s.repo_root);
            if repo_root.exists() {
                let wt_str = dos_git_path(&wt_dir)?;
                let _ = git_out(
                    repo_root,
                    "worktree remove",
                    &["worktree", "remove", "--force", &wt_str],
                );
                let _ = git_out(repo_root, "worktree prune", &["worktree", "prune"]);
            }
        }
        let _ = fs::remove_dir_all(&wt_dir);
        !wt_dir.exists()
    } else {
        true
    };

    if !worktree_removed {
        return Ok(ReaperOutcome {
            stamp,
            worktree_removed: false,
            leases_reclaimed: 0,
            budget_action: "deferred_worktree_cleanup_failed".into(),
            slot_releasable: false,
        });
    }

    // Step 1b: confirm no active lease still holds this task before reclaiming or touching budget.
    let diag = store.diagnose_recovery(Path::new("<in-memory>"), run_id, now_ms)?;
    let has_active_lease = diag.active_leases.iter().any(|l| l.task_id == task_id);
    if has_active_lease {
        // Keep wrapper dir & stamp on disk until lease expires and reaper confirms advancement!
        return Ok(ReaperOutcome {
            stamp,
            worktree_removed: true,
            leases_reclaimed: 0,
            budget_action: "deferred_lease_still_active".into(),
            slot_releasable: false,
        });
    }

    // Step 1c: if the stamp confirms dispatch occurred, mark the reservation UnknownPending
    // BEFORE `reclaim_expired_leases` runs so an orphan sweep cannot erroneously release it
    // after a crash between `wt.mark_dispatched()` and `store.mark_lease_dispatched()`.
    if let Some(ref s) = stamp
        && s.dispatched
        && let Some(res_id) = s.reservation_id.as_deref()
    {
        let events = store.load_events(run_id, 0)?;
        let state = axon_core::replay_events(None, &events)
            .map_err(|e| PoolError::Worktree(format!("replay before reap failed: {e}")))?;
        if let Some(res) = state.reservations.get(res_id)
            && matches!(res.status, axon_core::ReservationStatus::Active { .. })
        {
            let _ = store.execute_command(
                run_id,
                Some(&format!("reap-unk-{res_id}")),
                now_ms,
                Command::MarkBudgetUnknown {
                    reservation_id: res_id.to_string(),
                    reason: "external reaper: dispatched writer abandoned before receipt"
                        .to_string(),
                },
            )?;
        }
    }

    // Step 2: advance lease/fencing epoch via the unified queue store.
    let reclaim = store.reclaim_expired_leases(run_id, now_ms)?;
    let leases_reclaimed = reclaim.expired_leases;

    // Step 3: only after cleanup + lease advancement are confirmed, settle/release budget reservation
    // (or record the outcome of `reclaim_expired_leases`) and remove the ownership stamp wrapper dir.
    let mut budget_action = "none".to_string();
    if let Some(ref s) = stamp
        && let Some(res_id) = s.reservation_id.as_deref()
    {
        let events = store.load_events(run_id, 0)?;
        let state = axon_core::replay_events(None, &events)
            .map_err(|e| PoolError::Worktree(format!("replay after reap failed: {e}")))?;
        if let Some(res) = state.reservations.get(res_id) {
            match res.status {
                axon_core::ReservationStatus::Active { .. } => {
                    if s.dispatched {
                        let _ = store.execute_command(
                            run_id,
                            Some(&format!("reap-unk-{res_id}")),
                            now_ms,
                            Command::MarkBudgetUnknown {
                                reservation_id: res_id.to_string(),
                                reason:
                                    "external reaper: dispatched writer abandoned before receipt"
                                        .to_string(),
                            },
                        )?;
                        budget_action = "marked_unknown_pending".into();
                    } else {
                        // If an undispatched attempt was already recorded in kernel state, finish it
                        // as Cancelled before releasing the reservation (axon-core forbids releasing
                        // a reservation tied to a still-Running attempt).
                        if let Some(att_id) = res.attempt_id.as_deref()
                            && state.attempts.get(att_id).is_some_and(|a| {
                                a.execution_status == axon_core::ExecutionStatus::Running
                            })
                        {
                            let _ = store.execute_command(
                                run_id,
                                Some(&format!("reap-fin-{res_id}")),
                                now_ms,
                                Command::FinishExecution {
                                    task_id: res.task_id.clone(),
                                    attempt_id: att_id.to_string(),
                                    status: axon_core::ExecutionStatus::Cancelled,
                                    summary: "external reaper: aborted pre-dispatch".to_string(),
                                },
                            )?;
                        }
                        let _ = store.execute_command(
                            run_id,
                            Some(&format!("reap-rel-{res_id}")),
                            now_ms,
                            Command::ReleaseBudget {
                                reservation_id: res_id.to_string(),
                                reason: "external reaper: pre-dispatch writer cleaned up"
                                    .to_string(),
                            },
                        )?;
                        budget_action = "released_pre_dispatch".into();
                    }
                }
                axon_core::ReservationStatus::UnknownPending { .. } => {
                    budget_action = if s.dispatched {
                        "marked_unknown_pending".into()
                    } else {
                        "held_unknown_pending".into()
                    };
                }
                axon_core::ReservationStatus::Released { .. } => {
                    budget_action = "released_pre_dispatch".into();
                }
                axon_core::ReservationStatus::Settled { .. } => {}
            }
        }
    }
    let _ = fs::remove_dir_all(worktree_parent_dir);

    Ok(ReaperOutcome {
        stamp,
        worktree_removed: true,
        leases_reclaimed,
        budget_action,
        slot_releasable: true,
    })
}

/// Sweep abandoned writer worktrees under `worktree_base_dir` on daemon startup.
///
/// Strictly skips:
/// - directories without `WORKTREE_OWNER_STAMP_FILE`,
/// - completed candidates marked `retained_completed == true`,
/// - worktrees owned by `current_pid`.
pub fn sweep_abandoned_writer_worktrees(
    store: &mut SqliteStore,
    worktree_base_dir: &Path,
    current_pid: u32,
    now_ms: u64,
) -> Result<Vec<ReaperOutcome>, PoolError> {
    if !worktree_base_dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut entries: Vec<PathBuf> = fs::read_dir(worktree_base_dir)?
        .filter_map(|res| res.ok().map(|e| e.path()))
        .filter(|p| p.is_dir())
        .collect();
    entries.sort();

    let mut outcomes = Vec::new();
    for entry_path in entries {
        let stamp_path = entry_path.join(WORKTREE_OWNER_STAMP_FILE);
        if !stamp_path.is_file() {
            continue;
        }
        let raw = match fs::read(&stamp_path) {
            Ok(bytes) => bytes,
            Err(_) => continue,
        };
        let stamp: WorktreeOwnerStamp = match serde_json::from_slice(&raw) {
            Ok(s) => s,
            Err(_) => continue,
        };
        if stamp.retained_completed
            || stamp.retained_failed_until_ms.is_some_and(|u| u > now_ms)
            || stamp.owner_pid == current_pid
        {
            continue;
        }
        if let Some(run_id) = stamp.run_id.as_deref() {
            let task_id = stamp.task_id.as_deref().unwrap_or(&stamp.logical_task_id);
            let outcome =
                reap_abandoned_writer_worktree(store, &entry_path, run_id, task_id, now_ms)?;
            outcomes.push(outcome);
        } else {
            let wt_dir = PathBuf::from(&stamp.worktree_path);
            let worktree_removed = if wt_dir.exists() {
                let repo_root = Path::new(&stamp.repo_root);
                if repo_root.exists() {
                    if let Ok(wt_str) = dos_git_path(&wt_dir) {
                        let _ = git_out(
                            repo_root,
                            "worktree remove",
                            &["worktree", "remove", "--force", &wt_str],
                        );
                    }
                    let _ = git_out(repo_root, "worktree prune", &["worktree", "prune"]);
                }
                let _ = fs::remove_dir_all(&wt_dir);
                !wt_dir.exists()
            } else {
                true
            };
            if worktree_removed {
                let _ = fs::remove_dir_all(&entry_path);
            }
            outcomes.push(ReaperOutcome {
                stamp: Some(stamp),
                worktree_removed,
                leases_reclaimed: 0,
                budget_action: if worktree_removed {
                    "no_run_id_cleanup".into()
                } else {
                    "deferred_worktree_cleanup_failed".into()
                },
                slot_releasable: worktree_removed,
            });
        }
    }
    Ok(outcomes)
}

/// Apply candidate edits from an isolated worktree back to `workspace_root`.
///
/// Safety guarantees:
/// - `worktree_path` must canonicalize strictly inside `allowed_worktree_base`.
/// - Every changed, untracked, or deleted entry must match `owned_files`.
/// - If `expected_repo_head` is supplied (7+ ASCII hex chars), target `HEAD` must match (exact or prefix).
/// - Rejects symlinks/reparse points in either candidate or target paths, in-progress Git ops, and dirty target `ownedFiles`.
/// - Snapshots affected target files before mutating and restores on any I/O error.
/// - Always returns `verified: false` (caller must independently test and review).
pub fn apply_candidate_worktree(
    workspace_root: &Path,
    worktree_path: &Path,
    allowed_worktree_base: &Path,
    owned_files: &[String],
    expected_repo_head: Option<&str>,
    cleanup_worktree: bool,
) -> Result<WorktreeApplyReport, PoolError> {
    let normalized_owned = validate_owned_files(owned_files)?;

    let canon_base = allowed_worktree_base
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve daemon worktree base dir".into()))?;
    let canon_wt = worktree_path
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve candidate worktreePath".into()))?;
    if !canon_wt.starts_with(&canon_base) || canon_wt == canon_base {
        return Err(PoolError::Worktree(
            "candidate worktreePath escapes daemon worktree dir".into(),
        ));
    }

    let canon_workspace = workspace_root
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve workspaceKey".into()))?;
    let toplevel = git_out(
        &canon_workspace,
        "toplevel",
        &["rev-parse", "--path-format=absolute", "--show-toplevel"],
    )?;
    let canon_top = Path::new(toplevel.trim_end_matches(['\r', '\n']))
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve git toplevel".into()))?;
    if canon_top != canon_workspace || canon_workspace.parent().is_none() {
        return Err(PoolError::Worktree(
            "workspaceKey must be a Git repository root".into(),
        ));
    }
    if let Some(op) = axon_store::worktree_git::has_in_progress_git_op(&canon_workspace)
        .map_err(|e| PoolError::Worktree(format!("git state check failed: {e}")))?
    {
        return Err(PoolError::Worktree(format!(
            "refusing apply during in-progress git operation: {op}"
        )));
    }

    let repo_head = git_out(
        &canon_workspace,
        "HEAD",
        &["rev-parse", "--verify", "HEAD^{commit}"],
    )?
    .trim()
    .to_string();
    if !matches!(repo_head.len(), 40 | 64) || !repo_head.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(PoolError::Worktree("invalid repository HEAD".into()));
    }
    if let Some(raw_exp) = expected_repo_head {
        let exp = raw_exp.trim();
        if exp.len() < 7 || !exp.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(PoolError::InvalidRequest(
                "expectedRepoHead must be at least 7 ASCII hex characters".into(),
            ));
        }
        let repo_lower = repo_head.to_ascii_lowercase();
        let exp_lower = exp.to_ascii_lowercase();
        if !repo_lower.starts_with(&exp_lower) {
            return Err(PoolError::Worktree(format!(
                "repository HEAD mismatch: expected prefix `{exp}`, actual `{repo_head}`"
            )));
        }
    }

    let raw_status = git_out(
        &canon_wt,
        "status",
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--no-renames",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    )?;

    let mut writes: Vec<(String, Vec<u8>)> = Vec::new();
    let mut deletes: Vec<String> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();

    for entry in raw_status.split_terminator('\0') {
        if entry.len() < 4 || entry.as_bytes()[2] != b' ' {
            return Err(PoolError::Worktree("unexpected git status entry".into()));
        }
        let code = &entry[..2];
        let norm = normalize_owned_path(&entry[3..])?;
        if worktree_hygiene::filter_and_clean_build_artifact(
            &canon_wt,
            code,
            &norm,
            &normalized_owned,
        ) {
            continue;
        }
        if !is_owned_match(&norm, &normalized_owned) {
            return Err(PoolError::Worktree(format!(
                "candidate modified out-of-scope file `{norm}`"
            )));
        }
        if !seen.insert(norm.clone()) {
            continue;
        }
        let cand_path = canon_wt.join(&norm);
        ensure_no_symlink_components(&canon_wt, &norm, "candidate")?;
        match fs::symlink_metadata(&cand_path) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) {
                    return Err(PoolError::Worktree(format!(
                        "candidate path `{norm}` is a symlink or reparse point"
                    )));
                }
                if !meta.is_file() {
                    return Err(PoolError::Worktree(format!(
                        "candidate path `{norm}` is not a regular file"
                    )));
                }
                let bytes = fs::read(&cand_path)?;
                writes.push((norm, bytes));
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound && code.contains('D') => {
                deletes.push(norm);
            }
            Err(err) => {
                return Err(PoolError::Worktree(format!(
                    "cannot inspect candidate file `{norm}`: {err}"
                )));
            }
        }
    }

    writes.sort_by(|a, b| a.0.cmp(&b.0));
    deletes.sort();

    if writes.is_empty() && deletes.is_empty() {
        return Err(PoolError::Worktree("writer produced no changes".into()));
    }

    let mut affected: Vec<String> = writes
        .iter()
        .map(|(p, _)| p.clone())
        .chain(deletes.iter().cloned())
        .collect();
    affected.sort();
    affected.dedup();

    worktree_hygiene::check_target_apply_guard(&canon_workspace, &canon_wt, &affected)?;

    crate::file_budget::validate_candidate_writes(&canon_workspace, &writes)?;

    let snapshots = snapshot_target_files(&canon_workspace, &affected)?;

    let apply_res: Result<(), std::io::Error> = (|| {
        for (rel, bytes) in &writes {
            let dest = canon_workspace.join(rel);
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&dest, bytes)?;
        }
        for rel in &deletes {
            let dest = canon_workspace.join(rel);
            match fs::remove_file(&dest) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    })();

    if let Err(err) = apply_res {
        for (path, orig) in snapshots.into_iter().rev() {
            match orig {
                Some(bytes) => {
                    let _ = fs::write(&path, bytes);
                }
                None => {
                    let _ = fs::remove_file(&path);
                }
            }
        }
        return Err(PoolError::Worktree(format!(
            "failed applying candidate changes (restored target snapshots): {err}"
        )));
    }

    let mut cleaned_up = false;
    if cleanup_worktree {
        let wt_str = dos_git_path(&canon_wt)?;
        let removed_ok = git_out(
            &canon_workspace,
            "worktree remove",
            &["worktree", "remove", "--force", &wt_str],
        )
        .is_ok();
        if let Some(wrapper) = canon_wt.parent()
            && wrapper != canon_base
            && wrapper.parent() == Some(canon_base.as_path())
        {
            let _ = fs::remove_dir_all(wrapper);
        }
        cleaned_up = removed_ok && !canon_wt.exists();
    }

    let applied_files = writes.into_iter().map(|(p, _)| p).collect();
    Ok(WorktreeApplyReport {
        ok: true,
        workspace_key: dos_git_path(&canon_workspace)?,
        worktree_path: dos_git_path(&canon_wt)?,
        repo_head,
        applied_files,
        deleted_files: deletes,
        cleaned_up,
        verified: false,
        verify_status: "skipped_no_command".into(),
        verify_detail: "no verifyCommand supplied; edits applied without running verification"
            .into(),
    })
}

/// Normalize and strictly validate one repository-relative `ownedFiles` entry.
pub fn normalize_owned_path(raw: &str) -> Result<String, PoolError> {
    core_normalize_owned_path(raw).map_err(PoolError::InvalidRequest)
}

/// Validate `1..=32` non-overlapping normalized `ownedFiles` paths.
pub fn validate_owned_files(owned: &[String]) -> Result<Vec<String>, PoolError> {
    axon_core::path::validate_owned_files(owned).map_err(PoolError::InvalidRequest)
}

pub(crate) fn is_owned_match(candidate: &str, owned: &[String]) -> bool {
    if cfg!(windows) {
        owned.iter().any(|o| o.eq_ignore_ascii_case(candidate))
    } else {
        owned.iter().any(|o| o == candidate)
    }
}

/// Convert a canonical path to DOS/UNC syntax on Windows for Git and WSL `winPathToWsl`.
pub fn dos_git_path(path: &Path) -> Result<String, PoolError> {
    axon_store::worktree_git::dos_git_path(path).map_err(PoolError::Worktree)
}

pub(super) fn git_out(root: &Path, stage: &str, args: &[&str]) -> Result<String, PoolError> {
    let mut cmd = axon_store::worktree_git::git_command(root, args)
        .map_err(|e| PoolError::Worktree(format!("git {stage} setup failed: {e}")))?;
    let out = cmd
        .output()
        .map_err(|e| PoolError::Worktree(format!("git {stage} launch failed: {e}")))?;
    if !out.status.success() {
        return Err(PoolError::Worktree(format!(
            "git {stage} exited with {:?}",
            out.status.code()
        )));
    }
    String::from_utf8(out.stdout)
        .map_err(|_| PoolError::Worktree(format!("git {stage} returned non-UTF-8 output")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_path_validation_rejects_escape_and_overlaps() {
        assert_eq!(normalize_owned_path("./src\\lib.rs").unwrap(), "src/lib.rs");
        for bad in [
            "",
            "../x.rs",
            "a/../b.rs",
            "/abs/x.rs",
            "C:/x.rs",
            ".git/config",
            "src/.GiT/HEAD",
            "aux.txt",
            "foo.",
            "foo ",
        ] {
            assert!(
                normalize_owned_path(bad).is_err(),
                "expected error for {bad}"
            );
        }
        assert!(validate_owned_files(&[]).is_err());
        assert!(validate_owned_files(&["a".into(), "A/b.rs".into()]).is_err());
        assert!(validate_owned_files(&["src/lib.rs".into(), "src/main.rs".into()]).is_ok());
    }
}
