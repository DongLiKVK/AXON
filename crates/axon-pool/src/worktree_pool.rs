//! Pre-warmed standby Git worktree pool to cut writer spawn overhead off the hot path.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::PoolError;
use crate::worktree::{IsolatedWorktree, validate_owned_files};

const TARGET_STANDBY_PER_REPO: usize = 3;
const MAX_REPOS: usize = 4;
const MAX_CONCURRENT_REFILLS: usize = 2;
const STANDBY_TTL: Duration = Duration::from_secs(600);

struct StandbyEntry {
    wt: IsolatedWorktree,
    created_at: Instant,
}

#[derive(Default)]
struct PoolInner {
    repos: BTreeMap<PathBuf, VecDeque<StandbyEntry>>,
    refilling: usize,
}

/// Thread-safe per-repository standby worktree pool with background replenishment.
pub struct StandbyWorktreePool {
    inner: Mutex<PoolInner>,
    shutting_down: AtomicBool,
    hits: AtomicUsize,
}

impl std::fmt::Debug for StandbyWorktreePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let idle = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .repos
            .values()
            .map(VecDeque::len)
            .sum::<usize>();
        f.debug_struct("StandbyWorktreePool")
            .field("idle", &idle)
            .field("hits", &self.hits.load(Ordering::Relaxed))
            .finish()
    }
}

impl Default for StandbyWorktreePool {
    fn default() -> Self {
        Self::new()
    }
}

impl StandbyWorktreePool {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(PoolInner::default()),
            shutting_down: AtomicBool::new(false),
            hits: AtomicUsize::new(0),
        }
    }

    /// Return `(idle_standby_count, cache_hit_count)`.
    pub fn stats(&self) -> (usize, usize) {
        let idle = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .repos
            .values()
            .map(VecDeque::len)
            .sum();
        (idle, self.hits.load(Ordering::Relaxed))
    }

    /// Acquire a clean worktree for `attempt_id`, reusing a standby worktree when possible.
    #[allow(clippy::too_many_arguments)]
    pub fn acquire_or_create(
        self: &Arc<Self>,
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
    ) -> Result<IsolatedWorktree, PoolError> {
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

        if let Some(mut wt) = self.pop_standby(&canonical_repo) {
            let head_res = axon_store::worktree_git::git_text(
                &canonical_repo,
                &["rev-parse", "--verify", "HEAD^{commit}"],
            );
            if let Ok(head_raw) = head_res {
                let current_head = head_raw.trim();
                if wt
                    .adopt_standby(
                        worktree_base_dir,
                        current_head,
                        &normalized_owned,
                        logical_task_id,
                        attempt_id,
                        run_id,
                        reservation_id,
                        slot_id,
                        created_at_ms,
                        overlay_uncommitted,
                    )
                    .is_ok()
                {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    self.maybe_replenish(&canonical_repo, worktree_base_dir);
                    return Ok(wt);
                }
            }
            wt.cleanup();
        }

        let wt = IsolatedWorktree::create_for_attempt_with_overlay(
            &canonical_repo,
            worktree_base_dir,
            &normalized_owned,
            logical_task_id,
            attempt_id,
            run_id,
            reservation_id,
            slot_id,
            created_at_ms,
            overlay_uncommitted,
        )?;
        self.maybe_replenish(&canonical_repo, worktree_base_dir);
        Ok(wt)
    }

    /// Clean up all idle standby worktrees and prevent new background refills.
    pub fn drain_all(&self) {
        self.shutting_down.store(true, Ordering::Release);
        let mut stale = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for queue in inner.repos.values_mut() {
                while let Some(entry) = queue.pop_front() {
                    stale.push(entry.wt);
                }
            }
            inner.repos.clear();
        }
        for wt in stale {
            wt.cleanup();
        }
    }

    fn pop_standby(&self, canonical_repo: &Path) -> Option<IsolatedWorktree> {
        let now = Instant::now();
        let mut expired = Vec::new();
        let popped = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let queue = inner.repos.get_mut(canonical_repo)?;
            let mut found = None;
            while let Some(entry) = queue.pop_front() {
                if now.duration_since(entry.created_at) >= STANDBY_TTL {
                    expired.push(entry.wt);
                    continue;
                }
                found = Some(entry.wt);
                break;
            }
            if queue.is_empty() {
                inner.repos.remove(canonical_repo);
            }
            found
        };
        for wt in expired {
            wt.cleanup();
        }
        popped
    }

    fn maybe_replenish(self: &Arc<Self>, canonical_repo: &Path, worktree_base_dir: &Path) {
        if self.shutting_down.load(Ordering::Acquire) {
            return;
        }
        let needed = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.refilling >= MAX_CONCURRENT_REFILLS {
                return;
            }
            let current = inner.repos.get(canonical_repo).map_or(0, VecDeque::len);
            if current >= TARGET_STANDBY_PER_REPO {
                return;
            }
            if !inner.repos.contains_key(canonical_repo) && inner.repos.len() >= MAX_REPOS {
                return;
            }
            inner.refilling += 1;
            TARGET_STANDBY_PER_REPO - current
        };

        let pool = Arc::clone(self);
        let repo = canonical_repo.to_path_buf();
        let base = standby_base_dir(worktree_base_dir);
        let _ = thread::Builder::new()
            .name("axon-wt-refill".into())
            .spawn(move || {
                for _ in 0..needed {
                    if pool.shutting_down.load(Ordering::Acquire) {
                        break;
                    }
                    let Ok(wt) = IsolatedWorktree::create_standby(&repo, &base) else {
                        break;
                    };
                    if pool.shutting_down.load(Ordering::Acquire) {
                        wt.cleanup();
                        break;
                    }
                    let mut inner = pool.inner.lock().unwrap_or_else(|e| e.into_inner());
                    let queue = inner.repos.entry(repo.clone()).or_default();
                    if queue.len() >= TARGET_STANDBY_PER_REPO {
                        drop(inner);
                        wt.cleanup();
                        break;
                    }
                    queue.push_back(StandbyEntry {
                        wt,
                        created_at: Instant::now(),
                    });
                }
                let mut inner = pool.inner.lock().unwrap_or_else(|e| e.into_inner());
                inner.refilling = inner.refilling.saturating_sub(1);
            });
    }
}

/// Sibling directory for idle standby worktrees so active `worktree_base_dir` stays unpolluted.
pub(crate) fn standby_base_dir(worktree_base_dir: &Path) -> PathBuf {
    let base = worktree_base_dir
        .canonicalize()
        .unwrap_or_else(|_| worktree_base_dir.to_path_buf());
    let name = base
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("worktrees");
    match base.parent() {
        Some(parent) => parent.join(format!(".{name}-standby")),
        None => base.join(".standby"),
    }
}

/// Move a standby worktree from the sibling standby pool into `worktree_base_dir` upon adoption.
pub(crate) fn relocate_standby_worktree(
    repo_root: &Path,
    old_parent_dir: &Path,
    old_worktree_path: &Path,
    worktree_base_dir: &Path,
) -> Result<(PathBuf, PathBuf), PoolError> {
    std::fs::create_dir_all(worktree_base_dir)?;
    let base_canon = worktree_base_dir
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve worktree base dir".into()))?;
    let short_id = uuid::Uuid::new_v4().simple().to_string();
    let new_parent = base_canon.join(format!("wt_{}", &short_id[..12]));
    std::fs::create_dir(&new_parent)?;
    let new_wt = new_parent.join("repo");
    let old_dos =
        axon_store::worktree_git::dos_git_path(old_worktree_path).map_err(PoolError::Worktree)?;
    let new_dos = axon_store::worktree_git::dos_git_path(&new_wt).map_err(PoolError::Worktree)?;
    if let Err(err) = crate::worktree::git_worktree_move_with_retry(repo_root, &old_dos, &new_dos) {
        let _ = std::fs::remove_dir_all(&new_parent);
        return Err(err);
    }
    let _ = std::fs::remove_dir_all(old_parent_dir);
    Ok((new_parent, new_wt))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn relocate_and_reset_standby(
    repo_root: &Path,
    parent_dir: &mut PathBuf,
    worktree_path: &mut PathBuf,
    prev_head: &str,
    worktree_base_dir: &Path,
    current_head: &str,
    normalized_owned: &[String],
    logical_task_id: &str,
    attempt_id: &str,
    run_id: Option<&str>,
    reservation_id: Option<&str>,
    slot_id: Option<&str>,
    created_at_ms: u64,
    overlay_uncommitted: bool,
) -> Result<crate::worktree::WorktreeOwnerStamp, PoolError> {
    (*parent_dir, *worktree_path) =
        relocate_standby_worktree(repo_root, parent_dir, worktree_path, worktree_base_dir)?;
    let mut stamp = make_owner_stamp(
        logical_task_id,
        attempt_id,
        run_id,
        reservation_id,
        slot_id,
        repo_root,
        worktree_path,
        current_head,
        created_at_ms,
    )?;
    reset_standby_checkout(
        repo_root,
        worktree_path,
        parent_dir,
        prev_head,
        current_head,
        normalized_owned,
        overlay_uncommitted,
        &mut stamp,
    )?;
    Ok(stamp)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn make_owner_stamp(
    logical_task_id: &str,
    attempt_id: &str,
    run_id: Option<&str>,
    reservation_id: Option<&str>,
    slot_id: Option<&str>,
    repo_root: &Path,
    worktree_path: &Path,
    base_head: &str,
    created_at_ms: u64,
) -> Result<crate::worktree::WorktreeOwnerStamp, PoolError> {
    Ok(crate::worktree::WorktreeOwnerStamp {
        logical_task_id: logical_task_id.to_string(),
        attempt_id: attempt_id.to_string(),
        run_id: run_id.map(str::to_string),
        task_id: None,
        reservation_id: reservation_id.map(str::to_string),
        slot_id: slot_id.map(str::to_string),
        repo_root: axon_store::worktree_git::dos_git_path(repo_root)
            .map_err(PoolError::Worktree)?,
        worktree_path: axon_store::worktree_git::dos_git_path(worktree_path)
            .map_err(PoolError::Worktree)?,
        base_head: base_head.to_string(),
        owner_pid: std::process::id(),
        created_at_ms,
        dispatched: false,
        retained_completed: false,
        retained_failed_until_ms: None,
        overlay_uncommitted: false,
        overlay_source_hashes: BTreeMap::new(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn reset_standby_checkout(
    repo_root: &Path,
    worktree_path: &Path,
    parent_dir: &Path,
    prev_head: &str,
    current_head: &str,
    normalized_owned: &[String],
    overlay_uncommitted: bool,
    stamp: &mut crate::worktree::WorktreeOwnerStamp,
) -> Result<(), PoolError> {
    if !matches!(current_head.len(), 40 | 64)
        || !current_head.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(PoolError::Worktree("invalid repository HEAD".into()));
    }
    if prev_head != current_head {
        crate::worktree::run_git_in_wt(
            worktree_path,
            "checkout standby HEAD",
            &["checkout", "--detach", "--force", "--quiet", current_head],
        )?;
    }
    crate::worktree::run_git_in_wt(
        worktree_path,
        "reset standby",
        &["reset", "--hard", "--quiet", current_head],
    )?;
    crate::worktree::run_git_in_wt(
        worktree_path,
        "clean standby",
        &["clean", "-fdx", "--quiet"],
    )?;
    if overlay_uncommitted {
        let hashes = crate::worktree::overlay_owned_into_worktree(
            repo_root,
            worktree_path,
            normalized_owned,
        )?;
        stamp.overlay_uncommitted = true;
        stamp.overlay_source_hashes = hashes;
    }
    crate::worktree::write_stamp_file(parent_dir, stamp)
}
