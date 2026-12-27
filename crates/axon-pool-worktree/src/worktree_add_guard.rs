//! Per-repository serialization and transient retry guard for `git worktree add`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::Duration;

use axon_pool_transport::PoolError;

const RETRY_DELAYS_MS: [u64; 2] = [50, 150];

fn repo_worktree_lock(canonical_repo: &Path) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<BTreeMap<PathBuf, Arc<Mutex<()>>>>> = OnceLock::new();
    let map_mutex = LOCKS.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut map = map_mutex.lock().unwrap_or_else(|e| e.into_inner());
    map.entry(canonical_repo.to_path_buf())
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone()
}

fn is_transient_worktree_add_error(err: &PoolError, dos_wt: &str) -> bool {
    if Path::new(dos_wt).join(".git").exists() {
        return false;
    }
    let msg = err.to_string();
    msg.contains("128")
        || msg.contains("lock")
        || msg.contains("Unable to create")
        || msg.contains("already exists")
}

pub(super) fn git_worktree_add_with_retry(
    canonical_repo: &Path,
    dos_wt: &str,
    base_head: &str,
) -> Result<(), PoolError> {
    let repo_lock = repo_worktree_lock(canonical_repo);
    let _guard = repo_lock.lock().unwrap_or_else(|e| e.into_inner());

    let mut delays = RETRY_DELAYS_MS.iter().copied();
    loop {
        match super::git_out(
            canonical_repo,
            "worktree add",
            &["worktree", "add", "--detach", "--quiet", dos_wt, base_head],
        ) {
            Ok(_) => return Ok(()),
            Err(err) if is_transient_worktree_add_error(&err, dos_wt) => {
                if let Some(ms) = delays.next() {
                    thread::sleep(Duration::from_millis(ms));
                } else {
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        }
    }
}

pub(crate) fn git_worktree_move_with_retry(
    canonical_repo: &Path,
    old_dos_wt: &str,
    new_dos_wt: &str,
) -> Result<(), PoolError> {
    let repo_lock = repo_worktree_lock(canonical_repo);
    let _guard = repo_lock.lock().unwrap_or_else(|e| e.into_inner());

    let mut delays = RETRY_DELAYS_MS.iter().copied();
    loop {
        match super::git_out(
            canonical_repo,
            "worktree move",
            &["worktree", "move", old_dos_wt, new_dos_wt],
        ) {
            Ok(_) => return Ok(()),
            Err(err) if is_transient_worktree_add_error(&err, new_dos_wt) => {
                if let Some(ms) = delays.next() {
                    thread::sleep(Duration::from_millis(ms));
                } else {
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        }
    }
}
