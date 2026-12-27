//! Ownership-stamped Git worktree creation, porcelain inspection, RAII cleanup guards,
//! and verified non-destructive secondary worktree removal helpers.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use axon_swarm::git_support;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    GitOpError, capture_workspace_identity, list_dirty_and_ignored_paths, normalize_fs_path,
};

const WORKTREE_OWNER_STAMP: &str = "axon-worktree-owner.json";

/// Durable ownership metadata tying a task attempt to the exact Git worktree instance it created.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeInstanceRecord {
    pub instance_id: String,
    pub run_id: String,
    pub task_id: String,
    pub attempt_id: String,
    pub repo_common_dir: PathBuf,
    pub worktree_root: PathBuf,
    pub worktree_git_dir: PathBuf,
    pub branch_ref: String,
    pub baseline_commit: String,
    pub owner_pid: u32,
    pub created_at_ms: u64,
}

/// Outcome of an ownership-verified worktree cleanup attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeCleanupStatus {
    Cleaned,
    AlreadyCleaned,
    AlreadyAbsent,
    Preserved,
}

/// Persistent audit record describing the result of inspecting/cleaning one worktree instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeCleanupRecord {
    pub status: WorktreeCleanupStatus,
    pub instance_id: String,
    pub path: String,
    pub branch_ref: String,
    pub cleaned_at_ms: u64,
    pub reason: String,
    #[serde(default)]
    pub dirty_paths: Vec<String>,
}

/// Parsed stanza from `git worktree list --porcelain`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreePorcelainEntry {
    pub path: PathBuf,
    pub head: Option<String>,
    pub branch_ref: Option<String>,
    pub detached: bool,
    pub locked: bool,
    pub prunable: bool,
}

/// RAII guard that removes and prunes an isolated secondary Git worktree on drop unless disarmed.
#[derive(Debug)]
pub struct WorktreeGuard<'a> {
    repo_dir: &'a Path,
    wt_dir: PathBuf,
    owned: Option<WorktreeInstanceRecord>,
    armed: bool,
}

impl<'a> WorktreeGuard<'a> {
    pub fn new(repo_dir: &'a Path, wt_dir: PathBuf) -> Self {
        Self {
            repo_dir,
            wt_dir,
            owned: None,
            armed: true,
        }
    }

    pub fn new_owned(repo_dir: &'a Path, record: WorktreeInstanceRecord) -> Self {
        let wt_dir = record.worktree_root.clone();
        Self {
            repo_dir,
            wt_dir,
            owned: Some(record),
            armed: true,
        }
    }

    pub fn path(&self) -> &Path {
        &self.wt_dir
    }

    pub fn record(&self) -> Option<&WorktreeInstanceRecord> {
        self.owned.as_ref()
    }

    pub fn cleanup(mut self) -> Option<WorktreeCleanupRecord> {
        self.remove_now()
    }

    fn remove_now(&mut self) -> Option<WorktreeCleanupRecord> {
        if !self.armed {
            return None;
        }
        self.armed = false;
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        if let Some(ref record) = self.owned {
            Some(safe_remove_owned_worktree(
                self.repo_dir,
                record,
                true,
                now_ms,
            ))
        } else {
            remove_worktree(self.repo_dir, &self.wt_dir);
            prune_worktrees(self.repo_dir);
            None
        }
    }
}

impl Drop for WorktreeGuard<'_> {
    fn drop(&mut self) {
        let _ = self.remove_now();
    }
}

/// Create an isolated Git worktree on a new branch rooted at `base_commit`.
pub fn create_worktree(
    repo_dir: &Path,
    wt_dir: &Path,
    branch: &str,
    base_commit: &str,
) -> Result<(), GitOpError> {
    git_support::create_worktree(repo_dir, wt_dir, branch, base_commit).map_err(Into::into)
}

/// Create an isolated Git worktree and stamp its private Git admin directory with an ownership
/// record so future cleanup/recovery can prove exact instance ownership without polluting `git status`.
#[allow(clippy::too_many_arguments)]
pub fn create_owned_worktree(
    repo_dir: &Path,
    wt_dir: &Path,
    branch: &str,
    base_commit: &str,
    run_id: &str,
    task_id: &str,
    attempt_id: &str,
    created_at_ms: u64,
) -> Result<WorktreeInstanceRecord, GitOpError> {
    create_worktree(repo_dir, wt_dir, branch, base_commit)?;
    let ws = capture_workspace_identity(wt_dir)?;
    let branch_ref = if branch.starts_with("refs/heads/") {
        branch.to_string()
    } else {
        format!("refs/heads/{branch}")
    };
    let record = WorktreeInstanceRecord {
        instance_id: format!("wt_{}", Uuid::new_v4().simple()),
        run_id: run_id.to_string(),
        task_id: task_id.to_string(),
        attempt_id: attempt_id.to_string(),
        repo_common_dir: ws.repo_common_dir,
        worktree_root: ws.worktree_root,
        worktree_git_dir: ws.git_dir.clone(),
        branch_ref,
        baseline_commit: base_commit.to_string(),
        owner_pid: std::process::id(),
        created_at_ms,
    };
    let stamp_path = ws.git_dir.join(WORKTREE_OWNER_STAMP);
    let json = serde_json::to_string_pretty(&record).map_err(|e| GitOpError::GitFailed {
        args: "serialize worktree owner stamp".into(),
        stderr: e.to_string(),
    })?;
    fs::write(&stamp_path, json)?;
    Ok(record)
}

/// Parse `git worktree list --porcelain` into full per-worktree stanzas.
pub fn parse_worktree_porcelain(raw: &str) -> Vec<WorktreePorcelainEntry> {
    let mut entries = Vec::new();
    let mut current: Option<WorktreePorcelainEntry> = None;
    for line in raw.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            if let Some(e) = current.take() {
                entries.push(e);
            }
            continue;
        }
        if let Some(path) = line.strip_prefix("worktree ") {
            if let Some(e) = current.take() {
                entries.push(e);
            }
            current = Some(WorktreePorcelainEntry {
                path: PathBuf::from(path.trim()),
                head: None,
                branch_ref: None,
                detached: false,
                locked: false,
                prunable: false,
            });
        } else if let Some(entry) = current.as_mut() {
            if let Some(head) = line.strip_prefix("HEAD ") {
                entry.head = Some(head.trim().to_string());
            } else if let Some(br) = line.strip_prefix("branch ") {
                entry.branch_ref = Some(br.trim().to_string());
            } else if line == "detached" {
                entry.detached = true;
            } else if line == "locked" || line.starts_with("locked ") {
                entry.locked = true;
            } else if line == "prunable" || line.starts_with("prunable ") {
                entry.prunable = true;
            }
        }
    }
    if let Some(e) = current.take() {
        entries.push(e);
    }
    entries
}

/// Return true if OS process `pid` appears to be running.
#[cfg(windows)]
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let Ok(out) = axon_store::worktree_git::hide_console_window(Command::new("tasklist").args([
        "/FI",
        &format!("PID eq {pid}"),
        "/NH",
        "/FO",
        "CSV",
    ]))
    .output() else {
        return false;
    };
    let needle = format!("\"{pid}\"");
    String::from_utf8_lossy(&out.stdout).contains(&needle)
}

#[cfg(unix)]
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn worktree_cleanup_audit_path(repo_common_dir: &Path, instance_id: &str) -> PathBuf {
    repo_common_dir
        .join("axon-recovery")
        .join("worktree-cleanups")
        .join(format!("{instance_id}.json"))
}

/// Load a durable cleanup audit record for `instance_id`, if previously persisted.
pub fn load_persisted_worktree_cleanup(
    repo_common_dir: &Path,
    instance_id: &str,
) -> Option<WorktreeCleanupRecord> {
    let path = worktree_cleanup_audit_path(repo_common_dir, instance_id);
    let raw = fs::read_to_string(path).ok()?;
    serde_json::from_str(&raw).ok()
}

fn persist_worktree_cleanup(repo_common_dir: &Path, rec: &WorktreeCleanupRecord) {
    let path = worktree_cleanup_audit_path(repo_common_dir, &rec.instance_id);
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_string_pretty(rec) {
        let _ = fs::write(path, json);
    }
}

struct CleanupCtx<'a> {
    record: &'a WorktreeInstanceRecord,
    now_ms: u64,
}

impl CleanupCtx<'_> {
    fn make(
        &self,
        status: WorktreeCleanupStatus,
        reason: impl Into<String>,
        dirty_paths: Vec<String>,
    ) -> WorktreeCleanupRecord {
        WorktreeCleanupRecord {
            status,
            instance_id: self.record.instance_id.clone(),
            path: self.record.worktree_root.display().to_string(),
            branch_ref: self.record.branch_ref.clone(),
            cleaned_at_ms: self.now_ms,
            reason: reason.into(),
            dirty_paths,
        }
    }

    fn preserve(&self, reason: impl Into<String>) -> WorktreeCleanupRecord {
        self.make(WorktreeCleanupStatus::Preserved, reason, Vec::new())
    }
}

fn check_previous_cleanup(ctx: &CleanupCtx<'_>) -> Option<WorktreeCleanupRecord> {
    let record = ctx.record;
    let prev = load_persisted_worktree_cleanup(&record.repo_common_dir, &record.instance_id)?;
    if !matches!(
        prev.status,
        WorktreeCleanupStatus::Cleaned
            | WorktreeCleanupStatus::AlreadyCleaned
            | WorktreeCleanupStatus::AlreadyAbsent
    ) {
        return None;
    }
    if record.worktree_root.exists() {
        return Some(ctx.preserve(format!(
            "worktree instance {} was already cleaned at {}; current directory at path is not owned by this task",
            record.instance_id, prev.cleaned_at_ms
        )));
    }
    Some(ctx.make(
        WorktreeCleanupStatus::AlreadyCleaned,
        format!(
            "worktree instance {} was already cleaned at {}",
            record.instance_id, prev.cleaned_at_ms
        ),
        Vec::new(),
    ))
}

fn find_registered_secondary_worktree(
    repo_dir: &Path,
    ctx: &CleanupCtx<'_>,
    wt_norm: &str,
) -> Result<WorktreePorcelainEntry, Box<WorktreeCleanupRecord>> {
    let list_out = match axon_store::worktree_git::hide_console_window(
        Command::new("git")
            .args(["--no-optional-locks", "worktree", "list", "--porcelain"])
            .current_dir(repo_dir),
    )
    .output()
    {
        Ok(out) if out.status.success() => String::from_utf8_lossy(&out.stdout).to_string(),
        Ok(out) => {
            return Err(Box::new(ctx.preserve(format!(
                "failed to list git worktrees: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ))));
        }
        Err(e) => {
            return Err(Box::new(
                ctx.preserve(format!("failed to invoke git worktree list: {e}")),
            ));
        }
    };

    let entries = parse_worktree_porcelain(&list_out);
    if let Some(entry) = entries
        .into_iter()
        .enumerate()
        .find(|(idx, e)| *idx > 0 && normalize_fs_path(&e.path) == wt_norm)
        .map(|(_, e)| e)
    {
        return Ok(entry);
    }

    if !ctx.record.worktree_root.exists() {
        prune_worktrees(repo_dir);
        let rec = ctx.make(
            WorktreeCleanupStatus::AlreadyAbsent,
            "owned worktree path is no longer registered or present",
            Vec::new(),
        );
        persist_worktree_cleanup(&ctx.record.repo_common_dir, &rec);
        return Err(Box::new(rec));
    }
    Err(Box::new(ctx.preserve(
        "path exists on disk but is not a registered secondary worktree",
    )))
}

fn verify_worktree_entry_and_identity(
    ctx: &CleanupCtx<'_>,
    entry: &WorktreePorcelainEntry,
    wt_norm: &str,
) -> Result<PathBuf, Box<WorktreeCleanupRecord>> {
    let record = ctx.record;
    if entry.locked || record.worktree_git_dir.join("locked").exists() {
        return Err(Box::new(
            ctx.preserve("worktree is locked; refusing removal"),
        ));
    }
    if entry.detached || entry.branch_ref.as_deref() != Some(record.branch_ref.as_str()) {
        return Err(Box::new(ctx.preserve(format!(
            "worktree branch mismatch: expected `{}`, observed `{:?}` (detached={})",
            record.branch_ref, entry.branch_ref, entry.detached
        ))));
    }

    let live_ws = capture_workspace_identity(&record.worktree_root).map_err(|e| {
        Box::new(ctx.preserve(format!("failed to inspect live worktree identity: {e}")))
    })?;
    if normalize_fs_path(&live_ws.repo_common_dir) != normalize_fs_path(&record.repo_common_dir)
        || normalize_fs_path(&live_ws.worktree_root) != wt_norm
        || normalize_fs_path(&live_ws.git_dir) != normalize_fs_path(&record.worktree_git_dir)
    {
        return Err(Box::new(ctx.preserve(format!(
            "worktree admin git-dir or repo identity mismatch: expected={}, observed={}",
            record.worktree_git_dir.display(),
            live_ws.git_dir.display()
        ))));
    }
    Ok(live_ws.git_dir)
}

fn verify_worktree_owner_stamp(
    ctx: &CleanupCtx<'_>,
    live_git_dir: &Path,
    wt_norm: &str,
) -> Result<(), Box<WorktreeCleanupRecord>> {
    let record = ctx.record;
    let stamp_path = live_git_dir.join(WORKTREE_OWNER_STAMP);
    let stamp_raw = fs::read_to_string(&stamp_path).map_err(|e| {
        Box::new(ctx.preserve(format!(
            "worktree ownership stamp missing or unreadable ({}): {e}",
            stamp_path.display()
        )))
    })?;
    let stamp: WorktreeInstanceRecord = serde_json::from_str(&stamp_raw)
        .map_err(|e| Box::new(ctx.preserve(format!("corrupt worktree ownership stamp: {e}"))))?;
    let stamp_matches = stamp.instance_id == record.instance_id
        && stamp.run_id == record.run_id
        && stamp.task_id == record.task_id
        && stamp.attempt_id == record.attempt_id
        && stamp.branch_ref == record.branch_ref
        && normalize_fs_path(&stamp.worktree_root) == wt_norm
        && normalize_fs_path(&stamp.repo_common_dir) == normalize_fs_path(&record.repo_common_dir);
    if !stamp_matches {
        return Err(Box::new(ctx.preserve(format!(
            "worktree ownership stamp mismatch: expected instance `{}`, found `{}`",
            record.instance_id, stamp.instance_id
        ))));
    }
    Ok(())
}

fn execute_worktree_removal(
    repo_dir: &Path,
    ctx: &CleanupCtx<'_>,
    use_force: bool,
) -> WorktreeCleanupRecord {
    let wt_path = &ctx.record.worktree_root;
    let wt_str = wt_path.to_string_lossy();
    let mut args = vec!["worktree", "remove"];
    if use_force {
        args.push("--force");
    }
    args.push(wt_str.as_ref());
    let rm_out = match axon_store::worktree_git::hide_console_window(
        Command::new("git").args(&args).current_dir(repo_dir),
    )
    .output()
    {
        Ok(o) => o,
        Err(e) => return ctx.preserve(format!("failed to invoke git worktree remove: {e}")),
    };
    if !rm_out.status.success() {
        return ctx.preserve(format!(
            "git worktree remove refused: {}",
            String::from_utf8_lossy(&rm_out.stderr).trim()
        ));
    }
    if wt_path.exists() {
        return ctx.preserve("worktree directory still exists after git worktree remove");
    }
    prune_worktrees(repo_dir);
    let reason = if use_force {
        "owner process cleaned verified self-owned worktree"
    } else {
        "removed verified clean owned worktree without --force"
    };
    let rec = ctx.make(WorktreeCleanupStatus::Cleaned, reason, Vec::new());
    persist_worktree_cleanup(&ctx.record.repo_common_dir, &rec);
    rec
}

/// Verify exact instance ownership, branch, lock state, live owner occupancy, and cleanliness
/// before removing a secondary Git worktree. Never removes the main worktree or an unverified
/// directory occupying a reused path.
pub fn safe_remove_owned_worktree(
    repo_dir: &Path,
    record: &WorktreeInstanceRecord,
    allow_current_process_dirty: bool,
    now_ms: u64,
) -> WorktreeCleanupRecord {
    let ctx = CleanupCtx { record, now_ms };
    if let Some(prev) = check_previous_cleanup(&ctx) {
        return prev;
    }

    let wt_path = &record.worktree_root;
    let wt_norm = normalize_fs_path(wt_path);
    if wt_norm == normalize_fs_path(repo_dir) {
        return ctx.preserve("refusing to remove main repository worktree");
    }

    let entry = match find_registered_secondary_worktree(repo_dir, &ctx, &wt_norm) {
        Ok(entry) => entry,
        Err(rec) => return *rec,
    };
    let live_git_dir = match verify_worktree_entry_and_identity(&ctx, &entry, &wt_norm) {
        Ok(dir) => dir,
        Err(rec) => return *rec,
    };
    if let Err(rec) = verify_worktree_owner_stamp(&ctx, &live_git_dir, &wt_norm) {
        return *rec;
    }

    let is_self_owner = allow_current_process_dirty && record.owner_pid == std::process::id();
    if !is_self_owner && record.owner_pid != std::process::id() && is_pid_alive(record.owner_pid) {
        return ctx.preserve(format!(
            "worktree owner process {} is still alive; refusing external removal",
            record.owner_pid
        ));
    }

    let dirty_paths = match list_dirty_and_ignored_paths(wt_path) {
        Ok(paths) => paths,
        Err(e) => return ctx.preserve(format!("failed to verify worktree cleanliness: {e}")),
    };
    if !dirty_paths.is_empty() && !is_self_owner {
        return ctx.make(
            WorktreeCleanupStatus::Preserved,
            "worktree contains uncommitted, untracked, or ignored changes; refusing removal",
            dirty_paths,
        );
    }

    execute_worktree_removal(repo_dir, &ctx, is_self_owner && !dirty_paths.is_empty())
}

/// Best-effort cleanup of a temporary Git worktree.
pub fn remove_worktree(repo_dir: &Path, wt_dir: &Path) {
    let wt = wt_dir.to_string_lossy();
    let _ = axon_store::worktree_git::hide_console_window(
        Command::new("git")
            .args(["worktree", "remove", "--force", wt.as_ref()])
            .current_dir(repo_dir),
    )
    .output();
}

/// Best-effort pruning of stale Git worktree metadata entries.
pub fn prune_worktrees(repo_dir: &Path) {
    let _ = axon_store::worktree_git::hide_console_window(
        Command::new("git")
            .args(["worktree", "prune"])
            .current_dir(repo_dir),
    )
    .output();
}
