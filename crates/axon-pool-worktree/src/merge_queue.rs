//! Repository-level serial Merge Queue, private Merge Worktree squash + verification,
//! optional `IntegrationFix` hook, atomic `git merge --ff-only` landing, and safe
//! `git revert --no-edit` undo (never performs hard resets).

#[path = "merge_queue_batch.rs"]
mod batch;

pub use batch::{
    BatchLandingItemReport, BatchLandingReport, MergeQueueMetricsSnapshot, land_staging_batch,
    land_staging_batch_with_report,
};

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axon_security::l0_command::check_shell_command;
use axon_store::worktree_git::{
    check_no_dirty_overlap, git_bytes, git_text, has_in_progress_git_op, normalize_fs_path,
};
use serde::{Deserialize, Serialize};

use crate::staging::{
    ARCHIVE_REF_PREFIX, archive_staging_ref, create_temp_detached_worktree, delete_ref,
    is_symlink_or_reparse, mission_branch_name, ref_exists, staging_ref_name, undo_branch_name,
    update_ref,
};
use axon_pool_transport::PoolError;

const MAX_VERIFY_STREAM_BYTES: usize = 64 * 1024;
const MAX_VERIFY_OUTPUT_BYTES: usize = 16 * 1024;
const DAEMON_NAME_CFG: &str = "user.name=axon-daemon";
const DAEMON_EMAIL_CFG: &str = "user.email=axon-daemon@local.invalid";
const HEALTH_SCRIPT_REL: &str = "scripts/check_code_health.py";
const MODULE_MANIFEST_REL: &str = "scripts/module_manifest.json";
const REPO_MAP_REL: &str = "docs/REPO_MAP.md";
const SYNC_MAP_TIMEOUT_MS: u64 = 30_000;

/// Per-repository mutex registry serializing merge-queue and undo operations per repo root.
#[derive(Debug, Default)]
pub struct RepoMergeQueueRegistry {
    locks: Mutex<BTreeMap<String, Arc<Mutex<()>>>>,
    telemetry: Mutex<BTreeMap<String, Arc<Mutex<batch::RepoQueueTelemetry>>>>,
}

impl RepoMergeQueueRegistry {
    /// Create an empty merge-queue lock registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the per-repository mutex keyed by `normalize_fs_path(repo_root)`.
    pub fn repo_lock(&self, repo_root: &Path) -> Arc<Mutex<()>> {
        let key = normalize_fs_path(repo_root);
        let mut guard = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(guard.entry(key).or_insert_with(|| Arc::new(Mutex::new(()))))
    }

    fn telemetry_handle(&self, repo_root: &Path) -> Arc<Mutex<batch::RepoQueueTelemetry>> {
        let key = normalize_fs_path(repo_root);
        let mut guard = self.telemetry.lock().unwrap_or_else(|e| e.into_inner());
        let entry = guard
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(Default::default())));
        Arc::clone(entry)
    }

    /// Return a point-in-time merge-queue metrics snapshot for `repo_root`.
    pub fn metrics_snapshot(&self, repo_root: &Path) -> MergeQueueMetricsSnapshot {
        let key = normalize_fs_path(repo_root);
        let handle = self
            .telemetry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned();
        handle.map_or_else(MergeQueueMetricsSnapshot::default, |h| {
            h.lock().unwrap_or_else(|e| e.into_inner()).snapshot()
        })
    }

    /// Return point-in-time merge-queue metrics snapshots for all tracked repositories.
    pub fn all_metrics(&self) -> BTreeMap<String, MergeQueueMetricsSnapshot> {
        let handles: Vec<_> = {
            let guard = self.telemetry.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };
        handles
            .into_iter()
            .map(|(k, h)| (k, h.lock().unwrap_or_else(|e| e.into_inner()).snapshot()))
            .collect()
    }
}

/// Input parameters for landing a mission's staging ref onto the repository's current branch.
#[derive(Debug, Clone)]
pub struct MergeLandingRequest {
    pub mission_id: String,
    pub repo_root: PathBuf,
    pub worktree_base_dir: PathBuf,
    pub base_head: String,
    pub commit_message: String,
    pub protected_branches: Vec<String>,
    pub verify_command: Option<String>,
    pub verify_timeout_ms: u64,
    pub cargo_target_dir: Option<PathBuf>,
    pub now_ms: u64,
    pub skip_sync_map: bool,
}

/// Outcome of [`land_staging_mission`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MergeLandingOutcome {
    Merged {
        commit_sha: String,
        changed_files: Vec<String>,
        integration_fix_used: bool,
        branch: String,
    },
    LandedOnBranch {
        branch: String,
        commit_sha: String,
        reason: String,
        detail: String,
        changed_files: Vec<String>,
    },
}

/// Target to safely undo via [`safe_undo_mission`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UndoTarget {
    MergedCommit { commit_sha: String },
    LandedBranch { branch: String },
}

/// Outcome of [`safe_undo_mission`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UndoOutcome {
    RevertedOnMain {
        revert_commit_sha: String,
        target_commit_sha: String,
    },
    BranchDeleted {
        branch: String,
        archived_ref: Option<String>,
    },
    UndoBranchCreated {
        branch: String,
        conflict_files: Vec<String>,
        reason: String,
    },
}

/// Return default protected branch names (empty so local dev and tests can fast-forward `main`).
pub fn default_protected_branches() -> Vec<String> {
    Vec::new()
}

/// Optional one-shot hook invoked in the private merge worktree when `HEAD` advanced beyond
/// `base_head` and `postMergeVerify` failed.
pub type IntegrationFixHook<'a> = &'a mut dyn FnMut(&Path, &str) -> Result<bool, PoolError>;

/// Land a mission's staging ref serially via a private detached merge worktree, optional
/// `postMergeVerify` + one-shot `IntegrationFix` hook, and atomic `git merge --ff-only`.
pub fn land_staging_mission(
    registry: &RepoMergeQueueRegistry,
    req: &MergeLandingRequest,
    integration_fix: Option<IntegrationFixHook<'_>>,
) -> Result<MergeLandingOutcome, PoolError> {
    let telemetry = registry.telemetry_handle(&req.repo_root);
    let _occupancy = batch::QueueOccupancyGuard::enter(&telemetry);
    let wait_start = Instant::now();
    let repo_mutex = registry.repo_lock(&req.repo_root);
    let _guard = repo_mutex.lock().unwrap_or_else(|e| e.into_inner());
    let queue_wait_ms = wait_start.elapsed().as_millis() as u64;
    let exec_start = Instant::now();
    let outcome = land_staging_mission_locked(req, integration_fix)?;
    let exec_ms = exec_start.elapsed().as_millis() as u64;
    telemetry
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record_landing(queue_wait_ms, exec_ms, &outcome);
    Ok(outcome)
}

pub(super) fn land_staging_mission_locked(
    req: &MergeLandingRequest,
    integration_fix: Option<IntegrationFixHook<'_>>,
) -> Result<MergeLandingOutcome, PoolError> {
    let staging_ref = staging_ref_name(&req.mission_id)?;
    let staging_sha = ref_exists(&req.repo_root, &staging_ref)?.ok_or_else(|| {
        PoolError::Worktree(format!("staging ref `{staging_ref}` does not exist"))
    })?;
    if staging_sha == req.base_head {
        return Err(PoolError::Worktree(
            "staging ref has no commits beyond base_head".into(),
        ));
    }

    let current_head = resolve_head_commit(&req.repo_root)?;
    let current_branch = resolve_current_branch(&req.repo_root);
    let changed_files = parse_nul_paths(&git_bytes(
        &req.repo_root,
        &["diff", "--name-only", "-z", &req.base_head, &staging_sha],
    )?);

    let merge_wt = create_temp_detached_worktree(
        &req.repo_root,
        &req.worktree_base_dir,
        "mrg",
        &current_head,
    )?;
    let (mut prepared_sha, mut prepared_changed) = match prepare_squash_commit(
        merge_wt.path(),
        &staging_sha,
        &req.commit_message,
        &changed_files,
    )? {
        Ok(prepared) => prepared,
        Err(detail) => {
            return land_on_mission_branch(
                req,
                &staging_sha,
                "merge_conflict",
                detail,
                changed_files,
            );
        }
    };

    let integration_fix_used = match run_post_merge_verify(
        merge_wt.path(),
        req,
        &current_head,
        &mut prepared_sha,
        &mut prepared_changed,
        integration_fix,
    )? {
        Ok(used) => used,
        Err(detail) => {
            return land_on_mission_branch(
                req,
                &prepared_sha,
                "post_merge_verify_failed",
                detail,
                prepared_changed,
            );
        }
    };

    if !req.skip_sync_map {
        sync_repo_map_if_applicable(merge_wt.path(), &mut prepared_sha, &mut prepared_changed);
    }

    if let Some((reason, detail)) = check_main_landing_guards(
        &req.repo_root,
        current_branch.as_deref(),
        &req.protected_branches,
        &current_head,
        &prepared_changed,
    )? {
        return land_on_mission_branch(req, &prepared_sha, reason, detail, prepared_changed);
    }

    let branch = current_branch.unwrap_or_default();
    if let Err(err) = git_bytes(&req.repo_root, &["merge", "--ff-only", &prepared_sha]) {
        return land_on_mission_branch(
            req,
            &prepared_sha,
            "ff_only_failed",
            err.to_string(),
            prepared_changed,
        );
    }

    let _ = archive_staging_ref(&req.repo_root, &req.mission_id, req.now_ms)?;
    Ok(MergeLandingOutcome::Merged {
        commit_sha: prepared_sha,
        changed_files: prepared_changed,
        integration_fix_used,
        branch,
    })
}

/// Safely undo a landed mission without ever rewriting history or performing a hard reset.
#[allow(clippy::too_many_arguments)]
pub fn safe_undo_mission(
    registry: &RepoMergeQueueRegistry,
    repo_root: &Path,
    worktree_base_dir: &Path,
    mission_id: &str,
    target: &UndoTarget,
    verify_command: Option<&str>,
    verify_timeout_ms: u64,
    cargo_target_dir: Option<&Path>,
    now_ms: u64,
) -> Result<UndoOutcome, PoolError> {
    let repo_mutex = registry.repo_lock(repo_root);
    let _guard = repo_mutex.lock().unwrap_or_else(|e| e.into_inner());

    match target {
        UndoTarget::LandedBranch { branch } => {
            let full_ref = full_branch_ref(branch);
            let archived_ref = if let Some(sha) = ref_exists(repo_root, &full_ref)? {
                let archive = format!(
                    "{}/undo-{mission_id}-{now_ms}",
                    ARCHIVE_REF_PREFIX.trim_end_matches('/')
                );
                update_ref(repo_root, &archive, &sha)?;
                delete_ref(repo_root, &full_ref)?;
                Some(archive)
            } else {
                None
            };
            Ok(UndoOutcome::BranchDeleted {
                branch: branch.clone(),
                archived_ref,
            })
        }
        UndoTarget::MergedCommit { commit_sha } => undo_merged_commit(
            repo_root,
            worktree_base_dir,
            mission_id,
            commit_sha,
            verify_command,
            verify_timeout_ms,
            cargo_target_dir,
        ),
    }
}

pub(super) fn prepare_squash_commit(
    merge_wt_path: &Path,
    staging_sha: &str,
    commit_message: &str,
    fallback_changed: &[String],
) -> Result<Result<(String, Vec<String>), String>, PoolError> {
    if let Err(err) = git_bytes(
        merge_wt_path,
        &["merge", "--squash", "--no-commit", staging_sha],
    ) {
        return Ok(Err(err.to_string()));
    }
    let staged = parse_nul_paths(&git_bytes(
        merge_wt_path,
        &["diff", "--cached", "--name-only", "-z"],
    )?);
    let prepared_changed = if staged.is_empty() {
        fallback_changed.to_vec()
    } else {
        staged
    };
    git_bytes(
        merge_wt_path,
        &[
            "-c",
            DAEMON_NAME_CFG,
            "-c",
            DAEMON_EMAIL_CFG,
            "commit",
            "-m",
            commit_message,
            "--no-verify",
        ],
    )?;
    Ok(Ok((resolve_head_commit(merge_wt_path)?, prepared_changed)))
}

fn run_post_merge_verify(
    merge_wt_path: &Path,
    req: &MergeLandingRequest,
    current_head: &str,
    prepared_sha: &mut String,
    prepared_changed: &mut Vec<String>,
    integration_fix: Option<IntegrationFixHook<'_>>,
) -> Result<Result<bool, String>, PoolError> {
    let Some(vcmd) = req.verify_command.as_deref() else {
        return Ok(Ok(false));
    };
    let (ok, output) = run_verify_in_dir(
        merge_wt_path,
        vcmd,
        req.verify_timeout_ms,
        req.cargo_target_dir.as_deref(),
    )?;
    if ok {
        return Ok(Ok(false));
    }
    if current_head == req.base_head {
        return Ok(Err(output));
    }
    let Some(hook) = integration_fix else {
        return Ok(Err(output));
    };
    if !hook(merge_wt_path, &output)? {
        return Ok(Err(output));
    }
    validate_integration_fix_changes(&req.repo_root, merge_wt_path)?;
    git_bytes(merge_wt_path, &["add", "-A"])?;
    git_bytes(
        merge_wt_path,
        &[
            "-c",
            DAEMON_NAME_CFG,
            "-c",
            DAEMON_EMAIL_CFG,
            "commit",
            "--amend",
            "--no-edit",
            "--no-verify",
        ],
    )?;
    *prepared_sha = resolve_head_commit(merge_wt_path)?;
    let amended_files = parse_nul_paths(&git_bytes(
        merge_wt_path,
        &["diff", "--name-only", "-z", current_head, prepared_sha],
    )?);
    if !amended_files.is_empty() {
        *prepared_changed = amended_files;
    }
    let (retry_ok, retry_out) = run_verify_in_dir(
        merge_wt_path,
        vcmd,
        req.verify_timeout_ms,
        req.cargo_target_dir.as_deref(),
    )?;
    Ok(if retry_ok { Ok(true) } else { Err(retry_out) })
}

fn validate_integration_fix_changes(
    repo_root: &Path,
    merge_wt_path: &Path,
) -> Result<(), PoolError> {
    let raw_status = git_bytes(
        merge_wt_path,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--no-renames",
            "--untracked-files=all",
        ],
    )?;
    let mut seen = BTreeSet::new();
    let mut writes: Vec<(String, Vec<u8>)> = Vec::new();
    let mut deletes: Vec<String> = Vec::new();
    for entry in raw_status.split(|&b| b == 0).filter(|e| !e.is_empty()) {
        if entry.len() < 4 || entry[2] != b' ' {
            continue;
        }
        let status_code = &entry[..2];
        let mut rel = String::from_utf8_lossy(&entry[3..]).replace('\\', "/");
        while let Some(rest) = rel.strip_prefix("./") {
            rel = rest.to_string();
        }
        if rel.is_empty() || !seen.insert(rel.clone()) {
            continue;
        }
        let full_path = merge_wt_path.join(&rel);
        match fs::symlink_metadata(&full_path) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) || !meta.is_file() {
                    continue;
                }
                writes.push((rel, fs::read(&full_path)?));
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if status_code[0] == b'D' || status_code[1] == b'D' {
                    deletes.push(rel);
                }
            }
            Err(err) => return Err(err.into()),
        }
    }
    crate::file_budget::validate_candidate_writes(repo_root, &writes)?;
    if crate::file_budget::is_controlled_evolution_mode() && !deletes.is_empty() {
        crate::file_budget::validate_referee_protection(&deletes)?;
    }
    Ok(())
}

pub(super) fn check_main_landing_guards(
    repo_root: &Path,
    current_branch: Option<&str>,
    protected_branches: &[String],
    expected_head: &str,
    changed_files: &[String],
) -> Result<Option<(&'static str, String)>, PoolError> {
    let Some(branch) = current_branch else {
        return Ok(Some((
            "detached_head",
            "repository HEAD is detached".into(),
        )));
    };
    if protected_branches.iter().any(|b| b == branch) {
        return Ok(Some((
            "protected_branch",
            format!("branch `{branch}` is protected"),
        )));
    }
    if let Some(op) = has_in_progress_git_op(repo_root)? {
        return Ok(Some((
            "git_op_in_progress",
            format!("in-progress git operation: {op}"),
        )));
    }
    if resolve_head_commit(repo_root)? != expected_head {
        return Ok(Some((
            "head_moved",
            "HEAD moved before fast-forward merge".into(),
        )));
    }
    let overlap = check_no_dirty_overlap(repo_root, changed_files)?;
    if !overlap.is_empty() {
        return Ok(Some((
            "dirty_main_overlap",
            format!("dirty working tree overlaps: {}", overlap.join(", ")),
        )));
    }
    Ok(None)
}

pub(super) fn land_on_mission_branch(
    req: &MergeLandingRequest,
    commit_sha: &str,
    reason: &str,
    detail: String,
    changed_files: Vec<String>,
) -> Result<MergeLandingOutcome, PoolError> {
    let branch = mission_branch_name(&req.mission_id)?;
    update_ref(&req.repo_root, &full_branch_ref(&branch), commit_sha)?;
    let _ = archive_staging_ref(&req.repo_root, &req.mission_id, req.now_ms)?;
    Ok(MergeLandingOutcome::LandedOnBranch {
        branch,
        commit_sha: commit_sha.to_string(),
        reason: reason.to_string(),
        detail,
        changed_files,
    })
}

fn undo_merged_commit(
    repo_root: &Path,
    worktree_base_dir: &Path,
    mission_id: &str,
    commit_sha: &str,
    verify_command: Option<&str>,
    verify_timeout_ms: u64,
    cargo_target_dir: Option<&Path>,
) -> Result<UndoOutcome, PoolError> {
    let current_head = resolve_head_commit(repo_root)?;
    let current_branch = resolve_current_branch(repo_root);
    let undo_wt =
        create_temp_detached_worktree(repo_root, worktree_base_dir, "undo", &current_head)?;

    let revert_args = [
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        DAEMON_NAME_CFG,
        "-c",
        DAEMON_EMAIL_CFG,
        "revert",
        "--no-edit",
        commit_sha,
    ];
    if git_bytes(undo_wt.path(), &revert_args).is_err() {
        let conflict_files = parse_nul_paths(
            &git_bytes(
                undo_wt.path(),
                &["diff", "--name-only", "--diff-filter=U", "-z"],
            )
            .unwrap_or_default(),
        );
        let _ = git_bytes(undo_wt.path(), &["revert", "--abort"]);
        return create_undo_branch(
            repo_root,
            mission_id,
            &current_head,
            conflict_files,
            "revert_conflict",
        );
    }

    let revert_sha = resolve_head_commit(undo_wt.path())?;
    let reverted_files = parse_nul_paths(&git_bytes(
        undo_wt.path(),
        &[
            "diff-tree",
            "--no-commit-id",
            "--name-only",
            "-r",
            "-z",
            &revert_sha,
        ],
    )?);

    if let Some(cmd) = verify_command {
        let (ok, _) = run_verify_in_dir(undo_wt.path(), cmd, verify_timeout_ms, cargo_target_dir)?;
        if !ok {
            return create_undo_branch(
                repo_root,
                mission_id,
                &revert_sha,
                Vec::new(),
                "undo_verify_failed",
            );
        }
    }

    if let Some((reason, _)) = check_main_landing_guards(
        repo_root,
        current_branch.as_deref(),
        &[],
        &current_head,
        &reverted_files,
    )? {
        return create_undo_branch(repo_root, mission_id, &revert_sha, Vec::new(), reason);
    }

    if git_bytes(repo_root, &["merge", "--ff-only", &revert_sha]).is_err() {
        return create_undo_branch(
            repo_root,
            mission_id,
            &revert_sha,
            Vec::new(),
            "ff_only_failed",
        );
    }

    Ok(UndoOutcome::RevertedOnMain {
        revert_commit_sha: revert_sha,
        target_commit_sha: commit_sha.to_string(),
    })
}

fn create_undo_branch(
    repo_root: &Path,
    mission_id: &str,
    commit_sha: &str,
    conflict_files: Vec<String>,
    reason: &str,
) -> Result<UndoOutcome, PoolError> {
    let branch = undo_branch_name(mission_id)?;
    update_ref(repo_root, &full_branch_ref(&branch), commit_sha)?;
    Ok(UndoOutcome::UndoBranchCreated {
        branch,
        conflict_files,
        reason: reason.to_string(),
    })
}

fn build_verify_command(dir: &Path, trimmed: &str, cargo_target_dir: Option<&Path>) -> Command {
    #[cfg(windows)]
    let mut command = {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let mut c = Command::new("cmd");
        c.arg("/S")
            .arg("/C")
            .raw_arg(format!("\"{trimmed}\""))
            .creation_flags(CREATE_NO_WINDOW);
        c
    };
    #[cfg(not(windows))]
    let mut command = {
        let mut c = Command::new("sh");
        c.arg("-c").arg(trimmed);
        c
    };

    command
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("AXON_WORKER", "1")
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_COMMON_DIR");
    if let Some(target_dir) = cargo_target_dir {
        command.env("CARGO_TARGET_DIR", target_dir);
    }
    crate::http_writer::verify::maybe_inject_windows_gnu_lld(&mut command, dir, cargo_target_dir);
    command
}

pub(super) fn run_verify_in_dir(
    dir: &Path,
    cmd: &str,
    timeout_ms: u64,
    cargo_target_dir: Option<&Path>,
) -> Result<(bool, String), PoolError> {
    let trimmed = cmd.trim();
    if trimmed.is_empty() {
        return Err(PoolError::InvalidRequest(
            "verify command must not be empty".into(),
        ));
    }
    let decision = check_shell_command(trimmed);
    if !decision.allowed {
        return Err(PoolError::InvalidRequest(format!(
            "verify command blocked by L0 command guard ({:?}): {}",
            decision.rule_id,
            decision.reason.unwrap_or_default()
        )));
    }

    let mut child = build_verify_command(dir, trimmed, cargo_target_dir).spawn()?;
    let out_pipe = child.stdout.take();
    let err_pipe = child.stderr.take();
    let out_handle = thread::spawn(move || {
        out_pipe.map_or_else(Vec::new, |r| drain_bounded(r, MAX_VERIFY_STREAM_BYTES))
    });
    let err_handle = thread::spawn(move || {
        err_pipe.map_or_else(Vec::new, |r| drain_bounded(r, MAX_VERIFY_STREAM_BYTES))
    });

    let deadline = Instant::now() + Duration::from_millis(timeout_ms.max(100));
    let mut timed_out = false;
    let mut exit_code = None;
    loop {
        match child.try_wait()? {
            Some(status) => {
                exit_code = status.code();
                break;
            }
            None if Instant::now() >= deadline => {
                timed_out = true;
                let _ = child.kill();
                let _ = child.wait();
                break;
            }
            None => thread::sleep(Duration::from_millis(20)),
        }
    }

    let stdout = String::from_utf8_lossy(&out_handle.join().unwrap_or_default()).into_owned();
    let stderr = String::from_utf8_lossy(&err_handle.join().unwrap_or_default()).into_owned();
    let mut combined = match (stdout.is_empty(), stderr.is_empty()) {
        (false, false) => format!("{stdout}\n--- stderr ---\n{stderr}"),
        (false, true) => stdout,
        (true, false) => stderr,
        (true, true) => String::new(),
    };
    if timed_out {
        combined.push_str("\n[verify timed out]");
    }
    if combined.len() > MAX_VERIFY_OUTPUT_BYTES {
        let mut end = MAX_VERIFY_OUTPUT_BYTES;
        while end > 0 && !combined.is_char_boundary(end) {
            end -= 1;
        }
        combined.truncate(end);
        combined.push_str("\n...[truncated]");
    }
    Ok((!timed_out && exit_code == Some(0), combined))
}

fn drain_bounded<R: Read>(mut reader: R, cap: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) if out.len() < cap => out.extend_from_slice(&buf[..n.min(cap - out.len())]),
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    out
}

pub(super) fn resolve_head_commit(repo_root: &Path) -> Result<String, PoolError> {
    Ok(git_text(
        repo_root,
        &["rev-parse", "--verify", "HEAD^{commit}"],
    )?)
}

pub(super) fn resolve_current_branch(repo_root: &Path) -> Option<String> {
    git_text(repo_root, &["symbolic-ref", "--short", "-q", "HEAD"])
        .ok()
        .filter(|s| !s.is_empty())
}

pub(super) fn parse_nul_paths(raw: &[u8]) -> Vec<String> {
    raw.split(|&b| b == 0)
        .filter(|tok| !tok.is_empty())
        .map(|tok| String::from_utf8_lossy(tok).replace('\\', "/"))
        .collect()
}

fn full_branch_ref(branch: &str) -> String {
    if branch.starts_with("refs/heads/") {
        branch.to_string()
    } else {
        format!("refs/heads/{branch}")
    }
}

fn sync_repo_map_if_applicable(
    merge_wt: &Path,
    prepared_sha: &mut String,
    prepared_changed: &mut Vec<String>,
) {
    if !prepared_changed.iter().any(|p| p.ends_with(".rs")) {
        return;
    }
    if ![HEALTH_SCRIPT_REL, MODULE_MANIFEST_REL, REPO_MAP_REL]
        .iter()
        .all(|rel| merge_wt.join(rel).is_file())
    {
        return;
    }
    let build = |bin: &str| {
        let mut c = Command::new(bin);
        axon_store::worktree_git::hide_console_window(&mut c);
        c.args(["-I", "-B", "-X", "utf8", HEALTH_SCRIPT_REL, "--sync-map"])
            .current_dir(merge_wt)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .env_remove("GIT_COMMON_DIR");
        c
    };
    let mut child = match build("python").spawn() {
        Ok(child) => child,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => match build("python3").spawn() {
            Ok(child) => child,
            Err(_) => return,
        },
        Err(_) => return,
    };
    let deadline = Instant::now() + Duration::from_millis(SYNC_MAP_TIMEOUT_MS);
    let ok = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status.code() == Some(0),
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return;
            }
            Ok(None) => thread::sleep(Duration::from_millis(20)),
            Err(_) => return,
        }
    };
    if !ok {
        return;
    }
    let Ok(status_text) = git_text(
        merge_wt,
        &[
            "status",
            "--porcelain",
            "--",
            MODULE_MANIFEST_REL,
            REPO_MAP_REL,
        ],
    ) else {
        return;
    };
    if status_text.trim().is_empty() {
        return;
    }
    if git_bytes(merge_wt, &["add", "--", MODULE_MANIFEST_REL, REPO_MAP_REL]).is_err() {
        return;
    }
    if git_bytes(
        merge_wt,
        &[
            "-c",
            DAEMON_NAME_CFG,
            "-c",
            DAEMON_EMAIL_CFG,
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--amend",
            "--no-edit",
        ],
    )
    .is_ok()
    {
        if let Ok(new_sha) = resolve_head_commit(merge_wt) {
            *prepared_sha = new_sha;
        }
        for rel in [MODULE_MANIFEST_REL, REPO_MAP_REL] {
            if status_text.contains(rel) {
                prepared_changed.push(rel.to_string());
            }
        }
        prepared_changed.sort();
        prepared_changed.dedup();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn init_temp_repo() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        git_bytes(dir.path(), &["init"]).expect("git init");
        dir
    }

    fn commit_all(dir: &Path, msg: &str) -> String {
        git_bytes(dir, &["add", "-A"]).expect("git add");
        git_bytes(
            dir,
            &[
                "-c",
                DAEMON_NAME_CFG,
                "-c",
                DAEMON_EMAIL_CFG,
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-m",
                msg,
            ],
        )
        .expect("git commit");
        resolve_head_commit(dir).expect("head sha")
    }

    #[test]
    fn sync_repo_map_updates_and_amends_when_rs_changed_and_skips_without_script() {
        // (A) Repo with stub health script updating manifest + REPO_MAP on .rs change
        let repo_a = init_temp_repo();
        let a = repo_a.path();
        fs::create_dir_all(a.join("scripts")).unwrap();
        fs::create_dir_all(a.join("docs")).unwrap();
        fs::create_dir_all(a.join("src")).unwrap();
        fs::write(
            a.join(HEALTH_SCRIPT_REL),
            "import sys\nfrom pathlib import Path\nif '--sync-map' in sys.argv:\n    Path('scripts/module_manifest.json').write_text('{\"synced\":true}\\n', encoding='utf-8')\n    Path('docs/REPO_MAP.md').write_text('# synced\\n', encoding='utf-8')\n",
        )
        .unwrap();
        fs::write(a.join(MODULE_MANIFEST_REL), "{}\n").unwrap();
        fs::write(a.join(REPO_MAP_REL), "# init\n").unwrap();
        fs::write(a.join("src/lib.rs"), "pub fn a() {}\n").unwrap();
        let orig_sha = commit_all(a, "init");

        let mut sha = orig_sha.clone();
        let mut changed = vec!["src/lib.rs".to_string()];
        sync_repo_map_if_applicable(a, &mut sha, &mut changed);

        assert_ne!(sha, orig_sha, "HEAD should be amended");
        assert_eq!(sha, resolve_head_commit(a).unwrap());
        assert!(changed.contains(&MODULE_MANIFEST_REL.to_string()));
        assert!(changed.contains(&REPO_MAP_REL.to_string()));
        assert!(
            git_text(a, &["status", "--porcelain"])
                .unwrap()
                .trim()
                .is_empty(),
            "working tree should be clean after amend"
        );
        assert_eq!(
            git_text(a, &["show", "HEAD:docs/REPO_MAP.md"])
                .unwrap()
                .trim(),
            "# synced"
        );

        // (B) Repo without health script remains untouched
        let repo_b = init_temp_repo();
        let b = repo_b.path();
        fs::create_dir_all(b.join("src")).unwrap();
        fs::write(b.join("src/lib.rs"), "pub fn b() {}\n").unwrap();
        let orig_sha_b = commit_all(b, "init");

        let mut sha_b = orig_sha_b.clone();
        let mut changed_b = vec!["src/lib.rs".to_string()];
        sync_repo_map_if_applicable(b, &mut sha_b, &mut changed_b);

        assert_eq!(sha_b, orig_sha_b);
        assert_eq!(changed_b, vec!["src/lib.rs".to_string()]);
    }

    #[test]
    fn land_staging_mission_skips_sync_map_when_requested() {
        let repo_dir = init_temp_repo();
        let repo = repo_dir.path();
        let wt_base_dir = tempfile::tempdir().expect("wt base tempdir");
        fs::create_dir_all(repo.join("scripts")).unwrap();
        fs::create_dir_all(repo.join("docs")).unwrap();
        fs::create_dir_all(repo.join("src")).unwrap();
        fs::write(
            repo.join(HEALTH_SCRIPT_REL),
            "import sys\nfrom pathlib import Path\nif '--sync-map' in sys.argv:\n    Path('scripts/module_manifest.json').write_text('{\"synced\":true}\\n', encoding='utf-8')\n    Path('docs/REPO_MAP.md').write_text('# synced\\n', encoding='utf-8')\n",
        )
        .unwrap();
        fs::write(repo.join(MODULE_MANIFEST_REL), "{}\n").unwrap();
        fs::write(repo.join(REPO_MAP_REL), "# init\n").unwrap();
        fs::write(repo.join("src/lib.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
        let base_head = commit_all(repo, "init");

        let staging_wt = create_temp_detached_worktree(repo, wt_base_dir.path(), "stg", &base_head)
            .expect("create staging worktree");
        fs::write(
            staging_wt.path().join("src/lib.rs"),
            "pub fn a() -> i32 { 2 }\n",
        )
        .unwrap();
        let staging_sha = commit_all(staging_wt.path(), "update lib");
        let stg_ref = staging_ref_name("m_skip").expect("staging ref name");
        update_ref(repo, &stg_ref, &staging_sha).expect("update staging ref");
        drop(staging_wt);

        let registry = RepoMergeQueueRegistry::new();
        let req = MergeLandingRequest {
            mission_id: "m_skip".to_string(),
            repo_root: repo.to_path_buf(),
            worktree_base_dir: wt_base_dir.path().to_path_buf(),
            base_head,
            commit_message: "land m_skip".to_string(),
            protected_branches: default_protected_branches(),
            verify_command: None,
            verify_timeout_ms: 15_000,
            cargo_target_dir: None,
            now_ms: 1_000,
            skip_sync_map: true,
        };

        let outcome = land_staging_mission(&registry, &req, None).expect("land m_skip");
        match outcome {
            MergeLandingOutcome::Merged { changed_files, .. } => {
                assert_eq!(changed_files, vec!["src/lib.rs"]);
            }
            other => panic!("expected Merged, got {other:?}"),
        }
        assert_eq!(
            git_text(repo, &["show", "HEAD:scripts/module_manifest.json"])
                .unwrap()
                .trim(),
            "{}"
        );
        assert_eq!(
            git_text(repo, &["show", "HEAD:docs/REPO_MAP.md"])
                .unwrap()
                .trim(),
            "# init"
        );
    }
}
