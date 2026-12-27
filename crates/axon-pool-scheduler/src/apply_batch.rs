//! Disjoint multi-slice batch apply with single combined verification and automatic bisection.

use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use axon_core::path::paths_overlap;
use axon_store::worktree_git::{git_command, has_in_progress_git_op};
use serde::{Deserialize, Serialize};

use crate::scheduler_writer_policy::extract_verify_failure_signature;
use axon_pool_transport::PoolError;
use axon_pool_worktree::file_budget::{validate_candidate_writes, validate_referee_protection};
use axon_pool_worktree::http_writer::execute_verify_command;
use axon_pool_worktree::worktree::{dos_git_path, normalize_owned_path, validate_owned_files};

const MAX_BATCH_ITEMS: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchApplyItemInput {
    pub worktree_path: String,
    pub owned_files: Vec<String>,
    #[serde(default)]
    pub job_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchAppliedItem {
    pub index: usize,
    pub job_id: Option<String>,
    pub worktree_path: String,
    pub applied_files: Vec<String>,
    pub deleted_files: Vec<String>,
    pub cleaned_up: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchRejectedItem {
    pub index: usize,
    pub job_id: Option<String>,
    pub worktree_path: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchApplyReport {
    pub ok: bool,
    pub workspace_key: String,
    pub repo_head: String,
    pub applied_items: Vec<BatchAppliedItem>,
    pub rejected_items: Vec<BatchRejectedItem>,
    pub verify_invocations: usize,
    pub bisected: bool,
    pub verified: bool,
    pub verify_status: String,
    pub verify_detail: String,
}

struct StagedSlice {
    index: usize,
    job_id: Option<String>,
    canon_wt: PathBuf,
    display_wt: String,
    writes: Vec<(String, Vec<u8>)>,
    deletes: Vec<String>,
    affected: Vec<String>,
}

struct BisectState<'a> {
    canon_workspace: &'a Path,
    slices: &'a [StagedSlice],
    verify_commands: &'a [String],
    verify_timeout_ms: u64,
    shutdown: &'a AtomicBool,
    verify_invocations: usize,
    applied_indices: Vec<usize>,
    rejected_items: Vec<BatchRejectedItem>,
}

#[allow(clippy::too_many_arguments)]
pub fn apply_candidate_batch(
    workspace_root: &Path,
    allowed_worktree_base: &Path,
    items: &[BatchApplyItemInput],
    expected_repo_head: Option<&str>,
    cleanup_worktrees: bool,
    verify_commands: &[String],
    verify_timeout_ms: u64,
    shutdown: &AtomicBool,
) -> Result<BatchApplyReport, PoolError> {
    if items.is_empty() || items.len() > MAX_BATCH_ITEMS {
        return Err(PoolError::InvalidRequest(format!(
            "items must contain 1..={MAX_BATCH_ITEMS} slices"
        )));
    }
    let canon_base = allowed_worktree_base
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve daemon worktree base dir".into()))?;
    let (canon_workspace, repo_head) = validate_workspace_head(workspace_root, expected_repo_head)?;
    let normalized_per_item = validate_disjoint_slices(items)?;
    let mut slices = Vec::with_capacity(items.len());
    for (idx, (item, owned)) in items.iter().zip(normalized_per_item.iter()).enumerate() {
        slices.push(stage_slice(
            idx,
            item,
            owned,
            &canon_workspace,
            &canon_base,
        )?);
    }
    if verify_commands.is_empty() {
        let all_idx: Vec<usize> = (0..slices.len()).collect();
        let snaps = snapshot_targets(&canon_workspace, &slices, &all_idx)?;
        if let Err(err) = write_slices(&canon_workspace, &slices, &all_idx) {
            restore_snapshots(snaps);
            return Err(PoolError::Worktree(format!(
                "batch apply failed (restored): {err}"
            )));
        }
        let applied_items = finalize_applied_items(
            &canon_workspace,
            &canon_base,
            &slices,
            &all_idx,
            cleanup_worktrees,
        )?;
        return Ok(BatchApplyReport {
            ok: true,
            workspace_key: dos_git_path(&canon_workspace)?,
            repo_head,
            applied_items,
            rejected_items: Vec::new(),
            verify_invocations: 0,
            bisected: false,
            verified: false,
            verify_status: "skipped_no_command".into(),
            verify_detail: "no verifyCommand supplied; batch applied without running verification"
                .into(),
        });
    }

    execute_verified_batch(
        &canon_workspace,
        &canon_base,
        repo_head,
        &slices,
        cleanup_worktrees,
        verify_commands,
        verify_timeout_ms,
        shutdown,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_verified_batch(
    canon_workspace: &Path,
    canon_base: &Path,
    repo_head: String,
    slices: &[StagedSlice],
    cleanup_worktrees: bool,
    verify_commands: &[String],
    verify_timeout_ms: u64,
    shutdown: &AtomicBool,
) -> Result<BatchApplyReport, PoolError> {
    let all_idx: Vec<usize> = (0..slices.len()).collect();
    let snaps = snapshot_targets(canon_workspace, slices, &all_idx)?;
    if let Err(err) = write_slices(canon_workspace, slices, &all_idx) {
        restore_snapshots(snaps);
        return Err(PoolError::Worktree(format!(
            "batch apply failed (restored): {err}"
        )));
    }
    let (ok, first_detail) = run_verify_list(
        canon_workspace,
        verify_commands,
        verify_timeout_ms,
        shutdown,
    );
    let mut state = BisectState {
        canon_workspace,
        slices,
        verify_commands,
        verify_timeout_ms,
        shutdown,
        verify_invocations: 1,
        applied_indices: Vec::new(),
        rejected_items: Vec::new(),
    };
    let bisected = if ok {
        state.applied_indices = all_idx;
        false
    } else {
        restore_snapshots(snaps);
        if slices.len() == 1 {
            state.rejected_items.push(BatchRejectedItem {
                index: slices[0].index,
                job_id: slices[0].job_id.clone(),
                worktree_path: slices[0].display_wt.clone(),
                reason: first_detail.clone(),
            });
        } else {
            let mid = all_idx.len() / 2;
            bisect_apply_subset(&all_idx[..mid], &mut state)?;
            bisect_apply_subset(&all_idx[mid..], &mut state)?;
        }
        slices.len() > 1
    };
    state.applied_indices.sort_unstable();
    let applied_items = finalize_applied_items(
        canon_workspace,
        canon_base,
        slices,
        &state.applied_indices,
        cleanup_worktrees,
    )?;
    let (verified, verify_status, verify_detail) = if state.rejected_items.is_empty() {
        (true, "passed".into(), first_detail)
    } else if applied_items.is_empty() {
        (
            false,
            "failed".into(),
            format!(
                "all {} slice(s) rejected during verification",
                state.rejected_items.len()
            ),
        )
    } else {
        (
            true,
            "partial".into(),
            format!(
                "applied {} healthy slice(s), rejected {} failing slice(s)",
                applied_items.len(),
                state.rejected_items.len()
            ),
        )
    };
    Ok(BatchApplyReport {
        ok: true,
        workspace_key: dos_git_path(canon_workspace)?,
        repo_head,
        applied_items,
        rejected_items: state.rejected_items,
        verify_invocations: state.verify_invocations,
        bisected,
        verified,
        verify_status,
        verify_detail,
    })
}

fn validate_disjoint_slices(items: &[BatchApplyItemInput]) -> Result<Vec<Vec<String>>, PoolError> {
    let mut normalized_all = Vec::with_capacity(items.len());
    let mut claimed: Vec<(usize, String)> = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        let owned = validate_owned_files(&item.owned_files)?;
        validate_referee_protection(&owned)?;
        for path in &owned {
            if let Some((other_idx, other_path)) =
                claimed.iter().find(|(_, p)| paths_overlap(p, path))
            {
                return Err(PoolError::InvalidRequest(format!(
                    "batch ownedFiles overlap between slice {other_idx} (`{other_path}`) and slice {idx} (`{path}`)"
                )));
            }
        }
        for path in &owned {
            claimed.push((idx, path.clone()));
        }
        normalized_all.push(owned);
    }
    Ok(normalized_all)
}

fn validate_workspace_head(
    workspace_root: &Path,
    expected_repo_head: Option<&str>,
) -> Result<(PathBuf, String), PoolError> {
    let canon = workspace_root
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve workspaceKey".into()))?;
    let top = git_out_local(
        &canon,
        &["rev-parse", "--path-format=absolute", "--show-toplevel"],
    )?;
    let canon_top = Path::new(top.trim_end_matches(['\r', '\n']))
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve git toplevel".into()))?;
    if canon_top != canon || canon.parent().is_none() {
        return Err(PoolError::Worktree(
            "workspaceKey must be a Git repository root".into(),
        ));
    }
    if let Some(op) = has_in_progress_git_op(&canon)
        .map_err(|e| PoolError::Worktree(format!("git state check failed: {e}")))?
    {
        return Err(PoolError::Worktree(format!(
            "refusing batch apply during git op: {op}"
        )));
    }
    let head = git_out_local(&canon, &["rev-parse", "--verify", "HEAD^{commit}"])?
        .trim()
        .to_string();
    if let Some(raw_exp) = expected_repo_head.map(str::trim).filter(|s| !s.is_empty()) {
        if raw_exp.len() < 7 || !raw_exp.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(PoolError::InvalidRequest(
                "expectedRepoHead must be at least 7 ASCII hex characters".into(),
            ));
        }
        if !head
            .to_ascii_lowercase()
            .starts_with(&raw_exp.to_ascii_lowercase())
        {
            return Err(PoolError::Worktree(format!(
                "repository HEAD mismatch: expected prefix `{raw_exp}`, actual `{head}`"
            )));
        }
    }
    Ok((canon, head))
}

fn stage_slice(
    index: usize,
    item: &BatchApplyItemInput,
    owned: &[String],
    canon_workspace: &Path,
    canon_base: &Path,
) -> Result<StagedSlice, PoolError> {
    let canon_wt = Path::new(&item.worktree_path)
        .canonicalize()
        .map_err(|_| PoolError::Worktree(format!("slice {index}: cannot resolve worktreePath")))?;
    if !canon_wt.starts_with(canon_base) || canon_wt == canon_base {
        return Err(PoolError::Worktree(format!(
            "slice {index}: worktreePath escapes base dir"
        )));
    }
    let raw_status = git_out_local(
        &canon_wt,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--no-renames",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    )?;
    let mut writes = Vec::new();
    let mut deletes = Vec::new();
    let mut seen = BTreeSet::new();
    for entry in raw_status.split_terminator('\0') {
        if entry.len() < 4 || entry.as_bytes()[2] != b' ' {
            continue;
        }
        let code = &entry[..2];
        let norm = normalize_owned_path(&entry[3..])?;
        if code == "??" && is_cache_artifact(&norm) {
            continue;
        }
        if !is_owned_match_local(&norm, owned) {
            return Err(PoolError::Worktree(format!(
                "slice {index}: out-of-scope file `{norm}`"
            )));
        }
        if !seen.insert(norm.clone()) {
            continue;
        }
        let cand = canon_wt.join(&norm);
        match fs::symlink_metadata(&cand) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) || !meta.is_file() {
                    return Err(PoolError::Worktree(format!(
                        "slice {index}: invalid candidate `{norm}`"
                    )));
                }
                writes.push((norm, fs::read(&cand)?));
            }
            Err(err) if err.kind() == ErrorKind::NotFound && code.contains('D') => {
                deletes.push(norm)
            }
            Err(err) => {
                return Err(PoolError::Worktree(format!(
                    "slice {index}: cannot read `{norm}`: {err}"
                )));
            }
        }
    }
    writes.sort_by(|a, b| a.0.cmp(&b.0));
    deletes.sort();
    if writes.is_empty() && deletes.is_empty() {
        return Err(PoolError::Worktree(format!(
            "slice {index}: writer produced no changes"
        )));
    }
    let mut affected: Vec<String> = writes
        .iter()
        .map(|(p, _)| p.clone())
        .chain(deletes.iter().cloned())
        .collect();
    affected.sort();
    affected.dedup();
    let mut st_args = vec![
        "status",
        "--porcelain=v1",
        "-z",
        "--no-renames",
        "--untracked-files=all",
        "--",
    ];
    for p in &affected {
        st_args.push(p.as_str());
    }
    if !git_out_local(canon_workspace, &st_args)?.is_empty() {
        return Err(PoolError::Worktree(format!(
            "slice {index}: target workspace has uncommitted changes in ownedFiles"
        )));
    }
    validate_candidate_writes(canon_workspace, &writes)?;
    Ok(StagedSlice {
        index,
        job_id: item.job_id.clone(),
        display_wt: dos_git_path(&canon_wt)?,
        canon_wt,
        writes,
        deletes,
        affected,
    })
}

fn bisect_apply_subset(subset: &[usize], state: &mut BisectState<'_>) -> Result<(), PoolError> {
    if subset.is_empty() {
        return Ok(());
    }
    let snaps = snapshot_targets(state.canon_workspace, state.slices, subset)?;
    if let Err(err) = write_slices(state.canon_workspace, state.slices, subset) {
        restore_snapshots(snaps);
        return Err(PoolError::Worktree(format!("bisect apply failed: {err}")));
    }
    state.verify_invocations += 1;
    let (ok, detail) = run_verify_list(
        state.canon_workspace,
        state.verify_commands,
        state.verify_timeout_ms,
        state.shutdown,
    );
    if ok {
        state.applied_indices.extend_from_slice(subset);
        return Ok(());
    }
    restore_snapshots(snaps);
    if subset.len() == 1 {
        let s = &state.slices[subset[0]];
        state.rejected_items.push(BatchRejectedItem {
            index: s.index,
            job_id: s.job_id.clone(),
            worktree_path: s.display_wt.clone(),
            reason: detail,
        });
        return Ok(());
    }
    let mid = subset.len() / 2;
    bisect_apply_subset(&subset[..mid], state)?;
    bisect_apply_subset(&subset[mid..], state)
}

type SavedFileSnapshots = Vec<(PathBuf, Option<Vec<u8>>)>;

fn snapshot_targets(
    canon_workspace: &Path,
    slices: &[StagedSlice],
    indices: &[usize],
) -> Result<SavedFileSnapshots, PoolError> {
    let mut snaps = Vec::new();
    for &idx in indices {
        for rel in &slices[idx].affected {
            let p = canon_workspace.join(rel);
            match fs::symlink_metadata(&p) {
                Ok(meta) => {
                    if is_symlink_or_reparse(&meta) || !meta.is_file() {
                        return Err(PoolError::Worktree(format!(
                            "target `{rel}` is not a regular file"
                        )));
                    }
                    snaps.push((p.clone(), Some(fs::read(&p)?)));
                }
                Err(err) if err.kind() == ErrorKind::NotFound => snaps.push((p, None)),
                Err(err) => return Err(PoolError::Io(err)),
            }
        }
    }
    Ok(snaps)
}

fn write_slices(
    canon_workspace: &Path,
    slices: &[StagedSlice],
    indices: &[usize],
) -> Result<(), std::io::Error> {
    for &idx in indices {
        for (rel, bytes) in &slices[idx].writes {
            let dest = canon_workspace.join(rel);
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&dest, bytes)?;
        }
        for rel in &slices[idx].deletes {
            match fs::remove_file(canon_workspace.join(rel)) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
    }
    Ok(())
}

fn restore_snapshots(snaps: Vec<(PathBuf, Option<Vec<u8>>)>) {
    for (path, orig) in snaps.into_iter().rev() {
        match orig {
            Some(bytes) => {
                let _ = fs::write(&path, bytes);
            }
            None => {
                let _ = fs::remove_file(&path);
            }
        }
    }
}

fn finalize_applied_items(
    canon_workspace: &Path,
    canon_base: &Path,
    slices: &[StagedSlice],
    indices: &[usize],
    cleanup_worktrees: bool,
) -> Result<Vec<BatchAppliedItem>, PoolError> {
    let mut out = Vec::with_capacity(indices.len());
    for &idx in indices {
        let s = &slices[idx];
        let mut cleaned_up = false;
        if cleanup_worktrees {
            let wt_str = dos_git_path(&s.canon_wt)?;
            let removed_ok =
                git_out_local(canon_workspace, &["worktree", "remove", "--force", &wt_str]).is_ok();
            if let Some(wrapper) = s.canon_wt.parent()
                && wrapper != canon_base
                && wrapper.parent() == Some(canon_base)
            {
                let _ = fs::remove_dir_all(wrapper);
            }
            cleaned_up = removed_ok && !s.canon_wt.exists();
        }
        out.push(BatchAppliedItem {
            index: s.index,
            job_id: s.job_id.clone(),
            worktree_path: s.display_wt.clone(),
            applied_files: s.writes.iter().map(|(p, _)| p.clone()).collect(),
            deleted_files: s.deletes.clone(),
            cleaned_up,
        });
    }
    Ok(out)
}

fn run_verify_list(
    repo_root: &Path,
    commands: &[String],
    timeout_ms: u64,
    shutdown: &AtomicBool,
) -> (bool, String) {
    let mut total_ms = 0u64;
    for cmd in commands {
        match execute_verify_command(repo_root, cmd, timeout_ms, shutdown) {
            Ok(out) if out.ok => total_ms = total_ms.saturating_add(out.elapsed_ms),
            Ok(out) => {
                let sig = extract_verify_failure_signature(&out.redacted_output, out.timed_out);
                return (
                    false,
                    format!(
                        "verifyCommand failed (exit={:?}, timedOut={}, elapsed={}ms): {sig}",
                        out.exit_code, out.timed_out, out.elapsed_ms
                    ),
                );
            }
            Err(err) => return (false, format!("verifyCommand execution error: {err}")),
        }
    }
    (
        true,
        format!("verifyCommand passed in {total_ms}ms (exit=0)"),
    )
}

fn is_cache_artifact(norm: &str) -> bool {
    let lower = norm.to_ascii_lowercase();
    lower
        .split('/')
        .any(|s| matches!(s, "__pycache__" | ".pytest_cache" | ".mypy_cache"))
        || lower.ends_with(".pyc")
        || lower.ends_with(".pyo")
}

fn is_owned_match_local(candidate: &str, owned: &[String]) -> bool {
    if cfg!(windows) {
        owned.iter().any(|o| o.eq_ignore_ascii_case(candidate))
    } else {
        owned.iter().any(|o| o == candidate)
    }
}

fn is_symlink_or_reparse(meta: &fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    false
}

fn git_out_local(root: &Path, args: &[&str]) -> Result<String, PoolError> {
    let mut cmd = git_command(root, args)
        .map_err(|e| PoolError::Worktree(format!("git setup failed: {e}")))?;
    let out = cmd
        .output()
        .map_err(|e| PoolError::Worktree(format!("git launch failed: {e}")))?;
    if !out.status.success() {
        return Err(PoolError::Worktree(format!(
            "git exited with {:?}",
            out.status.code()
        )));
    }
    String::from_utf8(out.stdout)
        .map_err(|_| PoolError::Worktree("git returned non-UTF-8 output".into()))
}
