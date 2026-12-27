//! MCP control-plane operations for inspecting diffs, cancelling jobs/swarms,
//! and discarding retained isolated writer worktrees.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Component, Path, PathBuf};

use serde_json::{Value, json};

use axon_pool_worktree::worktree::dos_git_path;

use super::super::DaemonState;
use super::super::jobs_api::{
    cancel_job_internal, cancel_swarm_internal, read_job_worktree_diff, run_git_readonly,
    slice_utf16,
};

fn parse_optional_nonempty_str<'a>(args: &'a Value, key: &str) -> Result<Option<&'a str>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Err(format!("invalid `{key}` (must be a non-empty string)"))
            } else {
                Ok(Some(trimmed))
            }
        }
        Some(_) => Err(format!("invalid `{key}` (expected string)")),
    }
}

pub(super) fn parse_diff_file_filter(args: &Value) -> Result<Option<String>, String> {
    let Some(raw) = parse_optional_nonempty_str(args, "file")? else {
        return Ok(None);
    };
    axon_pool_worktree::worktree::normalize_owned_path(raw)
        .map(Some)
        .map_err(|e| format!("invalid `file` filter: {e}"))
}

pub(super) enum CancelTarget<'a> {
    Job(&'a str),
    Swarm(&'a str),
}

pub(super) fn parse_cancel_target(args: &Value) -> Result<CancelTarget<'_>, String> {
    let job_id = parse_optional_nonempty_str(args, "jobId")?;
    let swarm_id = parse_optional_nonempty_str(args, "swarmId")?;
    match (job_id, swarm_id) {
        (Some(jid), None) => Ok(CancelTarget::Job(jid)),
        (None, Some(sid)) => Ok(CancelTarget::Swarm(sid)),
        (Some(_), Some(_)) => {
            Err("axon_cancel accepts either `jobId` or `swarmId`, not both".into())
        }
        (None, None) => Err("axon_cancel requires either `jobId` or `swarmId`".into()),
    }
}

pub(super) fn read_diff_tool_spec() -> Value {
    json!({
        "name": "axon_read_diff",
        "description": "Read paginated unified diff output from a job's retained isolated worktree, optionally filtered to a single repository-relative file. Returns UTF-16 paginated chunk, totalChars, truncated flag, and changed/untracked files list.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "jobId": { "type": "string", "minLength": 1 },
                "file": { "type": "string", "minLength": 1, "description": "Optional repository-relative file filter (no .. or absolute paths)." },
                "offset": { "type": "integer", "minimum": 0, "default": 0 },
                "limit": { "type": "integer", "minimum": 1, "maximum": 65536, "default": 16000 }
            },
            "required": ["jobId"]
        },
        "outputSchema": {
            "type": "object",
            "required": ["ok", "jobId", "offset", "totalChars", "truncated", "hasMore", "nextOffset", "diff", "files"],
            "properties": {
                "ok": { "type": "boolean" },
                "jobId": { "type": "string" },
                "file": { "type": ["string", "null"] },
                "offset": { "type": "integer" },
                "limit": { "type": "integer" },
                "totalChars": { "type": "integer" },
                "truncated": { "type": "boolean" },
                "hasMore": { "type": "boolean" },
                "nextOffset": { "type": ["integer", "null"] },
                "diff": { "type": "string" },
                "files": { "type": "array", "items": { "type": "string" } }
            }
        },
        "annotations": {
            "readOnlyHint": true,
            "destructiveHint": false,
            "idempotentHint": true,
            "openWorldHint": false
        }
    })
}

pub(super) fn cancel_tool_spec() -> Value {
    json!({
        "name": "axon_cancel",
        "description": "Cancel a queued/running job by jobId or an entire swarm by swarmId (provide exactly one). Idempotent when targets are already terminal or cancelled.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "jobId": { "type": "string", "minLength": 1, "description": "Job ID to cancel (mutually exclusive with swarmId)." },
                "swarmId": { "type": "string", "minLength": 1, "description": "Swarm ID to cancel and retire (mutually exclusive with jobId)." }
            }
        },
        "outputSchema": {
            "type": "object",
            "required": ["ok", "cancelled", "alreadyTerminal", "cancelledJobIds", "status"],
            "properties": {
                "ok": { "type": "boolean" },
                "jobId": { "type": "string" },
                "swarmId": { "type": "string" },
                "cancelled": { "type": "boolean" },
                "alreadyTerminal": { "type": "boolean" },
                "cancelledJobIds": { "type": "array", "items": { "type": "string" } },
                "alreadyTerminalJobIds": { "type": "array", "items": { "type": "string" } },
                "retiredSwarms": { "type": "array", "items": { "type": "string" } },
                "status": { "type": "string" }
            }
        },
        "annotations": {
            "readOnlyHint": false,
            "destructiveHint": false,
            "idempotentHint": true,
            "openWorldHint": false
        }
    })
}

pub(super) fn discard_worktree_tool_spec() -> Value {
    json!({
        "name": "axon_discard_worktree",
        "description": "Safely delete a retained isolated worktree that will not be applied (by jobId or worktreePath). Strictly confined to the daemon worktree root; rejects active jobs, symlinks/reparse points, and directory traversal.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "jobId": { "type": "string", "minLength": 1 },
                "worktreePath": { "type": "string", "minLength": 1 }
            }
        },
        "outputSchema": {
            "type": "object",
            "required": ["ok", "discarded", "worktreePath", "cleanedPath"],
            "properties": {
                "ok": { "type": "boolean" },
                "discarded": { "type": "boolean" },
                "jobId": { "type": ["string", "null"] },
                "worktreePath": { "type": "string" },
                "cleanedPath": { "type": "string" }
            }
        },
        "annotations": {
            "readOnlyHint": false,
            "destructiveHint": true,
            "idempotentHint": false,
            "openWorldHint": false
        }
    })
}

pub(super) fn tool_read_diff(args: &Value, state: &DaemonState) -> Result<Value, String> {
    let job_id =
        parse_optional_nonempty_str(args, "jobId")?.ok_or_else(|| "missing jobId".to_string())?;
    let file_filter = parse_diff_file_filter(args)?;
    let offset = match args.get("offset") {
        None | Some(Value::Null) => 0u64,
        Some(v) => v
            .as_u64()
            .ok_or_else(|| "invalid `offset` (expected non-negative integer)".to_string())?,
    };
    let limit = match args.get("limit") {
        None | Some(Value::Null) => 16_000u64,
        Some(v) => {
            let n = v
                .as_u64()
                .ok_or_else(|| "invalid `limit` (expected positive integer)".to_string())?;
            if n == 0 {
                return Err("invalid `limit` (must be >= 1)".into());
            }
            n.min(65_536)
        }
    };

    let diff_data = read_job_worktree_diff(job_id, file_filter.as_deref(), true, state).map_err(
        |(_, _, err_json)| {
            err_json
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("failed to read job diff")
                .to_string()
        },
    )?;

    let mut files_set: BTreeSet<String> = diff_data
        .changed_files
        .into_iter()
        .chain(diff_data.untracked_files)
        .collect();
    if let Some(ref f) = file_filter {
        let single = [f.clone()];
        files_set.retain(|p| axon_pool_worktree::worktree::is_owned_match(p, &single));
    }
    let files: Vec<String> = files_set.into_iter().collect();

    let (chunk, total_chars, has_more, next_offset) =
        if diff_data.raw_diff.is_empty() && offset == 0 {
            (String::new(), 0u64, false, None)
        } else {
            slice_utf16(&diff_data.raw_diff, offset, limit).map_err(|e| e.to_string())?
        };

    Ok(json!({
        "ok": true,
        "jobId": job_id,
        "file": file_filter,
        "offset": offset,
        "limit": limit,
        "totalChars": total_chars,
        "truncated": has_more,
        "hasMore": has_more,
        "nextOffset": next_offset,
        "diff": chunk,
        "files": files,
    }))
}

pub(super) fn tool_cancel(args: &Value, state: &DaemonState) -> Result<Value, String> {
    match parse_cancel_target(args)? {
        CancelTarget::Job(job_id) => {
            let outcome = cancel_job_internal(job_id, state).map_err(|(_, _, err_json)| {
                err_json
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to cancel job")
                    .to_string()
            })?;
            let mut cancelled_set = BTreeSet::new();
            if outcome.cancelled && !outcome.already_cancelling {
                cancelled_set.insert(outcome.job_id.clone());
            }
            cancelled_set.extend(outcome.cascade_cancelled_job_ids);
            let already_terminal_job_ids = if outcome.already_terminal {
                vec![outcome.job_id.clone()]
            } else {
                Vec::new()
            };
            let cancelled_job_ids: Vec<String> = cancelled_set.into_iter().collect();
            Ok(json!({
                "ok": true,
                "jobId": outcome.job_id,
                "cancelled": !cancelled_job_ids.is_empty(),
                "alreadyTerminal": outcome.already_terminal,
                "cancelledJobIds": cancelled_job_ids,
                "alreadyTerminalJobIds": already_terminal_job_ids,
                "retiredSwarms": outcome.retired_swarms,
                "status": outcome.status,
            }))
        }
        CancelTarget::Swarm(swarm_id) => cancel_swarm_internal(swarm_id, state),
    }
}

fn validate_raw_worktree_path(
    raw_path: &Path,
    worktree_dir: &Path,
    canon_base: &Path,
) -> Result<PathBuf, String> {
    if raw_path
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return Err("worktreePath must not contain parent traversal (..)".into());
    }
    let meta = fs::symlink_metadata(raw_path)
        .map_err(|_| "worktree directory does not exist".to_string())?;
    if axon_pool_worktree::staging::is_symlink_or_reparse(&meta) {
        return Err("refusing to discard symlink or reparse point".into());
    }
    if let Ok(rel) = raw_path.strip_prefix(worktree_dir) {
        let mut cur = worktree_dir.to_path_buf();
        for comp in rel.components() {
            cur.push(comp);
            let m = fs::symlink_metadata(&cur)
                .map_err(|e| format!("cannot inspect worktree path component: {e}"))?;
            if axon_pool_worktree::staging::is_symlink_or_reparse(&m) {
                return Err("refusing to discard path traversing symlink or reparse point".into());
            }
        }
    }
    let canon_wt = raw_path
        .canonicalize()
        .map_err(|_| "cannot resolve worktreePath".to_string())?;
    if !canon_wt.starts_with(canon_base) || canon_wt == canon_base {
        return Err("worktreePath escapes daemon worktree root".into());
    }
    if let Ok(rel) = canon_wt.strip_prefix(canon_base) {
        let mut cur = canon_base.to_path_buf();
        for comp in rel.components() {
            cur.push(comp);
            let m = fs::symlink_metadata(&cur)
                .map_err(|e| format!("cannot inspect resolved worktree component: {e}"))?;
            if axon_pool_worktree::staging::is_symlink_or_reparse(&m) {
                return Err("refusing to discard path traversing symlink or reparse point".into());
            }
        }
    }
    Ok(canon_wt)
}

fn paths_overlap_or_equal(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b) || b.starts_with(a)
}

fn check_discard_targets_safe(
    canon_wt: &Path,
    state: &DaemonState,
) -> Result<(Option<String>, Option<PathBuf>), String> {
    let target_norm = axon_store::worktree_git::normalize_fs_path(canon_wt).to_ascii_lowercase();
    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let mut matched_job_id = None;
    let mut matched_repo_root = None;
    for job in jobs.map.values() {
        if let Some(ref ws) = job.workspace_root {
            let ws_cmp = ws.canonicalize().unwrap_or_else(|_| ws.clone());
            if paths_overlap_or_equal(&ws_cmp, canon_wt) {
                return Err("refusing to discard main workspace directory".into());
            }
        }
        let job_wt = job.worktree_path.as_ref().or_else(|| {
            job.retry_meta
                .as_ref()
                .and_then(|m| m.failed_worktree_path.as_ref())
        });
        let Some(j_wt_raw) = job_wt else {
            continue;
        };
        let j_wt_canon = j_wt_raw.canonicalize().ok();
        let norm_match = axon_store::worktree_git::normalize_fs_path(j_wt_raw).to_ascii_lowercase()
            == target_norm;
        let overlaps = norm_match
            || j_wt_canon
                .as_deref()
                .is_some_and(|p| paths_overlap_or_equal(p, canon_wt));
        if !overlaps {
            continue;
        }
        if matches!(job.status, "queued" | "running") {
            return Err(format!(
                "refusing to discard worktree for active job `{}`",
                job.job_id
            ));
        }
        if matched_job_id.is_none() {
            matched_job_id = Some(job.job_id.clone());
            matched_repo_root = job.workspace_root.clone();
        }
    }
    Ok((matched_job_id, matched_repo_root))
}

fn remove_worktree_dirs(
    canon_wt: &Path,
    canon_base: &Path,
    repo_root: Option<&Path>,
    state: &DaemonState,
) -> Result<(), String> {
    let wt_git = dos_git_path(canon_wt).map_err(|e| e.to_string())?;
    let discovered_repo = repo_root.map(PathBuf::from).or_else(|| {
        if !canon_wt.join(".git").is_file() {
            return None;
        }
        let common = run_git_readonly(
            &wt_git,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
        )
        .ok()?;
        Path::new(common.trim()).parent().map(Path::to_path_buf)
    });
    if let Some(repo) = discovered_repo
        && repo.exists()
        && let Ok(repo_git) = dos_git_path(&repo)
    {
        let _ = run_git_readonly(&repo_git, &["worktree", "remove", "--force", &wt_git]);
        let _ = run_git_readonly(&repo_git, &["worktree", "prune"]);
    }
    if canon_wt.exists() {
        fs::remove_dir_all(canon_wt).map_err(|e| format!("failed removing worktree dir: {e}"))?;
    }
    if let Some(wrapper) = canon_wt.parent()
        && wrapper != canon_base
        && wrapper.parent() == Some(canon_base)
        && fs::symlink_metadata(wrapper)
            .is_ok_and(|m| !axon_pool_worktree::staging::is_symlink_or_reparse(&m))
    {
        let wrapper_busy = {
            let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
            jobs.map
                .values()
                .filter(|j| matches!(j.status, "queued" | "running"))
                .any(|j| {
                    j.worktree_path
                        .as_ref()
                        .and_then(|p| p.canonicalize().ok())
                        .is_some_and(|p| p.starts_with(wrapper))
                })
        };
        if !wrapper_busy {
            let _ = fs::remove_dir_all(wrapper);
        }
    }
    if canon_wt.exists() {
        return Err("worktree directory still exists after discard".into());
    }
    Ok(())
}

pub(super) fn tool_discard_worktree(args: &Value, state: &DaemonState) -> Result<Value, String> {
    let job_id = parse_optional_nonempty_str(args, "jobId")?;
    let worktree_path = parse_optional_nonempty_str(args, "worktreePath")?;
    if job_id.is_none() && worktree_path.is_none() {
        return Err("axon_discard_worktree requires jobId or worktreePath".into());
    }
    let canon_base = state
        .worktree_dir
        .canonicalize()
        .map_err(|_| "cannot resolve daemon worktree root".to_string())?;

    let job_wt = if let Some(jid) = job_id {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let job = jobs
            .map
            .get(jid)
            .ok_or_else(|| format!("unknown jobId `{jid}`"))?;
        if matches!(job.status, "queued" | "running") {
            return Err(format!(
                "refusing to discard worktree for active job `{jid}`"
            ));
        }
        let wt = job
            .worktree_path
            .clone()
            .or_else(|| {
                job.retry_meta
                    .as_ref()
                    .and_then(|m| m.failed_worktree_path.clone())
            })
            .ok_or_else(|| format!("job `{jid}` has no worktree"))?;
        Some(validate_raw_worktree_path(
            &wt,
            &state.worktree_dir,
            &canon_base,
        )?)
    } else {
        None
    };

    let explicit_wt = if let Some(raw) = worktree_path {
        Some(validate_raw_worktree_path(
            Path::new(raw),
            &state.worktree_dir,
            &canon_base,
        )?)
    } else {
        None
    };

    let canon_wt = match (job_wt, explicit_wt) {
        (Some(a), Some(b)) if a != b => {
            return Err("worktreePath does not match jobId worktree".into());
        }
        (Some(a), _) | (None, Some(a)) => a,
        (None, None) => return Err("axon_discard_worktree requires jobId or worktreePath".into()),
    };

    let (matched_job_id, repo_root) = check_discard_targets_safe(&canon_wt, state)?;
    let cleaned_path = dos_git_path(&canon_wt).unwrap_or_else(|_| canon_wt.display().to_string());
    remove_worktree_dirs(&canon_wt, &canon_base, repo_root.as_deref(), state)?;

    let target_norm = axon_store::worktree_git::normalize_fs_path(&canon_wt).to_ascii_lowercase();
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        for job in jobs.map.values_mut() {
            let matches_path = |p: &Path| -> bool {
                p.canonicalize().is_ok_and(|c| c == canon_wt)
                    || axon_store::worktree_git::normalize_fs_path(p).to_ascii_lowercase()
                        == target_norm
            };
            if job.worktree_path.as_deref().is_some_and(matches_path) {
                job.worktree_path = None;
            }
            if let Some(ref mut meta) = job.retry_meta
                && meta
                    .failed_worktree_path
                    .as_deref()
                    .is_some_and(matches_path)
            {
                meta.failed_worktree_path = None;
            }
        }
    }

    Ok(json!({
        "ok": true,
        "discarded": true,
        "jobId": job_id.map(str::to_string).or(matched_job_id),
        "worktreePath": cleaned_path,
        "cleanedPath": cleaned_path,
    }))
}
