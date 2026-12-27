//! Failed-worktree diagnostics, lossless failure folding fallback, incremental retry seeding,
//! and TTL expiration sweeps for `axon_retry`.

use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use axon_security::l0_redact::redact_text_lossless;
use serde::{Deserialize, Serialize};

use crate::worktree::{
    WORKTREE_OWNER_STAMP_FILE, WorktreeOwnerStamp, dos_git_path, is_owned_match,
    normalize_owned_path, validate_owned_files,
};
use axon_pool_transport::PoolError;

pub const DEFAULT_FAILED_WORKTREE_TTL_MS: u64 = 30 * 60 * 1000;
pub const WRITER_FAILURE_DIAG_FILE: &str = "axon-writer-failure.json";
pub const MAX_FOLDED_FAILURE_BYTES: usize = 4096;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WriterFailureDiag {
    pub slot_id: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    pub failure_reason: String,
    pub failure_signature: Option<String>,
    pub verify_output: Option<String>,
    #[serde(default)]
    pub usage: Option<axon_provider::UsageReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciliation_verdict:
        Option<axon_pool_transport::write_receipt_reconcile::WriteReceiptVerdict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

pub fn write_writer_failure_diag(
    worktree_path: &Path,
    diag: &WriterFailureDiag,
) -> Result<(), PoolError> {
    let Some(parent) = worktree_path.parent() else {
        return Ok(());
    };
    let clean = WriterFailureDiag {
        slot_id: diag.slot_id.clone(),
        model: diag.model.clone(),
        failure_reason: diag.failure_reason.clone(),
        failure_signature: diag
            .failure_signature
            .as_deref()
            .map(|s| redact_text_lossless(s).0),
        verify_output: diag
            .verify_output
            .as_deref()
            .map(|s| redact_text_lossless(s).0),
        usage: diag.usage.clone(),
        reconciliation_verdict: diag.reconciliation_verdict,
        operation_id: diag.operation_id.clone(),
    };
    let bytes = serde_json::to_vec_pretty(&clean)?;
    fs::write(parent.join(WRITER_FAILURE_DIAG_FILE), bytes)?;
    Ok(())
}

pub fn read_writer_failure_diag(worktree_path: &Path) -> Option<WriterFailureDiag> {
    let parent = worktree_path.parent()?;
    let raw = fs::read(parent.join(WRITER_FAILURE_DIAG_FILE)).ok()?;
    serde_json::from_slice(&raw).ok()
}

pub fn fold_failure_output_fallback(raw: &str, _command_hint: Option<&str>) -> String {
    const NOISE: &[&str] = &[
        "Compiling ",
        "Checking ",
        "Downloading ",
        "Downloaded ",
        "Updating ",
        "Locking ",
        "Fresh ",
        "Blocking waiting for file lock",
    ];
    const KEEP: &[&str] = &[
        "error",
        "warning:",
        "FAILED",
        "panicked",
        "--> ",
        "failures:",
        "test result:",
        "note:",
        "help:",
        "not ok ",
        "FAIL ",
    ];
    let mut out = Vec::new();
    let mut noise = 0usize;
    let mut passing = Vec::new();
    let flush_noise = |out: &mut Vec<String>, n: &mut usize| {
        if *n > 0 {
            out.push(format!("[folded {n} build/progress lines]"));
            *n = 0;
        }
    };
    let flush_pass = |out: &mut Vec<String>, p: &mut Vec<&str>| {
        if p.len() > 8 {
            out.push(format!("[folded {} passing tests]", p.len()));
        } else {
            out.extend(p.iter().map(|s| (*s).to_string()));
        }
        p.clear();
    };
    for line in raw.lines() {
        let t = line.trim();
        let protected = KEEP.iter().any(|k| line.contains(k));
        if !protected && NOISE.iter().any(|p| t.starts_with(p)) {
            flush_pass(&mut out, &mut passing);
            noise += 1;
        } else if t.starts_with("test ") && t.ends_with(" ... ok") && !protected {
            flush_noise(&mut out, &mut noise);
            passing.push(line);
        } else {
            flush_noise(&mut out, &mut noise);
            flush_pass(&mut out, &mut passing);
            out.push(line.to_string());
        }
    }
    flush_noise(&mut out, &mut noise);
    flush_pass(&mut out, &mut passing);
    let (redacted, _, _) = redact_text_lossless(&out.join("\n"));
    truncate_head_tail(&redacted, MAX_FOLDED_FAILURE_BYTES)
}

pub fn seed_retry_worktree_from_failed(
    failed_wt: &Path,
    allowed_base: &Path,
    new_wt: &Path,
    owned_files: &[String],
) -> Result<Vec<String>, PoolError> {
    let normalized_owned = validate_owned_files(owned_files)?;
    let canon_base = allowed_base
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve daemon worktree base dir".into()))?;
    let canon_failed = failed_wt
        .canonicalize()
        .map_err(|_| PoolError::Worktree("cannot resolve failed worktreePath".into()))?;
    if !canon_failed.starts_with(&canon_base) || canon_failed == canon_base {
        return Err(PoolError::Worktree(
            "failed worktreePath escapes daemon worktree dir".into(),
        ));
    }
    let raw_status = git_out_local(
        &canon_failed,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--no-renames",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    )?;
    let mut seeded = BTreeSet::new();
    for entry in raw_status.split_terminator('\0') {
        if entry.len() < 4 || entry.as_bytes()[2] != b' ' {
            continue;
        }
        let code = &entry[..2];
        let Ok(norm) = normalize_owned_path(&entry[3..]) else {
            continue;
        };
        if is_cache_artifact(&norm) || !is_owned_match(&norm, &normalized_owned) {
            continue;
        }
        let src = canon_failed.join(&norm);
        let dst = new_wt.join(&norm);
        match fs::symlink_metadata(&src) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) || !meta.is_file() {
                    continue;
                }
                if let Some(parent) = dst.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::copy(&src, &dst)?;
                seeded.insert(norm);
            }
            Err(err) if err.kind() == ErrorKind::NotFound && code.contains('D') => {
                let _ = fs::remove_file(&dst);
                seeded.insert(norm);
            }
            Err(_) => {}
        }
    }
    Ok(seeded.into_iter().collect())
}

pub fn build_retry_prompt(
    original_prompt: &str,
    folded_error: &str,
    seeded_files: &[String],
    hint: Option<&str>,
) -> String {
    let mut parts = vec![original_prompt.trim().to_string()];
    parts.push(
        "## Incremental Retry Context\n\
         Your workspace has been pre-seeded with the valid edits from the previous failed attempt. \
         Fix the remaining issue incrementally instead of rewriting correct code from scratch."
            .to_string(),
    );
    if !seeded_files.is_empty() {
        let list = seeded_files
            .iter()
            .map(|p| format!("- `{p}`"))
            .collect::<Vec<_>>()
            .join("\n");
        parts.push(format!("### Preserved Modified Files\n{list}"));
    }
    let err_trimmed = folded_error.trim();
    if !err_trimmed.is_empty() {
        parts.push(format!(
            "### Previous Failure Summary (Folded)\n```\n{err_trimmed}\n```"
        ));
    }
    if let Some(h) = hint.map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(format!("### Additional Retry Hint\n{h}"));
    }
    parts.join("\n\n")
}

pub fn sweep_expired_failed_worktrees(worktree_base_dir: &Path, now_ms: u64) -> usize {
    let Ok(entries) = fs::read_dir(worktree_base_dir) else {
        return 0;
    };
    let mut removed = 0usize;
    for entry in entries.filter_map(Result::ok) {
        let wrapper = entry.path();
        if !wrapper.is_dir() {
            continue;
        }
        let Ok(raw) = fs::read(wrapper.join(WORKTREE_OWNER_STAMP_FILE)) else {
            continue;
        };
        let Ok(stamp) = serde_json::from_slice::<WorktreeOwnerStamp>(&raw) else {
            continue;
        };
        if !stamp.retained_failed_until_ms.is_some_and(|u| u <= now_ms) {
            continue;
        }
        let wt_dir = Path::new(&stamp.worktree_path);
        let repo_root = Path::new(&stamp.repo_root);
        if wt_dir.exists()
            && repo_root.exists()
            && let Ok(wt_str) = dos_git_path(wt_dir)
        {
            let _ = git_out_local(repo_root, &["worktree", "remove", "--force", &wt_str]);
            let _ = git_out_local(repo_root, &["worktree", "prune"]);
        }
        if fs::remove_dir_all(&wrapper).is_ok() {
            removed += 1;
        }
    }
    removed
}

fn is_cache_artifact(norm: &str) -> bool {
    let lower = norm.to_ascii_lowercase();
    lower
        .split('/')
        .any(|s| matches!(s, "__pycache__" | ".pytest_cache" | ".mypy_cache"))
        || lower.ends_with(".pyc")
        || lower.ends_with(".pyo")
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
    let mut cmd = axon_store::worktree_git::git_command(root, args)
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

fn truncate_head_tail(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let marker = "\n...[truncated]...\n";
    let avail = max_bytes.saturating_sub(marker.len());
    let head_len = avail / 3;
    let tail_len = avail - head_len;
    let mut head_end = head_len.min(s.len());
    while head_end > 0 && !s.is_char_boundary(head_end) {
        head_end -= 1;
    }
    let mut tail_start = s.len().saturating_sub(tail_len);
    while tail_start < s.len() && !s.is_char_boundary(tail_start) {
        tail_start += 1;
    }
    format!("{}{marker}{}", &s[..head_end], &s[tail_start..])
}
