//! Read-only, bounded file probes. A clean probe never authorizes a merge.
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use axon_pool_transport::PoolError;

type Result<T> = std::result::Result<T, PoolError>;

pub const MAX_INTERSECTION_PROBE_FILES: usize = 16;
pub const MAX_CACHED_EVIDENCE_FILES: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictEvidenceFile {
    pub path: String,
    pub merge_base_blob: Option<String>,
    pub base_blob: Option<String>,
    pub branch_blob: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictCacheEntry {
    pub base_oid: String,
    pub branch_oid: String,
    pub merge_base_oid: String,
    pub gitattributes_oid: Option<String>,
    pub evidence_files: Vec<ConflictEvidenceFile>,
    pub used_legacy_fallback: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictProbeOutcome {
    Clean {
        probed_files: usize,
        skipped_merge_attr: Vec<String>,
    },
    Conflict {
        evidence_files: Vec<ConflictEvidenceFile>,
        cache_hit: bool,
        used_legacy_fallback: bool,
        diagnostic: String,
    },
    NeedsFullMergeCheck {
        reason: String,
        skipped_merge_attr: Vec<String>,
    },
}

impl ConflictCacheEntry {
    fn outcome(&self, cache_hit: bool) -> ConflictProbeOutcome {
        let paths: Vec<_> = self
            .evidence_files
            .iter()
            .map(|f| f.path.as_str())
            .collect();
        ConflictProbeOutcome::Conflict {
            evidence_files: self.evidence_files.clone(),
            cache_hit,
            used_legacy_fallback: self.used_legacy_fallback,
            diagnostic: format!("CONFLICT (cache_hit={cache_hit}): {}", paths.join(", ")),
        }
    }

    fn reusable(&self, repo: &Path, base: &str) -> Result<bool> {
        if self.base_oid == base {
            return Ok(true);
        }
        if blob(repo, base, ".gitattributes")? != self.gitattributes_oid
            || text(repo, &["merge-base", base, &self.branch_oid])? != self.merge_base_oid
        {
            return Ok(false);
        }
        for file in &self.evidence_files {
            if blob(repo, base, &file.path)? != file.base_blob
                || !unspecified(repo, base, &file.path)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

// One current base per workspace and branch tip. Never hold the mutex across Git calls.
#[derive(Default, Debug)]
pub struct WorktreeConflictCache {
    entries: Mutex<HashMap<(PathBuf, String), ConflictCacheEntry>>,
}

impl WorktreeConflictCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&self) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub fn probe_conflict(
        &self,
        repo_dir: &Path,
        base_oid: &str,
        branch_oid: &str,
    ) -> Result<ConflictProbeOutcome> {
        self.probe_with_mode(repo_dir, base_oid, branch_oid, false)
    }

    pub fn probe_with_mode(
        &self,
        repo_dir: &Path,
        base_oid: &str,
        branch_oid: &str,
        force_legacy_fallback: bool,
    ) -> Result<ConflictProbeOutcome> {
        let repo = repo_dir;
        let base = resolve(repo, base_oid)?;
        let branch = resolve(repo, branch_oid)?;
        let key = (repo.canonicalize().map_err(io_error)?, branch.clone());
        let cached = self
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned();
        if let Some(mut entry) = cached {
            if entry.reusable(repo, &base)? {
                let outcome = entry.outcome(true);
                if entry.base_oid != base {
                    entry.base_oid = base;
                    self.entries
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(key, entry);
                }
                return Ok(outcome);
            }
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if entries.get(&key) == Some(&entry) {
                entries.remove(&key);
            }
        }

        let mb = text(repo, &["merge-base", &base, &branch])?;
        let left = changed(repo, &mb, &base)?;
        let right = changed(repo, &mb, &branch)?;
        let mut skipped_merge_attr = Vec::new();
        let mut evidence_files = Vec::new();
        let mut probed_files = 0;
        let mut intersection = 0;
        let mut legacy = force_legacy_fallback;
        for path in left.intersection(&right) {
            intersection += 1;
            if !unspecified(repo, &base, path)? {
                skipped_merge_attr.push(path.clone());
                continue;
            }
            if probed_files == MAX_INTERSECTION_PROBE_FILES {
                continue;
            }
            probed_files += 1;
            let file = ConflictEvidenceFile {
                path: path.clone(),
                merge_base_blob: blob(repo, &mb, path)?,
                base_blob: blob(repo, &base, path)?,
                branch_blob: blob(repo, &branch, path)?,
            };
            if conflicts(repo, &file, &mut legacy)? {
                evidence_files.push(file);
                if evidence_files.len() == MAX_CACHED_EVIDENCE_FILES {
                    break;
                }
            }
        }
        if !evidence_files.is_empty() {
            let entry = ConflictCacheEntry {
                gitattributes_oid: blob(repo, &base, ".gitattributes")?,
                base_oid: base,
                branch_oid: branch,
                merge_base_oid: mb,
                evidence_files,
                used_legacy_fallback: legacy,
            };
            let outcome = entry.outcome(false);
            self.entries
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key, entry);
            return Ok(outcome);
        }
        if intersection > MAX_INTERSECTION_PROBE_FILES || !skipped_merge_attr.is_empty() {
            return Ok(ConflictProbeOutcome::NeedsFullMergeCheck {
                reason: format!(
                    "intersection={intersection}, limit={MAX_INTERSECTION_PROBE_FILES}, skipped merge attributes={}",
                    skipped_merge_attr.len()
                ),
                skipped_merge_attr,
            });
        }
        Ok(ConflictProbeOutcome::Clean {
            probed_files,
            skipped_merge_attr,
        })
    }
}

fn io_error(err: std::io::Error) -> PoolError {
    PoolError::Worktree(err.to_string())
}

fn run(repo: &Path, args: &[&str]) -> Result<Output> {
    axon_store::worktree_git::git_command(repo, args)
        .map_err(PoolError::Worktree)?
        .output()
        .map_err(io_error)
}

fn failure(args: &[&str], stderr: &[u8]) -> PoolError {
    PoolError::Worktree(format!(
        "git {}: {}",
        args.join(" "),
        String::from_utf8_lossy(stderr)
    ))
}

fn bytes(repo: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let out = run(repo, args)?;
    if !out.status.success() {
        return Err(failure(args, &out.stderr));
    }
    Ok(out.stdout)
}

fn text(repo: &Path, args: &[&str]) -> Result<String> {
    String::from_utf8(bytes(repo, args)?)
        .map(|s| s.trim_end_matches('\n').to_owned())
        .map_err(|_| failure(args, b"non-UTF-8 Git output"))
}

fn resolve(repo: &Path, name: &str) -> Result<String> {
    text(
        repo,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{name}^{{commit}}"),
        ],
    )
}

fn changed(repo: &Path, mb: &str, tip: &str) -> Result<BTreeSet<String>> {
    let raw = text(
        repo,
        &[
            "diff-tree",
            "-r",
            "--no-renames",
            "--name-only",
            "-z",
            mb,
            tip,
        ],
    )?;
    Ok(raw.split_terminator('\0').map(str::to_owned).collect())
}

fn blob(repo: &Path, tip: &str, path: &str) -> Result<Option<String>> {
    let args = [
        "--literal-pathspecs",
        "ls-tree",
        "--full-tree",
        "-z",
        tip,
        "--",
        path,
    ];
    let raw = text(repo, &args)?;
    if raw.is_empty() {
        return Ok(None);
    }
    let mut fields = raw.split_ascii_whitespace();
    match (fields.next(), fields.next(), fields.next()) {
        (Some(_), Some("blob"), Some(oid)) => Ok(Some(oid.to_owned())),
        _ => Err(failure(&args, b"expected a blob")),
    }
}

fn unspecified(repo: &Path, base: &str, path: &str) -> Result<bool> {
    let source = format!("--source={base}");
    let out = run(repo, &["check-attr", &source, "-z", "merge", "--", path])?;
    let raw = if out.status.code() == Some(129) {
        bytes(repo, &["check-attr", "-z", "merge", "--", path])?
    } else if out.status.success() {
        out.stdout
    } else {
        return Err(failure(&["check-attr"], &out.stderr));
    };
    Ok(raw.ends_with(b"\0merge\0unspecified\0"))
}

fn conflicts(repo: &Path, file: &ConflictEvidenceFile, legacy: &mut bool) -> Result<bool> {
    if file.base_blob == file.branch_blob {
        return Ok(false);
    }
    let (Some(base), Some(mb), Some(branch)) =
        (&file.base_blob, &file.merge_base_blob, &file.branch_blob)
    else {
        // Different additions or one side deleted a file changed by the other.
        return Ok(true);
    };
    if !*legacy {
        let out = run(repo, &["merge-file", "-p", "--object-id", base, mb, branch])?;
        if out.status.code() != Some(129) {
            return merge_status(out);
        }
        *legacy = true;
    }
    let dir = tempfile::TempDir::new().map_err(io_error)?;
    let mut paths = Vec::new();
    for (name, oid) in [("base", base), ("ancestor", mb), ("branch", branch)] {
        let path = dir.path().join(name);
        std::fs::write(&path, bytes(repo, &["show", oid])?).map_err(io_error)?;
        paths.push(axon_store::worktree_git::dos_git_path(&path).map_err(PoolError::Worktree)?);
    }
    merge_status(run(
        repo,
        &["merge-file", "-p", &paths[0], &paths[1], &paths[2]],
    )?)
}

fn merge_status(out: Output) -> Result<bool> {
    match out.status.code() {
        Some(0) => Ok(false),
        Some(1..=127) => Ok(true),
        _ => Err(failure(&["merge-file"], &out.stderr)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovers_cleanly_after_poisoned_mutex() {
        let cache = WorktreeConflictCache::new();
        let key = (PathBuf::from("repo"), "branch-oid".to_owned());
        let entry = ConflictCacheEntry {
            base_oid: "base-oid".to_owned(),
            branch_oid: "branch-oid".to_owned(),
            merge_base_oid: "mb-oid".to_owned(),
            gitattributes_oid: None,
            evidence_files: Vec::new(),
            used_legacy_fallback: false,
        };
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut guard = cache.entries.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(key, entry);
            panic!("simulated mutex poison");
        }));
        assert!(cache.entries.is_poisoned());
        assert_eq!(cache.len(), 1);
        assert!(!cache.is_empty());
        cache.clear();
        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);
    }
}
