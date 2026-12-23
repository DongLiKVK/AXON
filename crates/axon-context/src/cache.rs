//! Persistent SHA-256 content-addressed context cache and git-aware directory sync.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::time::Instant;

use axon_bench::validate_relative_path;
use serde::{Deserialize, Serialize};

use crate::index::{ContextError, FileIndex, RepoIndex, sha256_hex};

pub const CACHE_SCHEMA_VERSION: u32 = 1;

/// On-disk JSON envelope integrity-checked by canonical payload SHA-256 and per-file digests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheEnvelope {
    pub schema_version: u32,
    pub payload_sha256: String,
    pub files: BTreeMap<String, FileIndex>,
}

/// Statistics produced by [`RepoIndex::sync_repo_dir`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncStats {
    pub scanned: usize,
    pub cache_hits: usize,
    pub updated: usize,
    pub removed: usize,
    pub excluded: usize,
    pub elapsed_ms: u64,
}

/// Result of attempting to restore a persistent cache with automatic clean fallback.
#[derive(Debug)]
pub struct CacheLoadOutcome {
    pub index: RepoIndex,
    pub loaded_from_cache: bool,
    pub rebuilt_from_corrupt: bool,
    pub reason: Option<String>,
}

/// Escape triple-backtick or XML-like prompt fence delimiters inside untrusted repository text.
pub fn escape_fence_delimiters(text: &str) -> String {
    text.replace("```", "\\`\\`\\`")
        .replace("</context>", "&lt;/context&gt;")
        .replace("<context>", "&lt;context&gt;")
}

fn is_excluded_path(rel_norm: &str, custom_excludes: &[String]) -> bool {
    let lower = rel_norm.to_ascii_lowercase();
    if lower == ".git"
        || lower.starts_with(".git/")
        || lower == "node_modules"
        || lower.starts_with("node_modules/")
        || lower == "target"
        || lower.starts_with("target/")
        || lower.starts_with("test/")
        || lower.starts_with("tests/")
        || lower.contains("/test/")
        || lower.contains("/tests/")
        || lower.contains(".test.")
        || lower.contains(".spec.")
        || lower.contains("referencesolution")
        || lower.contains("reference_solution")
        || lower.contains("hidden_test")
    {
        return true;
    }
    custom_excludes.iter().any(|pat| {
        let p = pat.replace('\\', "/").to_ascii_lowercase();
        !p.is_empty() && (lower == p || lower.starts_with(&p) || lower.contains(&p))
    })
}

fn is_indexable_source(rel_norm: &str) -> bool {
    let lower = rel_norm.to_ascii_lowercase();
    lower.ends_with(".js")
        || lower.ends_with(".mjs")
        || lower.ends_with(".cjs")
        || lower.ends_with(".jsx")
        || lower.ends_with(".rs")
}

impl RepoIndex {
    /// Atomically persist the current index to `cache_path` with a SHA-256 integrity envelope.
    pub fn save_cache(&self, cache_path: &Path) -> Result<(), ContextError> {
        if let Some(parent) = cache_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let payload_bytes = serde_json::to_vec(&self.files)
            .map_err(|e| ContextError::Parser(format!("cache serialize failed: {e}")))?;
        let env = CacheEnvelope {
            schema_version: CACHE_SCHEMA_VERSION,
            payload_sha256: sha256_hex(&payload_bytes),
            files: self.files.clone(),
        };
        let encoded = serde_json::to_vec(&env)
            .map_err(|e| ContextError::Parser(format!("cache envelope serialize failed: {e}")))?;

        let tmp_name = format!(
            ".{}.tmp.{}",
            cache_path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| "axon-cache".into()),
            std::process::id()
        );
        let tmp_path = cache_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .join(tmp_name);
        fs::write(&tmp_path, encoded)?;
        fs::rename(&tmp_path, cache_path)?;
        Ok(())
    }

    /// Load and strictly validate a persistent index cache. Rejects bad JSON, schema mismatch,
    /// envelope digest mismatch, or per-file SHA-256/path inconsistencies.
    pub fn load_cache(cache_path: &Path) -> Result<Self, ContextError> {
        let raw = fs::read(cache_path)?;
        let env: CacheEnvelope = serde_json::from_slice(&raw)
            .map_err(|e| ContextError::CorruptCache(format!("invalid cache JSON: {e}")))?;
        if env.schema_version != CACHE_SCHEMA_VERSION {
            return Err(ContextError::CorruptCache(format!(
                "unsupported cache schema version {} (expected {})",
                env.schema_version, CACHE_SCHEMA_VERSION
            )));
        }
        let payload_bytes = serde_json::to_vec(&env.files)
            .map_err(|e| ContextError::CorruptCache(format!("re-serialize failed: {e}")))?;
        let actual_sha = sha256_hex(&payload_bytes);
        if actual_sha != env.payload_sha256 {
            return Err(ContextError::CorruptCache(format!(
                "envelope sha256 mismatch: expected {}, got {actual_sha}",
                env.payload_sha256
            )));
        }
        for (key, fi) in &env.files {
            validate_relative_path(key).map_err(|r| {
                ContextError::CorruptCache(format!("unsafe cached path `{key}`: {r}"))
            })?;
            if fi.path != *key {
                return Err(ContextError::CorruptCache(format!(
                    "mismatched entry path `{}` for key `{key}`",
                    fi.path
                )));
            }
            let file_sha = sha256_hex(fi.raw_source.as_bytes());
            if file_sha != fi.content_sha256 {
                return Err(ContextError::CorruptCache(format!(
                    "per-file sha256 mismatch for `{key}`: expected {}, got {file_sha}",
                    fi.content_sha256
                )));
            }
        }
        Ok(Self {
            files: env.files,
            cache_hits: 0,
            cache_invalidations: 0,
        })
    }

    /// Load a cache file if valid, or fall back cleanly to an empty index when missing/corrupt.
    pub fn load_cache_or_rebuild(cache_path: &Path) -> CacheLoadOutcome {
        if !cache_path.exists() {
            return CacheLoadOutcome {
                index: Self::new(),
                loaded_from_cache: false,
                rebuilt_from_corrupt: false,
                reason: Some("cache file absent".into()),
            };
        }
        match Self::load_cache(cache_path) {
            Ok(index) => CacheLoadOutcome {
                index,
                loaded_from_cache: true,
                rebuilt_from_corrupt: false,
                reason: None,
            },
            Err(err) => CacheLoadOutcome {
                index: Self::new(),
                loaded_from_cache: false,
                rebuilt_from_corrupt: true,
                reason: Some(err.to_string()),
            },
        }
    }

    /// Synchronize the index directly against a live repository directory.
    /// Handles branch switches, renames, deletions, and uncommitted edits while fencing paths
    /// inside `root` and excluding hidden tests / `referenceSolution` / symlinks.
    pub fn sync_repo_dir(
        &mut self,
        root: &Path,
        exclude_patterns: &[String],
    ) -> Result<SyncStats, ContextError> {
        let t0 = Instant::now();
        let canon_root = root.canonicalize()?;
        let mut seen_paths = BTreeSet::new();
        let mut stats = SyncStats {
            scanned: 0,
            cache_hits: 0,
            updated: 0,
            removed: 0,
            excluded: 0,
            elapsed_ms: 0,
        };

        sync_walk(
            self,
            &canon_root,
            root,
            exclude_patterns,
            &mut seen_paths,
            &mut stats,
        )?;

        let stale: Vec<String> = self
            .files
            .keys()
            .filter(|k| !seen_paths.contains(*k))
            .cloned()
            .collect();
        for key in stale {
            if self.remove_file(&key) {
                stats.removed += 1;
            }
        }
        stats.elapsed_ms = t0.elapsed().as_millis() as u64;
        Ok(stats)
    }
}

fn sync_walk(
    index: &mut RepoIndex,
    canon_root: &Path,
    dir: &Path,
    excludes: &[String],
    seen_paths: &mut BTreeSet<String>,
    stats: &mut SyncStats,
) -> Result<(), ContextError> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name == ".git" || name == "node_modules" || name == "target" {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            stats.excluded += 1;
            continue;
        }
        let canon_entry = path.canonicalize()?;
        if !canon_entry.starts_with(canon_root) {
            return Err(ContextError::FenceViolation(format!(
                "entry `{}` resolved outside repo root `{}`",
                path.display(),
                canon_root.display()
            )));
        }
        let rel = canon_entry
            .strip_prefix(canon_root)
            .map_err(|e| ContextError::FenceViolation(e.to_string()))?
            .to_string_lossy()
            .replace('\\', "/");

        if is_excluded_path(&rel, excludes) {
            stats.excluded += 1;
            continue;
        }
        if meta.is_dir() {
            sync_walk(index, canon_root, &path, excludes, seen_paths, stats)?;
        } else if meta.is_file() && is_indexable_source(&rel) {
            if validate_relative_path(&rel).is_err() {
                stats.excluded += 1;
                continue;
            }
            stats.scanned += 1;
            let content = fs::read_to_string(&path)?;
            let changed = index.upsert_file(&rel, &content)?;
            if changed {
                stats.updated += 1;
            } else {
                stats.cache_hits += 1;
            }
            seen_paths.insert(rel);
        }
    }
    Ok(())
}
