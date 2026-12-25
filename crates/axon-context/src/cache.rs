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
    if rel_norm.trim().is_empty() {
        return true;
    }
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
        let p = pat.trim().replace('\\', "/").to_ascii_lowercase();
        !p.is_empty() && (lower == p || lower.starts_with(&p) || lower.contains(&p))
    })
}

fn normalize_cache_prefix(prefix: &str) -> Option<String> {
    let mut norm = prefix.trim().replace('\\', "/");
    while let Some(stripped) = norm.strip_prefix("./") {
        norm = stripped.to_string();
    }
    let trimmed = norm.trim_matches('/');
    if trimmed.is_empty() || trimmed == "." {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn path_matches_prefix(path: &str, normalized_prefix: &str) -> bool {
    path.strip_prefix(normalized_prefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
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
        if raw.iter().all(|b| b.is_ascii_whitespace()) {
            return Err(ContextError::CorruptCache(
                "empty or whitespace-only cache file".into(),
            ));
        }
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
            if key.trim().is_empty() {
                return Err(ContextError::CorruptCache(format!(
                    "unsafe cached path `{key}`: path must not be empty or whitespace-only"
                )));
            }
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

    /// Compute a deterministic SHA-256 fingerprint over all cached files matching `prefix`.
    ///
    /// Empty or whitespace-only prefixes normalize to the canonical root prefix (all entries).
    pub fn prefix_fingerprint(&self, prefix: &str) -> String {
        let norm_prefix = normalize_cache_prefix(prefix);
        let mut buf = String::new();
        buf.push_str(norm_prefix.as_deref().unwrap_or(""));
        buf.push('\0');
        for (path, fi) in &self.files {
            let matched = match norm_prefix.as_deref() {
                None => true,
                Some(p) => path_matches_prefix(path, p),
            };
            if matched {
                use std::fmt::Write as _;
                let _ = writeln!(&mut buf, "{}:{}\0{}", path.len(), path, fi.content_sha256);
            }
        }
        sha256_hex(buf.as_bytes())
    }

    /// Deterministically evict all cached entries matching `prefix` in canonical key order.
    ///
    /// Fails closed as a no-op on empty or whitespace-only prefixes so callers cannot
    /// accidentally wipe the entire index.
    pub fn evict_prefix(&mut self, prefix: &str) -> Vec<String> {
        let Some(norm_prefix) = normalize_cache_prefix(prefix) else {
            return Vec::new();
        };
        let to_evict: Vec<String> = self
            .files
            .keys()
            .filter(|k| path_matches_prefix(k, &norm_prefix))
            .cloned()
            .collect();
        let mut evicted = Vec::with_capacity(to_evict.len());
        for key in to_evict {
            if self.remove_file(&key) {
                evicted.push(key);
            }
        }
        evicted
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
    let mut entries = fs::read_dir(dir)?.collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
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

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn cache_prefix_fingerprint_is_deterministic_on_empty_and_whitespace_inputs() {
        let empty = RepoIndex::new();
        let fp_empty = empty.prefix_fingerprint("");
        assert_eq!(fp_empty.len(), 64);
        assert_eq!(fp_empty, empty.prefix_fingerprint("   "));
        assert_eq!(fp_empty, empty.prefix_fingerprint("\t\r\n"));
        assert_eq!(fp_empty, empty.prefix_fingerprint(" ./ "));

        let mut fwd = RepoIndex::new();
        fwd.upsert_file("src/empty.rs", "").unwrap();
        fwd.upsert_file("src/ws.rs", "   \n\t  ").unwrap();
        fwd.upsert_file("src2/other.rs", "pub fn other() {}\n")
            .unwrap();

        let mut rev = RepoIndex::new();
        rev.upsert_file("src2/other.rs", "pub fn other() {}\n")
            .unwrap();
        rev.upsert_file("src/ws.rs", "   \n\t  ").unwrap();
        rev.upsert_file("src/empty.rs", "").unwrap();

        assert_eq!(fwd.prefix_fingerprint(""), rev.prefix_fingerprint("   "));
        assert_eq!(
            fwd.prefix_fingerprint("src"),
            rev.prefix_fingerprint("  ./src\\  ")
        );
        assert_ne!(
            fwd.prefix_fingerprint("src"),
            fwd.prefix_fingerprint("src2")
        );
        assert_ne!(fwd.prefix_fingerprint("src"), fwd.prefix_fingerprint(""));
    }

    #[test]
    fn cache_evict_prefix_is_deterministic_and_noop_on_empty_or_whitespace_inputs() {
        let mut idx = RepoIndex::new();
        idx.upsert_file("src/b.rs", "pub fn b() {}\n").unwrap();
        idx.upsert_file("src/a.rs", "   ").unwrap();
        idx.upsert_file("src2/c.rs", "").unwrap();
        let inv_before = idx.cache_invalidations;

        assert!(idx.evict_prefix("").is_empty());
        assert!(idx.evict_prefix("   ").is_empty());
        assert!(idx.evict_prefix("\t\n").is_empty());
        assert!(idx.evict_prefix("./").is_empty());
        assert_eq!(idx.files.len(), 3);
        assert_eq!(idx.cache_invalidations, inv_before);

        let evicted = idx.evict_prefix("  ./src/  ");
        assert_eq!(
            evicted,
            vec!["src/a.rs".to_string(), "src/b.rs".to_string()]
        );
        assert_eq!(idx.files.len(), 1);
        assert!(idx.files.contains_key("src2/c.rs"));
    }

    #[test]
    fn cache_rejects_empty_or_whitespace_envelopes_keys_and_ignores_whitespace_excludes() {
        let tmp = TempDir::new().unwrap();
        let cache = tmp.path().join("cache.json");

        for raw in ["", "   \n\t  "] {
            fs::write(&cache, raw).unwrap();
            assert!(matches!(
                RepoIndex::load_cache(&cache),
                Err(ContextError::CorruptCache(_))
            ));
            let outcome = RepoIndex::load_cache_or_rebuild(&cache);
            assert!(!outcome.loaded_from_cache);
            assert!(outcome.rebuilt_from_corrupt);
            assert!(outcome.index.files.is_empty());
        }

        // Crafted cache envelope with a whitespace-only key must be rejected.
        let mut files = BTreeMap::new();
        let ws_key = "   ".to_string();
        files.insert(
            ws_key.clone(),
            FileIndex {
                path: ws_key,
                language: crate::index::SourceLanguage::Rust,
                content_sha256: sha256_hex(b""),
                raw_source: String::new(),
                imports: Vec::new(),
                side_effect_imports: Vec::new(),
                mod_decls: Vec::new(),
                symbols: BTreeMap::new(),
            },
        );
        let payload_bytes = serde_json::to_vec(&files).unwrap();
        let env = CacheEnvelope {
            schema_version: CACHE_SCHEMA_VERSION,
            payload_sha256: sha256_hex(&payload_bytes),
            files,
        };
        fs::write(&cache, serde_json::to_vec(&env).unwrap()).unwrap();
        assert!(matches!(
            RepoIndex::load_cache(&cache),
            Err(ContextError::CorruptCache(_))
        ));

        // Empty/whitespace paths are excluded; whitespace-only custom excludes are ignored.
        assert!(is_excluded_path("", &[]));
        assert!(is_excluded_path("   ", &[]));
        assert!(!is_excluded_path(
            "src/my file.rs",
            &[String::new(), "   ".into(), "\t".into()]
        ));

        // Empty/whitespace files sync cleanly and evict deterministically when removed.
        let repo = tmp.path().join("repo");
        fs::create_dir_all(repo.join("src")).unwrap();
        fs::write(repo.join("src/empty.rs"), "").unwrap();
        fs::write(repo.join("src/spaces.rs"), "   \n").unwrap();

        let mut idx = RepoIndex::new();
        let s1 = idx
            .sync_repo_dir(&repo, &[String::new(), "   ".into()])
            .unwrap();
        assert_eq!(s1.scanned, 2);
        assert_eq!(s1.updated, 2);
        let fp1 = idx.prefix_fingerprint("src");

        let s2 = idx.sync_repo_dir(&repo, &[]).unwrap();
        assert_eq!(s2.cache_hits, 2);
        assert_eq!(s2.updated, 0);
        assert_eq!(idx.prefix_fingerprint("src"), fp1);

        fs::remove_file(repo.join("src/empty.rs")).unwrap();
        fs::remove_file(repo.join("src/spaces.rs")).unwrap();
        let s3 = idx.sync_repo_dir(&repo, &[]).unwrap();
        assert_eq!(s3.removed, 2);
        assert!(idx.files.is_empty());
        assert_ne!(idx.prefix_fingerprint("src"), fp1);
    }
}
