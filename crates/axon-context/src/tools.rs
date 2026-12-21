//! Sandboxed native repository tools reusing `axon-bench` path validation.

use std::fs;
use std::path::Path;

use axon_bench::validate_relative_path;
use serde::{Deserialize, Serialize};

use crate::index::{ContextError, RepoIndex};

/// Deterministic symbol search hit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SymbolMatch {
    pub file: String,
    pub symbol: String,
    pub exported: bool,
    pub byte_start: usize,
    pub byte_end: usize,
}

/// List repository files deterministically while skipping `.git`, `node_modules`, and `target`.
pub fn list_files(root: &Path) -> Result<Vec<String>, ContextError> {
    let mut out = Vec::new();
    walk_dir(root, root, &mut out)?;
    out.sort();
    Ok(out)
}

fn walk_dir(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<(), ContextError> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if matches!(name_str.as_ref(), ".git" | "node_modules" | "target") {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            walk_dir(root, &path, out)?;
        } else if meta.is_file()
            && let Ok(rel) = path.strip_prefix(root)
        {
            out.push(rel.to_string_lossy().replace('\\', "/"));
        }
    }
    Ok(())
}

/// Safely read 1-based inclusive line slice `[start_line, end_line]` from a file inside `root`.
pub fn read_slice(
    root: &Path,
    rel_path: &str,
    start_line: usize,
    end_line: usize,
) -> Result<String, ContextError> {
    let clean_rel =
        validate_relative_path(rel_path).map_err(|reason| ContextError::InvalidPath {
            path: rel_path.to_string(),
            reason,
        })?;
    let canon_root = root.canonicalize()?;
    let target = root.join(clean_rel);
    let meta = fs::symlink_metadata(&target)?;
    if meta.file_type().is_symlink() {
        return Err(ContextError::InvalidPath {
            path: rel_path.to_string(),
            reason: "symlink traversal forbidden".into(),
        });
    }
    let canon_target = target.canonicalize()?;
    if !canon_target.starts_with(&canon_root) {
        return Err(ContextError::InvalidPath {
            path: rel_path.to_string(),
            reason: "resolved path escapes repository root".into(),
        });
    }
    let content = fs::read_to_string(&canon_target)?;
    let start = start_line.max(1);
    let end = end_line.max(start);
    let lines: Vec<&str> = content
        .lines()
        .enumerate()
        .filter_map(|(idx, line)| {
            let ln = idx + 1;
            if ln >= start && ln <= end {
                Some(line)
            } else {
                None
            }
        })
        .collect();
    Ok(lines.join("\n"))
}

/// Search indexed symbols by case-insensitive substring.
pub fn search_symbol(index: &RepoIndex, needle: &str) -> Vec<SymbolMatch> {
    let q = needle.to_ascii_lowercase();
    let mut hits = Vec::new();
    for (file, fi) in &index.files {
        for sym in fi.symbols.values() {
            if sym.name.to_ascii_lowercase().contains(&q) {
                hits.push(SymbolMatch {
                    file: file.clone(),
                    symbol: sym.name.clone(),
                    exported: sym.exported,
                    byte_start: sym.byte_start,
                    byte_end: sym.byte_end,
                });
            }
        }
    }
    hits
}
