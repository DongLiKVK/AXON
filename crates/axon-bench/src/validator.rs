//! Security and structural validation for benchmark tasks and sandboxed temp-dir writes.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::schema::BenchTask;

/// Locatable validation failure pointing at a specific task, field, and optional file path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("task `{task_id}` field `{field}`{}: {reason}", path.as_deref().map(|p| format!(" path `{p}`")).unwrap_or_default())]
pub struct ValidationError {
    pub task_id: String,
    pub field: String,
    pub path: Option<String>,
    pub reason: String,
}

impl ValidationError {
    fn new(
        task_id: impl Into<String>,
        field: impl Into<String>,
        path: Option<String>,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            task_id: task_id.into(),
            field: field.into(),
            path,
            reason: reason.into(),
        }
    }
}

/// Validate a batch of benchmark tasks for schema completeness, unique IDs, safe paths, and test integrity.
pub fn validate_tasks(tasks: &[BenchTask]) -> Result<(), Vec<ValidationError>> {
    let mut errors = Vec::new();
    let mut seen_ids = BTreeSet::new();

    for (idx, task) in tasks.iter().enumerate() {
        let tid = if task.id.trim().is_empty() {
            format!("<index:{idx}>")
        } else {
            task.id.clone()
        };

        if task.id.trim().is_empty() {
            errors.push(ValidationError::new(
                &tid,
                "id",
                None,
                "task id must not be empty",
            ));
        } else if !seen_ids.insert(task.id.clone()) {
            errors.push(ValidationError::new(
                &tid,
                "id",
                None,
                "duplicate task id in suite",
            ));
        }
        if task.prompt.trim().is_empty() {
            errors.push(ValidationError::new(
                &tid,
                "prompt",
                None,
                "prompt must not be empty",
            ));
        }
        if task.files.is_empty() {
            errors.push(ValidationError::new(
                &tid,
                "files",
                None,
                "starter files map must not be empty",
            ));
        }
        if task.tests.is_empty() {
            errors.push(ValidationError::new(
                &tid,
                "tests",
                None,
                "tests map must not be empty",
            ));
        }
        if task.reference_solution.is_empty() {
            errors.push(ValidationError::new(
                &tid,
                "referenceSolution",
                None,
                "referenceSolution map must not be empty",
            ));
        }

        let mut test_keys_ci = BTreeSet::new();
        for rel in task.tests.keys() {
            if let Err(reason) = validate_relative_path(rel) {
                errors.push(ValidationError::new(
                    &tid,
                    "tests",
                    Some(rel.clone()),
                    reason,
                ));
            } else {
                let norm = normalize_ci(rel);
                if !test_keys_ci.insert(norm) {
                    errors.push(ValidationError::new(
                        &tid,
                        "tests",
                        Some(rel.clone()),
                        "case-insensitive duplicate test path",
                    ));
                }
            }
        }

        validate_code_map(&tid, "files", &task.files, &test_keys_ci, &mut errors);
        validate_code_map(
            &tid,
            "referenceSolution",
            &task.reference_solution,
            &test_keys_ci,
            &mut errors,
        );
        if !task.experience_entries.is_empty()
            && let Err(leaks) = crate::leak_guard::check_experience_leakage(
                task,
                &task.experience_entries,
                &crate::leak_guard::BaselineGuardPolicy::default(),
            )
        {
            for leak in leaks {
                errors.push(ValidationError::new(
                    &tid,
                    "experienceEntries",
                    Some(leak.entry_id),
                    format!(
                        "anti-leakage guard rejected {:?}: {}",
                        leak.kind, leak.reason
                    ),
                ));
            }
        }
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

fn validate_code_map(
    task_id: &str,
    field: &str,
    map: &BTreeMap<String, String>,
    test_keys_ci: &BTreeSet<String>,
    errors: &mut Vec<ValidationError>,
) {
    let mut seen_ci = BTreeSet::new();
    for rel in map.keys() {
        if let Err(reason) = validate_relative_path(rel) {
            errors.push(ValidationError::new(
                task_id,
                field,
                Some(rel.clone()),
                reason,
            ));
            continue;
        }
        let norm = normalize_ci(rel);
        if !seen_ci.insert(norm.clone()) {
            errors.push(ValidationError::new(
                task_id,
                field,
                Some(rel.clone()),
                "case-insensitive duplicate file path",
            ));
        }
        if test_keys_ci.contains(&norm) {
            errors.push(ValidationError::new(
                task_id,
                field,
                Some(rel.clone()),
                "code file overlaps with acceptance test path (overwriting tests is forbidden)",
            ));
        }
    }
}

/// Strictly validate a relative file path against traversal, absolute paths, drive prefixes,
/// Windows reserved names, control bytes, and empty segments.
pub fn validate_relative_path(raw: &str) -> Result<PathBuf, String> {
    if raw.is_empty() {
        return Err("path must not be empty".into());
    }
    if raw.contains('\0') {
        return Err("path must not contain NUL byte".into());
    }
    if raw.chars().any(|c| c.is_control()) {
        return Err("path must not contain control characters".into());
    }
    if raw.starts_with('/') || raw.starts_with('\\') {
        return Err("absolute or rooted path is forbidden".into());
    }
    if raw.len() >= 2 && raw.as_bytes()[1] == b':' && raw.as_bytes()[0].is_ascii_alphabetic() {
        return Err("Windows drive-letter prefix is forbidden".into());
    }
    if raw.contains(':') {
        return Err("colon (ADS or drive prefix) is forbidden in relative path".into());
    }

    let unified = raw.replace('\\', "/");
    if unified.ends_with('/') {
        return Err("path must refer to a file, not a directory".into());
    }

    let mut clean = PathBuf::new();
    for seg in unified.split('/') {
        if seg.is_empty() {
            return Err("path contains empty segment".into());
        }
        if seg == "." || seg == ".." {
            return Err(format!(
                "path contains forbidden navigation segment `{seg}`"
            ));
        }
        if seg.ends_with('.') || seg.ends_with(' ') {
            return Err(format!(
                "path segment `{seg}` must not end with dot or space (Windows compatibility)"
            ));
        }
        if is_windows_reserved_name(seg) {
            return Err(format!(
                "path segment `{seg}` is a Windows reserved device name"
            ));
        }
        clean.push(seg);
    }

    for comp in clean.components() {
        match comp {
            Component::Normal(_) => {}
            other => return Err(format!("path contains disallowed component: {other:?}")),
        }
    }

    Ok(clean)
}

fn normalize_ci(raw: &str) -> String {
    raw.replace('\\', "/").to_ascii_lowercase()
}

fn is_windows_reserved_name(seg: &str) -> bool {
    let stem = seg.split('.').next().unwrap_or(seg).to_ascii_uppercase();
    matches!(
        stem.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

/// Write `files` strictly inside `root`, rejecting traversal, pre-existing symlinks,
/// and any path that resolves outside `root`.
pub fn safe_write_files(root: &Path, files: &BTreeMap<String, String>) -> Result<(), String> {
    let canon_root = root
        .canonicalize()
        .map_err(|e| format!("failed to canonicalize sandbox root: {e}"))?;

    for (rel, content) in files {
        let rel_path = validate_relative_path(rel)?;
        let mut cursor = root.to_path_buf();

        let comps: Vec<_> = rel_path.components().collect();
        for (idx, comp) in comps.iter().enumerate() {
            let Component::Normal(name) = comp else {
                return Err(format!("unexpected path component in `{rel}`"));
            };
            cursor.push(name);
            let is_leaf = idx + 1 == comps.len();

            if let Ok(meta) = fs::symlink_metadata(&cursor) {
                if meta.file_type().is_symlink() {
                    return Err(format!("symlink escape detected at `{}`", cursor.display()));
                }
                if !is_leaf && !meta.is_dir() {
                    return Err(format!(
                        "parent path component `{}` is not a directory",
                        cursor.display()
                    ));
                }
            } else if !is_leaf {
                fs::create_dir(&cursor)
                    .map_err(|e| format!("failed to create dir `{}`: {e}", cursor.display()))?;
                let canon_dir = cursor.canonicalize().map_err(|e| {
                    format!("failed to canonicalize dir `{}`: {e}", cursor.display())
                })?;
                if !canon_dir.starts_with(&canon_root) {
                    return Err(format!(
                        "directory `{}` escaped sandbox root",
                        cursor.display()
                    ));
                }
            }
        }

        // Verify existing parent resolves strictly inside sandbox root before writing.
        if let Some(parent) = cursor.parent() {
            let canon_parent = parent.canonicalize().map_err(|e| {
                format!("failed to canonicalize parent `{}`: {e}", parent.display())
            })?;
            if !canon_parent.starts_with(&canon_root) {
                return Err(format!("target parent escaped sandbox root for `{rel}`"));
            }
        }
        fs::write(&cursor, content)
            .map_err(|e| format!("failed to write `{}`: {e}", cursor.display()))?;
    }
    Ok(())
}
