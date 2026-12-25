//! Host-side checks run before the first write, even for trusted library callers.
use crate::{SwarmError, WorkerSpec, dag::norm_ci};
use std::{collections::BTreeSet, fs, path::Path};

const MAX_WORKER_ID_LEN: usize = 80;
const MAX_PATH_LEN: usize = 1024;
const MAX_PATH_DEPTH: usize = 64;
const MAX_EDIT_BYTES_PER_WORKER: usize = 64 * 1024 * 1024;
const MAX_EDIT_BYTES_TOTAL: usize = 256 * 1024 * 1024;

pub(crate) fn checked_limit_sum(values: &[usize], max_limit: usize) -> Result<usize, SwarmError> {
    if max_limit == 0 {
        return Err(SwarmError::Invariant("guard limit must be non-zero".into()));
    }
    let total = values.iter().try_fold(0usize, |acc, &v| {
        acc.checked_add(v)
            .ok_or_else(|| SwarmError::Invariant("guard limit sum overflow".into()))
    })?;
    if total > max_limit {
        return Err(SwarmError::Invariant(format!(
            "guard limit exceeded: {total} > {max_limit}"
        )));
    }
    Ok(total)
}

fn validate_worker_id(id: &str) -> Result<(), SwarmError> {
    if id.is_empty()
        || id.len() > MAX_WORKER_ID_LEN
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(SwarmError::Invariant(format!(
            "unsafe or invalid worker id {id}"
        )));
    }
    Ok(())
}

fn is_symlink_or_reparse(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        std::os::windows::fs::MetadataExt::file_attributes(meta) & 0x400 != 0
    }
    #[cfg(not(windows))]
    {
        meta.is_symlink()
    }
}

pub fn validate_candidate_path(raw: &str) -> Result<(), SwarmError> {
    if raw.len() > MAX_PATH_LEN {
        return Err(SwarmError::Invariant(format!(
            "path exceeds maximum length of {MAX_PATH_LEN} bytes"
        )));
    }
    axon_bench::validate_relative_path(raw).map_err(SwarmError::Invariant)?;
    let depth = raw.split('/').count();
    if depth > MAX_PATH_DEPTH {
        return Err(SwarmError::Invariant(format!(
            "path exceeds maximum depth of {MAX_PATH_DEPTH}: {raw}"
        )));
    }
    if raw.contains(['\\', '~', '*', '?', '"', '<', '>', '|'])
        || axon_bench::sandbox::private_path(raw)
        || raw.split('/').any(|part| {
            let trimmed = part.trim();
            let name = trimmed.to_ascii_lowercase();
            trimmed.starts_with('.')
                || matches!(
                    name.as_str(),
                    "stable" | "backups" | "backup" | "security-policy" | "target"
                )
        })
    {
        return Err(SwarmError::Invariant(format!("protected path {raw}")));
    }
    Ok(())
}

pub(crate) fn validate_writes(workers: &[WorkerSpec], post: &[String]) -> Result<(), SwarmError> {
    if workers.is_empty() {
        return Err(SwarmError::EmptyDag);
    }
    for test_path in post {
        validate_candidate_path(test_path)?;
    }
    let tests: BTreeSet<_> = workers
        .iter()
        .flat_map(|w| &w.unit_tests)
        .chain(post)
        .map(|s| norm_ci(s))
        .collect();
    let mut ids = BTreeSet::new();
    let mut wave_edit_sizes = Vec::with_capacity(workers.len());
    for w in workers {
        let id = &w.task.task_id;
        validate_worker_id(id)?;
        if !ids.insert(norm_ci(id)) {
            return Err(SwarmError::Invariant(format!(
                "unsafe or duplicate worker id {id}"
            )));
        }
        if w.task.budget_unit.trim().is_empty() {
            return Err(SwarmError::Invariant(format!(
                "worker {id} must declare a non-empty budget unit"
            )));
        }
        if w.task.owned_files.is_empty() {
            return Err(SwarmError::EmptyOwnedFiles {
                task_id: id.clone(),
            });
        }
        let mut seen_owned = BTreeSet::new();
        for file in &w.task.owned_files {
            validate_candidate_path(file)?;
            if !seen_owned.insert(norm_ci(file)) {
                return Err(SwarmError::InvalidOwnedPath {
                    task_id: id.clone(),
                    path: file.clone(),
                    reason: format!("duplicate case-insensitive owned path `{file}`"),
                });
            }
        }
        for test_path in &w.unit_tests {
            validate_candidate_path(test_path)?;
        }
        let mut seen = BTreeSet::new();
        let mut worker_edit_sizes = Vec::with_capacity(w.edits.len());
        for (rel, content) in &w.edits {
            validate_candidate_path(rel)?;
            if !w.task.owned_files.contains(rel)
                || tests.contains(&norm_ci(rel))
                || !seen.insert(norm_ci(rel))
            {
                return Err(SwarmError::OwnedFilesViolation {
                    task_id: id.clone(),
                    unexpected_files: vec![rel.clone()],
                });
            }
            worker_edit_sizes.push(content.len());
        }
        let worker_total = checked_limit_sum(&worker_edit_sizes, MAX_EDIT_BYTES_PER_WORKER)?;
        wave_edit_sizes.push(worker_total);
    }
    checked_limit_sum(&wave_edit_sizes, MAX_EDIT_BYTES_TOTAL)?;
    Ok(())
}

pub(crate) fn write_edits(root: &Path, worker: &WorkerSpec) -> Result<(), SwarmError> {
    if root.as_os_str().is_empty() {
        return Err(SwarmError::Invariant(
            "worktree root must not be empty".into(),
        ));
    }
    let root_meta = root.symlink_metadata().map_err(|err| {
        SwarmError::Invariant(format!("invalid worktree root {}: {err}", root.display()))
    })?;
    if is_symlink_or_reparse(&root_meta) || !root_meta.is_dir() {
        return Err(SwarmError::Invariant(format!(
            "unsafe worktree root {}",
            root.display()
        )));
    }

    let id = &worker.task.task_id;
    validate_worker_id(id)?;
    if worker.task.owned_files.is_empty() {
        return Err(SwarmError::EmptyOwnedFiles {
            task_id: id.clone(),
        });
    }
    let mut seen = BTreeSet::new();
    let mut edit_sizes = Vec::with_capacity(worker.edits.len());
    for (rel, content) in &worker.edits {
        validate_candidate_path(rel)?;
        if !worker.task.owned_files.contains(rel) || !seen.insert(norm_ci(rel)) {
            return Err(SwarmError::OwnedFilesViolation {
                task_id: id.clone(),
                unexpected_files: vec![rel.clone()],
            });
        }
        edit_sizes.push(content.len());
    }
    checked_limit_sum(&edit_sizes, MAX_EDIT_BYTES_PER_WORKER)?;

    for (rel, content) in &worker.edits {
        let mut path = root.to_path_buf();
        let mut parts = rel.split('/').peekable();
        while let Some(part) = parts.next() {
            path.push(part);
            match path.symlink_metadata() {
                Ok(meta) => {
                    if is_symlink_or_reparse(&meta)
                        || (if parts.peek().is_some() {
                            !meta.is_dir()
                        } else {
                            !meta.is_file()
                        })
                    {
                        return Err(SwarmError::Invariant(format!(
                            "unsafe worktree entry {rel}"
                        )));
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if parts.peek().is_some() {
                        fs::create_dir(&path)?;
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        // Replace the directory entry. Never truncate a file through a hard link.
        let parent = path.parent().ok_or_else(|| {
            SwarmError::Invariant(format!("missing parent for worktree entry {rel}"))
        })?;
        let mut staged = tempfile::NamedTempFile::new_in(parent)?;
        std::io::Write::write_all(&mut staged, content.as_bytes())?;
        staged.persist(&path).map_err(|e| e.error)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DagTaskSpec;
    use tempfile::TempDir;

    fn make_worker(
        id: &str,
        owned: &[&str],
        edits: &[(&str, &str)],
        unit_tests: &[&str],
    ) -> WorkerSpec {
        WorkerSpec {
            task: DagTaskSpec {
                task_id: id.into(),
                title: format!("task {id}"),
                depends_on: Vec::new(),
                owned_files: owned.iter().map(|s| (*s).to_string()).collect(),
                budget_unit: "units".into(),
                reserve_amount: 10,
            },
            edits: edits
                .iter()
                .map(|(p, c)| ((*p).to_string(), (*c).to_string()))
                .collect(),
            unit_tests: unit_tests.iter().map(|s| (*s).to_string()).collect(),
            actual_cost: 5,
        }
    }

    #[test]
    fn checked_limit_sum_rejects_zero_limit_overflow_and_exceeded_bounds() {
        assert!(matches!(
            checked_limit_sum(&[1], 0),
            Err(SwarmError::Invariant(_))
        ));
        assert!(matches!(
            checked_limit_sum(&[usize::MAX, 1], usize::MAX),
            Err(SwarmError::Invariant(_))
        ));
        assert!(matches!(
            checked_limit_sum(&[6, 5], 10),
            Err(SwarmError::Invariant(_))
        ));
        assert_eq!(checked_limit_sum(&[4, 6], 10).unwrap(), 10);
        assert_eq!(checked_limit_sum(&[], 1).unwrap(), 0);
    }

    #[test]
    fn validate_candidate_path_rejects_boundary_and_protected_paths() {
        let too_long = format!("src/{}.rs", "a".repeat(MAX_PATH_LEN));
        let too_deep = format!("{}file.rs", "d/".repeat(MAX_PATH_DEPTH));
        for bad in [
            "",
            "../escape.rs",
            "src\\win.rs",
            " target/out.rs",
            "src/ .hidden.rs",
            ".git/config",
            "backups/state.json",
            too_long.as_str(),
            too_deep.as_str(),
        ] {
            assert!(
                matches!(validate_candidate_path(bad), Err(SwarmError::Invariant(_))),
                "expected invalid path to be rejected: {bad:?}"
            );
        }
        assert!(validate_candidate_path("src/module/file.rs").is_ok());
    }

    #[test]
    fn validate_writes_rejects_empty_workers_and_invalid_worker_states() {
        assert!(matches!(
            validate_writes(&[], &[]),
            Err(SwarmError::EmptyDag)
        ));

        let empty_owned = make_worker("w1", &[], &[], &[]);
        assert!(matches!(
            validate_writes(&[empty_owned], &[]),
            Err(SwarmError::EmptyOwnedFiles { task_id }) if task_id == "w1"
        ));

        let mut empty_budget = make_worker("w1", &["src/a.rs"], &[("src/a.rs", "ok")], &[]);
        empty_budget.task.budget_unit = "   ".into();
        assert!(matches!(
            validate_writes(&[empty_budget], &[]),
            Err(SwarmError::Invariant(_))
        ));

        let dup_owned_ci = make_worker("w1", &["src/A.rs", "src/a.rs"], &[], &[]);
        assert!(matches!(
            validate_writes(&[dup_owned_ci], &[]),
            Err(SwarmError::InvalidOwnedPath { task_id, .. }) if task_id == "w1"
        ));

        let dup_a = make_worker("Worker-1", &["src/a.rs"], &[("src/a.rs", "1")], &[]);
        let dup_b = make_worker("worker-1", &["src/b.rs"], &[("src/b.rs", "2")], &[]);
        assert!(matches!(
            validate_writes(&[dup_a, dup_b], &[]),
            Err(SwarmError::Invariant(_))
        ));

        let bad_unit_test = make_worker("w1", &["src/a.rs"], &[], &["../evil.test.mjs"]);
        assert!(matches!(
            validate_writes(&[bad_unit_test], &[]),
            Err(SwarmError::Invariant(_))
        ));

        let valid = make_worker("w1", &["src/a.rs"], &[("src/a.rs", "ok")], &[]);
        assert!(matches!(
            validate_writes(
                std::slice::from_ref(&valid),
                &["target/post.test.mjs".into()]
            ),
            Err(SwarmError::Invariant(_))
        ));

        let test_overlap = make_worker(
            "w1",
            &["test/a.test.mjs"],
            &[("test/a.test.mjs", "tamper")],
            &["test/a.test.mjs"],
        );
        assert!(matches!(
            validate_writes(&[test_overlap], &[]),
            Err(SwarmError::OwnedFilesViolation { task_id, .. }) if task_id == "w1"
        ));

        assert!(validate_writes(&[valid], &["test/post.test.mjs".into()]).is_ok());
    }

    #[test]
    fn write_edits_rejects_invalid_root_and_unowned_or_duplicate_edits() {
        let valid = make_worker(
            "w1",
            &["src/nested/a.rs"],
            &[("src/nested/a.rs", "fn main() {}\n")],
            &[],
        );

        assert!(matches!(
            write_edits(Path::new(""), &valid),
            Err(SwarmError::Invariant(_))
        ));

        let tmp = TempDir::new().unwrap();
        let missing = tmp.path().join("does-not-exist");
        assert!(matches!(
            write_edits(&missing, &valid),
            Err(SwarmError::Invariant(_))
        ));

        let file_root = tmp.path().join("not-a-dir");
        fs::write(&file_root, "x").unwrap();
        assert!(matches!(
            write_edits(&file_root, &valid),
            Err(SwarmError::Invariant(_))
        ));

        let unowned = make_worker("w1", &["src/a.rs"], &[("src/b.rs", "nope")], &[]);
        assert!(matches!(
            write_edits(tmp.path(), &unowned),
            Err(SwarmError::OwnedFilesViolation { task_id, .. }) if task_id == "w1"
        ));

        let dup_edits = make_worker(
            "w1",
            &["src/a.rs"],
            &[("src/a.rs", "first"), ("src/a.rs", "second")],
            &[],
        );
        assert!(matches!(
            write_edits(tmp.path(), &dup_edits),
            Err(SwarmError::OwnedFilesViolation { task_id, .. }) if task_id == "w1"
        ));

        write_edits(tmp.path(), &valid).unwrap();
        assert_eq!(
            fs::read_to_string(tmp.path().join("src/nested/a.rs")).unwrap(),
            "fn main() {}\n"
        );
    }
}
