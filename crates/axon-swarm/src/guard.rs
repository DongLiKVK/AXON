//! Host-side checks run before the first write, even for trusted library callers.
use crate::{SwarmError, WorkerSpec, dag::norm_ci};
use std::{collections::BTreeSet, fs, path::Path};

pub fn validate_candidate_path(raw: &str) -> Result<(), SwarmError> {
    axon_bench::validate_relative_path(raw).map_err(SwarmError::Invariant)?;
    if raw.contains(['\\', '~', '*', '?', '"', '<', '>', '|'])
        || axon_bench::sandbox::private_path(raw)
        || raw.split('/').any(|part| {
            let name = part.to_ascii_lowercase();
            part.starts_with('.')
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
    let tests: BTreeSet<_> = workers
        .iter()
        .flat_map(|w| &w.unit_tests)
        .chain(post)
        .map(|s| norm_ci(s))
        .collect();
    let mut ids = BTreeSet::new();
    for w in workers {
        let id = &w.task.task_id;
        if id.is_empty()
            || id.len() > 80
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            || !ids.insert(norm_ci(id))
        {
            return Err(SwarmError::Invariant(format!(
                "unsafe or duplicate worker id {id}"
            )));
        }
        for file in &w.task.owned_files {
            validate_candidate_path(file)?;
        }
        let mut seen = BTreeSet::new();
        for (rel, _) in &w.edits {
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
        }
    }
    Ok(())
}

pub(crate) fn write_edits(root: &Path, worker: &WorkerSpec) -> Result<(), SwarmError> {
    for (rel, content) in &worker.edits {
        let mut path = root.to_path_buf();
        let mut parts = rel.split('/').peekable();
        while let Some(part) = parts.next() {
            path.push(part);
            match path.symlink_metadata() {
                Ok(meta) => {
                    #[cfg(windows)]
                    let linked =
                        std::os::windows::fs::MetadataExt::file_attributes(&meta) & 0x400 != 0;
                    #[cfg(not(windows))]
                    let linked = meta.is_symlink();
                    if linked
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
        let mut staged = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
        std::io::Write::write_all(&mut staged, content.as_bytes())?;
        staged.persist(&path).map_err(|e| e.error)?;
    }
    Ok(())
}
