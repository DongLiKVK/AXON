//! Automatic pre-write snapshot backups and verified rollback for `axon setup`.

use std::collections::BTreeSet;
use std::env;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axon_core::sha256_hex;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use uuid::Uuid;

/// One file captured before `axon setup` mutates it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotEntry {
    pub target_path: String,
    pub existed: bool,
    pub backup_rel_path: Option<String>,
    pub sha256_before: Option<String>,
}

/// Manifest persisted per `axon setup` invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetupSnapshotManifest {
    pub snapshot_id: String,
    pub host: String,
    pub created_at_ms: u64,
    pub entries: Vec<SnapshotEntry>,
}

/// Outcome returned by [`rollback_snapshot`] / [`rollback_snapshot_from_root`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RollbackReport {
    pub ok: bool,
    pub snapshot_id: String,
    pub host: String,
    pub restored_files: Vec<String>,
    pub removed_files: Vec<String>,
}

/// Resolve snapshot directory (`AXON_SETUP_SNAPSHOT_DIR` override or `~/.axon-rs/setup-snapshots`).
pub fn resolve_snapshot_root() -> Result<PathBuf, String> {
    if let Ok(val) = env::var("AXON_SETUP_SNAPSHOT_DIR") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed));
        }
    }
    let home = env::var_os("USERPROFILE")
        .or_else(|| env::var_os("HOME"))
        .map(PathBuf::from)
        .ok_or_else(|| "cannot resolve home directory for setup snapshots".to_string())?;
    Ok(home.join(".axon-rs").join("setup-snapshots"))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = target
        .parent()
        .ok_or_else(|| format!("target path has no parent: '{}'", target.display()))?;
    fs::create_dir_all(parent)
        .map_err(|e| format!("failed creating parent dir '{}': {e}", parent.display()))?;
    let mut tmp = NamedTempFile::new_in(parent)
        .map_err(|e| format!("failed creating temp file in '{}': {e}", parent.display()))?;
    tmp.write_all(bytes)
        .and_then(|()| tmp.flush())
        .map_err(|e| format!("failed writing temp file: {e}"))?;
    let file: File = tmp.as_file().try_clone().map_err(|e| e.to_string())?;
    let _ = file.sync_all();
    tmp.persist(target)
        .map_err(|e| format!("failed persisting '{}': {}", target.display(), e.error))?;
    Ok(())
}

/// Records original regular-file bytes before `axon setup` mutates or creates them.
pub struct SnapshotRecorder {
    snapshot_dir: PathBuf,
    manifest: SetupSnapshotManifest,
    seen: BTreeSet<String>,
}

impl SnapshotRecorder {
    pub fn new(host: &str) -> Result<Self, String> {
        let root = resolve_snapshot_root()?;
        Self::with_root(&root, host)
    }

    pub fn with_root(root: &Path, host: &str) -> Result<Self, String> {
        let ts = now_ms();
        let short = &Uuid::new_v4().simple().to_string()[..8];
        let snapshot_id = format!("snap_{ts}_{host}_{short}");
        let snapshot_dir = root.join(&snapshot_id);
        Ok(Self {
            snapshot_dir,
            manifest: SetupSnapshotManifest {
                snapshot_id,
                host: host.to_string(),
                created_at_ms: ts,
                entries: Vec::new(),
            },
            seen: BTreeSet::new(),
        })
    }

    /// Capture the pre-mutation state of `target` once (deduplicating repeated writes).
    pub fn record_before_write(&mut self, target: &Path) -> Result<(), String> {
        let key = target.to_string_lossy().into_owned();
        if !self.seen.insert(key.clone()) {
            return Ok(());
        }
        match fs::symlink_metadata(target) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                self.manifest.entries.push(SnapshotEntry {
                    target_path: key,
                    existed: false,
                    backup_rel_path: None,
                    sha256_before: None,
                });
                Ok(())
            }
            Err(err) => Err(format!(
                "failed inspecting '{}' before snapshot: {err}",
                target.display()
            )),
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_file() {
                    return Err(format!(
                        "refusing to snapshot non-regular or symlink path '{}'",
                        target.display()
                    ));
                }
                let bytes = fs::read(target).map_err(|e| {
                    format!("failed reading '{}' for snapshot: {e}", target.display())
                })?;
                let digest = sha256_hex(&bytes);
                let rel = format!("files/{}.bak", self.manifest.entries.len());
                let dest = self.snapshot_dir.join(&rel);
                write_atomic(&dest, &bytes)?;
                self.manifest.entries.push(SnapshotEntry {
                    target_path: key,
                    existed: true,
                    backup_rel_path: Some(rel),
                    sha256_before: Some(digest),
                });
                Ok(())
            }
        }
    }

    /// Persist `manifest.json` if at least one file was recorded.
    pub fn finalize(self) -> Result<Option<SetupSnapshotManifest>, String> {
        if self.manifest.entries.is_empty() {
            return Ok(None);
        }
        let body = serde_json::to_vec_pretty(&self.manifest)
            .map_err(|e| format!("failed serializing snapshot manifest: {e}"))?;
        write_atomic(&self.snapshot_dir.join("manifest.json"), &body)?;
        Ok(Some(self.manifest))
    }
}

/// List stored snapshots sorted newest-first, optionally filtered by `host`.
pub fn list_snapshots_from_root(
    root: &Path,
    host: Option<&str>,
) -> Result<Vec<SetupSnapshotManifest>, String> {
    if !root.is_dir() {
        return Ok(Vec::new());
    }
    let mut manifests = Vec::new();
    let entries = fs::read_dir(root)
        .map_err(|e| format!("failed reading snapshot dir '{}': {e}", root.display()))?;
    for entry in entries.flatten() {
        let mpath = entry.path().join("manifest.json");
        if !mpath.is_file() {
            continue;
        }
        let Ok(raw) = fs::read(&mpath) else {
            continue;
        };
        let Ok(manifest) = serde_json::from_slice::<SetupSnapshotManifest>(&raw) else {
            continue;
        };
        if let Some(h) = host
            && manifest.host != h
        {
            continue;
        }
        manifests.push(manifest);
    }
    manifests.sort_by(|a, b| {
        b.created_at_ms
            .cmp(&a.created_at_ms)
            .then_with(|| b.snapshot_id.cmp(&a.snapshot_id))
    });
    Ok(manifests)
}

pub fn list_snapshots(host: Option<&str>) -> Result<Vec<SetupSnapshotManifest>, String> {
    let root = resolve_snapshot_root()?;
    list_snapshots_from_root(&root, host)
}

/// Restore a snapshot from the default snapshot directory.
pub fn rollback_snapshot(
    host: Option<&str>,
    snapshot_id: Option<&str>,
) -> Result<RollbackReport, String> {
    let root = resolve_snapshot_root()?;
    rollback_snapshot_from_root(&root, host, snapshot_id)
}

/// Restore a specific snapshot (or latest matching `host`) from `root`, verifying SHA-256 digests.
pub fn rollback_snapshot_from_root(
    root: &Path,
    host: Option<&str>,
    snapshot_id: Option<&str>,
) -> Result<RollbackReport, String> {
    let manifests = list_snapshots_from_root(root, host)?;
    let manifest = if let Some(id) = snapshot_id {
        manifests
            .into_iter()
            .find(|m| m.snapshot_id == id)
            .ok_or_else(|| format!("setup snapshot '{id}' not found"))?
    } else {
        manifests
            .into_iter()
            .next()
            .ok_or_else(|| "no setup snapshots available to rollback".to_string())?
    };

    let snap_dir = root.join(&manifest.snapshot_id);
    let mut restored_files = Vec::new();
    let mut removed_files = Vec::new();

    for entry in manifest.entries.iter().rev() {
        let target = PathBuf::from(&entry.target_path);
        if entry.existed {
            let rel = entry.backup_rel_path.as_deref().ok_or_else(|| {
                format!(
                    "snapshot missing backup_rel_path for '{}'",
                    entry.target_path
                )
            })?;
            let bak_path = snap_dir.join(rel);
            let bytes = fs::read(&bak_path)
                .map_err(|e| format!("failed reading backup '{}': {e}", bak_path.display()))?;
            if let Some(expected_sha) = entry.sha256_before.as_deref() {
                let actual_sha = sha256_hex(&bytes);
                if actual_sha != expected_sha {
                    return Err(format!(
                        "snapshot integrity check failed for '{}': expected {expected_sha}, got {actual_sha}",
                        entry.target_path
                    ));
                }
            }
            if let Ok(meta) = fs::symlink_metadata(&target)
                && (meta.file_type().is_symlink() || !meta.is_file())
            {
                return Err(format!(
                    "refusing to rollback over non-regular or symlink '{}'",
                    target.display()
                ));
            }
            write_atomic(&target, &bytes)?;
            restored_files.push(entry.target_path.clone());
        } else if let Ok(meta) = fs::symlink_metadata(&target) {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(format!(
                    "refusing to delete non-regular or symlink '{}'",
                    target.display()
                ));
            }
            fs::remove_file(&target)
                .map_err(|e| format!("failed removing '{}': {e}", target.display()))?;
            removed_files.push(entry.target_path.clone());
        }
    }

    Ok(RollbackReport {
        ok: true,
        snapshot_id: manifest.snapshot_id,
        host: manifest.host,
        restored_files,
        removed_files,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn snapshot_dedups_restores_and_removes_created_files() {
        let tmp = TempDir::new().unwrap();
        let snap_root = tmp.path().join("snaps");
        let existing = tmp.path().join("hooks.json");
        let created = tmp.path().join("new_rules.md");
        fs::write(&existing, b"original-bytes").unwrap();

        let mut rec = SnapshotRecorder::with_root(&snap_root, "claude").unwrap();
        rec.record_before_write(&existing).unwrap();
        fs::write(&existing, b"mutated-1").unwrap();
        // Repeated record must keep original-bytes.
        rec.record_before_write(&existing).unwrap();
        rec.record_before_write(&created).unwrap();
        fs::write(&created, b"created-by-setup").unwrap();
        let manifest = rec.finalize().unwrap().unwrap();
        assert_eq!(manifest.entries.len(), 2);

        let report =
            rollback_snapshot_from_root(&snap_root, Some("claude"), Some(&manifest.snapshot_id))
                .unwrap();
        assert!(report.ok);
        assert_eq!(fs::read(&existing).unwrap(), b"original-bytes");
        assert!(!created.exists());
    }

    #[test]
    fn rollback_rejects_tampered_backup_sha256() {
        let tmp = TempDir::new().unwrap();
        let snap_root = tmp.path().join("snaps");
        let target = tmp.path().join("settings.json");
        fs::write(&target, b"safe").unwrap();

        let mut rec = SnapshotRecorder::with_root(&snap_root, "codex").unwrap();
        rec.record_before_write(&target).unwrap();
        let manifest = rec.finalize().unwrap().unwrap();

        let bak = snap_root
            .join(&manifest.snapshot_id)
            .join(manifest.entries[0].backup_rel_path.as_ref().unwrap());
        fs::write(&bak, b"tampered").unwrap();

        let err =
            rollback_snapshot_from_root(&snap_root, Some("codex"), Some(&manifest.snapshot_id))
                .unwrap_err();
        assert!(err.contains("integrity check failed"), "{err}");
    }
}
