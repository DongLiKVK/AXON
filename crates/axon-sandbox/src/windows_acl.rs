//! Scoped Windows ACL capture, revocation, and explicit SID-absence verification for LPAC.
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::os::windows::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::ptr::{null, null_mut};

use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Security::Authorization::{
    ConvertStringSecurityDescriptorToSecurityDescriptorW, EXPLICIT_ACCESS_W,
    GetExplicitEntriesFromAclW, GetNamedSecurityInfoW, REVOKE_ACCESS, SDDL_REVISION_1,
    SE_FILE_OBJECT, SetEntriesInAclW, SetNamedSecurityInfoW, TRUSTEE_IS_SID, TRUSTEE_W,
};
use windows_sys::Win32::Security::{
    ACL, DACL_SECURITY_INFORMATION, EqualSid, GetSecurityDescriptorSacl, LABEL_SECURITY_INFORMATION,
};

use super::windows::{Identity, Local, check, wide, winerr};
use crate::probe::SandboxCleanupState;

/// Default upper bound on directory entries traversed before invoking recursive ACL updates.
pub const DEFAULT_ACL_PRECHECK_MAX_ENTRIES: usize = 20_000;

const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
const NOISE_DIR_NAMES: &[&str] = &["target", "node_modules", ".venv", "__pycache__"];

/// Counts captured by the noise-aware, reparse-point-safe ACL precheck traversal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AclPrecheckReport {
    pub scanned_entries: usize,
    pub skipped_noise_dirs: usize,
}

/// Bounded precheck and timing metrics captured for one Windows LPAC ACL grant call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AclGrantMetrics {
    pub scanned_entries: usize,
    pub skipped_noise_dirs: usize,
    pub acl_grant_ms: u64,
    pub writable: bool,
}

#[derive(Debug)]
pub(crate) enum AclPrecheckError {
    NotRegularDir,
    LimitExceeded {
        max_entries: usize,
    },
    EscapingReparsePoint,
    Io {
        context: &'static str,
        source: io::Error,
    },
}

/// Strips the Windows verbatim `\\?\` prefix for standard drive-letter paths (`X:...`).
pub(crate) fn strip_extended_prefix(path: PathBuf) -> PathBuf {
    let text = path.to_string_lossy();
    if let Some(rest) = text.strip_prefix(r"\\?\")
        && rest.len() >= 2
        && rest.as_bytes()[1] == b':'
    {
        return PathBuf::from(rest);
    }
    path
}

/// Returns `true` for high-fanout build/dependency directories whose children are skipped
/// during ACL precheck traversal (after reparse-point validation on the directory itself).
pub(crate) fn is_noise_dir(parent: &Path, name: &OsStr) -> bool {
    let Some(name_str) = name.to_str() else {
        return false;
    };
    if NOISE_DIR_NAMES
        .iter()
        .any(|noise| name_str.eq_ignore_ascii_case(noise))
    {
        return true;
    }
    name_str.eq_ignore_ascii_case("objects")
        && parent
            .file_name()
            .and_then(OsStr::to_str)
            .is_some_and(|p| p.eq_ignore_ascii_case(".git"))
}

/// Iterative, reparse-point-safe, noise-aware ACL precheck shared by `windows` and
/// `workspace_exec`. Reparse-point checks ALWAYS run before noise-dir skipping so a
/// junction named `node_modules`/`target`/`.git/objects` cannot bypass escape detection.
pub(crate) fn precheck_acl_target_checked(
    dir: &Path,
    max_entries: usize,
) -> Result<AclPrecheckReport, AclPrecheckError> {
    let root_meta = fs::symlink_metadata(dir).map_err(|source| AclPrecheckError::Io {
        context: "stat target dir",
        source,
    })?;
    if !root_meta.is_dir() || root_meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(AclPrecheckError::NotRegularDir);
    }
    let canonical_root =
        strip_extended_prefix(
            fs::canonicalize(dir).map_err(|source| AclPrecheckError::Io {
                context: "canonicalize target dir",
                source,
            })?,
        );
    let mut stack = vec![canonical_root.clone()];
    let mut scanned_entries = 0usize;
    let mut skipped_noise_dirs = 0usize;
    while let Some(current) = stack.pop() {
        let entries = fs::read_dir(&current).map_err(|source| AclPrecheckError::Io {
            context: "read workspace dir",
            source,
        })?;
        for entry in entries {
            let entry = entry.map_err(|source| AclPrecheckError::Io {
                context: "read dir entry",
                source,
            })?;
            scanned_entries = scanned_entries.saturating_add(1);
            if scanned_entries > max_entries {
                return Err(AclPrecheckError::LimitExceeded { max_entries });
            }
            let path = entry.path();
            let md = fs::symlink_metadata(&path).map_err(|source| AclPrecheckError::Io {
                context: "stat entry",
                source,
            })?;
            // Security-critical order: check reparse points BEFORE noise-dir skipping.
            if md.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                let escapes = match fs::canonicalize(&path).map(strip_extended_prefix) {
                    Ok(resolved) => !resolved.starts_with(&canonical_root),
                    Err(_) => true,
                };
                if escapes {
                    return Err(AclPrecheckError::EscapingReparsePoint);
                }
                continue;
            }
            if md.is_dir() {
                if is_noise_dir(&current, &entry.file_name()) {
                    skipped_noise_dirs = skipped_noise_dirs.saturating_add(1);
                    continue;
                }
                stack.push(path);
            }
        }
    }
    Ok(AclPrecheckReport {
        scanned_entries,
        skipped_noise_dirs,
    })
}

/// Validates a target directory before recursive LPAC ACL updates, skipping high-fanout
/// build/dependency directories while strictly rejecting escaping reparse points.
pub fn precheck_acl_target(dir: &Path, max_entries: usize) -> io::Result<AclPrecheckReport> {
    precheck_acl_target_checked(dir, max_entries).map_err(|err| match err {
        AclPrecheckError::NotRegularDir => {
            io::Error::other("sandbox ACL precheck requires a regular directory target")
        }
        AclPrecheckError::LimitExceeded { max_entries } => io::Error::other(format!(
            "sandbox ACL precheck rejected directory exceeding {max_entries} entries; narrow grant boundary to minimal worktree or allowlisted subtree"
        )),
        AclPrecheckError::EscapingReparsePoint => {
            io::Error::other("sandbox ACL precheck rejected reparse point/junction escaping target root")
        }
        AclPrecheckError::Io { source, .. } => source,
    })
}

#[cfg(test)]
pub(crate) fn check_acl_target_size(dir: &Path, max_entries: usize) -> io::Result<usize> {
    precheck_acl_target(dir, max_entries).map(|report| report.scanned_entries)
}

pub(crate) struct SavedIntegrityLabel {
    sd: Option<Local>,
    has_sacl: bool,
    sacl: *mut ACL,
}

impl Drop for SavedIntegrityLabel {
    fn drop(&mut self) {
        let _ = self.sd.take();
    }
}

impl Identity {
    /// Capture any explicit mandatory integrity label (`LABEL_SECURITY_INFORMATION`) on `dir`
    /// so temporary Low-Integrity labels applied during managed execution can be restored.
    pub(crate) fn capture_integrity_label(&self, dir: &Path) -> io::Result<SavedIntegrityLabel> {
        let path = wide(dir.as_os_str())?;
        let mut sd = null_mut();
        let mut sacl = null_mut();
        // SAFETY: `path` stays live; `GetNamedSecurityInfoW` allocates `sd` on the local heap.
        unsafe {
            winerr(GetNamedSecurityInfoW(
                path.as_ptr(),
                SE_FILE_OBJECT,
                LABEL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                null_mut(),
                &mut sacl,
                &mut sd,
            ))?;
            if sd.is_null() {
                return Ok(SavedIntegrityLabel {
                    sd: None,
                    has_sacl: false,
                    sacl: null_mut(),
                });
            }
            let mut present = 0;
            let mut defaulted = 0;
            let mut parsed_sacl = null_mut();
            let ok = GetSecurityDescriptorSacl(sd, &mut present, &mut parsed_sacl, &mut defaulted);
            if ok == 0 {
                LocalFree(sd);
                return Err(io::Error::last_os_error());
            }
            let has_sacl = present != 0 && !parsed_sacl.is_null();
            Ok(SavedIntegrityLabel {
                sd: Some(Local(sd)),
                has_sacl,
                sacl: if has_sacl { parsed_sacl } else { null_mut() },
            })
        }
    }

    /// Revoke this ephemeral LPAC SID's ACE from `dir`'s DACL, restore the saved integrity label,
    /// and verify that the SID is completely absent from the explicit DACL.
    pub(crate) fn revoke_and_verify(
        &self,
        dir: &Path,
        saved_label: Option<&SavedIntegrityLabel>,
    ) -> SandboxCleanupState {
        match self.revoke_inner(dir, saved_label) {
            Ok(()) => match self.verify_sid_absent(dir) {
                Ok(true) => SandboxCleanupState::Clean,
                Ok(false) => {
                    SandboxCleanupState::Failed("LPAC SID remained in workspace DACL".into())
                }
                Err(e) => {
                    SandboxCleanupState::Unknown(format!("verify LPAC SID absence failed: {e}"))
                }
            },
            Err(e) => SandboxCleanupState::Failed(format!("revoke workspace ACL failed: {e}")),
        }
    }

    fn revoke_inner(
        &self,
        dir: &Path,
        saved_label: Option<&SavedIntegrityLabel>,
    ) -> io::Result<()> {
        let path = wide(dir.as_os_str())?;
        let mut old = null_mut();
        let mut sd = null_mut();
        let mut new_acl = null_mut();
        let revoke = EXPLICIT_ACCESS_W {
            grfAccessPermissions: 0,
            grfAccessMode: REVOKE_ACCESS,
            grfInheritance: 0x3, // CONTAINER_INHERIT_ACE | OBJECT_INHERIT_ACE
            Trustee: TRUSTEE_W {
                TrusteeForm: TRUSTEE_IS_SID,
                ptstrName: self.0.cast(),
                ..Default::default()
            },
        };
        // SAFETY: `path`, `self.0`, and `saved_label` outlive all Win32 calls;
        // allocated descriptors/ACLs are freed via `Local`.
        unsafe {
            winerr(GetNamedSecurityInfoW(
                path.as_ptr(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                &mut old,
                null_mut(),
                &mut sd,
            ))?;
            let _sd = Local(sd);
            winerr(SetEntriesInAclW(1, &revoke, old, &mut new_acl))?;
            let _acl = Local(new_acl.cast());
            winerr(SetNamedSecurityInfoW(
                path.as_ptr(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                new_acl,
                null(),
            ))?;
            if let Some(saved) = saved_label {
                let empty_sacl_desc = if !saved.has_sacl {
                    let sddl = wide(OsStr::new("S:"))?;
                    let mut desc = null_mut();
                    check(ConvertStringSecurityDescriptorToSecurityDescriptorW(
                        sddl.as_ptr(),
                        SDDL_REVISION_1,
                        &mut desc,
                        null_mut(),
                    ))?;
                    Some(Local(desc))
                } else {
                    None
                };
                let target_sacl = if saved.has_sacl {
                    saved.sacl
                } else if let Some(ref desc) = empty_sacl_desc {
                    let (mut present, mut defaulted, mut sacl) = (0, 0, null_mut());
                    let _ =
                        GetSecurityDescriptorSacl(desc.0, &mut present, &mut sacl, &mut defaulted);
                    if present != 0 { sacl } else { null_mut() }
                } else {
                    null_mut()
                };
                winerr(SetNamedSecurityInfoW(
                    path.as_ptr(),
                    SE_FILE_OBJECT,
                    LABEL_SECURITY_INFORMATION,
                    null_mut(),
                    null_mut(),
                    null(),
                    target_sacl,
                ))?;
            }
        }
        Ok(())
    }

    fn verify_sid_absent(&self, dir: &Path) -> io::Result<bool> {
        let path = wide(dir.as_os_str())?;
        let mut dacl = null_mut();
        let mut sd = null_mut();
        // SAFETY: `path` and `self.0` stay live; `GetExplicitEntriesFromAclW` allocates `entries`
        // released with `LocalFree`, and `sd` is released with `LocalFree`.
        unsafe {
            winerr(GetNamedSecurityInfoW(
                path.as_ptr(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                &mut dacl,
                null_mut(),
                &mut sd,
            ))?;
            let _sd = Local(sd);
            if dacl.is_null() {
                return Ok(true);
            }
            let mut count = 0u32;
            let mut entries = null_mut();
            winerr(GetExplicitEntriesFromAclW(dacl, &mut count, &mut entries))?;
            if entries.is_null() || count == 0 {
                return Ok(true);
            }
            let _entries = Local(entries.cast());
            let slice = std::slice::from_raw_parts(entries, count as usize);
            for ea in slice {
                if ea.Trustee.TrusteeForm == TRUSTEE_IS_SID
                    && !ea.Trustee.ptstrName.is_null()
                    && EqualSid(ea.Trustee.ptstrName.cast(), self.0) != 0
                {
                    return Ok(false);
                }
            }
            Ok(true)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_noise_dir_matches_expected_directories_only() {
        let root = Path::new(r"C:\repo");
        for name in [
            "target",
            "TARGET",
            "node_modules",
            "Node_Modules",
            ".venv",
            "__pycache__",
        ] {
            assert!(
                is_noise_dir(root, OsStr::new(name)),
                "expected noise: {name}"
            );
        }
        assert!(is_noise_dir(&root.join(".git"), OsStr::new("objects")));
        assert!(is_noise_dir(&root.join(".GIT"), OsStr::new("OBJECTS")));
        assert!(!is_noise_dir(&root.join("src"), OsStr::new("objects")));
        assert!(!is_noise_dir(root, OsStr::new(".git")));
        assert!(!is_noise_dir(&root.join(".git"), OsStr::new("hooks")));
        assert!(!is_noise_dir(root, OsStr::new("src")));
    }

    #[test]
    fn precheck_skips_noise_dirs_and_records_metrics_on_real_grant() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("noise_ws");
        fs::create_dir_all(ws.join("src")).unwrap();
        fs::write(ws.join("Cargo.toml"), "[package]\nname = \"x\"\n").unwrap();
        fs::write(ws.join("src/lib.rs"), "pub fn ok() {}\n").unwrap();
        for (sub, count) in [
            ("node_modules", 40usize),
            ("target", 40),
            (".git/objects", 40),
        ] {
            let p = ws.join(sub);
            fs::create_dir_all(&p).unwrap();
            for i in 0..count {
                fs::write(p.join(format!("f{i}.bin")), "x").unwrap();
            }
        }
        let report = precheck_acl_target(&ws, 20).unwrap();
        assert_eq!(report.skipped_noise_dirs, 3);
        assert!(report.scanned_entries < 20, "{report:?}");

        let id = Identity::new().unwrap();
        let metrics = id.grant_with_limit(&ws, true, 20).unwrap();
        assert_eq!(metrics.skipped_noise_dirs, 3);
        assert_eq!(metrics.scanned_entries, report.scanned_entries);
        assert!(metrics.writable);
        assert_eq!(id.revoke_and_verify(&ws, None), SandboxCleanupState::Clean);
        assert_eq!(id.close_checked(), SandboxCleanupState::Clean);
    }

    #[test]
    fn precheck_rejects_real_overflow_without_leaking_path() {
        let dir = tempfile::tempdir().unwrap();
        let secret_dir = dir.path().join("secret_overflow_marker");
        fs::create_dir(&secret_dir).unwrap();
        for i in 0..6 {
            fs::write(secret_dir.join(format!("f{i}.txt")), "x").unwrap();
        }
        let err = precheck_acl_target(&secret_dir, 4).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("exceeding 4 entries"), "{msg}");
        assert!(
            !msg.contains("secret_overflow_marker"),
            "error leaked directory path: {msg}"
        );
    }
}
