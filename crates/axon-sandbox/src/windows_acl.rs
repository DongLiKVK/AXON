//! Scoped Windows ACL capture, revocation, and explicit SID-absence verification for LPAC.
use std::ffi::OsStr;
use std::io;
use std::path::Path;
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
