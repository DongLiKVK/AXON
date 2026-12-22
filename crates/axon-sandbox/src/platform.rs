//! Read-only host observations. Never create profiles, spawn tools, start services or change ACLs.
use std::ptr::null;
use windows_sys::Wdk::System::SystemServices::RtlGetVersion;
use windows_sys::Win32::System::{
    Services::*,
    SystemInformation::OSVERSIONINFOW,
    Threading::{IsProcessorFeaturePresent, PF_VIRT_FIRMWARE_ENABLED},
};

pub fn build_number() -> Option<u32> {
    let mut version = OSVERSIONINFOW {
        dwOSVersionInfoSize: size_of::<OSVERSIONINFOW>() as u32,
        ..Default::default()
    };
    // SAFETY: the initialized size describes a writable, live OSVERSIONINFOW.
    (unsafe { RtlGetVersion(&mut version) } == 0).then_some(version.dwBuildNumber)
}

pub fn firmware_virtualization_reported() -> bool {
    // SAFETY: this documented feature query accepts a constant and no pointers.
    unsafe { IsProcessorFeaturePresent(PF_VIRT_FIRMWARE_ENABLED) != 0 }
}

/// Only a signal. vmcompute may be used by other products, including WSL.
pub fn vmcompute_running() -> Option<bool> {
    // SAFETY: null selects the local active database. Both handles belong to this
    // call. The name is NUL-terminated, and status is writable for the whole query.
    unsafe {
        let manager = OpenSCManagerW(null(), null(), SC_MANAGER_CONNECT);
        if manager.is_null() {
            return None;
        }
        let svc = OpenServiceW(
            manager,
            windows_sys::core::w!("vmcompute"),
            SERVICE_QUERY_STATUS,
        );
        CloseServiceHandle(manager);
        if svc.is_null() {
            return None;
        }
        let mut status = SERVICE_STATUS::default();
        let ok = QueryServiceStatus(svc, &mut status);
        CloseServiceHandle(svc);
        (ok != 0).then_some(status.dwCurrentState == SERVICE_RUNNING)
    }
}
