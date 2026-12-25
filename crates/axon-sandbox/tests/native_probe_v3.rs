//! Wave 2.4 integration tests: Real Windows isolated empty-dir read-only LPAC probe & caching.
#![cfg(windows)]

use axon_sandbox::probe::{
    SandboxCleanupState, evaluate_probe_outcome, probe_native_sandbox_cached,
    probe_native_sandbox_fresh, reset_sandbox_probe_cache,
};

#[test]
fn real_empty_dir_readonly_lpac_probe_succeeds_and_caches() {
    reset_sandbox_probe_cache();

    let fresh = probe_native_sandbox_fresh();
    assert!(
        fresh.ok,
        "native OS sandbox probe should succeed on Windows LPAC host: {:?}",
        fresh
    );
    assert_eq!(fresh.cleanup_state, SandboxCleanupState::Clean);
    assert!(!fresh.cached);

    let first_cached = probe_native_sandbox_cached();
    assert!(first_cached.ok);
    assert!(!first_cached.cached);

    let second_cached = probe_native_sandbox_cached();
    assert!(second_cached.ok);
    assert!(second_cached.cached);
    assert_eq!(second_cached.cleanup_state, SandboxCleanupState::Clean);
}

#[test]
fn unknown_or_failed_cleanup_always_rejects_delegation() {
    let unk = evaluate_probe_outcome(
        Ok(()),
        SandboxCleanupState::Unknown("profile delete HRESULT 0x80070005".into()),
        12,
    );
    assert!(!unk.ok);
    assert!(unk.reason.unwrap_or_default().contains("UNKNOWN"));

    let fail = evaluate_probe_outcome(
        Ok(()),
        SandboxCleanupState::Failed("temp dir lock held".into()),
        7,
    );
    assert!(!fail.ok);
    assert!(fail.reason.is_some());
}
