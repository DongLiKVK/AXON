use crate::windows;
use std::os::windows::ffi::OsStrExt;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SandboxCleanupState {
    Clean,
    Unknown(String),
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxProbeReport {
    pub ok: bool,
    pub cleanup_state: SandboxCleanupState,
    pub probe_duration_ms: u64,
    pub reason: Option<String>,
    pub cached: bool,
}

pub fn evaluate_probe_outcome(
    launch_result: Result<(), String>,
    cleanup_state: SandboxCleanupState,
    probe_duration_ms: u64,
) -> SandboxProbeReport {
    let reason = match &cleanup_state {
        SandboxCleanupState::Clean => launch_result.err(),
        SandboxCleanupState::Unknown(msg) => Some(format!("UNKNOWN cleanup: {msg}")),
        SandboxCleanupState::Failed(msg) => Some(format!("FAILED cleanup: {msg}")),
    };
    SandboxProbeReport {
        ok: reason.is_none(),
        cleanup_state,
        probe_duration_ms,
        reason,
        cached: false,
    }
}

fn launch_probe(id: &windows::Identity, dir: &Path) -> Result<(), String> {
    id.grant_with_limit(dir, false, 16)
        .map_err(|e| format!("probe read-only ACL: {:?}", e.kind()))?;
    let root = std::env::var_os("SYSTEMROOT").ok_or("missing SYSTEMROOT")?;
    let root = Path::new(&root);
    if !root.is_absolute() {
        return Err("invalid SYSTEMROOT".into());
    }
    let system32 = root.join("System32");
    let exe = system32.join("cmd.exe");
    let mut vars = std::collections::BTreeMap::<&str, std::ffi::OsString>::new();
    vars.insert("APPDATA", dir.as_os_str().to_os_string());
    vars.insert("HOME", dir.as_os_str().to_os_string());
    vars.insert("LOCALAPPDATA", dir.as_os_str().to_os_string());
    vars.insert("PATH", system32.into_os_string());
    vars.insert("SYSTEMROOT", root.as_os_str().to_os_string());
    vars.insert("TEMP", dir.as_os_str().to_os_string());
    vars.insert("TMP", dir.as_os_str().to_os_string());
    vars.insert("USERPROFILE", dir.as_os_str().to_os_string());
    vars.insert("WINDIR", root.as_os_str().to_os_string());
    let mut env = Vec::new();
    for (key, value) in vars {
        env.extend(key.encode_utf16());
        env.push(b'=' as u16);
        env.extend(value.encode_wide());
        env.push(0);
    }
    env.push(0);
    // Disable cmd AutoRun so registry settings cannot add commands to the probe.
    let cmd_line = std::ffi::OsString::from("cmd.exe /D /C exit 0");
    let child = windows::launch(id, false, &exe, &cmd_line, dir, &env)
        .map_err(|e| format!("probe launch: {e}"))?;
    let status = child
        .wait_for_exit(Duration::from_secs(5))
        .map_err(|e| format!("probe wait: {:?}", e.kind()))?;
    if !status.success() {
        return Err(format!("probe exited with {status}"));
    }
    Ok(())
}

pub fn probe_native_sandbox_fresh() -> SandboxProbeReport {
    let t0 = Instant::now();
    let dir = match tempfile::Builder::new()
        .prefix("axon-sandbox-probe-")
        .tempdir()
    {
        Ok(dir) => dir,
        Err(e) => {
            return evaluate_probe_outcome(
                Err(format!("probe temp dir: {:?}", e.kind())),
                SandboxCleanupState::Clean,
                t0.elapsed().as_millis() as u64,
            );
        }
    };
    let (launch_res, id_cleanup) = match windows::Identity::new() {
        Ok(id) => {
            let result = launch_probe(&id, dir.path());
            let id_cleanup = id.close_checked();
            (result, id_cleanup)
        }
        Err(e) => (
            Err(format!("probe identity: {:?}", e.kind())),
            SandboxCleanupState::Unknown(format!("probe identity setup failed: {:?}", e.kind())),
        ),
    };
    let dir_path = dir.path().to_path_buf();
    drop(dir);
    let cleanup = match dir_path.try_exists() {
        Ok(false) => id_cleanup,
        Ok(true) => SandboxCleanupState::Unknown("probe temp dir survived cleanup".into()),
        Err(e) => SandboxCleanupState::Unknown(format!("probe temp dir check: {:?}", e.kind())),
    };
    evaluate_probe_outcome(launch_res, cleanup, t0.elapsed().as_millis() as u64)
}

static PROBE_CACHE: Mutex<Option<SandboxProbeReport>> = Mutex::new(None);

pub fn probe_native_sandbox_cached() -> SandboxProbeReport {
    let mut cache = PROBE_CACHE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(report) = cache.as_ref() {
        return SandboxProbeReport {
            cached: true,
            ..report.clone()
        };
    }
    let report = probe_native_sandbox_fresh();
    *cache = Some(report.clone());
    report
}

pub fn reset_sandbox_probe_cache() {
    *PROBE_CACHE.lock().unwrap_or_else(|e| e.into_inner()) = None;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn successful_launch_requires_confirmed_cleanup() {
        for state in [
            SandboxCleanupState::Unknown("unconfirmed".into()),
            SandboxCleanupState::Failed("failed".into()),
        ] {
            let report = evaluate_probe_outcome(Ok(()), state.clone(), 12);
            assert!(!report.ok);
            assert!(report.reason.is_some());
            assert_eq!(report.cleanup_state, state);
            assert_eq!(report.probe_duration_ms, 12);
            assert!(!report.cached);
        }
    }

    #[test]
    fn clean_cleanup_preserves_launch_result() {
        let success = evaluate_probe_outcome(Ok(()), SandboxCleanupState::Clean, 0);
        assert!(success.ok);
        assert_eq!(success.reason, None);
        let failure = evaluate_probe_outcome(Err("timeout".into()), SandboxCleanupState::Clean, 1);
        assert!(!failure.ok);
        assert_eq!(failure.reason.as_deref(), Some("timeout"));
    }
}
