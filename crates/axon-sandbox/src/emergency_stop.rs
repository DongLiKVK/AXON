//! Fingerprint-verified emergency termination of managed Windows process groups.
//!
//! Operates independently of `axon daemon`. Always checks `GetProcessTimes` creation time
//! before signaling a PID to guard against PID reuse, and reports `stopped: true` ONLY
//! after Windows confirms the process group (Job Object `ActiveProcesses == 0`) or PID exited.

use std::ffi::OsStr;
use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr::{null, null_mut};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_ALREADY_EXISTS, ERROR_FILE_NOT_FOUND, ERROR_INVALID_PARAMETER,
    FILETIME, GetLastError, STILL_ACTIVE, SetLastError, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JobObjectBasicAccountingInformation, JobObjectExtendedLimitInformation, OpenJobObjectW,
    QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::SystemServices::{JOB_OBJECT_QUERY, JOB_OBJECT_TERMINATE};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, GetExitCodeProcess, GetProcessTimes, OpenProcess,
    PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SET_QUOTA, PROCESS_SYNCHRONIZE, PROCESS_TERMINATE,
    TerminateProcess, WaitForSingleObject,
};

use crate::windows::wide;

/// Verified outcome state of an independent emergency-stop attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmergencyStopState {
    Stopped,
    AlreadyExited,
    StillAlive,
    Unknown,
}

impl EmergencyStopState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stopped => "stopped",
            Self::AlreadyExited => "already_exited",
            Self::StillAlive => "still_alive",
            Self::Unknown => "unknown",
        }
    }
}

/// Machine-readable report for one managed process group emergency-stop operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmergencyStopOutcome {
    pub run_id: String,
    pub pid: u32,
    pub expected_create_time: u64,
    pub observed_create_time: Option<u64>,
    pub job_object_name: Option<String>,
    pub stopped: bool,
    pub state: EmergencyStopState,
    pub pid_reused: bool,
    pub active_processes_remaining: Option<u32>,
    pub reason: String,
}

fn filetime_to_u64(ft: FILETIME) -> u64 {
    u64::from(ft.dwLowDateTime) | (u64::from(ft.dwHighDateTime) << 32)
}

fn query_handle_create_time(handle: windows_sys::Win32::Foundation::HANDLE) -> io::Result<u64> {
    let mut create = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: `handle` is a valid process handle with query rights and all out-pointers are live.
    let ok = unsafe { GetProcessTimes(handle, &mut create, &mut exit, &mut kernel, &mut user) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(filetime_to_u64(create))
}

fn handle_is_running(handle: windows_sys::Win32::Foundation::HANDLE) -> io::Result<bool> {
    let mut code = 0u32;
    // SAFETY: `handle` is a valid process handle with query rights and `code` is writable.
    let ok = unsafe { GetExitCodeProcess(handle, &mut code) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(code == STILL_ACTIVE as u32)
}

/// Return the current process creation timestamp in 100ns FILETIME ticks.
pub fn current_process_create_time_100ns() -> io::Result<u64> {
    // SAFETY: `GetCurrentProcess()` returns the pseudo-handle for the calling process.
    let current = unsafe { GetCurrentProcess() };
    query_handle_create_time(current)
}

/// Return the creation timestamp for `pid` if it is currently running.
/// Returns `Ok(None)` when the process does not exist or has already exited.
pub fn process_create_time_100ns(pid: u32) -> io::Result<Option<u64>> {
    if pid == 0 {
        return Ok(None);
    }
    // SAFETY: OpenProcess only requests limited query rights and transfers ownership on non-null.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if raw.is_null() {
        // SAFETY: reading thread-local Win32 error immediately after failed OpenProcess.
        let err = unsafe { GetLastError() };
        return match err {
            ERROR_INVALID_PARAMETER => Ok(None),
            ERROR_ACCESS_DENIED => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("access denied querying pid {pid}"),
            )),
            other => Err(io::Error::from_raw_os_error(other as i32)),
        };
    }
    // SAFETY: `raw` is a newly opened non-null process handle owned by this scope.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    if !handle_is_running(handle.as_raw_handle())? {
        return Ok(None);
    }
    query_handle_create_time(handle.as_raw_handle()).map(Some)
}

/// Create a named Windows Job Object configured with `KILL_ON_JOB_CLOSE`.
pub fn create_named_managed_job(job_name: &str) -> io::Result<OwnedHandle> {
    let wide_name = wide(OsStr::new(job_name))?;
    // SAFETY: `wide_name` is NUL-terminated and lives across `CreateJobObjectW`.
    let job = unsafe {
        SetLastError(0);
        let raw = CreateJobObjectW(null(), wide_name.as_ptr());
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        let existed = GetLastError() == ERROR_ALREADY_EXISTS;
        let handle = OwnedHandle::from_raw_handle(raw);
        if existed {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("managed job object `{job_name}` already exists"),
            ));
        }
        handle
    };
    let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // SAFETY: `job` stays valid and `info` matches `JobObjectExtendedLimitInformation`.
    let ok = unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&raw const info).cast(),
            size_of_val(&info) as u32,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(job)
}

/// Assign an existing process `pid` into `job`.
pub fn assign_process_to_job(job: &OwnedHandle, pid: u32) -> io::Result<()> {
    // SAFETY: request only rights required to assign `pid` to the Job Object.
    let raw = unsafe { OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, 0, pid) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw` is a newly acquired handle owned exclusively by this scope.
    let proc_handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    // SAFETY: both `job` and `proc_handle` are valid live handles.
    let ok = unsafe { AssignProcessToJobObject(job.as_raw_handle(), proc_handle.as_raw_handle()) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn query_job_active_processes(job: &OwnedHandle) -> io::Result<u32> {
    let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
    // SAFETY: `job` is open with `JOB_OBJECT_QUERY` and `info` matches the class size.
    let ok = unsafe {
        QueryInformationJobObject(
            job.as_raw_handle(),
            JobObjectBasicAccountingInformation,
            (&raw mut info).cast(),
            size_of_val(&info) as u32,
            null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(info.ActiveProcesses)
}

fn terminate_job_and_confirm(job_name: &str, timeout: Duration) -> Result<Option<u32>, String> {
    let wide_name = match wide(OsStr::new(job_name)) {
        Ok(w) => w,
        Err(e) => return Err(format!("invalid job object name: {e}")),
    };
    // SAFETY: `wide_name` is NUL-terminated; returned handle is wrapped in `OwnedHandle`.
    let raw = unsafe {
        OpenJobObjectW(
            JOB_OBJECT_TERMINATE | JOB_OBJECT_QUERY,
            0,
            wide_name.as_ptr(),
        )
    };
    if raw.is_null() {
        // SAFETY: reading Win32 last error immediately after failed OpenJobObjectW.
        let err = unsafe { GetLastError() };
        if err == ERROR_FILE_NOT_FOUND {
            return Ok(None);
        }
        return Err(format!("OpenJobObjectW failed (win32={err})"));
    }
    // SAFETY: `raw` is a newly opened Job Object handle owned by this scope.
    let job = unsafe { OwnedHandle::from_raw_handle(raw) };
    // SAFETY: `job` is open with `JOB_OBJECT_TERMINATE`.
    let term_ok = unsafe { TerminateJobObject(job.as_raw_handle(), 125) };
    if term_ok == 0 {
        let e = io::Error::last_os_error();
        return Err(format!("TerminateJobObject failed: {e}"));
    }
    let deadline = Instant::now() + timeout;
    loop {
        match query_job_active_processes(&job) {
            Ok(0) => return Ok(Some(0)),
            Ok(active) => {
                if Instant::now() >= deadline {
                    return Ok(Some(active));
                }
                thread::sleep(Duration::from_millis(20));
            }
            Err(e) => return Err(format!("QueryInformationJobObject failed: {e}")),
        }
    }
}

fn wait_and_confirm_exit(
    handle: &OwnedHandle,
    pid: u32,
    timeout: Duration,
) -> (bool, EmergencyStopState, bool, Option<u32>, String) {
    let wait_ms = timeout.as_millis().min(u32::MAX as u128) as u32;
    // SAFETY: `handle` has `SYNCHRONIZE` and remains live during `WaitForSingleObject`.
    let wait_res = unsafe { WaitForSingleObject(handle.as_raw_handle(), wait_ms) };
    match wait_res {
        WAIT_OBJECT_0 => match handle_is_running(handle.as_raw_handle()) {
            Ok(false) => (
                true,
                EmergencyStopState::Stopped,
                false,
                Some(0),
                format!("pid {pid} terminated and exit confirmed"),
            ),
            Ok(true) => (
                false,
                EmergencyStopState::StillAlive,
                false,
                Some(1),
                format!("pid {pid} remained STILL_ACTIVE after wait"),
            ),
            Err(e) => (
                false,
                EmergencyStopState::Unknown,
                false,
                None,
                format!("failed confirming exit for pid {pid}: {e}"),
            ),
        },
        WAIT_TIMEOUT => (
            false,
            EmergencyStopState::StillAlive,
            false,
            Some(1),
            format!("pid {pid} did not exit within {}ms", timeout.as_millis()),
        ),
        other => (
            false,
            EmergencyStopState::Unknown,
            false,
            None,
            format!("WaitForSingleObject returned {other:#x} for pid {pid}"),
        ),
    }
}

fn terminate_pid_verified(
    pid: u32,
    expected_create_time: u64,
    timeout: Duration,
) -> (bool, EmergencyStopState, bool, Option<u32>, String) {
    let rights = PROCESS_TERMINATE | PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION;
    // SAFETY: opens `pid` only to verify fingerprint before termination and wait for exit.
    let raw = unsafe { OpenProcess(rights, 0, pid) };
    if raw.is_null() {
        // SAFETY: reading Win32 last error immediately after failed OpenProcess.
        let err = unsafe { GetLastError() };
        if err == ERROR_INVALID_PARAMETER {
            return (
                true,
                EmergencyStopState::AlreadyExited,
                false,
                Some(0),
                format!("pid {pid} already exited before stop"),
            );
        }
        return (
            false,
            EmergencyStopState::Unknown,
            false,
            None,
            format!("cannot open pid {pid} for verified termination (win32={err})"),
        );
    }
    // SAFETY: `raw` is a newly opened handle owned exclusively by this scope.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    match handle_is_running(handle.as_raw_handle()) {
        Ok(false) => {
            return (
                true,
                EmergencyStopState::AlreadyExited,
                false,
                Some(0),
                format!("pid {pid} already exited"),
            );
        }
        Ok(true) => {}
        Err(e) => {
            return (
                false,
                EmergencyStopState::Unknown,
                false,
                None,
                format!("failed checking exit state for pid {pid}: {e}"),
            );
        }
    }
    let live_create = match query_handle_create_time(handle.as_raw_handle()) {
        Ok(t) => t,
        Err(e) => {
            return (
                false,
                EmergencyStopState::Unknown,
                false,
                None,
                format!("failed verifying create time for pid {pid}: {e}"),
            );
        }
    };
    if live_create != expected_create_time {
        return (
            true,
            EmergencyStopState::AlreadyExited,
            true,
            Some(0),
            format!(
                "pid {pid} was reused (expected create_time={expected_create_time}, observed={live_create}); refused to kill unrelated process"
            ),
        );
    }
    // SAFETY: creation-time fingerprint matched; terminate handle we already hold.
    let term_ok = unsafe { TerminateProcess(handle.as_raw_handle(), 125) };
    if term_ok == 0 {
        let e = io::Error::last_os_error();
        return (
            false,
            EmergencyStopState::Unknown,
            false,
            None,
            format!("TerminateProcess failed for pid {pid}: {e}"),
        );
    }
    wait_and_confirm_exit(&handle, pid, timeout)
}

#[allow(clippy::too_many_arguments)]
fn make_outcome(
    run_id: &str,
    pid: u32,
    expected_create_time: u64,
    observed_create_time: Option<u64>,
    job_object_name: Option<&str>,
    stopped: bool,
    state: EmergencyStopState,
    pid_reused: bool,
    active_processes_remaining: Option<u32>,
    reason: String,
) -> EmergencyStopOutcome {
    EmergencyStopOutcome {
        run_id: run_id.to_string(),
        pid,
        expected_create_time,
        observed_create_time,
        job_object_name: job_object_name.map(ToOwned::to_owned),
        stopped,
        state,
        pid_reused,
        active_processes_remaining,
        reason,
    }
}

fn try_stop_via_job_object(
    run_id: &str,
    pid: u32,
    expected_create_time: u64,
    obs_ct: Option<u64>,
    pid_reused: bool,
    job_name: &str,
    timeout: Duration,
) -> Option<EmergencyStopOutcome> {
    match terminate_job_and_confirm(job_name, timeout) {
        Ok(Some(0)) => Some(make_outcome(
            run_id,
            pid,
            expected_create_time,
            obs_ct,
            Some(job_name),
            true,
            EmergencyStopState::Stopped,
            pid_reused,
            Some(0),
            format!("job object `{job_name}` terminated with 0 active processes"),
        )),
        Ok(Some(remaining)) => Some(make_outcome(
            run_id,
            pid,
            expected_create_time,
            obs_ct,
            Some(job_name),
            false,
            EmergencyStopState::StillAlive,
            pid_reused,
            Some(remaining),
            format!(
                "job object `{job_name}` still has {remaining} active process(es) after {}ms",
                timeout.as_millis()
            ),
        )),
        Ok(None) => None,
        Err(err) => Some(make_outcome(
            run_id,
            pid,
            expected_create_time,
            obs_ct,
            Some(job_name),
            false,
            EmergencyStopState::Unknown,
            pid_reused,
            None,
            format!("job object `{job_name}` termination unconfirmed: {err}"),
        )),
    }
}

/// Independently stop a managed Windows process group using creation-time fingerprinting
/// and Job Object termination confirmation.
pub fn emergency_stop_process_group(
    run_id: &str,
    pid: u32,
    expected_create_time: u64,
    job_object_name: Option<&str>,
    timeout: Duration,
) -> EmergencyStopOutcome {
    let observed_res = process_create_time_100ns(pid);
    let (obs_ct, pid_reused) = match &observed_res {
        Ok(Some(obs)) => (Some(*obs), *obs != expected_create_time),
        _ => (None, false),
    };
    if let Some(job_name) = job_object_name
        && let Some(outcome) = try_stop_via_job_object(
            run_id,
            pid,
            expected_create_time,
            obs_ct,
            pid_reused,
            job_name,
            timeout,
        )
    {
        return outcome;
    }
    if pid_reused {
        return make_outcome(
            run_id,
            pid,
            expected_create_time,
            obs_ct,
            job_object_name,
            true,
            EmergencyStopState::AlreadyExited,
            true,
            Some(0),
            format!(
                "original process exited and pid {pid} was reused (expected create_time={expected_create_time}, observed={obs_ct:?}); untouched"
            ),
        );
    }
    match observed_res {
        Ok(None) => make_outcome(
            run_id,
            pid,
            expected_create_time,
            None,
            job_object_name,
            true,
            EmergencyStopState::AlreadyExited,
            false,
            Some(0),
            format!("pid {pid} already exited and job object absent"),
        ),
        Err(e) => make_outcome(
            run_id,
            pid,
            expected_create_time,
            None,
            job_object_name,
            false,
            EmergencyStopState::Unknown,
            false,
            None,
            format!("unable to verify pid {pid} identity: {e}"),
        ),
        Ok(Some(_)) => {
            let (stopped, state, reused, remaining, reason) =
                terminate_pid_verified(pid, expected_create_time, timeout);
            make_outcome(
                run_id,
                pid,
                expected_create_time,
                obs_ct,
                job_object_name,
                stopped,
                state,
                reused,
                remaining,
                reason,
            )
        }
    }
}
