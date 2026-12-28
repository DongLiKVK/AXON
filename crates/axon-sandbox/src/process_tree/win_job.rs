//! Pure Windows Job Object, handle-inheritance, and suspended-launch FFI primitives.

use std::collections::BTreeMap;
use std::env;
use std::ffi::{OsStr, c_void};
use std::io;
use std::mem::size_of;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::ExitStatusExt;
use std::path::Path;
use std::process::ExitStatus;
use std::ptr::{null, null_mut};
use std::thread;
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::*;
use windows_sys::Win32::System::JobObjects::*;
use windows_sys::Win32::System::SystemInformation::GetTickCount64;
use windows_sys::Win32::System::Threading::*;
use windows_sys::Win32::System::WindowsProgramming::QueryUnbiasedInterruptTime;

use super::{
    AdmissionCloseReason, EnvironmentPolicy, LaunchFaultInjection, ManagedSpawnSpec,
    ProcessTreeLimits, ProcessWaitEvidence,
};
use crate::windows::{check, wide};

const REQUIRED_BASE_LIMIT_FLAGS: u32 = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    | JOB_OBJECT_LIMIT_ACTIVE_PROCESS
    | JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION;
const FORBIDDEN_BREAKAWAY_FLAGS: u32 =
    JOB_OBJECT_LIMIT_BREAKAWAY_OK | JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK;
const FAIL_PATH_TERMINATE_WAIT_MS: u32 = 3_000;

pub(crate) struct SpawnedProcess {
    pub(crate) process: OwnedHandle,
    pub(crate) pid: u32,
    pub(crate) create_time_100ns: u64,
    pub(crate) stdout: Option<io::PipeReader>,
    pub(crate) stderr: Option<io::PipeReader>,
}

pub(crate) struct SpawnAssignFailure {
    pub(crate) stage: &'static str,
    pub(crate) detail: String,
    pub(crate) terminated_pid: Option<u32>,
    pub(crate) create_time_100ns: Option<u64>,
    pub(crate) termination_confirmed: bool,
    pub(crate) close_reason: AdmissionCloseReason,
}

struct ProcThreadAttrs(Vec<usize>);
impl Drop for ProcThreadAttrs {
    fn drop(&mut self) {
        // SAFETY: `self.0` owns an initialized `PROC_THREAD_ATTRIBUTE_LIST`.
        unsafe { DeleteProcThreadAttributeList(self.0.as_mut_ptr().cast()) };
    }
}

struct ChildStdioPipes {
    handles: [OwnedHandle; 3],
    stdout: io::PipeReader,
    stderr: io::PipeReader,
}

/// # Safety
/// `class` must correspond to `T` per Win32 `QueryInformationJobObject`, and `raw` must be live.
unsafe fn query_job_info<T: Default>(raw: HANDLE, class: JOBOBJECTINFOCLASS) -> io::Result<T> {
    let mut value = T::default();
    let ptr = (&raw mut value).cast();
    // SAFETY: caller guarantees `class` matches `T` and `raw` is a valid job handle.
    unsafe {
        check(QueryInformationJobObject(
            raw,
            class,
            ptr,
            size_of::<T>() as u32,
            null_mut(),
        ))?
    };
    Ok(value)
}

/// # Safety
/// `class` must correspond to `T` per Win32 `SetInformationJobObject`, and `raw` must be live.
unsafe fn set_job_info<T>(raw: HANDLE, class: JOBOBJECTINFOCLASS, value: &T) -> io::Result<()> {
    let ptr = (&raw const *value).cast();
    // SAFETY: caller guarantees `class` matches `T` and `raw` is a valid job handle.
    unsafe {
        check(SetInformationJobObject(
            raw,
            class,
            ptr,
            size_of::<T>() as u32,
        ))
    }
}

fn query_handle_create_time(handle: HANDLE) -> io::Result<u64> {
    let (mut create, mut exit, mut kernel, mut user) = (
        FILETIME::default(),
        FILETIME::default(),
        FILETIME::default(),
        FILETIME::default(),
    );
    // SAFETY: `handle` is live with query rights; all out-pointers are valid.
    unsafe {
        check(GetProcessTimes(
            handle,
            &mut create,
            &mut exit,
            &mut kernel,
            &mut user,
        ))?
    };
    Ok(u64::from(create.dwLowDateTime) | (u64::from(create.dwHighDateTime) << 32))
}

fn query_handle_flags(handle: HANDLE) -> io::Result<u32> {
    let mut flags = 0u32;
    // SAFETY: `handle` is live and `flags` is writable for this synchronous call.
    unsafe { check(GetHandleInformation(handle, &mut flags))? };
    Ok(flags)
}

/// Returns `true` when the job handle is NOT inheritable (`HANDLE_FLAG_INHERIT == 0`).
pub(crate) fn verify_job_handle_non_inheritable(job: &OwnedHandle) -> io::Result<bool> {
    Ok(query_handle_flags(job.as_raw_handle())? & HANDLE_FLAG_INHERIT == 0)
}

fn ensure_handle_non_inheritable(handle: HANDLE) -> io::Result<()> {
    if query_handle_flags(handle)? & HANDLE_FLAG_INHERIT != 0 {
        // SAFETY: `handle` is owned by this scope; clears only the inherit bit.
        unsafe { check(SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0))? };
    }
    if query_handle_flags(handle)? & HANDLE_FLAG_INHERIT != 0 {
        return Err(io::Error::other("job handle remained inheritable"));
    }
    Ok(())
}

fn apply_and_verify_job_limits(raw: HANDLE, limits: &ProcessTreeLimits) -> io::Result<()> {
    let mut ext = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    let mut flags = REQUIRED_BASE_LIMIT_FLAGS;
    if let Some(mib) = limits.memory_mib {
        flags |= JOB_OBJECT_LIMIT_JOB_MEMORY;
        ext.JobMemoryLimit = mib
            .checked_mul(1024 * 1024)
            .ok_or_else(|| io::Error::other("job memory limit overflow"))?;
    }
    flags &= !FORBIDDEN_BREAKAWAY_FLAGS;
    ext.BasicLimitInformation.LimitFlags = flags;
    ext.BasicLimitInformation.ActiveProcessLimit = limits.active_processes;
    // SAFETY: `raw` is live and `ext` matches `JobObjectExtendedLimitInformation`.
    unsafe { set_job_info(raw, JobObjectExtendedLimitInformation, &ext)? };
    if let Some(pct) = limits.cpu_percent {
        let cpu = JOBOBJECT_CPU_RATE_CONTROL_INFORMATION {
            ControlFlags: JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP,
            Anonymous: JOBOBJECT_CPU_RATE_CONTROL_INFORMATION_0 { CpuRate: pct * 100 },
        };
        // SAFETY: `raw` is live and `cpu` matches `JobObjectCpuRateControlInformation`.
        unsafe { set_job_info(raw, JobObjectCpuRateControlInformation, &cpu)? };
    }
    // SAFETY: `raw` is live and class matches `JOBOBJECT_EXTENDED_LIMIT_INFORMATION`.
    let applied: JOBOBJECT_EXTENDED_LIMIT_INFORMATION =
        unsafe { query_job_info(raw, JobObjectExtendedLimitInformation)? };
    let actual_flags = applied.BasicLimitInformation.LimitFlags;
    if actual_flags & flags != flags
        || actual_flags & FORBIDDEN_BREAKAWAY_FLAGS != 0
        || applied.BasicLimitInformation.ActiveProcessLimit != limits.active_processes
        || (limits.memory_mib.is_some() && applied.JobMemoryLimit != ext.JobMemoryLimit)
    {
        return Err(io::Error::other(
            "kernel did not retain exclusive job limits",
        ));
    }
    if let Some(pct) = limits.cpu_percent {
        // SAFETY: `raw` is live and class matches `JOBOBJECT_CPU_RATE_CONTROL_INFORMATION`.
        let rate: JOBOBJECT_CPU_RATE_CONTROL_INFORMATION =
            unsafe { query_job_info(raw, JobObjectCpuRateControlInformation)? };
        let expected = JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP;
        // SAFETY: we configured the `CpuRate` union arm with `HARD_CAP` above.
        if rate.ControlFlags != expected || unsafe { rate.Anonymous.CpuRate } != pct * 100 {
            return Err(io::Error::other("kernel did not retain job CPU rate cap"));
        }
    }
    Ok(())
}

/// Create an anonymous, non-inheritable Job Object with hard kill-on-close limits.
pub(crate) fn create_exclusive_job(limits: &ProcessTreeLimits) -> io::Result<OwnedHandle> {
    if limits.active_processes == 0 {
        return Err(io::Error::other("active_processes must be >= 1"));
    }
    // SAFETY: null security attributes create a non-inheritable anonymous job object.
    let job = unsafe {
        let raw = CreateJobObjectW(null(), null());
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        OwnedHandle::from_raw_handle(raw)
    };
    ensure_handle_non_inheritable(job.as_raw_handle())?;
    apply_and_verify_job_limits(job.as_raw_handle(), limits)?;
    Ok(job)
}

/// Confirm `process` belongs to `job` and required non-breakaway flags remain active.
pub(crate) fn verify_process_in_job(process: HANDLE, job: HANDLE) -> io::Result<()> {
    let mut member = 0i32;
    // SAFETY: callers keep both `process` and `job` live during this query.
    unsafe { check(IsProcessInJob(process, job, &mut member))? };
    if member == 0 {
        return Err(io::Error::other("process is not a member of exclusive job"));
    }
    // SAFETY: `job` is live and class matches `JOBOBJECT_EXTENDED_LIMIT_INFORMATION`.
    let applied: JOBOBJECT_EXTENDED_LIMIT_INFORMATION =
        unsafe { query_job_info(job, JobObjectExtendedLimitInformation)? };
    let flags = applied.BasicLimitInformation.LimitFlags;
    if flags & REQUIRED_BASE_LIMIT_FLAGS != REQUIRED_BASE_LIMIT_FLAGS
        || flags & FORBIDDEN_BREAKAWAY_FLAGS != 0
    {
        return Err(io::Error::other("exclusive job flags degraded"));
    }
    Ok(())
}

fn duplicate_inheritable(source: &impl AsRawHandle) -> io::Result<OwnedHandle> {
    let mut dup = null_mut();
    // SAFETY: `source` stays live; `GetCurrentProcess()` returns the host pseudo-handle.
    unsafe {
        let host = GetCurrentProcess();
        check(DuplicateHandle(
            host,
            source.as_raw_handle(),
            host,
            &mut dup,
            0,
            1,
            DUPLICATE_SAME_ACCESS,
        ))?;
        Ok(OwnedHandle::from_raw_handle(dup))
    }
}

fn prepare_stdio_pipes() -> io::Result<ChildStdioPipes> {
    let (stdin_r, stdin_w) = io::pipe()?;
    drop(stdin_w);
    let (stdout_r, stdout_w) = io::pipe()?;
    let (stderr_r, stderr_w) = io::pipe()?;
    let handles = [
        duplicate_inheritable(&stdin_r)?,
        duplicate_inheritable(&stdout_w)?,
        duplicate_inheritable(&stderr_w)?,
    ];
    drop((stdin_r, stdout_w, stderr_w));
    Ok(ChildStdioPipes {
        handles,
        stdout: stdout_r,
        stderr: stderr_r,
    })
}

/// # Safety
/// `stdio` and its handles must stay live until `CreateProcessW` returns and the guard drops.
unsafe fn init_handle_list(
    stdio: &[HANDLE; 3],
) -> io::Result<(ProcThreadAttrs, LPPROC_THREAD_ATTRIBUTE_LIST)> {
    let mut bytes = 0usize;
    // SAFETY: querying attribute list size, initializing aligned storage, and setting handle list.
    unsafe {
        InitializeProcThreadAttributeList(null_mut(), 1, 0, &mut bytes);
        if bytes == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buf = vec![0usize; bytes.div_ceil(size_of::<usize>())];
        let list = buf.as_mut_ptr().cast();
        check(InitializeProcThreadAttributeList(list, 1, 0, &mut bytes))?;
        let guard = ProcThreadAttrs(buf);
        check(UpdateProcThreadAttribute(
            list,
            0,
            PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
            stdio.as_ptr().cast::<c_void>(),
            size_of_val(stdio),
            null_mut(),
            null_mut(),
        ))?;
        Ok((guard, list))
    }
}

fn push_windows_quoted_arg(out: &mut String, arg: &str) {
    let needs_quote = arg.is_empty()
        || arg
            .chars()
            .any(|c| matches!(c, ' ' | '\t' | '"' | '\n' | '\x0b'));
    if !needs_quote {
        return out.push_str(arg);
    }
    out.push('"');
    let mut bs = 0usize;
    for ch in arg.chars() {
        match ch {
            '\\' => bs += 1,
            '"' => {
                out.extend(std::iter::repeat_n('\\', bs * 2 + 1));
                out.push('"');
                bs = 0;
            }
            _ => {
                out.extend(std::iter::repeat_n('\\', bs));
                bs = 0;
                out.push(ch);
            }
        }
    }
    out.extend(std::iter::repeat_n('\\', bs * 2));
    out.push('"');
}

fn build_command_line(program: &Path, args: &[String]) -> io::Result<Vec<u16>> {
    let exe = program
        .to_str()
        .ok_or_else(|| io::Error::other("non-Unicode program path"))?;
    let mut line = String::new();
    push_windows_quoted_arg(&mut line, exe);
    for arg in args {
        line.push(' ');
        push_windows_quoted_arg(&mut line, arg);
    }
    wide(OsStr::new(&line))
}

fn build_env_block(policy: &EnvironmentPolicy) -> io::Result<Vec<u16>> {
    let mut folded: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut put = |k: &str, v: &str| -> io::Result<()> {
        if k.is_empty() || k.contains(['=', '\0']) || v.contains('\0') {
            return Err(io::Error::other("invalid environment entry"));
        }
        folded.insert(k.to_lowercase(), (k.to_string(), v.to_string()));
        Ok(())
    };
    match policy {
        EnvironmentPolicy::MinimalAllowlist(map) => {
            for (k, v) in map {
                put(k, v)?;
            }
        }
        EnvironmentPolicy::SelectedHostKeys {
            inherit_keys,
            overrides,
        } => {
            for key in inherit_keys {
                if let Some(val) = env::var_os(key) {
                    let s = val
                        .into_string()
                        .map_err(|_| io::Error::other("non-Unicode env"))?;
                    put(key, &s)?;
                }
            }
            for (k, v) in overrides {
                put(k, v)?;
            }
        }
    }
    let mut block = Vec::new();
    for (_, (k, v)) in folded {
        block.extend(
            k.encode_utf16()
                .chain([b'=' as u16])
                .chain(v.encode_utf16())
                .chain([0]),
        );
    }
    if block.is_empty() {
        block.push(0);
    }
    block.push(0);
    Ok(block)
}

fn create_suspended_process(
    spec: &ManagedSpawnSpec,
    env_block: &[u16],
    pipes: Option<&ChildStdioPipes>,
) -> io::Result<(OwnedHandle, OwnedHandle, u32)> {
    let exe = wide(spec.program.as_os_str())?;
    let mut cmd = build_command_line(&spec.program, &spec.args)?;
    let cwd = spec
        .cwd
        .as_deref()
        .map(|p| wide(p.as_os_str()))
        .transpose()?;
    let (mut info, mut si) = (PROCESS_INFORMATION::default(), STARTUPINFOEXW::default());
    let mut flags = CREATE_SUSPENDED | CREATE_NO_WINDOW | CREATE_UNICODE_ENVIRONMENT;
    let stdio_raw = pipes.map(|p| p.handles.each_ref().map(AsRawHandle::as_raw_handle));
    let mut inherit = 0i32;
    let _guard = if let Some(ref stdio) = stdio_raw {
        si.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
        si.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        [
            si.StartupInfo.hStdInput,
            si.StartupInfo.hStdOutput,
            si.StartupInfo.hStdError,
        ] = *stdio;
        // SAFETY: `stdio` stays live across `CreateProcessW`; `_guard` drops on return.
        let (guard, list) = unsafe { init_handle_list(stdio)? };
        si.lpAttributeList = list;
        flags |= EXTENDED_STARTUPINFO_PRESENT;
        inherit = 1;
        Some(guard)
    } else {
        si.StartupInfo.cb = size_of::<STARTUPINFOW>() as u32;
        None
    };
    // SAFETY: wide buffers, env block, optional cwd, and handle list outlive `CreateProcessW`.
    unsafe {
        check(CreateProcessW(
            exe.as_ptr(),
            cmd.as_mut_ptr(),
            null(),
            null(),
            inherit,
            flags,
            env_block.as_ptr().cast(),
            cwd.as_deref().map_or(null(), |v| v.as_ptr()),
            &si.StartupInfo,
            &mut info,
        ))?;
        Ok((
            OwnedHandle::from_raw_handle(info.hProcess),
            OwnedHandle::from_raw_handle(info.hThread),
            info.dwProcessId,
        ))
    }
}

/// Spawn a suspended child, assign to `job`, verify membership, then resume main thread.
pub(crate) fn spawn_suspended_and_assign(
    job: &OwnedHandle,
    spec: &ManagedSpawnSpec,
    _limits: &ProcessTreeLimits,
    fault: LaunchFaultInjection,
) -> Result<SpawnedProcess, SpawnAssignFailure> {
    let fail_pre = |stage, detail: String| SpawnAssignFailure {
        stage,
        detail,
        terminated_pid: None,
        create_time_100ns: None,
        termination_confirmed: false,
        close_reason: AdmissionCloseReason::AssignmentFailed,
    };
    if !verify_job_handle_non_inheritable(job).unwrap_or(false) {
        return Err(fail_pre(
            "precheck_job_handle",
            "job handle is inheritable".into(),
        ));
    }
    let env_block = build_env_block(&spec.env).map_err(|e| fail_pre("build_env", e.to_string()))?;
    let pipes = if spec.capture_stdio {
        Some(prepare_stdio_pipes().map_err(|e| fail_pre("prepare_stdio", e.to_string()))?)
    } else {
        None
    };
    let (process, main_thread, pid) = create_suspended_process(spec, &env_block, pipes.as_ref())
        .map_err(|e| fail_pre("create_process", e.to_string()))?;
    let (stdout, stderr) = pipes.map_or((None, None), |p| (Some(p.stdout), Some(p.stderr)));
    let create_time_100ns = query_handle_create_time(process.as_raw_handle()).ok();
    let abort = |stage, detail: String, close_reason| {
        let raw = process.as_raw_handle();
        // SAFETY: `process` is an owned live handle to the suspended child.
        let ok = unsafe {
            let _ = TerminateProcess(raw, 1);
            WaitForSingleObject(raw, FAIL_PATH_TERMINATE_WAIT_MS) == WAIT_OBJECT_0
        };
        SpawnAssignFailure {
            stage,
            detail,
            terminated_pid: Some(pid),
            create_time_100ns,
            termination_confirmed: ok,
            close_reason,
        }
    };
    if fault == LaunchFaultInjection::FailBeforeJobAssign {
        return Err(abort(
            "assign_job",
            "injected FailBeforeJobAssign".into(),
            AdmissionCloseReason::AssignmentFailed,
        ));
    }
    // SAFETY: `job` and `process` are live owned handles; child is still suspended.
    if let Err(e) = unsafe {
        check(AssignProcessToJobObject(
            job.as_raw_handle(),
            process.as_raw_handle(),
        ))
    } {
        return Err(abort(
            "assign_job",
            format!("AssignProcessToJobObject: {e}"),
            AdmissionCloseReason::AssignmentFailed,
        ));
    }
    if let Err(e) = verify_process_in_job(process.as_raw_handle(), job.as_raw_handle()) {
        return Err(abort(
            "verify_job",
            format!("verify_process_in_job: {e}"),
            AdmissionCloseReason::JobVerificationFailed,
        ));
    }
    if fault == LaunchFaultInjection::FailBeforeResume {
        return Err(abort(
            "resume_thread",
            "injected FailBeforeResume".into(),
            AdmissionCloseReason::ResumeFailed,
        ));
    }
    // SAFETY: `main_thread` is live and belongs to the verified suspended child.
    let prev = unsafe { ResumeThread(main_thread.as_raw_handle()) };
    if prev != 1 {
        return Err(abort(
            "resume_thread",
            format!("unexpected suspend count {prev}"),
            AdmissionCloseReason::ResumeFailed,
        ));
    }
    drop(main_thread);
    Ok(SpawnedProcess {
        process,
        pid,
        create_time_100ns: create_time_100ns.unwrap_or(0),
        stdout,
        stderr,
    })
}

/// Terminate every process in `job` and poll until drained or `timeout` elapses.
pub(crate) fn terminate_job_and_drain(
    job: &OwnedHandle,
    timeout: Duration,
) -> io::Result<(u32, u64)> {
    let start = Instant::now();
    // SAFETY: `job` is an owned live Job Object handle.
    unsafe { check(TerminateJobObject(job.as_raw_handle(), 125))? };
    loop {
        let active = query_job_active_processes(job)?;
        let elapsed = start.elapsed();
        if active == 0 || elapsed >= timeout {
            return Ok((active, elapsed.as_millis() as u64));
        }
        thread::sleep(Duration::from_millis(10).min(timeout.saturating_sub(elapsed)));
    }
}

/// Query the number of active processes currently accounted by `job`.
pub fn query_job_active_processes(job: &OwnedHandle) -> io::Result<u32> {
    // SAFETY: `job` is live and class matches `JOBOBJECT_BASIC_ACCOUNTING_INFORMATION`.
    let info: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION =
        unsafe { query_job_info(job.as_raw_handle(), JobObjectBasicAccountingInformation)? };
    Ok(info.ActiveProcesses)
}

/// Return the calling process's open kernel handle count.
pub fn current_process_handle_count() -> io::Result<u32> {
    let mut count = 0u32;
    // SAFETY: `GetCurrentProcess()` returns the pseudo-handle; `count` is writable.
    unsafe { check(GetProcessHandleCount(GetCurrentProcess(), &mut count))? };
    Ok(count)
}

/// Return Windows unbiased interrupt time in 100ns ticks (excludes sleep/hibernate).
pub fn unbiased_interrupt_time_100ns() -> io::Result<u64> {
    let mut time = 0u64;
    // SAFETY: `time` is a writable u64 out-parameter.
    unsafe { check(QueryUnbiasedInterruptTime(&mut time))? };
    Ok(time)
}

/// Return monotonic tick count in milliseconds (includes sleep/hibernate on modern Windows).
pub fn tick_count_ms() -> u64 {
    // SAFETY: `GetTickCount64` takes no arguments and cannot fail.
    unsafe { GetTickCount64() }
}

fn wait_handle_ms(handle: &OwnedHandle, wait_ms: u32) -> io::Result<Option<ExitStatus>> {
    let raw = handle.as_raw_handle();
    // SAFETY: `handle` is live with synchronize and query rights.
    unsafe {
        match WaitForSingleObject(raw, wait_ms) {
            WAIT_TIMEOUT => Ok(None),
            WAIT_OBJECT_0 => {
                let mut code = 0u32;
                check(GetExitCodeProcess(raw, &mut code))?;
                Ok(Some(ExitStatus::from_raw(code)))
            }
            _ => Err(io::Error::last_os_error()),
        }
    }
}

pub(crate) fn try_wait_handle(handle: &OwnedHandle) -> io::Result<Option<ExitStatus>> {
    wait_handle_ms(handle, 0)
}

pub(crate) fn wait_handle_timeout(
    handle: &OwnedHandle,
    timeout: Duration,
) -> io::Result<ExitStatus> {
    wait_handle_ms(handle, timeout.as_millis().min(u32::MAX as u128) as u32)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "timed out waiting for child"))
}

fn open_process_for_verify(pid: u32) -> Result<Option<OwnedHandle>, u32> {
    // SAFETY: requests only synchronize + limited query rights; null indicates failure.
    let raw = unsafe {
        OpenProcess(
            PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION,
            0,
            pid,
        )
    };
    if raw.is_null() {
        // SAFETY: reads thread-local error immediately after failed `OpenProcess`.
        let err = unsafe { GetLastError() };
        return if err == ERROR_INVALID_PARAMETER {
            Ok(None)
        } else {
            Err(err)
        };
    }
    // SAFETY: `raw` is a newly acquired non-null process handle owned by this scope.
    Ok(Some(unsafe { OwnedHandle::from_raw_handle(raw) }))
}

/// Wait for `pid` to exit while guarding against PID reuse via `expected_create_time`.
pub fn wait_pid_exit_verified(
    pid: u32,
    expected_create_time: Option<u64>,
    timeout: Duration,
) -> ProcessWaitEvidence {
    let start = Instant::now();
    let make = |obs, exited, pid_reused, exit_code, detail: String| ProcessWaitEvidence {
        pid,
        expected_create_time_100ns: expected_create_time,
        observed_create_time_100ns: obs,
        exited,
        pid_reused,
        exit_code,
        wait_elapsed_ms: start.elapsed().as_millis() as u64,
        detail,
    };
    if pid == 0 {
        return make(None, false, false, None, "pid 0 is invalid".into());
    }
    let handle = match open_process_for_verify(pid) {
        Ok(Some(h)) => h,
        Ok(None) => return make(None, true, false, None, format!("pid {pid} not present")),
        Err(e) => {
            return make(
                None,
                false,
                false,
                None,
                format!("OpenProcess failed (win32={e})"),
            );
        }
    };
    let observed = query_handle_create_time(handle.as_raw_handle()).ok();
    if let (Some(exp), Some(obs)) = (expected_create_time, observed)
        && obs != exp
    {
        return make(
            Some(obs),
            true,
            true,
            None,
            format!("pid {pid} reused ({exp} != {obs})"),
        );
    }
    let wait_ms = timeout.as_millis().min(u32::MAX as u128) as u32;
    // SAFETY: `handle` owns `PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION`.
    unsafe {
        match WaitForSingleObject(handle.as_raw_handle(), wait_ms) {
            WAIT_OBJECT_0 => {
                let mut code = 0u32;
                let ec =
                    (GetExitCodeProcess(handle.as_raw_handle(), &mut code) != 0).then_some(code);
                make(
                    observed,
                    true,
                    false,
                    ec,
                    format!("pid {pid} exit confirmed"),
                )
            }
            WAIT_TIMEOUT => make(observed, false, false, None, format!("pid {pid} timeout")),
            other => make(
                observed,
                false,
                false,
                None,
                format!("wait returned {other:#x}"),
            ),
        }
    }
}

/// Return `true` only if `pid` is currently running and matches `expected_create_time`.
pub fn is_pid_alive_with_create_time(pid: u32, expected_create_time: u64) -> io::Result<bool> {
    if pid == 0 {
        return Ok(false);
    }
    let Some(handle) =
        open_process_for_verify(pid).map_err(|e| io::Error::from_raw_os_error(e as i32))?
    else {
        return Ok(false);
    };
    // SAFETY: `handle` owns `PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION`.
    match unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) } {
        WAIT_OBJECT_0 => Ok(false),
        WAIT_TIMEOUT => {
            Ok(query_handle_create_time(handle.as_raw_handle())? == expected_create_time)
        }
        _ => Err(io::Error::last_os_error()),
    }
}
