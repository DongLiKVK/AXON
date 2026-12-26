//! Windows FFI is confined to this module. All inputs are owned by the launcher.
use std::{
    ffi::{OsStr, c_void},
    io,
    mem::size_of,
    os::windows::{
        ffi::OsStrExt,
        fs::MetadataExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::ExitStatusExt,
    },
    path::Path,
    process::ExitStatus,
    ptr::{null, null_mut},
    time::Instant,
};

/// Default upper bound on directory entries traversed before invoking recursive ACL updates.
pub const DEFAULT_ACL_PRECHECK_MAX_ENTRIES: usize = 20_000;

/// Bounded precheck and timing metrics captured for one Windows LPAC ACL grant call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AclGrantMetrics {
    pub scanned_entries: usize,
    pub acl_grant_ms: u64,
    pub writable: bool,
}

/// Iterative, reparse-point-safe entry count check that fails fast without leaking paths.
pub(crate) fn check_acl_target_size(dir: &Path, max_entries: usize) -> io::Result<usize> {
    let root_meta = std::fs::symlink_metadata(dir)?;
    if !root_meta.is_dir() || root_meta.file_attributes() & 0x400 != 0 {
        return Err(io::Error::other(
            "sandbox ACL precheck requires a regular directory target",
        ));
    }
    let mut stack = vec![dir.to_path_buf()];
    let mut count = 0usize;
    while let Some(current) = stack.pop() {
        for entry in std::fs::read_dir(&current)? {
            let entry = entry?;
            count = count.saturating_add(1);
            if count > max_entries {
                return Err(io::Error::other(format!(
                    "sandbox ACL precheck rejected directory exceeding {max_entries} entries; narrow grant boundary to minimal worktree or allowlisted subtree"
                )));
            }
            let ft = entry.file_type()?;
            if ft.is_dir() && !ft.is_symlink() {
                let path = entry.path();
                let md = std::fs::symlink_metadata(&path)?;
                if md.file_attributes() & 0x400 == 0 {
                    stack.push(path);
                }
            }
        }
    }
    Ok(count)
}
use windows_sys::Win32::{
    Foundation::*,
    Security::{
        Authorization::*,
        Isolation::{CreateAppContainerProfile, DeleteAppContainerProfile},
        *,
    },
    System::{
        JobObjects::*,
        SystemServices::{JOB_OBJECT_QUERY, JOB_OBJECT_TERMINATE},
        Threading::*,
        WindowsProgramming::PROCESS_CREATION_ALL_APPLICATION_PACKAGES_OPT_OUT,
    },
};

pub(crate) fn check(ok: i32) -> io::Result<()> {
    (ok != 0).then_some(()).ok_or_else(io::Error::last_os_error)
}

pub(crate) fn winerr(status: u32) -> io::Result<()> {
    (status == 0)
        .then_some(())
        .ok_or_else(|| io::Error::from_raw_os_error(status as i32))
}

pub(crate) fn wide(value: &OsStr) -> io::Result<Vec<u16>> {
    let mut v: Vec<_> = value.encode_wide().collect();
    if v.contains(&0) {
        return Err(io::Error::other("NUL in sandbox parameter"));
    }
    v.push(0);
    Ok(v)
}

// A share-denied file is a kernel lease. If the host is killed mid-run Windows
// releases it. The next launcher reclaims only profiles it can exclusively claim.
#[derive(Default)]
struct Profile {
    name: Vec<u16>,
    path: std::path::PathBuf,
    lease: Option<std::fs::File>,
}

impl Profile {
    fn reserve() -> io::Result<Self> {
        use std::os::windows::fs::OpenOptionsExt;
        let base = std::env::var_os("LOCALAPPDATA")
            .ok_or_else(|| io::Error::other("missing LocalAppData"))?;
        let root = Path::new(&base).join("Axon").join("SandboxProfiles");
        std::fs::create_dir_all(&root)?;
        for entry in std::fs::read_dir(&root)?.flatten() {
            let name = entry.file_name();
            let Some(id) = name.to_str().and_then(|n| n.strip_prefix("Axon.")) else {
                continue;
            };
            if id.len() != 32 || !id.bytes().all(|c| c.is_ascii_hexdigit()) {
                continue;
            }
            if let Ok(file) = std::fs::OpenOptions::new()
                .write(true)
                .share_mode(0)
                .open(entry.path())
            {
                drop(Self {
                    name: wide(&name)?,
                    path: entry.path(),
                    lease: Some(file),
                });
            }
        }
        let label = format!("Axon.{}", uuid::Uuid::new_v4().simple());
        let path = root.join(&label);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .share_mode(0)
            .open(&path)?;
        Ok(Self {
            name: wide(OsStr::new(&label))?,
            path,
            lease: Some(file),
        })
    }
}

use crate::probe::SandboxCleanupState;

impl Profile {
    pub(crate) fn close_checked(mut self) -> SandboxCleanupState {
        self.cleanup()
    }

    fn cleanup(&mut self) -> SandboxCleanupState {
        // SAFETY: the NUL-terminated UUID belongs to a profile whose lease we hold.
        let hr = unsafe { DeleteAppContainerProfile(self.name.as_ptr()) };
        drop(self.lease.take());
        let deleted = hr >= 0 || hr as u32 == 0x80070002;
        if deleted {
            let _ = std::fs::remove_file(&self.path);
        }
        let lease = self.path.try_exists().map_err(|e| e.kind());
        if deleted && lease == Ok(false) {
            SandboxCleanupState::Clean
        } else {
            let status = format!("profile HRESULT {hr:#010x}, lease exists: {lease:?}");
            SandboxCleanupState::Unknown(status)
        }
    }
}

impl Drop for Profile {
    fn drop(&mut self) {
        if self.lease.is_some() {
            self.cleanup();
        }
    }
}

pub(crate) struct Identity(pub(crate) PSID, Profile);
impl Identity {
    pub(crate) fn close_checked(mut self) -> SandboxCleanupState {
        let profile = std::mem::take(&mut self.1);
        drop(self);
        profile.close_checked()
    }
}

impl Child {
    pub(crate) fn wait_for_exit(
        mut self,
        timeout: std::time::Duration,
    ) -> io::Result<std::process::ExitStatus> {
        let start = Instant::now();
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                let _ = self.kill();
                return Err(io::ErrorKind::TimedOut.into());
            }
            std::thread::sleep(remaining.min(std::time::Duration::from_millis(10)));
        }
    }
}
impl Drop for Identity {
    fn drop(&mut self) {
        // SAFETY: CreateAppContainerProfile allocated this SID for the caller.
        unsafe {
            FreeSid(self.0);
        }
    }
}

pub(crate) struct Local(pub(crate) *mut c_void);
impl Drop for Local {
    fn drop(&mut self) {
        // SAFETY: Local owns one system-allocated descriptor or ACL.
        unsafe {
            LocalFree(self.0);
        }
    }
}

impl Identity {
    pub(crate) fn temp_subdir(&self) -> String {
        format!(
            "Packages/{}/AC/Temp",
            String::from_utf16_lossy(&self.1.name[..self.1.name.len() - 1])
        )
    }
    pub(crate) fn new() -> io::Result<Self> {
        // Use one ephemeral profile per verification with no network capabilities.
        let profile = Profile::reserve()?;
        let name = &profile.name;
        let mut sid = null_mut();
        let label = name.as_ptr();
        // SAFETY: name is NUL terminated and sid is a valid out pointer.
        let hr = unsafe { CreateAppContainerProfile(label, label, label, null(), 0, &mut sid) };
        if hr < 0 || sid.is_null() {
            return Err(io::Error::other(format!(
                "AppContainer SID HRESULT {hr:#x}"
            )));
        }
        Ok(Self(sid, profile))
    }

    // Only used on new, empty, Axon-owned directories before any guest is started.
    pub(crate) fn grant(&self, dir: &Path, writable: bool) -> io::Result<AclGrantMetrics> {
        self.grant_with_limit(dir, writable, DEFAULT_ACL_PRECHECK_MAX_ENTRIES)
    }

    pub(crate) fn grant_with_limit(
        &self,
        dir: &Path,
        writable: bool,
        max_entries: usize,
    ) -> io::Result<AclGrantMetrics> {
        let scanned_entries = check_acl_target_size(dir, max_entries)?;
        let path = wide(dir.as_os_str())?;
        let mut old = null_mut();
        let mut sd = null_mut();
        let mut acl = null_mut();
        let access = EXPLICIT_ACCESS_W {
            grfAccessPermissions: if writable { 0x1301bf } else { 0x1200a9 }, // Modify or read + execute
            grfAccessMode: GRANT_ACCESS,
            grfInheritance: CONTAINER_INHERIT_ACE | OBJECT_INHERIT_ACE,
            Trustee: TRUSTEE_W {
                TrusteeForm: TRUSTEE_IS_SID,
                ptstrName: self.0.cast(),
                ..Default::default()
            },
        };
        let acl_grant_ms;
        // SAFETY: path and SID outlive all calls. The original ACL belongs to sd.
        // The new ACL and both descriptors are released only after applying them.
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
            winerr(SetEntriesInAclW(1, &access, old, &mut acl))?;
            let _acl = Local(acl.cast());
            let acl_t0 = Instant::now();
            winerr(SetNamedSecurityInfoW(
                path.as_ptr(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                acl,
                null(),
            ))?;
            if writable {
                let label = wide(OsStr::new("S:(ML;OICI;NW;;;LW)"))?;
                let mut desc = null_mut();
                check(ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    label.as_ptr(),
                    SDDL_REVISION_1,
                    &mut desc,
                    null_mut(),
                ))
                .map_err(|e| {
                    io::Error::other(format!(
                        "ConvertStringSecurityDescriptorToSecurityDescriptorW: {e}"
                    ))
                })?;
                let _desc = Local(desc);
                let (mut present, mut defaulted, mut sacl) = (0, 0, null_mut());
                check(GetSecurityDescriptorSacl(
                    desc,
                    &mut present,
                    &mut sacl,
                    &mut defaulted,
                ))
                .map_err(|e| io::Error::other(format!("GetSecurityDescriptorSacl: {e}")))?;
                check(present)?;
                winerr(SetNamedSecurityInfoW(
                    path.as_ptr(),
                    SE_FILE_OBJECT,
                    LABEL_SECURITY_INFORMATION,
                    null_mut(),
                    null_mut(),
                    null(),
                    sacl,
                ))?;
            }
            acl_grant_ms = acl_t0.elapsed().as_millis() as u64;
        }
        Ok(AclGrantMetrics {
            scanned_entries,
            acl_grant_ms,
            writable,
        })
    }
}

fn create_job(policy: crate::Limits, name: Option<&[u16]>) -> io::Result<OwnedHandle> {
    if !(1..=100).contains(&policy.cpu_percent)
        || policy.active_processes == 0
        || policy.memory_mib == 0
    {
        return Err(io::Error::other("invalid job caps"));
    }
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    let basic = &mut limits.BasicLimitInformation;
    basic.LimitFlags = JOB_OBJECT_LIMIT_ACTIVE_PROCESS
        | JOB_OBJECT_LIMIT_JOB_MEMORY
        | JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION
        | JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    basic.ActiveProcessLimit = policy.active_processes;
    limits.JobMemoryLimit = policy
        .memory_mib
        .checked_mul(1024 * 1024)
        .ok_or_else(|| io::Error::other("memory limit overflow"))?;
    let cpu = JOBOBJECT_CPU_RATE_CONTROL_INFORMATION {
        ControlFlags: JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP,
        Anonymous: JOBOBJECT_CPU_RATE_CONTROL_INFORMATION_0 {
            CpuRate: policy.cpu_percent * 100,
        },
    };
    let ui = JOBOBJECT_BASIC_UI_RESTRICTIONS {
        UIRestrictionsClass: 0x1ff,
    };
    // SAFETY: the optional NUL-terminated name stays live. The handle is not inheritable.
    // Each information class receives its matching Win32 type and exact size.
    unsafe {
        SetLastError(0);
        let raw = CreateJobObjectW(null(), name.map_or(null(), |v| v.as_ptr()));
        let existed = GetLastError() == ERROR_ALREADY_EXISTS;
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        let job = OwnedHandle::from_raw_handle(raw);
        if existed {
            return Err(io::Error::other("swarm job already exists"));
        }
        check(SetInformationJobObject(
            raw,
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast(),
            size_of_val(&limits) as u32,
        ))
        .map_err(|e| io::Error::other(format!("SetInformationJobObject: {e}")))?;
        check(SetInformationJobObject(
            raw,
            JobObjectCpuRateControlInformation,
            (&raw const cpu).cast(),
            size_of_val(&cpu) as u32,
        ))
        .map_err(|e| io::Error::other(format!("SetInformationJobObject: {e}")))?;
        if name.is_none() {
            check(SetInformationJobObject(
                raw,
                JobObjectBasicUIRestrictions,
                (&raw const ui).cast(),
                size_of_val(&ui) as u32,
            ))
            .map_err(|e| io::Error::other(format!("SetInformationJobObject: {e}")))?;
        }
        let mut applied = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        let mut rate = JOBOBJECT_CPU_RATE_CONTROL_INFORMATION::default();
        check(QueryInformationJobObject(
            raw,
            JobObjectExtendedLimitInformation,
            (&raw mut applied).cast(),
            size_of_val(&applied) as u32,
            null_mut(),
        ))?;
        check(QueryInformationJobObject(
            raw,
            JobObjectCpuRateControlInformation,
            (&raw mut rate).cast(),
            size_of_val(&rate) as u32,
            null_mut(),
        ))?;
        let expected = &limits.BasicLimitInformation;
        let actual = &applied.BasicLimitInformation;
        if actual.LimitFlags & expected.LimitFlags != expected.LimitFlags
            || actual.ActiveProcessLimit != expected.ActiveProcessLimit
            || applied.JobMemoryLimit != limits.JobMemoryLimit
            || rate.ControlFlags != cpu.ControlFlags
            || rate.Anonymous.CpuRate != cpu.Anonymous.CpuRate
        {
            return Err(io::Error::other("Windows did not apply sandbox job limits"));
        }
        Ok(job)
    }
}

struct Attributes(Vec<usize>);
impl Drop for Attributes {
    fn drop(&mut self) {
        // SAFETY: this storage belongs to an initialized attribute list.
        unsafe {
            DeleteProcThreadAttributeList(self.0.as_mut_ptr().cast());
        }
    }
}

fn inheritable(source: &impl AsRawHandle) -> io::Result<OwnedHandle> {
    let mut handle = null_mut();
    // SAFETY: the source stays open. DuplicateHandle creates a distinct handle.
    unsafe {
        let host = GetCurrentProcess();
        check(DuplicateHandle(
            host,
            source.as_raw_handle(),
            host,
            &mut handle,
            0,
            1,
            DUPLICATE_SAME_ACCESS,
        ))
        .map_err(|e| io::Error::other(format!("DuplicateHandle: {e}")))?;
        Ok(OwnedHandle::from_raw_handle(handle))
    }
}

// Only the dedicated CLI host joins this job. All of its Git helpers and nested
// validators inherit membership. Closing the last handle also kills descendants.
static SWARM: std::sync::OnceLock<OwnedHandle> = std::sync::OnceLock::new();

// Dedicated CLI hosts join this outer Job before their private run Job.
// The coordinator holds its file lock across open/create and assignment.
static FLEET: std::sync::OnceLock<OwnedHandle> = std::sync::OnceLock::new();

fn fleet_name(id: uuid::Uuid) -> io::Result<Vec<u16>> {
    wide(OsStr::new(&format!("Global\\Axon.Fleet.{}", id.simple())))
}

/// Returns true for a nested CLI already accounted for by its ancestor.
pub fn bind_fleet(id: uuid::Uuid, caps: crate::Limits) -> io::Result<bool> {
    use windows_sys::Win32::System::SystemServices::JOB_OBJECT_ASSIGN_PROCESS;
    let name = fleet_name(id)?;
    let job = match open_job(&name, JOB_OBJECT_ASSIGN_PROCESS | JOB_OBJECT_QUERY) {
        Ok(job) => job,
        Err(e) if e.kind() == io::ErrorKind::NotFound => create_job(caps, Some(&name))?,
        Err(e) => return Err(e),
    };
    let raw = job.as_raw_handle();
    let usage = job_usage(&job)?;
    if usage.caps != caps {
        return Err(io::Error::other("global job limits do not match policy"));
    }
    let mut inherited = 0;
    // SAFETY: the owned handle and process pseudo-handle stay live throughout.
    unsafe {
        let process = GetCurrentProcess();
        check(IsProcessInJob(process, raw, &mut inherited))?;
        if inherited == 0 {
            if usage.active >= caps.active_processes {
                return Err(io::Error::other("global process limit reached"));
            }
            check(AssignProcessToJobObject(raw, process))
                .map_err(|e| io::Error::other(format!("bind global job: {e}")))?;
        }
        member_of(process, raw)?;
    }
    FLEET
        .set(job)
        .map_err(|_| io::Error::other("global job already bound"))?;
    Ok(inherited != 0)
}

pub fn fleet_usage(id: uuid::Uuid) -> io::Result<Usage> {
    job_usage(&open_job(&fleet_name(id)?, JOB_OBJECT_QUERY)?)
}

pub fn stop_fleet(id: uuid::Uuid) -> io::Result<()> {
    let job = open_job(&fleet_name(id)?, JOB_OBJECT_TERMINATE | JOB_OBJECT_QUERY)?;
    terminate_and_wait(job)
}

fn swarm_name(id: uuid::Uuid) -> io::Result<Vec<u16>> {
    wide(OsStr::new(&format!("Global\\Axon.Swarm.{}", id.simple())))
}

fn member_of(process: HANDLE, job: HANDLE) -> io::Result<()> {
    let mut member = 0;
    // SAFETY: callers keep both handles live for the synchronous query.
    unsafe {
        check(IsProcessInJob(process, job, &mut member))?;
    }
    if member == 0 {
        return Err(io::Error::other("missing aggregate job membership"));
    }
    Ok(())
}

/// Irreversible for this process. Call only in an Axon command dedicated to a run.
pub fn bind_swarm(id: uuid::Uuid, limits: crate::Limits) -> io::Result<()> {
    if SWARM.get().is_some() {
        return Err(io::Error::other("swarm already bound"));
    }
    let name = swarm_name(id)?;
    let job = create_job(limits, Some(&name))?;
    // SAFETY: the host owns the handle. Assignment precedes all child creation.
    unsafe {
        check(AssignProcessToJobObject(
            job.as_raw_handle(),
            GetCurrentProcess(),
        ))
        .map_err(|e| io::Error::other(format!("bind swarm job: {e}")))?;
        member_of(GetCurrentProcess(), job.as_raw_handle())?;
    }
    SWARM
        .set(job)
        .map_err(|_| io::Error::other("concurrent swarm binding"))
}

fn open_swarm(id: uuid::Uuid, rights: u32) -> io::Result<OwnedHandle> {
    open_job(&swarm_name(id)?, rights)
}

fn open_job(name: &[u16], rights: u32) -> io::Result<OwnedHandle> {
    // SAFETY: the name is NUL terminated. A successful open transfers ownership.
    unsafe {
        let raw = OpenJobObjectW(rights, 0, name.as_ptr());
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(OwnedHandle::from_raw_handle(raw))
    }
}

pub fn stop_swarm(id: uuid::Uuid) -> io::Result<()> {
    terminate_and_wait(open_swarm(id, JOB_OBJECT_TERMINATE | JOB_OBJECT_QUERY)?)
}

fn terminate_and_wait(job: OwnedHandle) -> io::Result<()> {
    // SAFETY: keep this job handle open until termination is confirmed.
    unsafe {
        check(TerminateJobObject(job.as_raw_handle(), 125))?;
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: the structure and length match the accounting class.
        unsafe {
            check(QueryInformationJobObject(
                job.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&raw mut info).cast(),
                size_of_val(&info) as u32,
                null_mut(),
            ))?;
        }
        if info.ActiveProcesses == 0 {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "swarm stop not confirmed",
            ));
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[derive(Debug)]
pub struct Usage {
    pub active: u32,
    pub total: u32,
    pub peak_bytes: usize,
    pub current_bytes: u64,
    pub cpu_100ns: i64,
    pub caps: crate::Limits,
}

pub fn swarm_usage(id: uuid::Uuid) -> io::Result<Usage> {
    job_usage(&open_swarm(id, JOB_OBJECT_QUERY)?)
}

fn job_usage(job: &OwnedHandle) -> io::Result<Usage> {
    let raw = job.as_raw_handle();
    let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    let mut cpu = JOBOBJECT_CPU_RATE_CONTROL_INFORMATION::default();
    // SAFETY: the job stays open. Buffers and sizes match their information classes.
    // create_job uses the CpuRate variant with the hard cap flag.
    unsafe {
        check(QueryInformationJobObject(
            raw,
            JobObjectBasicAccountingInformation,
            (&raw mut info).cast(),
            size_of_val(&info) as u32,
            null_mut(),
        ))?;
        check(QueryInformationJobObject(
            raw,
            JobObjectExtendedLimitInformation,
            (&raw mut limits).cast(),
            size_of_val(&limits) as u32,
            null_mut(),
        ))?;
        check(QueryInformationJobObject(
            raw,
            JobObjectCpuRateControlInformation,
            (&raw mut cpu).cast(),
            size_of_val(&cpu) as u32,
            null_mut(),
        ))?;
        let required = JOB_OBJECT_LIMIT_ACTIVE_PROCESS
            | JOB_OBJECT_LIMIT_JOB_MEMORY
            | JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION
            | JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let flags = limits.BasicLimitInformation.LimitFlags;
        if flags & required != required
            || flags & (JOB_OBJECT_LIMIT_BREAKAWAY_OK | JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK) != 0
            || cpu.ControlFlags
                != (JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP)
            || cpu.Anonymous.CpuRate % 100 != 0
            || limits.JobMemoryLimit % (1024 * 1024) != 0
        {
            return Err(io::Error::other("unverified job restrictions"));
        }
        let mut usage = JOBOBJECT_LIMIT_VIOLATION_INFORMATION::default();
        check(QueryInformationJobObject(
            raw,
            JobObjectLimitViolationInformation,
            (&raw mut usage).cast(),
            size_of_val(&usage) as u32,
            null_mut(),
        ))?;
        Ok(Usage {
            current_bytes: usage.JobMemory,
            active: info.ActiveProcesses,
            total: info.TotalProcesses,
            peak_bytes: limits.PeakJobMemoryUsed,
            cpu_100ns: info.TotalKernelTime + info.TotalUserTime,
            caps: crate::Limits {
                active_processes: limits.BasicLimitInformation.ActiveProcessLimit,
                memory_mib: limits.JobMemoryLimit / (1024 * 1024),
                cpu_percent: cpu.Anonymous.CpuRate / 100,
            },
        })
    }
}

/// Reject aliases that could expose a file outside a granted input tree.
pub fn single_link(file: &std::fs::File) -> io::Result<bool> {
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };
    let mut meta = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: borrowed file handle and initialized output storage are both live.
    unsafe {
        check(GetFileInformationByHandle(file.as_raw_handle(), &mut meta))?;
    }
    Ok(meta.nNumberOfLinks == 1 && meta.dwFileAttributes & 0x400 == 0)
}

pub struct Child {
    process: OwnedHandle,
    job: OwnedHandle,
    pub stdout: Option<io::PipeReader>,
    pub stderr: Option<io::PipeReader>,
}

impl Child {
    pub fn kill(&mut self) -> io::Result<()> {
        let raw = self.job.as_raw_handle();
        // SAFETY: the job is live. The accounting query writes only the matching
        // structure. Wait for descendants before reusing or removing scratch data.
        unsafe {
            check(TerminateJobObject(raw, 1))?;
            let start = std::time::Instant::now();
            loop {
                let mut state = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
                check(QueryInformationJobObject(
                    raw,
                    JobObjectBasicAccountingInformation,
                    (&raw mut state).cast(),
                    size_of_val(&state) as u32,
                    null_mut(),
                ))?;
                if state.ActiveProcesses == 0 {
                    return Ok(());
                }
                if start.elapsed() > std::time::Duration::from_secs(2) {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "sandbox job failed to drain",
                    ));
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn job_violation_flags(&self) -> io::Result<(u32, usize)> {
        let raw = self.job.as_raw_handle();
        let mut ext = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: job handle is live; structs match their QueryInformationJobObject classes.
        unsafe {
            check(QueryInformationJobObject(
                raw,
                JobObjectExtendedLimitInformation,
                (&raw mut ext).cast(),
                size_of_val(&ext) as u32,
                null_mut(),
            ))?;
            check(QueryInformationJobObject(
                raw,
                JobObjectBasicAccountingInformation,
                (&raw mut accounting).cast(),
                size_of_val(&accounting) as u32,
                null_mut(),
            ))?;
        }
        Ok((accounting.TotalProcesses, ext.PeakJobMemoryUsed))
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        let process = self.process.as_raw_handle();
        // SAFETY: the process handle and exit code storage are valid for this call.
        unsafe {
            match WaitForSingleObject(process, 0) {
                WAIT_TIMEOUT => Ok(None),
                WAIT_OBJECT_0 => {
                    let mut code = 0;
                    check(GetExitCodeProcess(process, &mut code))
                        .map_err(|e| io::Error::other(format!("GetExitCodeProcess: {e}")))?;
                    // Descendants must die before the host waits for pipe EOF.
                    self.kill()?;
                    Ok(Some(ExitStatus::from_raw(code)))
                }
                _ => Err(io::Error::last_os_error()),
            }
        }
    }
}

// Check effective rights without creating a file or changing any host ACL.
fn verify_lpac(token: &OwnedHandle, allowed: &[SID_AND_ATTRIBUTES]) -> io::Result<()> {
    // SAFETY: both tokens stay live. The descriptor is allocated by Windows and
    // released with LocalFree. The kernel returns SID pointers into the aligned
    // token buffer. Check its length and entry count before forming the slice.
    unsafe {
        let mut duplicate = null_mut();
        check(DuplicateToken(
            token.as_raw_handle(),
            SecurityIdentification,
            &mut duplicate,
        ))?;
        let identity = OwnedHandle::from_raw_handle(duplicate);
        // Test the effective opt-out on an in-memory descriptor. Everyone passes
        // the user check. The package check grants bit 1 to ALL APPLICATION
        // PACKAGES and bit 2 to ALL RESTRICTED APPLICATION PACKAGES.
        let sddl = wide(OsStr::new(
            "O:SYG:SYD:(A;;0x3;;;WD)(A;;0x1;;;S-1-15-2-1)(A;;0x2;;;S-1-15-2-2)",
        ))?;
        let mut sd = null_mut();
        check(ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            null_mut(),
        ))?;
        let _descriptor = Local(sd);
        for (bit, required) in [(1, false), (2, true)] {
            let mut privileges = PRIVILEGE_SET::default();
            let mut bytes = size_of_val(&privileges) as u32;
            let (mut granted, mut passed) = (0, 0);
            check(AccessCheck(
                sd,
                identity.as_raw_handle(),
                bit,
                &GENERIC_MAPPING::default(),
                &mut privileges,
                &mut bytes,
                &mut granted,
                &mut passed,
            ))?;
            if (passed != 0) != required || granted != if required { bit } else { 0 } {
                return Err(io::Error::other(format!(
                    "LPAC access check failed for bit {bit}, granted {granted}"
                )));
            }
        }
        let mut len = 0;
        let offset = std::mem::offset_of!(TOKEN_GROUPS, Groups);
        let entries = std::mem::size_of_val(allowed);
        let capacity = offset + entries + allowed.len() * SECURITY_MAX_SID_SIZE as usize;
        let mut groups = vec![0usize; capacity.div_ceil(size_of::<usize>())];
        check(GetTokenInformation(
            token.as_raw_handle(),
            TokenCapabilities,
            groups.as_mut_ptr().cast(),
            capacity as u32,
            &mut len,
        ))
        .map_err(|e| io::Error::other(format!("query capabilities: {e}")))?;
        if (len as usize) < offset + entries
            || len as usize > capacity
            || (*groups.as_ptr().cast::<TOKEN_GROUPS>()).GroupCount as usize != allowed.len()
        {
            return Err(io::Error::other("unexpected sandbox capability count"));
        }
        let actual = std::slice::from_raw_parts(
            groups
                .as_ptr()
                .cast::<u8>()
                .add(offset)
                .cast::<SID_AND_ATTRIBUTES>(),
            allowed.len(),
        );
        for cap in actual {
            if cap.Sid.is_null() || !allowed.iter().any(|a| EqualSid(cap.Sid, a.Sid) != 0) {
                return Err(io::Error::other("unexpected sandbox capability"));
            }
        }
    }
    Ok(())
}

// Validate the actual process token and job membership before guest code runs.
fn verify_process(
    process: HANDLE,
    job: HANDLE,
    id: &Identity,
    allowed: &[SID_AND_ATTRIBUTES],
) -> io::Result<()> {
    let mut raw = null_mut();
    let mut member = 0;
    // SAFETY: handles and SID stay live. The aligned information buffer holds the
    // returned token structure and SID until comparison. The token handle is owned.
    unsafe {
        check(IsProcessInJob(process, job, &mut member))?;
        if member == 0 {
            return Err(io::Error::other("sandbox job membership missing"));
        }
        if let Some(outer) = FLEET.get() {
            member_of(process, outer.as_raw_handle())?;
        }
        if let Some(global) = SWARM.get() {
            member_of(process, global.as_raw_handle())?;
        }
        check(OpenProcessToken(
            process,
            TOKEN_QUERY | TOKEN_DUPLICATE,
            &mut raw,
        ))?;
        let token = OwnedHandle::from_raw_handle(raw);
        let mut value = 0u32;
        let mut len = 0;
        check(GetTokenInformation(
            token.as_raw_handle(),
            TokenIsAppContainer,
            (&raw mut value).cast(),
            size_of::<u32>() as u32,
            &mut len,
        ))?;
        if value == 0 || len != size_of::<u32>() as u32 {
            return Err(io::Error::other("process is outside the AppContainer"));
        }
        // A matching package SID alone also accepts a normal AppContainer.
        // Check the LPAC opt-out and the complete capability allowlist before resume.
        verify_lpac(&token, allowed)?;
        let capacity = size_of::<TOKEN_APPCONTAINER_INFORMATION>() + SECURITY_MAX_SID_SIZE as usize;
        let mut data = vec![0usize; capacity.div_ceil(size_of::<usize>())];
        check(GetTokenInformation(
            token.as_raw_handle(),
            TokenAppContainerSid,
            data.as_mut_ptr().cast(),
            capacity as u32,
            &mut len,
        ))?;
        let sid = (*data.as_ptr().cast::<TOKEN_APPCONTAINER_INFORMATION>()).TokenAppContainer;
        if sid.is_null() || EqualSid(sid, id.0) == 0 {
            return Err(io::Error::other("incorrect sandbox container identity"));
        }
    }
    Ok(())
}

pub(crate) use crate::windows_acl::SavedIntegrityLabel;

pub(crate) struct LaunchOptions<'a> {
    pub(crate) limits: crate::Limits,
    pub(crate) allow_network: bool,
    pub(crate) exe: &'a Path,
    pub(crate) command: &'a OsStr,
    pub(crate) cwd: &'a Path,
    pub(crate) env: &'a [u16],
}

pub(crate) fn launch(
    id: &Identity,
    cargo: bool,
    exe: &Path,
    command: &OsStr,
    cwd: &Path,
    env: &[u16],
) -> io::Result<Child> {
    launch_with_options(
        id,
        LaunchOptions {
            limits: crate::limits(cargo),
            allow_network: false,
            exe,
            command,
            cwd,
            env,
        },
    )
}

/// Initializes a 4-entry process/thread attribute list for LPAC sandbox launch.
///
/// # Safety
/// `caps`, `opt_out`, `jobs`, and `stdio` (including the SID/capability pointers inside
/// `caps` and all handles in `jobs`/`stdio`) must remain valid and unmoved until after
/// `CreateProcessW` returns and the returned `Attributes` guard is dropped.
unsafe fn init_attribute_list(
    caps: &SECURITY_CAPABILITIES,
    opt_out: &u32,
    jobs: &[HANDLE],
    stdio: &[HANDLE],
) -> io::Result<(Attributes, LPPROC_THREAD_ATTRIBUTE_LIST)> {
    let mut bytes = 0;
    // SAFETY: storage is pointer-aligned. Caller guarantees all four attribute
    // values, handles, and SID buffers stay live until CreateProcessW returns.
    unsafe {
        InitializeProcThreadAttributeList(null_mut(), 4, 0, &mut bytes);
        if bytes == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buf = vec![0usize; bytes.div_ceil(size_of::<usize>())];
        let list = buf.as_mut_ptr().cast();
        check(InitializeProcThreadAttributeList(list, 4, 0, &mut bytes))
            .map_err(|e| io::Error::other(format!("InitializeProcThreadAttributeList: {e}")))?;
        let attrs = Attributes(buf);
        for (attr, value, len) in [
            (
                PROC_THREAD_ATTRIBUTE_SECURITY_CAPABILITIES,
                (&raw const *caps).cast::<c_void>(),
                size_of_val(caps),
            ),
            (
                PROC_THREAD_ATTRIBUTE_ALL_APPLICATION_PACKAGES_POLICY,
                (&raw const *opt_out).cast(),
                size_of_val(opt_out),
            ),
            (
                PROC_THREAD_ATTRIBUTE_JOB_LIST,
                jobs.as_ptr().cast(),
                size_of_val(jobs),
            ),
            (
                PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
                stdio.as_ptr().cast(),
                size_of_val(stdio),
            ),
        ] {
            check(UpdateProcThreadAttribute(
                list,
                0,
                attr as usize,
                value,
                len,
                null_mut(),
                null_mut(),
            ))
            .map_err(|e| io::Error::other(format!("UpdateProcThreadAttribute: {e}")))?;
        }
        Ok((attrs, list))
    }
}

pub(crate) fn launch_with_options(id: &Identity, opts: LaunchOptions<'_>) -> io::Result<Child> {
    let exe = wide(opts.exe.as_os_str())?;
    let mut cmd = wide(opts.command)?;
    let cwd = wide(opts.cwd.as_os_str())?;
    let job = create_job(opts.limits, None)?;
    let (input, eof) = io::pipe()?;
    drop(eof);
    let (stdout, out) = io::pipe()?;
    let (stderr, err) = io::pipe()?;
    let handles = [inheritable(&input)?, inheritable(&out)?, inheritable(&err)?];
    let stdio = handles.each_ref().map(AsRawHandle::as_raw_handle);
    let jobs = [job.as_raw_handle()];
    let cap_names: &[&str] = if opts.allow_network {
        &["registryRead", "internetClient"]
    } else {
        // Strict mode: zero network capability SIDs. Only registryRead for Winsock init.
        &["registryRead"]
    };
    let (_owners, mut permissions) = derive_capabilities(cap_names)?;
    let caps = SECURITY_CAPABILITIES {
        AppContainerSid: id.0,
        Capabilities: permissions.as_mut_ptr(),
        CapabilityCount: permissions.len() as u32,
        Reserved: 0,
    };
    let opt_out = PROCESS_CREATION_ALL_APPLICATION_PACKAGES_OPT_OUT;
    let mut info = PROCESS_INFORMATION::default();
    let mut si = STARTUPINFOEXW::default();
    si.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
    si.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    [
        si.StartupInfo.hStdInput,
        si.StartupInfo.hStdOutput,
        si.StartupInfo.hStdError,
    ] = stdio;
    // SAFETY: storage is pointer-aligned. All four values, handles, SID and UTF-16
    // buffers stay live until CreateProcessW returns. Job membership is atomic with
    // process creation. Neither the Job handle nor host files are inherited.
    unsafe {
        let (_list, list) = init_attribute_list(&caps, &opt_out, &jobs, &stdio)?;
        si.lpAttributeList = list;
        check(CreateProcessW(
            exe.as_ptr(),
            cmd.as_mut_ptr(),
            null(),
            null(),
            1,
            CREATE_SUSPENDED
                | CREATE_NO_WINDOW
                | CREATE_UNICODE_ENVIRONMENT
                | EXTENDED_STARTUPINFO_PRESENT,
            opts.env.as_ptr().cast(),
            cwd.as_ptr(),
            &si.StartupInfo,
            &mut info,
        ))
        .map_err(|e| io::Error::other(format!("CreateProcessW: {e}")))?;
        let process = OwnedHandle::from_raw_handle(info.hProcess);
        let main_thread = OwnedHandle::from_raw_handle(info.hThread);
        if let Err(err) = verify_process(
            process.as_raw_handle(),
            job.as_raw_handle(),
            id,
            &permissions,
        ) {
            TerminateProcess(process.as_raw_handle(), 1);
            return Err(err);
        }
        if ResumeThread(main_thread.as_raw_handle()) != 1 {
            TerminateProcess(process.as_raw_handle(), 1);
            return Err(io::Error::other("sandbox thread failed to resume"));
        }
        Ok(Child {
            process,
            job,
            stdout: Some(stdout),
            stderr: Some(stderr),
        })
    }
}

fn derive_capabilities(names: &[&str]) -> io::Result<(Vec<Local>, Vec<SID_AND_ATTRIBUTES>)> {
    let mut owners = Vec::new();
    let mut values = Vec::new();
    for raw in names {
        let name = wide(OsStr::new(raw))?;
        let (mut groups, mut count, mut ids, mut n) = (null_mut(), 0, null_mut(), 0);
        // SAFETY: the API returns two system-allocated arrays of allocated SIDs.
        // All allocations remain owned in `owners` until after CreateProcessW.
        unsafe {
            check(DeriveCapabilitySidsFromName(
                name.as_ptr(),
                &mut groups,
                &mut count,
                &mut ids,
                &mut n,
            ))?;
            owners.push(Local(groups.cast()));
            owners.push(Local(ids.cast()));
            for i in 0..count {
                owners.push(Local(*groups.add(i as usize)));
            }
            for i in 0..n {
                let sid = *ids.add(i as usize);
                owners.push(Local(sid));
                values.push(SID_AND_ATTRIBUTES {
                    Sid: sid,
                    Attributes: 4,
                });
            }
        }
    }
    Ok((owners, values))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acl_precheck_fails_fast_without_leaking_path_and_records_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let secret_dir = dir.path().join("sensitive_root_marker");
        std::fs::create_dir(&secret_dir).unwrap();
        for i in 0..6 {
            std::fs::write(secret_dir.join(format!("f{i}.txt")), "x").unwrap();
        }
        let err = check_acl_target_size(&secret_dir, 4).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("exceeding 4 entries"), "{msg}");
        assert!(
            !msg.contains("sensitive_root_marker"),
            "error leaked directory path: {msg}"
        );

        let small = dir.path().join("small_ok");
        std::fs::create_dir(&small).unwrap();
        std::fs::write(small.join("a.txt"), "ok").unwrap();
        let id = Identity::new().unwrap();
        let m_ro = id.grant_with_limit(&small, false, 10).unwrap();
        assert_eq!(m_ro.scanned_entries, 1);
        assert!(!m_ro.writable);
        let m_rw = id.grant_with_limit(&small, true, 10).unwrap();
        assert_eq!(m_rw.scanned_entries, 1);
        assert!(m_rw.writable);
        let _ = m_ro.acl_grant_ms + m_rw.acl_grant_ms;
    }
}
