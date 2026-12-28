//! Controlled Windows Job Object process-tree controller and admission state machine.

mod win_job;

use std::{
    collections::BTreeMap, error::Error, fmt, io, os::windows::io::OwnedHandle, path::PathBuf,
    process::ExitStatus, time::Duration,
};

pub use win_job::{
    current_process_handle_count, is_pid_alive_with_create_time, query_job_active_processes,
    tick_count_ms, unbiased_interrupt_time_100ns, wait_pid_exit_verified,
};

/// Platforms whose process-tree isolation backend is not yet implemented or OS-verified.
pub const UNVERIFIED_PLATFORMS: &[&str] = &[
    "linux-cgroup-v2 (unimplemented/unverified)",
    "macos (unimplemented/unverified)",
];

const DEFAULT_SLEEP_WAKE_THRESHOLD_MS: u64 = 5_000;

/// Admission gate state for spawning dedicated processes or registering shared services.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionState {
    Open,
    SuspendedForUiStall,
    Closed,
}

/// Recorded reason explaining why admission left the `Open` state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionCloseReason {
    AssignmentFailed,
    JobVerificationFailed,
    ResumeFailed,
    LeaseExpired,
    SleepWakeDetected { sleep_gap_ms: u64 },
    ExplicitShutdown,
    UiStallSuspended,
    PolicyRejected,
}

/// Ownership classification distinguishing exclusive Job members from external shared services.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessOwnershipClass {
    Dedicated {
        owner_id: String,
        epoch: u64,
        lease_ttl_ms: u64,
    },
    SharedService {
        service_id: String,
        owner_id: String,
        epoch: u64,
        lease_ttl_ms: u64,
        supports_scoped_cancel: bool,
        supports_result_reconciliation: bool,
    },
}

/// Qualified lease record for an external shared service excluded from the dedicated Job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedServiceLease {
    pub service_id: String,
    pub owner_id: String,
    pub epoch: u64,
    pub lease_ttl_ms: u64,
    pub supports_scoped_cancel: bool,
    pub supports_result_reconciliation: bool,
}

/// Explicit environment construction policy for dedicated child processes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnvironmentPolicy {
    MinimalAllowlist(BTreeMap<String, String>),
    SelectedHostKeys {
        inherit_keys: Vec<String>,
        overrides: BTreeMap<String, String>,
    },
}

/// Kernel limits installed and read back on the exclusive Job Object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessTreeLimits {
    pub active_processes: u32,
    pub memory_mib: Option<usize>,
    pub cpu_percent: Option<u32>,
}

impl ProcessTreeLimits {
    /// Validate that all configured limits are positive and within kernel bounds.
    pub fn validate(&self) -> Result<(), ProcessTreeError> {
        if self.active_processes == 0 {
            return Err(ProcessTreeError::InvalidConfig(
                "active_processes must be >= 1".into(),
            ));
        }
        if let Some(mib) = self.memory_mib
            && (mib == 0 || mib.checked_mul(1024 * 1024).is_none())
        {
            return Err(ProcessTreeError::InvalidConfig(
                "memory_mib must be > 0 and fit in usize bytes".into(),
            ));
        }
        if let Some(pct) = self.cpu_percent
            && !(1..=100).contains(&pct)
        {
            return Err(ProcessTreeError::InvalidConfig(
                "cpu_percent must be within 1..=100".into(),
            ));
        }
        Ok(())
    }
}

/// Optional deterministic fault-injection hook for verifying fail-closed launch handling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LaunchFaultInjection {
    #[default]
    None,
    FailBeforeJobAssign,
    FailBeforeResume,
}

/// Launch specification for one dedicated managed child process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedSpawnSpec {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub ownership: ProcessOwnershipClass,
    pub env: EnvironmentPolicy,
    pub capture_stdio: bool,
    pub fault_injection: LaunchFaultInjection,
}

/// Verified exit observation for a PID, guarded against PID reuse by creation time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessWaitEvidence {
    pub pid: u32,
    pub expected_create_time_100ns: Option<u64>,
    pub observed_create_time_100ns: Option<u64>,
    pub exited: bool,
    pub pid_reused: bool,
    pub exit_code: Option<u32>,
    pub wait_elapsed_ms: u64,
    pub detail: String,
}

/// Receipt emitted after terminating and draining the exclusive Job Object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeReapReceipt {
    pub owner_id: String,
    pub epoch: u64,
    pub active_processes_remaining: u32,
    pub drain_elapsed_ms: u64,
    pub admission_state: AdmissionState,
    pub close_reason: Option<AdmissionCloseReason>,
}

/// Errors produced by `ManagedProcessTree` validation, supervision, and launch operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessTreeError {
    AdmissionClosed,
    AdmissionSuspended,
    SharedServiceCannotJoinDedicatedJob,
    SharedServiceUnqualified {
        service_id: String,
        missing: Vec<&'static str>,
    },
    InvalidConfig(String),
    OwnerMismatch,
    EpochMismatch,
    SpawnAssignFailed {
        stage: String,
        detail: String,
        terminated_pid: Option<u32>,
        create_time_100ns: Option<u64>,
        termination_confirmed: bool,
    },
    Io(String),
}

impl fmt::Display for ProcessTreeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AdmissionClosed => f.write_str("process tree admission is closed"),
            Self::AdmissionSuspended => {
                f.write_str("process tree admission is suspended for UI stall")
            }
            Self::SharedServiceCannotJoinDedicatedJob => {
                f.write_str("shared service cannot join a dedicated job object")
            }
            Self::SharedServiceUnqualified {
                service_id,
                missing,
            } => write!(
                f,
                "shared service `{service_id}` unqualified; missing: {}",
                missing.join(", ")
            ),
            Self::InvalidConfig(msg) => write!(f, "invalid process tree config: {msg}"),
            Self::OwnerMismatch => f.write_str("process ownership owner_id mismatch"),
            Self::EpochMismatch => f.write_str("process ownership epoch mismatch"),
            Self::SpawnAssignFailed {
                stage,
                detail,
                terminated_pid,
                termination_confirmed,
                ..
            } => write!(
                f,
                "spawn/assign failed at {stage} (pid={terminated_pid:?}, terminated={termination_confirmed}): {detail}"
            ),
            Self::Io(msg) => write!(f, "process tree I/O error: {msg}"),
        }
    }
}

impl Error for ProcessTreeError {}

/// Handle to a spawned dedicated child process. Never owns the Job Object handle.
pub struct ManagedChild {
    process: OwnedHandle,
    pid: u32,
    create_time_100ns: u64,
    pub stdout: Option<io::PipeReader>,
    pub stderr: Option<io::PipeReader>,
}

impl fmt::Debug for ManagedChild {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedChild")
            .field("pid", &self.pid)
            .field("create_time_100ns", &self.create_time_100ns)
            .field("has_stdout", &self.stdout.is_some())
            .field("has_stderr", &self.stderr.is_some())
            .finish()
    }
}

impl ManagedChild {
    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn create_time_100ns(&self) -> u64 {
        self.create_time_100ns
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        win_job::try_wait_handle(&self.process)
    }

    pub fn wait_timeout(&mut self, timeout: Duration) -> io::Result<ExitStatus> {
        win_job::wait_handle_timeout(&self.process, timeout)
    }
}

/// Sole owner of an exclusive anonymous Windows Job Object and its admission state machine.
pub struct ManagedProcessTree {
    owner_id: String,
    epoch: u64,
    lease_ttl_ms: u64,
    limits: ProcessTreeLimits,
    job: OwnedHandle,
    admission_state: AdmissionState,
    close_reason: Option<AdmissionCloseReason>,
    last_unbiased_100ns: u64,
    last_tick_ms: u64,
    shared_services: Vec<SharedServiceLease>,
}

impl fmt::Debug for ManagedProcessTree {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedProcessTree")
            .field("owner_id", &self.owner_id)
            .field("epoch", &self.epoch)
            .field("lease_ttl_ms", &self.lease_ttl_ms)
            .field("limits", &self.limits)
            .field("admission_state", &self.admission_state)
            .field("close_reason", &self.close_reason)
            .field("shared_service_count", &self.shared_services.len())
            .finish()
    }
}

impl ManagedProcessTree {
    pub fn new(
        owner_id: impl Into<String>,
        epoch: u64,
        lease_ttl_ms: u64,
        limits: ProcessTreeLimits,
    ) -> Result<Self, ProcessTreeError> {
        let owner_id = owner_id.into();
        if owner_id.trim().is_empty() {
            return Err(ProcessTreeError::InvalidConfig(
                "owner_id must be non-empty".into(),
            ));
        }
        if epoch == 0 {
            return Err(ProcessTreeError::InvalidConfig("epoch must be > 0".into()));
        }
        if lease_ttl_ms == 0 {
            return Err(ProcessTreeError::InvalidConfig(
                "lease_ttl_ms must be > 0".into(),
            ));
        }
        limits.validate()?;
        let job = win_job::create_exclusive_job(&limits)
            .map_err(|e| ProcessTreeError::Io(e.to_string()))?;
        let last_unbiased_100ns = win_job::unbiased_interrupt_time_100ns()
            .map_err(|e| ProcessTreeError::Io(e.to_string()))?;
        Ok(Self {
            owner_id,
            epoch,
            lease_ttl_ms,
            limits,
            job,
            admission_state: AdmissionState::Open,
            close_reason: None,
            last_unbiased_100ns,
            last_tick_ms: win_job::tick_count_ms(),
            shared_services: Vec::new(),
        })
    }

    fn require_admission_open(&self) -> Result<(), ProcessTreeError> {
        match self.admission_state {
            AdmissionState::Open => Ok(()),
            AdmissionState::SuspendedForUiStall => Err(ProcessTreeError::AdmissionSuspended),
            AdmissionState::Closed => Err(ProcessTreeError::AdmissionClosed),
        }
    }

    pub fn spawn_dedicated(
        &mut self,
        spec: &ManagedSpawnSpec,
    ) -> Result<ManagedChild, ProcessTreeError> {
        self.require_admission_open()?;
        match &spec.ownership {
            ProcessOwnershipClass::SharedService { .. } => {
                return Err(ProcessTreeError::SharedServiceCannotJoinDedicatedJob);
            }
            ProcessOwnershipClass::Dedicated {
                owner_id,
                epoch,
                lease_ttl_ms,
            } => {
                if owner_id != &self.owner_id {
                    return Err(ProcessTreeError::OwnerMismatch);
                }
                if *epoch != self.epoch {
                    return Err(ProcessTreeError::EpochMismatch);
                }
                if *lease_ttl_ms == 0 {
                    return Err(ProcessTreeError::InvalidConfig(
                        "dedicated lease_ttl_ms must be > 0".into(),
                    ));
                }
            }
        }
        match win_job::spawn_suspended_and_assign(
            &self.job,
            spec,
            &self.limits,
            spec.fault_injection,
        ) {
            Ok(spawned) => Ok(ManagedChild {
                process: spawned.process,
                pid: spawned.pid,
                create_time_100ns: spawned.create_time_100ns,
                stdout: spawned.stdout,
                stderr: spawned.stderr,
            }),
            Err(fail) => {
                self.close_admission(fail.close_reason);
                Err(ProcessTreeError::SpawnAssignFailed {
                    stage: fail.stage.to_string(),
                    detail: fail.detail,
                    terminated_pid: fail.terminated_pid,
                    create_time_100ns: fail.create_time_100ns,
                    termination_confirmed: fail.termination_confirmed,
                })
            }
        }
    }

    pub fn register_shared_service(
        &mut self,
        ownership: &ProcessOwnershipClass,
    ) -> Result<SharedServiceLease, ProcessTreeError> {
        self.require_admission_open()?;
        let ProcessOwnershipClass::SharedService {
            service_id,
            owner_id,
            epoch,
            lease_ttl_ms,
            supports_scoped_cancel,
            supports_result_reconciliation,
        } = ownership
        else {
            return Err(ProcessTreeError::InvalidConfig(
                "register_shared_service requires ProcessOwnershipClass::SharedService".into(),
            ));
        };
        let mut missing = Vec::new();
        if service_id.trim().is_empty() {
            missing.push("service_id");
        }
        if owner_id.trim().is_empty() {
            missing.push("owner_id");
        }
        if *epoch == 0 || *epoch != self.epoch {
            missing.push("epoch");
        }
        if *lease_ttl_ms == 0 {
            missing.push("lease_ttl_ms");
        }
        if !*supports_scoped_cancel {
            missing.push("supports_scoped_cancel");
        }
        if !*supports_result_reconciliation {
            missing.push("supports_result_reconciliation");
        }
        if !missing.is_empty() {
            return Err(ProcessTreeError::SharedServiceUnqualified {
                service_id: service_id.clone(),
                missing,
            });
        }
        let lease = SharedServiceLease {
            service_id: service_id.clone(),
            owner_id: owner_id.clone(),
            epoch: *epoch,
            lease_ttl_ms: *lease_ttl_ms,
            supports_scoped_cancel: *supports_scoped_cancel,
            supports_result_reconciliation: *supports_result_reconciliation,
        };
        self.shared_services.push(lease.clone());
        Ok(lease)
    }

    pub fn suspend_admission_for_ui_stall(&mut self) {
        if self.admission_state == AdmissionState::Open {
            self.admission_state = AdmissionState::SuspendedForUiStall;
            self.close_reason = Some(AdmissionCloseReason::UiStallSuspended);
        }
    }

    pub fn resume_admission_after_ui_stall(&mut self) -> Result<(), ProcessTreeError> {
        match self.admission_state {
            AdmissionState::SuspendedForUiStall => {
                self.admission_state = AdmissionState::Open;
                self.close_reason = None;
                self.heartbeat();
                Ok(())
            }
            AdmissionState::Closed => Err(ProcessTreeError::AdmissionClosed),
            AdmissionState::Open => Ok(()),
        }
    }

    pub fn close_admission(&mut self, reason: AdmissionCloseReason) {
        self.admission_state = AdmissionState::Closed;
        self.close_reason = Some(reason);
    }

    pub fn reconcile_and_reopen_admission(
        &mut self,
        new_epoch: u64,
        new_lease_ttl_ms: u64,
    ) -> Result<(), ProcessTreeError> {
        if new_epoch <= self.epoch {
            return Err(ProcessTreeError::EpochMismatch);
        }
        if new_lease_ttl_ms == 0 {
            return Err(ProcessTreeError::InvalidConfig(
                "new_lease_ttl_ms must be > 0".into(),
            ));
        }
        self.epoch = new_epoch;
        self.lease_ttl_ms = new_lease_ttl_ms;
        self.admission_state = AdmissionState::Open;
        self.close_reason = None;
        self.heartbeat();
        Ok(())
    }

    pub fn heartbeat(&mut self) {
        if let Ok(unbiased) = win_job::unbiased_interrupt_time_100ns() {
            self.last_unbiased_100ns = unbiased;
        }
        self.last_tick_ms = win_job::tick_count_ms();
    }

    pub fn check_supervision(
        &mut self,
        reap_timeout: Duration,
    ) -> Result<Option<TreeReapReceipt>, ProcessTreeError> {
        let unbiased = win_job::unbiased_interrupt_time_100ns()
            .map_err(|e| ProcessTreeError::Io(e.to_string()))?;
        let tick = win_job::tick_count_ms();
        self.check_supervision_with_clocks(
            unbiased,
            tick,
            DEFAULT_SLEEP_WAKE_THRESHOLD_MS,
            reap_timeout,
        )
    }

    fn reap_and_receipt(&self, timeout: Duration) -> Result<TreeReapReceipt, ProcessTreeError> {
        let (active_processes_remaining, drain_elapsed_ms) =
            win_job::terminate_job_and_drain(&self.job, timeout)
                .map_err(|e| ProcessTreeError::Io(e.to_string()))?;
        Ok(TreeReapReceipt {
            owner_id: self.owner_id.clone(),
            epoch: self.epoch,
            active_processes_remaining,
            drain_elapsed_ms,
            admission_state: self.admission_state,
            close_reason: self.close_reason.clone(),
        })
    }

    pub fn check_supervision_with_clocks(
        &mut self,
        unbiased_100ns: u64,
        tick_ms: u64,
        sleep_wake_threshold_ms: u64,
        reap_timeout: Duration,
    ) -> Result<Option<TreeReapReceipt>, ProcessTreeError> {
        if self.admission_state == AdmissionState::Closed {
            return Ok(None);
        }
        let unbiased_elapsed_ms = unbiased_100ns.saturating_sub(self.last_unbiased_100ns) / 10_000;
        let tick_elapsed_ms = tick_ms.saturating_sub(self.last_tick_ms);
        let sleep_gap_ms = tick_elapsed_ms.saturating_sub(unbiased_elapsed_ms);
        if sleep_wake_threshold_ms > 0 && sleep_gap_ms >= sleep_wake_threshold_ms {
            self.close_admission(AdmissionCloseReason::SleepWakeDetected { sleep_gap_ms });
            return Ok(None);
        }
        if unbiased_elapsed_ms > self.lease_ttl_ms {
            self.close_admission(AdmissionCloseReason::LeaseExpired);
            return self.reap_and_receipt(reap_timeout).map(Some);
        }
        Ok(None)
    }

    pub fn shutdown_and_reap(
        &mut self,
        timeout: Duration,
    ) -> Result<TreeReapReceipt, ProcessTreeError> {
        self.close_admission(AdmissionCloseReason::ExplicitShutdown);
        self.reap_and_receipt(timeout)
    }

    pub fn owner_id(&self) -> &str {
        &self.owner_id
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn lease_ttl_ms(&self) -> u64 {
        self.lease_ttl_ms
    }

    pub fn active_process_count(&self) -> io::Result<u32> {
        win_job::query_job_active_processes(&self.job)
    }

    pub fn job_handle_inheritable(&self) -> io::Result<bool> {
        Ok(!win_job::verify_job_handle_non_inheritable(&self.job)?)
    }

    pub fn admission_state(&self) -> AdmissionState {
        self.admission_state
    }

    pub fn close_reason(&self) -> Option<&AdmissionCloseReason> {
        self.close_reason.as_ref()
    }

    pub fn shared_services(&self) -> &[SharedServiceLease] {
        &self.shared_services
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_limits() -> ProcessTreeLimits {
        ProcessTreeLimits {
            active_processes: 4,
            memory_mib: Some(128),
            cpu_percent: Some(50),
        }
    }

    #[test]
    fn limits_and_constructor_validation() {
        assert!(
            ProcessTreeLimits {
                active_processes: 0,
                memory_mib: None,
                cpu_percent: None,
            }
            .validate()
            .is_err()
        );
        assert!(
            ProcessTreeLimits {
                active_processes: 1,
                memory_mib: Some(0),
                cpu_percent: None,
            }
            .validate()
            .is_err()
        );
        assert!(
            ProcessTreeLimits {
                active_processes: 1,
                memory_mib: None,
                cpu_percent: Some(101),
            }
            .validate()
            .is_err()
        );
        assert!(ManagedProcessTree::new("  ", 1, 1000, default_limits()).is_err());
        assert!(ManagedProcessTree::new("owner", 0, 1000, default_limits()).is_err());
        assert!(ManagedProcessTree::new("owner", 1, 0, default_limits()).is_err());
        assert!(UNVERIFIED_PLATFORMS.len() >= 2);
    }

    #[test]
    fn shared_service_qualification_and_boundary() {
        let mut tree = ManagedProcessTree::new("owner-a", 2, 5_000, default_limits()).unwrap();
        let bad = ProcessOwnershipClass::SharedService {
            service_id: " ".into(),
            owner_id: "".into(),
            epoch: 1,
            lease_ttl_ms: 0,
            supports_scoped_cancel: false,
            supports_result_reconciliation: false,
        };
        match tree.register_shared_service(&bad).unwrap_err() {
            ProcessTreeError::SharedServiceUnqualified { missing, .. } => {
                assert_eq!(missing.len(), 6);
            }
            other => panic!("unexpected error: {other:?}"),
        }
        let ok = ProcessOwnershipClass::SharedService {
            service_id: "svc-1".into(),
            owner_id: "owner-a".into(),
            epoch: 2,
            lease_ttl_ms: 2_000,
            supports_scoped_cancel: true,
            supports_result_reconciliation: true,
        };
        let lease = tree.register_shared_service(&ok).unwrap();
        assert_eq!(lease.service_id, "svc-1");
        assert_eq!(tree.shared_services().len(), 1);
        assert!(!tree.job_handle_inheritable().unwrap());
    }

    #[test]
    fn ui_stall_sleep_wake_and_lease_expiry_state_machine() {
        let mut tree = ManagedProcessTree::new("owner-b", 1, 1_000, default_limits()).unwrap();
        let base_u = tree.last_unbiased_100ns;
        let base_t = tree.last_tick_ms;

        tree.suspend_admission_for_ui_stall();
        assert_eq!(tree.admission_state(), AdmissionState::SuspendedForUiStall);
        assert_eq!(
            tree.close_reason(),
            Some(&AdmissionCloseReason::UiStallSuspended)
        );
        tree.resume_admission_after_ui_stall().unwrap();
        assert_eq!(tree.admission_state(), AdmissionState::Open);
        assert_eq!(tree.close_reason(), None);

        tree.last_unbiased_100ns = base_u;
        tree.last_tick_ms = base_t;
        let receipt = tree
            .check_supervision_with_clocks(
                base_u + 100 * 10_000,
                base_t + 10_100,
                5_000,
                Duration::from_secs(1),
            )
            .unwrap();
        assert!(receipt.is_none());
        assert_eq!(tree.admission_state(), AdmissionState::Closed);
        assert_eq!(
            tree.close_reason(),
            Some(&AdmissionCloseReason::SleepWakeDetected {
                sleep_gap_ms: 10_000
            })
        );
        assert_eq!(
            tree.resume_admission_after_ui_stall(),
            Err(ProcessTreeError::AdmissionClosed)
        );
        assert_eq!(
            tree.reconcile_and_reopen_admission(1, 1_000),
            Err(ProcessTreeError::EpochMismatch)
        );
        tree.reconcile_and_reopen_admission(2, 1_000).unwrap();
        assert_eq!(tree.epoch(), 2);
        assert_eq!(tree.admission_state(), AdmissionState::Open);

        let u2 = tree.last_unbiased_100ns;
        let t2 = tree.last_tick_ms;
        let expired = tree
            .check_supervision_with_clocks(
                u2 + 1_500 * 10_000,
                t2 + 1_500,
                5_000,
                Duration::from_secs(1),
            )
            .unwrap()
            .expect("lease expiry must emit reap receipt");
        assert_eq!(expired.active_processes_remaining, 0);
        assert_eq!(expired.admission_state, AdmissionState::Closed);
        assert_eq!(
            expired.close_reason,
            Some(AdmissionCloseReason::LeaseExpired)
        );
    }
}
