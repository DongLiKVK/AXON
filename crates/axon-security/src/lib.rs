//! Trusted execution requirements. Only the host chooses an operation. Untrusted
//! inputs may raise its minimum, but may never supply capabilities or select a backend.
pub mod l0_command;
pub mod l0_preflight;
pub mod l0_redact;
pub mod scope_projection;

pub use l0_command::{
    CommandGuardDecision, CommandGuardSelfCheck, check_git_args, check_shell_command,
};
pub use l0_redact::{
    L0ScanResult, OutboundGateDecision, OutboundSecretPolicy, SecretConfidence, SecretMatch,
    evaluate_outbound_text, redact_text_lossless, scan_outbound_text, should_block_outbound,
};
pub use scope_projection::{
    ScopePolicyProjection, ScopeViolation, compile_scope_projection, normalize_restricted_scopes,
};

#[cfg(windows)]
pub use axon_sandbox::{
    SandboxCleanupState, SandboxProbeReport, probe_native_sandbox_cached,
    probe_native_sandbox_fresh, reset_sandbox_probe_cache,
};

#[cfg(not(windows))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SandboxCleanupState {
    Clean,
    Unknown(String),
    Failed(String),
}

#[cfg(not(windows))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxProbeReport {
    pub ok: bool,
    pub cleanup_state: SandboxCleanupState,
    pub probe_duration_ms: u64,
    pub reason: Option<String>,
    pub cached: bool,
}

#[cfg(not(windows))]
pub fn probe_native_sandbox_fresh() -> SandboxProbeReport {
    SandboxProbeReport {
        ok: false,
        cleanup_state: SandboxCleanupState::Unknown(
            "native Windows LPAC probe unavailable on this OS".into(),
        ),
        probe_duration_ms: 0,
        reason: Some("native Windows LPAC probe unavailable on this OS".into()),
        cached: false,
    }
}

#[cfg(not(windows))]
pub fn probe_native_sandbox_cached() -> SandboxProbeReport {
    probe_native_sandbox_fresh()
}

#[cfg(not(windows))]
pub fn reset_sandbox_probe_cache() {}

use serde::{Deserialize, Serialize};
use std::{io, str::FromStr};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Level {
    #[default]
    L0,
    L1,
    L2,
    L3,
}

impl FromStr for Level {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "L0" => Ok(Self::L0),
            "L1" => Ok(Self::L1),
            "L2" => Ok(Self::L2),
            "L3" => Ok(Self::L3),
            _ => Err("expected L0, L1, L2 or L3"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Operation {
    ReadOnly,
    TrustedTool,
    GeneratedCode,
    CargoTests,
    Swarm,
    DynamicInterpreter,
}

impl Operation {
    pub fn minimum(self) -> Level {
        match self {
            Self::ReadOnly => Level::L0,
            Self::TrustedTool => Level::L1,
            Self::GeneratedCode | Self::CargoTests | Self::Swarm => Level::L2,
            Self::DynamicInterpreter => Level::L3,
        }
    }

    /// Preflight only. L2 must still go through the checked suspended launcher.
    pub fn check(self, requested: Level) -> io::Result<Decision> {
        self.decide(requested, Host::native_build()).admit()
    }

    pub fn preview(self, requested: Level) -> Decision {
        self.decide(requested, Host::native_build())
    }

    fn decide(self, requested: Level, windows_build: Option<u32>) -> Decision {
        use Level::*;
        use Status::*;
        let minimum = self.minimum();
        let required = requested.max(minimum);
        let (status, reason) = match required {
            L3 => (
                Blocked,
                "VM-only execution required. No Axon VM backend is implemented",
            ),
            _ if required > minimum => (
                Blocked,
                "this operation has no backend for the higher minimum",
            ),
            L0 => (Available, "read-only operation"),
            L1 => (Available, "trusted host tools only"),
            // LPAC ALL_APPLICATION_PACKAGES opt-out requires Windows 10 version 1607.
            L2 if matches!(windows_build, Some(14393..)) => (
                LaunchCheckRequired,
                "Windows LPAC + Job required. Verify token, capabilities and Job before resume",
            ),
            L2 => (
                Blocked,
                "requires Windows 10 build 14393+ with LPAC + Job. No host fallback",
            ),
        };
        Decision {
            operation: self,
            minimum,
            required,
            status,
            reason,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Status {
    Available,
    LaunchCheckRequired,
    Blocked,
}

#[derive(Debug, Serialize)]
pub struct Decision {
    pub operation: Operation,
    pub minimum: Level,
    pub required: Level,
    pub status: Status,
    pub reason: &'static str,
}

impl Decision {
    fn admit(self) -> io::Result<Self> {
        if self.status == Status::Blocked {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "security: {:?} requires {:?}: {}",
                    self.operation, self.required, self.reason
                ),
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Host {
    pub os: &'static str,
    pub windows_build: Option<u32>,
    pub firmware_virtualization_reported: Option<bool>,
    pub vmcompute_running: Option<bool>,
}

impl Host {
    fn native_build() -> Option<u32> {
        #[cfg(windows)]
        {
            axon_sandbox::platform::build_number()
        }
        #[cfg(not(windows))]
        {
            None
        }
    }

    fn detect() -> Self {
        #[cfg(windows)]
        let signals = (
            Some(axon_sandbox::platform::firmware_virtualization_reported()),
            axon_sandbox::platform::vmcompute_running(),
        );
        #[cfg(not(windows))]
        let signals = (None, None);
        Self {
            os: std::env::consts::OS,
            windows_build: Self::native_build(),
            firmware_virtualization_reported: signals.0,
            vmcompute_running: signals.1,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Report {
    pub host: Host,
    pub vm_backend_implemented: bool,
    pub sandbox_launch_tested: bool,
    pub l0_command_guard: CommandGuardSelfCheck,
    pub operations: Vec<Decision>,
}

pub fn doctor() -> Report {
    report(Host::detect())
}

fn report(host: Host) -> Report {
    use Operation::*;
    let operations = [
        ReadOnly,
        TrustedTool,
        GeneratedCode,
        CargoTests,
        Swarm,
        DynamicInterpreter,
    ]
    .into_iter()
    .map(|op| op.decide(Level::L0, host.windows_build))
    .collect();
    Report {
        host,
        vm_backend_implemented: false,
        sandbox_launch_tested: false,
        l0_command_guard: l0_command::self_check(),
        operations,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Level::*;
    use Operation::*;
    use Status::*;

    #[test]
    fn no_virtualization_dependency_or_vm_inference() {
        for firmware in [Some(true), Some(false), None] {
            for service in [Some(true), Some(false), None] {
                let r = report(Host {
                    os: "windows",
                    windows_build: Some(22631),
                    firmware_virtualization_reported: firmware,
                    vmcompute_running: service,
                });
                assert!(!r.vm_backend_implemented && !r.sandbox_launch_tested);
                for d in r.operations {
                    assert_eq!(
                        d.status,
                        match d.operation {
                            ReadOnly | TrustedTool => Available,
                            GeneratedCode | CargoTests | Swarm => LaunchCheckRequired,
                            DynamicInterpreter => Blocked,
                        }
                    );
                }
            }
        }
    }

    #[test]
    fn missing_or_old_native_backend_blocks_only_dependent_operations() {
        for build in [None, Some(14392)] {
            for op in [GeneratedCode, CargoTests, Swarm, DynamicInterpreter] {
                assert_eq!(
                    op.decide(L0, build).admit().unwrap_err().kind(),
                    io::ErrorKind::PermissionDenied
                );
            }
            for op in [ReadOnly, TrustedTool] {
                assert!(op.decide(L0, build).admit().is_ok());
            }
        }
    }

    #[test]
    fn lower_requests_never_weaken_the_backend_and_higher_ones_never_fall_back() {
        for op in [GeneratedCode, CargoTests, Swarm] {
            for requested in [L0, L1, L2] {
                let d = op.decide(requested, Some(14393)).admit().unwrap();
                assert_eq!(d.required, L2);
                assert_eq!(d.status, LaunchCheckRequired);
            }
            assert!(op.decide(L3, Some(26100)).admit().is_err());
        }
        assert!(TrustedTool.decide(L2, Some(26100)).admit().is_err());
        assert!(DynamicInterpreter.decide(L0, Some(26100)).admit().is_err());
    }
}
