//! Deterministic 15-state resource lifecycle, model state, and lease state machines.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize};

use super::error::ComputeError;

/// Canonical 15-state lifecycle for compute nodes and GPUs (AECP V1.0 section 6).
///
/// Serializes as `SCREAMING_SNAKE_CASE`; deserialization accepts both
/// `SCREAMING_SNAKE_CASE` and `snake_case` for compatibility.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResourceState {
    Offline,
    #[default]
    Unknown,
    Discovered,
    Initializing,
    Idle,
    Reserved,
    Loading,
    Running,
    Draining,
    Preempting,
    Cooling,
    Maintenance,
    Error,
    Quarantined,
    Disabled,
}

impl ResourceState {
    /// Complete ordered list of all 15 resource states.
    pub const ALL: [Self; 15] = [
        Self::Offline,
        Self::Unknown,
        Self::Discovered,
        Self::Initializing,
        Self::Idle,
        Self::Reserved,
        Self::Loading,
        Self::Running,
        Self::Draining,
        Self::Preempting,
        Self::Cooling,
        Self::Maintenance,
        Self::Error,
        Self::Quarantined,
        Self::Disabled,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Offline => "OFFLINE",
            Self::Unknown => "UNKNOWN",
            Self::Discovered => "DISCOVERED",
            Self::Initializing => "INITIALIZING",
            Self::Idle => "IDLE",
            Self::Reserved => "RESERVED",
            Self::Loading => "LOADING",
            Self::Running => "RUNNING",
            Self::Draining => "DRAINING",
            Self::Preempting => "PREEMPTING",
            Self::Cooling => "COOLING",
            Self::Maintenance => "MAINTENANCE",
            Self::Error => "ERROR",
            Self::Quarantined => "QUARANTINED",
            Self::Disabled => "DISABLED",
        }
    }

    #[must_use]
    pub const fn is_schedulable(self) -> bool {
        matches!(self, Self::Idle)
    }

    /// True for states that must never auto-recover to `Idle` without explicit verification.
    #[must_use]
    pub const fn requires_verification_for_recovery(self) -> bool {
        matches!(
            self,
            Self::Error | Self::Quarantined | Self::Offline | Self::Unknown
        )
    }

    #[must_use]
    pub const fn is_healthy_operational(self) -> bool {
        matches!(
            self,
            Self::Idle | Self::Reserved | Self::Loading | Self::Running | Self::Cooling
        )
    }

    /// Returns a concise Chinese label suitable for operator dashboards.
    #[must_use]
    pub const fn label_zh(self) -> &'static str {
        match self {
            Self::Offline => "离线",
            Self::Unknown => "未知",
            Self::Discovered => "已发现",
            Self::Initializing => "初始化中",
            Self::Idle => "空闲",
            Self::Reserved => "已预约",
            Self::Loading => "加载中",
            Self::Running => "运行中",
            Self::Draining => "排空中",
            Self::Preempting => "抢占中",
            Self::Cooling => "冷却中",
            Self::Maintenance => "维护中",
            Self::Error => "异常",
            Self::Quarantined => "已隔离",
            Self::Disabled => "已禁用",
        }
    }
}

impl fmt::Display for ResourceState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ResourceState {
    type Err = ComputeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "OFFLINE" => Ok(Self::Offline),
            "UNKNOWN" => Ok(Self::Unknown),
            "DISCOVERED" => Ok(Self::Discovered),
            "INITIALIZING" => Ok(Self::Initializing),
            "IDLE" => Ok(Self::Idle),
            "RESERVED" => Ok(Self::Reserved),
            "LOADING" => Ok(Self::Loading),
            "RUNNING" => Ok(Self::Running),
            "DRAINING" => Ok(Self::Draining),
            "PREEMPTING" => Ok(Self::Preempting),
            "COOLING" => Ok(Self::Cooling),
            "MAINTENANCE" => Ok(Self::Maintenance),
            "ERROR" => Ok(Self::Error),
            "QUARANTINED" => Ok(Self::Quarantined),
            "DISABLED" => Ok(Self::Disabled),
            _ => Err(ComputeError::InvalidRequest {
                field: "resource_state".to_string(),
                reason: format!("unknown resource state: {s}"),
            }),
        }
    }
}

impl<'de> Deserialize<'de> for ResourceState {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::from_str(&raw).map_err(serde::de::Error::custom)
    }
}

/// Checks whether a structural transition `from -> to` is permitted by the 15-state graph.
///
/// Self-transitions return `false`. Call [`validate_transition`] to additionally enforce
/// the mandatory verification gate when recovering from `Error`/`Quarantined`/`Offline`/`Unknown`.
#[must_use]
pub const fn can_transition(from: ResourceState, to: ResourceState) -> bool {
    use ResourceState::*;
    matches!(
        (from, to),
        (Offline, Unknown | Discovered | Initializing | Idle | Maintenance | Disabled)
            | (
                Unknown,
                Offline | Discovered | Initializing | Idle | Error | Quarantined | Maintenance
                | Disabled,
            )
            | (
                Discovered,
                Initializing | Offline | Unknown | Error | Quarantined | Maintenance | Disabled,
            )
            | (
                Initializing,
                Idle | Error | Quarantined | Offline | Unknown | Maintenance | Disabled,
            )
            | (
                Idle,
                Reserved | Loading | Running | Draining | Cooling | Maintenance | Error
                | Quarantined | Offline | Unknown | Disabled,
            )
            | (
                Reserved,
                Loading | Running | Idle | Draining | Preempting | Error | Quarantined | Offline
                | Unknown | Maintenance | Disabled,
            )
            | (
                Loading,
                Running | Idle | Draining | Preempting | Cooling | Error | Quarantined | Offline
                | Unknown,
            )
            | (
                Running,
                Idle | Draining | Preempting | Cooling | Error | Quarantined | Offline | Unknown,
            )
            | (
                Draining,
                Idle | Cooling | Maintenance | Offline | Disabled | Error | Quarantined | Unknown,
            )
            | (
                Preempting,
                Idle | Reserved | Draining | Cooling | Error | Quarantined | Offline | Unknown,
            )
            | (
                Cooling,
                Idle | Initializing | Maintenance | Error | Quarantined | Offline | Unknown
                | Disabled,
            )
            | (
                Maintenance,
                Initializing | Idle | Offline | Disabled | Quarantined | Error | Unknown,
            )
            | (
                Error,
                Initializing | Idle | Cooling | Maintenance | Quarantined | Offline | Disabled
                | Unknown,
            )
            | (Quarantined, Initializing | Idle | Maintenance | Offline | Disabled | Error)
            | (Disabled, Initializing | Maintenance | Offline | Unknown | Discovered)
    )
}

/// Validates a resource state transition and blocks unverified recovery from faulted states.
pub fn validate_transition(
    from: ResourceState,
    to: ResourceState,
    verified: bool,
) -> Result<(), ComputeError> {
    validate_transition_for("resource", "", from, to, verified)
}

/// Validates a resource state transition with explicit entity metadata for diagnostics.
pub fn validate_transition_for(
    entity_kind: &str,
    entity_id: &str,
    from: ResourceState,
    to: ResourceState,
    verified: bool,
) -> Result<(), ComputeError> {
    if !can_transition(from, to) {
        return Err(ComputeError::InvalidStateTransition {
            entity_kind: entity_kind.to_string(),
            entity_id: entity_id.to_string(),
            from: from.to_string(),
            to: to.to_string(),
            reason: if from == to {
                "self-transition is not permitted".to_string()
            } else {
                "transition is not allowed by the 15-state lifecycle matrix".to_string()
            },
        });
    }
    if from.requires_verification_for_recovery() && to == ResourceState::Idle && !verified {
        return Err(ComputeError::QuarantineRequiresVerification {
            entity_kind: entity_kind.to_string(),
            entity_id: entity_id.to_string(),
            from: from.to_string(),
            to: to.to_string(),
        });
    }
    if from == ResourceState::Quarantined
        && matches!(
            to,
            ResourceState::Initializing
                | ResourceState::Reserved
                | ResourceState::Loading
                | ResourceState::Running
        )
        && !verified
    {
        return Err(ComputeError::QuarantineRequiresVerification {
            entity_kind: entity_kind.to_string(),
            entity_id: entity_id.to_string(),
            from: from.to_string(),
            to: to.to_string(),
        });
    }
    Ok(())
}

/// Immutable audit record capturing any state transition across nodes, GPUs, models, or leases.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateTransitionRecord {
    pub entity_kind: String,
    pub entity_id: String,
    pub from_state: String,
    pub to_state: String,
    pub timestamp_ms: u64,
    pub reason: String,
    pub task_id: Option<String>,
    pub lease_id: Option<String>,
    pub source: String,
    pub verified: bool,
}

impl StateTransitionRecord {
    /// Builds a transition record for a node or GPU lifecycle change.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn for_resource(
        entity_kind: impl Into<String>,
        entity_id: impl Into<String>,
        from_state: ResourceState,
        to_state: ResourceState,
        timestamp_ms: u64,
        reason: impl Into<String>,
        task_id: Option<String>,
        lease_id: Option<String>,
        source: impl Into<String>,
        verified: bool,
    ) -> Self {
        Self {
            entity_kind: entity_kind.into(),
            entity_id: entity_id.into(),
            from_state: from_state.to_string(),
            to_state: to_state.to_string(),
            timestamp_ms,
            reason: reason.into(),
            task_id,
            lease_id,
            source: source.into(),
            verified,
        }
    }
}

/// Lifecycle state of a model resident on or managed for a GPU.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ModelState {
    #[default]
    Unloaded,
    Loading,
    Ready,
    Busy,
    Draining,
    Unloading,
    Error,
}

impl ModelState {
    pub const ALL: [Self; 7] = [
        Self::Unloaded,
        Self::Loading,
        Self::Ready,
        Self::Busy,
        Self::Draining,
        Self::Unloading,
        Self::Error,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unloaded => "UNLOADED",
            Self::Loading => "LOADING",
            Self::Ready => "READY",
            Self::Busy => "BUSY",
            Self::Draining => "DRAINING",
            Self::Unloading => "UNLOADING",
            Self::Error => "ERROR",
        }
    }

    #[must_use]
    pub const fn can_transition_to(self, to: Self) -> bool {
        use ModelState::*;
        matches!(
            (self, to),
            (Unloaded, Loading | Error)
                | (Loading, Ready | Unloading | Unloaded | Error)
                | (Ready, Busy | Draining | Unloading | Error)
                | (Busy, Ready | Draining | Error)
                | (Draining, Ready | Unloading | Error)
                | (Unloading, Unloaded | Error)
                | (Error, Unloading | Unloaded | Loading)
        )
    }
}

impl fmt::Display for ModelState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Lifecycle state of a compute resource lease.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LeaseState {
    #[default]
    Reserved,
    Active,
    PreemptRequested,
    Releasing,
    Released,
    Expired,
    Revoked,
}

impl LeaseState {
    pub const ALL: [Self; 7] = [
        Self::Reserved,
        Self::Active,
        Self::PreemptRequested,
        Self::Releasing,
        Self::Released,
        Self::Expired,
        Self::Revoked,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "RESERVED",
            Self::Active => "ACTIVE",
            Self::PreemptRequested => "PREEMPT_REQUESTED",
            Self::Releasing => "RELEASING",
            Self::Released => "RELEASED",
            Self::Expired => "EXPIRED",
            Self::Revoked => "REVOKED",
        }
    }

    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Released | Self::Expired | Self::Revoked)
    }

    /// True while the lease still logically reserves GPU/VRAM capacity.
    #[must_use]
    pub const fn holds_resources(self) -> bool {
        matches!(
            self,
            Self::Reserved | Self::Active | Self::PreemptRequested | Self::Releasing
        )
    }

    #[must_use]
    pub const fn can_transition_to(self, to: Self) -> bool {
        use LeaseState::*;
        matches!(
            (self, to),
            (Reserved, Active | Releasing | Released | Expired | Revoked)
                | (Active, PreemptRequested | Releasing | Released | Expired | Revoked)
                | (PreemptRequested, Releasing | Released | Expired | Revoked)
                | (Releasing, Released | Expired | Revoked)
                | (Expired, Released | Revoked)
        )
    }
}

impl fmt::Display for LeaseState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
