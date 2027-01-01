//! AECP V1.0.1-R2 default-deny device release verifier abstraction and ledger invariant checks.

use axon_core::compute::{
    CallerSystem, ComputeError, ComputeJobRecord, ComputeLease, DeviceReleaseStatus,
    DeviceVerificationRecord, GpuRecord, ComputeReceiptRecord, LeaseState, WorkerStopEvidence,
};
use axon_store::compute::VramReconciliationReport;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Default maximum age for worker stop evidence before it is rejected as stale (5 minutes).
pub const DEFAULT_MAX_EVIDENCE_AGE_MS: u64 = 300_000;
/// Small forward clock tolerance for worker stop evidence timestamps (5 seconds).
const FUTURE_SKEW_TOLERANCE_MS: u64 = 5_000;

/// Verification mode controlling which [`DeviceReleaseVerifier`] backend evaluates claims.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifierMode {
    #[default]
    Simulated,
    RealGpuProbeStub,
}

impl VerifierMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Simulated => "simulated",
            Self::RealGpuProbeStub => "real_gpu_probe_stub",
        }
    }
}

/// Parses a verifier mode string (`"simulated"` or `"real_gpu_probe_stub"`).
pub fn parse_verifier_mode(raw: &str) -> Result<VerifierMode, ComputeError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "simulated" => Ok(VerifierMode::Simulated),
        "real_gpu_probe_stub" => Ok(VerifierMode::RealGpuProbeStub),
        other => Err(ComputeError::InvalidRequest {
            field: "verifier_mode".to_string(),
            reason: format!(
                "invalid verifier_mode `{other}`; expected `simulated` or `real_gpu_probe_stub`"
            ),
        }),
    }
}

/// Simulated physical GPU occupancy/residual state used by [`SimulatedOfflineDeviceVerifier`].
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulatedDeviceEntry {
    #[serde(default)]
    pub occupied: bool,
    #[serde(default)]
    pub residual_vram_mib: u64,
    #[serde(default)]
    pub active_holder_lease_id: Option<String>,
    #[serde(default)]
    pub conflict_detail: Option<String>,
}

impl SimulatedDeviceEntry {
    #[must_use]
    pub fn has_conflict_for(&self, expected_lease_id: Option<&str>) -> Option<String> {
        if let Some(ref detail) = self.conflict_detail
            && !detail.trim().is_empty()
        {
            return Some(detail.clone());
        }
        if self.occupied {
            return Some("simulated device reports occupied=true".to_string());
        }
        if self.residual_vram_mib > 0 {
            return Some(format!(
                "simulated device reports residual_vram_mib={}",
                self.residual_vram_mib
            ));
        }
        if let Some(ref holder) = self.active_holder_lease_id
            && expected_lease_id.is_none_or(|exp| holder != exp)
        {
            return Some(format!(
                "simulated device reports unexpected active holder `{holder}`"
            ));
        }
        None
    }
}

/// Inputs supplied to [`DeviceReleaseVerifier::verify_lease_release`].
#[derive(Debug)]
pub struct DeviceVerificationContext<'a> {
    pub lease: &'a ComputeLease,
    pub worker_stop_evidence: Option<&'a WorkerStopEvidence>,
    pub client_claimed_verified: Option<bool>,
    pub simulated_devices: &'a std::collections::HashMap<String, SimulatedDeviceEntry>,
    pub force_conflict: bool,
    pub now_ms: u64,
}

/// Inputs supplied to [`DeviceReleaseVerifier::verify_gpu_recovery`].
#[derive(Debug)]
pub struct GpuRecoveryVerifyContext<'a> {
    pub gpu: &'a GpuRecord,
    pub operator_verified: bool,
    pub simulated_device: Option<&'a SimulatedDeviceEntry>,
    pub reason: &'a str,
    pub now_ms: u64,
}

/// Parameters for [`super::ComputeOrchestrator::ack_release_r2`].
#[derive(Debug, Clone)]
pub struct ReleaseAckParams {
    pub lease_id: String,
    pub caller: Option<CallerSystem>,
    pub project_id: Option<String>,
    pub job_id: Option<String>,
    pub generation: u64,
    pub fencing_token: u64,
    pub is_preempt_ack: bool,
    pub preempt_round: Option<u64>,
    pub checkpoint_ref: Option<String>,
    pub worker_stop_evidence: Option<WorkerStopEvidence>,
    pub client_claimed_verified: Option<bool>,
    pub reason: String,
}

/// Trait implemented by offline simulated and real hardware probe verifiers.
pub trait DeviceReleaseVerifier {
    fn verify_lease_release(&self, ctx: &DeviceVerificationContext<'_>) -> DeviceVerificationRecord;
    fn verify_gpu_recovery(&self, ctx: &GpuRecoveryVerifyContext<'_>) -> DeviceVerificationRecord;
}

fn next_verification_id(prefix: &str) -> String {
    format!("{prefix}-{}", &Uuid::new_v4().simple().to_string()[..12])
}

/// Deterministic offline verifier enforcing default-deny release & recovery rules.
///
/// Deprecated client claims (`client_claimed_verified = Some(true)`) NEVER bypass verification.
#[derive(Debug, Clone, Copy)]
pub struct SimulatedOfflineDeviceVerifier {
    pub max_evidence_age_ms: u64,
}

impl Default for SimulatedOfflineDeviceVerifier {
    fn default() -> Self {
        Self {
            max_evidence_age_ms: DEFAULT_MAX_EVIDENCE_AGE_MS,
        }
    }
}

impl SimulatedOfflineDeviceVerifier {
    fn make_record(
        lease: &ComputeLease,
        status: DeviceReleaseStatus,
        verified: bool,
        worker_stop_confirmed: bool,
        device_free_confirmed: bool,
        ctx: &DeviceVerificationContext<'_>,
        failure_reason: Option<String>,
        conflict_detail: Option<String>,
    ) -> DeviceVerificationRecord {
        DeviceVerificationRecord {
            verification_id: next_verification_id("dv"),
            lease_id: Some(lease.lease_id.clone()),
            job_id: Some(lease.task_id.clone()),
            node_id: Some(lease.node_id.clone()),
            gpu_uuids: lease.gpu_uuids.clone(),
            verifier_mode: VerifierMode::Simulated.as_str().to_string(),
            status,
            verified,
            worker_stop_confirmed,
            device_free_confirmed,
            client_claimed_verified: ctx.client_claimed_verified,
            evidence_id: ctx.worker_stop_evidence.and_then(|e| e.evidence_id.clone()),
            failure_reason,
            conflict_detail,
            verified_at_ms: ctx.now_ms,
        }
    }
}

impl DeviceReleaseVerifier for SimulatedOfflineDeviceVerifier {
    fn verify_lease_release(&self, ctx: &DeviceVerificationContext<'_>) -> DeviceVerificationRecord {
        let Some(ev) = ctx.worker_stop_evidence else {
            return Self::make_record(
                ctx.lease,
                DeviceReleaseStatus::MissingEvidence,
                false,
                false,
                false,
                ctx,
                Some("missing worker stop evidence (default-deny)".to_string()),
                None,
            );
        };
        if !ev.worker_stopped {
            return Self::make_record(
                ctx.lease,
                DeviceReleaseStatus::MissingEvidence,
                false,
                false,
                false,
                ctx,
                Some("worker_stopped is false; cannot verify release".to_string()),
                None,
            );
        }
        if let Some(ts) = ev.evidence_timestamp_ms.or(ev.stopped_at_ms) {
            let too_old = ctx.now_ms.saturating_sub(ts) > self.max_evidence_age_ms;
            let too_future = ts > ctx.now_ms.saturating_add(FUTURE_SKEW_TOLERANCE_MS);
            if too_old || too_future {
                return Self::make_record(
                    ctx.lease,
                    DeviceReleaseStatus::StaleEvidence,
                    false,
                    false,
                    false,
                    ctx,
                    Some(format!(
                        "worker stop evidence timestamp {ts} is stale/invalid relative to server now {}"
                        , ctx.now_ms
                    )),
                    None,
                );
            }
        }
        if ctx.force_conflict {
            let detail = "injected device_release_conflict fault".to_string();
            return Self::make_record(
                ctx.lease,
                DeviceReleaseStatus::ConflictEvidence,
                false,
                true,
                false,
                ctx,
                Some("simulated device conflict prevented verified release".to_string()),
                Some(detail),
            );
        }
        for gpu_uuid in &ctx.lease.gpu_uuids {
            if let Some(entry) = ctx.simulated_devices.get(gpu_uuid)
                && let Some(detail) = entry.has_conflict_for(Some(&ctx.lease.lease_id))
            {
                return Self::make_record(
                    ctx.lease,
                    DeviceReleaseStatus::ConflictEvidence,
                    false,
                    true,
                    false,
                    ctx,
                    Some(format!("GPU {gpu_uuid} release conflict detected")),
                    Some(detail),
                );
            }
        }
        Self::make_record(
            ctx.lease,
            DeviceReleaseStatus::VerifiedReleased,
            true,
            true,
            true,
            ctx,
            None,
            None,
        )
    }

    fn verify_gpu_recovery(&self, ctx: &GpuRecoveryVerifyContext<'_>) -> DeviceVerificationRecord {
        if !ctx.operator_verified {
            return DeviceVerificationRecord {
                verification_id: next_verification_id("dvrec"),
                lease_id: None,
                job_id: None,
                node_id: Some(ctx.gpu.node_id.clone()),
                gpu_uuids: vec![ctx.gpu.gpu_uuid.clone()],
                verifier_mode: VerifierMode::Simulated.as_str().to_string(),
                status: DeviceReleaseStatus::MissingEvidence,
                verified: false,
                worker_stop_confirmed: false,
                device_free_confirmed: false,
                client_claimed_verified: Some(false),
                evidence_id: None,
                failure_reason: Some(format!("operator supplied verified=false: {}", ctx.reason)),
                conflict_detail: None,
                verified_at_ms: ctx.now_ms,
            };
        }
        if let Some(entry) = ctx.simulated_device
            && let Some(detail) = entry.has_conflict_for(None)
        {
            return DeviceVerificationRecord {
                verification_id: next_verification_id("dvrec"),
                lease_id: None,
                job_id: None,
                node_id: Some(ctx.gpu.node_id.clone()),
                gpu_uuids: vec![ctx.gpu.gpu_uuid.clone()],
                verifier_mode: VerifierMode::Simulated.as_str().to_string(),
                status: DeviceReleaseStatus::ConflictEvidence,
                verified: false,
                worker_stop_confirmed: true,
                device_free_confirmed: false,
                client_claimed_verified: Some(true),
                evidence_id: None,
                failure_reason: Some(format!("GPU {} is still occupied/conflicted", ctx.gpu.gpu_uuid)),
                conflict_detail: Some(detail),
                verified_at_ms: ctx.now_ms,
            };
        }
        DeviceVerificationRecord {
            verification_id: next_verification_id("dvrec"),
            lease_id: None,
            job_id: None,
            node_id: Some(ctx.gpu.node_id.clone()),
            gpu_uuids: vec![ctx.gpu.gpu_uuid.clone()],
            verifier_mode: VerifierMode::Simulated.as_str().to_string(),
            status: DeviceReleaseStatus::VerifiedReleased,
            verified: true,
            worker_stop_confirmed: true,
            device_free_confirmed: true,
            client_claimed_verified: Some(true),
            evidence_id: None,
            failure_reason: None,
            conflict_detail: None,
            verified_at_ms: ctx.now_ms,
        }
    }
}

/// Honest offline stub for future real NVML/CUDA device probing.
///
/// Always denies release/recovery until authorized hardware probing is implemented.
#[derive(Debug, Default, Clone, Copy)]
pub struct RealGpuProbeStubVerifier;

impl DeviceReleaseVerifier for RealGpuProbeStubVerifier {
    fn verify_lease_release(&self, ctx: &DeviceVerificationContext<'_>) -> DeviceVerificationRecord {
        DeviceVerificationRecord {
            verification_id: next_verification_id("dvstub"),
            lease_id: Some(ctx.lease.lease_id.clone()),
            job_id: Some(ctx.lease.task_id.clone()),
            node_id: Some(ctx.lease.node_id.clone()),
            gpu_uuids: ctx.lease.gpu_uuids.clone(),
            verifier_mode: VerifierMode::RealGpuProbeStub.as_str().to_string(),
            status: DeviceReleaseStatus::UnverifiedRealGpuProbePending,
            verified: false,
            worker_stop_confirmed: ctx.worker_stop_evidence.is_some_and(|e| e.worker_stopped),
            device_free_confirmed: false,
            client_claimed_verified: ctx.client_claimed_verified,
            evidence_id: ctx.worker_stop_evidence.and_then(|e| e.evidence_id.clone()),
            failure_reason: Some(
                "real GPU probe verifier is not implemented in offline mode (default-deny)"
                    .to_string(),
            ),
            conflict_detail: None,
            verified_at_ms: ctx.now_ms,
        }
    }

    fn verify_gpu_recovery(&self, ctx: &GpuRecoveryVerifyContext<'_>) -> DeviceVerificationRecord {
        DeviceVerificationRecord {
            verification_id: next_verification_id("dvstub"),
            lease_id: None,
            job_id: None,
            node_id: Some(ctx.gpu.node_id.clone()),
            gpu_uuids: vec![ctx.gpu.gpu_uuid.clone()],
            verifier_mode: VerifierMode::RealGpuProbeStub.as_str().to_string(),
            status: DeviceReleaseStatus::UnverifiedRealGpuProbePending,
            verified: false,
            worker_stop_confirmed: false,
            device_free_confirmed: false,
            client_claimed_verified: Some(ctx.operator_verified),
            evidence_id: None,
            failure_reason: Some(
                "real GPU probe verifier is not implemented in offline mode (default-deny)"
                    .to_string(),
            ),
            conflict_detail: None,
            verified_at_ms: ctx.now_ms,
        }
    }
}

/// Live invariant check summary embedded in R2 ledger snapshots.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerInvariants {
    pub checks_executed: usize,
    pub status: String,
    pub violations: Vec<String>,
}

/// Evaluates core AECP invariants against a ledger snapshot.
#[must_use]
pub fn evaluate_ledger_invariants(
    jobs: &[ComputeJobRecord],
    leases: &[ComputeLease],
    receipts: &[ComputeReceiptRecord],
    _gpus: &[GpuRecord],
    vram_reconciliation: &[VramReconciliationReport],
) -> LedgerInvariants {
    let mut violations = Vec::new();
    let mut checks_executed = 0_usize;

    // 1. At most one active/blocking lease per exclusive GPU.
    checks_executed += 1;
    let mut gpu_holders: std::collections::HashMap<&str, &str> = std::collections::HashMap::new();
    for lease in leases.iter().filter(|l| l.state.holds_resources()) {
        for uuid in &lease.gpu_uuids {
            if let Some(prev) = gpu_holders.insert(uuid.as_str(), lease.lease_id.as_str())
                && prev != lease.lease_id
            {
                violations.push(format!(
                    "double allocation on GPU {uuid}: leases {prev} and {}",
                    lease.lease_id
                ));
            }
        }
    }

    // 2. Receipt IDs are unique.
    checks_executed += 1;
    let mut seen_receipts = std::collections::HashSet::new();
    for r in receipts {
        if !seen_receipts.insert(r.receipt_id.as_str()) {
            violations.push(format!("duplicate receipt_id {}", r.receipt_id));
        }
    }

    // 3. Every job referencing a lease_id points to an existing lease.
    checks_executed += 1;
    let lease_ids: std::collections::HashSet<&str> =
        leases.iter().map(|l| l.lease_id.as_str()).collect();
    for j in jobs {
        if let Some(ref lid) = j.lease_id
            && !lease_ids.contains(lid.as_str())
        {
            violations.push(format!("job {} references missing lease {lid}", j.job_id));
        }
    }

    // 4. VRAM reconciliation is consistent.
    checks_executed += 1;
    for r in vram_reconciliation.iter().filter(|x| !x.consistent) {
        violations.push(format!(
            "VRAM mismatch on GPU {}: recorded={} vs claimed={}",
            r.gpu_uuid, r.recorded_reserved_vram_mib, r.lease_table_reserved_vram_mib
        ));
    }

    // 5. Verified released leases carry device_release_verified=true (legacy V1.0 acked rows may differ).
    checks_executed += 1;
    for l in leases
        .iter()
        .filter(|l| l.state == LeaseState::Released && l.worker_release_acked && l.device_verification_id.is_some())
    {
        if !l.device_release_verified {
            violations.push(format!(
                "released lease {} carries verification_id without device_release_verified=true",
                l.lease_id
            ));
        }
    }

    let status = if violations.is_empty() { "PASS" } else { "FAIL" }.to_string();
    LedgerInvariants {
        checks_executed,
        status,
        violations,
    }
}
