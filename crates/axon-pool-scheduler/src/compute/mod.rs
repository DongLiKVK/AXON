//! Unified AECP V1.0 compute scheduler, admission controller, orchestrator, and simulator.

pub mod admission;
pub mod device_verifier;
pub mod orchestrator;
pub mod scorer;
pub mod simulator;

pub use admission::{
    AdmissionConfig, AdmissionController, AdmissionDecision, CallerAuthContext,
    estimate_budget_units, verify_model_version_digest,
};
pub use device_verifier::{
    DEFAULT_MAX_EVIDENCE_AGE_MS, DeviceReleaseVerifier, DeviceVerificationContext,
    GpuRecoveryVerifyContext, LedgerInvariants, RealGpuProbeStubVerifier, ReleaseAckParams,
    SimulatedDeviceEntry, SimulatedOfflineDeviceVerifier, VerifierMode,
    evaluate_ledger_invariants, parse_verifier_mode,
};
pub use orchestrator::{
    ClusterHealth, ClusterHistory, ClusterOverview, ComputeLedgerSnapshot, ComputeOrchestrator,
    IDEM_OP_SUBMIT_JOB, OrchestratorConfig, QueuedJobView, SubmitJobOutcome, SubmitJobV101Outcome,
};
pub use scorer::{ScoringContext, ScoringOutcome, primary_wait_reason, score_candidates};
pub use simulator::{
    BaselineComparisonReport, BaselineKind, SIMULATION_DISCLAIMER, SimulationConfig,
    SimulationReport, TopologyPreset, build_topology, run_baseline_comparison, run_simulation,
    seed_orchestrator_topology,
};
