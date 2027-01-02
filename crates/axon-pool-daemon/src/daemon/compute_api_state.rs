//! Shared AECP V1.0.1-R2 daemon configuration, virtual clock, fault injector, and barrier state.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use axon_core::compute::TimelineEventRecord;
use axon_pool_scheduler::scheduler::wall_now_ms;

/// Optional AECP V1.0.1-R3 daemon configuration (all fields default-off/safe).
#[derive(Debug, Clone, Default)]
pub struct ComputeDaemonOptions {
    pub enable_test_control: bool,
    pub run_id: Option<String>,
    pub instance_id: Option<String>,
    pub verifier_mode: Option<String>,
    pub seed: Option<u64>,
    pub contract_manifest_sha256: Option<String>,
    pub binary_sha256: Option<String>,
    pub miton_url: Option<String>,
    pub miton_token_file: Option<PathBuf>,
}

#[derive(Debug, Default)]
struct CaseContextInner {
    round_id: Option<String>,
    case_id: Option<String>,
    seed: Option<u64>,
    contract_manifest_sha256: Option<String>,
    binary_sha256: Option<String>,
    snapshot_seq: u64,
}

/// Active R3 test-case attribution and monotonic snapshot ID tracker.
#[derive(Debug, Default)]
pub(crate) struct ComputeCaseContext {
    mu: Mutex<CaseContextInner>,
}

/// Snapshot metadata emitted alongside every `GET /v1/compute/_test/ledger` response.
#[derive(Debug, Clone)]
pub(crate) struct SnapshotMeta {
    pub(crate) snapshot_id: String,
    pub(crate) round_id: Option<String>,
    pub(crate) case_id: Option<String>,
    pub(crate) seed: Option<u64>,
    pub(crate) contract_manifest_sha256: Option<String>,
    pub(crate) binary_sha256: Option<String>,
    pub(crate) case_event_index: BTreeMap<String, Vec<i64>>,
}

impl ComputeCaseContext {
    pub(crate) fn new(
        seed: Option<u64>,
        contract_manifest_sha256: Option<String>,
        binary_sha256: Option<String>,
    ) -> Self {
        Self {
            mu: Mutex::new(CaseContextInner {
                seed,
                contract_manifest_sha256,
                binary_sha256,
                ..CaseContextInner::default()
            }),
        }
    }

    pub(crate) fn hydrate_persisted(
        &self,
        round_id: Option<String>,
        case_id: Option<String>,
    ) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        g.round_id = round_id;
        g.case_id = case_id;
    }

    pub(crate) fn replace_persisted(
        &self,
        run_id: Option<String>,
        round_id: Option<String>,
        case_id: Option<String>,
        seed: Option<u64>,
        contract_manifest_sha256: Option<String>,
    ) -> serde_json::Value {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        g.round_id = round_id;
        g.case_id = case_id;
        if seed.is_some() { g.seed = seed; }
        if contract_manifest_sha256.is_some() { g.contract_manifest_sha256 = contract_manifest_sha256; }
        serde_json::json!({
            "run_id": run_id,
            "round_id": g.round_id,
            "case_id": g.case_id,
            "seed": g.seed,
            "contract_manifest_sha256": g.contract_manifest_sha256,
            "binary_sha256": g.binary_sha256,
            "snapshot_seq": g.snapshot_seq,
        })
    }

    pub(crate) fn next_snapshot_meta(
        &self,
        instance_id: &str,
        round_override: Option<String>,
        case_override: Option<String>,
        seed_override: Option<u64>,
        events: &[TimelineEventRecord],
    ) -> SnapshotMeta {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        g.snapshot_seq = g.snapshot_seq.saturating_add(1);
        let round_id = round_override.or_else(|| g.round_id.clone());
        let case_id = case_override.or_else(|| g.case_id.clone());
        let seed = seed_override.or(g.seed);
        let snapshot_id = format!("snap-{instance_id}-{:04}", g.snapshot_seq);
        // Strictly derive case_event_index from each event's immutable write-time case_id.
        // Never substitute the snapshot's active case_id onto historical events.
        let mut case_event_index: BTreeMap<String, Vec<i64>> = BTreeMap::new();
        for ev in events {
            let target_case = ev.case_id.as_deref().unwrap_or("unattributed");
            case_event_index
                .entry(target_case.to_string())
                .or_default()
                .push(ev.event_id);
        }
        SnapshotMeta {
            snapshot_id,
            round_id,
            case_id,
            seed,
            contract_manifest_sha256: g.contract_manifest_sha256.clone(),
            binary_sha256: g.binary_sha256.clone(),
            case_event_index,
        }
    }
}

#[derive(Debug, Default, Clone)]
struct ComputeFaultConfig {
    action: Option<String>,
    op: Option<String>,
    remaining: Option<u32>,
}

/// Loopback-only virtual clock and fault-injection state for AECP V1.0.1-R2 offline testing.
#[derive(Debug, Default)]
pub(crate) struct ComputeTestControl {
    virtual_now_ms: Mutex<Option<u64>>,
    clock_path: Option<PathBuf>,
    fault: Mutex<ComputeFaultConfig>,
}

impl ComputeTestControl {
    pub(crate) fn load(clock_path: Option<PathBuf>) -> Self {
        let initial = clock_path.as_ref().and_then(|p| {
            fs::read_to_string(p).ok().and_then(|s| s.trim().parse::<u64>().ok())
        });
        Self {
            virtual_now_ms: Mutex::new(initial),
            clock_path,
            fault: Mutex::new(ComputeFaultConfig::default()),
        }
    }

    pub(crate) fn now_ms(&self) -> u64 {
        self.virtual_now_ms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unwrap_or_else(wall_now_ms)
    }

    pub(crate) fn advance(&self, delta_ms: Option<u64>, set_now_ms: Option<u64>) -> u64 {
        let mut g = self.virtual_now_ms.lock().unwrap_or_else(|e| e.into_inner());
        let next = match (set_now_ms, delta_ms) {
            (Some(target), _) => target,
            (None, Some(delta)) => g.unwrap_or_else(wall_now_ms).saturating_add(delta),
            (None, None) => g.unwrap_or_else(wall_now_ms),
        };
        *g = Some(next);
        if let Some(ref p) = self.clock_path {
            if let Some(parent) = p.parent().filter(|d| !d.as_os_str().is_empty()) {
                let _ = fs::create_dir_all(parent);
            }
            let _ = fs::write(p, next.to_string());
        }
        next
    }

    pub(crate) fn set_fault(&self, action: &str, op: Option<String>, count: Option<u32>) {
        let mut g = self.fault.lock().unwrap_or_else(|e| e.into_inner());
        *g = if action == "clear" {
            ComputeFaultConfig::default()
        } else {
            ComputeFaultConfig { action: Some(action.to_string()), op, remaining: count }
        };
    }

    pub(crate) fn take_match(&self, action: &str, op: &str) -> bool {
        let mut g = self.fault.lock().unwrap_or_else(|e| e.into_inner());
        if g.action.as_deref() != Some(action) {
            return false;
        }
        if g.op.as_deref().is_some_and(|target| target != op) {
            return false;
        }
        if let Some(ref mut rem) = g.remaining {
            if *rem == 0 {
                return false;
            }
            *rem -= 1;
            if *rem == 0 {
                *g = ComputeFaultConfig::default();
            }
        }
        true
    }
}

/// Deterministic HTTP barrier synchronizing `cancel` and `dispatch-queued` threads (C08/C21).
#[derive(Debug, Default)]
struct BarrierState {
    armed: bool,
    scenario: String,
    job_id: Option<String>,
    timeout_ms: u64,
    cancel_arrived: bool,
    dispatch_arrived: bool,
    cancel_done: bool,
    dispatch_done: bool,
}

#[derive(Debug, Default)]
pub(crate) struct ComputeBarrier {
    mu: Mutex<BarrierState>,
    cv: Condvar,
}

impl ComputeBarrier {
    pub(crate) fn arm(&self, scenario: &str, job_id: Option<String>, timeout_ms: u64) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        *g = BarrierState {
            armed: true,
            scenario: scenario.to_string(),
            job_id,
            timeout_ms: timeout_ms.clamp(50, 10_000),
            cancel_arrived: false,
            dispatch_arrived: false,
            cancel_done: false,
            dispatch_done: false,
        };
        self.cv.notify_all();
    }

    pub(crate) fn clear(&self) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        *g = BarrierState::default();
        self.cv.notify_all();
    }

    pub(crate) fn status(&self) -> serde_json::Value {
        let g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        serde_json::json!({
            "armed": g.armed,
            "scenario": g.scenario,
            "job_id": g.job_id,
            "timeout_ms": g.timeout_ms,
            "cancel_arrived": g.cancel_arrived,
            "dispatch_arrived": g.dispatch_arrived,
            "cancel_done": g.cancel_done,
            "dispatch_done": g.dispatch_done,
        })
    }

    /// Synchronizes cancel thread with dispatch-queued; returns `true` if participating.
    pub(crate) fn enter_cancel(&self, job_id: &str) -> bool {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if !g.armed {
            return false;
        }
        if g.job_id.as_deref().is_some_and(|target| target != job_id) {
            return false;
        }
        g.cancel_arrived = true;
        self.cv.notify_all();
        let deadline = Instant::now() + Duration::from_millis(g.timeout_ms);
        while g.armed && !g.dispatch_arrived {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else { break };
            if rem.is_zero() { break; }
            let (ng, _) = self.cv.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
            g = ng;
        }
        if g.armed && g.scenario == "dispatch_before_cancel" {
            while g.armed && !g.dispatch_done {
                let Some(rem) = deadline.checked_duration_since(Instant::now()) else { break };
                if rem.is_zero() { break; }
                let (ng, _) = self.cv.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
                g = ng;
            }
        }
        g.armed
    }

    pub(crate) fn finish_cancel(&self) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if g.armed {
            g.cancel_done = true;
            if g.dispatch_done {
                g.armed = false;
            }
            self.cv.notify_all();
        }
    }

    /// Synchronizes dispatch-queued thread with cancel; returns `true` if participating.
    pub(crate) fn enter_dispatch(&self) -> bool {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if !g.armed {
            return false;
        }
        g.dispatch_arrived = true;
        self.cv.notify_all();
        let deadline = Instant::now() + Duration::from_millis(g.timeout_ms);
        while g.armed && !g.cancel_arrived {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else { break };
            if rem.is_zero() { break; }
            let (ng, _) = self.cv.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
            g = ng;
        }
        if g.armed && g.scenario == "cancel_before_dispatch" {
            while g.armed && !g.cancel_done {
                let Some(rem) = deadline.checked_duration_since(Instant::now()) else { break };
                if rem.is_zero() { break; }
                let (ng, _) = self.cv.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
                g = ng;
            }
        }
        g.armed
    }

    pub(crate) fn finish_dispatch(&self) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if g.armed {
            g.dispatch_done = true;
            if g.cancel_done {
                g.armed = false;
            }
            self.cv.notify_all();
        }
    }
}
