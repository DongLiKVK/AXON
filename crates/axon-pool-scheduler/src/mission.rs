//! Axon v4.1 Phase 3 mission domain types, state machine constants, and live event store.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use axon_pool_transport::config::CostTier;

pub const MAX_TRANSIENT_RETRIES: u32 = 2;
pub const MAX_SAME_SLOT_AUDIT_FIX: u32 = 1;
pub const MAX_ESCALATION_STEPS: u32 = 3;
pub const MAX_REPLAN_ROUNDS: u32 = 2;
pub const MAX_MISSION_RECORDS: usize = 256;
pub const MAX_MISSION_EVENTS: usize = 512;

macro_rules! impl_str_enum {
    ($ty:ty, $( $var:ident => $name:literal ),+ $(,)?) => {
        impl $ty {
            pub fn parse(raw: &str) -> Option<Self> {
                match raw.trim().to_ascii_lowercase().as_str() {
                    $( $name => Some(Self::$var), )+
                    _ => None,
                }
            }
            pub fn as_str(self) -> &'static str {
                match self { $( Self::$var => $name, )+ }
            }
        }
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissionAction {
    Run,
    Steer,
    Pause,
    Resume,
    Rework,
    Undo,
    Cancel,
}
impl_str_enum!(MissionAction, Run => "run", Steer => "steer", Pause => "pause", Resume => "resume", Rework => "rework", Undo => "undo", Cancel => "cancel");

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SteerMode {
    #[default]
    Amend,
    Restart,
}
impl_str_enum!(SteerMode, Amend => "amend", Restart => "restart");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalChoice {
    Once,
    Today,
    Deny,
}
impl_str_enum!(ApprovalChoice, Once => "once", Today => "today", Deny => "deny");

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissionPhase {
    #[default]
    Queued,
    Routing,
    CheckpointSaved,
    Executing,
    Classify,
    ShortBackoff,
    SlotCooldown,
    ReplanWithSeed,
    Escalate,
    ReviewAudit,
    SameSlotFix,
    StageCommitted,
    Merging,
    Merged,
    LandedOnBranch,
    Failed,
    Cancelled,
}

impl MissionPhase {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Merged | Self::LandedOnBranch | Self::Failed | Self::Cancelled
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Routing => "routing",
            Self::CheckpointSaved => "checkpoint_saved",
            Self::Executing => "executing",
            Self::Classify => "classify",
            Self::ShortBackoff => "short_backoff",
            Self::SlotCooldown => "slot_cooldown",
            Self::ReplanWithSeed => "replan_with_seed",
            Self::Escalate => "escalate",
            Self::ReviewAudit => "review_audit",
            Self::SameSlotFix => "same_slot_fix",
            Self::StageCommitted => "stage_committed",
            Self::Merging => "merging",
            Self::Merged => "merged",
            Self::LandedOnBranch => "landed_on_branch",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchState {
    Running,
    NeedsAction,
    Terminal,
}

impl WatchState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::NeedsAction => "needs_action",
            Self::Terminal => "terminal",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationLevel {
    VerifiedE2e,
    VerifiedUnit,
    VerifiedExistingTestsOnly,
    CompileOnlyNeedsManualCheck,
}

impl VerificationLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::VerifiedE2e => "verified_e2e",
            Self::VerifiedUnit => "verified_unit",
            Self::VerifiedExistingTestsOnly => "verified_existing_tests_only",
            Self::CompileOnlyNeedsManualCheck => "compile_only_needs_manual_check",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NeedsActionPayload {
    pub action_type: String,
    pub prompt_for_user: String,
    pub options: Vec<String>,
    pub required_tier: Option<String>,
    pub required_billing: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskTraceEntry {
    pub task_id: String,
    pub file_path: Option<String>,
    pub slot_id: Option<String>,
    pub model: Option<String>,
    pub family: Option<String>,
    pub phase: String,
    pub attempt: u32,
    pub latency_ms: u64,
    pub summary: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissionRecord {
    pub mission_id: String,
    pub session_id: String,
    pub workspace_root: String,
    pub prompt: String,
    pub focus_files: Vec<String>,
    pub verify_command: Option<String>,
    pub base_head: Option<String>,
    pub staging_ref: Option<String>,
    pub phase: MissionPhase,
    pub progress_pct: u8,
    pub stage_summary: String,
    pub needs_action: Option<NeedsActionPayload>,
    pub outcome: Option<String>,
    pub verification_level: Option<VerificationLevel>,
    pub changed_files: Vec<String>,
    pub landing_ref: Option<String>,
    pub landing_branch: Option<String>,
    pub undo_command: Option<String>,
    pub task_traces: Vec<TaskTraceEntry>,
    pub fast_path_used: bool,
    pub audit_rounds: u32,
    pub same_slot_fix_used: bool,
    pub replan_rounds: u32,
    pub escalation_steps: u32,
    #[serde(default)]
    pub skip_sync_map: bool,
    #[serde(default)]
    pub max_cost_tier: Option<CostTier>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    pub error: Option<String>,
}

impl MissionRecord {
    pub fn watch_state(&self) -> WatchState {
        if self.phase.is_terminal() {
            WatchState::Terminal
        } else if self.phase == MissionPhase::CheckpointSaved || self.needs_action.is_some() {
            WatchState::NeedsAction
        } else {
            WatchState::Running
        }
    }

    pub fn to_watch_response(&self) -> MissionWatchResponse {
        MissionWatchResponse {
            mission_id: self.mission_id.clone(),
            state: self.watch_state(),
            phase: self.phase,
            progress_pct: self.progress_pct,
            stage_summary: self.stage_summary.clone(),
            needs_action: self.needs_action.clone(),
            outcome: self.outcome.clone(),
            summary: self
                .error
                .clone()
                .unwrap_or_else(|| self.stage_summary.clone()),
            verification_level: self.verification_level,
            changed_files: self.changed_files.clone(),
            landing_ref: self.landing_ref.clone(),
            undo_command: self.undo_command.clone(),
            task_traces: self.task_traces.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissionEvent {
    pub seq: u64,
    pub mission_id: String,
    pub phase: String,
    pub stage_summary: String,
    pub progress_pct: u8,
    pub watch_state: String,
    pub ts_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissionWatchResponse {
    pub mission_id: String,
    pub state: WatchState,
    pub phase: MissionPhase,
    pub progress_pct: u8,
    pub stage_summary: String,
    pub needs_action: Option<NeedsActionPayload>,
    pub outcome: Option<String>,
    pub summary: String,
    pub verification_level: Option<VerificationLevel>,
    pub changed_files: Vec<String>,
    pub landing_ref: Option<String>,
    pub undo_command: Option<String>,
    pub task_traces: Vec<TaskTraceEntry>,
}

#[derive(Debug, Default)]
struct MissionStoreInner {
    records: HashMap<String, MissionRecord>,
    order: VecDeque<String>,
    events: VecDeque<MissionEvent>,
    next_seq: u64,
    today_approvals: BTreeSet<String>,
    session_once_approvals: HashMap<String, BTreeSet<String>>,
    cancel_flags: HashMap<String, Arc<AtomicBool>>,
    steering_notes: HashMap<String, Vec<String>>,
}

impl MissionStoreInner {
    fn push_event(&mut self, rec: &MissionRecord, ts_ms: u64) {
        self.next_seq = self.next_seq.saturating_add(1);
        self.events.push_back(MissionEvent {
            seq: self.next_seq,
            mission_id: rec.mission_id.clone(),
            phase: rec.phase.as_str().to_string(),
            stage_summary: rec.stage_summary.clone(),
            progress_pct: rec.progress_pct,
            watch_state: rec.watch_state().as_str().to_string(),
            ts_ms,
        });
        while self.events.len() > MAX_MISSION_EVENTS {
            self.events.pop_front();
        }
    }

    fn collect_events_since(&self, since_seq: u64) -> (Vec<MissionEvent>, u64) {
        let items = self
            .events
            .iter()
            .filter(|e| e.seq > since_seq)
            .cloned()
            .collect();
        (items, self.next_seq)
    }
}

#[derive(Debug, Default)]
pub struct MissionManager {
    inner: Mutex<MissionStoreInner>,
    cv: Arc<Condvar>,
}

impl MissionManager {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock_inner(&self) -> MutexGuard<'_, MissionStoreInner> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub fn insert_mission(&self, rec: MissionRecord) -> Arc<AtomicBool> {
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let mut guard = self.lock_inner();
        let mission_id = rec.mission_id.clone();
        if !guard.records.contains_key(&mission_id) {
            guard.order.push_back(mission_id.clone());
            while guard.order.len() > MAX_MISSION_RECORDS {
                if let Some(evicted) = guard.order.pop_front() {
                    guard.records.remove(&evicted);
                    guard.cancel_flags.remove(&evicted);
                    guard.steering_notes.remove(&evicted);
                }
            }
        }
        guard
            .cancel_flags
            .insert(mission_id.clone(), cancel_flag.clone());
        let ts = if rec.updated_at_ms > 0 {
            rec.updated_at_ms
        } else {
            now_ms()
        };
        guard.push_event(&rec, ts);
        guard.records.insert(mission_id, rec);
        drop(guard);
        self.cv.notify_all();
        cancel_flag
    }

    pub fn get(&self, mission_id: &str) -> Option<MissionRecord> {
        self.lock_inner().records.get(mission_id).cloned()
    }

    pub fn list(&self, limit: usize) -> Vec<MissionRecord> {
        let guard = self.lock_inner();
        guard
            .order
            .iter()
            .rev()
            .filter_map(|id| guard.records.get(id).cloned())
            .take(limit)
            .collect()
    }

    pub fn active_and_total_counts(&self) -> (usize, usize) {
        let guard = self.lock_inner();
        let total = guard.records.len();
        let active = guard
            .records
            .values()
            .filter(|r| !r.phase.is_terminal())
            .count();
        (active, total)
    }

    pub fn update(
        &self,
        mission_id: &str,
        f: impl FnOnce(&mut MissionRecord),
    ) -> Option<MissionRecord> {
        let mut guard = self.lock_inner();
        let now = now_ms();
        let updated = {
            let rec = guard.records.get_mut(mission_id)?;
            f(rec);
            rec.updated_at_ms = now;
            if rec.phase.is_terminal() && rec.finished_at_ms.is_none() {
                rec.finished_at_ms = Some(now);
            }
            rec.clone()
        };
        guard.push_event(&updated, now);
        drop(guard);
        self.cv.notify_all();
        Some(updated)
    }

    pub fn cancel_flag(&self, mission_id: &str) -> Option<Arc<AtomicBool>> {
        self.lock_inner().cancel_flags.get(mission_id).cloned()
    }

    pub fn grant_approval(
        &self,
        mission_id: &str,
        session_id: &str,
        choice: ApprovalChoice,
        kind: &str,
        day_key: &str,
    ) {
        let mut guard = self.lock_inner();
        let once_key = format!("{mission_id}:{kind}");
        match choice {
            ApprovalChoice::Once => {
                guard
                    .session_once_approvals
                    .entry(session_id.to_string())
                    .or_default()
                    .insert(once_key);
            }
            ApprovalChoice::Today => {
                guard.today_approvals.insert(format!("{day_key}:{kind}"));
            }
            ApprovalChoice::Deny => {
                if let Some(set) = guard.session_once_approvals.get_mut(session_id) {
                    set.remove(&once_key);
                }
            }
        }
        drop(guard);
        self.cv.notify_all();
    }

    pub fn is_approved(
        &self,
        mission_id: &str,
        session_id: &str,
        kind: &str,
        day_key: &str,
    ) -> bool {
        let guard = self.lock_inner();
        if guard.today_approvals.contains(&format!("{day_key}:{kind}")) {
            return true;
        }
        let once_key = format!("{mission_id}:{kind}");
        guard
            .session_once_approvals
            .get(session_id)
            .is_some_and(|s| s.contains(&once_key))
    }

    pub fn push_steering_note(&self, mission_id: &str, note: String) {
        self.lock_inner()
            .steering_notes
            .entry(mission_id.to_string())
            .or_default()
            .push(note);
        self.cv.notify_all();
    }

    pub fn take_steering_notes(&self, mission_id: &str) -> Vec<String> {
        self.lock_inner()
            .steering_notes
            .remove(mission_id)
            .unwrap_or_default()
    }

    pub fn events_since(&self, since_seq: u64) -> (Vec<MissionEvent>, u64) {
        self.lock_inner().collect_events_since(since_seq)
    }

    pub fn wait_for_events(&self, since_seq: u64, timeout: Duration) -> (Vec<MissionEvent>, u64) {
        let mut guard = self.lock_inner();
        let deadline = Instant::now() + timeout;
        loop {
            if guard.next_seq > since_seq {
                return guard.collect_events_since(since_seq);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return (Vec::new(), guard.next_seq);
            }
            let (next_guard, res) = self
                .cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
            if res.timed_out() {
                return guard.collect_events_since(since_seq);
            }
        }
    }

    pub fn watch_mission(
        &self,
        mission_id: &str,
        timeout: Duration,
    ) -> Option<MissionWatchResponse> {
        let mut guard = self.lock_inner();
        let deadline = Instant::now() + timeout;
        loop {
            let rec = guard.records.get(mission_id)?;
            if rec.phase == MissionPhase::CheckpointSaved
                || rec.needs_action.is_some()
                || rec.phase.is_terminal()
            {
                return Some(rec.to_watch_response());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Some(rec.to_watch_response());
            }
            let (next_guard, res) = self
                .cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
            if res.timed_out() {
                return guard
                    .records
                    .get(mission_id)
                    .map(MissionRecord::to_watch_response);
            }
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watch_mission_returns_immediately_on_checkpoint_saved() {
        let mgr = Arc::new(MissionManager::new());
        mgr.insert_mission(MissionRecord {
            mission_id: "m-watch".to_string(),
            session_id: "s-1".to_string(),
            phase: MissionPhase::Executing,
            ..MissionRecord::default()
        });
        let bg = Arc::clone(&mgr);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            bg.update("m-watch", |rec| {
                rec.phase = MissionPhase::CheckpointSaved;
                rec.needs_action = Some(NeedsActionPayload {
                    action_type: "approval".to_string(),
                    prompt_for_user: "Allow PAYG?".to_string(),
                    options: vec!["once".to_string(), "today".to_string(), "deny".to_string()],
                    required_tier: Some("apex".to_string()),
                    required_billing: Some("payg".to_string()),
                });
            });
        });
        let started = Instant::now();
        let resp = mgr
            .watch_mission("m-watch", Duration::from_secs(2))
            .expect("watch");
        assert_eq!(resp.state, WatchState::NeedsAction);
        assert_eq!(resp.phase, MissionPhase::CheckpointSaved);
        assert!(started.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn active_and_total_counts_tracks_non_terminal_missions() {
        let mgr = MissionManager::new();
        mgr.insert_mission(MissionRecord {
            mission_id: "m-active".to_string(),
            session_id: "s-1".to_string(),
            phase: MissionPhase::Executing,
            ..MissionRecord::default()
        });
        mgr.insert_mission(MissionRecord {
            mission_id: "m-merged".to_string(),
            session_id: "s-1".to_string(),
            phase: MissionPhase::Merged,
            ..MissionRecord::default()
        });
        assert_eq!(mgr.active_and_total_counts(), (1, 2));
    }
}
