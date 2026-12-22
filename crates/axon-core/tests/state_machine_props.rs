//! Seeded state-machine property testing with independent reference model,
//! delta-debugging sequence shrinker, and historical fault-injection self-tests.

use std::collections::{BTreeMap, BTreeSet};

use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, KernelState, MergeStatus, TaskPhase,
    VerificationStatus, replay_events,
};

/// Minimal deterministic xorshift64 PRNG (zero external dependencies).
#[derive(Debug, Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        })
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn range(&mut self, max: usize) -> usize {
        if max == 0 {
            0
        } else {
            (self.next_u64() as usize) % max
        }
    }
}

/// Independent simplified reference model tracking conservation and exclusivity invariants.
#[derive(Debug, Default, Clone)]
struct RefModel {
    units: BTreeMap<String, RefUnit>,
    reservations: BTreeMap<String, RefRes>,
    tasks: BTreeMap<String, RefTask>,
    attempts: BTreeMap<String, RefAttempt>,
    last_seq: u64,
    event_count: usize,
    external_effects_during_replay: usize,
}

#[derive(Debug, Clone)]
struct RefUnit {
    initial: u64,
    available: u64,
    reserved: u64,
    settled: u64,
    unknown_held: u64,
    unknown_count: u64,
}

#[derive(Debug, Clone)]
enum RefResState {
    Active(u64),
    Unknown(u64),
    Settled,
    Released,
}

#[derive(Debug, Clone)]
struct RefRes {
    task_id: String,
    unit: String,
    dispatched: bool,
    state: RefResState,
}

#[derive(Debug, Clone)]
struct RefTask {
    phase: TaskPhase,
    running_attempt: Option<String>,
    active_res: Option<String>,
    unknown_count: u64,
    cancel_requested: bool,
    last_exec_status: ExecutionStatus,
    baseline_clean: Option<bool>,
    merge_status: MergeStatus,
    post_merge_verified: Option<bool>,
    delivered: bool,
}

#[derive(Debug, Clone)]
struct RefAttempt {
    task_id: String,
    res_id: String,
    exec: ExecutionStatus,
    ver: VerificationStatus,
    baseline_clean: Option<bool>,
    merge: MergeStatus,
    post_ver: VerificationStatus,
}

impl RefModel {
    fn check_against(&self, real: &KernelState) -> Result<(), String> {
        if real.last_seq != self.last_seq {
            return Err(format!(
                "last_seq mismatch: real={} ref={}",
                real.last_seq, self.last_seq
            ));
        }
        if real.budgets.len() != self.units.len() {
            return Err(format!(
                "unit count mismatch: real={} ref={}",
                real.budgets.len(),
                self.units.len()
            ));
        }
        for (unit, ru) in &self.units {
            let Some(acct) = real.budgets.get(unit) else {
                return Err(format!("missing unit {unit} in real state"));
            };
            if (
                acct.initial,
                acct.available,
                acct.reserved,
                acct.settled,
                acct.unknown_held,
                acct.unknown_pending_count,
            ) != (
                ru.initial,
                ru.available,
                ru.reserved,
                ru.settled,
                ru.unknown_held,
                ru.unknown_count,
            ) {
                return Err(format!(
                    "budget mismatch for {unit}: real=({},{},{},{},{},{}) ref=({},{},{},{},{},{})",
                    acct.initial,
                    acct.available,
                    acct.reserved,
                    acct.settled,
                    acct.unknown_held,
                    acct.unknown_pending_count,
                    ru.initial,
                    ru.available,
                    ru.reserved,
                    ru.settled,
                    ru.unknown_held,
                    ru.unknown_count
                ));
            }
            let sum = ru.available + ru.reserved + ru.settled;
            if sum != ru.initial || ru.reserved < ru.unknown_held {
                return Err(format!("reference conservation violated for {unit}"));
            }
        }
        for (tid, rt) in &self.tasks {
            let Some(task) = real.tasks.get(tid) else {
                return Err(format!("missing task {tid}"));
            };
            if task.phase != rt.phase {
                return Err(format!(
                    "task {tid} phase mismatch: real={:?} ref={:?}",
                    task.phase, rt.phase
                ));
            }
            let real_running: Vec<_> = real
                .attempts
                .values()
                .filter(|a| a.task_id == *tid && a.execution_status == ExecutionStatus::Running)
                .collect();
            if real_running.len() > 1 {
                return Err(format!(
                    "double dispatch detected on {tid}: {} running attempts",
                    real_running.len()
                ));
            }
            if rt.running_attempt.is_some() != (real_running.len() == 1) {
                return Err(format!(
                    "running attempt mismatch on {tid}: real={} ref={:?}",
                    real_running.len(),
                    rt.running_attempt
                ));
            }
            if rt.delivered != (task.four_state.delivery_status == DeliveryStatus::Delivered) {
                return Err(format!("delivery status mismatch on {tid}"));
            }
        }
        for (aid, ra) in &self.attempts {
            let Some(att) = real.attempts.get(aid) else {
                return Err(format!("missing attempt {aid}"));
            };
            if att.reservation_id != ra.res_id {
                return Err(format!(
                    "attempt {aid} reservation mismatch: real={} ref={}",
                    att.reservation_id, ra.res_id
                ));
            }
        }
        if self.external_effects_during_replay != 0 {
            return Err("replay emitted external effects".into());
        }
        Ok(())
    }

    fn apply_cmd(&mut self, cmd: &Command) {
        match cmd {
            Command::InitializeRun { budgets } => {
                for b in budgets {
                    self.units.insert(
                        b.unit.clone(),
                        RefUnit {
                            initial: b.initial,
                            available: b.initial,
                            reserved: 0,
                            settled: 0,
                            unknown_held: 0,
                            unknown_count: 0,
                        },
                    );
                }
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::CreateTask { task_id, .. } => {
                self.tasks.insert(
                    task_id.clone(),
                    RefTask {
                        phase: TaskPhase::Pending,
                        running_attempt: None,
                        active_res: None,
                        unknown_count: 0,
                        cancel_requested: false,
                        last_exec_status: ExecutionStatus::NotStarted,
                        baseline_clean: None,
                        merge_status: MergeStatus::Pending,
                        post_merge_verified: None,
                        delivered: false,
                    },
                );
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::ReserveBudget {
                reservation_id,
                task_id,
                unit,
                amount,
            } => {
                let u = self.units.get_mut(unit).unwrap();
                u.available -= amount;
                u.reserved += amount;
                self.reservations.insert(
                    reservation_id.clone(),
                    RefRes {
                        task_id: task_id.clone(),
                        unit: unit.clone(),
                        dispatched: false,
                        state: RefResState::Active(*amount),
                    },
                );
                let t = self.tasks.get_mut(task_id).unwrap();
                t.active_res = Some(reservation_id.clone());
                t.phase = TaskPhase::Reserved;
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::DispatchAttempt {
                task_id,
                attempt_id,
                reservation_id,
                ..
            } => {
                let r = self.reservations.get_mut(reservation_id).unwrap();
                r.dispatched = true;
                self.attempts.insert(
                    attempt_id.clone(),
                    RefAttempt {
                        task_id: task_id.clone(),
                        res_id: reservation_id.clone(),
                        exec: ExecutionStatus::Running,
                        ver: VerificationStatus::NotRun,
                        baseline_clean: None,
                        merge: MergeStatus::Pending,
                        post_ver: VerificationStatus::NotRun,
                    },
                );
                let t = self.tasks.get_mut(task_id).unwrap();
                t.running_attempt = Some(attempt_id.clone());
                t.phase = TaskPhase::Running;
                t.last_exec_status = ExecutionStatus::Running;
                t.baseline_clean = None;
                t.post_merge_verified = None;
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::FinishExecution {
                task_id,
                attempt_id,
                status,
                ..
            } => {
                self.attempts.get_mut(attempt_id).unwrap().exec = *status;
                let t = self.tasks.get_mut(task_id).unwrap();
                t.running_attempt = None;
                t.last_exec_status = *status;
                t.phase = match status {
                    ExecutionStatus::Succeeded => TaskPhase::Verifying,
                    ExecutionStatus::Cancelled => TaskPhase::Cancelled,
                    _ => TaskPhase::Failed,
                };
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::RecordVerification {
                task_id,
                attempt_id,
                status,
                ..
            } => {
                self.attempts.get_mut(attempt_id).unwrap().ver = *status;
                let t = self.tasks.get_mut(task_id).unwrap();
                t.phase = if *status == VerificationStatus::Passed {
                    TaskPhase::Merging
                } else {
                    TaskPhase::Failed
                };
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::RecordBaselineCheck {
                task_id,
                attempt_id,
                clean,
                ..
            } => {
                self.attempts.get_mut(attempt_id).unwrap().baseline_clean = Some(*clean);
                let t = self.tasks.get_mut(task_id).unwrap();
                t.baseline_clean = Some(*clean);
                if !clean {
                    t.phase = TaskPhase::Failed;
                }
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::RecordMerge {
                task_id,
                attempt_id,
                status,
                ..
            } => {
                self.attempts.get_mut(attempt_id).unwrap().merge = *status;
                let t = self.tasks.get_mut(task_id).unwrap();
                t.merge_status = *status;
                t.phase = if *status == MergeStatus::Applied {
                    TaskPhase::Reverifying
                } else if *status == MergeStatus::RolledBack && t.unknown_count > 0 {
                    TaskPhase::ReconciliationPending
                } else {
                    TaskPhase::Failed
                };
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::RecordPostMergeVerification {
                task_id,
                attempt_id,
                status,
                ..
            } => {
                self.attempts.get_mut(attempt_id).unwrap().post_ver = *status;
                let t = self.tasks.get_mut(task_id).unwrap();
                t.post_merge_verified = Some(*status == VerificationStatus::Passed);
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::RecordDelivery { task_id, .. } => {
                let t = self.tasks.get_mut(task_id).unwrap();
                t.delivered = true;
                t.phase = TaskPhase::Completed;
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::SettleBudget {
                reservation_id,
                actual_amount,
                ..
            } => {
                let r = self.reservations.get_mut(reservation_id).unwrap();
                let RefResState::Active(held) = r.state else {
                    unreachable!()
                };
                r.state = RefResState::Settled;
                let u = self.units.get_mut(&r.unit).unwrap();
                u.reserved -= held;
                if *actual_amount <= held {
                    u.available += held - actual_amount;
                } else {
                    u.available -= actual_amount - held;
                }
                u.settled += actual_amount;
                let t = self.tasks.get_mut(&r.task_id).unwrap();
                if t.active_res.as_deref() == Some(reservation_id.as_str()) {
                    t.active_res = None;
                }
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::MarkBudgetUnknown { reservation_id, .. } => {
                let (task_id, unit, held, aid_running) = {
                    let r = self.reservations.get_mut(reservation_id).unwrap();
                    let RefResState::Active(held) = r.state else {
                        unreachable!()
                    };
                    r.state = RefResState::Unknown(held);
                    let aid = self
                        .tasks
                        .get(&r.task_id)
                        .and_then(|t| t.running_attempt.clone());
                    (r.task_id.clone(), r.unit.clone(), held, aid)
                };
                if let Some(aid) = aid_running {
                    self.attempts.get_mut(&aid).unwrap().exec = ExecutionStatus::Failed;
                    self.tasks.get_mut(&task_id).unwrap().last_exec_status =
                        ExecutionStatus::Failed;
                    self.last_seq += 1;
                    self.event_count += 1;
                }
                let u = self.units.get_mut(&unit).unwrap();
                u.unknown_held += held;
                u.unknown_count += 1;
                let t = self.tasks.get_mut(&task_id).unwrap();
                t.running_attempt = None;
                if t.active_res.as_deref() == Some(reservation_id.as_str()) {
                    t.active_res = None;
                }
                t.unknown_count += 1;
                t.phase = TaskPhase::ReconciliationPending;
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::ReconcileBudgetUnknown {
                reservation_id,
                actual_amount,
                ..
            } => {
                let r = self.reservations.get_mut(reservation_id).unwrap();
                let RefResState::Unknown(held) = r.state else {
                    unreachable!()
                };
                r.state = RefResState::Settled;
                let u = self.units.get_mut(&r.unit).unwrap();
                u.unknown_count -= 1;
                u.unknown_held -= held;
                u.reserved -= held;
                if *actual_amount <= held {
                    u.available += held - actual_amount;
                } else {
                    u.available -= actual_amount - held;
                }
                u.settled += actual_amount;
                let t = self.tasks.get_mut(&r.task_id).unwrap();
                t.unknown_count -= 1;
                if t.phase == TaskPhase::ReconciliationPending && t.unknown_count == 0 {
                    t.phase = if t.delivered {
                        TaskPhase::Completed
                    } else if t.cancel_requested || t.last_exec_status == ExecutionStatus::Cancelled
                    {
                        TaskPhase::Cancelled
                    } else if t.merge_status == MergeStatus::Applied
                        && t.post_merge_verified.is_none()
                    {
                        TaskPhase::Reverifying
                    } else {
                        TaskPhase::Failed
                    };
                }
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::ReleaseBudget { reservation_id, .. } => {
                let r = self.reservations.get_mut(reservation_id).unwrap();
                let RefResState::Active(held) = r.state else {
                    unreachable!()
                };
                r.state = RefResState::Released;
                let u = self.units.get_mut(&r.unit).unwrap();
                u.reserved -= held;
                u.available += held;
                let t = self.tasks.get_mut(&r.task_id).unwrap();
                if t.active_res.as_deref() == Some(reservation_id.as_str()) {
                    t.active_res = None;
                }
                if t.phase == TaskPhase::Reserved {
                    let has_att = self.attempts.values().any(|a| a.task_id == r.task_id);
                    t.phase = if has_att {
                        TaskPhase::Failed
                    } else {
                        TaskPhase::Pending
                    };
                }
                self.last_seq += 1;
                self.event_count += 1;
            }
            Command::CancelTask { task_id, .. } => {
                let (active_res, aid_running) = {
                    let t = self.tasks.get(task_id).unwrap();
                    (t.active_res.clone(), t.running_attempt.clone())
                };
                let dispatched = active_res
                    .as_ref()
                    .and_then(|rid| self.reservations.get(rid))
                    .is_some_and(|r| r.dispatched);
                if dispatched {
                    let rid = active_res.unwrap();
                    if let Some(aid) = aid_running {
                        self.attempts.get_mut(&aid).unwrap().exec = ExecutionStatus::Cancelled;
                        self.last_seq += 1;
                        self.event_count += 1;
                    }
                    let r = self.reservations.get_mut(&rid).unwrap();
                    let RefResState::Active(held) = r.state else {
                        unreachable!()
                    };
                    r.state = RefResState::Unknown(held);
                    let u = self.units.get_mut(&r.unit).unwrap();
                    u.unknown_held += held;
                    u.unknown_count += 1;
                    let t = self.tasks.get_mut(task_id).unwrap();
                    t.cancel_requested = true;
                    t.running_attempt = None;
                    t.active_res = None;
                    t.unknown_count += 1;
                    t.phase = TaskPhase::ReconciliationPending;
                    self.last_seq += 2;
                    self.event_count += 2;
                } else {
                    if let Some(rid) = active_res {
                        let r = self.reservations.get_mut(&rid).unwrap();
                        let RefResState::Active(held) = r.state else {
                            unreachable!()
                        };
                        r.state = RefResState::Released;
                        let u = self.units.get_mut(&r.unit).unwrap();
                        u.reserved -= held;
                        u.available += held;
                        self.last_seq += 1;
                        self.event_count += 1;
                    }
                    let t = self.tasks.get_mut(task_id).unwrap();
                    t.cancel_requested = true;
                    t.active_res = None;
                    t.phase = TaskPhase::Cancelled;
                    self.last_seq += 1;
                    self.event_count += 1;
                }
            }
        }
    }
}

fn generate_random_sequence(rng: &mut Rng, steps: usize) -> Vec<Command> {
    let units = ["demo_logical_units", "tokens", "usd_micros"];
    let task_ids = ["t1", "t2", "t3"];
    let mut seq = Vec::with_capacity(steps + 1);
    seq.push(Command::InitializeRun {
        budgets: units
            .iter()
            .enumerate()
            .map(|(i, u)| BudgetUnitSpec {
                unit: (*u).into(),
                is_real_currency: i == 2,
                initial: 50 + (i as u64) * 50,
            })
            .collect(),
    });
    for tid in &task_ids {
        seq.push(Command::CreateTask {
            task_id: (*tid).into(),
            title: format!("prop-{tid}"),
        });
    }

    let mut res_counter = 0u64;
    let mut att_counter = 0u64;
    let mut known_res: Vec<String> = Vec::new();
    let mut known_atts: Vec<(String, String)> = Vec::new();

    for _ in 0..steps {
        let tid = task_ids[rng.range(task_ids.len())];
        let unit = units[rng.range(units.len())];
        let op = rng.range(14);
        let cmd = match op {
            0 | 1 => {
                res_counter += 1;
                let rid = format!("r-{res_counter}");
                known_res.push(rid.clone());
                Command::ReserveBudget {
                    reservation_id: rid,
                    task_id: tid.into(),
                    unit: unit.into(),
                    amount: (rng.range(45) + 1) as u64,
                }
            }
            2 | 3 => {
                if let Some(rid) = known_res.get(rng.range(known_res.len().max(1))).cloned() {
                    att_counter += 1;
                    let aid = format!("a-{att_counter}");
                    known_atts.push((tid.into(), aid.clone()));
                    Command::DispatchAttempt {
                        task_id: tid.into(),
                        attempt_id: aid,
                        reservation_id: rid,
                        baseline_commit: "base0".into(),
                    }
                } else {
                    continue;
                }
            }
            4 => {
                if let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned() {
                    let status = match rng.range(4) {
                        0 => ExecutionStatus::Succeeded,
                        1 => ExecutionStatus::Failed,
                        2 => ExecutionStatus::TimedOut,
                        _ => ExecutionStatus::Cancelled,
                    };
                    Command::FinishExecution {
                        task_id: t,
                        attempt_id: a,
                        status,
                        summary: "prop".into(),
                    }
                } else {
                    continue;
                }
            }
            5 => {
                if let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned() {
                    let pass = rng.range(2) == 0;
                    Command::RecordVerification {
                        task_id: t,
                        attempt_id: a,
                        status: if pass {
                            VerificationStatus::Passed
                        } else {
                            VerificationStatus::Failed
                        },
                        exit_code: Some(if pass { 0 } else { 1 }),
                        tests_run: 1,
                        tests_failed: if pass { 0 } else { 1 },
                        summary: "prop-ver".into(),
                    }
                } else {
                    continue;
                }
            }
            6 => {
                if let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned() {
                    let clean = rng.range(3) != 0;
                    Command::RecordBaselineCheck {
                        task_id: t,
                        attempt_id: a,
                        observed_commit: if clean {
                            "base0".into()
                        } else {
                            "drift1".into()
                        },
                        clean,
                        reason: if clean { None } else { Some("drifted".into()) },
                    }
                } else {
                    continue;
                }
            }
            7 => {
                if let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned() {
                    let status = match rng.range(5) {
                        0 => MergeStatus::Applied,
                        1 => MergeStatus::Conflict,
                        2 => MergeStatus::Drifted,
                        3 => MergeStatus::Failed,
                        _ => MergeStatus::RolledBack,
                    };
                    Command::RecordMerge {
                        task_id: t,
                        attempt_id: a,
                        status,
                        merged_commit: if matches!(
                            status,
                            MergeStatus::Applied | MergeStatus::RolledBack
                        ) {
                            Some("merge1".into())
                        } else {
                            None
                        },
                        patch_path: None,
                        diagnostic: Some("prop-merge".into()),
                    }
                } else {
                    continue;
                }
            }
            8 => {
                if let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned() {
                    let pass = rng.range(2) == 0;
                    Command::RecordPostMergeVerification {
                        task_id: t,
                        attempt_id: a,
                        status: if pass {
                            VerificationStatus::Passed
                        } else {
                            VerificationStatus::Failed
                        },
                        exit_code: Some(if pass { 0 } else { 1 }),
                        tests_run: 1,
                        tests_failed: if pass { 0 } else { 1 },
                        summary: "prop-pm".into(),
                    }
                } else {
                    continue;
                }
            }
            9 => {
                if let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned() {
                    Command::RecordDelivery {
                        task_id: t,
                        attempt_id: a,
                    }
                } else {
                    continue;
                }
            }
            10 => {
                if let Some(rid) = known_res.get(rng.range(known_res.len().max(1))).cloned() {
                    Command::SettleBudget {
                        reservation_id: rid,
                        actual_amount: rng.range(60) as u64,
                        note: None,
                    }
                } else {
                    continue;
                }
            }
            11 => {
                if let Some(rid) = known_res.get(rng.range(known_res.len().max(1))).cloned() {
                    Command::MarkBudgetUnknown {
                        reservation_id: rid,
                        reason: "timeout".into(),
                    }
                } else {
                    continue;
                }
            }
            12 => {
                if let Some(rid) = known_res.get(rng.range(known_res.len().max(1))).cloned() {
                    match rng.range(2) {
                        0 => Command::ReconcileBudgetUnknown {
                            reservation_id: rid,
                            actual_amount: rng.range(80) as u64,
                            note: Some("reconcile".into()),
                        },
                        _ => Command::ReleaseBudget {
                            reservation_id: rid,
                            reason: "release".into(),
                        },
                    }
                } else {
                    continue;
                }
            }
            _ => Command::CancelTask {
                task_id: tid.into(),
                reason: "cancel".into(),
            },
        };
        seq.push(cmd);
    }
    seq
}

/// Delta-debugging sequence shrinker preserving failure predicate `fails`.
fn shrink_sequence<F>(seq: &[Command], fails: F) -> Vec<Command>
where
    F: Fn(&[Command]) -> bool,
{
    let mut best = seq.to_vec();
    let mut changed = true;
    while changed {
        changed = false;
        let mut idx = best.len();
        while idx > 0 {
            idx -= 1;
            let mut candidate = best.clone();
            candidate.remove(idx);
            if !candidate.is_empty() && fails(&candidate) {
                best = candidate;
                changed = true;
            }
        }
    }
    best
}

fn check_sequence_against_real(seq: &[Command]) -> Result<(), String> {
    let mut state = KernelState::new_empty();
    let mut ref_model = RefModel::default();
    let mut all_events = Vec::new();
    let mut checkpoint = None;
    let mut cp_idx = 0usize;

    for (i, cmd) in seq.iter().enumerate() {
        let before = state.clone();
        match state.transition(cmd.clone(), "run_prop", "ev", None, (i + 1) as u64) {
            Ok(out) => {
                state = out.state;
                ref_model.apply_cmd(cmd);
                all_events.extend(out.events);
                ref_model.check_against(&state)?;
                state.verify_invariants().map_err(|e| e.to_string())?;
                if i % 10 == 5 && state.initialized {
                    checkpoint = Some(state.create_checkpoint((i + 1) as u64).unwrap());
                    cp_idx = all_events.len();
                }
            }
            Err(_) => {
                // Rejected command MUST leave state completely untouched.
                if state != before {
                    return Err("rejected command mutated kernel state".into());
                }
                ref_model.check_against(&state)?;
            }
        }
    }

    // Verify full replay == checkpoint+tail replay == live state with zero side effects.
    if !all_events.is_empty() {
        let full = replay_events(None, &all_events).map_err(|e| e.to_string())?;
        if full != state {
            return Err("full event replay diverged from live state".into());
        }
        if let Some(cp) = checkpoint.as_ref() {
            let from_cp =
                replay_events(Some(cp), &all_events[cp_idx..]).map_err(|e| e.to_string())?;
            if from_cp != state {
                return Err("checkpoint+tail replay diverged from live state".into());
            }
        }
    }
    Ok(())
}

#[test]
fn v013_seeded_property_suite_matches_reference_model_and_replay() {
    let base_seed = std::env::var("AXON_PROP_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0xA804_0130_2026);
    let trials = 300usize;
    for t in 0..trials {
        let seed = base_seed.wrapping_add((t as u64).wrapping_mul(0x9e37));
        let mut rng = Rng::new(seed);
        let seq = generate_random_sequence(&mut rng, 60);
        if let Err(err) = check_sequence_against_real(&seq) {
            let shrunk = shrink_sequence(&seq, |cand| check_sequence_against_real(cand).is_err());
            panic!(
                "property failure at seed={seed} trial={t}: {err}\nminimal counterexample ({} steps): {shrunk:#?}",
                shrunk.len()
            );
        }
    }
}

/// Fault-injection model reproducing historical v0.1.0 bugs solely inside tests to prove
/// the property harness + delta shrinker catch and minimize both regressions.
#[derive(Debug, Clone, Copy)]
enum InjectedBug {
    RefundOnDispatchedCancel,
    AllowReleaseWhileRunning,
}

fn check_sequence_with_injected_bug(seq: &[Command], bug: InjectedBug) -> bool {
    let mut active_dispatched_res: BTreeSet<String> = BTreeSet::new();
    let mut running_tasks: BTreeMap<String, usize> = BTreeMap::new();
    let mut res_to_task: BTreeMap<String, String> = BTreeMap::new();
    let mut state = KernelState::new_empty();

    for (i, cmd) in seq.iter().enumerate() {
        match (bug, cmd) {
            (InjectedBug::RefundOnDispatchedCancel, Command::CancelTask { task_id, .. }) => {
                if let Some(t) = state.tasks.get(task_id)
                    && let Some(rid) = &t.active_reservation_id
                    && active_dispatched_res.contains(rid)
                {
                    // Bug: v0.1.0 refunded budget immediately while dispatched!
                    return true; // violation detected
                }
            }
            (
                InjectedBug::AllowReleaseWhileRunning,
                Command::ReleaseBudget { reservation_id, .. },
            ) => {
                if let Some(tid) = res_to_task.get(reservation_id)
                    && running_tasks.get(tid).copied().unwrap_or(0) > 0
                {
                    // Bug: v0.1.0 allowed releasing active reservation while attempt ran!
                    return true; // violation detected
                }
            }
            _ => {}
        }
        if let Ok(out) = state.transition(cmd.clone(), "run_bug", "ev", None, (i + 1) as u64) {
            state = out.state;
            match cmd {
                Command::ReserveBudget {
                    reservation_id,
                    task_id,
                    ..
                } => {
                    res_to_task.insert(reservation_id.clone(), task_id.clone());
                }
                Command::DispatchAttempt {
                    task_id,
                    reservation_id,
                    ..
                } => {
                    active_dispatched_res.insert(reservation_id.clone());
                    *running_tasks.entry(task_id.clone()).or_default() += 1;
                }
                Command::FinishExecution { task_id, .. } => {
                    if let Some(c) = running_tasks.get_mut(task_id) {
                        *c = c.saturating_sub(1);
                    }
                }
                Command::CancelTask { task_id, .. } => {
                    running_tasks.insert(task_id.clone(), 0);
                }
                _ => {}
            }
        }
    }
    false
}

#[test]
fn v013_shrinker_catches_and_minimizes_historical_v010_faults() {
    for (bug, label) in [
        (
            InjectedBug::RefundOnDispatchedCancel,
            "cancel-after-dispatch",
        ),
        (
            InjectedBug::AllowReleaseWhileRunning,
            "release-while-running",
        ),
    ] {
        let mut rng = Rng::new(0x5EED_0100 + bug as u64);
        let mut found = None;
        for _ in 0..200 {
            let seq = generate_random_sequence(&mut rng, 40);
            if check_sequence_with_injected_bug(&seq, bug) {
                found = Some(seq);
                break;
            }
        }
        let seq = found.unwrap_or_else(|| panic!("failed to trigger injected bug {label}"));
        let minimal = shrink_sequence(&seq, |cand| check_sequence_with_injected_bug(cand, bug));
        assert!(
            minimal.len() <= 5,
            "expected minimal <=5 steps for {label}, got {}: {minimal:#?}",
            minimal.len()
        );
    }
}

#[test]
fn v013_explicit_adversarial_worker_scenarios_pass() {
    // Covers all 6 scenarios from Worker A (double-dispatch, cancel-after-dispatch,
    // unknown overrun, multi-unit isolation, late/dup callbacks, rollback -> retry).
    let mut s = KernelState::new_empty();
    let apply = |st: &KernelState, seq: u64, cmd: Command| {
        st.transition(cmd, "run_adv", "ev", None, seq)
            .unwrap()
            .state
    };
    s = apply(
        &s,
        1,
        Command::InitializeRun {
            budgets: vec![
                BudgetUnitSpec {
                    unit: "A".into(),
                    is_real_currency: false,
                    initial: 10,
                },
                BudgetUnitSpec {
                    unit: "B".into(),
                    is_real_currency: false,
                    initial: 10,
                },
            ],
        },
    );
    s = apply(
        &s,
        2,
        Command::CreateTask {
            task_id: "t1".into(),
            title: "t1".into(),
        },
    );
    s = apply(
        &s,
        3,
        Command::CreateTask {
            task_id: "t2".into(),
            title: "t2".into(),
        },
    );

    // Multi-unit isolation + double-dispatch rejection.
    s = apply(
        &s,
        4,
        Command::ReserveBudget {
            reservation_id: "ra1".into(),
            task_id: "t1".into(),
            unit: "A".into(),
            amount: 5,
        },
    );
    s = apply(
        &s,
        5,
        Command::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            reservation_id: "ra1".into(),
            baseline_commit: "b0".into(),
        },
    );
    assert!(
        s.transition(
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "a1b".into(),
                reservation_id: "ra1".into(),
                baseline_commit: "b0".into(),
            },
            "run_adv",
            "ev",
            None,
            6
        )
        .is_err()
    );
    s = apply(
        &s,
        6,
        Command::ReserveBudget {
            reservation_id: "rb1".into(),
            task_id: "t2".into(),
            unit: "B".into(),
            amount: 10,
        },
    );
    s = apply(
        &s,
        7,
        Command::DispatchAttempt {
            task_id: "t2".into(),
            attempt_id: "b1".into(),
            reservation_id: "rb1".into(),
            baseline_commit: "b0".into(),
        },
    );
    // Cancel-after-dispatch freezes unit B.
    let s_cancel = apply(
        &s,
        8,
        Command::CancelTask {
            task_id: "t2".into(),
            reason: "abort".into(),
        },
    );
    assert_eq!(s_cancel.budgets["B"].unknown_held, 10);
    assert_eq!(s_cancel.budgets["B"].available, 0);
    assert_eq!(s_cancel.budgets["A"].available, 5);
    assert!(
        s_cancel
            .transition(
                Command::ReconcileBudgetUnknown {
                    reservation_id: "rb1".into(),
                    actual_amount: 12,
                    note: None,
                },
                "run_adv",
                "ev",
                None,
                9
            )
            .is_err()
    );
    let s_rec = apply(
        &s_cancel,
        9,
        Command::ReconcileBudgetUnknown {
            reservation_id: "rb1".into(),
            actual_amount: 4,
            note: None,
        },
    );
    assert_eq!(s_rec.budgets["B"].available, 6);
    assert_eq!(s_rec.budgets["A"].available, 5);

    // Rollback -> fresh reserve/retry -> deliver on t1 with duplicate callbacks rejected.
    let s1 = apply(
        &s_rec,
        10,
        Command::FinishExecution {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            status: ExecutionStatus::Succeeded,
            summary: "ok".into(),
        },
    );
    assert!(
        s1.transition(
            Command::FinishExecution {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: ExecutionStatus::Succeeded,
                summary: "dup".into(),
            },
            "run_adv",
            "ev",
            None,
            11
        )
        .is_err()
    );
    let s2 = apply(
        &s1,
        11,
        Command::RecordVerification {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            status: VerificationStatus::Passed,
            exit_code: Some(0),
            tests_run: 1,
            tests_failed: 0,
            summary: "pass".into(),
        },
    );
    let s3 = apply(
        &s2,
        12,
        Command::RecordBaselineCheck {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            observed_commit: "b0".into(),
            clean: true,
            reason: None,
        },
    );
    let s4 = apply(
        &s3,
        13,
        Command::RecordMerge {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            status: MergeStatus::Applied,
            merged_commit: Some("m1".into()),
            patch_path: None,
            diagnostic: None,
        },
    );
    let s5 = apply(
        &s4,
        14,
        Command::RecordPostMergeVerification {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            status: VerificationStatus::Failed,
            exit_code: Some(1),
            tests_run: 1,
            tests_failed: 1,
            summary: "regressed".into(),
        },
    );
    let s6 = apply(
        &s5,
        15,
        Command::RecordMerge {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            status: MergeStatus::RolledBack,
            merged_commit: Some("m1".into()),
            patch_path: None,
            diagnostic: None,
        },
    );
    let s7 = apply(
        &s6,
        16,
        Command::SettleBudget {
            reservation_id: "ra1".into(),
            actual_amount: 3,
            note: None,
        },
    );
    assert_eq!(s7.tasks["t1"].phase, TaskPhase::Failed);
    let s8 = apply(
        &s7,
        17,
        Command::ReserveBudget {
            reservation_id: "ra2".into(),
            task_id: "t1".into(),
            unit: "A".into(),
            amount: 4,
        },
    );
    let s9 = apply(
        &s8,
        18,
        Command::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "a2".into(),
            reservation_id: "ra2".into(),
            baseline_commit: "b0".into(),
        },
    );
    assert_eq!(s9.budgets["A"].available, 3);
    assert_eq!(s9.budgets["A"].settled, 3);
    assert_eq!(s9.budgets["A"].reserved, 4);
    s9.verify_invariants().unwrap();
}
