//! Seeded kernel state-machine replay verification for `axon compare`.

use axon_core::{
    BudgetUnitSpec, Command as CoreCommand, EventEnvelope, ExecutionStatus, KernelState,
    MergeStatus, VerificationStatus, replay_events,
};

use super::{SeededReplaySummary, SoakError};

struct ReplayDriver {
    run_id: String,
    state: KernelState,
    events: Vec<EventEnvelope>,
    ts: u64,
    rng: u64,
}

impl ReplayDriver {
    fn new(seed: u64) -> Self {
        let rng = if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        };
        Self {
            run_id: format!("cmp_{seed}"),
            state: KernelState::new_empty(),
            events: Vec::new(),
            ts: 1_000,
            rng,
        }
    }

    fn next_u64(&mut self) -> u64 {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.rng
    }

    fn step(&mut self, cmd: CoreCommand) -> Result<(), SoakError> {
        self.ts += 10;
        let out = self
            .state
            .transition(cmd, &self.run_id, "ev", None, self.ts)?;
        self.events.extend(out.events);
        self.state = out.state;
        Ok(())
    }

    fn dispatch_and_verify_task(
        &mut self,
        idx: usize,
        per_reserve: u64,
    ) -> Result<bool, SoakError> {
        let tid = format!("t-{idx}");
        let rid = format!("r-{idx}");
        let aid = format!("a-{idx}");
        self.step(CoreCommand::CreateTask {
            task_id: tid.clone(),
            title: format!("Synthetic {idx}"),
        })?;
        if self.state.budgets["offline_units"].available < per_reserve {
            return Ok(false);
        }
        self.step(CoreCommand::ReserveBudget {
            reservation_id: rid.clone(),
            task_id: tid.clone(),
            unit: "offline_units".into(),
            amount: per_reserve,
        })?;
        self.step(CoreCommand::DispatchAttempt {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            reservation_id: rid,
            baseline_commit: "base0".into(),
        })?;
        self.step(CoreCommand::FinishExecution {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            status: ExecutionStatus::Succeeded,
            summary: "ok".into(),
        })?;
        self.step(CoreCommand::RecordVerification {
            task_id: tid,
            attempt_id: aid,
            status: VerificationStatus::Passed,
            exit_code: Some(0),
            tests_run: 2,
            tests_failed: 0,
            summary: "ok".into(),
        })?;
        Ok(true)
    }

    fn merge_deliver_and_settle_task(
        &mut self,
        idx: usize,
        per_reserve: u64,
    ) -> Result<(), SoakError> {
        let tid = format!("t-{idx}");
        let rid = format!("r-{idx}");
        let aid = format!("a-{idx}");
        self.step(CoreCommand::RecordBaselineCheck {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            observed_commit: "base0".into(),
            clean: true,
            reason: None,
        })?;
        self.step(CoreCommand::RecordMerge {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            status: MergeStatus::Applied,
            merged_commit: Some(format!("merge-{idx}")),
            patch_path: None,
            diagnostic: None,
        })?;
        self.step(CoreCommand::RecordPostMergeVerification {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            status: VerificationStatus::Passed,
            exit_code: Some(0),
            tests_run: 2,
            tests_failed: 0,
            summary: "ok".into(),
        })?;
        self.step(CoreCommand::RecordDelivery {
            task_id: tid,
            attempt_id: aid,
        })?;
        let actual = self.next_u64() % (per_reserve + 1);
        self.step(CoreCommand::SettleBudget {
            reservation_id: rid,
            actual_amount: actual,
            note: None,
        })
    }
}

pub(super) fn run_seeded_state_machine_replay(
    seed: u64,
    budget: u64,
    concurrency: usize,
) -> Result<SeededReplaySummary, SoakError> {
    let mut driver = ReplayDriver::new(seed);
    driver.step(CoreCommand::InitializeRun {
        budgets: vec![BudgetUnitSpec {
            unit: "offline_units".into(),
            is_real_currency: false,
            initial: budget,
        }],
    })?;

    let task_count = concurrency.clamp(1, 6);
    let per_reserve = (budget / (task_count as u64 * 2)).max(1);
    let mut completed = 0usize;
    for i in 0..task_count {
        if !driver.dispatch_and_verify_task(i, per_reserve)? {
            break;
        }
        driver.merge_deliver_and_settle_task(i, per_reserve)?;
        completed += 1;
    }

    let replayed = replay_events(None, &driver.events)?;
    let state_sha256 = driver.state.state_hash()?;
    let replay_matches = state_sha256 == replayed.state_hash()?;
    let conservation_ok = driver.state.verify_invariants().is_ok();

    Ok(SeededReplaySummary {
        seed,
        budget,
        concurrency,
        tasks_completed: completed,
        events_applied: driver.events.len(),
        state_sha256,
        replay_matches,
        conservation_ok,
    })
}
