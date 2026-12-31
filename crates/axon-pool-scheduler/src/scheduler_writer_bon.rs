//! Bounded parallel `writer` Best-of-N (`N <= 3`) with isolated per-candidate worktrees
//! and strict `run_verify` winner selection + loser cancellation/cleanup.

#[path = "scheduler_writer_bon_judge.rs"]
pub mod judge;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use serde::Serialize;

use crate::scheduler::{
    AdmissionCheck, DispatchBudgetSpec, DispatchReceipt, PoolScheduler, WriterDispatchRequest,
    WriterPermits, wall_now_ms,
};
use axon_pool_transport::PoolError;
use axon_pool_transport::config::CostTier;
use axon_pool_worktree::worktree::{IsolatedWorktree, WorktreeChangeReport};

pub use judge::{BonPairRecord, WriterBonStrategy};

/// Hard upper bound on parallel writer Best-of-N candidates.
pub const HARD_MAX_WRITER_BEST_OF_N: usize = 3;
const MAX_JUDGE_PASSING: usize = 2;

/// Admission plan for bounded parallel writer Best-of-N execution.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WriterBestOfNPlan {
    pub requested_n: usize,
    pub effective_n: usize,
    pub degraded_to_single: bool,
    pub reason: String,
    pub max_cost_tier: CostTier,
}

/// Per-candidate outcome summary recorded inside [`WriterBestOfNResult`].
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WriterBestOfNAttempt {
    pub request_id: String,
    pub slot_id: Option<String>,
    pub won: bool,
    pub cancelled: bool,
    pub verify_passed: Option<bool>,
    pub error: Option<String>,
    pub worktree_retained: bool,
}

/// Aggregated result of a bounded parallel writer Best-of-N dispatch.
#[derive(Debug)]
pub struct WriterBestOfNResult {
    pub plan: WriterBestOfNPlan,
    pub winner_receipt: Option<DispatchReceipt>,
    pub winner_report: Option<WorktreeChangeReport>,
    pub winner_worktree: Option<IsolatedWorktree>,
    pub attempts: Vec<WriterBestOfNAttempt>,
    pub bon_pair: Option<BonPairRecord>,
}

type CandThreadOut = (
    WriterBestOfNAttempt,
    Option<(DispatchReceipt, WorktreeChangeReport, IsolatedWorktree)>,
);

impl PoolScheduler {
    /// Plan bounded parallel writer Best-of-N (`N <= 3`) without reserving permits or creating worktrees.
    pub fn plan_writer_best_of_n(
        &self,
        req: &WriterDispatchRequest,
        now_ms: u64,
    ) -> Result<WriterBestOfNPlan, PoolError> {
        if req.best_of_n == 0 || req.best_of_n > HARD_MAX_WRITER_BEST_OF_N {
            return Err(PoolError::InvalidRequest(format!(
                "best_of_n={} out of bounds (must be in 1..={HARD_MAX_WRITER_BEST_OF_N})",
                req.best_of_n
            )));
        }
        let max_cost_tier = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let capped_n = req
            .best_of_n
            .min(self.config.policy.max_best_of_n)
            .min(HARD_MAX_WRITER_BEST_OF_N);
        if capped_n <= 1 {
            let (degraded, reason) = if req.best_of_n <= 1 {
                (false, "single_writer_dispatch")
            } else {
                (true, "writer_best_of_n_capped_by_policy")
            };
            return Ok(WriterBestOfNPlan {
                requested_n: req.best_of_n,
                effective_n: 1,
                degraded_to_single: degraded,
                reason: reason.to_string(),
                max_cost_tier,
            });
        }
        let has_verify = req
            .verify_command
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if !has_verify {
            return Ok(WriterBestOfNPlan {
                requested_n: req.best_of_n,
                effective_n: 1,
                degraded_to_single: true,
                reason: "writer_best_of_n_requires_verify_command".to_string(),
                max_cost_tier,
            });
        }

        let hg = self.host_guard_status();
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let probes = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();
        let cap = self.evaluate_writer_admission_capacity(
            req,
            now_ms,
            &health,
            &probes,
            hg.effective_cli_concurrency,
        );
        let free_global = hg
            .effective_global_concurrency
            .saturating_sub(self.global_limiter.in_flight());
        let free_writer = hg
            .effective_writer_concurrency
            .saturating_sub(self.writer_limiter.in_flight());
        let avail_slots = cap
            .effective_free_total
            .min(free_global)
            .min(free_writer);
        if cap.possible_total == 0 {
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy writer-capable endpoint or CLI account within max_cost_tier={}",
                max_cost_tier.as_str()
            )));
        }

        let slot_capped = capped_n.min(avail_slots.max(1));
        let (budget_capped, budget_limited) = self.writer_bon_budget_cap(req, slot_capped)?;
        let effective_n = budget_capped.max(1);
        let (degraded, reason) = if effective_n == 1 {
            if avail_slots < 2 {
                (true, "writer_best_of_n_degraded_insufficient_slots")
            } else {
                (true, "writer_best_of_n_degraded_insufficient_budget")
            }
        } else if effective_n < capped_n {
            if budget_limited {
                (false, "writer_best_of_n_reduced_budget")
            } else {
                (false, "writer_best_of_n_reduced_slots")
            }
        } else {
            (false, "writer_best_of_n_active")
        };

        Ok(WriterBestOfNPlan {
            requested_n: req.best_of_n,
            effective_n,
            degraded_to_single: degraded,
            reason: reason.to_string(),
            max_cost_tier,
        })
    }

    fn writer_bon_budget_cap(
        &self,
        req: &WriterDispatchRequest,
        target_n: usize,
    ) -> Result<(usize, bool), PoolError> {
        let Some(spec) = req.budget.as_ref() else {
            return Ok((target_n, false));
        };
        let (available, unknown_pending) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let mut avail = spec.initial_budget;
            let mut unk = 0u64;
            if let Ok(rows) = ledger.store().query_budget_rows(&spec.run_id)
                && let Some(row) = rows.iter().find(|r| r.unit == spec.budget_unit)
            {
                avail = row.available;
                unk = row.unknown_pending_count;
            }
            (avail, unk)
        };
        if available < spec.reserve_amount {
            return Err(PoolError::NoEligibleEndpoint(
                "insufficient budget for even single writer reservation".into(),
            ));
        }
        if unknown_pending > 0 {
            return Ok((1, true));
        }
        let affordable = (available / spec.reserve_amount.max(1)) as usize;
        if affordable < target_n {
            Ok((affordable.max(1), true))
        } else {
            Ok((target_n, false))
        }
    }

    /// Execute bounded parallel writer Best-of-N (`N <= 3`), creating one isolated worktree per
    /// candidate. Only the first candidate passing `run_verify` retains its worktree; all losing,
    /// failed, or cancelled candidate worktrees are immediately cleaned up.
    pub fn dispatch_writer_best_of_n(
        &self,
        req: &WriterDispatchRequest,
        repo_root: &Path,
        worktree_base_dir: &Path,
        overlay_uncommitted: bool,
        cancel: &AtomicBool,
    ) -> Result<WriterBestOfNResult, PoolError> {
        let now_ms = wall_now_ms();
        let mut plan = self.plan_writer_best_of_n(req, now_ms)?;
        let mut permits: Vec<WriterPermits<'_>> = Vec::with_capacity(plan.effective_n);
        for _ in 0..plan.effective_n {
            match self.try_reserve_writer_permit(req, now_ms) {
                Ok(p) => permits.push(p),
                Err(AdmissionCheck::PermanentUnavailable(msg)) if permits.is_empty() => {
                    return Err(PoolError::NoEligibleEndpoint(msg));
                }
                Err(_) => break,
            }
        }
        if permits.is_empty() {
            return Err(PoolError::NoEligibleEndpoint(
                "no idle writer permit available for best-of-n".into(),
            ));
        }
        if permits.len() < plan.effective_n {
            plan.effective_n = permits.len();
            if plan.effective_n == 1 {
                plan.degraded_to_single = true;
            }
            plan.reason = "writer_best_of_n_reduced_permits".to_string();
        }

        let group_cancel = AtomicBool::new(cancel.load(Ordering::Acquire));
        let verified_count = AtomicUsize::new(0);
        let require_verify = plan.requested_n > 1
            && req
                .verify_command
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
        let strategy = if plan.effective_n >= 2 {
            req.bon_strategy
        } else {
            WriterBonStrategy::FirstPass
        };
        let max_passing = match strategy {
            WriterBonStrategy::FirstPass => 1,
            WriterBonStrategy::VerifyAndJudge => MAX_JUDGE_PASSING.min(plan.effective_n),
        };
        let multi = plan.effective_n >= 2;
        let run_root = repo_root.to_path_buf();
        let wt_base = worktree_base_dir.to_path_buf();

        let outcomes: Vec<CandThreadOut> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(permits.len());
            for (idx, permit) in permits.into_iter().enumerate() {
                let cand_req = build_writer_bon_candidate_request(req, multi, idx);
                let rr = &run_root;
                let wb = &wt_base;
                let gc = &group_cancel;
                let vc = &verified_count;
                handles.push(scope.spawn(move || {
                    self.run_writer_bon_candidate(
                        cand_req,
                        permit,
                        rr,
                        wb,
                        overlay_uncommitted,
                        require_verify,
                        max_passing,
                        gc,
                        vc,
                    )
                }));
            }
            handles
                .into_iter()
                .map(|h| match h.join() {
                    Ok(out) => out,
                    Err(_) => (
                        WriterBestOfNAttempt {
                            request_id: String::new(),
                            slot_id: None,
                            won: false,
                            cancelled: false,
                            verify_passed: None,
                            error: Some("candidate_thread_panicked".to_string()),
                            worktree_retained: false,
                        },
                        None,
                    ),
                })
                .collect()
        });

        let mut attempts = Vec::with_capacity(outcomes.len());
        let mut passed: Vec<(DispatchReceipt, WorktreeChangeReport, IsolatedWorktree)> = Vec::new();
        for (att, maybe_win) in outcomes {
            if let Some(triple) = maybe_win {
                passed.push(triple);
            }
            attempts.push(att);
        }

        let (winner_receipt, winner_report, winner_worktree, bon_pair) = self
            .select_bon_winner(req, strategy, passed, &mut attempts, cancel);

        Ok(WriterBestOfNResult {
            plan,
            winner_receipt,
            winner_report,
            winner_worktree,
            attempts,
            bon_pair,
        })
    }

    fn select_bon_winner(
        &self,
        req: &WriterDispatchRequest,
        strategy: WriterBonStrategy,
        mut passed: Vec<(DispatchReceipt, WorktreeChangeReport, IsolatedWorktree)>,
        attempts: &mut [WriterBestOfNAttempt],
        cancel: &AtomicBool,
    ) -> (
        Option<DispatchReceipt>,
        Option<WorktreeChangeReport>,
        Option<IsolatedWorktree>,
        Option<BonPairRecord>,
    ) {
        if passed.is_empty() {
            return (None, None, None, None);
        }
        if passed.len() == 1 {
            let (win_r, win_rep, mut win_wt) = passed.remove(0);
            let _ = win_wt.mark_retained_completed();
            let diff_lines = judge::count_diff_changed_lines(&judge::redacted_worktree_diff(&win_wt));
            let reason = if strategy == WriterBonStrategy::VerifyAndJudge {
                "single_verified_candidate"
            } else {
                "first_pass_verified"
            };
            let bon_pair = attempts
                .iter()
                .find(|a| a.request_id != win_r.request_id)
                .map(|loser| judge::build_bon_pair_from_attempt(strategy, &win_r, diff_lines, loser, reason.to_string()));
            return (Some(win_r), Some(win_rep), Some(win_wt), bon_pair);
        }

        let (r_b, rep_b, wt_b) = passed.remove(1);
        let (r_a, rep_a, wt_a) = passed.remove(0);
        for (_, _, extra_wt) in passed {
            extra_wt.cleanup();
        }
        let diff_a = judge::redacted_worktree_diff(&wt_a);
        let diff_b = judge::redacted_worktree_diff(&wt_b);
        let (pick_b, reason) =
            judge::judge_two_verified_candidates(self, req, &r_a, &diff_a, &r_b, &diff_b, cancel);
        let (win_r, win_rep, mut win_wt, win_lines, lose_r, lose_wt) = if pick_b {
            (r_b, rep_b, wt_b, judge::count_diff_changed_lines(&diff_b), r_a, wt_a)
        } else {
            (r_a, rep_a, wt_a, judge::count_diff_changed_lines(&diff_a), r_b, wt_b)
        };
        lose_wt.cleanup();
        let _ = win_wt.mark_retained_completed();
        for att in attempts.iter_mut() {
            if att.request_id == win_r.request_id {
                att.won = true;
                att.worktree_retained = true;
                att.error = None;
            } else if att.request_id == lose_r.request_id {
                att.won = false;
                att.worktree_retained = false;
                att.error = Some("lost_s_star_judge".to_string());
            }
        }
        let bon_pair = Some(judge::build_bon_pair_from_verified(
            strategy, &win_r, win_lines, &lose_r, reason,
        ));
        (Some(win_r), Some(win_rep), Some(win_wt), bon_pair)
    }

    #[allow(clippy::too_many_arguments)]
    fn run_writer_bon_candidate(
        &self,
        cand_req: WriterDispatchRequest,
        permit: WriterPermits<'_>,
        repo_root: &Path,
        worktree_base_dir: &Path,
        overlay_uncommitted: bool,
        require_verify: bool,
        max_passing: usize,
        group_cancel: &AtomicBool,
        verified_count: &AtomicUsize,
    ) -> CandThreadOut {
        let req_id = cand_req.request_id.clone();
        if group_cancel.load(Ordering::Acquire) {
            drop(permit);
            return (cancelled_attempt(req_id, None), None);
        }
        let wt_t0 = Instant::now();
        let ltask = cand_req
            .effective_logical_task_id()
            .unwrap_or(&req_id)
            .to_string();
        let run_id = cand_req.budget.as_ref().map(|b| b.run_id.as_str());
        let wt_res = IsolatedWorktree::create_for_attempt_with_overlay(
            repo_root,
            worktree_base_dir,
            &cand_req.owned_files,
            &ltask,
            &req_id,
            run_id,
            None,
            None,
            wall_now_ms(),
            overlay_uncommitted,
        );
        let mut wt = match wt_res {
            Ok(w) => w,
            Err(e) => {
                drop(permit);
                return (failed_attempt(req_id, None, None, e.to_string()), None);
            }
        };
        if group_cancel.load(Ordering::Acquire) {
            wt.cleanup();
            drop(permit);
            return (cancelled_attempt(req_id, None), None);
        }
        let worktree_ms = wt_t0.elapsed().as_millis() as u64;
        let _ = wt.mark_dispatched(None);

        let receipt = match self.dispatch_writer_with_permits(
            &cand_req,
            wt.worktree_path(),
            wt.base_head(),
            worktree_ms,
            permit,
            0,
            group_cancel,
        ) {
            Ok(r) => r,
            Err(PoolError::Cancelled) => {
                wt.cleanup();
                return (cancelled_attempt(req_id, None), None);
            }
            Err(e) => {
                wt.cleanup();
                return (failed_attempt(req_id, None, None, e.to_string()), None);
            }
        };

        let slot_id = Some(receipt.slot_id.clone());
        finalize_writer_bon_candidate(
            req_id,
            slot_id,
            receipt,
            wt,
            &cand_req.owned_files,
            require_verify,
            max_passing,
            group_cancel,
            verified_count,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn finalize_writer_bon_candidate(
    req_id: String,
    slot_id: Option<String>,
    receipt: DispatchReceipt,
    wt: IsolatedWorktree,
    owned_files: &[String],
    require_verify: bool,
    max_passing: usize,
    group_cancel: &AtomicBool,
    verified_count: &AtomicUsize,
) -> CandThreadOut {
    let verify_ok = if require_verify {
        receipt.verify_passed == Some(true)
    } else {
        receipt.verify_passed != Some(false)
    };
    if !verify_ok {
        let vp = receipt.verify_passed;
        wt.cleanup();
        return (
            failed_attempt(
                req_id,
                slot_id,
                vp,
                format!("verify_command did not pass (verify_passed={vp:?})"),
            ),
            None,
        );
    }
    let report = match wt.inspect_changes(owned_files) {
        Ok(rep) => rep,
        Err(e) => {
            let vp = receipt.verify_passed;
            wt.cleanup();
            return (failed_attempt(req_id, slot_id, vp, e.to_string()), None);
        }
    };
    let slot_num = verified_count.fetch_add(1, Ordering::AcqRel) + 1;
    if slot_num <= max_passing {
        if slot_num >= max_passing {
            group_cancel.store(true, Ordering::Release);
        }
        let attempt = WriterBestOfNAttempt {
            request_id: req_id,
            slot_id,
            won: slot_num == 1 && max_passing == 1,
            cancelled: false,
            verify_passed: receipt.verify_passed,
            error: None,
            worktree_retained: slot_num == 1 && max_passing == 1,
        };
        (attempt, Some((receipt, report, wt)))
    } else {
        wt.cleanup();
        let attempt = WriterBestOfNAttempt {
            request_id: req_id,
            slot_id,
            won: false,
            cancelled: true,
            verify_passed: receipt.verify_passed,
            error: Some("lost_best_of_n_race".to_string()),
            worktree_retained: false,
        };
        (attempt, None)
    }
}

fn build_writer_bon_candidate_request(
    req: &WriterDispatchRequest,
    multi: bool,
    idx: usize,
) -> WriterDispatchRequest {
    let mut cand = req.clone();
    cand.best_of_n = 1;
    if multi {
        let rid = format!("{}_bon{}", req.request_id, idx + 1);
        cand.request_id = rid.clone();
        if let Some(ref mut b) = cand.budget {
            let mut nb = DispatchBudgetSpec::logical_default(&rid);
            nb.logical_task_id = b.logical_task_id.clone();
            nb.run_id = b.run_id.clone();
            cand.budget = Some(nb);
        }
    }
    cand
}

fn cancelled_attempt(request_id: String, slot_id: Option<String>) -> WriterBestOfNAttempt {
    WriterBestOfNAttempt {
        request_id,
        slot_id,
        won: false,
        cancelled: true,
        verify_passed: None,
        error: Some("cancelled".to_string()),
        worktree_retained: false,
    }
}

fn failed_attempt(
    request_id: String,
    slot_id: Option<String>,
    verify_passed: Option<bool>,
    error: String,
) -> WriterBestOfNAttempt {
    WriterBestOfNAttempt {
        request_id,
        slot_id,
        won: false,
        cancelled: false,
        verify_passed,
        error: Some(error),
        worktree_retained: false,
    }
}
