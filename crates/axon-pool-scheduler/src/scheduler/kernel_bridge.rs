use super::*;

pub(crate) fn reserve_kernel_attempt(
    ledger: &mut PoolLedger,
    spec: &DispatchBudgetSpec,
    attempt_id: &str,
    ts_ms: u64,
) -> Result<ActiveKernelAttempt, PoolError> {
    let store = ledger.store_mut();
    if !store.has_run(&spec.run_id)? {
        store.execute_command(
            &spec.run_id,
            Some(&format!("init-{}", spec.run_id)),
            ts_ms,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: spec.budget_unit.clone(),
                    is_real_currency: spec.is_real_currency,
                    initial: spec.initial_budget,
                }],
            },
        )?;
    }
    let existing_events = store.load_events(&spec.run_id, 0)?;
    let replay_state = axon_core::replay_events(None, &existing_events)
        .map_err(|e| PoolError::Daemon(format!("replay before reserve failed: {e}")))?;
    if !replay_state.tasks.contains_key(&spec.task_id) {
        let title = format!("pool task {}", spec.logical_task_id);
        store.execute_command(
            &spec.run_id,
            Some(&format!("task-{}", spec.task_id)),
            ts_ms,
            Command::CreateTask {
                task_id: spec.task_id.clone(),
                title,
            },
        )?;
    }
    let res_id = format!("res_{attempt_id}");
    store.execute_command(
        &spec.run_id,
        Some(&format!("res-{attempt_id}")),
        ts_ms,
        Command::ReserveBudget {
            reservation_id: res_id.clone(),
            task_id: spec.task_id.clone(),
            unit: spec.budget_unit.clone(),
            amount: spec.reserve_amount,
        },
    )?;
    store.execute_command(
        &spec.run_id,
        Some(&format!("disp-{attempt_id}")),
        ts_ms,
        Command::DispatchAttempt {
            task_id: spec.task_id.clone(),
            attempt_id: attempt_id.to_string(),
            reservation_id: res_id.clone(),
            baseline_commit: "pool-readonly".to_string(),
        },
    )?;
    Ok(ActiveKernelAttempt {
        run_id: spec.run_id.clone(),
        logical_task_id: spec.logical_task_id.clone(),
        task_id: spec.task_id.clone(),
        attempt_id: attempt_id.to_string(),
        reservation_id: res_id,
        budget_unit: spec.budget_unit.clone(),
        reserve_amount: spec.reserve_amount,
        dispatched_at_ms: ts_ms,
    })
}

pub(crate) fn release_kernel_attempt(
    ledger: &mut PoolLedger,
    ka: &ActiveKernelAttempt,
    reason: &str,
    ts_ms: u64,
) -> Result<(), PoolError> {
    let ts = ts_ms.max(ka.dispatched_at_ms);
    let store = ledger.store_mut();
    let _ = store.execute_command(
        &ka.run_id,
        Some(&format!("fin-rel-{}", ka.attempt_id)),
        ts,
        Command::FinishExecution {
            task_id: ka.task_id.clone(),
            attempt_id: ka.attempt_id.clone(),
            status: ExecutionStatus::Failed,
            summary: reason.to_string(),
        },
    )?;
    let _ = store.execute_command(
        &ka.run_id,
        Some(&format!("set0-{}", ka.attempt_id)),
        ts,
        Command::SettleBudget {
            reservation_id: ka.reservation_id.clone(),
            actual_amount: 0,
            note: Some(reason.to_string()),
        },
    )?;
    let _ = store.save_checkpoint(&ka.run_id, ts);
    let _ = store.checkpoint_wal();
    Ok(())
}

pub(crate) fn finalize_kernel_attempt(
    ledger: &mut PoolLedger,
    ka: &ActiveKernelAttempt,
    exec_status: ExecutionStatus,
    cost_unit: Option<&str>,
    cost_amount: Option<u64>,
    summary: &str,
    ts_ms: u64,
) -> Result<(), PoolError> {
    let ts = ts_ms.max(ka.dispatched_at_ms);
    let store = ledger.store_mut();
    let fin_out = store.execute_command(
        &ka.run_id,
        Some(&format!("fin-{}", ka.attempt_id)),
        ts,
        Command::FinishExecution {
            task_id: ka.task_id.clone(),
            attempt_id: ka.attempt_id.clone(),
            status: exec_status,
            summary: summary.to_string(),
        },
    )?;
    let available = fin_out
        .state
        .budgets
        .get(&ka.budget_unit)
        .map_or(0, |b| b.available);
    let capacity = ka.reserve_amount.saturating_add(available);
    match (cost_unit, cost_amount) {
        (Some(unit), Some(amount)) if unit == ka.budget_unit && amount <= capacity => {
            store.execute_command(
                &ka.run_id,
                Some(&format!("set-{}", ka.attempt_id)),
                ts,
                Command::SettleBudget {
                    reservation_id: ka.reservation_id.clone(),
                    actual_amount: amount,
                    note: Some(summary.to_string()),
                },
            )?;
        }
        (Some(unit), Some(amount)) if unit != ka.budget_unit => {
            store.execute_command(
                &ka.run_id,
                Some(&format!("unk-{}", ka.attempt_id)),
                ts,
                Command::MarkBudgetUnknown {
                    reservation_id: ka.reservation_id.clone(),
                    reason: format!(
                        "cost unit mismatch: expected `{}`, upstream reported `{unit}` ({amount})",
                        ka.budget_unit
                    ),
                },
            )?;
        }
        (Some(_), Some(amount)) => {
            store.execute_command(
                &ka.run_id,
                Some(&format!("unk-{}", ka.attempt_id)),
                ts,
                Command::MarkBudgetUnknown {
                    reservation_id: ka.reservation_id.clone(),
                    reason: format!(
                        "cost overrun ({amount} > capacity {capacity}) in unit `{}`",
                        ka.budget_unit
                    ),
                },
            )?;
        }
        _ => {
            store.execute_command(
                &ka.run_id,
                Some(&format!("unk-{}", ka.attempt_id)),
                ts,
                Command::MarkBudgetUnknown {
                    reservation_id: ka.reservation_id.clone(),
                    reason: format!(
                        "missing upstream billing cost for logical_task_id={}; holding unknown_pending",
                        ka.logical_task_id
                    ),
                },
            )?;
        }
    }
    let _ = store.save_checkpoint(&ka.run_id, ts);
    let _ = store.checkpoint_wal();
    Ok(())
}

pub(crate) fn is_task_reconciliation_pending(
    ledger: &PoolLedger,
    spec: &DispatchBudgetSpec,
) -> bool {
    let Ok(existing_events) = ledger.store().load_events(&spec.run_id, 0) else {
        return false;
    };
    let Ok(replay_state) = axon_core::replay_events(None, &existing_events) else {
        return false;
    };
    replay_state
        .tasks
        .get(&spec.task_id)
        .is_some_and(|t| t.phase == axon_core::TaskPhase::ReconciliationPending)
}

impl PoolScheduler {
    pub(crate) fn is_budget_reconciliation_pending(&self, spec: &DispatchBudgetSpec) -> bool {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        is_task_reconciliation_pending(&ledger, spec)
    }
}

pub(crate) fn classify_cli_failure_reason(code: &str) -> &'static str {
    let upper = code.to_ascii_uppercase();
    if upper.contains("429") || upper.contains("RATE") || upper.contains("QUOTA") {
        "rate_limited_429"
    } else if upper.contains("TIMEOUT") {
        "timeout"
    } else if upper.contains("KILL") || upper.contains("CANCEL") {
        "killed"
    } else {
        "transient_error"
    }
}

pub(crate) fn classify_error(
    err: &PoolError,
) -> (
    &'static str,
    String,
    bool,
    DispatchFailureClass,
    &'static str,
) {
    match err {
        PoolError::Cancelled => (
            "cancelled",
            "cancelled".into(),
            false,
            DispatchFailureClass::Transient,
            "killed",
        ),
        PoolError::Timeout => (
            "timeout",
            "timeout".into(),
            false,
            DispatchFailureClass::Transient,
            "timeout",
        ),
        PoolError::EmptyOutput { .. } => (
            "empty_output",
            "empty_output".into(),
            false,
            DispatchFailureClass::Capability,
            "empty_receipt",
        ),
        PoolError::OutputTruncated { .. } => (
            "truncated",
            "output_truncated".into(),
            false,
            DispatchFailureClass::Capability,
            "output_truncated",
        ),
        PoolError::L0SecretBlocked { .. } => (
            "blocked_l0",
            "l0_secret_blocked".into(),
            false,
            DispatchFailureClass::Capability,
            "l0_rejected",
        ),
        PoolError::InvalidResponse(_) => (
            "failed",
            "invalid_response".into(),
            false,
            DispatchFailureClass::Capability,
            "invalid_response",
        ),
        PoolError::Http {
            status: Some(429), ..
        } => (
            "failed",
            "http_429".into(),
            false,
            DispatchFailureClass::Transient,
            "rate_limited_429",
        ),
        PoolError::Http {
            status: Some(401), ..
        } => (
            "failed",
            "http_401".into(),
            true,
            DispatchFailureClass::Transient,
            "auth_error",
        ),
        PoolError::Http {
            status: Some(403), ..
        } => (
            "failed",
            "http_403".into(),
            true,
            DispatchFailureClass::Transient,
            "auth_error",
        ),
        PoolError::Http {
            status: Some(code), ..
        } => (
            "failed",
            format!("http_{code}"),
            false,
            DispatchFailureClass::Transient,
            "http_error",
        ),
        PoolError::Http { status: None, .. } => (
            "failed",
            "network_error".into(),
            false,
            DispatchFailureClass::Transient,
            "network_error",
        ),
        PoolError::Tls(_) => (
            "failed",
            "tls_error".into(),
            false,
            DispatchFailureClass::Transient,
            "network_error",
        ),
        PoolError::MissingEnvVar(_) => (
            "failed",
            "missing_env".into(),
            true,
            DispatchFailureClass::Transient,
            "missing_env",
        ),
        _ => (
            "failed",
            "provider_error".into(),
            false,
            DispatchFailureClass::Transient,
            "provider_error",
        ),
    }
}

pub(crate) fn to_online_tier(tier: CostTier) -> OnlineCostTier {
    match tier {
        CostTier::FreePool => OnlineCostTier::FreePool,
        CostTier::PaidLow => OnlineCostTier::PaidLow,
        CostTier::PaidMid => OnlineCostTier::PaidMid,
        CostTier::PaidHigh => OnlineCostTier::PaidHigh,
    }
}

pub(super) fn from_online_tier(tier: OnlineCostTier) -> CostTier {
    match tier {
        OnlineCostTier::FreePool => CostTier::FreePool,
        OnlineCostTier::PaidLow => CostTier::PaidLow,
        OnlineCostTier::PaidMid => CostTier::PaidMid,
        OnlineCostTier::PaidHigh => CostTier::PaidHigh,
    }
}

pub(crate) fn to_health_snapshot(h: Option<&SlotHealth>) -> SlotHealthSnapshot {
    match h {
        Some(h) => SlotHealthSnapshot {
            consecutive_failures: h.consecutive_failures,
            cooldown_until_ms: h.cooldown_until_ms,
            last_error_code: h.last_error_code.clone(),
        },
        None => SlotHealthSnapshot::default(),
    }
}

pub(crate) fn map_observations(
    obs: Option<&Vec<axon_pool_transport::ledger::SlotObservation>>,
) -> Vec<SlotObservationSample> {
    let Some(list) = obs else {
        return Vec::new();
    };
    list.iter()
        .map(|o| {
            let failure_class = match o.failure_class.as_deref() {
                Some("capability") => Some(FailureClass::Capability),
                Some("transient") => Some(FailureClass::Transient),
                _ if o.empty_output || o.status == "empty_output" || o.status == "truncated" => {
                    Some(FailureClass::Capability)
                }
                _ if o.status == "failed" || o.status == "timeout" => Some(FailureClass::Transient),
                _ => None,
            };
            SlotObservationSample {
                completed_ok: o.status == "completed" && !o.empty_output,
                empty_output: o.empty_output || o.status == "empty_output",
                failure_class,
                failure_reason: o.failure_reason.clone().or_else(|| o.error_code.clone()),
                latency_ms: o.latency_ms,
                cost_known: o.cost_known,
                created_at_ms: o.created_at_ms,
                verification_outcome: axon_router::VerificationOutcome::parse(
                    &o.verification_outcome,
                )
                .unwrap_or_default(),
                task_profile_key: o.task_profile_key.clone(),
            }
        })
        .collect()
}

pub(super) fn circuit_state_str(s: CircuitState) -> &'static str {
    match s {
        CircuitState::Closed => "closed",
        CircuitState::Open => "open",
        CircuitState::HalfOpen => "half_open",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_task_reconciliation_pending_tracks_unknown_cost_hold_and_release() {
        let mut ledger = PoolLedger::open_in_memory().expect("in-memory ledger");

        let spec_unknown = DispatchBudgetSpec::logical_default("recon_unknown");
        assert!(!is_task_reconciliation_pending(&ledger, &spec_unknown));
        let ka_unknown = reserve_kernel_attempt(&mut ledger, &spec_unknown, "att-u1", 1_000)
            .expect("reserve unknown-cost attempt");
        assert!(!is_task_reconciliation_pending(&ledger, &spec_unknown));
        finalize_kernel_attempt(
            &mut ledger,
            &ka_unknown,
            ExecutionStatus::Failed,
            None,
            None,
            "missing upstream billing",
            1_100,
        )
        .expect("finalize unknown-cost attempt");
        assert!(is_task_reconciliation_pending(&ledger, &spec_unknown));

        let spec_released = DispatchBudgetSpec::logical_default("recon_released");
        let ka_released = reserve_kernel_attempt(&mut ledger, &spec_released, "att-r1", 2_000)
            .expect("reserve released attempt");
        assert!(!is_task_reconciliation_pending(&ledger, &spec_released));
        release_kernel_attempt(&mut ledger, &ka_released, "unbilled rejection", 2_100)
            .expect("release unbilled attempt");
        assert!(!is_task_reconciliation_pending(&ledger, &spec_released));
    }

    #[test]
    fn reconciliation_pending_rejects_second_reserve_and_signals_failover_stop() {
        let mut ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
        let spec = DispatchBudgetSpec::logical_default("recon_stop");

        let ka1 = reserve_kernel_attempt(&mut ledger, &spec, "att-1", 1_000)
            .expect("reserve first attempt");
        finalize_kernel_attempt(
            &mut ledger,
            &ka1,
            ExecutionStatus::Failed,
            None,
            None,
            "provider failed without billing",
            1_100,
        )
        .expect("finalize with unknown cost");

        assert!(is_task_reconciliation_pending(&ledger, &spec));
        let err = reserve_kernel_attempt(&mut ledger, &spec, "att-2", 1_200)
            .expect_err("second reserve must fail while reconciliation pending");
        assert!(
            err.to_string().contains("ReconciliationPending"),
            "unexpected error: {err}"
        );
    }
}
