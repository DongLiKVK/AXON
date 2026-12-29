//! Miton 0.5A/0.5B admission controller combining `FreeFaultBudgetLedger`,
//! `QuotaDomainController`, `ControlledEgressGate`, and `IsolatedCredentialDomain`
//! (V1.1.2 §5.3, §6.4–6.7, §9.4–9.5, U01, U02, U05, U07, L05).

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axon_core::synoe_budget::{
    FreeFaultBudgetLedger, LedgerRequestState, ReconcileOutcome, SpendPermit, SynoeBudgetError,
};
use axon_core::synoe_state::{DestinationPolicy, SynoeStateError};
use axon_pool_transport::synoe_egress::{
    AccountBillingClass, ControlledEgressGate, ControlledHttpError, ControlledHttpResponse,
    EgressEndpointSpec, EgressSendIntent, IsolatedCredentialDomain, StopCloseReceipt,
    SynoeEgressError, send_controlled_http_with_zero_byte_reconnect,
};
use serde::{Deserialize, Serialize};

use crate::synoe_quota_domain::{
    AcquiredSlot, DomainRejection, PendingRequest, QuotaDomainConfig, QuotaDomainController,
    RequestPriority,
};

type IntentPersister = Arc<dyn Fn(&EgressSendIntent) -> Result<(), String> + Send + Sync>;

/// Model selection policy enforced strictly before dispatching (U07).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ModelSelectionPolicy {
    Locked { model: String },
    Preferred { model: String },
    Restricted { allowed: BTreeSet<String> },
    Auto,
}

impl ModelSelectionPolicy {
    #[must_use]
    pub fn allows_model(&self, model: &str) -> bool {
        match self {
            Self::Locked { model: locked } => locked == model,
            Self::Restricted { allowed } => allowed.contains(model),
            Self::Preferred { .. } | Self::Auto => true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct EndpointCandidate {
    pub endpoint_id: String,
    pub quota_domain_id: String,
    pub account_id: String,
    pub model: String,
    pub destination: String,
    pub base_url: String,
    pub path: String,
    pub billing_class: AccountBillingClass,
    pub supports_bounded_output: bool,
    pub has_hidden_internal_loops: bool,
    pub has_upstream_usage_query: bool,
}

/// Explicit actions offered when a locked model cannot be used immediately (U07).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionAction {
    WaitUntilRetry,
    SwitchModelExplicitly,
    CancelTask,
    AdjustPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct LockedModelBlockedInfo {
    pub model: String,
    pub reason: String,
    pub earliest_retry_at_ms: Option<u64>,
    pub available_actions: Vec<AdmissionAction>,
}

#[derive(Debug, Clone)]
pub struct MitonDispatchRequest {
    pub permit: SpendPermit,
    pub request_body: Vec<u8>,
    pub priority: RequestPriority,
    pub selection_policy: ModelSelectionPolicy,
    pub denied_models: BTreeSet<String>,
    pub is_replay_of_unknown: bool,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub max_background_wait_ms: u64,
    pub now_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum MitonDispatchOutcome {
    Settled {
        request_id: String,
        endpoint_id: String,
        model: String,
        status: u16,
        actual_tokens: u64,
        receipt_id: String,
        bytes_sent: usize,
        reconnects: u32,
        slot_released: bool,
    },
    UnknownConservativeFree {
        request_id: String,
        endpoint_id: String,
        model: String,
        status: Option<u16>,
        upper_bound_tokens: u64,
        reason: String,
        bytes_sent: usize,
        reconnects: u32,
        slot_released: bool,
    },
    UnknownHeldPaid {
        request_id: String,
        endpoint_id: String,
        model: String,
        status: Option<u16>,
        held_tokens: u64,
        reason: String,
        bytes_sent: usize,
        reconnects: u32,
        slot_released: bool,
    },
    ReleasedProvenUnsent {
        request_id: String,
        endpoint_id: String,
        model: String,
        reason: String,
        slot_released: bool,
    },
    RateLimited429 {
        request_id: String,
        endpoint_id: String,
        quota_domain_id: String,
        model: String,
        retry_after_ms: Option<u64>,
        cooldown_until_ms: u64,
        slot_released: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SynoeMitonError {
    LockedModelUnavailable(LockedModelBlockedInfo),
    NoEligibleEndpoint {
        reason: String,
    },
    DestinationDenied {
        destination: String,
    },
    Budget(SynoeBudgetError),
    Egress(SynoeEgressError),
    Quota(DomainRejection),
    State(SynoeStateError),
    StoppedBeforeSend {
        request_id: String,
        generation: u64,
        slot_released: bool,
    },
}

impl fmt::Display for SynoeMitonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LockedModelUnavailable(info) => write!(
                f,
                "locked model `{}` unavailable: {}",
                info.model, info.reason
            ),
            Self::NoEligibleEndpoint { reason } => write!(f, "no eligible endpoint: {reason}"),
            Self::DestinationDenied { destination } => {
                write!(f, "destination denied: `{destination}`")
            }
            Self::Budget(e) => write!(f, "budget error: {e}"),
            Self::Egress(e) => write!(f, "egress error: {e}"),
            Self::Quota(e) => write!(f, "quota domain rejected: {e}"),
            Self::State(e) => write!(f, "state policy error: {e}"),
            Self::StoppedBeforeSend {
                request_id,
                generation,
                ..
            } => write!(
                f,
                "stopped before send for `{request_id}` at generation {generation}"
            ),
        }
    }
}

impl std::error::Error for SynoeMitonError {}
impl From<SynoeBudgetError> for SynoeMitonError {
    fn from(e: SynoeBudgetError) -> Self {
        Self::Budget(e)
    }
}
impl From<SynoeEgressError> for SynoeMitonError {
    fn from(e: SynoeEgressError) -> Self {
        Self::Egress(e)
    }
}
impl From<DomainRejection> for SynoeMitonError {
    fn from(e: DomainRejection) -> Self {
        Self::Quota(e)
    }
}
impl From<SynoeStateError> for SynoeMitonError {
    fn from(e: SynoeStateError) -> Self {
        Self::State(e)
    }
}

/// Unified Miton 0.5A/0.5B admission, ledger, quota, and egress controller.
#[derive(Clone)]
pub struct SynoeMitonController {
    ledger: Arc<Mutex<FreeFaultBudgetLedger>>,
    quota: QuotaDomainController,
    egress: ControlledEgressGate,
    credentials: Arc<Mutex<IsolatedCredentialDomain>>,
    destination_policy: Arc<Mutex<DestinationPolicy>>,
    candidates: Arc<Mutex<Vec<EndpointCandidate>>>,
    intent_persister: Arc<Mutex<Option<IntentPersister>>>,
}

impl fmt::Debug for SynoeMitonController {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let candidate_count = self
            .candidates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len();
        f.debug_struct("SynoeMitonController")
            .field("egress_generation", &self.egress.current_generation())
            .field("egress_stopped", &self.egress.is_stopped())
            .field("candidate_count", &candidate_count)
            .finish()
    }
}

impl SynoeMitonController {
    #[must_use]
    pub fn new(
        ledger: FreeFaultBudgetLedger,
        quota_config: QuotaDomainConfig,
        initial_generation: u64,
        destination_policy: DestinationPolicy,
        credentials: IsolatedCredentialDomain,
        candidates: Vec<EndpointCandidate>,
    ) -> Self {
        Self {
            ledger: Arc::new(Mutex::new(ledger)),
            quota: QuotaDomainController::new(quota_config),
            egress: ControlledEgressGate::new(initial_generation),
            credentials: Arc::new(Mutex::new(credentials)),
            destination_policy: Arc::new(Mutex::new(destination_policy)),
            candidates: Arc::new(Mutex::new(candidates)),
            intent_persister: Arc::new(Mutex::new(None)),
        }
    }

    pub fn set_intent_persister<F>(&self, hook: F)
    where
        F: Fn(&EgressSendIntent) -> Result<(), String> + Send + Sync + 'static,
    {
        *self
            .intent_persister
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(hook));
    }

    #[must_use]
    pub fn quota(&self) -> &QuotaDomainController {
        &self.quota
    }
    #[must_use]
    pub fn egress(&self) -> &ControlledEgressGate {
        &self.egress
    }
    #[must_use]
    pub fn snapshot_ledger(&self) -> FreeFaultBudgetLedger {
        self.ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    #[must_use]
    pub fn snapshot_destination_policy(&self) -> DestinationPolicy {
        self.destination_policy
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn tighten_destination_policy(
        &self,
        incoming: &BTreeSet<String>,
    ) -> Result<bool, SynoeStateError> {
        self.destination_policy
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .tighten(incoming)
    }

    pub fn stop(
        &self,
        new_generation: u64,
        stop_received_at_ms: u64,
        ingress_closed_at_ms: u64,
    ) -> Result<StopCloseReceipt, SynoeEgressError> {
        self.egress
            .stop(new_generation, stop_received_at_ms, ingress_closed_at_ms)
    }

    pub fn stop_now(&self, new_generation: u64) -> Result<StopCloseReceipt, SynoeEgressError> {
        self.egress.stop_now(new_generation)
    }

    pub fn reconcile_receipt(
        &self,
        request_id: &str,
        receipt_id: &str,
        actual_tokens: u64,
    ) -> Result<ReconcileOutcome, SynoeBudgetError> {
        self.ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reconcile_receipt(request_id, receipt_id, actual_tokens)
    }

    pub fn enqueue_pending(
        &self,
        request_id: &str,
        quota_domain_id: &str,
        endpoint_id: &str,
        priority: RequestPriority,
        enqueued_at_ms: u64,
    ) -> Result<(), DomainRejection> {
        self.quota.enqueue_pending(PendingRequest {
            request_id: request_id.into(),
            quota_domain_id: quota_domain_id.into(),
            endpoint_id: endpoint_id.into(),
            priority,
            enqueued_at_ms,
        })
    }

    /// Execute one controlled admission, reservation, egress send, and accounting settlement.
    pub fn dispatch(
        &self,
        req: &MitonDispatchRequest,
    ) -> Result<MitonDispatchOutcome, SynoeMitonError> {
        if self.egress.is_stopped() {
            return Err(SynoeMitonError::Egress(SynoeEgressError::GateStopped {
                generation: self.egress.current_generation(),
            }));
        }
        let policy = self.snapshot_destination_policy();
        if req.permit.policy_version != policy.policy_version {
            return Err(SynoeMitonError::Egress(
                SynoeEgressError::PolicyVersionMismatch {
                    permit: req.permit.policy_version,
                    current: policy.policy_version,
                },
            ));
        }
        if !policy.allows(&req.permit.destination) {
            return Err(SynoeMitonError::DestinationDenied {
                destination: req.permit.destination.clone(),
            });
        }
        // Read-only budget pre-check avoids consuming half-open probes or waiting on locked models when broke.
        self.precheck_budget_available(&req.permit)?;
        let (candidate, slot) = self.select_and_acquire(req, &policy)?;
        let is_probe = slot.is_half_open_probe;
        let current_gen = self.egress.current_generation();
        if let Err(err) = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reserve(req.permit.clone(), current_gen)
        {
            drop(slot);
            return Err(SynoeMitonError::Budget(err));
        }
        let spec = EgressEndpointSpec {
            account_id: candidate.account_id.clone(),
            billing_class: candidate.billing_class,
            supports_bounded_output: candidate.supports_bounded_output,
            has_hidden_internal_loops: candidate.has_hidden_internal_loops,
        };
        let persister = self
            .intent_persister
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let lease = {
            let creds = self.credentials.lock().unwrap_or_else(|e| e.into_inner());
            self.egress
                .begin_send(&req.permit, &policy, &creds, &spec, req.now_ms, |intent| {
                    match &persister {
                        Some(hook) => hook(intent),
                        None => Ok(()),
                    }
                })
        };
        let lease = match lease {
            Ok(lease) => lease,
            Err(err) => {
                let _ = self
                    .ledger
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .release_proven_unsent(&req.permit.request_id, "egress_begin_send_rejected");
                drop(slot);
                return Err(SynoeMitonError::Egress(err));
            }
        };
        let (send_result, reconnects) = send_controlled_http_with_zero_byte_reconnect(
            &self.egress,
            &lease,
            &candidate.base_url,
            &candidate.path,
            &req.request_body,
            req.connect_timeout,
            req.read_timeout,
            req.now_ms,
        );
        lease.finish();
        drop(slot);
        self.settle_send_result(req, &candidate, is_probe, send_result, reconnects)
    }

    fn precheck_budget_available(&self, permit: &SpendPermit) -> Result<(), SynoeMitonError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        if ledger.global.available_calls() < 1 {
            return Err(SynoeMitonError::Budget(
                SynoeBudgetError::InsufficientBudget {
                    scope: "global",
                    resource: "calls",
                    requested: 1,
                    available: 0,
                },
            ));
        }
        let g_avail = ledger.global.available_tokens();
        if g_avail < permit.reserved_tokens {
            return Err(SynoeMitonError::Budget(
                SynoeBudgetError::InsufficientBudget {
                    scope: "global",
                    resource: "tokens",
                    requested: permit.reserved_tokens,
                    available: g_avail,
                },
            ));
        }
        let root_id = ledger
            .task_to_root
            .get(&permit.task_id)
            .unwrap_or(&permit.root_task_id);
        if let Some(root) = ledger.roots.get(root_id) {
            if root.available_calls() < 1 {
                return Err(SynoeMitonError::Budget(
                    SynoeBudgetError::InsufficientBudget {
                        scope: "root",
                        resource: "calls",
                        requested: 1,
                        available: 0,
                    },
                ));
            }
            let r_avail = root.available_tokens();
            if r_avail < permit.reserved_tokens {
                return Err(SynoeMitonError::Budget(
                    SynoeBudgetError::InsufficientBudget {
                        scope: "root",
                        resource: "tokens",
                        requested: permit.reserved_tokens,
                        available: r_avail,
                    },
                ));
            }
        }
        Ok(())
    }

    fn select_and_acquire(
        &self,
        req: &MitonDispatchRequest,
        policy: &DestinationPolicy,
    ) -> Result<(EndpointCandidate, AcquiredSlot), SynoeMitonError> {
        let filtered = self.filter_candidates(req, policy)?;
        let locked_model = match &req.selection_policy {
            ModelSelectionPolicy::Locked { model } => Some(model.clone()),
            _ => None,
        };
        let deadline = Instant::now() + Duration::from_millis(req.max_background_wait_ms);
        loop {
            if self.egress.is_stopped() {
                return Err(SynoeMitonError::Egress(SynoeEgressError::GateStopped {
                    generation: self.egress.current_generation(),
                }));
            }
            let (mut last_rejection, mut earliest_retry) = (None, None);
            for cand in &filtered {
                match self.quota.try_acquire(
                    &cand.quota_domain_id,
                    &cand.endpoint_id,
                    req.priority,
                    req.is_replay_of_unknown,
                    req.now_ms,
                ) {
                    Ok(slot) => return Ok((cand.clone(), slot)),
                    Err(rej) => {
                        if let Some(ts) = rej.earliest_retry_at_ms() {
                            earliest_retry = Some(earliest_retry.map_or(ts, |p: u64| p.min(ts)));
                        }
                        last_rejection = Some(rej);
                    }
                }
            }
            if let Some(ref model) = locked_model {
                if req.priority == RequestPriority::Background && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(15));
                    continue;
                }
                let reason = last_rejection
                    .as_ref()
                    .map_or_else(|| "locked_model_unavailable".into(), ToString::to_string);
                return Err(SynoeMitonError::LockedModelUnavailable(
                    LockedModelBlockedInfo {
                        model: model.clone(),
                        reason,
                        earliest_retry_at_ms: earliest_retry,
                        available_actions: vec![
                            AdmissionAction::WaitUntilRetry,
                            AdmissionAction::SwitchModelExplicitly,
                            AdmissionAction::CancelTask,
                            AdmissionAction::AdjustPolicy,
                        ],
                    },
                ));
            }
            return Err(last_rejection.map_or_else(
                || SynoeMitonError::NoEligibleEndpoint {
                    reason: "no matching candidate".into(),
                },
                SynoeMitonError::Quota,
            ));
        }
    }

    fn filter_candidates(
        &self,
        req: &MitonDispatchRequest,
        policy: &DestinationPolicy,
    ) -> Result<Vec<EndpointCandidate>, SynoeMitonError> {
        let all = self
            .candidates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut eligible: Vec<_> = all
            .into_iter()
            .filter(|c| {
                req.selection_policy.allows_model(&c.model)
                    && !req.denied_models.contains(&c.model)
                    && c.destination == req.permit.destination
                    && policy.allows(&c.destination)
                    && c.billing_class.is_eligible_for_free_route()
                        == req.permit.is_free_verified_no_billing
                    && !c.has_hidden_internal_loops
                    && c.supports_bounded_output
            })
            .collect();
        if let ModelSelectionPolicy::Preferred { model } = &req.selection_policy {
            eligible.sort_by_key(|c| u8::from(c.model != *model));
        }
        if eligible.is_empty() {
            if let ModelSelectionPolicy::Locked { model } = &req.selection_policy {
                return Err(SynoeMitonError::LockedModelUnavailable(
                    LockedModelBlockedInfo {
                        model: model.clone(),
                        reason: "no_eligible_endpoint_for_locked_model".into(),
                        earliest_retry_at_ms: None,
                        available_actions: vec![
                            AdmissionAction::SwitchModelExplicitly,
                            AdmissionAction::CancelTask,
                            AdmissionAction::AdjustPolicy,
                        ],
                    },
                ));
            }
            return Err(SynoeMitonError::NoEligibleEndpoint {
                reason: "no eligible endpoint satisfied billing, destination, and model policy"
                    .into(),
            });
        }
        Ok(eligible)
    }

    fn settle_send_result(
        &self,
        req: &MitonDispatchRequest,
        cand: &EndpointCandidate,
        is_probe: bool,
        res: Result<ControlledHttpResponse, ControlledHttpError>,
        reconnects: u32,
    ) -> Result<MitonDispatchOutcome, SynoeMitonError> {
        let req_id = &req.permit.request_id;
        match res {
            Err(ControlledHttpError::CancelledBeforeConnect { .. }) => {
                self.ledger
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .release_proven_unsent(req_id, "cancelled_before_connect")?;
                Err(SynoeMitonError::StoppedBeforeSend {
                    request_id: req_id.clone(),
                    generation: self.egress.current_generation(),
                    slot_released: true,
                })
            }
            Err(ControlledHttpError::ConnectFailedZeroBytes { message }) => {
                self.ledger
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .release_proven_unsent(
                        req_id,
                        &format!("connect_failed_zero_bytes:{message}"),
                    )?;
                Ok(MitonDispatchOutcome::ReleasedProvenUnsent {
                    request_id: req_id.clone(),
                    endpoint_id: cand.endpoint_id.clone(),
                    model: cand.model.clone(),
                    reason: message,
                    slot_released: true,
                })
            }
            Err(err) => self.mark_unknown_outcome(
                req,
                cand,
                None,
                &err.to_string(),
                err.bytes_sent(),
                reconnects,
            ),
            Ok(resp) => self.settle_http_response(req, cand, is_probe, resp, reconnects),
        }
    }

    fn settle_http_response(
        &self,
        req: &MitonDispatchRequest,
        cand: &EndpointCandidate,
        is_probe: bool,
        resp: ControlledHttpResponse,
        reconnects: u32,
    ) -> Result<MitonDispatchOutcome, SynoeMitonError> {
        let req_id = &req.permit.request_id;
        if resp.status == 429 {
            let snap = self.quota.record_429(
                &cand.quota_domain_id,
                resp.retry_after.as_deref(),
                req.now_ms,
            );
            self.ledger
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .release_proven_unsent(req_id, "http_429_rate_limited")?;
            return Ok(MitonDispatchOutcome::RateLimited429 {
                request_id: req_id.clone(),
                endpoint_id: cand.endpoint_id.clone(),
                quota_domain_id: cand.quota_domain_id.clone(),
                model: cand.model.clone(),
                retry_after_ms: snap.last_retry_after_ms,
                cooldown_until_ms: snap.cooldown_until_ms,
                slot_released: true,
            });
        }
        if resp.status == 502 {
            self.quota
                .record_502(&cand.endpoint_id, req.now_ms, is_probe);
            return self.mark_unknown_outcome(
                req,
                cand,
                Some(502),
                "http_502",
                resp.bytes_sent,
                reconnects,
            );
        }
        if (200..300).contains(&resp.status) {
            self.quota.record_success(
                &cand.quota_domain_id,
                &cand.endpoint_id,
                is_probe,
                req.now_ms,
            );
            return match parse_usage_from_body(&resp.body, req_id) {
                Some((actual_tokens, receipt_id)) => {
                    self.ledger
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .reconcile_receipt(req_id, &receipt_id, actual_tokens)?;
                    Ok(MitonDispatchOutcome::Settled {
                        request_id: req_id.clone(),
                        endpoint_id: cand.endpoint_id.clone(),
                        model: cand.model.clone(),
                        status: resp.status,
                        actual_tokens,
                        receipt_id,
                        bytes_sent: resp.bytes_sent,
                        reconnects,
                        slot_released: true,
                    })
                }
                None => self.mark_unknown_outcome(
                    req,
                    cand,
                    Some(resp.status),
                    "missing_usage_receipt",
                    resp.bytes_sent,
                    reconnects,
                ),
            };
        }
        self.mark_unknown_outcome(
            req,
            cand,
            Some(resp.status),
            &format!("http_{}", resp.status),
            resp.bytes_sent,
            reconnects,
        )
    }

    fn mark_unknown_outcome(
        &self,
        req: &MitonDispatchRequest,
        cand: &EndpointCandidate,
        status: Option<u16>,
        reason: &str,
        bytes_sent: usize,
        reconnects: u32,
    ) -> Result<MitonDispatchOutcome, SynoeMitonError> {
        let state = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .mark_unknown_on_transport_failure(&req.permit.request_id, true, reason)?;
        Ok(match state {
            LedgerRequestState::UnknownConservativeFree { upper_bound_tokens } => {
                MitonDispatchOutcome::UnknownConservativeFree {
                    request_id: req.permit.request_id.clone(),
                    endpoint_id: cand.endpoint_id.clone(),
                    model: cand.model.clone(),
                    status,
                    upper_bound_tokens,
                    reason: reason.into(),
                    bytes_sent,
                    reconnects,
                    slot_released: true,
                }
            }
            LedgerRequestState::UnknownHeldPaid { held_tokens, .. } => {
                MitonDispatchOutcome::UnknownHeldPaid {
                    request_id: req.permit.request_id.clone(),
                    endpoint_id: cand.endpoint_id.clone(),
                    model: cand.model.clone(),
                    status,
                    held_tokens,
                    reason: reason.into(),
                    bytes_sent,
                    reconnects,
                    slot_released: true,
                }
            }
            _ => MitonDispatchOutcome::ReleasedProvenUnsent {
                request_id: req.permit.request_id.clone(),
                endpoint_id: cand.endpoint_id.clone(),
                model: cand.model.clone(),
                reason: reason.into(),
                slot_released: true,
            },
        })
    }
}

fn parse_usage_from_body(body: &[u8], request_id: &str) -> Option<(u64, String)> {
    let val: serde_json::Value = serde_json::from_slice(body).ok()?;
    let usage = val.get("usage")?;
    let total = usage
        .get("total_tokens")
        .and_then(serde_json::Value::as_u64)
        .or_else(|| {
            usage
                .get("prompt_tokens")
                .and_then(serde_json::Value::as_u64)?
                .checked_add(
                    usage
                        .get("completion_tokens")
                        .and_then(serde_json::Value::as_u64)?,
                )
        })?;
    let receipt_id = val
        .get("receipt_id")
        .or_else(|| val.get("id"))
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map_or_else(|| format!("rcpt-{request_id}"), ToString::to_string);
    Some((total, receipt_id))
}
