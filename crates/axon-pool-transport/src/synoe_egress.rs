//! Controlled egress gate, billing-class credential isolation, pre-send intent
//! persistence, and bounded single-shot HTTP/1.1 sender (V1.1.2 §6.4–6.7, §9.4–9.5, U02, U05).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axon_core::synoe_budget::SpendPermit;
use axon_core::synoe_protocol::is_valid_sha256_hex;
use axon_core::synoe_state::DestinationPolicy;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::retry_after::{parse_retry_after_ms, wall_now_ms};

const READ_POLL_SLICE: Duration = Duration::from_millis(25);
const MAX_RESPONSE_BODY_BYTES: usize = 8 * 1024 * 1024;
const MAX_HEADER_BYTES: usize = 64 * 1024;

/// Billing classification enforced before any credential selection or send (U02).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountBillingClass {
    FreeVerifiedNoBilling,
    PaidOrMetered,
    MixedFreeAndAutoPay,
    UnknownPricing,
}

impl AccountBillingClass {
    #[must_use]
    pub const fn is_eligible_for_free_route(self) -> bool {
        matches!(self, Self::FreeVerifiedNoBilling)
    }

    #[must_use]
    pub const fn is_paid_or_ambiguous(self) -> bool {
        !self.is_eligible_for_free_route()
    }
}

/// Physically partitioned credential store domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialDomain {
    FreeVerified,
    PaidMetered,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SynoeEgressError {
    #[error("account `{account_id}` with billing class {billing_class:?} rejected for free route")]
    BillingClassRejectedForFreeRoute {
        account_id: String,
        billing_class: AccountBillingClass,
    },
    #[error("account `{account_id}` with billing class {billing_class:?} rejected for paid domain")]
    BillingClassRejectedForPaidDomain {
        account_id: String,
        billing_class: AccountBillingClass,
    },
    #[error("credential domain conflict for account `{account_id}`")]
    CredentialDomainConflict { account_id: String },
    #[error("credential not found in {domain:?} domain for account `{account_id}`")]
    CredentialNotFound {
        domain: CredentialDomain,
        account_id: String,
    },
    #[error("invalid credential input: {0}")]
    InvalidCredential(String),
    #[error("egress gate is stopped at generation {generation}")]
    GateStopped { generation: u64 },
    #[error("generation rollback rejected: next={next}, current={current}")]
    GenerationRollback { next: u64, current: u64 },
    #[error("stale permit generation: permit={permit}, current={current}")]
    StaleGeneration { permit: u64, current: u64 },
    #[error("policy version mismatch: permit={permit}, current={current}")]
    PolicyVersionMismatch { permit: u64, current: u64 },
    #[error("destination denied by policy: `{destination}`")]
    DestinationDenied { destination: String },
    #[error("permit missing explicit positive output token bound")]
    MissingOutputBound,
    #[error("permit reserved_tokens must cover output + reasoning bounds and be > 0")]
    InvalidBudgetBound,
    #[error("invalid payload digest in permit")]
    InvalidPayloadDigest,
    #[error("endpoint has hidden internal loops and cannot be used under bounded egress")]
    HiddenInternalLoopsForbidden,
    #[error("endpoint does not enforce bounded output tokens")]
    UnboundedEndpointForbidden,
    #[error("permit replay rejected: `{permit_id}`")]
    PermitReplay { permit_id: String },
    #[error("duplicate request_id rejected: `{request_id}`")]
    DuplicateRequestId { request_id: String },
    #[error("pre-send intent persistence failed for `{request_id}`: {reason}")]
    IntentPersistFailed { request_id: String, reason: String },
    #[error("invalid permit identifier: {0}")]
    InvalidPermit(String),
}

struct StoredCredential {
    account_id: String,
    domain: CredentialDomain,
    billing_class: AccountBillingClass,
    secret: String,
}

impl fmt::Debug for StoredCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredCredential")
            .field("account_id", &self.account_id)
            .field("domain", &self.domain)
            .field("billing_class", &self.billing_class)
            .field("secret", &"[REDACTED]")
            .finish()
    }
}

/// Read-only credential handle whose `Debug` output never reveals the secret value.
#[derive(Clone, PartialEq, Eq)]
pub struct CredentialHandle {
    account_id: String,
    domain: CredentialDomain,
    billing_class: AccountBillingClass,
    secret: String,
}

impl CredentialHandle {
    #[must_use]
    pub fn account_id(&self) -> &str {
        &self.account_id
    }
    #[must_use]
    pub const fn domain(&self) -> CredentialDomain {
        self.domain
    }
    #[must_use]
    pub const fn billing_class(&self) -> AccountBillingClass {
        self.billing_class
    }
    #[must_use]
    pub fn bearer_token(&self) -> &str {
        &self.secret
    }
}

impl fmt::Debug for CredentialHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CredentialHandle")
            .field("account_id", &self.account_id)
            .field("domain", &self.domain)
            .field("billing_class", &self.billing_class)
            .field("secret", &"[REDACTED]")
            .finish()
    }
}

/// Physically isolated credential stores for free-verified and paid/metered accounts.
/// Never reads host environment variables (`std::env`).
#[derive(Debug, Default)]
pub struct IsolatedCredentialDomain {
    free_credentials: BTreeMap<String, StoredCredential>,
    paid_credentials: BTreeMap<String, StoredCredential>,
}

impl IsolatedCredentialDomain {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_free(
        &mut self,
        account_id: impl Into<String>,
        billing_class: AccountBillingClass,
        secret: impl Into<String>,
    ) -> Result<(), SynoeEgressError> {
        let (account_id, secret) = (account_id.into(), secret.into());
        validate_cred_fields(&account_id, &secret)?;
        if !billing_class.is_eligible_for_free_route() {
            return Err(SynoeEgressError::BillingClassRejectedForFreeRoute {
                account_id,
                billing_class,
            });
        }
        if self.paid_credentials.contains_key(&account_id) {
            return Err(SynoeEgressError::CredentialDomainConflict { account_id });
        }
        self.free_credentials.insert(
            account_id.clone(),
            StoredCredential {
                account_id,
                domain: CredentialDomain::FreeVerified,
                billing_class,
                secret,
            },
        );
        Ok(())
    }

    pub fn register_paid(
        &mut self,
        account_id: impl Into<String>,
        billing_class: AccountBillingClass,
        secret: impl Into<String>,
    ) -> Result<(), SynoeEgressError> {
        let (account_id, secret) = (account_id.into(), secret.into());
        validate_cred_fields(&account_id, &secret)?;
        if billing_class.is_eligible_for_free_route() {
            return Err(SynoeEgressError::BillingClassRejectedForPaidDomain {
                account_id,
                billing_class,
            });
        }
        if self.free_credentials.contains_key(&account_id) {
            return Err(SynoeEgressError::CredentialDomainConflict { account_id });
        }
        self.paid_credentials.insert(
            account_id.clone(),
            StoredCredential {
                account_id,
                domain: CredentialDomain::PaidMetered,
                billing_class,
                secret,
            },
        );
        Ok(())
    }

    pub fn get_free_credential(
        &self,
        account_id: &str,
    ) -> Result<CredentialHandle, SynoeEgressError> {
        let entry = self.free_credentials.get(account_id).ok_or_else(|| {
            SynoeEgressError::CredentialNotFound {
                domain: CredentialDomain::FreeVerified,
                account_id: account_id.to_string(),
            }
        })?;
        if !entry.billing_class.is_eligible_for_free_route() {
            return Err(SynoeEgressError::BillingClassRejectedForFreeRoute {
                account_id: entry.account_id.clone(),
                billing_class: entry.billing_class,
            });
        }
        Ok(to_handle(entry))
    }

    pub fn get_paid_credential(
        &self,
        account_id: &str,
    ) -> Result<CredentialHandle, SynoeEgressError> {
        let entry = self.paid_credentials.get(account_id).ok_or_else(|| {
            SynoeEgressError::CredentialNotFound {
                domain: CredentialDomain::PaidMetered,
                account_id: account_id.to_string(),
            }
        })?;
        if entry.billing_class.is_eligible_for_free_route() {
            return Err(SynoeEgressError::BillingClassRejectedForPaidDomain {
                account_id: entry.account_id.clone(),
                billing_class: entry.billing_class,
            });
        }
        Ok(to_handle(entry))
    }

    #[must_use]
    pub fn free_account_count(&self) -> usize {
        self.free_credentials.len()
    }
    #[must_use]
    pub fn paid_account_count(&self) -> usize {
        self.paid_credentials.len()
    }
}

fn validate_cred_fields(account_id: &str, secret: &str) -> Result<(), SynoeEgressError> {
    if account_id.trim().is_empty() {
        return Err(SynoeEgressError::InvalidCredential(
            "account_id is empty".into(),
        ));
    }
    if secret.trim().is_empty() {
        return Err(SynoeEgressError::InvalidCredential(
            "secret is empty".into(),
        ));
    }
    Ok(())
}

fn to_handle(e: &StoredCredential) -> CredentialHandle {
    CredentialHandle {
        account_id: e.account_id.clone(),
        domain: e.domain,
        billing_class: e.billing_class,
        secret: e.secret.clone(),
    }
}

/// Persisted intent written strictly before any outbound TCP connect or byte send.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct EgressSendIntent {
    pub request_id: String,
    pub permit_id: String,
    pub generation: u64,
    pub policy_version: u64,
    pub destination: String,
    pub account_id: String,
    pub payload_digest: String,
    pub max_output_tokens: u64,
    pub max_reasoning_tokens: u64,
    pub created_at_ms: u64,
}

/// Snapshot of an in-flight request captured when closing egress ingress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct InFlightRecord {
    pub request_id: String,
    pub permit_id: String,
    pub generation: u64,
    pub destination: String,
    pub started_at_ms: u64,
    pub bytes_sent: usize,
}

/// Receipt emitted by [`ControlledEgressGate::stop`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct StopCloseReceipt {
    pub stop_received_at_ms: u64,
    pub ingress_closed_at_ms: u64,
    pub new_generation: u64,
    pub in_flight: Vec<InFlightRecord>,
}

/// Recorded zero-byte TCP connect retry event on the same endpoint and permit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ZeroByteReconnectEvent {
    pub request_id: String,
    pub permit_id: String,
    pub destination: String,
    pub reason: String,
    pub at_ms: u64,
}

#[derive(Debug, Clone)]
pub struct EgressEndpointSpec {
    pub account_id: String,
    pub billing_class: AccountBillingClass,
    pub supports_bounded_output: bool,
    pub has_hidden_internal_loops: bool,
}

struct ActiveInFlight {
    record: InFlightRecord,
    cancel_flag: Arc<AtomicBool>,
    bytes_sent: Arc<AtomicUsize>,
}

impl fmt::Debug for ActiveInFlight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActiveInFlight")
            .field("record", &self.record)
            .field("cancelled", &self.cancel_flag.load(Ordering::Relaxed))
            .field("bytes_sent", &self.bytes_sent.load(Ordering::Relaxed))
            .finish()
    }
}

#[derive(Debug)]
struct GateState {
    stopped: bool,
    current_generation: u64,
    used_permits: BTreeSet<String>,
    used_request_ids: BTreeSet<String>,
    in_flight: BTreeMap<String, ActiveInFlight>,
    stop_receipt: Option<StopCloseReceipt>,
    blocked_after_close_count: u64,
    reconnect_events: Vec<ZeroByteReconnectEvent>,
}

/// Single-mutex egress arbiter serializing `stop()` and `begin_send()`.
#[derive(Debug, Clone)]
pub struct ControlledEgressGate {
    state: Arc<Mutex<GateState>>,
}

impl ControlledEgressGate {
    #[must_use]
    pub fn new(initial_generation: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(GateState {
                stopped: false,
                current_generation: initial_generation.max(1),
                used_permits: BTreeSet::new(),
                used_request_ids: BTreeSet::new(),
                in_flight: BTreeMap::new(),
                stop_receipt: None,
                blocked_after_close_count: 0,
                reconnect_events: Vec::new(),
            })),
        }
    }

    #[must_use]
    pub fn current_generation(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current_generation
    }
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).stopped
    }
    #[must_use]
    pub fn blocked_after_close_count(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .blocked_after_close_count
    }
    #[must_use]
    pub fn stop_receipt(&self) -> Option<StopCloseReceipt> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stop_receipt
            .clone()
    }
    #[must_use]
    pub fn reconnect_events(&self) -> Vec<ZeroByteReconnectEvent> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reconnect_events
            .clone()
    }
    #[must_use]
    pub fn in_flight_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .in_flight
            .len()
    }

    /// Close egress ingress and cancel all in-flight sends under the single arbitration mutex.
    pub fn stop(
        &self,
        new_generation: u64,
        stop_received_at_ms: u64,
        ingress_closed_at_ms: u64,
    ) -> Result<StopCloseReceipt, SynoeEgressError> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if new_generation < st.current_generation {
            return Err(SynoeEgressError::GenerationRollback {
                next: new_generation,
                current: st.current_generation,
            });
        }
        st.stopped = true;
        st.current_generation = new_generation;
        let in_flight = st
            .in_flight
            .values()
            .map(|a| {
                a.cancel_flag.store(true, Ordering::SeqCst);
                let mut rec = a.record.clone();
                rec.bytes_sent = a.bytes_sent.load(Ordering::SeqCst);
                rec
            })
            .collect();
        let receipt = StopCloseReceipt {
            stop_received_at_ms,
            ingress_closed_at_ms: ingress_closed_at_ms.max(stop_received_at_ms),
            new_generation,
            in_flight,
        };
        st.stop_receipt = Some(receipt.clone());
        Ok(receipt)
    }

    pub fn stop_now(&self, new_generation: u64) -> Result<StopCloseReceipt, SynoeEgressError> {
        let received = wall_now_ms();
        self.stop(new_generation, received, wall_now_ms().max(received))
    }

    /// Explicitly reopen egress only at a strictly newer generation.
    pub fn reopen_for_new_generation(&self, new_generation: u64) -> Result<(), SynoeEgressError> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if new_generation <= st.current_generation {
            return Err(SynoeEgressError::GenerationRollback {
                next: new_generation,
                current: st.current_generation,
            });
        }
        st.stopped = false;
        st.current_generation = new_generation;
        Ok(())
    }

    /// Atomically validate permit, policy, billing class, credential domain, persist intent,
    /// and register the request in-flight. Zero bytes are sent if any check fails.
    pub fn begin_send<F>(
        &self,
        permit: &SpendPermit,
        destination_policy: &DestinationPolicy,
        credentials: &IsolatedCredentialDomain,
        endpoint: &EgressEndpointSpec,
        now_ms: u64,
        persist_intent: F,
    ) -> Result<EgressSendLease, SynoeEgressError>
    where
        F: FnOnce(&EgressSendIntent) -> Result<(), String>,
    {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.stopped {
            st.blocked_after_close_count = st.blocked_after_close_count.saturating_add(1);
            return Err(SynoeEgressError::GateStopped {
                generation: st.current_generation,
            });
        }
        validate_begin_send_permit(permit, destination_policy, endpoint, st.current_generation)?;
        if st.used_permits.contains(&permit.permit_id) {
            return Err(SynoeEgressError::PermitReplay {
                permit_id: permit.permit_id.clone(),
            });
        }
        if st.used_request_ids.contains(&permit.request_id) {
            return Err(SynoeEgressError::DuplicateRequestId {
                request_id: permit.request_id.clone(),
            });
        }
        let credential = select_isolated_credential(permit, credentials, endpoint)?;
        let intent = EgressSendIntent {
            request_id: permit.request_id.clone(),
            permit_id: permit.permit_id.clone(),
            generation: permit.generation,
            policy_version: permit.policy_version,
            destination: permit.destination.clone(),
            account_id: endpoint.account_id.clone(),
            payload_digest: permit.payload_digest.clone(),
            max_output_tokens: permit.max_output_tokens,
            max_reasoning_tokens: permit.max_reasoning_tokens,
            created_at_ms: now_ms,
        };
        persist_intent(&intent).map_err(|reason| SynoeEgressError::IntentPersistFailed {
            request_id: permit.request_id.clone(),
            reason,
        })?;
        st.used_permits.insert(permit.permit_id.clone());
        st.used_request_ids.insert(permit.request_id.clone());
        let (cancel_flag, bytes_sent) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicUsize::new(0)),
        );
        let record = InFlightRecord {
            request_id: permit.request_id.clone(),
            permit_id: permit.permit_id.clone(),
            generation: permit.generation,
            destination: permit.destination.clone(),
            started_at_ms: now_ms,
            bytes_sent: 0,
        };
        st.in_flight.insert(
            permit.request_id.clone(),
            ActiveInFlight {
                record,
                cancel_flag: Arc::clone(&cancel_flag),
                bytes_sent: Arc::clone(&bytes_sent),
            },
        );
        Ok(EgressSendLease {
            intent,
            credential,
            cancel_flag,
            bytes_sent,
            state: Arc::clone(&self.state),
            finished: false,
        })
    }

    pub fn record_reconnect_event(&self, event: ZeroByteReconnectEvent) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reconnect_events
            .push(event);
    }
}

fn validate_begin_send_permit(
    p: &SpendPermit,
    policy: &DestinationPolicy,
    ep: &EgressEndpointSpec,
    current_gen: u64,
) -> Result<(), SynoeEgressError> {
    if p.permit_id.trim().is_empty() || p.request_id.trim().is_empty() {
        return Err(SynoeEgressError::InvalidPermit(
            "empty permit_id or request_id".into(),
        ));
    }
    if p.generation == 0 || p.generation != current_gen {
        return Err(SynoeEgressError::StaleGeneration {
            permit: p.generation,
            current: current_gen,
        });
    }
    if p.policy_version != policy.policy_version {
        return Err(SynoeEgressError::PolicyVersionMismatch {
            permit: p.policy_version,
            current: policy.policy_version,
        });
    }
    if !policy.allows(&p.destination) {
        return Err(SynoeEgressError::DestinationDenied {
            destination: p.destination.clone(),
        });
    }
    if ep.has_hidden_internal_loops {
        return Err(SynoeEgressError::HiddenInternalLoopsForbidden);
    }
    if !ep.supports_bounded_output {
        return Err(SynoeEgressError::UnboundedEndpointForbidden);
    }
    if p.max_output_tokens == 0 {
        return Err(SynoeEgressError::MissingOutputBound);
    }
    let bound = p
        .max_output_tokens
        .checked_add(p.max_reasoning_tokens)
        .ok_or(SynoeEgressError::InvalidBudgetBound)?;
    if p.reserved_tokens == 0 || bound > p.reserved_tokens {
        return Err(SynoeEgressError::InvalidBudgetBound);
    }
    if !is_valid_sha256_hex(&p.payload_digest) {
        return Err(SynoeEgressError::InvalidPayloadDigest);
    }
    Ok(())
}

fn select_isolated_credential(
    p: &SpendPermit,
    creds: &IsolatedCredentialDomain,
    ep: &EgressEndpointSpec,
) -> Result<CredentialHandle, SynoeEgressError> {
    if p.is_free_verified_no_billing {
        if !ep.billing_class.is_eligible_for_free_route() {
            return Err(SynoeEgressError::BillingClassRejectedForFreeRoute {
                account_id: ep.account_id.clone(),
                billing_class: ep.billing_class,
            });
        }
        creds.get_free_credential(&ep.account_id)
    } else {
        if ep.billing_class.is_eligible_for_free_route() {
            return Err(SynoeEgressError::BillingClassRejectedForPaidDomain {
                account_id: ep.account_id.clone(),
                billing_class: ep.billing_class,
            });
        }
        creds.get_paid_credential(&ep.account_id)
    }
}

/// Active send lease registered inside [`ControlledEgressGate`]; auto-unregisters on drop.
pub struct EgressSendLease {
    pub intent: EgressSendIntent,
    credential: CredentialHandle,
    cancel_flag: Arc<AtomicBool>,
    bytes_sent: Arc<AtomicUsize>,
    state: Arc<Mutex<GateState>>,
    finished: bool,
}

impl fmt::Debug for EgressSendLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EgressSendLease")
            .field("intent", &self.intent)
            .field("credential", &self.credential)
            .field("cancelled", &self.is_cancelled())
            .field("bytes_sent", &self.bytes_sent())
            .finish()
    }
}

impl EgressSendLease {
    #[must_use]
    pub fn credential(&self) -> &CredentialHandle {
        &self.credential
    }
    #[must_use]
    pub fn cancel_flag(&self) -> &AtomicBool {
        &self.cancel_flag
    }
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancel_flag.load(Ordering::SeqCst)
    }
    #[must_use]
    pub fn bytes_sent(&self) -> usize {
        self.bytes_sent.load(Ordering::SeqCst)
    }
    pub fn record_bytes_sent(&self, n: usize) {
        self.bytes_sent.fetch_add(n, Ordering::SeqCst);
    }
    pub fn finish(mut self) {
        self.remove_from_gate();
    }

    fn remove_from_gate(&mut self) {
        if !self.finished {
            self.finished = true;
            self.state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .in_flight
                .remove(&self.intent.request_id);
        }
    }
}

impl Drop for EgressSendLease {
    fn drop(&mut self) {
        self.remove_from_gate();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlledHttpResponse {
    pub status: u16,
    pub retry_after: Option<String>,
    pub retry_after_ms: Option<u64>,
    pub body: Vec<u8>,
    pub bytes_sent: usize,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ControlledHttpError {
    #[error("invalid endpoint url: {0}")]
    InvalidUrl(String),
    #[error("cancelled before connect (bytes_sent={bytes_sent})")]
    CancelledBeforeConnect { bytes_sent: usize },
    #[error("tcp connect failed with zero bytes sent: {message}")]
    ConnectFailedZeroBytes { message: String },
    #[error("cancelled in flight (bytes_sent={bytes_sent})")]
    CancelledInFlight { bytes_sent: usize },
    #[error("transport failure (bytes_sent={bytes_sent}): {message}")]
    TransportFailure { message: String, bytes_sent: usize },
}

impl ControlledHttpError {
    #[must_use]
    pub const fn bytes_sent(&self) -> usize {
        match self {
            Self::InvalidUrl(_) | Self::ConnectFailedZeroBytes { .. } => 0,
            Self::CancelledBeforeConnect { bytes_sent }
            | Self::CancelledInFlight { bytes_sent }
            | Self::TransportFailure { bytes_sent, .. } => *bytes_sent,
        }
    }
}

struct ParsedHttpTarget {
    host_header: String,
    addr: SocketAddr,
    path: String,
}

fn parse_http_target(base_url: &str, path: &str) -> Result<ParsedHttpTarget, ControlledHttpError> {
    let rest = base_url.strip_prefix("http://").ok_or_else(|| {
        ControlledHttpError::InvalidUrl("only http:// controlled endpoints supported".into())
    })?;
    let (authority, base_path) = rest
        .find('/')
        .map_or((rest, ""), |i| (&rest[..i], &rest[i..]));
    if authority.is_empty() {
        return Err(ControlledHttpError::InvalidUrl("missing host".into()));
    }
    let addr = authority
        .to_socket_addrs()
        .map_err(|e| ControlledHttpError::InvalidUrl(e.to_string()))?
        .next()
        .ok_or_else(|| {
            ControlledHttpError::InvalidUrl("host resolved to no socket address".into())
        })?;
    let trimmed = base_path.trim_end_matches('/');
    let full_path = if path.is_empty() {
        if base_path.is_empty() {
            "/".into()
        } else {
            base_path.into()
        }
    } else if path.starts_with('/') {
        format!("{trimmed}{path}")
    } else {
        format!("{trimmed}/{path}")
    };
    Ok(ParsedHttpTarget {
        host_header: authority.to_string(),
        addr,
        path: full_path,
    })
}

/// Send one controlled HTTP/1.1 POST request directly to `base_url` with zero proxy fallback
/// and zero internal retry.
#[allow(clippy::too_many_arguments)]
pub fn send_controlled_http_once(
    base_url: &str,
    path: &str,
    bearer_token: &str,
    body: &[u8],
    connect_timeout: Duration,
    read_timeout: Duration,
    cancel_flag: &AtomicBool,
    now_ms: u64,
    mut on_bytes_sent: impl FnMut(usize),
) -> Result<ControlledHttpResponse, ControlledHttpError> {
    let target = parse_http_target(base_url, path)?;
    if cancel_flag.load(Ordering::SeqCst) {
        return Err(ControlledHttpError::CancelledBeforeConnect { bytes_sent: 0 });
    }
    let mut stream = TcpStream::connect_timeout(&target.addr, connect_timeout).map_err(|e| {
        ControlledHttpError::ConnectFailedZeroBytes {
            message: e.to_string(),
        }
    })?;
    let _ = stream.set_write_timeout(Some(read_timeout.max(READ_POLL_SLICE)));
    let _ = stream.set_read_timeout(Some(
        READ_POLL_SLICE.min(read_timeout.max(Duration::from_millis(1))),
    ));
    if cancel_flag.load(Ordering::SeqCst) {
        return Err(ControlledHttpError::CancelledBeforeConnect { bytes_sent: 0 });
    }
    let header = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        target.path,
        target.host_header,
        bearer_token,
        body.len()
    );
    let mut bytes_sent = 0usize;
    write_all_counted(
        &mut stream,
        header.as_bytes(),
        &mut bytes_sent,
        &mut on_bytes_sent,
        cancel_flag,
    )?;
    write_all_counted(
        &mut stream,
        body,
        &mut bytes_sent,
        &mut on_bytes_sent,
        cancel_flag,
    )?;
    let raw = read_http_response(&mut stream, read_timeout, cancel_flag, bytes_sent)?;
    parse_http_response(&raw, now_ms, bytes_sent)
}

/// Allows **at most one** reconnect to the exact same endpoint only when TCP connect failed
/// with zero bytes sent.
#[allow(clippy::too_many_arguments)]
pub fn send_controlled_http_with_zero_byte_reconnect(
    gate: &ControlledEgressGate,
    lease: &EgressSendLease,
    base_url: &str,
    path: &str,
    body: &[u8],
    connect_timeout: Duration,
    read_timeout: Duration,
    now_ms: u64,
) -> (Result<ControlledHttpResponse, ControlledHttpError>, u32) {
    let first = send_controlled_http_once(
        base_url,
        path,
        lease.credential().bearer_token(),
        body,
        connect_timeout,
        read_timeout,
        lease.cancel_flag(),
        now_ms,
        |n| lease.record_bytes_sent(n),
    );
    match first {
        Err(ControlledHttpError::ConnectFailedZeroBytes { message })
            if !lease.is_cancelled() && lease.bytes_sent() == 0 =>
        {
            gate.record_reconnect_event(ZeroByteReconnectEvent {
                request_id: lease.intent.request_id.clone(),
                permit_id: lease.intent.permit_id.clone(),
                destination: lease.intent.destination.clone(),
                reason: message,
                at_ms: now_ms,
            });
            (
                send_controlled_http_once(
                    base_url,
                    path,
                    lease.credential().bearer_token(),
                    body,
                    connect_timeout,
                    read_timeout,
                    lease.cancel_flag(),
                    now_ms,
                    |n| lease.record_bytes_sent(n),
                ),
                1,
            )
        }
        other => (other, 0),
    }
}

fn write_all_counted(
    stream: &mut TcpStream,
    mut buf: &[u8],
    bytes_sent: &mut usize,
    on_bytes_sent: &mut impl FnMut(usize),
    cancel_flag: &AtomicBool,
) -> Result<(), ControlledHttpError> {
    while !buf.is_empty() {
        if cancel_flag.load(Ordering::SeqCst) {
            return Err(if *bytes_sent == 0 {
                ControlledHttpError::CancelledBeforeConnect { bytes_sent: 0 }
            } else {
                ControlledHttpError::CancelledInFlight {
                    bytes_sent: *bytes_sent,
                }
            });
        }
        match stream.write(buf) {
            Ok(0) => {
                return Err(ControlledHttpError::TransportFailure {
                    message: "socket write returned 0 bytes".into(),
                    bytes_sent: *bytes_sent,
                });
            }
            Ok(n) => {
                *bytes_sent = bytes_sent.saturating_add(n);
                on_bytes_sent(n);
                buf = &buf[n..];
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => {
                return Err(ControlledHttpError::TransportFailure {
                    message: e.to_string(),
                    bytes_sent: *bytes_sent,
                });
            }
        }
    }
    Ok(())
}

fn read_http_response(
    stream: &mut TcpStream,
    read_timeout: Duration,
    cancel_flag: &AtomicBool,
    bytes_sent: usize,
) -> Result<Vec<u8>, ControlledHttpError> {
    let deadline = Instant::now() + read_timeout;
    let (mut out, mut chunk, mut expected_total) = (Vec::new(), [0u8; 4096], None);
    loop {
        if cancel_flag.load(Ordering::SeqCst) {
            return Err(ControlledHttpError::CancelledInFlight { bytes_sent });
        }
        if Instant::now() >= deadline {
            return Err(ControlledHttpError::TransportFailure {
                message: "read timeout".into(),
                bytes_sent,
            });
        }
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                out.extend_from_slice(&chunk[..n]);
                if out.len() > MAX_HEADER_BYTES + MAX_RESPONSE_BODY_BYTES {
                    return Err(ControlledHttpError::TransportFailure {
                        message: "response exceeded maximum size".into(),
                        bytes_sent,
                    });
                }
                if expected_total.is_none()
                    && let Some(pos) = find_header_end(&out)
                    && let Some(cl) = parse_content_length(&out[..pos])
                {
                    expected_total = Some(pos + 4 + cl);
                }
                if expected_total.is_some_and(|t| out.len() >= t) {
                    break;
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => {
                return Err(ControlledHttpError::TransportFailure {
                    message: e.to_string(),
                    bytes_sent,
                });
            }
        }
    }
    Ok(out)
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_content_length(header_bytes: &[u8]) -> Option<usize> {
    std::str::from_utf8(header_bytes)
        .ok()?
        .lines()
        .skip(1)
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())
                .flatten()
        })
}

fn parse_http_response(
    raw: &[u8],
    now_ms: u64,
    bytes_sent: usize,
) -> Result<ControlledHttpResponse, ControlledHttpError> {
    let fail = |message: String| ControlledHttpError::TransportFailure {
        message,
        bytes_sent,
    };
    let header_end =
        find_header_end(raw).ok_or_else(|| fail("incomplete HTTP response headers".into()))?;
    let header_text = std::str::from_utf8(&raw[..header_end])
        .map_err(|e| fail(format!("invalid header UTF-8: {e}")))?;
    let mut lines = header_text.lines();
    let status_line = lines
        .next()
        .ok_or_else(|| fail("missing HTTP status line".into()))?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| fail(format!("invalid HTTP status line: {status_line}")))?;
    let (mut retry_after, mut is_chunked) = (None, false);
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let (key, val) = (k.trim(), v.trim());
            if key.eq_ignore_ascii_case("retry-after") {
                retry_after = Some(val.to_string());
            } else if key.eq_ignore_ascii_case("transfer-encoding")
                && val.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            }
        }
    }
    let body_slice = &raw[header_end + 4..];
    let body = if is_chunked {
        decode_chunked_body(body_slice, bytes_sent)?
    } else {
        body_slice.to_vec()
    };
    let retry_after_ms = retry_after
        .as_deref()
        .and_then(|r| parse_retry_after_ms(r, now_ms));
    Ok(ControlledHttpResponse {
        status,
        retry_after,
        retry_after_ms,
        body,
        bytes_sent,
    })
}

fn decode_chunked_body(raw: &[u8], bytes_sent: usize) -> Result<Vec<u8>, ControlledHttpError> {
    let fail = |msg: &str| ControlledHttpError::TransportFailure {
        message: msg.into(),
        bytes_sent,
    };
    let (mut out, mut pos) = (Vec::new(), 0usize);
    while pos < raw.len() {
        let rel_end = raw[pos..]
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| fail("truncated chunk size"))?;
        let line = std::str::from_utf8(&raw[pos..pos + rel_end])
            .map_err(|_| fail("invalid chunk size UTF-8"))?;
        let hex = line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(hex, 16).map_err(|_| fail("invalid chunk size"))?;
        pos += rel_end + 2;
        if size == 0 {
            break;
        }
        if pos + size + 2 > raw.len() {
            return Err(fail("truncated chunk payload"));
        }
        out.extend_from_slice(&raw[pos..pos + size]);
        pos += size + 2;
    }
    Ok(out)
}
