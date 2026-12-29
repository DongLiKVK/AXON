//! Per-request spend permit and free-endpoint fault budget ledger (V1.1.2 §6.5–6.7, U01, L05).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::synoe_protocol::is_valid_sha256_hex;
use crate::types::validate_id;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SynoeBudgetError {
    #[error("invalid identifier for {field}: {reason}")]
    InvalidIdentifier { field: &'static str, reason: String },
    #[error("invalid payload_digest: must be 64 lowercase hex characters")]
    InvalidPayloadDigest,
    #[error("stale generation: permit={permit}, current={current}")]
    StaleGeneration { permit: u64, current: u64 },
    #[error("invalid spend permit: {reason}")]
    InvalidPermit { reason: String },
    #[error("root task already registered: {root_task_id}")]
    RootAlreadyRegistered { root_task_id: String },
    #[error("root task not found: {root_task_id}")]
    RootNotFound { root_task_id: String },
    #[error("task {task_id} bound to root {expected_root}, cannot charge {actual_root}")]
    RootTaskMismatch {
        task_id: String,
        expected_root: String,
        actual_root: String,
    },
    #[error("duplicate request_id: {request_id}")]
    DuplicateRequestId { request_id: String },
    #[error("request not found: {request_id}")]
    RequestNotFound { request_id: String },
    #[error("invalid request transition for {request_id}: {reason}")]
    InvalidRequestTransition { request_id: String, reason: String },
    #[error("conflicting receipt for {request_id}: receipt_id={receipt_id}")]
    ConflictingReceipt {
        request_id: String,
        receipt_id: String,
    },
    #[error(
        "insufficient {scope} budget ({resource}): requested={requested}, available={available}"
    )]
    InsufficientBudget {
        scope: &'static str,
        resource: &'static str,
        requested: u64,
        available: u64,
    },
    #[error("budget overrun on {scope} for {request_id}: actual={actual}, capacity={capacity}")]
    BudgetOverrun {
        scope: &'static str,
        request_id: String,
        actual: u64,
        capacity: u64,
    },
    #[error("fault sub-limit exceeds existing hard cap: {reason}")]
    FaultSubLimitExceedsCap { reason: String },
    #[error("conservation violated on {scope}: {reason}")]
    ConservationViolated { scope: String, reason: String },
    #[error("arithmetic overflow while updating {0}")]
    ArithmeticOverflow(&'static str),
}

impl SynoeBudgetError {
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidIdentifier { .. } => "invalid_identifier",
            Self::InvalidPayloadDigest => "invalid_payload_digest",
            Self::StaleGeneration { .. } => "stale_generation",
            Self::InvalidPermit { .. } => "invalid_permit",
            Self::RootAlreadyRegistered { .. } => "root_already_registered",
            Self::RootNotFound { .. } => "root_not_found",
            Self::RootTaskMismatch { .. } => "root_task_mismatch",
            Self::DuplicateRequestId { .. } => "duplicate_request_id",
            Self::RequestNotFound { .. } => "request_not_found",
            Self::InvalidRequestTransition { .. } => "invalid_request_transition",
            Self::ConflictingReceipt { .. } => "conflicting_receipt",
            Self::InsufficientBudget { .. } => "insufficient_budget",
            Self::BudgetOverrun { .. } => "budget_overrun",
            Self::FaultSubLimitExceedsCap { .. } => "fault_sub_limit_exceeds_cap",
            Self::ConservationViolated { .. } => "conservation_violated",
            Self::ArithmeticOverflow(_) => "arithmetic_overflow",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct SpendPermit {
    pub permit_id: String,
    pub request_id: String,
    pub run_id: String,
    pub task_id: String,
    pub root_task_id: String,
    pub attempt_id: String,
    pub generation: u64,
    pub policy_version: u64,
    pub model: String,
    pub destination: String,
    pub payload_digest: String,
    pub max_output_tokens: u64,
    pub max_reasoning_tokens: u64,
    pub reserved_tokens: u64,
    pub is_free_verified_no_billing: bool,
    pub issued_at_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct FreeFaultSubLimit {
    pub max_fault_calls: u64,
    pub max_fault_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LedgerRequestState {
    Reserved,
    Settled {
        actual_tokens: u64,
        receipt_id: String,
    },
    UnknownConservativeFree {
        upper_bound_tokens: u64,
    },
    UnknownHeldPaid {
        held_tokens: u64,
        reason: String,
    },
    Released {
        reason: String,
    },
}

impl LedgerRequestState {
    #[must_use]
    pub const fn actual_tokens(&self) -> Option<u64> {
        match self {
            Self::Settled { actual_tokens, .. } => Some(*actual_tokens),
            Self::Reserved
            | Self::UnknownConservativeFree { .. }
            | Self::UnknownHeldPaid { .. }
            | Self::Released { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct LedgerRequestRecord {
    pub permit: SpendPermit,
    pub local_slot_released: bool,
    pub state: LedgerRequestState,
    pub applied_receipt_ids: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct TokenCapBucket {
    pub limit_tokens: u64,
    pub limit_calls: u64,
    pub reserved_tokens: u64,
    pub settled_tokens: u64,
    pub conservative_free_unknown_tokens: u64,
    pub calls_reserved: u64,
    pub calls_used: u64,
    pub fault_calls_used: u64,
    pub fault_tokens_used: u64,
}

fn add_u64(slot: &mut u64, d: u64, ctx: &'static str) -> Result<(), SynoeBudgetError> {
    *slot = slot
        .checked_add(d)
        .ok_or(SynoeBudgetError::ArithmeticOverflow(ctx))?;
    Ok(())
}

fn sub_u64(slot: &mut u64, d: u64, ctx: &'static str) -> Result<(), SynoeBudgetError> {
    *slot = slot
        .checked_sub(d)
        .ok_or(SynoeBudgetError::ArithmeticOverflow(ctx))?;
    Ok(())
}

impl TokenCapBucket {
    #[must_use]
    pub const fn new(limit_tokens: u64, limit_calls: u64) -> Self {
        Self {
            limit_tokens,
            limit_calls,
            reserved_tokens: 0,
            settled_tokens: 0,
            conservative_free_unknown_tokens: 0,
            calls_reserved: 0,
            calls_used: 0,
            fault_calls_used: 0,
            fault_tokens_used: 0,
        }
    }

    #[must_use]
    pub fn committed_tokens(&self) -> Option<u64> {
        self.reserved_tokens
            .checked_add(self.settled_tokens)?
            .checked_add(self.conservative_free_unknown_tokens)
    }

    #[must_use]
    pub fn available_tokens(&self) -> u64 {
        self.committed_tokens()
            .and_then(|c| self.limit_tokens.checked_sub(c))
            .unwrap_or(0)
    }

    #[must_use]
    pub fn available_calls(&self) -> u64 {
        self.calls_reserved
            .checked_add(self.calls_used)
            .and_then(|c| self.limit_calls.checked_sub(c))
            .unwrap_or(0)
    }

    fn check_reserve(&self, scope: &'static str, tokens: u64) -> Result<(), SynoeBudgetError> {
        if self.available_calls() < 1 {
            return Err(SynoeBudgetError::InsufficientBudget {
                scope,
                resource: "calls",
                requested: 1,
                available: self.available_calls(),
            });
        }
        let avail = self.available_tokens();
        if avail < tokens {
            return Err(SynoeBudgetError::InsufficientBudget {
                scope,
                resource: "tokens",
                requested: tokens,
                available: avail,
            });
        }
        Ok(())
    }

    fn apply_reserve(&mut self, tokens: u64) -> Result<(), SynoeBudgetError> {
        add_u64(&mut self.reserved_tokens, tokens, "reserved_tokens")?;
        add_u64(&mut self.calls_reserved, 1, "calls_reserved")
    }

    fn apply_release(&mut self, tokens: u64) -> Result<(), SynoeBudgetError> {
        sub_u64(&mut self.reserved_tokens, tokens, "reserved_tokens_sub")?;
        sub_u64(&mut self.calls_reserved, 1, "calls_reserved_sub")
    }

    fn apply_free_unknown(&mut self, tokens: u64) -> Result<(), SynoeBudgetError> {
        sub_u64(&mut self.reserved_tokens, tokens, "reserved_tokens_sub")?;
        add_u64(
            &mut self.conservative_free_unknown_tokens,
            tokens,
            "conservative_free_unknown_tokens",
        )?;
        sub_u64(&mut self.calls_reserved, 1, "calls_reserved_sub")?;
        add_u64(&mut self.calls_used, 1, "calls_used")?;
        add_u64(&mut self.fault_calls_used, 1, "fault_calls_used")?;
        add_u64(&mut self.fault_tokens_used, tokens, "fault_tokens_used")
    }

    fn apply_settle(
        &mut self,
        prior: &LedgerRequestState,
        actual: u64,
    ) -> Result<(), SynoeBudgetError> {
        match prior {
            LedgerRequestState::UnknownConservativeFree { upper_bound_tokens } => {
                sub_u64(
                    &mut self.conservative_free_unknown_tokens,
                    *upper_bound_tokens,
                    "conservative_sub",
                )?;
                add_u64(&mut self.settled_tokens, actual, "settled_add")?;
                self.fault_tokens_used = self
                    .fault_tokens_used
                    .saturating_sub(*upper_bound_tokens)
                    .saturating_add(actual);
                Ok(())
            }
            LedgerRequestState::UnknownHeldPaid { held_tokens, .. } => {
                sub_u64(&mut self.reserved_tokens, *held_tokens, "reserved_sub")?;
                add_u64(&mut self.settled_tokens, actual, "settled_add")?;
                sub_u64(&mut self.calls_reserved, 1, "calls_reserved_sub")?;
                add_u64(&mut self.calls_used, 1, "calls_used_add")
            }
            _ => Err(SynoeBudgetError::InvalidRequestTransition {
                request_id: String::new(),
                reason: "not settleable".into(),
            }),
        }
    }

    fn verify(&self, scope: &str) -> Result<(), SynoeBudgetError> {
        let bad = |reason: String| SynoeBudgetError::ConservationViolated {
            scope: scope.into(),
            reason,
        };
        let committed = self
            .committed_tokens()
            .ok_or_else(|| bad("token sum overflow".into()))?;
        if committed > self.limit_tokens {
            return Err(bad(format!(
                "committed {committed} > limit {}",
                self.limit_tokens
            )));
        }
        let calls = self
            .calls_reserved
            .checked_add(self.calls_used)
            .ok_or_else(|| bad("call sum overflow".into()))?;
        if calls > self.limit_calls {
            return Err(bad(format!("calls {calls} > limit {}", self.limit_calls)));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ReconcileOutcome {
    Applied {
        request_id: String,
        receipt_id: String,
        actual_tokens: u64,
        restored_tokens: u64,
        root_available_tokens: u64,
        global_available_tokens: u64,
    },
    DuplicateIgnored {
        request_id: String,
        receipt_id: String,
        root_available_tokens: u64,
        global_available_tokens: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct FreeFaultBudgetLedger {
    pub global: TokenCapBucket,
    pub roots: BTreeMap<String, TokenCapBucket>,
    pub task_to_root: BTreeMap<String, String>,
    pub fault_sub_limit: Option<FreeFaultSubLimit>,
    pub requests: BTreeMap<String, LedgerRequestRecord>,
}

fn check_id(field: &'static str, value: &str) -> Result<(), SynoeBudgetError> {
    validate_id(field, value).map_err(|e| SynoeBudgetError::InvalidIdentifier {
        field,
        reason: e.to_string(),
    })
}

fn validate_permit(p: &SpendPermit, current_gen: u64) -> Result<(), SynoeBudgetError> {
    for (field, val) in [
        ("permit_id", &p.permit_id),
        ("request_id", &p.request_id),
        ("run_id", &p.run_id),
        ("task_id", &p.task_id),
        ("root_task_id", &p.root_task_id),
        ("attempt_id", &p.attempt_id),
        ("model", &p.model),
        ("destination", &p.destination),
    ] {
        check_id(field, val)?;
    }
    if !is_valid_sha256_hex(&p.payload_digest) {
        return Err(SynoeBudgetError::InvalidPayloadDigest);
    }
    if p.generation == 0 || p.generation != current_gen {
        return Err(SynoeBudgetError::StaleGeneration {
            permit: p.generation,
            current: current_gen,
        });
    }
    if p.reserved_tokens == 0 {
        return Err(SynoeBudgetError::InvalidPermit {
            reason: "reserved_tokens must be > 0".into(),
        });
    }
    let bound = p
        .max_output_tokens
        .checked_add(p.max_reasoning_tokens)
        .ok_or(SynoeBudgetError::ArithmeticOverflow(
            "output_plus_reasoning",
        ))?;
    if bound > p.reserved_tokens {
        return Err(SynoeBudgetError::InvalidPermit {
            reason: "max_output_tokens + max_reasoning_tokens > reserved_tokens".into(),
        });
    }
    Ok(())
}

impl FreeFaultBudgetLedger {
    #[must_use]
    pub const fn new(global_limit_tokens: u64, global_limit_calls: u64) -> Self {
        Self {
            global: TokenCapBucket::new(global_limit_tokens, global_limit_calls),
            roots: BTreeMap::new(),
            task_to_root: BTreeMap::new(),
            fault_sub_limit: None,
            requests: BTreeMap::new(),
        }
    }

    pub fn register_root(
        &mut self,
        root_task_id: &str,
        limit_tokens: u64,
        limit_calls: u64,
    ) -> Result<(), SynoeBudgetError> {
        check_id("root_task_id", root_task_id)?;
        if self.roots.contains_key(root_task_id) || self.task_to_root.contains_key(root_task_id) {
            return Err(SynoeBudgetError::RootAlreadyRegistered {
                root_task_id: root_task_id.into(),
            });
        }
        self.roots.insert(
            root_task_id.into(),
            TokenCapBucket::new(limit_tokens, limit_calls),
        );
        self.task_to_root
            .insert(root_task_id.into(), root_task_id.into());
        Ok(())
    }

    pub fn register_child_task(
        &mut self,
        task_id: &str,
        parent_id: &str,
    ) -> Result<String, SynoeBudgetError> {
        check_id("task_id", task_id)?;
        check_id("parent_or_root_task_id", parent_id)?;
        let root_id = self.task_to_root.get(parent_id).cloned().ok_or_else(|| {
            SynoeBudgetError::RootNotFound {
                root_task_id: parent_id.into(),
            }
        })?;
        if let Some(existing) = self.task_to_root.get(task_id) {
            if existing != &root_id {
                return Err(SynoeBudgetError::RootTaskMismatch {
                    task_id: task_id.into(),
                    expected_root: existing.clone(),
                    actual_root: root_id,
                });
            }
            return Ok(existing.clone());
        }
        self.task_to_root.insert(task_id.into(), root_id.clone());
        Ok(root_id)
    }

    pub fn set_fault_sub_limit(
        &mut self,
        limit: FreeFaultSubLimit,
    ) -> Result<(), SynoeBudgetError> {
        if limit.max_fault_tokens > self.global.limit_tokens {
            return Err(SynoeBudgetError::FaultSubLimitExceedsCap {
                reason: "max_fault_tokens > global limit_tokens".into(),
            });
        }
        if limit.max_fault_calls > self.global.limit_calls {
            return Err(SynoeBudgetError::FaultSubLimitExceedsCap {
                reason: "max_fault_calls > global limit_calls".into(),
            });
        }
        self.fault_sub_limit = Some(limit);
        Ok(())
    }

    pub fn reserve(
        &mut self,
        permit: SpendPermit,
        current_gen: u64,
    ) -> Result<(), SynoeBudgetError> {
        validate_permit(&permit, current_gen)?;
        if self.requests.contains_key(&permit.request_id) {
            return Err(SynoeBudgetError::DuplicateRequestId {
                request_id: permit.request_id,
            });
        }
        let bound_root = self
            .task_to_root
            .get(&permit.task_id)
            .cloned()
            .unwrap_or_else(|| permit.root_task_id.clone());
        if bound_root != permit.root_task_id {
            return Err(SynoeBudgetError::RootTaskMismatch {
                task_id: permit.task_id,
                expected_root: bound_root,
                actual_root: permit.root_task_id,
            });
        }
        let root = self
            .roots
            .get(&bound_root)
            .ok_or_else(|| SynoeBudgetError::RootNotFound {
                root_task_id: bound_root.clone(),
            })?;
        self.global
            .check_reserve("global", permit.reserved_tokens)?;
        root.check_reserve("root", permit.reserved_tokens)?;
        let tokens = permit.reserved_tokens;
        self.global.apply_reserve(tokens)?;
        self.roots
            .get_mut(&bound_root)
            .ok_or_else(|| SynoeBudgetError::RootNotFound {
                root_task_id: bound_root.clone(),
            })?
            .apply_reserve(tokens)?;
        self.task_to_root
            .entry(permit.task_id.clone())
            .or_insert(bound_root);
        let req_id = permit.request_id.clone();
        self.requests.insert(
            req_id,
            LedgerRequestRecord {
                permit,
                local_slot_released: false,
                state: LedgerRequestState::Reserved,
                applied_receipt_ids: BTreeSet::new(),
            },
        );
        self.verify_invariants()
    }

    fn transition_reserved_both(
        &mut self,
        root_id: &str,
        tokens: u64,
        free_unknown: bool,
    ) -> Result<(), SynoeBudgetError> {
        let root = self
            .roots
            .get_mut(root_id)
            .ok_or_else(|| SynoeBudgetError::RootNotFound {
                root_task_id: root_id.into(),
            })?;
        if free_unknown {
            self.global.apply_free_unknown(tokens)?;
            root.apply_free_unknown(tokens)
        } else {
            self.global.apply_release(tokens)?;
            root.apply_release(tokens)
        }
    }

    pub fn mark_unknown_on_transport_failure(
        &mut self,
        request_id: &str,
        release_local_slot: bool,
        reason: &str,
    ) -> Result<LedgerRequestState, SynoeBudgetError> {
        let (root_id, tokens, is_free) = self.require_reserved(request_id)?;
        let new_state = if is_free {
            self.transition_reserved_both(&root_id, tokens, true)?;
            LedgerRequestState::UnknownConservativeFree {
                upper_bound_tokens: tokens,
            }
        } else {
            LedgerRequestState::UnknownHeldPaid {
                held_tokens: tokens,
                reason: reason.into(),
            }
        };
        let rec =
            self.requests
                .get_mut(request_id)
                .ok_or_else(|| SynoeBudgetError::RequestNotFound {
                    request_id: request_id.into(),
                })?;
        rec.local_slot_released = release_local_slot;
        rec.state = new_state.clone();
        self.verify_invariants()?;
        Ok(new_state)
    }

    pub fn release_proven_unsent(
        &mut self,
        request_id: &str,
        reason: &str,
    ) -> Result<(), SynoeBudgetError> {
        let (root_id, tokens, _) = self.require_reserved(request_id)?;
        self.transition_reserved_both(&root_id, tokens, false)?;
        let rec =
            self.requests
                .get_mut(request_id)
                .ok_or_else(|| SynoeBudgetError::RequestNotFound {
                    request_id: request_id.into(),
                })?;
        rec.local_slot_released = true;
        rec.state = LedgerRequestState::Released {
            reason: reason.into(),
        };
        self.verify_invariants()
    }

    fn require_reserved(&self, request_id: &str) -> Result<(String, u64, bool), SynoeBudgetError> {
        let rec =
            self.requests
                .get(request_id)
                .ok_or_else(|| SynoeBudgetError::RequestNotFound {
                    request_id: request_id.into(),
                })?;
        if rec.state != LedgerRequestState::Reserved {
            return Err(SynoeBudgetError::InvalidRequestTransition {
                request_id: request_id.into(),
                reason: "must be Reserved".into(),
            });
        }
        Ok((
            rec.permit.root_task_id.clone(),
            rec.permit.reserved_tokens,
            rec.permit.is_free_verified_no_billing,
        ))
    }

    pub fn reconcile_receipt(
        &mut self,
        request_id: &str,
        receipt_id: &str,
        actual_tokens: u64,
    ) -> Result<ReconcileOutcome, SynoeBudgetError> {
        check_id("request_id", request_id)?;
        check_id("receipt_id", receipt_id)?;
        let (root_id, prior, reserved_tokens, dup) = {
            let rec =
                self.requests
                    .get(request_id)
                    .ok_or_else(|| SynoeBudgetError::RequestNotFound {
                        request_id: request_id.into(),
                    })?;
            (
                rec.permit.root_task_id.clone(),
                rec.state.clone(),
                rec.permit.reserved_tokens,
                rec.applied_receipt_ids.contains(receipt_id),
            )
        };
        if dup {
            return Ok(ReconcileOutcome::DuplicateIgnored {
                request_id: request_id.into(),
                receipt_id: receipt_id.into(),
                root_available_tokens: self.available_tokens_root(&root_id).unwrap_or(0),
                global_available_tokens: self.available_tokens_global(),
            });
        }
        if matches!(prior, LedgerRequestState::Settled { .. }) {
            return Err(SynoeBudgetError::ConflictingReceipt {
                request_id: request_id.into(),
                receipt_id: receipt_id.into(),
            });
        }
        let norm = match prior {
            LedgerRequestState::Reserved => LedgerRequestState::UnknownHeldPaid {
                held_tokens: reserved_tokens,
                reason: "direct_settlement".into(),
            },
            other => other,
        };
        let held = match &norm {
            LedgerRequestState::UnknownConservativeFree { upper_bound_tokens } => {
                *upper_bound_tokens
            }
            LedgerRequestState::UnknownHeldPaid { held_tokens, .. } => *held_tokens,
            _ => {
                return Err(SynoeBudgetError::InvalidRequestTransition {
                    request_id: request_id.into(),
                    reason: "cannot settle released request".into(),
                });
            }
        };
        let root_before = self.available_tokens_root(&root_id).unwrap_or(0);
        let global_cap = held.saturating_add(self.global.available_tokens());
        let root_cap = held.saturating_add(root_before);
        for (scope, cap) in [("global", global_cap), ("root", root_cap)] {
            if actual_tokens > cap {
                return Err(SynoeBudgetError::BudgetOverrun {
                    scope,
                    request_id: request_id.into(),
                    actual: actual_tokens,
                    capacity: cap,
                });
            }
        }
        self.global.apply_settle(&norm, actual_tokens)?;
        let root_mut =
            self.roots
                .get_mut(&root_id)
                .ok_or_else(|| SynoeBudgetError::RootNotFound {
                    root_task_id: root_id.clone(),
                })?;
        root_mut.apply_settle(&norm, actual_tokens)?;
        let root_after = root_mut.available_tokens();
        let rec =
            self.requests
                .get_mut(request_id)
                .ok_or_else(|| SynoeBudgetError::RequestNotFound {
                    request_id: request_id.into(),
                })?;
        rec.local_slot_released = true;
        rec.applied_receipt_ids.insert(receipt_id.into());
        rec.state = LedgerRequestState::Settled {
            actual_tokens,
            receipt_id: receipt_id.into(),
        };
        self.verify_invariants()?;
        Ok(ReconcileOutcome::Applied {
            request_id: request_id.into(),
            receipt_id: receipt_id.into(),
            actual_tokens,
            restored_tokens: root_after.saturating_sub(root_before),
            root_available_tokens: root_after,
            global_available_tokens: self.available_tokens_global(),
        })
    }

    #[must_use]
    pub fn can_auto_recover_free_fault(&self, root_task_id: &str) -> bool {
        let (Some(limit), Some(root)) = (self.fault_sub_limit, self.roots.get(root_task_id)) else {
            return false;
        };
        self.global.fault_calls_used < limit.max_fault_calls
            && self.global.fault_tokens_used < limit.max_fault_tokens
            && root.fault_calls_used < limit.max_fault_calls
            && root.fault_tokens_used < limit.max_fault_tokens
            && self.global.available_calls() > 0
            && root.available_calls() > 0
            && self.global.available_tokens() > 0
            && root.available_tokens() > 0
    }

    #[must_use]
    pub fn available_tokens_root(&self, root_task_id: &str) -> Option<u64> {
        self.roots
            .get(root_task_id)
            .map(TokenCapBucket::available_tokens)
    }

    #[must_use]
    pub fn available_tokens_global(&self) -> u64 {
        self.global.available_tokens()
    }

    pub fn verify_invariants(&self) -> Result<(), SynoeBudgetError> {
        self.global.verify("global")?;
        for (id, bucket) in &self.roots {
            bucket.verify(id)?;
        }
        Ok(())
    }
}
