//! Multi-unit integer budget ledger with checked arithmetic and unknown-cost tracking.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::CoreError;
use crate::types::validate_id;

/// Compute lowercase hex SHA-256 digest of arbitrary bytes.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Pure preflight for a single reservation. The ledger remains authoritative
/// if its balance changes between the decision and the settlement command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettlementHold<'a> {
    Unknown(&'a str),
    Overrun { actual: u64, capacity: u64 },
}

/// Unknown usage is never a zero-cost settlement. Equality at the cap is allowed.
pub fn decide_settlement(
    reserved: u64,
    available: u64,
    actual: Result<u64, &str>,
) -> Result<u64, SettlementHold<'_>> {
    let actual = actual.map_err(SettlementHold::Unknown)?;
    let capacity = reserved.saturating_add(available);
    if actual > capacity {
        Err(SettlementHold::Overrun { actual, capacity })
    } else {
        Ok(actual)
    }
}

/// Specification for initializing a budget account in one explicit unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetUnitSpec {
    pub unit: String,
    pub is_real_currency: bool,
    pub initial: u64,
}

/// Per-unit budget balance accounting.
///
/// Conservation invariant:
/// `available + reserved + settled == initial` AND `reserved >= unknown_held`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetAccount {
    pub unit: String,
    pub is_real_currency: bool,
    pub initial: u64,
    pub available: u64,
    pub reserved: u64,
    pub settled: u64,
    pub unknown_pending_count: u64,
    pub unknown_held: u64,
}

/// Lifecycle state of an individual budget reservation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReservationStatus {
    Active { amount: u64 },
    Settled { reserved: u64, actual: u64 },
    UnknownPending { held: u64, reason: String },
    Released { amount: u64 },
}

impl ReservationStatus {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Active { .. } => "active",
            Self::Settled { .. } => "settled",
            Self::UnknownPending { .. } => "unknown_pending",
            Self::Released { .. } => "released",
        }
    }
}

/// Record of a single budget reservation bound to a task and optional attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Reservation {
    pub reservation_id: String,
    pub task_id: String,
    pub attempt_id: Option<String>,
    pub unit: String,
    pub reserved_amount: u64,
    pub status: ReservationStatus,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

/// Pure, zero-allocation budget balance kernel.
///
/// Conservation invariant:
/// `available + reserved + settled == initial` AND `reserved >= unknown_held`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetBalances {
    pub initial: u64,
    pub available: u64,
    pub reserved: u64,
    pub settled: u64,
    pub unknown_pending_count: u64,
    pub unknown_held: u64,
}

/// Zero-allocation error produced by [`BudgetBalances`] operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetOpError {
    InvalidReserveAmount,
    InsufficientBudget {
        requested: u64,
        available: u64,
    },
    BudgetOverrun {
        reserved: u64,
        actual: u64,
        available: u64,
    },
    ArithmeticOverflow(&'static str),
    ConservationViolated {
        initial: u64,
        available: u64,
        reserved: u64,
        settled: u64,
        unknown_held: u64,
    },
}

impl BudgetOpError {
    pub fn into_core_error(self, unit: &str) -> CoreError {
        match self {
            Self::InvalidReserveAmount => CoreError::InvalidAmount {
                field: "reserve_amount",
                reason: "must be greater than zero".to_string(),
            },
            Self::InsufficientBudget {
                requested,
                available,
            } => CoreError::InsufficientBudget {
                unit: unit.to_string(),
                requested,
                available,
            },
            Self::BudgetOverrun {
                reserved,
                actual,
                available,
            } => CoreError::BudgetOverrun {
                unit: unit.to_string(),
                reserved,
                actual,
                available,
            },
            Self::ArithmeticOverflow(prefix) => CoreError::ArithmeticOverflow {
                context: overflow_context(prefix, unit),
            },
            Self::ConservationViolated {
                initial,
                available,
                reserved,
                settled,
                unknown_held,
            } => CoreError::ConservationViolated {
                unit: unit.to_string(),
                initial,
                available,
                reserved,
                settled,
                unknown_held,
            },
        }
    }
}

impl BudgetBalances {
    pub fn new(initial: u64) -> Self {
        Self {
            initial,
            available: initial,
            reserved: 0,
            settled: 0,
            unknown_pending_count: 0,
            unknown_held: 0,
        }
    }

    /// Check integer conservation and unknown-hold invariants.
    pub fn verify_conservation(&self) -> Result<(), BudgetOpError> {
        let sum = self
            .available
            .checked_add(self.reserved)
            .and_then(|v| v.checked_add(self.settled))
            .ok_or(BudgetOpError::ArithmeticOverflow(
                "conservation check for unit ",
            ))?;
        if sum != self.initial || self.reserved < self.unknown_held {
            return Err(BudgetOpError::ConservationViolated {
                initial: self.initial,
                available: self.available,
                reserved: self.reserved,
                settled: self.settled,
                unknown_held: self.unknown_held,
            });
        }
        if self.unknown_pending_count == 0 && self.unknown_held != 0 {
            return Err(BudgetOpError::ConservationViolated {
                initial: self.initial,
                available: self.available,
                reserved: self.reserved,
                settled: self.settled,
                unknown_held: self.unknown_held,
            });
        }
        Ok(())
    }

    pub fn apply_reserve(&mut self, amount: u64) -> Result<(), BudgetOpError> {
        if amount == 0 {
            return Err(BudgetOpError::InvalidReserveAmount);
        }
        if self.available < amount {
            return Err(BudgetOpError::InsufficientBudget {
                requested: amount,
                available: self.available,
            });
        }
        let new_available = self.available - amount;
        let new_reserved = self
            .reserved
            .checked_add(amount)
            .ok_or(BudgetOpError::ArithmeticOverflow("reserving in unit "))?;
        self.available = new_available;
        self.reserved = new_reserved;
        self.verify_conservation()
    }

    pub fn apply_settle(&mut self, held: u64, actual: u64) -> Result<(), BudgetOpError> {
        // Check the active balance before mutating any of the account fields.
        if self.reserved < held || self.reserved - held < self.unknown_held {
            return Err(BudgetOpError::ConservationViolated {
                initial: self.initial,
                available: self.available,
                reserved: self.reserved,
                settled: self.settled,
                unknown_held: self.unknown_held,
            });
        }
        let new_reserved = self.reserved - held;
        let (new_available, new_settled) = if actual <= held {
            let refund = held - actual;
            let avail = self
                .available
                .checked_add(refund)
                .ok_or(BudgetOpError::ArithmeticOverflow("refunding in unit "))?;
            let settled = self
                .settled
                .checked_add(actual)
                .ok_or(BudgetOpError::ArithmeticOverflow("settling in unit "))?;
            (avail, settled)
        } else {
            let extra = actual - held;
            if self.available < extra {
                return Err(BudgetOpError::BudgetOverrun {
                    reserved: held,
                    actual,
                    available: self.available,
                });
            }
            let avail = self.available - extra;
            let settled =
                self.settled
                    .checked_add(actual)
                    .ok_or(BudgetOpError::ArithmeticOverflow(
                        "settling overrun in unit ",
                    ))?;
            (avail, settled)
        };
        self.available = new_available;
        self.reserved = new_reserved;
        self.settled = new_settled;
        self.verify_conservation()
    }

    pub fn apply_mark_unknown(&mut self, held: u64) -> Result<(), BudgetOpError> {
        if self.reserved < held {
            return Err(BudgetOpError::ConservationViolated {
                initial: self.initial,
                available: self.available,
                reserved: self.reserved,
                settled: self.settled,
                unknown_held: self.unknown_held,
            });
        }
        let new_count =
            self.unknown_pending_count
                .checked_add(1)
                .ok_or(BudgetOpError::ArithmeticOverflow(
                    "unknown_pending_count in unit ",
                ))?;
        let new_unknown_held = self
            .unknown_held
            .checked_add(held)
            .ok_or(BudgetOpError::ArithmeticOverflow("unknown_held in unit "))?;
        if new_unknown_held > self.reserved {
            return Err(BudgetOpError::ConservationViolated {
                initial: self.initial,
                available: self.available,
                reserved: self.reserved,
                settled: self.settled,
                unknown_held: new_unknown_held,
            });
        }
        self.unknown_pending_count = new_count;
        self.unknown_held = new_unknown_held;
        self.verify_conservation()
    }

    pub fn apply_reconcile_unknown(&mut self, held: u64, actual: u64) -> Result<(), BudgetOpError> {
        if self.unknown_pending_count == 0 || self.unknown_held < held {
            return Err(BudgetOpError::ConservationViolated {
                initial: self.initial,
                available: self.available,
                reserved: self.reserved,
                settled: self.settled,
                unknown_held: self.unknown_held,
            });
        }
        let prev = *self;
        self.unknown_pending_count -= 1;
        self.unknown_held -= held;
        if let Err(err) = self.apply_settle(held, actual) {
            *self = prev;
            return Err(err);
        }
        Ok(())
    }

    pub fn apply_release(&mut self, held: u64) -> Result<(), BudgetOpError> {
        if self.reserved < held {
            return Err(BudgetOpError::ConservationViolated {
                initial: self.initial,
                available: self.available,
                reserved: self.reserved,
                settled: self.settled,
                unknown_held: self.unknown_held,
            });
        }
        let new_available = self
            .available
            .checked_add(held)
            .ok_or(BudgetOpError::ArithmeticOverflow("releasing in unit "))?;
        let new_reserved = self.reserved - held;
        if new_reserved < self.unknown_held {
            return Err(BudgetOpError::ConservationViolated {
                initial: self.initial,
                available: self.available,
                reserved: self.reserved,
                settled: self.settled,
                unknown_held: self.unknown_held,
            });
        }
        self.available = new_available;
        self.reserved = new_reserved;
        self.verify_conservation()
    }
}

fn overflow_context(prefix: &str, unit: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + unit.len());
    out.push_str(prefix);
    out.push_str(unit);
    out
}

impl BudgetAccount {
    pub fn new(spec: BudgetUnitSpec) -> Result<Self, CoreError> {
        validate_id("budget_unit", &spec.unit)?;
        Ok(Self {
            unit: spec.unit,
            is_real_currency: spec.is_real_currency,
            initial: spec.initial,
            available: spec.initial,
            reserved: 0,
            settled: 0,
            unknown_pending_count: 0,
            unknown_held: 0,
        })
    }

    pub fn balances(&self) -> BudgetBalances {
        BudgetBalances {
            initial: self.initial,
            available: self.available,
            reserved: self.reserved,
            settled: self.settled,
            unknown_pending_count: self.unknown_pending_count,
            unknown_held: self.unknown_held,
        }
    }

    fn set_balances(&mut self, b: BudgetBalances) {
        self.initial = b.initial;
        self.available = b.available;
        self.reserved = b.reserved;
        self.settled = b.settled;
        self.unknown_pending_count = b.unknown_pending_count;
        self.unknown_held = b.unknown_held;
    }

    /// Check integer conservation and unknown-hold invariants.
    pub fn verify_conservation(&self) -> Result<(), CoreError> {
        self.balances()
            .verify_conservation()
            .map_err(|e| e.into_core_error(&self.unit))
    }

    pub fn apply_reserve(&mut self, amount: u64) -> Result<(), CoreError> {
        let mut b = self.balances();
        b.apply_reserve(amount)
            .map_err(|e| e.into_core_error(&self.unit))?;
        self.set_balances(b);
        Ok(())
    }

    pub fn apply_settle(&mut self, held: u64, actual: u64) -> Result<(), CoreError> {
        let mut b = self.balances();
        b.apply_settle(held, actual)
            .map_err(|e| e.into_core_error(&self.unit))?;
        self.set_balances(b);
        Ok(())
    }

    pub fn apply_mark_unknown(&mut self, held: u64) -> Result<(), CoreError> {
        let mut b = self.balances();
        b.apply_mark_unknown(held)
            .map_err(|e| e.into_core_error(&self.unit))?;
        self.set_balances(b);
        Ok(())
    }

    pub fn apply_reconcile_unknown(&mut self, held: u64, actual: u64) -> Result<(), CoreError> {
        let mut b = self.balances();
        b.apply_reconcile_unknown(held, actual)
            .map_err(|e| e.into_core_error(&self.unit))?;
        self.set_balances(b);
        Ok(())
    }

    pub fn apply_release(&mut self, held: u64) -> Result<(), CoreError> {
        let mut b = self.balances();
        b.apply_release(held)
            .map_err(|e| e.into_core_error(&self.unit))?;
        self.set_balances(b);
        Ok(())
    }
}

#[cfg(test)]
mod settlement_tests {
    use super::{SettlementHold::*, decide_settlement};

    #[test]
    fn only_confirmed_costs_within_capacity_can_settle() {
        assert_eq!(
            decide_settlement(25, 75, Err("missing")),
            Err(Unknown("missing"))
        );
        assert_eq!(decide_settlement(25, 75, Ok(0)), Ok(0));
        assert_eq!(decide_settlement(25, 75, Ok(100)), Ok(100));
        assert_eq!(
            decide_settlement(25, 75, Ok(101)),
            Err(Overrun {
                actual: 101,
                capacity: 100
            })
        );
        assert_eq!(decide_settlement(u64::MAX, 1, Ok(u64::MAX)), Ok(u64::MAX));
    }
}
