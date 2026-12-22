# Formal Verification Artifacts (`verification/`)

> **Status: UNVERIFIED LOCALLY.** Neither `lean` nor `lake` is installed on the Windows host where this model was authored (`2026-12-22`). `BudgetModel.lean` has **NOT** been machine-checked by Lean 4 yet.

## Contents

- `BudgetModel.lean`: Standalone Lean 4 core model (no Mathlib, zero `sorry`, zero custom axioms) defining `BudgetAccount`, the conservation/hold invariant `ValidBudget`:
  - `available + reserved + settled = initial`
  - `unknownHeld ≤ reserved`
  and constructive proofs that every transition (`reserve`, `settle`, `release`, `markUnknown`, `reconcileUnknown`) preserves `ValidBudget`.

## Checking on a Machine with Lean 4 Installed

```bash
lean verification/BudgetModel.lean
```

Exit code `0` with no errors or warnings confirms Lean 4 accepted all definitions and theorems.

## Rust Conformance Tests

While Lean 4 is absent locally, `crates/axon-core/tests/spec_conformance.rs` exhaustively validates the actual Rust `axon_core::KernelState` budget transitions against the exact state predicates encoded in `BudgetModel.lean` (including zero/over-available reservations, over-reserved settlements with and without extra available balance, release before vs after dispatch, `unknown_pending` holds, reconciliation <= and > held, and `u64::MAX` overflow checks).
