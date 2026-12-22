-- AXON Rust budget ledger formal model (Lean 4 core, no Mathlib).

namespace AxonBudget

structure BudgetAccount where
  initial     : Nat
  available   : Nat
  reserved    : Nat
  settled     : Nat
  unknownHeld : Nat
deriving Repr, DecidableEq

/-- Core conservation and unknown-hold invariants matching `axon_core::BudgetAccount`. -/
def ValidBudget (b : BudgetAccount) : Prop :=
  b.available + b.reserved + b.settled = b.initial ∧ b.unknownHeld ≤ b.reserved

def initBudget (initial : Nat) : BudgetAccount :=
  { initial := initial, available := initial, reserved := 0, settled := 0, unknownHeld := 0 }

theorem initBudget_valid (initial : Nat) : ValidBudget (initBudget initial) := by
  simp [ValidBudget, initBudget]

/-- Reserve `amount` (`0 < amount ≤ available`). -/
def reserve (b : BudgetAccount) (amount : Nat) : Option BudgetAccount :=
  if amount > 0 && amount ≤ b.available then
    some { b with
      available := b.available - amount
      reserved  := b.reserved + amount }
  else
    none

theorem reserve_preserves_valid (b b' : BudgetAccount) (amount : Nat)
    (hv : ValidBudget b) (h : reserve b amount = some b') : ValidBudget b' := by
  unfold reserve at h
  split at h
  · rename_i hcond
    injection h with hb
    subst hb
    rcases hv with ⟨hcons, hhold⟩
    have hle : amount ≤ b.available := by
      have := Bool.and_eq_true _ _ |>.mp hcond
      exact of_decide_eq_true this.2
    dsimp only [ValidBudget]
    omega
  · cases h

/-- Release an undispatched active reservation `held` (`held ≤ reserved - unknownHeld`). -/
def release (b : BudgetAccount) (held : Nat) : Option BudgetAccount :=
  if held ≤ b.reserved - b.unknownHeld then
    some { b with
      available := b.available + held
      reserved  := b.reserved - held }
  else
    none

theorem release_preserves_valid (b b' : BudgetAccount) (held : Nat)
    (hv : ValidBudget b) (h : release b held = some b') : ValidBudget b' := by
  unfold release at h
  split at h
  · rename_i hle
    injection h with hb
    subst hb
    rcases hv with ⟨hcons, hhold⟩
    dsimp only [ValidBudget]
    omega
  · cases h

/-- Settle an active reservation `held` with confirmed `actual` cost.
    Allows `actual > held` only when `actual - held ≤ available`. -/
def settle (b : BudgetAccount) (held actual : Nat) : Option BudgetAccount :=
  if held ≤ b.reserved - b.unknownHeld then
    if actual ≤ held then
      let refund := held - actual
      some { b with
        available := b.available + refund
        reserved  := b.reserved - held
        settled   := b.settled + actual }
    else
      let extra := actual - held
      if extra ≤ b.available then
        some { b with
          available := b.available - extra
          reserved  := b.reserved - held
          settled   := b.settled + actual }
      else
        none
  else
    none

/-- An ordinary settlement must not consume funds held for an unknown charge. -/
theorem settle_rejects_unknown_hold (b : BudgetAccount) (held actual : Nat)
    (h : b.reserved - b.unknownHeld < held) : settle b held actual = none := by
  simp [settle, Nat.not_le_of_lt h]

theorem settle_preserves_valid (b b' : BudgetAccount) (held actual : Nat)
    (hv : ValidBudget b) (h : settle b held actual = some b') : ValidBudget b' := by
  unfold settle at h
  rcases hv with ⟨hcons, hhold⟩
  split at h
  · rename_i hact
    split at h
    · rename_i hle
      injection h with hb
      subst hb
      dsimp only [ValidBudget]
      omega
    · dsimp only at h
      split at h
      · rename_i hgt hextra
        injection h with hb
        subst hb
        dsimp only [ValidBudget]
        omega
      · cases h
  · cases h

/-- Transition an active reservation `held` into `unknownHeld` without releasing funds. -/
def markUnknown (b : BudgetAccount) (held : Nat) : Option BudgetAccount :=
  if held ≤ b.reserved - b.unknownHeld then
    some { b with unknownHeld := b.unknownHeld + held }
  else
    none

theorem markUnknown_preserves_valid (b b' : BudgetAccount) (held : Nat)
    (hv : ValidBudget b) (h : markUnknown b held = some b') : ValidBudget b' := by
  unfold markUnknown at h
  split at h
  · rename_i hact
    injection h with hb
    subst hb
    rcases hv with ⟨hcons, hhold⟩
    dsimp only [ValidBudget]
    omega
  · cases h

/-- Reconcile a previously held unknown reservation `held` once `actual` is confirmed. -/
def reconcileUnknown (b : BudgetAccount) (held actual : Nat) : Option BudgetAccount :=
  if held ≤ b.unknownHeld then
    if actual ≤ held then
      let refund := held - actual
      some { b with
        available   := b.available + refund
        reserved    := b.reserved - held
        settled     := b.settled + actual
        unknownHeld := b.unknownHeld - held }
    else
      let extra := actual - held
      if extra ≤ b.available then
        some { b with
          available   := b.available - extra
          reserved    := b.reserved - held
          settled     := b.settled + actual
          unknownHeld := b.unknownHeld - held }
      else
        none
  else
    none

theorem reconcileUnknown_preserves_valid (b b' : BudgetAccount) (held actual : Nat)
    (hv : ValidBudget b) (h : reconcileUnknown b held actual = some b') : ValidBudget b' := by
  unfold reconcileUnknown at h
  rcases hv with ⟨hcons, hhold⟩
  split at h
  · rename_i hheld
    split at h
    · rename_i hle
      injection h with hb
      subst hb
      dsimp only [ValidBudget]
      omega
    · dsimp only at h
      split at h
      · rename_i hgt hextra
        injection h with hb
        subst hb
        dsimp only [ValidBudget]
        omega
      · cases h
  · cases h

end AxonBudget
