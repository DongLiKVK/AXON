-- Formal model for `mission_leases`, `staging`, and `merge_queue` (Lean 4.37.1 core, no Mathlib).
-- Zero `sorry`, zero `axiom`. Proves:
--   1. Lexicographic atomic wave file leases: all-or-nothing, non-stealing, and deadlock-freedom.
--   2. `daemon_epoch` lease fencing monotonicity, stale-epoch rejection, and idempotent reaping.
--   3. Private staging ref / merge queue zero main-branch pollution under dirty tree or failed guards.

namespace AxonStagingLease

abbrev MissionId := Nat
abbrev FileId := Nat
abbrev WaveIdx := Nat
abbrev Epoch := Nat

-- ============================================================================
-- Part 1: Lexicographic Wave File Leases (All-or-Nothing & Deadlock-Freedom)
-- ============================================================================

structure LeaseEntry where
  owner : MissionId
  wave  : WaveIdx
  epoch : Epoch
  deriving DecidableEq, Repr

abbrev LeaseMap := FileId → Option LeaseEntry

def hasConflict (leases : LeaseMap) (m : MissionId) (req : List FileId) : Bool :=
  req.any fun f =>
    match leases f with
    | some e => e.owner != m
    | none   => false

def installFiles (leases : LeaseMap) (entry : LeaseEntry) (req : List FileId) : LeaseMap :=
  fun f => if f ∈ req then some entry else leases f

inductive AcquireResult where
  | acquired  (leases : LeaseMap)
  | contended (leases : LeaseMap)

def atomicAcquire (leases : LeaseMap) (m : MissionId) (w : WaveIdx) (ep : Epoch)
    (req : List FileId) : AcquireResult :=
  if hasConflict leases m req then
    .contended leases
  else
    .acquired (installFiles leases { owner := m, wave := w, epoch := ep } req)

def AcquireResult.leases : AcquireResult → LeaseMap
  | .acquired l  => l
  | .contended l => l

/-- Mission `m1` is blocked by `m2` on its requested file list `req1`. -/
def BlockedBy (leases : LeaseMap) (m1 m2 : MissionId) (req1 : List FileId) : Prop :=
  ∃ f ∈ req1, ∃ e, leases f = some e ∧ e.owner = m2 ∧ m1 ≠ m2

/-- Mission `m` currently owns none of the files in `files`. -/
def HoldsNoneOf (leases : LeaseMap) (m : MissionId) (files : List FileId) : Prop :=
  ∀ f ∈ files, ∀ e, leases f = some e → e.owner ≠ m

private theorem hasConflict_false_implies_no_foreign_owner
    {leases : LeaseMap} {m : MissionId} {req : List FileId}
    (h : hasConflict leases m req = false) {f : FileId} (hf : f ∈ req) :
    ∀ e, leases f = some e → e.owner = m := by
  intro e hlease
  unfold hasConflict at h
  have hall := List.any_eq_false.mp h f hf
  simp [hlease] at hall
  exact hall

/-- Atomic acquisition is strictly all-or-nothing: either every requested file is leased to `m`
    (and unrequested files are untouched), or the lease map is completely unchanged. -/
theorem atomicAcquire_all_or_nothing (leases : LeaseMap) (m : MissionId) (w : WaveIdx)
    (ep : Epoch) (req : List FileId) :
    match atomicAcquire leases m w ep req with
    | .acquired l' =>
        (∀ f ∈ req, l' f = some { owner := m, wave := w, epoch := ep }) ∧
        (∀ f, f ∉ req → l' f = leases f)
    | .contended l' => l' = leases := by
  unfold atomicAcquire
  cases hc : hasConflict leases m req with
  | true =>
    simp
  | false =>
    simp only [Bool.false_eq_true, ↓reduceIte]
    constructor
    · intro f hf
      simp [installFiles, hf]
    · intro f hf
      simp [installFiles, hf]

/-- Atomic acquisition never steals or overwrites a lease owned by another mission. -/
theorem atomicAcquire_never_steals (leases : LeaseMap) (m : MissionId) (w : WaveIdx)
    (ep : Epoch) (req : List FileId) {f : FileId} {e : LeaseEntry}
    (hlease : leases f = some e) (hother : e.owner ≠ m) :
    (atomicAcquire leases m w ep req).leases f = some e := by
  unfold atomicAcquire
  split
  · simpa [AcquireResult.leases] using hlease
  · rename_i hno
    have hfalse : hasConflict leases m req = false := by
      cases hc : hasConflict leases m req <;> simp_all
    dsimp [AcquireResult.leases, installFiles]
    split
    · rename_i hf
      have hsame := hasConflict_false_implies_no_foreign_owner hfalse hf e hlease
      exact absurd hsame hother
    · exact hlease

/-- Two distinct missions attempting atomic all-or-nothing wave acquisition cannot form a
    circular wait when neither already holds a file in the other's request. -/
theorem atomicAcquire_deadlock_free_two_missions
    (leases : LeaseMap) (m1 m2 : MissionId) (w1 w2 : WaveIdx) (ep1 ep2 : Epoch)
    (r1 r2 : List FileId)
    (hne : m1 ≠ m2)
    (hno2on1 : HoldsNoneOf leases m2 r1) :
    let l1 := (atomicAcquire leases m1 w1 ep1 r1).leases
    let l2 := (atomicAcquire l1 m2 w2 ep2 r2).leases
    ¬ (BlockedBy l2 m1 m2 r1 ∧ BlockedBy l2 m2 m1 r2) := by
  intro l1 l2 ⟨hb12, hb21⟩
  have hl1 : l1 = (atomicAcquire leases m1 w1 ep1 r1).leases := rfl
  have hl2 : l2 = (atomicAcquire l1 m2 w2 ep2 r2).leases := rfl
  dsimp only [atomicAcquire] at hl1 hl2
  cases hc1 : hasConflict leases m1 r1 with
  | false =>
    simp [hc1, AcquireResult.leases] at hl1
    cases hc2 : hasConflict l1 m2 r2 with
    | false =>
      simp [hc2, AcquireResult.leases] at hl2
      rcases hb21 with ⟨f, hf, e, hlf, hown, _⟩
      rw [hl2] at hlf
      simp [installFiles, hf] at hlf
      subst hlf
      exact hne hown.symm
    | true =>
      simp [hc2, AcquireResult.leases] at hl2
      rcases hb12 with ⟨f, hf, e, hlf, hown, _⟩
      rw [hl2, hl1] at hlf
      simp [installFiles, hf] at hlf
      subst hlf
      exact hne hown
  | true =>
    simp [hc1, AcquireResult.leases] at hl1
    cases hc2 : hasConflict l1 m2 r2 with
    | false =>
      simp [hc2, AcquireResult.leases] at hl2
      rcases hb21 with ⟨f, hf, e, hlf, hown, _⟩
      rw [hl2] at hlf
      simp [installFiles, hf] at hlf
      subst hlf
      exact hne hown.symm
    | true =>
      simp [hc2, AcquireResult.leases] at hl2
      rcases hb12 with ⟨f, hf, e, hlf, hown, _⟩
      rw [hl2, hl1] at hlf
      exact hno2on1 f hf e hlf hown

/-- Corollary: when starting from a state where neither mission holds any file requested by the
    two waves (e.g., fresh wave start), circular wait is impossible. -/
theorem atomicAcquire_deadlock_free_fresh
    (leases : LeaseMap) (m1 m2 : MissionId) (w1 w2 : WaveIdx) (ep1 ep2 : Epoch)
    (r1 r2 : List FileId)
    (hne : m1 ≠ m2)
    (hclean : HoldsNoneOf leases m2 r1) :
    let l1 := (atomicAcquire leases m1 w1 ep1 r1).leases
    let l2 := (atomicAcquire l1 m2 w2 ep2 r2).leases
    ¬ (BlockedBy l2 m1 m2 r1 ∧ BlockedBy l2 m2 m1 r2) :=
  atomicAcquire_deadlock_free_two_missions leases m1 m2 w1 w2 ep1 ep2 r1 r2 hne hclean

/-- Strict lexicographic file-order acquisition cannot create a 2-node wait cycle. -/
theorem lexicographic_order_no_cycle (heldA reqA heldB reqB : FileId)
    (hA : heldA < reqA) (hB : heldB < reqB) :
    ¬ (reqA = heldB ∧ reqB = heldA) := by
  intro ⟨h1, h2⟩
  subst h1
  subst h2
  exact Nat.lt_asymm hA hB

/-- General acyclicity: along any non-empty chain of strictly increasing file IDs,
    the tail strictly exceeds the head, so a cycle back to the head is impossible. -/
theorem lexicographic_chain_acyclic :
    ∀ {start finish : FileId} (chain : List FileId),
      (∀ (x y : FileId), (x, y) ∈ List.zip (start :: chain) (chain ++ [finish]) → x < y) →
      start < finish
  | start, finish, [], h => by
    exact h start finish (by simp)
  | start, finish, next :: rest, h => by
    have hfirst : start < next := h start next (by simp)
    have hrest : next < finish :=
      lexicographic_chain_acyclic rest (fun x y hxy => h x y (by simp [hxy]))
    exact Nat.lt_trans hfirst hrest

-- ============================================================================
-- Part 2: `daemon_epoch` Lease Fencing Monotonicity & Stale Reaping
-- ============================================================================

structure LeaseSystem where
  currentEpoch : Epoch
  leases       : LeaseMap

/-- Every active lease carries an epoch at or below the daemon's current epoch. -/
def ValidEpochs (s : LeaseSystem) : Prop :=
  ∀ f e, s.leases f = some e → e.epoch ≤ s.currentEpoch

def restartDaemon (s : LeaseSystem) : LeaseSystem :=
  { s with currentEpoch := s.currentEpoch + 1 }

def reapStale (s : LeaseSystem) : LeaseSystem :=
  { s with
    leases := fun f =>
      match s.leases f with
      | some e => if e.epoch = s.currentEpoch then some e else none
      | none   => none }

def fencedAcquire (s : LeaseSystem) (m : MissionId) (w : WaveIdx) (opEpoch : Epoch)
    (req : List FileId) : Option LeaseSystem :=
  if opEpoch = s.currentEpoch then
    match atomicAcquire s.leases m w opEpoch req with
    | .acquired l'  => some { s with leases := l' }
    | .contended _  => none
  else
    none

def fencedRenew (s : LeaseSystem) (m : MissionId) (w : WaveIdx) (opEpoch : Epoch)
    (f : FileId) : Option LeaseSystem :=
  if opEpoch = s.currentEpoch then
    match s.leases f with
    | some e =>
      if e.owner = m ∧ e.wave = w ∧ e.epoch = opEpoch then
        some s
      else
        none
    | none => none
  else
    none

def fencedRelease (s : LeaseSystem) (m : MissionId) (w : WaveIdx)
    (opEpoch : Epoch) : Option LeaseSystem :=
  if opEpoch = s.currentEpoch then
    some { s with
      leases := fun f =>
        match s.leases f with
        | some e =>
          if e.owner = m ∧ e.wave = w ∧ e.epoch = opEpoch then none else some e
        | none => none }
  else
    none

inductive LeaseStep : LeaseSystem → LeaseSystem → Prop where
  | restart (s : LeaseSystem) :
      LeaseStep s (restartDaemon s)
  | reap (s : LeaseSystem) :
      LeaseStep s (reapStale s)
  | acquire {s s' : LeaseSystem} (m : MissionId) (w : WaveIdx) (opEpoch : Epoch)
      (req : List FileId) (h : fencedAcquire s m w opEpoch req = some s') :
      LeaseStep s s'
  | renew {s s' : LeaseSystem} (m : MissionId) (w : WaveIdx) (opEpoch : Epoch)
      (f : FileId) (h : fencedRenew s m w opEpoch f = some s') :
      LeaseStep s s'
  | release {s s' : LeaseSystem} (m : MissionId) (w : WaveIdx) (opEpoch : Epoch)
      (h : fencedRelease s m w opEpoch = some s') :
      LeaseStep s s'

inductive LeaseSteps : LeaseSystem → LeaseSystem → Prop where
  | refl (s : LeaseSystem) : LeaseSteps s s
  | trans {s1 s2 s3 : LeaseSystem} : LeaseStep s1 s2 → LeaseSteps s2 s3 → LeaseSteps s1 s3

/-- Every single transition preserves or strictly advances `currentEpoch`. -/
theorem epoch_monotonic {s s' : LeaseSystem} (h : LeaseStep s s') :
    s.currentEpoch ≤ s'.currentEpoch := by
  cases h with
  | restart =>
    exact Nat.le_succ _
  | reap =>
    exact Nat.le_refl _
  | acquire m w opEpoch req hstep =>
    unfold fencedAcquire at hstep
    by_cases hep : opEpoch = s.currentEpoch
    · simp only [hep, ↓reduceIte] at hstep
      cases ha : atomicAcquire s.leases m w s.currentEpoch req with
      | acquired l' =>
        simp only [ha, Option.some.injEq] at hstep
        subst hstep
        exact Nat.le_refl _
      | contended l' =>
        simp only [ha] at hstep
        contradiction
    · simp only [hep, ↓reduceIte] at hstep
      contradiction
  | renew m w opEpoch f hstep =>
    unfold fencedRenew at hstep
    by_cases hep : opEpoch = s.currentEpoch
    · simp only [hep, ↓reduceIte] at hstep
      cases hl : s.leases f with
      | none =>
        simp only [hl] at hstep
        contradiction
      | some e =>
        simp only [hl] at hstep
        split at hstep
        · injection hstep with hs
          subst hs
          exact Nat.le_refl _
        · contradiction
    · simp only [hep, ↓reduceIte] at hstep
      contradiction
  | release m w opEpoch hstep =>
    unfold fencedRelease at hstep
    by_cases hep : opEpoch = s.currentEpoch
    · simp only [hep, ↓reduceIte, Option.some.injEq] at hstep
      subst hstep
      exact Nat.le_refl _
    · simp only [hep, ↓reduceIte] at hstep
      contradiction

/-- Transitive closure of `daemon_epoch` monotonicity across arbitrary step sequences. -/
theorem epoch_monotonic_steps {s s' : LeaseSystem} (h : LeaseSteps s s') :
    s.currentEpoch ≤ s'.currentEpoch := by
  induction h with
  | refl _ => exact Nat.le_refl _
  | trans hstep _ ih => exact Nat.le_trans (epoch_monotonic hstep) ih

/-- `ValidEpochs` is an inductive invariant across all daemon transitions. -/
theorem validEpochs_preserved {s s' : LeaseSystem}
    (hv : ValidEpochs s) (h : LeaseStep s s') : ValidEpochs s' := by
  cases h with
  | restart =>
    intro f e he
    dsimp [restartDaemon] at he ⊢
    exact Nat.le_trans (hv f e he) (Nat.le_succ _)
  | reap =>
    intro f e he
    dsimp [reapStale] at he ⊢
    cases hl : s.leases f with
    | none => simp [hl] at he
    | some e0 =>
      simp only [hl] at he
      split at he
      · rename_i hep
        injection he with he'
        subst he'
        exact Nat.le_of_eq hep
      · contradiction
  | acquire m w opEpoch req hstep =>
    unfold fencedAcquire at hstep
    by_cases heq : opEpoch = s.currentEpoch
    · simp only [heq, ↓reduceIte] at hstep
      cases ha : atomicAcquire s.leases m w s.currentEpoch req with
      | contended _ =>
        simp only [ha] at hstep
        contradiction
      | acquired l' =>
        simp only [ha, Option.some.injEq] at hstep
        subst hstep
        intro f e he
        dsimp at he ⊢
        have hall := atomicAcquire_all_or_nothing s.leases m w s.currentEpoch req
        rw [ha] at hall
        rcases hall with ⟨hin, hout⟩
        by_cases hf : f ∈ req
        · have hlf := hin f hf
          rw [hlf] at he
          injection he with he'
          subst he'
          exact Nat.le_refl _
        · have hlf := hout f hf
          rw [hlf] at he
          exact hv f e he
    · simp only [heq, ↓reduceIte] at hstep
      contradiction
  | renew m w opEpoch f hstep =>
    unfold fencedRenew at hstep
    by_cases heq : opEpoch = s.currentEpoch
    · simp only [heq, ↓reduceIte] at hstep
      cases hl : s.leases f with
      | none =>
        simp only [hl] at hstep
        contradiction
      | some e0 =>
        simp only [hl] at hstep
        split at hstep
        · injection hstep with hs
          subst hs
          exact hv
        · contradiction
    · simp only [heq, ↓reduceIte] at hstep
      contradiction
  | release m w opEpoch hstep =>
    unfold fencedRelease at hstep
    by_cases heq : opEpoch = s.currentEpoch
    · simp only [heq, ↓reduceIte, Option.some.injEq] at hstep
      subst hstep
      intro f e he
      dsimp at he ⊢
      cases hl : s.leases f with
      | none => simp [hl] at he
      | some e0 =>
        simp only [hl] at he
        split at he
        · contradiction
        · injection he with he'
          subst he'
          exact hv f e0 hl
    · simp only [heq, ↓reduceIte] at hstep
      contradiction

theorem validEpochs_preserved_steps {s s' : LeaseSystem}
    (hv : ValidEpochs s) (h : LeaseSteps s s') : ValidEpochs s' := by
  induction h with
  | refl _ => exact hv
  | trans hstep _ ih => exact ih (validEpochs_preserved hv hstep)

/-- A delayed acquire from any stale epoch (`opEpoch < currentEpoch`) is strictly rejected. -/
theorem stale_epoch_cannot_acquire (s : LeaseSystem) (m : MissionId) (w : WaveIdx)
    (opEpoch : Epoch) (req : List FileId) (hstale : opEpoch < s.currentEpoch) :
    fencedAcquire s m w opEpoch req = none := by
  unfold fencedAcquire
  have hne : opEpoch ≠ s.currentEpoch := Nat.ne_of_lt hstale
  simp [hne]

/-- A delayed renew from any stale epoch (`opEpoch < currentEpoch`) is strictly rejected. -/
theorem stale_epoch_cannot_renew (s : LeaseSystem) (m : MissionId) (w : WaveIdx)
    (opEpoch : Epoch) (f : FileId) (hstale : opEpoch < s.currentEpoch) :
    fencedRenew s m w opEpoch f = none := by
  unfold fencedRenew
  have hne : opEpoch ≠ s.currentEpoch := Nat.ne_of_lt hstale
  simp [hne]

/-- A delayed release from any stale epoch (`opEpoch < currentEpoch`) is strictly rejected,
    ensuring live leases held under `currentEpoch` cannot be dropped by an old daemon epoch. -/
theorem stale_epoch_cannot_release (s : LeaseSystem) (m : MissionId) (w : WaveIdx)
    (opEpoch : Epoch) (hstale : opEpoch < s.currentEpoch) :
    fencedRelease s m w opEpoch = none := by
  unfold fencedRelease
  have hne : opEpoch ≠ s.currentEpoch := Nat.ne_of_lt hstale
  simp [hne]

/-- Combined fencing theorem: stale epochs cannot overwrite, renew, or release a live lease. -/
theorem stale_epoch_cannot_modify_live_lease (s : LeaseSystem) (m : MissionId) (w : WaveIdx)
    (opEpoch : Epoch) (req : List FileId) (f : FileId) (hstale : opEpoch < s.currentEpoch) :
    fencedAcquire s m w opEpoch req = none ∧
    fencedRenew s m w opEpoch f = none ∧
    fencedRelease s m w opEpoch = none :=
  ⟨stale_epoch_cannot_acquire s m w opEpoch req hstale,
   stale_epoch_cannot_renew s m w opEpoch f hstale,
   stale_epoch_cannot_release s m w opEpoch hstale⟩

/-- After a daemon restart followed by stale-epoch reaping, zero old-epoch ghost leases survive. -/
theorem reap_after_restart_zero_ghost_leases (s : LeaseSystem) (hv : ValidEpochs s) :
    ∀ f, (reapStale (restartDaemon s)).leases f = none := by
  intro f
  dsimp [reapStale, restartDaemon]
  cases hl : s.leases f with
  | none => rfl
  | some e =>
    have hle : e.epoch ≤ s.currentEpoch := hv f e hl
    have hne : e.epoch ≠ s.currentEpoch + 1 := Nat.ne_of_lt (Nat.lt_succ_of_le hle)
    simp [hne]

/-- Reaping stale epoch leases is strictly idempotent. -/
theorem reap_stale_idempotent (s : LeaseSystem) :
    reapStale (reapStale s) = reapStale s := by
  cases s with
  | mk ep ls =>
    dsimp [reapStale]
    congr
    funext f
    cases ls f with
    | none => rfl
    | some e =>
      by_cases h : e.epoch = ep
      · simp [h]
      · simp [h]

-- ============================================================================
-- Part 3: Private Staging Refs & Merge Queue Zero Main-Branch Pollution
-- ============================================================================

structure RepoState where
  mainHead      : Nat
  mainTree      : Nat
  mainDirty     : List FileId
  stagingRef    : Option Nat
  missionBranch : Option Nat
  undoBranch    : Option Nat
  archivedRefs  : List Nat
  deriving DecidableEq, Repr

inductive LandingGuard where
  | clean
  | dirtyMainOverlap
  | mergeConflict
  | postMergeVerifyFailed
  | protectedBranch
  | detachedHead
  | ffOnlyFailed
  deriving DecidableEq, Repr

inductive UndoGuard where
  | cleanRevert
  | revertConflict
  | undoVerifyFailed
  | dirtyMainOverlap
  | ffOnlyFailed
  deriving DecidableEq, Repr

def archiveCurrentStaging (r : RepoState) : List Nat :=
  match r.stagingRef with
  | some sha => sha :: r.archivedRefs
  | none     => r.archivedRefs

def commitWaveToStaging (r : RepoState) (newCommit : Nat) : RepoState :=
  { r with stagingRef := some newCommit }

def hasDirtyOverlap (dirty changed : List FileId) : Bool :=
  changed.any fun f => dirty.contains f

def landStaging (r : RepoState) (guard : LandingGuard)
    (preparedCommit preparedTree : Nat) (changedFiles : List FileId) : RepoState :=
  if guard = .clean && !hasDirtyOverlap r.mainDirty changedFiles then
    { r with
      mainHead     := preparedCommit
      mainTree     := preparedTree
      stagingRef   := none
      archivedRefs := archiveCurrentStaging r }
  else
    { r with
      stagingRef    := none
      missionBranch := some preparedCommit
      archivedRefs  := archiveCurrentStaging r }

def safeUndo (r : RepoState) (guard : UndoGuard)
    (revertCommit revertTree : Nat) : RepoState :=
  if guard = .cleanRevert then
    { r with
      mainHead := revertCommit
      mainTree := revertTree }
  else
    { r with
      undoBranch := some revertCommit }

/-- Committing a worker wave onto a private staging ref never mutates `main` HEAD or tree. -/
theorem staging_commit_zero_main_pollution (r : RepoState) (newCommit : Nat) :
    (commitWaveToStaging r newCommit).mainHead = r.mainHead ∧
    (commitWaveToStaging r newCommit).mainTree = r.mainTree := by
  simp [commitWaveToStaging]

/-- When any changed file overlaps uncommitted edits on `main`, landing never touches `main`
    and safely parks the prepared commit on a dedicated mission branch. -/
theorem dirty_main_zero_pollution (r : RepoState) (guard : LandingGuard)
    (preparedCommit preparedTree : Nat) (changedFiles : List FileId)
    (hoverlap : ∃ f ∈ changedFiles, f ∈ r.mainDirty) :
    let r' := landStaging r guard preparedCommit preparedTree changedFiles
    r'.mainHead = r.mainHead ∧
    r'.mainTree = r.mainTree ∧
    r'.missionBranch = some preparedCommit := by
  rcases hoverlap with ⟨f, hchg, hdirty⟩
  have hbool : hasDirtyOverlap r.mainDirty changedFiles = true := by
    unfold hasDirtyOverlap
    exact List.any_eq_true.mpr ⟨f, hchg, by simpa using hdirty⟩
  simp [landStaging, hbool]

/-- When any merge-queue guard fails (conflict, verify failure, protected branch, detached HEAD,
    or ff-only failure), `main` HEAD and tree are untouched and the result lands on a branch. -/
theorem failed_guard_zero_pollution (r : RepoState) (guard : LandingGuard)
    (preparedCommit preparedTree : Nat) (changedFiles : List FileId)
    (hfail : guard ≠ .clean) :
    let r' := landStaging r guard preparedCommit preparedTree changedFiles
    r'.mainHead = r.mainHead ∧
    r'.mainTree = r.mainTree ∧
    r'.missionBranch = some preparedCommit := by
  simp [landStaging, hfail]

/-- When safe undo fails (revert conflict, verify failure, dirty overlap, or ff-only failure),
    `main` HEAD and tree remain unchanged and the revert candidate is stored on an undo branch. -/
theorem rollback_failure_zero_pollution (r : RepoState) (guard : UndoGuard)
    (revertCommit revertTree : Nat) (hfail : guard ≠ .cleanRevert) :
    let r' := safeUndo r guard revertCommit revertTree
    r'.mainHead = r.mainHead ∧
    r'.mainTree = r.mainTree ∧
    r'.undoBranch = some revertCommit := by
  simp [safeUndo, hfail]

/-- Clean landing advances `main` only when the guard is clean and no dirty overlap exists,
    clears the active staging ref, and preserves the prior staging ref in `archivedRefs`. -/
theorem clean_land_advances_and_archives (r : RepoState) (oldSha preparedCommit preparedTree : Nat)
    (changedFiles : List FileId)
    (hst : r.stagingRef = some oldSha)
    (hclean : hasDirtyOverlap r.mainDirty changedFiles = false) :
    let r' := landStaging r .clean preparedCommit preparedTree changedFiles
    r'.mainHead = preparedCommit ∧
    r'.mainTree = preparedTree ∧
    r'.stagingRef = none ∧
    r'.archivedRefs = oldSha :: r.archivedRefs := by
  simp [landStaging, hclean, archiveCurrentStaging, hst]

end AxonStagingLease
