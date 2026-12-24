-- One attempt and its budget unit. `KernelState::transition` in `axon-core`
-- enforces the per-task unknown-budget gates on `RecordMerge(Applied)`,
-- `RecordDelivery`, and post-delivery or non-active `MarkBudgetUnknown` directly.
-- Rejected commands return none. Recovery never invents a successful settlement.
namespace AxonDelivery

inductive ExecutionStatus where
  | notStarted | running | succeeded | failed | timedOut | cancelled
  deriving DecidableEq

inductive VerificationStatus where
  | notRun | passed | failed
  deriving DecidableEq

inductive MergeStatus where
  | pending | notApplicable | applied | conflict | drifted | failed | rolledBack
  deriving DecidableEq

inductive DeliveryStatus where
  | pending | delivered | failed | rolledBack | blocked
  deriving DecidableEq

structure View where
  executionStatus : ExecutionStatus := .notStarted
  verificationStatus : VerificationStatus := .notRun
  mergeStatus : MergeStatus := .pending
  deliveryStatus : DeliveryStatus := .pending
  postMergeVerified : Bool := false
  unknownPendingCount : Nat := 0

inductive Decision where
  | known | unknown | overrun

inductive Stage where
  | ready | running | executed | verified | funded | clean | merged | reverified
  | executionFailed | verificationFailed | drifted | conflict | held
  | rollbackDue (postPassed : Bool)
  | rollbackDenied (postPassed : Bool)
  | rolledBack (postPassed : Bool)
  | rejected | delivered
  deriving DecidableEq

-- A failed settlement freezes the reservation. A failed post-check alone
-- does not imply an unknown charge. A refused rollback retains the merge.
def mergedView (post : Bool) (delivery : DeliveryStatus) (held : Nat) : View :=
  ⟨.succeeded, .passed, .applied, delivery, post, held⟩

def view : Stage → View
  | .ready => {}
  | .running => { executionStatus := .running }
  | .executed => { executionStatus := .succeeded }
  | .verified | .funded | .clean | .rejected =>
      { executionStatus := .succeeded, verificationStatus := .passed }
  | .executionFailed => ⟨.failed, .notRun, .notApplicable, .failed, false, 0⟩
  | .verificationFailed => ⟨.succeeded, .failed, .notApplicable, .pending, false, 0⟩
  | .drifted => ⟨.succeeded, .passed, .drifted, .blocked, false, 0⟩
  | .conflict => ⟨.succeeded, .passed, .conflict, .blocked, false, 0⟩
  | .held => ⟨.succeeded, .passed, .pending, .pending, false, 1⟩
  | .merged => mergedView false .pending 0
  | .reverified => mergedView true .pending 0
  | .rollbackDue p => mergedView p .pending (if p then 1 else 0)
  | .rollbackDenied p => mergedView p .blocked (if p then 1 else 0)
  | .rolledBack p => ⟨.succeeded, .passed, .rolledBack, .rolledBack, p, if p then 1 else 0⟩
  | .delivered => mergedView true .delivered 0

inductive Action where
  | dispatch | finish (ok : Bool) | verify (ok : Bool) | preflight (cost : Decision)
  | baseline (clean : Bool) | cas (matchesHead : Bool) | post (ok : Bool)
  | settle (ok : Bool) | rollback (matchesHead : Bool) | reconcile | retry

-- Successful settlement and publication form one abstract action. Retry
-- represents release/cleanup followed by a fresh reservation and dispatch.
def step : Stage → Action → Option Stage
  | .ready, .dispatch => some .running
  | .running, .finish ok => some (if ok then .executed else .executionFailed)
  | .executed, .verify ok => some (if ok then .verified else .verificationFailed)
  | .verified, .preflight .known => some .funded
  | .verified, .preflight .unknown | .verified, .preflight .overrun => some .held
  | .funded, .baseline ok => some (if ok then .clean else .drifted)
  | .clean, .cas ok => some (if ok then .merged else .conflict)
  | .merged, .post ok => some (if ok then .reverified else .rollbackDue false)
  | .reverified, .settle ok => some (if ok then .delivered else .rollbackDue true)
  | .rollbackDue p, .rollback ok => some (if ok then .rolledBack p else .rollbackDenied p)
  | .held, .reconcile | .rolledBack true, .reconcile => some .rejected
  | .executionFailed, .retry | .verificationFailed, .retry | .drifted, .retry
  | .conflict, .retry | .rolledBack false, .retry | .rejected, .retry => some .running
  | _, _ => none

inductive Reachable : Stage → Prop where
  | initial : Reachable .ready
  | next {s t a} : Reachable s → step s a = some t → Reachable t

theorem deliverySoundness {s : Stage} (_ : Reachable s)
    (h : (view s).deliveryStatus = .delivered) :
    (view s).executionStatus = .succeeded ∧ (view s).verificationStatus = .passed ∧
    (view s).mergeStatus = .applied ∧ (view s).postMergeVerified = true ∧
    (view s).unknownPendingCount = 0 := by
  cases s <;> simp_all [view, mergedView]

theorem unknownCostMergeGate {s t : Stage} {d : Decision}
    (bad : d = .unknown ∨ d = .overrun) (h : step s (.preflight d) = some t) :
    (view t).mergeStatus ≠ .applied ∧ (view t).deliveryStatus ≠ .delivered ∧
    (view t).unknownPendingCount = 1 := by
  rcases bad with rfl | rfl <;> cases s <;> simp [step] at h <;> subst t <;> decide

theorem rollbackExclusivity {s : Stage} (_ : Reachable s)
    (h : (view s).mergeStatus = .rolledBack) : (view s).deliveryStatus ≠ .delivered := by
  cases s <;> simp_all [view, mergedView]

-- A trace retains the actual actions, including the attempt boundary.
inductive Trace : Stage → List Action → Stage → Prop where
  | nil (s) : Trace s [] s
  | cons {s t u a tail} : step s a = some t → Trace t tail u → Trace s (a :: tail) u

def stopped : Stage → Bool
  | .held | .drifted | .conflict | .executionFailed | .verificationFailed
  | .rollbackDue _ | .rollbackDenied _ | .rolledBack _ | .rejected => true
  | _ => false

theorem terminalSafety {s t : Stage} {xs : List Action}
    (path : Trace s xs t) (blocked : stopped s) (same : Action.retry ∉ xs) :
    (view t).deliveryStatus ≠ .delivered := by
  induction path with
  | nil s => cases s <;> simp_all [stopped, view, mergedView]
  | @cons s m t a xs h _ ih =>
    simp only [List.mem_cons, not_or] at same
    apply ih _ same.2
    unfold step at h
    split at h <;> simp_all [stopped]
    all_goals first | (subst m; rfl) | (split at h <;> subst m <;> rfl)

theorem failureSafety {s t u : Stage} {a : Action} {xs : List Action}
    (bad : a = .post false ∨ a = .settle false) (h : step s a = some t)
    (path : Trace t xs u) (same : Action.retry ∉ xs) : (view u).deliveryStatus ≠ .delivered := by
  apply terminalSafety path _ same
  rcases bad with rfl | rfl <;> cases s <;> simp [step] at h <;> subst t <;> rfl

theorem deliveredFinality (a : Action) : step .delivered a = none := by
  cases a <;> rfl

theorem refusedRollbackFinality (p : Bool) (a : Action) : step (.rollbackDenied p) a = none := by
  cases a <;> rfl

-- Only a successful settlement from a post-verified merge can publish.
theorem lastStep {s : Stage} {a : Action} (h : step s a = some .delivered) :
    s = .reverified ∧ a = .settle true := by
  unfold step at h
  split at h <;> simp_all <;> split at h <;> simp_all

def happyPath : List Action :=
  [.finish true, .verify true, .preflight .known, .baseline true, .cas true, .post true, .settle true]

theorem deliveryIsReachable : Trace .running happyPath .delivered := by
  unfold happyPath
  repeat first | exact .nil _ | refine .cons rfl ?_

-- Keep the successful prefix of the current attempt. A failed branch
-- resets it, so evidence from two attempts cannot be spliced together.
def evidence : Stage → List Action
  | .executed => [.finish true]
  | .verified => [.finish true, .verify true]
  | .funded => [.finish true, .verify true, .preflight .known]
  | .clean => [.finish true, .verify true, .preflight .known, .baseline true]
  | .merged => [.finish true, .verify true, .preflight .known, .baseline true, .cas true]
  | .reverified => [.finish true, .verify true, .preflight .known, .baseline true, .cas true, .post true]
  | .delivered => happyPath
  | _ => []

private theorem progress {s t : Stage} {a : Action} (h : step s a = some t) :
    ∃ pre, evidence s ++ [a] = pre ++ evidence t := by
  unfold step at h
  split at h <;> simp only [Option.some.injEq, reduceCtorEq] at h
  all_goals try contradiction
  all_goals try split at h
  all_goals subst t <;> subst_vars
  all_goals first | exact ⟨[], rfl⟩ | exact ⟨_, (List.append_nil _).symm⟩

theorem completeAttempt {s t : Stage} {xs : List Action} (path : Trace s xs t) :
    ∃ pre, evidence s ++ xs = pre ++ evidence t := by
  induction path with
  | nil s => exact ⟨[], List.append_nil _⟩
  | cons h _ ih =>
    obtain ⟨p, hp⟩ := progress h
    obtain ⟨q, hq⟩ := ih
    refine ⟨p ++ q, ?_⟩
    rw [← List.singleton_append, ← List.append_assoc, hp, List.append_assoc, hq, List.append_assoc]

theorem retryMustReverify {s : Stage} {xs : List Action}
    (blocked : stopped s) (path : Trace s xs .delivered) :
    Action.retry ∈ xs ∧ ∃ pre, xs = pre ++ happyPath := by
  constructor
  · apply Classical.byContradiction
    intro absent
    exact terminalSafety path blocked absent rfl
  · obtain ⟨p, hp⟩ := completeAttempt path
    have empty : evidence s = [] := by cases s <;> simp_all [stopped, evidence]
    rw [empty, List.nil_append] at hp
    exact ⟨p, hp⟩

theorem reachableDelivery : Reachable .delivered := by
  have dispatch : Reachable .running := .next (a := .dispatch) .initial rfl
  have liftTrace {s t : Stage} {xs : List Action} (path : Trace s xs t)
      (start : Reachable s) : Reachable t := by
    induction path with
    | nil => exact start
    | cons h _ ih => exact ih (.next start h)
  exact liftTrace deliveryIsReachable dispatch

end AxonDelivery
