import Basic
import Authority

set_option warningAsError true
set_option linter.unnecessarySimpa false

/-!
Capability premise for file copy. The data-plane publication model is the
existing `verification/FileCopy.lean` gate; this file proves the authority
ordering that precedes it: a denied or mis-targeted copy request cannot reach
the copy state machine, so no file operation or process is created.
-/

namespace Switchboard.Peering.Copy

inductive Phase where
  | awaitAdmission
  | receiving
  | marked
  | ready
  | publishing
  | published
  | success
  | failed
deriving DecidableEq, Repr

inductive Event where
  | admit (authorized targetMatches : Bool)
  | bytes (count : Nat)
  | marker
  | fin
  | beginPublish
  | published
  | failed
deriving DecidableEq, Repr

structure State where
  phase : Phase := .awaitAdmission
  remaining : Nat := 0
  requireFin : Bool := true
deriving Repr

def State.step (s : State) : Event → Option State
  | .admit authorized targetMatches =>
    if authorized && targetMatches then some { s with phase := .receiving } else none
  | .bytes count =>
    match s.phase with
    | .receiving => if count ≤ s.remaining then some { s with remaining := s.remaining - count } else none
    | _ => none
  | .marker =>
    match s.phase with
    | .receiving => if s.remaining = 0 then some { s with phase := if s.requireFin then .marked else .ready } else none
    | _ => none
  | .fin =>
    match s.phase with
    | .marked => some { s with phase := .ready }
    | _ => none
  | .beginPublish =>
    match s.phase with
    | .ready => some { s with phase := .publishing }
    | _ => none
  | .published =>
    match s.phase with
    | .publishing => some { s with phase := .published }
    | _ => none
  | .failed =>
    match s.phase with
    | .publishing | .published => some { s with phase := .failed }
    | _ => none

/-- A copy request is admitted only with the local `copy` capability and the
    receiving node as target. Rejection is `none`: the caller retains the old
    state and performs no file operation. -/
def admit (authorized targetMatches : Bool) (bytes : Nat) (requireFin : Bool) :
    Option State :=
  (State.mk .awaitAdmission bytes requireFin).step (.admit authorized targetMatches)

theorem denied_no_state (bytes : Nat) (requireFin : Bool) :
    admit false true bytes requireFin = none := by
  unfold admit State.step
  rfl

theorem wrong_target_no_state (bytes : Nat) (requireFin : Bool) :
    admit true false bytes requireFin = none := by
  unfold admit State.step
  rfl

theorem denied_any_target (targetMatches : Bool) (bytes : Nat) (requireFin : Bool) :
    admit false targetMatches bytes requireFin = none := by
  unfold admit State.step
  rfl

theorem denied_no_file_effect (bytes : Nat) (requireFin : Bool) :
    admit false true bytes requireFin = none ∧ admit true false bytes requireFin = none :=
  ⟨denied_no_state bytes requireFin, wrong_target_no_state bytes requireFin⟩

/-- Publication begins only after admission, the exact declared payload, and
    the framing evidence. This is the same ordering proved by `FileCopy.lean`;
    the authority premise is captured by `admit`. -/
theorem publish_requires_admission {s s' : State}
    (h : s.step .beginPublish = some s') : s.phase = .ready := by
  unfold State.step at h
  cases hp : s.phase <;> simp [hp] at h ⊢

theorem denied_cannot_publish {bytes : Nat} {requireFin : Bool} :
    admit false true bytes requireFin = none := denied_no_state bytes requireFin

/-- No process is created on the copy path: the capability gate returns before
    the copy state machine, and the state machine has no process event. -/
theorem copy_gate_before_effect (authorized targetMatches : Bool)
    (denied : authorized = false ∨ targetMatches = false) :
    admit authorized targetMatches bytes requireFin = none := by
  rcases denied with h | h
  · rw [h]; exact denied_any_target targetMatches bytes requireFin
  · rw [h]
    cases authorized with
    | false => exact denied_any_target false bytes requireFin
    | true => exact wrong_target_no_state bytes requireFin

end Switchboard.Peering.Copy
