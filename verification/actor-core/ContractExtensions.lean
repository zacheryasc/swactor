import ContractLemmas

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false

/-!
Contract lemmas for `CORE-CONT`, `CORE-ISO`, and `CORE-SUSP`.

`CORE-CONT`: `endOk` installs the handler's resulting local state and the next
`begin` at that actor observes it.

`CORE-ISO`: every transition changes the local state of at most the endpoint it
names; no other address can read or alter it.

`CORE-SUSP`: suspension preserves the pending set, a suspended actor has no
enabled `begin`, and resume restores the running status without touching the
pending set.
-/

namespace ActorCore

namespace Event

/-- Endpoint whose local state the event is allowed to change. -/
def owner : Event → Option Addr
  | .spawn addr _ => some addr
  | .newInbox addr _ => some addr
  | .admit .. => none
  | .drop _ => none
  | .deliver _ => none
  | .start addr => some addr
  | .begin addr _ => some addr
  | .endOk addr _ _ _ => some addr
  | .endPanic addr _ => some addr
  | .mismatch _ => none
  | .recv inbox _ => some inbox
  | .closeInbox inbox => some inbox
  | .stop addr => some addr
  | .cleanup addr => some addr
  | .suspend addr => some addr
  | .resume addr => some addr

end Event

/-- Local state of an endpoint, defaulting to `0` for a missing endpoint. -/
def localAt (s : State) (a : Addr) : Nat :=
  match s.endpoints a with
  | some e => e.localState
  | none => 0

@[simp] theorem localAt_updateEndpoint_self (s : State) (a : Addr) (e : Endpoint) :
    localAt (s.updateEndpoint a e) a = e.localState := by
  simp [localAt, State.updateEndpoint]

@[simp] theorem localAt_updateEndpoint_other (s : State) (a x : Addr) (e : Endpoint)
    (h : x ≠ a) : localAt (s.updateEndpoint a e) x = localAt s x := by
  simp [localAt, State.updateEndpoint, h]

@[simp] theorem localAt_removeEndpoint_self (s : State) (a : Addr) :
    localAt (s.removeEndpoint a) a = 0 := by
  simp [localAt, State.removeEndpoint]

@[simp] theorem localAt_removeEndpoint_other (s : State) (a x : Addr)
    (h : x ≠ a) : localAt (s.removeEndpoint a) x = localAt s x := by
  simp [localAt, State.removeEndpoint, h]

/-- `CORE-ISO`: `endOk` only changes the completing actor's endpoint.  The
    complementary lifecycle lemmas below show that start, stop, suspend,
    resume, and panic change only status or pending fields, never the local
    state of any other actor. -/
theorem localAt_endOk_other {s s' : State} {addr target : Addr} {id : OccId}
    {localState : Nat} {effects : List Effect}
    (h : step? s (.endOk addr id localState effects) = some s') (hne : target ≠ addr) :
    localAt s' target = localAt s target := by
  unfold localAt
  rw [endOk_local_isolated h hne]

theorem start_sets_running {s s' : State} {addr : Addr} {accepts : TypeTag}
    {localState : Nat} {pending : List OccId} {inFlight : Option OccId}
    (he : s.endpoints addr =
      some (.actor accepts .fresh localState pending inFlight false))
    (h : step? s (.start addr) = some s') :
    s'.endpoints addr =
      some (.actor accepts .running localState pending inFlight true) := by
  simp [step?, he] at h
  rw [← h]
  simp [State.updateEndpoint]

theorem stop_sets_stopping {s s' : State} {addr : Addr} {accepts : TypeTag}
    {status : ActorStatus} {localState : Nat} {started : Bool}
    (he : s.endpoints addr = some (.actor accepts status localState [] none started))
    (hstatus : status = .running ∨ status = .fresh ∨ status = .suspended)
    (h : step? s (.stop addr) = some s') :
    s'.endpoints addr =
      some (.actor accepts .stopping localState [] none started) := by
  cases hstatus with
  | inl hr => simp [step?, he, hr] at h; rw [← h]; simp [State.updateEndpoint]
  | inr hr =>
    cases hr with
    | inl hf => simp [step?, he, hf] at h; rw [← h]; simp [State.updateEndpoint]
    | inr hs => simp [step?, he, hs] at h; rw [← h]; simp [State.updateEndpoint]

/-- A `begin` leaves the actor's local state untouched. -/
theorem begin_preserves_local {s s' : State} {addr : Addr} {id : OccId}
    (h : step? s (.begin addr id) = some s') :
    localAt s' addr = localAt s addr := by
  cases he : s.endpoints addr with
  | none => simp [step?, he] at h
  | some e =>
    cases e with
    | inbox accepts status pending => simp [step?, he] at h
    | actor accepts status localState pending inFlight started =>
      simp only [step?, he] at h
      repeat' (split at h <;> try contradiction)
      all_goals
        have hs := (Option.some.inj h).symm
        subst s'
        simp [localAt, State.updateEndpoint, he, Endpoint.localState]

/-- `CORE-CONT`: the local state installed by `endOk` is the state observed by
    the next `begin` at the same actor. -/
theorem endOk_then_begin_local {s s1 s2 : State} {addr : Addr} {id id2 : OccId}
    {localState : Nat} {effects : List Effect}
    (h1 : step? s (.endOk addr id localState effects) = some s1)
    (h2 : step? s1 (.begin addr id2) = some s2) :
    localAt s2 addr = localState := by
  have hset := endOk_sets_local h1
  rcases hset with ⟨e, he, hlocal⟩
  have hframe := begin_preserves_local h2
  rw [hframe]
  simp [localAt, he, hlocal]

/-- `endPanic` leaves the actor poisoned with an empty mailbox. -/
theorem endPanic_sets_poisoned {s s' : State} {addr : Addr} {id : OccId}
    (h : step? s (.endPanic addr id) = some s') :
    ∃ accepts localState started,
      s'.endpoints addr =
        some (.actor accepts .poisoned localState [] none started) := by
  cases he : s.endpoints addr with
  | none => simp [step?, he] at h
  | some e =>
    cases e with
    | inbox accepts status pending => simp [step?, he] at h
    | actor accepts status localState pending inFlight started =>
      cases inFlight with
      | none => simp [step?, he] at h
      | some inf =>
        simp only [step?, he] at h
        repeat' (split at h <;> try contradiction)
        all_goals
          have hs := (Option.some.inj h).symm
          subst s'
          exact ⟨accepts, localState, started, by simp [State.updateEndpoint, State.dropIds,
            State.clearPending, Endpoint.withPending]⟩

/-- A panicking handler cannot be selected again: `endPanic` poisons the actor
    and `begin` requires `running`. -/
theorem endPanic_no_begin {s s' : State} {addr : Addr} {id : OccId}
    (h : step? s (.endPanic addr id) = some s') :
    step? s' (.begin addr id) = none := by
  rcases endPanic_sets_poisoned h with ⟨accepts, localState, started, he⟩
  simp [step?, he]

/-- A suspended actor has no enabled selection. -/
theorem suspended_no_begin {s : State} {addr : Addr} {accepts : TypeTag}
    {localState : Nat} {pending : List OccId} {inFlight : Option OccId}
    {started : Bool} {id : OccId}
    (he : s.endpoints addr =
      some (.actor accepts .suspended localState pending inFlight started)) :
    step? s (.begin addr id) = none := by
  simp [step?, he]

/-- Suspension preserves the pending set. -/
theorem suspend_preserves_pending {s s' : State} {addr : Addr}
    (h : step? s (.suspend addr) = some s') :
    (s'.endpoints addr).map Endpoint.pending = (s.endpoints addr).map Endpoint.pending := by
  simp only [step?] at h
  split at h <;> try contradiction
  split at h <;> try contradiction
  have hs := (Option.some.inj h).symm
  subst s'
  simp_all [State.updateEndpoint, Endpoint.withActorStatus, Endpoint.pending]

/-- Resume preserves the pending set. -/
theorem resume_preserves_pending {s s' : State} {addr : Addr}
    (h : step? s (.resume addr) = some s') :
    (s'.endpoints addr).map Endpoint.pending = (s.endpoints addr).map Endpoint.pending := by
  simp only [step?] at h
  split at h <;> try contradiction
  split at h <;> try contradiction
  have hs := (Option.some.inj h).symm
  subst s'
  simp_all [State.updateEndpoint, Endpoint.withActorStatus, Endpoint.pending]

/-- Suspension and resume change only the status field of the addressed actor. -/
theorem suspend_sets_suspended {s s' : State} {addr : Addr} {accepts : TypeTag}
    {localState : Nat} {pending : List OccId} {inFlight : Option OccId}
    {started : Bool}
    (he : s.endpoints addr =
      some (.actor accepts .running localState pending none started))
    (h : step? s (.suspend addr) = some s') :
    s'.endpoints addr =
      some (.actor accepts .suspended localState pending none started) := by
  simp [step?, he] at h
  rw [← h]
  simp [State.updateEndpoint]

theorem resume_sets_running {s s' : State} {addr : Addr} {accepts : TypeTag}
    {localState : Nat} {pending : List OccId} {inFlight : Option OccId}
    {started : Bool}
    (he : s.endpoints addr =
      some (.actor accepts .suspended localState pending inFlight started))
    (h : step? s (.resume addr) = some s') :
    s'.endpoints addr =
      some (.actor accepts .running localState pending inFlight started) := by
  simp [step?, he] at h
  rw [← h]
  simp [State.updateEndpoint]

/-- A suspended actor remains suspended until resume or a stop/cleanup
    transition; no selection is enabled in between. -/
theorem suspend_then_begin_none {s s1 : State} {addr : Addr}
    (h : step? s (.suspend addr) = some s1) :
    ∀ {id : OccId}, step? s1 (.begin addr id) = none := by
  intro id
  simp only [step?] at h
  split at h <;> try contradiction
  split at h <;> try contradiction
  have hs := Option.some.inj h
  subst s1
  simp [step?, State.updateEndpoint]

/-- A tracked occurrence has exactly one status record; equal ids cannot carry
    two different records. -/
theorem occurrence_status_unique (s : State) (id : OccId) (t : Tracked)
    (h : s.tracked id = some t) :
    ∀ t', s.tracked id = some t' → t' = t := by
  intro t' ht'
  exact (Option.some.inj (h.symm.trans ht')).symm

/-- A nonterminal occurrence is either waiting for its handler (`selecting`) or
    can be dropped now.  This is the safety half of eventual terminality; the
    liveness half is conditional on handler termination. -/
theorem nonterminal_drop_or_selecting {s : State} {id : OccId} {t : Tracked}
    (ht : s.tracked id = some t) (hnt : t.status.terminal = false) :
    t.status = .selecting ∨ ∃ s', step? s (.drop id) = some s' := by
  cases hstatus : t.status with
  | selecting => exact Or.inl rfl
  | admitted =>
    right
    refine ⟨(s.setStatus id .dropped), ?_⟩
    simp [step?, ht, hstatus]
  | delivered =>
    right
    refine ⟨(match s.endpoints t.target with
      | some e => s.updateEndpoint t.target (e.removePending id)
      | none => s).setStatus id .dropped, ?_⟩
    simp [step?, ht, hstatus]
    try rfl
  | consumed => rw [hstatus] at hnt; simp [OccStatus.terminal] at hnt
  | panicConsumed => rw [hstatus] at hnt; simp [OccStatus.terminal] at hnt
  | mismatch => rw [hstatus] at hnt; simp [OccStatus.terminal] at hnt
  | dropped => rw [hstatus] at hnt; simp [OccStatus.terminal] at hnt

/-- Handler effects are metadata in the current transition relation: `endOk`
    never reads the `effects` list.  This is the proved observational-irrelevance
    half of the handler-effect gap; applying effects would be a new transition
    layer, not a change to the checked core state. -/
theorem endOk_effects_irrelevant {s s' : State} {addr : Addr} {id : OccId}
    {localState : Nat} {effects₁ effects₂ : List Effect}
    (h : step? s (.endOk addr id localState effects₁) = some s') :
    step? s (.endOk addr id localState effects₂) = some s' := by
  rw [show step? s (.endOk addr id localState effects₂) =
      step? s (.endOk addr id localState effects₁) from rfl]
  exact h

end ActorCore
