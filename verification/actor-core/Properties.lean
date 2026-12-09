import Spec

set_option warningAsError true

namespace ActorCore

@[simp] theorem setStatus_endpoints (s : State) (id : OccId) (st : OccStatus) :
    (s.setStatus id st).endpoints = s.endpoints := by
  simp only [State.setStatus]
  split
  · split <;> simp [State.setTracked]
  · rfl

/-- Spawning at the reserved address installs a fresh actor. -/
theorem spawn_fresh {s s' : State} {addr : Addr} {accepts : TypeTag}
    (h : step? s (.spawn addr accepts) = some s') :
    s'.endpoints addr = some (.actor accepts .fresh 0 [] none false) := by
  simp only [step?] at h
  split at h
  · split at h
    · have hs : s' =
        (s.addEndpoint addr (Endpoint.actor accepts ActorStatus.fresh 0 [] none false)).setNextAddr
          (s.nextAddr + 1) := by
        exact Option.some.inj h.symm
      subst s'
      simp [State.addEndpoint, State.updateEndpoint, State.setNextAddr]
    · contradiction
  · contradiction

/-- Spawning consumes exactly one address slot. -/
theorem spawn_nextAddr {s s' : State} {addr : Addr} {accepts : TypeTag}
    (h : step? s (.spawn addr accepts) = some s') :
    s'.nextAddr = s.nextAddr + 1 := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  all_goals
    have hs := Option.some.inj h
    subst s'
    simp [State.addEndpoint, State.setNextAddr]

/-- Admission allocates one fresh occurrence and records its target and status. -/
theorem admit_tracked {s s' : State} {id : OccId} {target : Addr} {msg : Msg}
    (h : step? s (.admit id target msg) = some s') :
    s'.nextOcc = s.nextOcc + 1 ∧
      ∃ t, s'.tracked id = some t ∧ t.target = target ∧ t.status = .admitted := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  all_goals
    have hs := Option.some.inj h
    subst s'
    simp [State.setTracked, State.setNextOcc]

/-- Begin is enabled only for a running, started actor with no in-flight handler. -/
theorem begin_requires_idle {s s' : State} {addr : Addr} {id : OccId}
    (h : step? s (.begin addr id) = some s') :
    ∃ e, s.endpoints addr = some e ∧ Endpoint.inFlight e = none := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  simp_all [Endpoint.inFlight]

/-- Begin selects only a type-correct delivered occurrence. -/
theorem begin_type_ok {s s' : State} {addr : Addr} {id : OccId}
    (h : step? s (.begin addr id) = some s') :
    ∃ t, s.tracked id = some t ∧ t.typeOk = true := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  simp_all

/-- Begin moves the selected occurrence into the actor's in-flight slot. -/
theorem begin_inFlight {s s' : State} {addr : Addr} {id : OccId}
    (h : step? s (.begin addr id) = some s') :
    ∃ e, s'.endpoints addr = some e ∧ Endpoint.inFlight e = some id := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  all_goals
    have hs := Option.some.inj h
    subst s'
    simp [State.updateEndpoint, Endpoint.inFlight]

/-- Inbox receive returns only a type-correct delivered occurrence. -/
theorem recv_type_ok {s s' : State} {inbox : Addr} {id : OccId}
    (h : step? s (.recv inbox id) = some s') :
    ∃ t, s.tracked id = some t ∧ t.typeOk = true := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  simp_all

/-- Completing a handler consumes only a type-correct in-flight occurrence. -/
theorem endOk_type_ok {s s' : State} {addr : Addr} {id : OccId}
    {localState : Nat} {effects : List Effect}
    (h : step? s (.endOk addr id localState effects) = some s') :
    ∃ t, s.tracked id = some t ∧ t.typeOk = true := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  simp_all

/-- A panic consumes only a type-correct in-flight occurrence. -/
theorem endPanic_type_ok {s s' : State} {addr : Addr} {id : OccId}
    (h : step? s (.endPanic addr id) = some s') :
    ∃ t, s.tracked id = some t ∧ t.typeOk = true := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  simp_all

/-- Closing an inbox removes its address. -/
theorem closeInbox_removed {s s' : State} {inbox : Addr}
    (h : step? s (.closeInbox inbox) = some s') :
    s'.endpoints inbox = none := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  all_goals
    have hs := Option.some.inj h
    subst s'
    simp [State.removeEndpoint]

/-- A stop request clears the actor's pending set. -/
theorem stop_clears_pending {s s' : State} {addr : Addr}
    (h : step? s (.stop addr) = some s') :
    ∃ e, s'.endpoints addr = some e ∧ Endpoint.pending e = [] := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  all_goals
    have hs := Option.some.inj h
    subst s'
    simp [State.updateEndpoint, Endpoint.pending]

/-- Cleaning up a stopping or poisoned actor removes its address. -/
theorem cleanup_removed {s s' : State} {addr : Addr}
    (h : step? s (.cleanup addr) = some s') :
    s'.endpoints addr = none := by
  simp only [step?] at h
  repeat' (split at h <;> try contradiction)
  all_goals
    have hs := Option.some.inj h
    subst s'
    simp [State.removeEndpoint]

/-- Admission to an address with no endpoint is rejected. -/
theorem admit_unknown {s : State} {id : OccId} {target : Addr} {msg : Msg}
    (h : s.endpoints target = none) :
    step? s (.admit id target msg) = none := by
  by_cases hid : id = s.nextOcc
  · simp [step?, hid, h]
  · simp [step?, hid]

end ActorCore
