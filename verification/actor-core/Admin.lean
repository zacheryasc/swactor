import WF

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

/-!
A small model of the privileged admin surface.

Admin commands are not part of the actor contract in `CONTRACT.md`, but the
runtime ships them as operator tools. The properties that matter are narrow:

* `inspect`/`list` are read-only;
* `replace` changes only the actor's local state;
* `stop`/`suspend`/`resume` reuse the core lifecycle transitions;
* a missing endpoint rejects the command without changing state;
* every successful admin transition preserves `WellFormed`.

This is deliberately not a model of transport, authorization, or the reply
envelope. It models the state transition, which is what makes admin tools safe
to run against a live actor core.
-/

namespace ActorCore

inductive AdminOp where
  | inspect (addr : Addr)
  | list
  | stop (addr : Addr)
  | suspend (addr : Addr)
  | resume (addr : Addr)
  | replace (addr : Addr) (localState : Nat)
deriving Repr, DecidableEq

def adminStep? (s : State) : AdminOp → Option State
  | .inspect _ => some s
  | .list => some s
  | .stop addr => step? s (.stop addr)
  | .suspend addr => step? s (.suspend addr)
  | .resume addr =>
    match s.endpoints addr with
    | some (.actor accepts status localState pending inFlight started) =>
      if status = .suspended then
        some (s.updateEndpoint addr
          (.actor accepts .running localState pending inFlight started))
      else if status = .running then
        some s
      else none
    | _ => none
  | .replace addr localState =>
    match s.endpoints addr with
    | some (.actor accepts status oldState pending inFlight started) =>
      some (s.updateEndpoint addr
        (.actor accepts status localState pending inFlight started))
    | _ => none

theorem adminStep_wf {s s' : State} {op : AdminOp}
    (hs : adminStep? s op = some s') (wf : WellFormed s) : WellFormed s' := by
  cases op with
  | inspect addr =>
    simp only [adminStep?] at hs
    injection hs with h
    subst s'
    exact wf
  | list =>
    simp only [adminStep?] at hs
    injection hs with h
    subst s'
    exact wf
  | stop addr =>
    have hstep : step? s (.stop addr) = some s' := by
      simpa [adminStep?] using hs
    exact step_wf hstep wf
  | suspend addr =>
    have hstep : step? s (.suspend addr) = some s' := by
      simpa [adminStep?] using hs
    exact step_wf hstep wf
  | resume addr =>
    cases h : s.endpoints addr with
    | none => simp [adminStep?, h] at hs
    | some e =>
      cases e with
      | actor accepts status localState pending inFlight started =>
        simp only [adminStep?, h] at hs
        by_cases hSusp : status = .suspended
        · rw [if_pos_compat hSusp] at hs
          injection hs with hEq
          subst s'
          subst hSusp
          exact update_endpoint_wf wf h (wf.addr_lt_next h) rfl rfl
        · by_cases hRun : status = .running
          · rw [if_neg_compat hSusp, if_pos_compat hRun] at hs
            injection hs with hEq
            subst s'
            exact wf
          · rw [if_neg_compat hSusp, if_neg_compat hRun] at hs
            cases hs
      | inbox accepts status pending => simp [adminStep?, h] at hs
  | replace addr localState =>
    cases h : s.endpoints addr with
    | none => simp [adminStep?, h] at hs
    | some e =>
      cases e with
      | actor accepts status oldState pending inFlight started =>
        simp only [adminStep?, h] at hs
        injection hs with hEq
        subst s'
        exact update_endpoint_wf wf h (wf.addr_lt_next h) rfl rfl
      | inbox accepts status pending => simp [adminStep?, h] at hs

theorem admin_inspect_eq (s : State) (addr : Addr) :
    adminStep? s (.inspect addr) = some s := rfl

theorem admin_list_eq (s : State) :
    adminStep? s .list = some s := rfl

theorem admin_missing_stop (s : State) (addr : Addr)
    (h : s.endpoints addr = none) :
    adminStep? s (.stop addr) = none := by
  simp [adminStep?, h, step?]

theorem admin_missing_suspend (s : State) (addr : Addr)
    (h : s.endpoints addr = none) :
    adminStep? s (.suspend addr) = none := by
  simp [adminStep?, h, step?]

theorem admin_missing_resume (s : State) (addr : Addr)
    (h : s.endpoints addr = none) :
    adminStep? s (.resume addr) = none := by
  simp [adminStep?, h]

theorem admin_missing_replace (s : State) (addr : Addr) (localState : Nat)
    (h : s.endpoints addr = none) :
    adminStep? s (.replace addr localState) = none := by
  simp [adminStep?, h]

theorem admin_replace_local {s s' : State} {addr : Addr} {localState : Nat}
    {accepts : TypeTag} {status : ActorStatus} {oldState : Nat}
    {pending : List OccId} {inFlight : Option OccId} {started : Bool}
    (he : s.endpoints addr =
      some (.actor accepts status oldState pending inFlight started))
    (hs : adminStep? s (.replace addr localState) = some s') :
    s'.endpoints addr =
      some (.actor accepts status localState pending inFlight started) := by
  simp only [adminStep?, he] at hs
  injection hs with hEq
  subst hEq
  simp [State.updateEndpoint]

theorem admin_replace_preserves_tracked {s s' : State} {addr : Addr} {localState : Nat}
    (hs : adminStep? s (.replace addr localState) = some s') :
    s'.tracked = s.tracked := by
  cases h : s.endpoints addr with
  | none => simp [adminStep?, h] at hs
  | some e =>
    cases e with
    | actor accepts status oldState pending inFlight started =>
      simp only [adminStep?, h] at hs
      injection hs with hEq
      subst hEq
      simp [State.updateEndpoint]
    | inbox accepts status pending => simp [adminStep?, h] at hs

theorem admin_replace_preserves_cursors {s s' : State} {addr : Addr} {localState : Nat}
    (hs : adminStep? s (.replace addr localState) = some s') :
    s'.nextAddr = s.nextAddr ∧ s'.nextOcc = s.nextOcc := by
  cases h : s.endpoints addr with
  | none => simp [adminStep?, h] at hs
  | some e =>
    cases e with
    | actor accepts status oldState pending inFlight started =>
      simp only [adminStep?, h] at hs
      injection hs with hEq
      subst hEq
      simp [State.updateEndpoint]
    | inbox accepts status pending => simp [adminStep?, h] at hs

theorem admin_suspend_sets_status {s s' : State} {addr : Addr}
    {accepts : TypeTag} {localState : Nat} {pending : List OccId}
    (he : s.endpoints addr =
      some (.actor accepts .running localState pending none true))
    (hs : adminStep? s (.suspend addr) = some s') :
    s'.endpoints addr =
      some (.actor accepts .suspended localState pending none true) := by
  have hstep : step? s (.suspend addr) = some s' := by
    simpa [adminStep?] using hs
  simp [step?, he] at hstep
  rw [← hstep]
  simp [State.updateEndpoint]

theorem admin_resume_sets_status {s s' : State} {addr : Addr}
    {accepts : TypeTag} {localState : Nat} {pending : List OccId}
    {inFlight : Option OccId} {started : Bool}
    (he : s.endpoints addr =
      some (.actor accepts .suspended localState pending inFlight started))
    (hs : adminStep? s (.resume addr) = some s') :
    s'.endpoints addr =
      some (.actor accepts .running localState pending inFlight started) := by
  simp [adminStep?, he] at hs
  rw [← hs]
  simp [State.updateEndpoint]

end ActorCore
