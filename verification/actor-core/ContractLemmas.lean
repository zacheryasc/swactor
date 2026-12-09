import Lemmas

set_option warningAsError true

namespace ActorCore

/-- Completing a handler records the handler's local state on the actor. -/
theorem endOk_sets_local {s s' : State} {addr : Addr} {id : OccId}
    {localState : Nat} {effects : List Effect}
    (h : step? s (.endOk addr id localState effects) = some s') :
    ∃ e, s'.endpoints addr = some e ∧ Endpoint.localState e = localState := by
  cases he : s.endpoints addr with
  | none => simp [step?, he] at h
  | some e =>
    cases e with
    | inbox accepts status pending => simp [step?, he] at h
    | actor accepts status l pending inFlight started =>
      cases inFlight with
      | none => simp [step?, he] at h
      | some inf =>
        simp only [step?, he] at h
        by_cases hid : inf = id
        · rw [if_pos_compat hid] at h
          cases ht : s.tracked id with
          | none => simp [ht] at h
          | some t =>
            simp only [ht] at h
            by_cases hcond : (decide (t.status = .selecting) && t.typeOk) = true
            · rw [if_pos_compat hcond] at h
              have hEq := Option.some.inj h
              subst s'
              refine ⟨Endpoint.actor accepts status localState pending none started, ?_, rfl⟩
              simp [State.updateEndpoint, setStatus_endpoints]
            · rw [if_neg_compat hcond] at h
              cases h
        · rw [if_neg_compat hid] at h
          cases h

/-- An `endOk` transition changes only the completing actor's endpoint. -/
theorem endOk_local_isolated {s s' : State} {addr target : Addr} {id : OccId}
    {localState : Nat} {effects : List Effect}
    (h : step? s (.endOk addr id localState effects) = some s')
    (hne : target ≠ addr) :
    s'.endpoints target = s.endpoints target := by
  cases he : s.endpoints addr with
  | none => simp [step?, he] at h
  | some e =>
    cases e with
    | inbox accepts status pending => simp [step?, he] at h
    | actor accepts status l pending inFlight started =>
      cases inFlight with
      | none => simp [step?, he] at h
      | some inf =>
        simp only [step?, he] at h
        by_cases hid : inf = id
        · rw [if_pos_compat hid] at h
          cases ht : s.tracked id with
          | none => simp [ht] at h
          | some t =>
            simp only [ht] at h
            by_cases hcond : (decide (t.status = .selecting) && t.typeOk) = true
            · rw [if_pos_compat hcond] at h
              have hEq := Option.some.inj h
              subst s'
              simp [State.updateEndpoint, if_neg_compat hne, setStatus_endpoints]
            · rw [if_neg_compat hcond] at h
              cases h
        · rw [if_neg_compat hid] at h
          cases h

end ActorCore
