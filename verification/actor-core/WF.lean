import WFHelpers

set_option maxHeartbeats 1000000
set_option warningAsError true
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false

namespace ActorCore

theorem install_endpoint_wf {s : State} (wf : WellFormed s) {a : Addr} {ep : Endpoint}
    (hNone : s.endpoints a = none) (ha : a = s.nextAddr)
    (hp : ep.pending = []) (hi : ep.inFlight = none) :
    WellFormed ((s.addEndpoint a ep).setNextAddr (s.nextAddr + 1)) := by
  subst a
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x e he
    by_cases hx : x = s.nextAddr
    · subst x
      simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_pos_compat] at he
      injection he with he'
      subst e
      exact Nat.lt_succ_self s.nextAddr
    · simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_neg_compat hx] at he
      have := wf.addr_lt_next he
      simpa using Nat.lt_succ_of_lt this
  · intro id t ht
    simpa [State.addEndpoint, State.updateEndpoint, State.setNextAddr] using wf.occ_lt_next ht
  · intro x e id he hmem
    by_cases hx : x = s.nextAddr
    · subst x
      simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_pos_compat] at he
      injection he with he'
      subst e
      rw [hp] at hmem
      cases hmem
    · simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_neg_compat hx] at he
      exact wf.pending_tracked he hmem
  · intro x e id he hin
    by_cases hx : x = s.nextAddr
    · subst x
      simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_pos_compat] at he
      injection he with he'
      subst e
      rw [hi] at hin
      cases hin
    · simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_neg_compat hx] at he
      exact wf.inFlight_tracked he hin
  · intro x e he
    by_cases hx : x = s.nextAddr
    · subst x
      simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_pos_compat] at he
      injection he with he'
      subst e
      rw [hp]
      simp
    · simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_neg_compat hx] at he
      exact wf.pending_nodup he
  · intro x e id he hin hmem
    by_cases hx : x = s.nextAddr
    · subst x
      simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_pos_compat] at he
      injection he with he'
      subst e
      rw [hi] at hin
      cases hin
    · simp only [State.addEndpoint, State.updateEndpoint, State.setNextAddr, if_neg_compat hx] at he
      exact wf.inFlight_not_pending he hin hmem

theorem step_wf {s s' : State} {e : Event}
    (hs : step? s e = some s') (wf : WellFormed s) : WellFormed s' := by
  cases e <;> simp only [step?] at hs
  case spawn addr accepts =>
    split at hs
    · rename_i hAddr
      split at hs
      · rename_i hNone
        have hEq := Option.some.inj hs
        subst s'
        exact install_endpoint_wf wf hNone hAddr rfl rfl
      · contradiction
    · contradiction
  case newInbox addr accepts =>
    split at hs
    · rename_i hAddr
      split at hs
      · rename_i hNone
        have hEq := Option.some.inj hs
        subst s'
        exact install_endpoint_wf wf hNone hAddr rfl rfl
      · contradiction
    · contradiction
  case start addr =>
    cases h : s.endpoints addr with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status localState pending inFlight started =>
        simp only [step?, h] at hs
        split at hs
        · rename_i hcond
          have hEq := Option.some.inj hs
          subst s'
          exact update_endpoint_wf wf h (wf.addr_lt_next h) rfl rfl
        · cases hs
      | inbox accepts status pending =>
        simp [step?, h] at hs
  case endOk addr id localState effects =>
    cases h : s.endpoints addr with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status localState' pending inFlight started =>
        cases inFlight with
        | none => simp [step?, h] at hs
        | some inflight =>
          cases ht : s.tracked id with
          | none => simp [step?, h, ht] at hs
          | some t =>
            simp only [step?, h, ht] at hs
            by_cases hid : inflight = id
            · rw [if_pos_compat hid] at hs
              by_cases hcond : (decide (t.status = .selecting) && t.typeOk) = true
              · rw [if_pos_compat hcond] at hs
                have hEq := Option.some.inj hs
                subst s'
                rw [hid] at h
                have hin : s.endpoints addr =
                    some (Endpoint.actor accepts status localState' pending (some id) started) := h
                rcases wf.inFlight_tracked hin (by rfl) with ⟨t', ht', htarget', hsel', htype'⟩
                have hnotp := wf.inFlight_not_pending hin (by rfl)
                exact update_endpoint_clear_flight_setStatus_wf wf h (wf.addr_lt_next h) rfl rfl
                  ht' hnotp htarget'
              · rw [if_neg_compat hcond] at hs
                cases hs
            · rw [if_neg_compat hid] at hs
              cases hs
      | inbox accepts status pending => simp [step?, h] at hs
  case suspend addr =>
    cases h : s.endpoints addr with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status localState pending inFlight started =>
        simp only [step?, h] at hs
        split at hs
        · rename_i hcond
          have hEq := Option.some.inj hs
          subst s'
          exact update_endpoint_wf wf h (wf.addr_lt_next h) rfl rfl
        · cases hs
      | inbox accepts status pending => simp [step?, h] at hs
  case resume addr =>
    cases h : s.endpoints addr with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status localState pending inFlight started =>
        simp only [step?, h] at hs
        split at hs
        · rename_i hcond
          have hEq := Option.some.inj hs
          subst s'
          exact update_endpoint_wf wf h (wf.addr_lt_next h) rfl rfl
        · cases hs
      | inbox accepts status pending => simp [step?, h] at hs
  case cleanup addr =>
    cases h : s.endpoints addr with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status localState pending inFlight started =>
        simp only [step?, h] at hs
        split at hs
        · rename_i hcond
          have hEq := Option.some.inj hs
          subst s'
          exact remove_endpoint_wf (retireTargeting_wf (a := addr) wf)
        · cases hs
      | inbox accepts status pending => simp [step?, h] at hs
  case begin addr id =>
    cases h : s.endpoints addr with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status localState pending inFlight started =>
        simp only [step?, h] at hs
        by_cases hr : status = .running
        · by_cases hf : inFlight = none
          · by_cases hstart : started = true
            · by_cases hmem : id ∈ pending
              · rw [if_pos_compat (by simp [hr, hf, hstart, hmem])] at hs
                cases ht : s.tracked id with
                | none => simp [ht] at hs
                | some t =>
                  simp only [ht] at hs
                  by_cases htg : t.target = addr
                  · by_cases hst : t.status = .delivered
                    · by_cases hty : t.typeOk = true
                      · rw [if_pos_compat (by simp [htg, hst, hty])] at hs
                        have hEq := Option.some.inj hs
                        subst s'
                        exact update_endpoint_begin_wf wf h (wf.addr_lt_next h) rfl rfl ht hst htg hty hmem hf
                      · rw [if_neg_compat (by simp [hty])] at hs
                        cases hs
                    · rw [if_neg_compat (by simp [hst])] at hs
                      cases hs
                  · rw [if_neg_compat (by simp [htg])] at hs
                    cases hs
              · rw [if_neg_compat (by simp [hmem])] at hs
                cases hs
            · rw [if_neg_compat (by simp [hstart])] at hs
              cases hs
          · rw [if_neg_compat (by simp [hf])] at hs
            cases hs
        · rw [if_neg_compat (by simp [hr])] at hs
          cases hs
      | inbox accepts status pending => simp [step?, h] at hs
  case deliver id =>
    cases ht : s.tracked id with
    | none => simp [step?, ht] at hs
    | some t =>
      simp only [step?, ht] at hs
      by_cases hst : t.status = .admitted
      · rw [if_pos_compat hst] at hs
        cases he : s.endpoints t.target with
        | none => simp [he] at hs
        | some e =>
          simp only [he] at hs
          by_cases hacc : e.acceptsDelivery = true
          · rw [if_pos_compat hacc] at hs
            have hEq := Option.some.inj hs
            subst s'
            have hnotp : id ∉ e.pending := admitted_not_mem_pending wf ht hst he
            have hnotf : e.inFlight ≠ some id := not_inFlight_of_admitted wf he ht hst
            have hwf1 : WellFormed (s.setStatus id .delivered) := by
              refine setStatus_wf wf ?_ ?_
              · intro a e' he' hmem
                by_cases ha : a = t.target
                · subst a
                  have heq : e' = e := by
                    rw [he] at he'
                    injection he' with h
                    exact h.symm
                  subst e'
                  exact hnotp hmem
                · exact not_mem_pending_of_target wf ht rfl he' ha hmem
              · intro a e' he' hin
                by_cases ha : a = t.target
                · subst a
                  have heq : e' = e := by
                    rw [he] at he'
                    injection he' with h
                    exact h.symm
                  subst e'
                  exact hnotf hin
                · exact not_inFlight_of_target wf ht rfl he' ha hin
            have he1 : (s.setStatus id .delivered).endpoints t.target = some e := by
              simpa [setStatus_endpoints] using he
            have ht1 : (s.setStatus id .delivered).tracked id = some { t with status := .delivered } := by
              have hnt : t.status.terminal = false := by simp [hst, OccStatus.terminal]
              exact State.setStatus_tracked_self_nonterminal s id .delivered t ht hnt
            have hA1 : t.target < (s.setStatus id .delivered).nextAddr := by
              simpa [setStatus_nextAddr] using wf.addr_lt_next he
            exact update_endpoint_add_pending_wf hwf1 he1 hA1
              (by simp [Endpoint.addPending]) (by simp [Endpoint.addPending])
              ht1 rfl rfl hnotp hnotf
          · rw [if_neg_compat hacc] at hs
            cases hs
      · rw [if_neg_compat hst] at hs
        cases hs
  case mismatch id =>
    cases ht : s.tracked id with
    | none => simp [step?, ht] at hs
    | some t =>
      simp only [step?, ht] at hs
      by_cases hst : t.status = .delivered
      · by_cases hty : t.typeOk = false
        · rw [if_pos_compat (by simp [hst, hty])] at hs
          cases he : s.endpoints t.target with
          | none =>
            simp only [he] at hs
            have hEq := Option.some.inj hs
            subst s'
            refine setStatus_wf wf ?_ ?_
            · intro a e he' hmem
              rcases wf.pending_tracked he' hmem with ⟨t', ht', htarget', _⟩
              rw [ht] at ht'
              injection ht' with hEq'
              subst t'
              rw [← htarget'] at he'
              rw [he] at he'
              cases he'
            · intro a e he' hin
              rcases wf.inFlight_tracked he' hin with ⟨t', ht', htarget', _, _⟩
              rw [ht] at ht'
              injection ht' with hEq'
              subst t'
              rw [← htarget'] at he'
              rw [he] at he'
              cases he'
          | some e =>
            simp only [he] at hs
            have hEq := Option.some.inj hs
            subst s'
            exact update_endpoint_remove_pending_setStatus_wf wf he (wf.addr_lt_next he)
              (by simp [Endpoint.removePending]) (by simp [Endpoint.removePending])
              ht rfl hst
        · rw [if_neg_compat (by simp [hty])] at hs
          cases hs
      · rw [if_neg_compat (by simp [hst])] at hs
        cases hs
  case recv inbox id =>
    cases h : s.endpoints inbox with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status pending => simp [step?, h] at hs
      | inbox accepts status pending =>
        simp only [step?, h] at hs
        by_cases hopen : status = .open
        · by_cases hmem : id ∈ pending
          · rw [if_pos_compat (by simp [hopen, hmem])] at hs
            cases ht : s.tracked id with
            | none => simp [ht] at hs
            | some t =>
              simp only [ht] at hs
              by_cases htg : t.target = inbox
              · by_cases hd : t.status = .delivered
                · by_cases hty : t.typeOk = true
                  · rw [if_pos_compat (by simp [htg, hd, hty])] at hs
                    have hEq := Option.some.inj hs
                    subst s'
                    exact update_endpoint_remove_pending_setStatus_wf wf h (wf.addr_lt_next h)
                      rfl rfl ht htg hd
                  · rw [if_neg_compat (by simp [hty])] at hs
                    cases hs
                · rw [if_neg_compat (by simp [hd])] at hs
                  cases hs
              · rw [if_neg_compat (by simp [htg])] at hs
                cases hs
          · rw [if_neg_compat (by simp [hmem])] at hs
            cases hs
        · rw [if_neg_compat (by simp [hopen])] at hs
          cases hs
  case closeInbox inbox =>
    cases h : s.endpoints inbox with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status pending => simp [step?, h] at hs
      | inbox accepts status pending =>
        simp only [step?, h] at hs
        split at hs
        · rename_i hcond
          have hEq := Option.some.inj hs
          subst s'
          exact remove_endpoint_wf (retireTargeting_wf (a := inbox) wf)
        · cases hs
  case stop addr =>
    cases h : s.endpoints addr with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status localState pending inFlight started =>
        simp only [step?, h] at hs
        by_cases hrun : (status = .running || status = .fresh || status = .suspended) = true
        · by_cases hfly : inFlight = none
          · rw [if_pos_compat (by simp [hrun, hfly])] at hs
            have hEq := Option.some.inj hs
            subst s'
            have hwf1 : WellFormed (s.retireTargeting addr) :=
              retireTargeting_wf (a := addr) wf
            have he2 : (s.retireTargeting addr).endpoints addr =
                some (Endpoint.actor accepts status localState [] none started) := by
              rw [retireTargeting_endpoints, State.clearPending]
              simp [h, State.updateEndpoint, Endpoint.withPending, hfly]
            have hA2 : addr < (s.retireTargeting addr).nextAddr := by
              simpa [retireTargeting_nextAddr] using wf.addr_lt_next h
            exact update_endpoint_wf_clear_pending hwf1 he2 hA2 rfl rfl
          · rw [if_neg_compat (by simp [hfly])] at hs
            cases hs
        · rw [if_neg_compat (by simp [hrun])] at hs
          cases hs
      | inbox accepts status pending => simp [step?, h] at hs
  case endPanic addr id =>
    cases h : s.endpoints addr with
    | none => simp [step?, h] at hs
    | some e =>
      cases e with
      | actor accepts status localState pending inFlight started =>
        cases inFlight with
        | none => simp [step?, h] at hs
        | some inflight =>
          cases ht : s.tracked id with
          | none => simp [step?, h, ht] at hs
          | some t =>
            simp only [step?, h, ht] at hs
            by_cases hid : inflight = id
            · rw [if_pos_compat hid] at hs
              by_cases hcond : (decide (t.status = .selecting) && t.typeOk) = true
              · rw [if_pos_compat hcond] at hs
                have hEq := Option.some.inj hs
                subst s'
                rw [hid] at h
                have hin : s.endpoints addr =
                    some (Endpoint.actor accepts status localState pending (some id) started) := h
                rcases wf.inFlight_tracked hin (by rfl) with ⟨t', ht', htarget', hsel', htype'⟩
                have hwf1 : WellFormed (s.retireTargeting addr) :=
              retireTargeting_wf (a := addr) wf
                have he2 : (s.retireTargeting addr).endpoints addr =
                    some (Endpoint.actor accepts status localState [] (some id) started) := by
                  rw [retireTargeting_endpoints, State.clearPending]
                  simp [h, State.updateEndpoint, Endpoint.withPending]
                have hA2 : addr < (s.retireTargeting addr).nextAddr := by
                  simpa [retireTargeting_nextAddr] using wf.addr_lt_next h
                have hwf2 : WellFormed ((s.retireTargeting addr).updateEndpoint addr
                    (Endpoint.actor accepts .poisoned localState [] none started)) :=
                  update_endpoint_wf_clear_pending hwf1 he2 hA2 rfl rfl
                refine setStatus_wf hwf2 ?_ ?_
                · intro b eb heb hmem
                  by_cases hb : b = addr
                  · subst b
                    simp only [State.updateEndpoint, if_pos_compat] at heb
                    injection heb with heb'
                    subst eb
                    cases hmem
                  · have heb_s : s.endpoints b = some eb := by
                      simp only [State.updateEndpoint, if_neg_compat hb] at heb
                      rw [retireTargeting_endpoints] at heb
                      simpa [State.clearPending, h, State.updateEndpoint, hb] using heb
                    exact not_mem_pending_of_target wf ht' htarget' heb_s hb hmem
                · intro b eb heb hin'
                  by_cases hb : b = addr
                  · subst b
                    simp only [State.updateEndpoint, if_pos_compat] at heb
                    injection heb with heb'
                    subst eb
                    cases hin'
                  · have heb_s : s.endpoints b = some eb := by
                      simp only [State.updateEndpoint, if_neg_compat hb] at heb
                      rw [retireTargeting_endpoints] at heb
                      simpa [State.clearPending, h, State.updateEndpoint, hb] using heb
                    exact not_inFlight_of_target wf ht' htarget' heb_s hb hin'
              · rw [if_neg_compat hcond] at hs
                cases hs
            · rw [if_neg_compat hid] at hs
              cases hs
      | inbox accepts status pending => simp [step?, h] at hs
  case admit id target msg =>
    simp [step?] at hs
    rcases hs with ⟨hid, hs⟩
    subst id
    cases he : s.endpoints target with
    | none => simp [he] at hs
    | some e =>
      simp only [he] at hs
      cases ht : s.tracked s.nextOcc with
      | some _ => simp [ht] at hs
      | none =>
        simp only [ht] at hs
        have hEq := Option.some.inj hs
        subst s'
        refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
        · intro a e' he'
          exact wf.addr_lt_next (by simpa [State.setTracked, State.setNextOcc] using he')
        · intro x t ht'
          by_cases hx : x = s.nextOcc
          · subst x
            simpa [State.setTracked, State.setNextOcc] using Nat.lt_succ_self s.nextOcc
          · have hx' : s.tracked x = some t := by
              simpa [State.setTracked, State.setNextOcc, hx] using ht'
            have := wf.occ_lt_next hx'
            simpa [State.setNextOcc] using Nat.lt_succ_of_lt this
        · intro a e' id' he' hmem
          have he0 : s.endpoints a = some e' := by
            simpa [State.setTracked, State.setNextOcc] using he'
          rcases wf.pending_tracked he0 hmem with ⟨t', ht', htarget', hstatus'⟩
          have hx : id' ≠ s.nextOcc := by
            intro hEq
            subst id'
            rw [ht] at ht'
            cases ht'
          refine ⟨t', ?_, htarget', hstatus'⟩
          simpa [State.setTracked, State.setNextOcc, hx] using ht'
        · intro a e' id' he' hin
          have he0 : s.endpoints a = some e' := by
            simpa [State.setTracked, State.setNextOcc] using he'
          rcases wf.inFlight_tracked he0 hin with ⟨t', ht', htarget', hstatus', htype'⟩
          have hx : id' ≠ s.nextOcc := by
            intro hEq
            subst id'
            rw [ht] at ht'
            cases ht'
          refine ⟨t', ?_, htarget', hstatus', htype'⟩
          simpa [State.setTracked, State.setNextOcc, hx] using ht'
        · intro a e' he'
          exact wf.pending_nodup (by simpa [State.setTracked, State.setNextOcc] using he')
        · intro a e' id' he' hin hmem
          exact wf.inFlight_not_pending (by simpa [State.setTracked, State.setNextOcc] using he') hin hmem
  case drop id =>
    cases ht : s.tracked id with
    | none => simp [step?, ht] at hs
    | some t =>
      simp only [step?, ht] at hs
      by_cases hadm : t.status = .admitted
      · rw [if_pos_compat (by simp [hadm])] at hs
        simp [hadm] at hs
        subst s'
        refine setStatus_wf wf ?_ ?_
        · intro a e he hmem
          exact admitted_not_mem_pending wf ht hadm he hmem
        · intro a e he hin
          exact not_inFlight_of_admitted wf he ht hadm hin
      · by_cases hdel : t.status = .delivered
        · rw [if_pos_compat (by simp [hdel])] at hs
          cases he : s.endpoints t.target with
          | none =>
            simp only [he] at hs
            simp [hdel] at hs
            subst s'
            refine setStatus_wf wf ?_ ?_
            · intro a e he' hmem
              by_cases ha : a = t.target
              · subst a
                rw [he] at he'
                cases he'
              · exact not_mem_pending_of_target wf ht rfl he' ha hmem
            · intro a e he' hin
              by_cases ha : a = t.target
              · subst a
                rw [he] at he'
                cases he'
              · exact not_inFlight_of_target wf ht rfl he' ha hin
          | some e =>
            simp only [he] at hs
            simp [hdel] at hs
            subst s'
            exact update_endpoint_remove_pending_setStatus_wf wf he (wf.addr_lt_next he)
              (by simp [Endpoint.removePending]) (by simp [Endpoint.removePending])
              ht rfl hdel
        · rw [if_neg_compat (by simp [hadm, hdel])] at hs
          cases hs

end ActorCore
