import Discipline
import WF

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

def LiveTargets (s : State) : Prop :=
  ∀ {id t}, s.tracked id = some t → t.status.terminal = false →
    ∃ e, s.endpoints t.target = some e

theorem emptyState_liveTargets : LiveTargets emptyState := by
  intro id t ht _
  simp [emptyState] at ht

theorem emptyState_wf : WellFormed emptyState := by
  constructor <;> simp [emptyState]

theorem ne_dropped_of_terminal_false {st : OccStatus} (h : st.terminal = false) :
    st ≠ .dropped := by
  intro hd
  rw [hd] at h
  simp [OccStatus.terminal] at h

theorem endpoint_updateEndpoint {s : State} {a : Addr} (e : Endpoint)
    {x : Addr} {e0 : Endpoint} (h : s.endpoints x = some e0) :
    ∃ e', (s.updateEndpoint a e).endpoints x = some e' := by
  by_cases hx : x = a
  · subst x
    exact ⟨e, by simp [State.updateEndpoint]⟩
  · exact ⟨e0, by simp [State.updateEndpoint, hx, h]⟩

theorem endpoint_addEndpoint {s : State} {a : Addr} (e : Endpoint)
    {x : Addr} {e0 : Endpoint} (h : s.endpoints x = some e0) :
    ∃ e', (s.addEndpoint a e).endpoints x = some e' := by
  simpa [State.addEndpoint] using endpoint_updateEndpoint (s := s) (a := a) e h

theorem endpoint_retireTargeting {s : State} {a x : Addr} {e0 : Endpoint}
    (h : s.endpoints x = some e0) :
    ∃ e', (s.retireTargeting a).endpoints x = some e' := by
  rw [retireTargeting_endpoints]
  by_cases hx : x = a
  · subst x
    exact ⟨e0.withPending [], by rw [clearPending_endpoints_self]; simp [h]⟩
  · exact ⟨e0, by rw [clearPending_endpoints_other _ _ _ hx]; exact h⟩

theorem endpoint_removeEndpoint_other {s : State} {a x : Addr} {e0 : Endpoint}
    (h : s.endpoints x = some e0) (hne : x ≠ a) :
    ∃ e', (s.removeEndpoint a).endpoints x = some e' :=
  ⟨e0, by rw [removeEndpoint_other _ _ _ hne]; exact h⟩

theorem step_liveTargets {s s' : State} {e : Event}
    (hs : step? s e = some s') (wf : WellFormed s) (disc : InFlightDiscipline s)
    (live : LiveTargets s) : LiveTargets s' := by
  intro id t ht hnt
  cases e with
  | spawn addr accepts =>
      simp only [step?] at hs
      split at hs
      · rename_i hAddr
        split at hs
        · rename_i hNone
          have hEq := Option.some.inj hs
          subst s'
          let s'' := (s.addEndpoint addr (.actor accepts .fresh 0 [] none false)).setNextAddr
            (s.nextAddr + 1)
          have ht0 : s.tracked id = some t := by
            simpa [s'', setNextAddr_tracked, addEndpoint_tracked] using ht
          rcases live ht0 hnt with ⟨ep, hep⟩
          have h := endpoint_addEndpoint (s := s) (a := addr)
            (.actor accepts .fresh 0 [] none false) hep
          simpa [s'', State.setNextAddr] using h
        · cases hs
      · cases hs
  | newInbox addr accepts =>
      simp only [step?] at hs
      split at hs
      · rename_i hAddr
        split at hs
        · rename_i hNone
          have hEq := Option.some.inj hs
          subst s'
          let s'' := (s.addEndpoint addr (.inbox accepts .open [])).setNextAddr
            (s.nextAddr + 1)
          have ht0 : s.tracked id = some t := by
            simpa [s'', setNextAddr_tracked, addEndpoint_tracked] using ht
          rcases live ht0 hnt with ⟨ep, hep⟩
          have h := endpoint_addEndpoint (s := s) (a := addr)
            (.inbox accepts .open []) hep
          simpa [s'', State.setNextAddr] using h
        · cases hs
      · cases hs
  | admit id0 target msg =>
      simp only [step?] at hs
      split at hs
      · rename_i hnext
        cases he : s.endpoints target with
        | none => simp [he] at hs
        | some e =>
          simp only [he] at hs
          cases htold : s.tracked id0 with
          | some u => simp [htold] at hs
          | none =>
            simp only [htold] at hs
            have hEq := Option.some.inj hs
            subst s'
            let s'' := (s.setTracked id0
              { occ := { id := id0, msg := msg }, target := target, status := .admitted,
                typeOk := msg.tag == e.accepts }).setNextOcc (s.nextOcc + 1)
            by_cases hid : id = id0
            · subst id
              have htnew : s''.tracked id0 = some
                  { occ := { id := id0, msg := msg }, target := target, status := .admitted,
                    typeOk := msg.tag == e.accepts } := by
                simp [s'', setNextOcc_tracked, State.setTracked_tracked_self]
              rw [htnew] at ht
              injection ht with hEqT
              rw [← hEqT]
              refine ⟨e, ?_⟩
              simpa [s'', setNextOcc_endpoints, setTracked_endpoints] using he
            · have hts : s.tracked id = some t := by
                have hother : (s.setTracked id0
                    { occ := { id := id0, msg := msg }, target := target, status := .admitted,
                      typeOk := msg.tag == e.accepts }).tracked id = s.tracked id :=
                  setTracked_other (s := s) (x := id0) (id := id) (Ne.symm hid)
                simpa [s'', setNextOcc_tracked, hother] using ht
              rcases live hts hnt with ⟨ep, hep⟩
              refine ⟨ep, ?_⟩
              simpa [s'', setNextOcc_endpoints, setTracked_endpoints] using hep
      · cases hs
  | drop id0 =>
      cases ht0 : s.tracked id0 with
      | none => simp [step?, ht0] at hs
      | some t0 =>
        simp only [step?, ht0] at hs
        split at hs
        · rename_i hcond
          have hEq := Option.some.inj hs
          subst s'
          by_cases hdel : t0.status = .delivered
          · simp only [hdel] at hcond
            simp only [if_pos hdel]
            rw [if_pos hdel] at ht
            cases he : s.endpoints t0.target with
            | none =>
              simp only [he] at ht
              by_cases hid : id = id0
              · subst id
                have hnt0 : t0.status.terminal = false := by rw [hdel]; rfl
                have hself := State.setStatus_tracked_self_nonterminal s id0 .dropped t0 ht0 hnt0
                rw [hself] at ht
                injection ht with hEqT
                subst t
                simp [OccStatus.terminal] at hnt
              · have hts : s.tracked id = some t := by
                  have h1 : (s.setStatus id0 .dropped).tracked id = s.tracked id :=
                    setStatus_other (s := s) (x := id0) (id := id) (Ne.symm hid) (st := .dropped)
                  simpa [h1] using ht
                rcases live hts hnt with ⟨ep, hep⟩
                refine ⟨ep, ?_⟩
                simpa [setStatus_endpoints] using hep
            | some ep =>
              simp only [he] at ht
              by_cases hid : id = id0
              · subst id
                have hnt0 : t0.status.terminal = false := by rw [hdel]; rfl
                have ht1 : (s.updateEndpoint t0.target (ep.removePending id0)).tracked id0 = some t0 := by
                  simpa [updateEndpoint_tracked] using ht0
                have hself := State.setStatus_tracked_self_nonterminal
                  (s.updateEndpoint t0.target (ep.removePending id0)) id0 .dropped t0 ht1 hnt0
                rw [hself] at ht
                injection ht with hEqT
                subst t
                simp [OccStatus.terminal] at hnt
              · have hts1 : (s.updateEndpoint t0.target (ep.removePending id0)).tracked id = some t := by
                  have h1 : ((s.updateEndpoint t0.target (ep.removePending id0)).setStatus id0 .dropped).tracked id
                      = (s.updateEndpoint t0.target (ep.removePending id0)).tracked id :=
                    setStatus_other (s := s.updateEndpoint t0.target (ep.removePending id0))
                      (x := id0) (id := id) (Ne.symm hid) (st := .dropped)
                  simpa [h1] using ht
                have hts : s.tracked id = some t := by
                  simpa [updateEndpoint_tracked] using hts1
                rcases live hts hnt with ⟨ep0, hep0⟩
                rcases endpoint_updateEndpoint (s := s) (a := t0.target)
                  (ep.removePending id0) hep0 with ⟨ep1, hep1⟩
                exact ⟨ep1, by simpa [setStatus_endpoints] using hep1⟩
          · have hadm : t0.status = .admitted := by
              simp only [Bool.or_eq_true, decide_eq_true_eq] at hcond
              rcases hcond with h | h
              · exact h
              · exact absurd h hdel
            simp only [if_neg hdel]
            rw [if_neg hdel] at ht
            by_cases hid : id = id0
            · subst id
              have hnt0 : t0.status.terminal = false := by rw [hadm]; rfl
              have hself := State.setStatus_tracked_self_nonterminal s id0 .dropped t0 ht0 hnt0
              rw [hself] at ht
              injection ht with hEqT
              subst t
              simp [OccStatus.terminal] at hnt
            · have hts : s.tracked id = some t := by
                have h1 : (s.setStatus id0 .dropped).tracked id = s.tracked id :=
                  setStatus_other (s := s) (x := id0) (id := id) (Ne.symm hid) (st := .dropped)
                simpa [h1] using ht
              rcases live hts hnt with ⟨ep, hep⟩
              refine ⟨ep, ?_⟩
              simpa [setStatus_endpoints] using hep
        · cases hs
  | deliver id0 =>
      cases ht0 : s.tracked id0 with
      | none => simp [step?, ht0] at hs
      | some t0 =>
        simp only [step?, ht0] at hs
        split at hs
        · rename_i hadm
          cases he : s.endpoints t0.target with
          | none => simp [he] at hs
          | some ep =>
            simp only [he] at hs
            split at hs
            · rename_i hacc
              have hEq := Option.some.inj hs
              subst s'
              by_cases hid : id = id0
              · subst id
                have hnt0 : t0.status.terminal = false := by rw [hadm]; rfl
                have hself := State.setStatus_tracked_self_nonterminal s id0 .delivered t0 ht0 hnt0
                have ht_eq : t = { t0 with status := .delivered } := by
                  have h1 := ht
                  simp only [updateEndpoint_tracked, hself] at h1
                  exact (Option.some.inj h1).symm
                rw [ht_eq]
                refine ⟨ep.addPending id0, ?_⟩
                simp [State.updateEndpoint]
              · have hts : s.tracked id = some t := by
                  have h1 : (s.setStatus id0 .delivered).tracked id = s.tracked id :=
                    setStatus_other (s := s) (x := id0) (id := id) (Ne.symm hid) (st := .delivered)
                  simpa [updateEndpoint_tracked, h1] using ht
                rcases live hts hnt with ⟨ep0, hep0⟩
                rcases endpoint_updateEndpoint (s := s) (a := t0.target)
                  (ep.addPending id0) hep0 with ⟨ep1, hep1⟩
                refine ⟨ep1, ?_⟩
                simpa [State.updateEndpoint, setStatus_endpoints] using hep1
            · cases hs
        · cases hs
  | start addr =>
      simp only [step?] at hs
      cases he : s.endpoints addr with
      | none => simp [he] at hs
      | some ep =>
        cases ep with
        | inbox _ _ _ => simp [he] at hs
        | actor accepts status localState pending inFlight started =>
          simp only [he] at hs
          split at hs
          · rename_i hcond
            have hEq := Option.some.inj hs
            subst s'
            let s'' := s.updateEndpoint addr
              (.actor accepts .running localState pending inFlight true)
            have ht0 : s.tracked id = some t := by
              simpa [s'', updateEndpoint_tracked] using ht
            rcases live ht0 hnt with ⟨ep0, hep0⟩
            rcases endpoint_updateEndpoint (s := s) (a := addr)
              (.actor accepts .running localState pending inFlight true) hep0 with ⟨ep1, hep1⟩
            exact ⟨ep1, by simpa [s''] using hep1⟩
          · cases hs
  | begin addr id0 =>
      cases he : s.endpoints addr with
      | none => simp [step?, he] at hs
      | some ep =>
        cases ep with
        | inbox _ _ _ => simp [step?, he] at hs
        | actor accepts status localState pending inFlight started =>
          simp only [step?, he] at hs
          split at hs
          · rename_i hcond
            cases ht0 : s.tracked id0 with
            | none => simp [ht0] at hs
            | some t0 =>
              simp only [ht0] at hs
              split at hs
              · rename_i hcond2
                have hEq := Option.some.inj hs
                subst s'
                have hcond2' := hcond2
                simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond2'
                rcases hcond2' with ⟨⟨htarget, hstatus0⟩, htype⟩
                by_cases hid : id = id0
                · subst id
                  have htnew : ((s.setStatus id0 .selecting).updateEndpoint addr
                      (Endpoint.actor accepts status localState
                        (pending.filter (fun x => x != id0)) (some id0) started)).tracked
                      id0 = some { t0 with status := .selecting } := by
                    rw [updateEndpoint_tracked]
                    exact State.setStatus_tracked_self_nonterminal s id0 .selecting t0 ht0
                      (by rw [hstatus0]; rfl)
                  rw [htnew] at ht
                  injection ht with hEqT
                  subst t
                  have hbase : (s.setStatus id0 .selecting).endpoints addr = some (Endpoint.actor accepts status localState pending inFlight started) := by
                    simpa [setStatus_endpoints] using he
                  rcases endpoint_updateEndpoint (s := s.setStatus id0 .selecting) (a := addr)
                    (Endpoint.actor accepts status localState
                      (pending.filter (fun x => x != id0)) (some id0) started) hbase with ⟨ep1, hep1⟩
                  exact ⟨ep1, by simpa [htarget] using hep1⟩
                · have htold : s.tracked id = some t := by
                    rw [updateEndpoint_tracked] at ht
                    rw [setStatus_other (s := s) (x := id0) (id := id)
                      (st := .selecting) (Ne.symm hid)] at ht
                    exact ht
                  rcases live htold hnt with ⟨ep0, hep0⟩
                  have hbase : (s.setStatus id0 .selecting).endpoints t.target = some ep0 := by
                    simpa [setStatus_endpoints] using hep0
                  rcases endpoint_updateEndpoint (s := s.setStatus id0 .selecting) (a := addr)
                    (Endpoint.actor accepts status localState
                      (pending.filter (fun x => x != id0)) (some id0) started) hbase with ⟨ep1, hep1⟩
                  exact ⟨ep1, hep1⟩
              · cases hs
          · cases hs
  | endOk addr id0 localState effects =>
      cases he : s.endpoints addr with
      | none => simp [step?, he] at hs
      | some ep =>
        cases ep with
        | inbox _ _ _ => simp [step?, he] at hs
        | actor accepts status localState' pending inFlight started =>
          cases inFlight with
          | none => simp [step?, he] at hs
          | some inflight =>
            cases ht0 : s.tracked id0 with
            | none => simp [step?, he, ht0] at hs
            | some t0 =>
              simp only [step?, he, ht0] at hs
              by_cases hid : inflight = id0
              · rw [if_pos hid] at hs
                by_cases hcond : (decide (t0.status = .selecting) && t0.typeOk) = true
                · rw [if_pos hcond] at hs
                  have hEq := Option.some.inj hs
                  subst s'
                  have hcond' := hcond
                  simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
                  rcases hcond' with ⟨hsel0, htype⟩
                  by_cases hi : id = id0
                  · subst id
                    have htupd : (s.updateEndpoint addr
                        (Endpoint.actor accepts status localState pending none started)).tracked
                          id0 = some t0 := by
                      rw [updateEndpoint_tracked]
                      exact ht0
                    have htnew : ((s.updateEndpoint addr
                        (Endpoint.actor accepts status localState pending none started)).setStatus
                          id0 .consumed).tracked id0 = some { t0 with status := .consumed } :=
                      State.setStatus_tracked_self_nonterminal _ id0 .consumed t0 htupd
                        (by rw [hsel0]; rfl)
                    rw [htnew] at ht
                    injection ht with hEqT
                    subst t
                    simp [OccStatus.terminal] at hnt
                  · have htold : s.tracked id = some t := by
                      have h1 : ((s.updateEndpoint addr
                          (Endpoint.actor accepts status localState pending none started)).setStatus
                            id0 .consumed).tracked id
                          = (s.updateEndpoint addr
                            (Endpoint.actor accepts status localState pending none started)).tracked id :=
                        setStatus_other (s := s.updateEndpoint addr
                          (Endpoint.actor accepts status localState pending none started))
                          (x := id0) (id := id) (Ne.symm hi) (st := .consumed)
                      rw [h1] at ht
                      rwa [updateEndpoint_tracked] at ht
                    rcases live htold hnt with ⟨ep0, hep0⟩
                    rcases endpoint_updateEndpoint (s := s) (a := addr)
                      (Endpoint.actor accepts status localState pending none started) hep0 with ⟨ep1, hep1⟩
                    exact ⟨ep1, by simpa [setStatus_endpoints] using hep1⟩
                · rw [if_neg hcond] at hs
                  cases hs
              · rw [if_neg hid] at hs
                cases hs
  | endPanic addr id0 =>
      cases he : s.endpoints addr with
      | none => simp [step?, he] at hs
      | some ep =>
        cases ep with
        | inbox _ _ _ => simp [step?, he] at hs
        | actor accepts status localState pending inFlight started =>
          cases inFlight with
          | none => simp [step?, he] at hs
          | some inflight =>
            cases ht0 : s.tracked id0 with
            | none => simp [step?, he, ht0] at hs
            | some t0 =>
              simp only [step?, he, ht0] at hs
              by_cases hid : inflight = id0
              · rw [if_pos hid] at hs
                by_cases hcond : (decide (t0.status = .selecting) && t0.typeOk) = true
                · rw [if_pos hcond] at hs
                  have hEq := Option.some.inj hs
                  subst s'
                  have hcond' := hcond
                  simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
                  rcases hcond' with ⟨hsel0, htype⟩
                  by_cases hi : id = id0
                  · subst id
                    have hs1 : (s.retireTargeting addr).tracked id0 = some t0 :=
                      retireTargeting_selecting ht0 hsel0
                    have hs2 : ((s.retireTargeting addr).updateEndpoint addr
                        (Endpoint.actor accepts .poisoned localState [] none started)).tracked
                          id0 = some t0 := by
                      rw [updateEndpoint_tracked]
                      exact hs1
                    have htnew : (((s.retireTargeting addr).updateEndpoint addr
                        (Endpoint.actor accepts .poisoned localState [] none started)).setStatus
                          id0 .panicConsumed).tracked id0 =
                        some { t0 with status := .panicConsumed } :=
                      State.setStatus_tracked_self_nonterminal _ id0 .panicConsumed t0 hs2
                        (by rw [hsel0]; rfl)
                    rw [htnew] at ht
                    injection ht with hEqT
                    subst t
                    simp [OccStatus.terminal] at hnt
                  · have hs2 : ((s.retireTargeting addr).updateEndpoint addr
                        (Endpoint.actor accepts .poisoned localState [] none started)).tracked
                          id = some t := by
                      have h1 : (((s.retireTargeting addr).updateEndpoint addr
                          (Endpoint.actor accepts .poisoned localState [] none started)).setStatus
                            id0 .panicConsumed).tracked id
                          = ((s.retireTargeting addr).updateEndpoint addr
                            (Endpoint.actor accepts .poisoned localState [] none started)).tracked id :=
                        setStatus_other (s := (s.retireTargeting addr).updateEndpoint addr
                          (Endpoint.actor accepts .poisoned localState [] none started))
                          (x := id0) (id := id) (Ne.symm hi) (st := .panicConsumed)
                      simpa [h1] using ht
                    have hs1 : (s.retireTargeting addr).tracked id = some t := by
                      simpa [updateEndpoint_tracked] using hs2
                    have htold : s.tracked id = some t :=
                      retireTargeting_tracked_of_status_ne hs1 (ne_dropped_of_terminal_false hnt)
                    rcases live htold hnt with ⟨ep0, hep0⟩
                    rcases endpoint_retireTargeting (s := s) (a := addr) hep0 with ⟨ep1, hep1⟩
                    rcases endpoint_updateEndpoint (s := s.retireTargeting addr) (a := addr)
                      (Endpoint.actor accepts .poisoned localState [] none started) hep1 with ⟨ep2, hep2⟩
                    exact ⟨ep2, by simpa using hep2⟩
                · rw [if_neg hcond] at hs
                  cases hs
              · rw [if_neg hid] at hs
                cases hs
  | mismatch id0 =>
      cases ht0 : s.tracked id0 with
      | none => simp [step?, ht0] at hs
      | some t0 =>
        simp only [step?, ht0] at hs
        split at hs
        · rename_i hcond
          have hEq := Option.some.inj hs
          subst s'
          have hdel : t0.status = .delivered := by
            have hcond' := hcond
            simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
            exact hcond'.1
          cases he : s.endpoints t0.target with
          | none =>
            simp only [he] at ht
            by_cases hid : id = id0
            · subst id
              have hnt0 : t0.status.terminal = false := by rw [hdel]; rfl
              have hself := State.setStatus_tracked_self_nonterminal s id0 .mismatch t0 ht0 hnt0
              rw [hself] at ht
              injection ht with hEqT
              subst t
              simp [OccStatus.terminal] at hnt
            · have hts : s.tracked id = some t := by
                have h1 : (s.setStatus id0 .mismatch).tracked id = s.tracked id :=
                  setStatus_other (s := s) (x := id0) (id := id) (Ne.symm hid) (st := .mismatch)
                simpa [h1] using ht
              rcases live hts hnt with ⟨ep, hep⟩
              refine ⟨ep, ?_⟩
              simpa [setStatus_endpoints] using hep
          | some ep =>
            simp only [he] at ht
            by_cases hid : id = id0
            · subst id
              have hnt0 : t0.status.terminal = false := by rw [hdel]; rfl
              have htupd : (s.updateEndpoint t0.target (ep.removePending id0)).tracked id0 = some t0 := by
                simpa [updateEndpoint_tracked] using ht0
              have hself := State.setStatus_tracked_self_nonterminal
                (s.updateEndpoint t0.target (ep.removePending id0)) id0 .mismatch t0 htupd hnt0
              rw [hself] at ht
              injection ht with hEqT
              subst t
              simp [OccStatus.terminal] at hnt
            · have hts1 : (s.updateEndpoint t0.target (ep.removePending id0)).tracked id = some t := by
                have h1 : ((s.updateEndpoint t0.target (ep.removePending id0)).setStatus id0 .mismatch).tracked id
                    = (s.updateEndpoint t0.target (ep.removePending id0)).tracked id :=
                  setStatus_other (s := s.updateEndpoint t0.target (ep.removePending id0))
                    (x := id0) (id := id) (Ne.symm hid) (st := .mismatch)
                simpa [h1] using ht
              have hts : s.tracked id = some t := by
                simpa [updateEndpoint_tracked] using hts1
              rcases live hts hnt with ⟨ep0, hep0⟩
              rcases endpoint_updateEndpoint (s := s) (a := t0.target)
                (ep.removePending id0) hep0 with ⟨ep1, hep1⟩
              exact ⟨ep1, by simpa [setStatus_endpoints] using hep1⟩
        · cases hs
  | recv inbox id0 =>
      cases he : s.endpoints inbox with
      | none => simp [step?, he] at hs
      | some ep =>
        cases ep with
        | actor _ _ _ => simp [step?, he] at hs
        | inbox accepts status pending =>
          simp only [step?, he] at hs
          split at hs
          · rename_i hcond
            cases ht0 : s.tracked id0 with
            | none => simp [ht0] at hs
            | some t0 =>
              simp only [ht0] at hs
              split at hs
              · rename_i hcond2
                have hEq := Option.some.inj hs
                subst s'
                have hcond2' := hcond2
                simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond2'
                rcases hcond2' with ⟨⟨htarget, hstatus0⟩, htype⟩
                by_cases hid : id = id0
                · subst id
                  have hnt0 : t0.status.terminal = false := by rw [hstatus0]; rfl
                  have htupd : (s.updateEndpoint inbox
                      (Endpoint.inbox accepts status (pending.filter (fun x => x != id0)))).tracked
                        id0 = some t0 := by
                    rw [updateEndpoint_tracked]
                    exact ht0
                  have htnew : ((s.updateEndpoint inbox
                      (Endpoint.inbox accepts status (pending.filter (fun x => x != id0)))).setStatus
                        id0 .consumed).tracked id0 = some { t0 with status := .consumed } :=
                    State.setStatus_tracked_self_nonterminal _ id0 .consumed t0 htupd hnt0
                  rw [htnew] at ht
                  injection ht with hEqT
                  subst t
                  simp [OccStatus.terminal] at hnt
                · have htold : s.tracked id = some t := by
                    have h1 : ((s.updateEndpoint inbox
                        (Endpoint.inbox accepts status (pending.filter (fun x => x != id0)))).setStatus
                          id0 .consumed).tracked id
                        = (s.updateEndpoint inbox
                          (Endpoint.inbox accepts status (pending.filter (fun x => x != id0)))).tracked id :=
                      setStatus_other (s := s.updateEndpoint inbox
                        (Endpoint.inbox accepts status (pending.filter (fun x => x != id0))))
                        (x := id0) (id := id) (Ne.symm hid) (st := .consumed)
                    rw [h1] at ht
                    rwa [updateEndpoint_tracked] at ht
                  rcases live htold hnt with ⟨ep0, hep0⟩
                  rcases endpoint_updateEndpoint (s := s) (a := inbox)
                    (Endpoint.inbox accepts status (pending.filter (fun x => x != id0))) hep0 with ⟨ep1, hep1⟩
                  exact ⟨ep1, by simpa [setStatus_endpoints] using hep1⟩
              · cases hs
          · cases hs
  | closeInbox inbox =>
      cases he : s.endpoints inbox with
      | none => simp [step?, he] at hs
      | some ep =>
        cases ep with
        | actor _ _ _ => simp [step?, he] at hs
        | inbox accepts status pending =>
          have hstep := hs
          simp only [step?, he] at hs
          split at hs
          · rename_i hcond
            have hEq := Option.some.inj hs
            subst s'
            have htR : (s.retireTargeting inbox).tracked id = some t := by
              simpa [removeEndpoint_tracked] using ht
            have hne : t.status ≠ .dropped := ne_dropped_of_terminal_false hnt
            have ht0 : s.tracked id = some t := retireTargeting_tracked_of_status_ne htR hne
            have hsel : ∀ {id t}, s.tracked id = some t → t.target = inbox →
                t.status = .selecting → False :=
              fun {id t} ht0 htgt hst => closeInbox_no_selecting hstep disc ht0 htgt hst
            have htarget_ne : t.target ≠ inbox := by
              intro htar
              have hterm := closeInbox_retires hstep wf hsel ht htar
              rw [hterm] at hnt
              cases hnt
            rcases live ht0 hnt with ⟨ep0, hep0⟩
            rcases endpoint_retireTargeting (s := s) (a := inbox) hep0 with ⟨ep1, hep1⟩
            rcases endpoint_removeEndpoint_other (s := s.retireTargeting inbox) (a := inbox)
              (x := t.target) hep1 htarget_ne with ⟨ep2, hep2⟩
            exact ⟨ep2, by simpa using hep2⟩
          · cases hs
  | stop addr =>
      cases he : s.endpoints addr with
      | none => simp [step?, he] at hs
      | some ep =>
        cases ep with
        | inbox _ _ _ => simp [step?, he] at hs
        | actor accepts status localState pending inFlight started =>
          simp only [step?, he] at hs
          split at hs
          · rename_i hcond
            have hEq := Option.some.inj hs
            subst s'
            have htR : (s.retireTargeting addr).tracked id = some t := by
              simpa [updateEndpoint_tracked] using ht
            have hne : t.status ≠ .dropped := ne_dropped_of_terminal_false hnt
            have ht0 : s.tracked id = some t := retireTargeting_tracked_of_status_ne htR hne
            rcases live ht0 hnt with ⟨ep0, hep0⟩
            rcases endpoint_retireTargeting (s := s) (a := addr) hep0 with ⟨ep1, hep1⟩
            rcases endpoint_updateEndpoint (s := s.retireTargeting addr) (a := addr)
              (Endpoint.actor accepts .stopping localState [] none started) hep1 with ⟨ep2, hep2⟩
            exact ⟨ep2, by simpa using hep2⟩
          · cases hs
  | cleanup addr =>
      cases he : s.endpoints addr with
      | none => simp [step?, he] at hs
      | some ep =>
        cases ep with
        | inbox _ _ _ => simp [step?, he] at hs
        | actor _accepts _status _localState _pending _inFlight _started =>
          have hstep := hs
          simp only [step?, he] at hs
          split at hs
          · rename_i hcond
            have hEq := Option.some.inj hs
            subst s'
            have htR : (s.retireTargeting addr).tracked id = some t := by
              simpa [removeEndpoint_tracked] using ht
            have hne : t.status ≠ .dropped := ne_dropped_of_terminal_false hnt
            have ht0 : s.tracked id = some t := retireTargeting_tracked_of_status_ne htR hne
            have hsel : ∀ {id t}, s.tracked id = some t → t.target = addr →
                t.status = .selecting → False :=
              fun {id t} ht0 htgt hst => cleanup_no_selecting hstep disc ht0 htgt hst
            have htarget_ne : t.target ≠ addr := by
              intro htar
              have hterm := cleanup_retires hstep wf hsel ht htar
              rw [hterm] at hnt
              cases hnt
            rcases live ht0 hnt with ⟨ep0, hep0⟩
            rcases endpoint_retireTargeting (s := s) (a := addr) hep0 with ⟨ep1, hep1⟩
            rcases endpoint_removeEndpoint_other (s := s.retireTargeting addr) (a := addr)
              (x := t.target) hep1 htarget_ne with ⟨ep2, hep2⟩
            exact ⟨ep2, by simpa using hep2⟩
          · cases hs
  | suspend addr =>
      simp only [step?] at hs
      cases he : s.endpoints addr with
      | none => simp [he] at hs
      | some ep =>
        cases ep with
        | inbox _ _ _ => simp [he] at hs
        | actor accepts status localState pending inFlight started =>
          simp only [he] at hs
          split at hs
          · rename_i hcond
            have hEq := Option.some.inj hs
            subst s'
            let s'' := s.updateEndpoint addr
              (.actor accepts .suspended localState pending inFlight started)
            have ht0 : s.tracked id = some t := by
              simpa [s'', updateEndpoint_tracked] using ht
            rcases live ht0 hnt with ⟨ep0, hep0⟩
            rcases endpoint_updateEndpoint (s := s) (a := addr)
              (.actor accepts .suspended localState pending inFlight started) hep0 with ⟨ep1, hep1⟩
            exact ⟨ep1, by simpa [s''] using hep1⟩
          · cases hs
  | resume addr =>
      simp only [step?] at hs
      cases he : s.endpoints addr with
      | none => simp [he] at hs
      | some ep =>
        cases ep with
        | inbox _ _ _ => simp [he] at hs
        | actor accepts status localState pending inFlight started =>
          simp only [he] at hs
          split at hs
          · rename_i hcond
            have hEq := Option.some.inj hs
            subst s'
            let s'' := s.updateEndpoint addr
              (.actor accepts .running localState pending inFlight started)
            have ht0 : s.tracked id = some t := by
              simpa [s'', updateEndpoint_tracked] using ht
            rcases live ht0 hnt with ⟨ep0, hep0⟩
            rcases endpoint_updateEndpoint (s := s) (a := addr)
              (.actor accepts .running localState pending inFlight started) hep0 with ⟨ep1, hep1⟩
            exact ⟨ep1, by simpa [s''] using hep1⟩
          · cases hs

theorem trace_wf {s s' : State} {events : List Event} (tr : Trace s events s') :
    WellFormed s → WellFormed s' := by
  induction tr with
  | nil => intro h; exact h
  | cons _ step ih => intro h; exact step_wf step (ih h)

theorem Trace.liveTargets {s s' : State} {events : List Event}
    (tr : Trace s events s') (wf : WellFormed s) (disc : InFlightDiscipline s) :
    LiveTargets s → LiveTargets s' := by
  induction tr with
  | nil => intro h; exact h
  | cons tr step ih =>
      intro h
      have hm_wf : WellFormed _ := trace_wf tr wf
      have hm_disc : InFlightDiscipline _ := Trace.discipline tr disc
      intro id t ht hnt
      exact step_liveTargets step hm_wf hm_disc (ih h) ht hnt

/-- Every trace from the empty state preserves the live-target invariant. -/
theorem reachable_liveTargets {s : State} {events : List Event}
    (tr : Trace emptyState events s) : LiveTargets s :=
  Trace.liveTargets tr emptyState_wf emptyState_discipline emptyState_liveTargets

end ActorCore
