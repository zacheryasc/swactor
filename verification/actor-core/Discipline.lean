import Occurrences
import Check

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

/-!
Reachable-state discipline for selecting occurrences.

`WellFormed` records the direction "an endpoint's in-flight id is a selecting
occurrence targeting it".  It does not record the converse.  A `selecting`
occurrence is installed by `begin` together with its endpoint's `inFlight`
field, and only `endOk`/`endPanic` clear that field; both also terminate the
handler.  This file proves the converse as a reachable-state invariant:

* every `selecting` occurrence is the in-flight handler of the endpoint it
  targets,
* therefore retirement never leaves a `selecting` orphan, and
* retirement terminality no longer needs a handler-discipline hypothesis.

The invariant is checked independently by the finite closures (see
`checkDiscipline` below).
-/

namespace ActorCore

/-- Every selecting occurrence is in flight at its target. -/
abbrev InFlightDiscipline (s : State) : Prop :=
  ∀ {id : OccId} {t : Tracked}, s.tracked id = some t → t.status = .selecting →
    ∃ e, s.endpoints t.target = some e ∧ Endpoint.inFlight e = some id

theorem emptyState_discipline : InFlightDiscipline emptyState := by
  intro id t ht _
  simp [emptyState] at ht

/-- Changing an occurrence to a non-selecting status preserves the discipline.
    The only transition that installs `selecting` is `begin`, which also sets
    the endpoint's in-flight field and is handled separately. -/
theorem setStatus_discipline_of_ne {s : State} {id : OccId} {st : OccStatus}
    (hst : st ≠ .selecting) (h : InFlightDiscipline s) :
    InFlightDiscipline (s.setStatus id st) := by
  intro x t ht hsel
  by_cases hx : x = id
  · subst x
    cases hpre : s.tracked id with
    | none =>
      have hnone : (s.setStatus id st).tracked id = none := by
        simp [State.setStatus, hpre]
      rw [hnone] at ht
      cases ht
    | some t0 =>
      by_cases hterm : t0.status.terminal = true
      · have hsame : (s.setStatus id st).tracked id = some t0 :=
          State.setStatus_tracked_self_terminal s id st t0 hpre hterm
        rw [hsame] at ht
        injection ht with hEq
        subst t
        have hcontra : t0.status.terminal = false := by
          rw [hsel]
          rfl
        rw [hterm] at hcontra
        cases hcontra
      · have hnt : t0.status.terminal = false := by simpa using hterm
        have hnew : (s.setStatus id st).tracked id = some { t0 with status := st } :=
          State.setStatus_tracked_self_nonterminal s id st t0 hpre hnt
        rw [hnew] at ht
        injection ht with hEq
        subst t
        exact absurd hsel hst
  · have ht0 : s.tracked x = some t := by
      rw [setStatus_other (s := s) (x := id) (id := x) (st := st) (Ne.symm hx)] at ht
      exact ht
    rcases h ht0 hsel with ⟨e, he, hin⟩
    exact ⟨e, by simpa [setStatus_endpoints] using he, hin⟩

theorem setStatusIfNonterminal_discipline_of_ne {s : State} {id : OccId} {st : OccStatus}
    (hst : st ≠ .selecting) (h : InFlightDiscipline s) :
    InFlightDiscipline (s.setStatusIfNonterminal id st) := by
  intro i tt ht hsel
  cases hpre : s.tracked id with
  | none =>
    have hsame : s.setStatusIfNonterminal id st = s := by
      simp [State.setStatusIfNonterminal, hpre]
    rw [hsame] at ht
    rcases h ht hsel with ⟨e, he, hin⟩
    exact ⟨e, by simpa [hsame] using he, hin⟩
  | some t0 =>
    by_cases hterm : t0.status.terminal = true
    · have hsame : s.setStatusIfNonterminal id st = s := by
        simp [State.setStatusIfNonterminal, hpre, hterm]
      rw [hsame] at ht
      rcases h ht hsel with ⟨e, he, hin⟩
      exact ⟨e, by simpa [hsame] using he, hin⟩
    · have hsame : s.setStatusIfNonterminal id st = s.setStatus id st := by
        simp [State.setStatusIfNonterminal, hpre, hterm]
      rw [hsame] at ht
      rcases (setStatus_discipline_of_ne hst h ht hsel) with ⟨e, he, hin⟩
      exact ⟨e, by simpa [hsame] using he, hin⟩

theorem dropIds_discipline {s : State} {ids : List OccId}
    (h : InFlightDiscipline s) : InFlightDiscipline (s.dropIds ids) := by
  induction ids generalizing s with
  | nil => exact h
  | cons x xs ih =>
    rw [dropIds_cons]
    apply ih
    exact setStatusIfNonterminal_discipline_of_ne (by simp) h

/-- Updating an endpoint preserves the discipline when the update keeps the
    endpoint's in-flight field. -/
theorem updateEndpoint_same_inFlight_discipline {s : State} {a : Addr} {e' : Endpoint}
    (h : InFlightDiscipline s)
    (hin : ∀ {e}, s.endpoints a = some e → Endpoint.inFlight e' = Endpoint.inFlight e) :
    InFlightDiscipline (s.updateEndpoint a e') := by
  intro id t ht hsel
  have ht0 : s.tracked id = some t := by
    rw [updateEndpoint_tracked] at ht
    exact ht
  rcases h ht0 hsel with ⟨e, he, hinflight⟩
  by_cases htar : t.target = a
  · have hea : s.endpoints a = some e := by simpa [htar] using he
    refine ⟨e', ?_, ?_⟩
    · rw [htar, updateEndpoint_self]
    · rw [hin hea]
      exact hinflight
  · refine ⟨e, ?_, hinflight⟩
    rw [updateEndpoint_other (s := s) (a := a) (x := t.target) (e := e') (htar)]
    exact he

theorem clearPending_discipline {s : State} {a : Addr}
    (h : InFlightDiscipline s) : InFlightDiscipline (s.clearPending a) := by
  unfold State.clearPending
  split
  · rename_i e he
    apply updateEndpoint_same_inFlight_discipline h
    intro e0 he0
    rw [he] at he0
    injection he0 with hEq
    subst e0
    exact Endpoint.withPending_inFlight e []
  · exact h

/-- Retirement leaves a selecting occurrence untouched: it is not in the
    admitted/delivered discard set. -/
theorem retireTargeting_selecting {s : State} {a : Addr} {id : OccId} {t : Tracked}
    (ht : s.tracked id = some t) (hsel : t.status = .selecting) :
    (s.retireTargeting a).tracked id = some t := by
  have hnot : id ∉ (s.clearPending a).discardableTargeting a := by
    intro hmem
    rcases mem_discardableTargeting.mp hmem with ⟨_, t0, ht0, _, hst0⟩
    have ht1 : s.tracked id = some t0 := by simpa using ht0
    rw [ht] at ht1
    injection ht1 with hEq
    subst t0
    rw [hsel] at hst0
    rcases hst0 with h | h <;> cases h
  unfold State.retireTargeting
  rw [dropIds_tracked_of_not_mem hnot]
  simpa using ht

/-- A selecting occurrence is not in flight twice; the in-flight field of its
    target is unique. -/
theorem selecting_inFlight_eq {s : State} {id id' : OccId} {t : Tracked} {e : Endpoint}
    (disc : InFlightDiscipline s) (ht : s.tracked id = some t)
    (hsel : t.status = .selecting) (he : s.endpoints t.target = some e)
    (hin : Endpoint.inFlight e = some id') : id = id' := by
  rcases disc ht hsel with ⟨e0, he0, hin0⟩
  rw [he] at he0
  injection he0 with hEq
  subst e0
  rw [hin0] at hin
  simpa using hin


theorem addEndpoint_discipline {s : State} {a : Addr} {e : Endpoint}
    (h : InFlightDiscipline s) (hNone : s.endpoints a = none) :
    InFlightDiscipline (s.addEndpoint a e) := by
  intro id t ht hsel
  have ht0 : s.tracked id = some t := by
    rw [addEndpoint_tracked] at ht
    exact ht
  rcases h ht0 hsel with ⟨e0, he0, hin⟩
  by_cases htar : t.target = a
  · rw [htar] at he0
    rw [hNone] at he0
    cases he0
  · refine ⟨e0, ?_, hin⟩
    rw [addEndpoint_other (s := s) (a := a) (x := t.target) (e := e) htar]
    exact he0

theorem setTracked_discipline_of_ne {s : State} {id : OccId} {t' : Tracked}
    (h : InFlightDiscipline s) (hst : t'.status ≠ .selecting) :
    InFlightDiscipline (s.setTracked id t') := by
  intro i tt ht hsel
  by_cases hi : i = id
  · subst i
    rw [State.setTracked_tracked_self] at ht
    injection ht with hEq
    subst tt
    exact absurd hsel hst
  · have ht0 : s.tracked i = some tt := by
      change (s.setTracked id t').tracked i = some tt at ht
      rw [setTracked_other (s := s) (x := id) (id := i) (t := t') (Ne.symm hi)] at ht
      exact ht
    rcases h ht0 hsel with ⟨e, he, hin⟩
    exact ⟨e, by simpa [State.setTracked] using he, hin⟩

theorem setNextAddr_discipline {s : State} {n : Nat}
    (h : InFlightDiscipline s) : InFlightDiscipline (s.setNextAddr n) := by
  intro id t ht hsel
  have ht0 : s.tracked id = some t := by simpa using ht
  rcases h ht0 hsel with ⟨e, he, hin⟩
  exact ⟨e, by simpa using he, hin⟩

theorem setNextOcc_discipline {s : State} {n : Nat}
    (h : InFlightDiscipline s) : InFlightDiscipline (s.setNextOcc n) := by
  intro id t ht hsel
  have ht0 : s.tracked id = some t := by simpa using ht
  rcases h ht0 hsel with ⟨e, he, hin⟩
  exact ⟨e, by simpa using he, hin⟩

theorem dropIds_tracked_of_status_ne {s : State} {ids : List OccId} {id : OccId} {t : Tracked}
    (ht : (s.dropIds ids).tracked id = some t) (hst : t.status ≠ .dropped) :
    s.tracked id = some t := by
  induction ids generalizing s with
  | nil => exact ht
  | cons x xs ih =>
    rw [dropIds_cons] at ht
    have ht1 := ih ht
    by_cases hx : x = id
    · subst x
      cases hpre : s.tracked id with
      | none => simp [State.setStatusIfNonterminal, hpre] at ht1
      | some t0 =>
        by_cases hterm : t0.status.terminal = true
        · have hsame := State.setStatusIfNonterminal_tracked_self_terminal s id .dropped t0 hpre hterm
          rw [hsame] at ht1
          injection ht1 with hEq
          subst t
          simpa using hpre
        · have hnt : t0.status.terminal = false := by simpa using hterm
          have hnew := State.setStatusIfNonterminal_tracked_self_nonterminal s id .dropped t0 hpre hnt
          rw [hnew] at ht1
          injection ht1 with hEq
          subst t
          exact absurd rfl hst
    · have hother := setStatusIfNonterminal_other (s := s) (x := x) (id := id)
        (st := .dropped) hx
      rw [hother] at ht1
      exact ht1

theorem retireTargeting_tracked_of_status_ne {s : State} {a : Addr} {id : OccId} {t : Tracked}
    (ht : (s.retireTargeting a).tracked id = some t) (hst : t.status ≠ .dropped) :
    s.tracked id = some t := by
  unfold State.retireTargeting at ht
  have ht1 := dropIds_tracked_of_status_ne ht hst
  rw [clearPending_tracked] at ht1
  exact ht1

theorem step_discipline {s s' : State} {e : Event}
    (hs : step? s e = some s') (disc : InFlightDiscipline s) :
    InFlightDiscipline s' := by
  intro id t ht hsel
  cases e with
  | spawn addr accepts =>
    simp only [step?] at hs
    split at hs
    · rename_i hAddr
      split at hs
      · rename_i hNone
        have hEq := Option.some.inj hs
        subst s'
        have h' : InFlightDiscipline
            ((s.addEndpoint addr (Endpoint.actor accepts .fresh 0 [] none false)).setNextAddr
              (s.nextAddr + 1)) :=
          setNextAddr_discipline (addEndpoint_discipline (s := s) (a := addr)
            (e := Endpoint.actor accepts .fresh 0 [] none false) disc hNone)
        exact h' (id := id) (t := t) ht hsel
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
        have h' : InFlightDiscipline
            ((s.addEndpoint addr (Endpoint.inbox accepts .open [])).setNextAddr
              (s.nextAddr + 1)) :=
          setNextAddr_discipline (addEndpoint_discipline (s := s) (a := addr)
            (e := Endpoint.inbox accepts .open []) disc hNone)
        exact h' (id := id) (t := t) ht hsel
      · cases hs
    · cases hs
  | admit occ0 target msg =>
    simp [step?] at hs
    rcases hs with ⟨hid, hs⟩
    subst occ0
    cases he : s.endpoints target with
    | none => simp [he] at hs
    | some ep =>
      simp only [he] at hs
      cases htracked : s.tracked s.nextOcc with
      | some _ => simp [htracked] at hs
      | none =>
        simp only [htracked] at hs
        have hEq := Option.some.inj hs
        subst s'
        have h' : InFlightDiscipline
            ((s.setTracked s.nextOcc
              { occ := { id := s.nextOcc, msg := msg }, target := target
                status := .admitted, typeOk := msg.tag == ep.accepts }).setNextOcc
              (s.nextOcc + 1)) :=
          setNextOcc_discipline (setTracked_discipline_of_ne (s := s) (id := s.nextOcc)
            (t' := { occ := { id := s.nextOcc, msg := msg }, target := target
                     status := .admitted, typeOk := msg.tag == ep.accepts }) disc (by simp))
        exact h' (id := id) (t := t) ht hsel
  | drop occ0 =>
    cases htracked : s.tracked occ0 with
    | none => simp [step?, htracked] at hs
    | some t0 =>
      simp only [step?, htracked] at hs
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
            have h' : InFlightDiscipline (s.setStatus occ0 .dropped) :=
              setStatus_discipline_of_ne (by simp) disc
            exact h' (id := id) (t := t) ht hsel
          | some ep =>
            simp only [he] at ht
            have h' : InFlightDiscipline
                ((s.updateEndpoint t0.target (ep.removePending occ0)).setStatus
                  occ0 .dropped) := by
              apply setStatus_discipline_of_ne (by simp)
              apply updateEndpoint_same_inFlight_discipline disc
              intro e0 he0
              rw [he] at he0
              injection he0 with hEq0
              subst e0
              exact Endpoint.removePending_inFlight ep occ0
            exact h' (id := id) (t := t) ht hsel
        · have hadm : t0.status = .admitted := by
            simp only [Bool.or_eq_true, decide_eq_true_eq] at hcond
            rcases hcond with h | h
            · exact h
            · exact absurd h hdel
          simp only [if_neg hdel]
          rw [if_neg hdel] at ht
          have h' : InFlightDiscipline (s.setStatus occ0 .dropped) :=
            setStatus_discipline_of_ne (by simp) disc
          exact h' (id := id) (t := t) ht hsel
      · cases hs
  | deliver occ0 =>
    cases htracked : s.tracked occ0 with
    | none => simp [step?, htracked] at hs
    | some t0 =>
      simp only [step?, htracked] at hs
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
            have h' : InFlightDiscipline
                ((s.setStatus occ0 .delivered).updateEndpoint t0.target (ep.addPending occ0)) := by
              apply updateEndpoint_same_inFlight_discipline
              · exact setStatus_discipline_of_ne (by simp) disc
              · intro e0 he0
                rw [setStatus_endpoints] at he0
                rw [he] at he0
                injection he0 with hEq0
                subst e0
                exact Endpoint.addPending_inFlight _ _
            exact h' (id := id) (t := t) ht hsel
          · cases hs
      · cases hs
  | start addr =>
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
          have h' : InFlightDiscipline
              (s.updateEndpoint addr
                (Endpoint.actor accepts .running localState pending inFlight true)) := by
            apply updateEndpoint_same_inFlight_discipline disc
            intro e0 he0
            rw [he] at he0
            injection he0 with hEq0
            subst e0
            rfl
          exact h' (id := id) (t := t) ht hsel
        · cases hs
  | suspend addr =>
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
          have h' : InFlightDiscipline
              (s.updateEndpoint addr
                (Endpoint.actor accepts .suspended localState pending inFlight started)) := by
            apply updateEndpoint_same_inFlight_discipline disc
            intro e0 he0
            rw [he] at he0
            injection he0 with hEq0
            subst e0
            rfl
          exact h' (id := id) (t := t) ht hsel
        · cases hs
  | resume addr =>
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
          have h' : InFlightDiscipline
              (s.updateEndpoint addr
                (Endpoint.actor accepts .running localState pending inFlight started)) := by
            apply updateEndpoint_same_inFlight_discipline disc
            intro e0 he0
            rw [he] at he0
            injection he0 with hEq0
            subst e0
            rfl
          exact h' (id := id) (t := t) ht hsel
        · cases hs
  | begin addr occ0 =>
    cases he : s.endpoints addr with
    | none => simp [step?, he] at hs
    | some ep =>
      cases ep with
      | inbox _ _ _ => simp [step?, he] at hs
      | actor accepts status localState pending inFlight started =>
        simp only [step?, he] at hs
        split at hs
        · rename_i hcond
          cases ht0 : s.tracked occ0 with
          | none => simp [ht0] at hs
          | some t0 =>
            simp only [ht0] at hs
            split at hs
            · rename_i hcond2
              have hEq := Option.some.inj hs
              subst s'
              have hcond' := hcond
              simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
              rcases hcond' with ⟨⟨⟨hstatus, hinflight⟩, hstarted⟩, hmem⟩
              have hcond2' := hcond2
              simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond2'
              rcases hcond2' with ⟨⟨htarget, hstatus0⟩, htype⟩
              by_cases hid : id = occ0
              · subst id
                have htnew : ((s.setStatus occ0 .selecting).updateEndpoint addr
                    (Endpoint.actor accepts status localState
                      (pending.filter (fun x => x != occ0)) (some occ0) started)).tracked
                    occ0 = some { t0 with status := .selecting } := by
                  rw [updateEndpoint_tracked]
                  exact State.setStatus_tracked_self_nonterminal s occ0 .selecting t0 ht0
                    (by rw [hstatus0]; rfl)
                rw [htnew] at ht
                injection ht with hEqT
                subst t
                refine ⟨Endpoint.actor accepts status localState
                  (pending.filter (fun x => x != occ0)) (some occ0) started, ?_, rfl⟩
                rw [htarget, updateEndpoint_self]
              · have htold : s.tracked id = some t := by
                  rw [updateEndpoint_tracked] at ht
                  rw [setStatus_other (s := s) (x := occ0) (id := id)
                    (st := .selecting) (Ne.symm hid)] at ht
                  exact ht
                rcases disc htold hsel with ⟨e0, he0, hin0⟩
                have hne : t.target ≠ addr := by
                  intro htar
                  have hea : s.endpoints addr = some e0 := by simpa [htar] using he0
                  rw [he] at hea
                  injection hea with hEqE
                  subst e0
                  rw [hinflight] at hin0
                  cases hin0
                refine ⟨e0, ?_, hin0⟩
                rw [updateEndpoint_other (s := s.setStatus occ0 .selecting) (a := addr)
                  (x := t.target) (e := Endpoint.actor accepts status localState
                    (pending.filter (fun x => x != occ0)) (some occ0) started) hne]
                rw [setStatus_endpoints]
                exact he0
            · cases hs
        · cases hs
  | endOk addr occ0 localState effects =>
    cases he : s.endpoints addr with
    | none => simp [step?, he] at hs
    | some ep =>
      cases ep with
      | inbox _ _ _ => simp [step?, he] at hs
      | actor accepts status localState' pending inFlight started =>
        cases inFlight with
        | none => simp [step?, he] at hs
        | some inflight =>
          cases ht0 : s.tracked occ0 with
          | none => simp [step?, he, ht0] at hs
          | some t0 =>
            simp only [step?, he, ht0] at hs
            by_cases hid : inflight = occ0
            · rw [if_pos hid] at hs
              by_cases hcond : (decide (t0.status = .selecting) && t0.typeOk) = true
              · rw [if_pos hcond] at hs
                have hEq := Option.some.inj hs
                subst s'
                have hcond' := hcond
                simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
                rcases hcond' with ⟨hsel0, htype⟩
                by_cases hi : id = occ0
                · subst id
                  have htupd : (s.updateEndpoint addr
                      (Endpoint.actor accepts status localState pending none started)).tracked
                        occ0 = some t0 := by
                    rw [updateEndpoint_tracked]
                    exact ht0
                  have htnew : ((s.updateEndpoint addr
                      (Endpoint.actor accepts status localState pending none started)).setStatus
                        occ0 .consumed).tracked occ0 = some { t0 with status := .consumed } :=
                    State.setStatus_tracked_self_nonterminal _ occ0 .consumed t0 htupd
                      (by rw [hsel0]; rfl)
                  rw [htnew] at ht
                  injection ht with hEqT
                  subst t
                  simp at hsel
                · have htold : s.tracked id = some t := by
                    rw [setStatus_other (s := s.updateEndpoint addr
                      (Endpoint.actor accepts status localState pending none started))
                      (x := occ0) (id := id) (st := .consumed) (Ne.symm hi)] at ht
                    rwa [updateEndpoint_tracked] at ht
                  rcases disc htold hsel with ⟨e0, he0, hin0⟩
                  have hne : t.target ≠ addr := by
                    intro htar
                    have hea : s.endpoints addr = some e0 := by simpa [htar] using he0
                    rw [he] at hea
                    injection hea with hEqE
                    subst e0
                    rw [hid] at hin0
                    injection hin0 with hEqI
                    exact hi hEqI.symm
                  refine ⟨e0, ?_, hin0⟩
                  rw [setStatus_endpoints]
                  rw [updateEndpoint_other (s := s) (a := addr) (x := t.target)
                    (e := Endpoint.actor accepts status localState pending none started) hne]
                  exact he0
              · rw [if_neg hcond] at hs
                cases hs
            · rw [if_neg hid] at hs
              cases hs
  | endPanic addr occ0 =>
    cases he : s.endpoints addr with
    | none => simp [step?, he] at hs
    | some ep =>
      cases ep with
      | inbox _ _ _ => simp [step?, he] at hs
      | actor accepts status localState pending inFlight started =>
        cases inFlight with
        | none => simp [step?, he] at hs
        | some inflight =>
          cases ht0 : s.tracked occ0 with
          | none => simp [step?, he, ht0] at hs
          | some t0 =>
            simp only [step?, he, ht0] at hs
            by_cases hid : inflight = occ0
            · rw [if_pos hid] at hs
              by_cases hcond : (decide (t0.status = .selecting) && t0.typeOk) = true
              · rw [if_pos hcond] at hs
                have hEq := Option.some.inj hs
                subst s'
                have hcond' := hcond
                simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
                rcases hcond' with ⟨hsel0, htype⟩
                by_cases hi : id = occ0
                · subst id
                  have hs1 : (s.retireTargeting addr).tracked occ0 = some t0 :=
                    retireTargeting_selecting ht0 hsel0
                  have hs2 : ((s.retireTargeting addr).updateEndpoint addr
                      (Endpoint.actor accepts .poisoned localState [] none started)).tracked
                        occ0 = some t0 := by
                    rw [updateEndpoint_tracked]
                    exact hs1
                  have htnew : (((s.retireTargeting addr).updateEndpoint addr
                      (Endpoint.actor accepts .poisoned localState [] none started)).setStatus
                        occ0 .panicConsumed).tracked occ0 =
                      some { t0 with status := .panicConsumed } :=
                    State.setStatus_tracked_self_nonterminal _ occ0 .panicConsumed t0 hs2
                      (by rw [hsel0]; rfl)
                  rw [htnew] at ht
                  injection ht with hEqT
                  subst t
                  simp at hsel
                · have hs2 : ((s.retireTargeting addr).updateEndpoint addr
                      (Endpoint.actor accepts .poisoned localState [] none started)).tracked
                        id = some t := by
                    rw [setStatus_other (s := (s.retireTargeting addr).updateEndpoint addr
                      (Endpoint.actor accepts .poisoned localState [] none started))
                      (x := occ0) (id := id) (st := .panicConsumed) (Ne.symm hi)] at ht
                    exact ht
                  have hs1 : (s.retireTargeting addr).tracked id = some t := by
                    rwa [updateEndpoint_tracked] at hs2
                  have htold : s.tracked id = some t :=
                    retireTargeting_tracked_of_status_ne hs1 (by rw [hsel]; simp)
                  rcases disc htold hsel with ⟨e0, he0, hin0⟩
                  have hne : t.target ≠ addr := by
                    intro htar
                    have hea : s.endpoints addr = some e0 := by simpa [htar] using he0
                    rw [he] at hea
                    injection hea with hEqE
                    subst e0
                    rw [hid] at hin0
                    injection hin0 with hEqI
                    exact hi hEqI.symm
                  refine ⟨e0, ?_, hin0⟩
                  rw [setStatus_endpoints]
                  rw [updateEndpoint_other (s := s.retireTargeting addr) (a := addr)
                    (x := t.target) (e := Endpoint.actor accepts .poisoned localState [] none started) hne]
                  rw [retireTargeting_endpoints]
                  rw [clearPending_endpoints_other (s := s) (a := addr) (x := t.target) hne]
                  exact he0
              · rw [if_neg hcond] at hs
                cases hs
            · rw [if_neg hid] at hs
              cases hs
  | mismatch occ0 =>
    cases htracked : s.tracked occ0 with
    | none => simp [step?, htracked] at hs
    | some t0 =>
      simp only [step?, htracked] at hs
      split at hs
      · rename_i hcond
        have hEq := Option.some.inj hs
        subst s'
        cases he : s.endpoints t0.target with
        | none =>
          simp only [he] at ht
          have h' : InFlightDiscipline (s.setStatus occ0 .mismatch) :=
            setStatus_discipline_of_ne (by simp) disc
          exact h' (id := id) (t := t) ht hsel
        | some ep =>
          simp only [he] at ht
          have h' : InFlightDiscipline
              ((s.updateEndpoint t0.target (ep.removePending occ0)).setStatus
                occ0 .mismatch) := by
            apply setStatus_discipline_of_ne (by simp)
            apply updateEndpoint_same_inFlight_discipline disc
            intro e0 he0
            rw [he] at he0
            injection he0 with hEq0
            subst e0
            exact Endpoint.removePending_inFlight ep occ0
          exact h' (id := id) (t := t) ht hsel
      · cases hs
  | recv inbox occ0 =>
    cases he : s.endpoints inbox with
    | none => simp [step?, he] at hs
    | some ep =>
      cases ep with
      | actor _ _ _ => simp [step?, he] at hs
      | inbox accepts status pending =>
        simp only [step?, he] at hs
        split at hs
        · rename_i hcond
          cases ht0 : s.tracked occ0 with
          | none => simp [ht0] at hs
          | some t0 =>
            simp only [ht0] at hs
            split at hs
            · rename_i hcond2
              have hEq := Option.some.inj hs
              subst s'
              have h' : InFlightDiscipline
                  ((s.updateEndpoint inbox
                    (Endpoint.inbox accepts status (pending.filter (fun x => x != occ0)))).setStatus
                      occ0 .consumed) := by
                apply setStatus_discipline_of_ne (by simp)
                apply updateEndpoint_same_inFlight_discipline disc
                intro e0 he0
                rw [he] at he0
                injection he0 with hEq0
                subst e0
                exact Endpoint.removePending_inFlight (Endpoint.inbox accepts status pending) occ0
              exact h' (id := id) (t := t) ht hsel
            · cases hs
        · cases hs
  | closeInbox inbox =>
    cases he : s.endpoints inbox with
    | none => simp [step?, he] at hs
    | some ep =>
      cases ep with
      | actor _ _ _ => simp [step?, he] at hs
      | inbox accepts status pending =>
        simp only [step?, he] at hs
        split at hs
        · rename_i hcond
          have hEq := Option.some.inj hs
          subst s'
          have htold : s.tracked id = some t := by
            rw [removeEndpoint_tracked] at ht
            exact retireTargeting_tracked_of_status_ne ht (by rw [hsel]; simp)
          rcases disc htold hsel with ⟨e0, he0, hin0⟩
          have hne : t.target ≠ inbox := by
            intro htar
            have hea : s.endpoints inbox = some e0 := by simpa [htar] using he0
            rw [he] at hea
            injection hea with hEqE
            subst e0
            cases hin0
          refine ⟨e0, ?_, hin0⟩
          rw [removeEndpoint_other (s := s.retireTargeting inbox) (a := inbox)
            (x := t.target) hne]
          rw [retireTargeting_endpoints]
          rw [clearPending_endpoints_other (s := s) (a := inbox) (x := t.target) hne]
          exact he0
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
          have hcond' := hcond
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
          rcases hcond' with ⟨_, hinflight⟩
          have htold : s.tracked id = some t := by
            rw [updateEndpoint_tracked] at ht
            exact retireTargeting_tracked_of_status_ne ht (by rw [hsel]; simp)
          rcases disc htold hsel with ⟨e0, he0, hin0⟩
          have hne : t.target ≠ addr := by
            intro htar
            have hea : s.endpoints addr = some e0 := by simpa [htar] using he0
            rw [he] at hea
            injection hea with hEqE
            subst e0
            rw [hinflight] at hin0
            cases hin0
          refine ⟨e0, ?_, hin0⟩
          rw [updateEndpoint_other (s := s.retireTargeting addr) (a := addr)
            (x := t.target) (e := Endpoint.actor accepts .stopping localState [] none started) hne]
          rw [retireTargeting_endpoints]
          rw [clearPending_endpoints_other (s := s) (a := addr) (x := t.target) hne]
          exact he0
        · cases hs
  | cleanup addr =>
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
          have hcond' := hcond
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
          rcases hcond' with ⟨⟨_, hinflight⟩, _⟩
          have htold : s.tracked id = some t := by
            rw [removeEndpoint_tracked] at ht
            exact retireTargeting_tracked_of_status_ne ht (by rw [hsel]; simp)
          rcases disc htold hsel with ⟨e0, he0, hin0⟩
          have hne : t.target ≠ addr := by
            intro htar
            have hea : s.endpoints addr = some e0 := by simpa [htar] using he0
            rw [he] at hea
            injection hea with hEqE
            subst e0
            rw [hinflight] at hin0
            cases hin0
          refine ⟨e0, ?_, hin0⟩
          rw [removeEndpoint_other (s := s.retireTargeting addr) (a := addr)
            (x := t.target) hne]
          rw [retireTargeting_endpoints]
          rw [clearPending_endpoints_other (s := s) (a := addr) (x := t.target) hne]
          exact he0
        · cases hs

theorem Trace.discipline {s s' : State} {events : List Event}
    (tr : Trace s events s') : InFlightDiscipline s → InFlightDiscipline s' := by
  induction tr with
  | nil => intro h; exact h
  | cons _ step ih => intro h; exact step_discipline step (ih h)

def checkDiscipline (s : State) : Bool :=
  (List.range s.nextOcc).all (fun id =>
    match s.tracked id with
    | some t =>
      if t.status = .selecting then
        match s.endpoints t.target with
        | some e => e.inFlight == some id
        | none => false
      else true
    | none => true)

theorem checkDiscipline_sound {s : State} (h : checkDiscipline s = true)
    (hlt : ∀ {id : OccId} {t : Tracked}, s.tracked id = some t → id < s.nextOcc) :
    InFlightDiscipline s := by
  intro id t ht hsel
  have hmem : id ∈ List.range s.nextOcc := List.mem_range.mpr (hlt ht)
  have hall := List.all_eq_true.mp h id hmem
  simp only [ht, hsel, if_pos] at hall
  cases he : s.endpoints t.target with
  | none => simp [he] at hall
  | some e =>
    rw [he] at hall
    refine ⟨e, ?_, ?_⟩
    · rfl
    · simpa [beq_iff_eq] using hall

theorem stop_no_selecting {s s' : State} {addr : Addr}
    (hs : step? s (.stop addr) = some s') (disc : InFlightDiscipline s) :
    ∀ {id : OccId} {t : Tracked}, s.tracked id = some t → t.target = addr →
      t.status = .selecting → False := by
  intro id t ht htarget hsel
  rcases disc ht hsel with ⟨e, he, hin⟩
  rw [htarget] at he
  cases h : s.endpoints addr with
  | none => rw [h] at he; cases he
  | some ep =>
    cases ep with
    | inbox _ _ _ => simp [step?, h] at hs
    | actor accepts status localState pending inFlight started =>
      simp only [step?, h] at hs
      split at hs
      · rename_i hcond
        have hcond' := hcond
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
        rcases hcond' with ⟨_, hinflight⟩
        rw [h] at he
        injection he with hEq
        subst e
        rw [hinflight] at hin
        cases hin
      · cases hs

theorem closeInbox_no_selecting {s s' : State} {inbox : Addr}
    (hs : step? s (.closeInbox inbox) = some s') (disc : InFlightDiscipline s) :
    ∀ {id : OccId} {t : Tracked}, s.tracked id = some t → t.target = inbox →
      t.status = .selecting → False := by
  intro id t ht htarget hsel
  rcases disc ht hsel with ⟨e, he, hin⟩
  rw [htarget] at he
  cases h : s.endpoints inbox with
  | none => rw [h] at he; cases he
  | some ep =>
    cases ep with
    | actor _ _ _ => simp [step?, h] at hs
    | inbox accepts status pending =>
      rw [h] at he
      injection he with hEq
      subst e
      cases hin

theorem cleanup_no_selecting {s s' : State} {addr : Addr}
    (hs : step? s (.cleanup addr) = some s') (disc : InFlightDiscipline s) :
    ∀ {id : OccId} {t : Tracked}, s.tracked id = some t → t.target = addr →
      t.status = .selecting → False := by
  intro id t ht htarget hsel
  rcases disc ht hsel with ⟨e, he, hin⟩
  rw [htarget] at he
  cases h : s.endpoints addr with
  | none => rw [h] at he; cases he
  | some ep =>
    cases ep with
    | inbox _ _ _ => simp [step?, h] at hs
    | actor accepts status localState pending inFlight started =>
      simp only [step?, h] at hs
      split at hs
      · rename_i hcond
        have hcond' := hcond
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond'
        rcases hcond' with ⟨⟨_, hinflight⟩, _⟩
        rw [h] at he
        injection he with hEq
        subst e
        rw [hinflight] at hin
        cases hin
      · cases hs

theorem endPanic_selecting_eq_handler {s s' : State} {addr : Addr} {handler : OccId}
    (hs : step? s (.endPanic addr handler) = some s') (disc : InFlightDiscipline s) :
    ∀ {id : OccId} {t : Tracked}, s.tracked id = some t → t.target = addr →
      t.status = .selecting → id = handler := by
  intro id t ht htarget hsel
  rcases disc ht hsel with ⟨e, he, hin⟩
  rw [htarget] at he
  cases h : s.endpoints addr with
  | none => rw [h] at he; cases he
  | some ep =>
    cases ep with
    | inbox _ _ _ => simp [step?, h] at hs
    | actor accepts status localState pending inFlight started =>
      cases inFlight with
      | none => simp [step?, h] at hs
      | some inflight =>
        simp only [step?, h] at hs
        split at hs
        · rename_i hid
          rw [h] at he
          injection he with hEq
          subst e
          injection hin with hEqI
          rw [← hEqI]
          exact hid
        · cases hs

theorem stop_retires_discipline {s s' : State} {addr : Addr}
    (hs : step? s (.stop addr) = some s') (wf : WellFormed s)
    (disc : InFlightDiscipline s) :
    ∀ {id : OccId} {t : Tracked}, s'.tracked id = some t → t.target = addr →
      t.status.terminal = true :=
  stop_retires hs wf (fun ht htarget hsel =>
    False.elim (stop_no_selecting hs disc ht htarget hsel))

theorem closeInbox_retires_discipline {s s' : State} {inbox : Addr}
    (hs : step? s (.closeInbox inbox) = some s') (wf : WellFormed s)
    (disc : InFlightDiscipline s) :
    ∀ {id : OccId} {t : Tracked}, s'.tracked id = some t → t.target = inbox →
      t.status.terminal = true :=
  closeInbox_retires hs wf (fun ht htarget hsel =>
    False.elim (closeInbox_no_selecting hs disc ht htarget hsel))

theorem cleanup_retires_discipline {s s' : State} {addr : Addr}
    (hs : step? s (.cleanup addr) = some s') (wf : WellFormed s)
    (disc : InFlightDiscipline s) :
    ∀ {id : OccId} {t : Tracked}, s'.tracked id = some t → t.target = addr →
      t.status.terminal = true :=
  cleanup_retires hs wf (fun ht htarget hsel =>
    False.elim (cleanup_no_selecting hs disc ht htarget hsel))

theorem endPanic_retires_discipline {s s' : State} {addr : Addr} {handler : OccId}
    (hs : step? s (.endPanic addr handler) = some s') (wf : WellFormed s)
    (disc : InFlightDiscipline s) :
    ∀ {id : OccId} {t : Tracked}, s'.tracked id = some t → t.target = addr →
      t.status.terminal = true :=
  endPanic_retires hs wf (fun ht htarget hsel =>
    endPanic_selecting_eq_handler hs disc ht htarget hsel)

end ActorCore
