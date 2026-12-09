import Occurrences
import Check

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

/-!
Occurrence identity alignment.

`Tracked` records an `Occurrence` whose `id` field is redundant with the key
it is stored under.  `admit` installs `{ occ := { id := nextOcc, .. } }` at key
`nextOcc`, and every other transition either leaves `tracked` untouched or
only rewrites the `status` field.  This file proves the redundancy as a
reachable-state invariant:

* `emptyState_occIdAligned`,
* `step_occIdAligned`, and
* `Trace.occIdAligned`.

The invariant needs no `WellFormed` hypothesis; identity is stored by the
constructor of `admit` and never rewritten afterwards.
-/

namespace ActorCore

/-- Every tracked occurrence's recorded id matches the key it is stored under. -/
def OccIdAligned (s : State) : Prop :=
  ∀ {id : OccId} {t : Tracked}, s.tracked id = some t → t.occ.id = id

theorem emptyState_occIdAligned : OccIdAligned emptyState := by
  intro id t ht
  simp [emptyState] at ht

theorem updateEndpoint_occIdAligned {s : State} {a : Addr} {e : Endpoint}
    (h : OccIdAligned s) : OccIdAligned (s.updateEndpoint a e) := by
  intro id t ht
  exact h (by simpa using ht)

theorem removeEndpoint_occIdAligned {s : State} {a : Addr}
    (h : OccIdAligned s) : OccIdAligned (s.removeEndpoint a) := by
  intro id t ht
  exact h (by simpa using ht)

theorem addEndpoint_occIdAligned {s : State} {a : Addr} {e : Endpoint}
    (h : OccIdAligned s) : OccIdAligned (s.addEndpoint a e) := by
  intro id t ht
  exact h (by simpa [State.addEndpoint] using ht)

theorem setNextAddr_occIdAligned {s : State} {n : Nat}
    (h : OccIdAligned s) : OccIdAligned (s.setNextAddr n) := by
  intro id t ht
  exact h (by simpa using ht)

theorem setNextOcc_occIdAligned {s : State} {n : Nat}
    (h : OccIdAligned s) : OccIdAligned (s.setNextOcc n) := by
  intro id t ht
  exact h (by simpa using ht)

theorem setTracked_occIdAligned {s : State} {id : OccId} {t' : Tracked}
    (h : OccIdAligned s) (hid : t'.occ.id = id) :
    OccIdAligned (s.setTracked id t') := by
  intro i t ht
  by_cases hi : i = id
  · subst i
    rw [State.setTracked_tracked_self] at ht
    injection ht with hEq
    subst t
    exact hid
  · have ht0 : s.tracked i = some t := by
      rw [setTracked_other (s := s) (x := id) (id := i) (t := t') (Ne.symm hi)] at ht
      exact ht
    exact h ht0

theorem setStatus_occIdAligned {s : State} {id : OccId} {st : OccStatus}
    (h : OccIdAligned s) : OccIdAligned (s.setStatus id st) := by
  intro i t ht
  by_cases hi : i = id
  · subst i
    cases hpre : s.tracked id with
    | none =>
      have hsame : (s.setStatus id st).tracked id = none := by
        simp [State.setStatus, hpre]
      rw [hsame] at ht
      cases ht
    | some t0 =>
      by_cases hterm : t0.status.terminal = true
      · have hsame : (s.setStatus id st).tracked id = some t0 := by
          simp [State.setStatus, hpre, hterm]
        rw [hsame] at ht
        injection ht with hEq
        subst t
        exact h (t := t0) hpre
      · have hnew : (s.setStatus id st).tracked id = some { t0 with status := st } := by
          simp [State.setStatus, hpre, hterm]
        rw [hnew] at ht
        injection ht with hEq
        subst t
        exact h (t := t0) hpre
  · have ht0 : s.tracked i = some t := by
      rw [setStatus_other (s := s) (x := id) (id := i) (st := st) (Ne.symm hi)] at ht
      exact ht
    exact h ht0

theorem setStatusIfNonterminal_occIdAligned {s : State} {id : OccId} {st : OccStatus}
    (h : OccIdAligned s) : OccIdAligned (s.setStatusIfNonterminal id st) := by
  intro i t ht
  cases hpre : s.tracked id with
  | none =>
    have hsame : s.setStatusIfNonterminal id st = s := by
      simp [State.setStatusIfNonterminal, hpre]
    rw [hsame] at ht
    exact h ht
  | some t0 =>
    by_cases hterm : t0.status.terminal = true
    · have hsame : s.setStatusIfNonterminal id st = s := by
        simp [State.setStatusIfNonterminal, hpre, hterm]
      rw [hsame] at ht
      exact h ht
    · have hsame : s.setStatusIfNonterminal id st = s.setStatus id st := by
        simp [State.setStatusIfNonterminal, hpre, hterm]
      rw [hsame] at ht
      exact setStatus_occIdAligned h ht

theorem dropIds_occIdAligned {s : State} {ids : List OccId}
    (h : OccIdAligned s) : OccIdAligned (s.dropIds ids) := by
  induction ids generalizing s with
  | nil => exact h
  | cons x xs ih =>
    rw [dropIds_cons]
    exact ih (setStatusIfNonterminal_occIdAligned h)

theorem clearPending_occIdAligned {s : State} {a : Addr}
    (h : OccIdAligned s) : OccIdAligned (s.clearPending a) := by
  unfold State.clearPending
  split
  · rename_i e he
    exact updateEndpoint_occIdAligned h
  · exact h

theorem retireTargeting_occIdAligned {s : State} {a : Addr}
    (h : OccIdAligned s) : OccIdAligned (s.retireTargeting a) := by
  unfold State.retireTargeting
  exact dropIds_occIdAligned (clearPending_occIdAligned h)

theorem step_occIdAligned {s s' : State} {e : Event}
    (hs : step? s e = some s') (h : OccIdAligned s) :
    OccIdAligned s' := by
  intro id t ht
  cases e with
  | spawn addr accepts =>
    simp only [step?] at hs
    split at hs
    · split at hs
      · have hEq := Option.some.inj hs
        subst s'
        exact setNextAddr_occIdAligned
          (addEndpoint_occIdAligned (s := s) (a := addr)
            (e := Endpoint.actor accepts .fresh 0 [] none false) h) ht
      · cases hs
    · cases hs
  | newInbox addr accepts =>
    simp only [step?] at hs
    split at hs
    · split at hs
      · have hEq := Option.some.inj hs
        subst s'
        exact setNextAddr_occIdAligned
          (addEndpoint_occIdAligned (s := s) (a := addr)
            (e := Endpoint.inbox accepts .open []) h) ht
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
        exact setNextOcc_occIdAligned
          (setTracked_occIdAligned (s := s) (id := s.nextOcc)
            (t' := { occ := { id := s.nextOcc, msg := msg }, target := target
                     status := .admitted, typeOk := msg.tag == ep.accepts }) h rfl) ht
  | drop occ0 =>
    cases htracked : s.tracked occ0 with
    | none => simp [step?, htracked] at hs
    | some t0 =>
      simp only [step?, htracked] at hs
      split at hs
      · have hEq := Option.some.inj hs
        subst s'
        by_cases hdel : t0.status = .delivered
        · rw [if_pos hdel] at ht
          cases he : s.endpoints t0.target with
          | none =>
            simp only [he] at ht
            exact setStatus_occIdAligned h ht
          | some ep =>
            simp only [he] at ht
            exact setStatus_occIdAligned (updateEndpoint_occIdAligned h) ht
        · rw [if_neg hdel] at ht
          exact setStatus_occIdAligned h ht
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
            exact updateEndpoint_occIdAligned (setStatus_occIdAligned h) ht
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
          exact updateEndpoint_occIdAligned h ht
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
          exact updateEndpoint_occIdAligned h ht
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
          exact updateEndpoint_occIdAligned h ht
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
              exact updateEndpoint_occIdAligned (setStatus_occIdAligned h) ht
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
                exact setStatus_occIdAligned (updateEndpoint_occIdAligned h) ht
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
                exact setStatus_occIdAligned
                  (updateEndpoint_occIdAligned (retireTargeting_occIdAligned h)) ht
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
          exact setStatus_occIdAligned h ht
        | some ep =>
          simp only [he] at ht
          exact setStatus_occIdAligned (updateEndpoint_occIdAligned h) ht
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
              exact setStatus_occIdAligned (updateEndpoint_occIdAligned h) ht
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
          exact removeEndpoint_occIdAligned (retireTargeting_occIdAligned h) ht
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
          exact updateEndpoint_occIdAligned (retireTargeting_occIdAligned h) ht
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
          exact removeEndpoint_occIdAligned (retireTargeting_occIdAligned h) ht
        · cases hs

theorem Trace.occIdAligned {s s' : State} {events : List Event}
    (tr : Trace s events s') (h : OccIdAligned s) : OccIdAligned s' := by
  induction tr with
  | nil => exact h
  | cons _ step ih => exact step_occIdAligned step ih

end ActorCore
