import Invariants

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

/-- Forget one optional tracked occurrence when its status is terminal. -/
def forgetTracked : Option Tracked → Option Tracked
  | some t => if t.status.terminal then none else some t
  | none => none

/-- Erase every terminal occurrence from the tracked table.  Endpoints,
    address allocation, and occurrence allocation are unchanged. -/
def forgetTerminal (s : State) : State :=
  { s with tracked := fun id => forgetTracked (s.tracked id) }

@[simp] theorem forgetTerminal_endpoints (s : State) :
    (forgetTerminal s).endpoints = s.endpoints := rfl

@[simp] theorem forgetTerminal_nextAddr (s : State) :
    (forgetTerminal s).nextAddr = s.nextAddr := rfl

@[simp] theorem forgetTerminal_nextOcc (s : State) :
    (forgetTerminal s).nextOcc = s.nextOcc := rfl

@[simp] theorem forgetTerminal_tracked (s : State) (id : OccId) :
    (forgetTerminal s).tracked id = forgetTracked (s.tracked id) := rfl

@[simp] theorem forgetTerminal_tracked_fun (s : State) :
    (forgetTerminal s).tracked = fun id => forgetTracked (s.tracked id) := rfl

@[simp] theorem forgetTracked_none : forgetTracked none = none := rfl

@[simp] theorem forgetTracked_some_terminal (t : Tracked) (h : t.status.terminal = true) :
    forgetTracked (some t) = none := by
  simp [forgetTracked, h]

@[simp] theorem forgetTracked_some_nonterminal (t : Tracked) (h : t.status.terminal = false) :
    forgetTracked (some t) = some t := by
  simp [forgetTracked, h]

@[simp] theorem forgetTracked_idem (o : Option Tracked) :
    forgetTracked (forgetTracked o) = forgetTracked o := by
  cases o with
  | none => rfl
  | some t =>
    by_cases h : t.status.terminal = true
    · simp [forgetTracked, h]
    · simp [forgetTracked, h]

theorem forgetTracked_comp_idem (t : OccId → Option Tracked) :
    (fun id => forgetTracked (forgetTracked (t id))) = fun id => forgetTracked (t id) := by
  funext id
  exact forgetTracked_idem (t id)

/-- A nonterminal (live) occurrence survives forgetting, with its target. -/
theorem forgetTerminal_liveTargets {s : State} {id : OccId} {t : Tracked}
    (h : s.tracked id = some t) (ht : t.status.terminal = false) :
    (forgetTerminal s).tracked id = some t := by
  simp [h, ht]

/-- Forgetting is idempotent. -/
@[simp] theorem forgetTerminal_idem (s : State) :
    forgetTerminal (forgetTerminal s) = forgetTerminal s := by
  rcases s with ⟨endpoints, tracked, nextAddr, nextOcc⟩
  simp only [forgetTerminal]
  congr 1
  funext id
  simp only [forgetTracked]
  cases h : tracked id with
  | none => rfl
  | some t =>
    by_cases ht : t.status.terminal = true
    · simp [h, ht]
    · simp [h, ht]

/-- Any occurrence that remains tracked after forgetting was already tracked. -/
theorem forgetTracked_some {o : Option Tracked} {t : Tracked}
    (h : forgetTracked o = some t) : o = some t := by
  cases o with
  | none => simp [forgetTracked] at h
  | some u =>
    by_cases ht : u.status.terminal = true
    · simp [forgetTracked, ht] at h
    · simp [forgetTracked, ht] at h
      subst t
      rfl

/-- Two states with the same endpoints and cursors and pointwise-equal
    forgotten tracked entries have equal forgotten forms. -/
theorem forgetTerminal_congr {s1 s2 : State}
    (he : s1.endpoints = s2.endpoints)
    (hna : s1.nextAddr = s2.nextAddr)
    (hno : s1.nextOcc = s2.nextOcc)
    (ht : ∀ id, forgetTracked (s1.tracked id) = forgetTracked (s2.tracked id)) :
    forgetTerminal s1 = forgetTerminal s2 := by
  rcases s1 with ⟨e1, t1, a1, o1⟩
  rcases s2 with ⟨e2, t2, a2, o2⟩
  dsimp only at he hna hno ht
  subst e2
  subst a2
  subst o2
  simp only [forgetTerminal]
  congr 1
  funext id
  exact ht id

/-- Forgetting preserves well-formedness. -/
theorem forgetTerminal_wf {s : State} (wf : WellFormed s) :
    WellFormed (forgetTerminal s) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro a e he
    exact wf.addr_lt_next (by simpa using he)
  · intro id t ht
    exact wf.occ_lt_next (forgetTracked_some ht)
  · intro a e id he hmem
    have he0 : s.endpoints a = some e := by simpa using he
    rcases wf.pending_tracked he0 hmem with ⟨t, ht, htar, hst⟩
    exact ⟨t, forgetTerminal_liveTargets ht (by rw [hst]; rfl), htar, hst⟩
  · intro a e id he hin
    have he0 : s.endpoints a = some e := by simpa using he
    rcases wf.inFlight_tracked he0 hin with ⟨t, ht, htar, hst, htok⟩
    exact ⟨t, forgetTerminal_liveTargets ht (by rw [hst]; rfl), htar, hst, htok⟩
  · intro a e he
    exact wf.pending_nodup (by simpa using he)
  · intro a e id he hin hmem
    exact wf.inFlight_not_pending (by simpa using he) hin hmem

@[simp] theorem forgetTerminal_updateEndpoint (s : State) (a : Addr) (e : Endpoint) :
    forgetTerminal (s.updateEndpoint a e) = (forgetTerminal s).updateEndpoint a e := rfl

@[simp] theorem forgetTerminal_removeEndpoint (s : State) (a : Addr) :
    forgetTerminal (s.removeEndpoint a) = (forgetTerminal s).removeEndpoint a := rfl

@[simp] theorem forgetTerminal_setNextAddr (s : State) (n : Nat) :
    forgetTerminal (s.setNextAddr n) = (forgetTerminal s).setNextAddr n := rfl

@[simp] theorem forgetTerminal_setNextOcc (s : State) (n : Nat) :
    forgetTerminal (s.setNextOcc n) = (forgetTerminal s).setNextOcc n := rfl

@[simp] theorem forgetTerminal_addEndpoint (s : State) (a : Addr) (e : Endpoint) :
    forgetTerminal (s.addEndpoint a e) = (forgetTerminal s).addEndpoint a e := rfl

/-- Forgetting after writing a status equals writing the status to the
    forgotten state and forgetting. -/
theorem forgetTerminal_setStatus (s : State) (id : OccId) (st : OccStatus) :
    forgetTerminal (s.setStatus id st) =
      forgetTerminal ((forgetTerminal s).setStatus id st) := by
  cases h : s.tracked id with
  | none =>
    have hf : (forgetTerminal s).tracked id = none := by simp [h]
    simp [State.setStatus, h, hf, forgetTerminal_idem]
  | some t =>
    by_cases ht : t.status.terminal = true
    · have hf : (forgetTerminal s).tracked id = none := by simp [h, ht]
      simp [State.setStatus, h, ht, hf, forgetTerminal_idem]
    · have hnt : t.status.terminal = false := by simpa using ht
      have hf : (forgetTerminal s).tracked id = some t := by simp [h, hnt]
      simp only [State.setStatus, h, ht, hf, hnt]
      apply forgetTerminal_congr
      · simp [State.setTracked]
      · rfl
      · rfl
      · intro x
        by_cases hx : x = id
        · subst hx
          simp [State.setTracked]
        · simp [State.setTracked, hx, forgetTracked_idem]

/-- The same commuting identity for the nonterminal-only status writer. -/
theorem forgetTerminal_setStatusIfNonterminal (s : State) (id : OccId) (st : OccStatus) :
    forgetTerminal (s.setStatusIfNonterminal id st) =
      forgetTerminal ((forgetTerminal s).setStatusIfNonterminal id st) := by
  cases h : s.tracked id with
  | none =>
    have hf : (forgetTerminal s).tracked id = none := by simp [h]
    simp [State.setStatusIfNonterminal, h, hf, forgetTerminal_idem]
  | some t =>
    by_cases ht : t.status.terminal = true
    · have hf : (forgetTerminal s).tracked id = none := by simp [h, ht]
      simp [State.setStatusIfNonterminal, h, ht, hf, forgetTerminal_idem]
    · have hnt : t.status.terminal = false := by simpa using ht
      have hf : (forgetTerminal s).tracked id = some t := by simp [h, hnt]
      simp only [State.setStatusIfNonterminal, h, ht, hf, hnt]
      exact forgetTerminal_setStatus s id st

/-- Congruence for the nonterminal-only status writer under equal forgotten
    states. -/
theorem forgetTerminal_setStatusIfNonterminal_congr {s1 s2 : State}
    (h : forgetTerminal s1 = forgetTerminal s2) (id : OccId) (st : OccStatus) :
    forgetTerminal (s1.setStatusIfNonterminal id st) =
      forgetTerminal (s2.setStatusIfNonterminal id st) := by
  have htracked : (forgetTerminal s1).tracked id = (forgetTerminal s2).tracked id := by
    rw [h]
  cases htr : (forgetTerminal s1).tracked id with
  | none =>
    have htr2 : (forgetTerminal s2).tracked id = none := by rw [← htracked, htr]
    have h1 : s1.setStatusIfNonterminal id st = s1 := by
      unfold State.setStatusIfNonterminal
      split
      · rename_i t ht
        split
        · rfl
        · rename_i hnt
          have hnt' : t.status.terminal = false := by simpa using hnt
          rw [forgetTerminal_tracked, ht] at htr
          rw [forgetTracked_some_nonterminal t hnt'] at htr
          contradiction
      · rfl
    have h2 : s2.setStatusIfNonterminal id st = s2 := by
      unfold State.setStatusIfNonterminal
      split
      · rename_i t ht
        split
        · rfl
        · rename_i hnt
          have hnt' : t.status.terminal = false := by simpa using hnt
          rw [forgetTerminal_tracked, ht] at htr2
          rw [forgetTracked_some_nonterminal t hnt'] at htr2
          contradiction
      · rfl
    rw [h1, h2, h]
  | some t =>
    have h1 : s1.tracked id = some t :=
      forgetTracked_some (by simpa [forgetTerminal] using htr)
    have htr2 : (forgetTerminal s2).tracked id = some t := by
      rw [← htracked]
      exact htr
    have h2 : s2.tracked id = some t :=
      forgetTracked_some (by simpa [forgetTerminal] using htr2)
    by_cases ht : t.status.terminal = true
    · have hnone : (forgetTerminal s1).tracked id = none := by
        simp [forgetTerminal, forgetTracked, h1, ht]
      rw [hnone] at htr
      contradiction
    · have hnt : t.status.terminal = false := by simpa using ht
      have hs1 : s1.setStatusIfNonterminal id st = s1.setStatus id st := by
        simp [State.setStatusIfNonterminal, h1, hnt]
      have hs2 : s2.setStatusIfNonterminal id st = s2.setStatus id st := by
        simp [State.setStatusIfNonterminal, h2, hnt]
      rw [hs1, hs2, forgetTerminal_setStatus s1 id st,
        forgetTerminal_setStatus s2 id st, h]

/-- `dropIds` and forgetting commute, up to forgetting the result. -/
theorem forgetTerminal_dropIds_congr {s1 s2 : State}
    (h : forgetTerminal s1 = forgetTerminal s2) :
    ∀ ids : List OccId,
      forgetTerminal (s1.dropIds ids) = forgetTerminal (s2.dropIds ids) := by
  intro ids
  induction ids generalizing s1 s2 with
  | nil => simpa [State.dropIds] using h
  | cons x xs ih =>
    simp only [State.dropIds, List.foldl]
    apply ih
    exact forgetTerminal_setStatusIfNonterminal_congr h x .dropped

theorem forgetTerminal_dropIds (s : State) (ids : List OccId) :
    forgetTerminal (s.dropIds ids) =
      forgetTerminal ((forgetTerminal s).dropIds ids) := by
  induction ids generalizing s with
  | nil => simp [State.dropIds]
  | cons x xs ih =>
    change forgetTerminal ((s.setStatusIfNonterminal x .dropped).dropIds xs) =
      forgetTerminal (((forgetTerminal s).setStatusIfNonterminal x .dropped).dropIds xs)
    rw [ih (s := s.setStatusIfNonterminal x .dropped)]
    exact forgetTerminal_dropIds_congr (by
      rw [forgetTerminal_idem]
      exact forgetTerminal_setStatusIfNonterminal s x .dropped) xs

/-- Discardable occurrence sets only mention live statuses, so forgetting
    terminal entries does not change them. -/
theorem discardableTargeting_forget (s : State) (a : Addr) :
    (forgetTerminal s).discardableTargeting a = s.discardableTargeting a := by
  unfold State.discardableTargeting
  rw [forgetTerminal_nextOcc]
  congr 1
  funext id
  cases h : s.tracked id with
  | none => simp [h]
  | some t =>
    cases hst : t.status <;>
      simp [h, hst, forgetTracked, OccStatus.terminal]

@[simp] theorem forgetTerminal_clearPending (s : State) (a : Addr) :
    forgetTerminal (s.clearPending a) =
      forgetTerminal ((forgetTerminal s).clearPending a) := by
  unfold State.clearPending
  split
  · rename_i e he
    simp only [State.clearPending, forgetTerminal_endpoints, he]
    apply forgetTerminal_congr
    · simp [State.updateEndpoint]
    · rfl
    · rfl
    · intro id
      simp [State.updateEndpoint, forgetTracked_idem]
  · rename_i he
    simp only [State.clearPending, forgetTerminal_endpoints, he]
    simp [forgetTerminal_idem]

theorem forgetTerminal_retireTargeting (s : State) (a : Addr) :
    forgetTerminal (s.retireTargeting a) =
      forgetTerminal ((forgetTerminal s).retireTargeting a) := by
  unfold State.retireTargeting
  dsimp only
  have hids1 : (s.clearPending a).discardableTargeting a = s.discardableTargeting a := by
    simp only [State.discardableTargeting]
    unfold State.clearPending
    split <;> simp [State.updateEndpoint]
  have hids2 : ((forgetTerminal s).clearPending a).discardableTargeting a =
      (forgetTerminal s).discardableTargeting a := by
    simp only [State.discardableTargeting]
    unfold State.clearPending
    split <;> simp [State.updateEndpoint]
  rw [hids1, hids2, discardableTargeting_forget]
  rw [forgetTerminal_dropIds]
  exact forgetTerminal_dropIds_congr (by
    rw [forgetTerminal_idem]
    exact forgetTerminal_clearPending s a) (s.discardableTargeting a)

/-- If a step leaves no terminal tracked entries, then forgetting terminal
    entries commutes with that step exactly.  `step_terminal` shows that the
    pre-state had no terminal entries either, so both sides are the original
    step.

    The unconditional equality `step? (forgetTerminal s) e =
    some (forgetTerminal s')` is false: a transition such as `drop` or `endOk`
    writes a terminal status for an occurrence that was live before the step.
    For those transitions the correct simulation forgets the result as well,
    i.e. `(step? (forgetTerminal s) e).map forgetTerminal =
    some (forgetTerminal s')`. -/
theorem forgetTerminal_eq_self_of_terminalFree {s s' : State} {e : Event}
    (hs : step? s e = some s') (hs' : forgetTerminal s' = s') :
    forgetTerminal s = s := by
  have hno : ∀ {id : OccId} {t : Tracked},
      s.tracked id = some t → t.status.terminal = false := by
    intro id t ht
    by_cases hterm : t.status.terminal = true
    · have hpers : s'.tracked id = some t := step_terminal hs ht hterm
      have hnone : (forgetTerminal s').tracked id = none := by
        simp [forgetTerminal_tracked, hpers, hterm]
      rw [hs'] at hnone
      rw [hpers] at hnone
      cases hnone
    · simpa using hterm
  rcases s with ⟨en, tr, na, no⟩
  simp only [forgetTerminal]
  congr 1
  funext id
  cases h : tr id with
  | none => rfl
  | some t =>
    have hf : t.status.terminal = false := hno h
    simp [forgetTracked, hf]

/-- Exact forward simulation when the result is terminal-free. -/
theorem forgetTerminal_step_of_terminalFree {s s' : State} {e : Event}
    (_wf : WellFormed s) (hs : step? s e = some s')
    (hs' : forgetTerminal s' = s') :
    step? (forgetTerminal s) e = some (forgetTerminal s') := by
  have hpre : forgetTerminal s = s := forgetTerminal_eq_self_of_terminalFree hs hs'
  rw [hpre, hs', hs]


theorem setStatus_forget (s : State) (id : OccId) (st : OccStatus) :
    forgetTerminal ((forgetTerminal s).setStatus id st) =
      forgetTerminal (s.setStatus id st) :=
  (forgetTerminal_setStatus s id st).symm

theorem update_setStatus_forget (s : State) (a : Addr) (e : Endpoint)
    (id : OccId) (st : OccStatus) :
    forgetTerminal (((forgetTerminal s).updateEndpoint a e).setStatus id st) =
      forgetTerminal ((s.updateEndpoint a e).setStatus id st) := by
  rw [show (forgetTerminal s).updateEndpoint a e = forgetTerminal (s.updateEndpoint a e) from rfl]
  exact setStatus_forget (s.updateEndpoint a e) id st

theorem setStatus_update_forget (s : State) (id : OccId) (st : OccStatus)
    (a : Addr) (e : Endpoint) :
    forgetTerminal (((forgetTerminal s).setStatus id st).updateEndpoint a e) =
      forgetTerminal ((s.setStatus id st).updateEndpoint a e) := by
  rw [forgetTerminal_updateEndpoint, setStatus_forget,
    ← forgetTerminal_updateEndpoint]

theorem retire_update_setStatus_forget (s : State) (a b : Addr) (e : Endpoint)
    (id : OccId) (st : OccStatus) :
    forgetTerminal ((((forgetTerminal s).retireTargeting a).updateEndpoint b e).setStatus id st) =
      forgetTerminal ((((s.retireTargeting a).updateEndpoint b e).setStatus id st)) := by
  rw [forgetTerminal_setStatus]
  rw [forgetTerminal_updateEndpoint, (forgetTerminal_retireTargeting s a).symm]
  conv => rhs; rw [forgetTerminal_setStatus, forgetTerminal_updateEndpoint]

theorem step_forgetTerminal_spawn {s s' : State} {addr : Addr} {accepts : TypeTag}
    (hs : step? s (.spawn addr accepts) = some s') :
    ∃ t, step? (forgetTerminal s) (.spawn addr accepts) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  have h : (step? (forgetTerminal s) (.spawn addr accepts)).map forgetTerminal =
      some (forgetTerminal s') := by
    simp only [step?] at hs
    repeat' (split at hs <;> try contradiction)
    have hEq := Option.some.inj hs
    subst s'
    simp only [step?]
    simp_all [forgetTerminal_setStatus, forgetTerminal_retireTargeting,
      forgetTerminal_updateEndpoint, forgetTerminal_removeEndpoint,
      forgetTerminal_setNextAddr, forgetTerminal_setNextOcc,
      forgetTerminal_addEndpoint, forgetTracked_idem]
  simpa [Option.map_eq_some_iff] using h

theorem step_forgetTerminal_newInbox {s s' : State} {addr : Addr} {accepts : TypeTag}
    (hs : step? s (.newInbox addr accepts) = some s') :
    ∃ t, step? (forgetTerminal s) (.newInbox addr accepts) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  have h : (step? (forgetTerminal s) (.newInbox addr accepts)).map forgetTerminal =
      some (forgetTerminal s') := by
    simp only [step?] at hs
    repeat' (split at hs <;> try contradiction)
    have hEq := Option.some.inj hs
    subst s'
    simp only [step?]
    simp_all [forgetTerminal_setStatus, forgetTerminal_retireTargeting,
      forgetTerminal_updateEndpoint, forgetTerminal_removeEndpoint,
      forgetTerminal_setNextAddr, forgetTerminal_setNextOcc,
      forgetTerminal_addEndpoint, forgetTracked_idem]
  simpa [Option.map_eq_some_iff] using h

theorem step_forgetTerminal_start {s s' : State} {addr : Addr}
    (hs : step? s (.start addr) = some s') :
    ∃ t, step? (forgetTerminal s) (.start addr) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  have h : (step? (forgetTerminal s) (.start addr)).map forgetTerminal =
      some (forgetTerminal s') := by
    simp only [step?] at hs
    repeat' (split at hs <;> try contradiction)
    have hEq := Option.some.inj hs
    subst s'
    simp only [step?]
    simp_all [forgetTerminal_setStatus, forgetTerminal_retireTargeting,
      forgetTerminal_updateEndpoint, forgetTerminal_removeEndpoint,
      forgetTerminal_setNextAddr, forgetTerminal_setNextOcc,
      forgetTerminal_addEndpoint, forgetTracked_idem]
  simpa [Option.map_eq_some_iff] using h

theorem step_forgetTerminal_suspend {s s' : State} {addr : Addr}
    (hs : step? s (.suspend addr) = some s') :
    ∃ t, step? (forgetTerminal s) (.suspend addr) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  have h : (step? (forgetTerminal s) (.suspend addr)).map forgetTerminal =
      some (forgetTerminal s') := by
    simp only [step?] at hs
    repeat' (split at hs <;> try contradiction)
    have hEq := Option.some.inj hs
    subst s'
    simp only [step?]
    simp_all [forgetTerminal_setStatus, forgetTerminal_retireTargeting,
      forgetTerminal_updateEndpoint, forgetTerminal_removeEndpoint,
      forgetTerminal_setNextAddr, forgetTerminal_setNextOcc,
      forgetTerminal_addEndpoint, forgetTracked_idem]
  simpa [Option.map_eq_some_iff] using h

theorem step_forgetTerminal_resume {s s' : State} {addr : Addr}
    (hs : step? s (.resume addr) = some s') :
    ∃ t, step? (forgetTerminal s) (.resume addr) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  have h : (step? (forgetTerminal s) (.resume addr)).map forgetTerminal =
      some (forgetTerminal s') := by
    simp only [step?] at hs
    repeat' (split at hs <;> try contradiction)
    have hEq := Option.some.inj hs
    subst s'
    simp only [step?]
    simp_all [forgetTerminal_setStatus, forgetTerminal_retireTargeting,
      forgetTerminal_updateEndpoint, forgetTerminal_removeEndpoint,
      forgetTerminal_setNextAddr, forgetTerminal_setNextOcc,
      forgetTerminal_addEndpoint, forgetTracked_idem]
  simpa [Option.map_eq_some_iff] using h

theorem step_forgetTerminal_stop {s s' : State} {addr : Addr}
    (hs : step? s (.stop addr) = some s') :
    ∃ t, step? (forgetTerminal s) (.stop addr) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  have h : (step? (forgetTerminal s) (.stop addr)).map forgetTerminal =
      some (forgetTerminal s') := by
    simp only [step?] at hs
    repeat' (split at hs <;> try contradiction)
    have hEq := Option.some.inj hs
    subst s'
    simp only [step?]
    simp_all [forgetTerminal_setStatus, forgetTerminal_retireTargeting,
      forgetTerminal_updateEndpoint, forgetTerminal_removeEndpoint,
      forgetTerminal_setNextAddr, forgetTerminal_setNextOcc,
      forgetTerminal_addEndpoint, forgetTracked_idem]
  simpa [Option.map_eq_some_iff] using h

theorem step_forgetTerminal_cleanup {s s' : State} {addr : Addr}
    (hs : step? s (.cleanup addr) = some s') :
    ∃ t, step? (forgetTerminal s) (.cleanup addr) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  have h : (step? (forgetTerminal s) (.cleanup addr)).map forgetTerminal =
      some (forgetTerminal s') := by
    simp only [step?] at hs
    repeat' (split at hs <;> try contradiction)
    have hEq := Option.some.inj hs
    subst s'
    simp only [step?]
    simp_all [forgetTerminal_setStatus, forgetTerminal_retireTargeting,
      forgetTerminal_updateEndpoint, forgetTerminal_removeEndpoint,
      forgetTerminal_setNextAddr, forgetTerminal_setNextOcc,
      forgetTerminal_addEndpoint, forgetTracked_idem]
  simpa [Option.map_eq_some_iff] using h

theorem step_forgetTerminal_closeInbox {s s' : State} {inbox : Addr}
    (hs : step? s (.closeInbox inbox) = some s') :
    ∃ t, step? (forgetTerminal s) (.closeInbox inbox) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  have h : (step? (forgetTerminal s) (.closeInbox inbox)).map forgetTerminal =
      some (forgetTerminal s') := by
    simp only [step?] at hs
    repeat' (split at hs <;> try contradiction)
    have hEq := Option.some.inj hs
    subst s'
    simp only [step?]
    simp_all [forgetTerminal_setStatus, forgetTerminal_retireTargeting,
      forgetTerminal_updateEndpoint, forgetTerminal_removeEndpoint,
      forgetTerminal_setNextAddr, forgetTerminal_setNextOcc,
      forgetTerminal_addEndpoint, forgetTracked_idem]
  simpa [Option.map_eq_some_iff] using h

theorem step_forgetTerminal_admit {s s' : State} {id : OccId} {target : Addr} {msg : Msg}
    (hs : step? s (.admit id target msg) = some s') :
    ∃ t, step? (forgetTerminal s) (.admit id target msg) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  by_cases hid : id = s.nextOcc
  · subst id
    cases he : s.endpoints target with
    | none => simp [step?, he] at hs
    | some e =>
      cases htr : s.tracked s.nextOcc with
      | some t => simp [step?, he, htr] at hs
      | none =>
        simp [step?, he, htr] at hs
        have hnewnt : (Tracked.mk { id := s.nextOcc, msg := msg } target OccStatus.admitted
            (msg.tag == e.accepts)).status.terminal = false := by
          rfl
        refine ⟨((forgetTerminal s).setTracked s.nextOcc
            { occ := { id := s.nextOcc, msg := msg }, target := target,
              status := OccStatus.admitted, typeOk := msg.tag == e.accepts }).setNextOcc
            (s.nextOcc + 1), ?_, ?_⟩
        · simp [step?, he, htr, forgetTerminal_endpoints, forgetTerminal_nextOcc]
        · rw [← hs]
          apply forgetTerminal_congr
          · rfl
          · rfl
          · rfl
          · intro x
            by_cases hx : x = s.nextOcc
            · subst hx
              simp [State.setTracked]
            · simp [State.setTracked, hx, forgetTracked_idem]
  · simp [step?, hid] at hs

theorem step_forgetTerminal_drop {s s' : State} {id : OccId}
    (hs : step? s (.drop id) = some s') :
    ∃ t, step? (forgetTerminal s) (.drop id) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  cases htr : s.tracked id with
  | none => simp [step?, htr] at hs
  | some t =>
    cases hstatus : t.status <;>
      simp [step?, htr, hstatus, OccStatus.terminal] at hs
    case some.admitted =>
      have hf : forgetTracked (s.tracked id) = some t := by
        simpa [forgetTerminal] using
          forgetTerminal_liveTargets htr (by simp [hstatus, OccStatus.terminal])
      refine ⟨(forgetTerminal s).setStatus id OccStatus.dropped, ?_, ?_⟩
      · simp [step?, hf, hstatus]
      · rw [← hs]
        exact setStatus_forget s id OccStatus.dropped
    case some.delivered =>
      have hf : forgetTracked (s.tracked id) = some t := by
        simpa [forgetTerminal] using
          forgetTerminal_liveTargets htr (by simp [hstatus, OccStatus.terminal])
      refine ⟨(match s.endpoints t.target with
        | some e => (forgetTerminal s).updateEndpoint t.target (e.removePending id)
        | none => forgetTerminal s).setStatus id OccStatus.dropped, ?_, ?_⟩
      · simp only [step?, forgetTerminal_tracked, hf, hstatus, forgetTerminal_endpoints]
        rfl
      · rw [← hs]
        cases he : s.endpoints t.target with
        | none => simpa [he, forgetTerminal_endpoints] using setStatus_forget s id .dropped
        | some e => simpa [he, forgetTerminal_endpoints] using
            update_setStatus_forget s t.target (e.removePending id) id .dropped

theorem step_forgetTerminal_deliver {s s' : State} {id : OccId}
    (hs : step? s (.deliver id) = some s') :
    ∃ t, step? (forgetTerminal s) (.deliver id) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  cases htr : s.tracked id with
  | none => simp [step?, htr] at hs
  | some t =>
    cases hstatus : t.status <;>
      simp [step?, htr, hstatus, OccStatus.terminal] at hs
    case some.admitted =>
      have hf : forgetTracked (s.tracked id) = some t := by
        simpa [forgetTerminal] using
          forgetTerminal_liveTargets htr (by simp [hstatus, OccStatus.terminal])
      cases he : s.endpoints t.target with
      | none => simp [step?, htr, hstatus, he] at hs
      | some e =>
        by_cases hacc : e.acceptsDelivery = true
        · simp [step?, htr, hstatus, he, hacc] at hs
          refine ⟨((forgetTerminal s).setStatus id OccStatus.delivered).updateEndpoint
            t.target (e.addPending id), ?_, ?_⟩
          · simp [step?, forgetTerminal_tracked, hf, hstatus, he,
              forgetTerminal_endpoints, hacc]
          · rw [← hs]
            exact setStatus_update_forget s id OccStatus.delivered t.target (e.addPending id)
        · simp [step?, htr, hstatus, he, hacc] at hs

theorem step_forgetTerminal_begin {s s' : State} {addr : Addr} {id : OccId}
    (hs : step? s (.begin addr id) = some s') :
    ∃ t, step? (forgetTerminal s) (.begin addr id) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  cases he : s.endpoints addr with
  | none => simp [step?, he] at hs
  | some e =>
    cases e with
    | inbox accepts status pending => simp [step?, he] at hs
    | actor accepts status localState pending inFlight started =>
      cases htr : s.tracked id with
      | none => simp [step?, he, htr] at hs
      | some t =>
        cases hstatus : t.status <;>
          simp [step?, he, htr, hstatus, OccStatus.terminal] at hs
        case some.actor.some.delivered =>
          rcases hs with ⟨⟨⟨⟨hrun, hinF⟩, hstart⟩, hmem⟩, ⟨htar, htype⟩, hEq⟩
          have hf : forgetTracked (s.tracked id) = some t := by
            simpa [forgetTerminal] using
              forgetTerminal_liveTargets htr (by simp [hstatus, OccStatus.terminal])
          have hf' : forgetTracked (some t) = some t := by simpa [htr] using hf
          refine ⟨((forgetTerminal s).setStatus id OccStatus.selecting).updateEndpoint addr
              (Endpoint.actor accepts status localState (List.filter (fun x => x != id) pending)
                (some id) started), ?_, ?_⟩
          · simp [step?, forgetTerminal_tracked, forgetTerminal_endpoints,
              hf, hf', he, hrun, hinF, hstart, hmem, htar, hstatus, htype]
          · rw [← hEq]
            exact setStatus_update_forget s id OccStatus.selecting addr
              (Endpoint.actor accepts status localState (List.filter (fun x => x != id) pending)
                (some id) started)

theorem step_forgetTerminal_endOk {s s' : State} {addr : Addr} {id : OccId} {localState : Nat} {effects : List Effect}
    (hs : step? s (.endOk addr id localState effects) = some s') :
    ∃ t, step? (forgetTerminal s) (.endOk addr id localState effects) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  cases he : s.endpoints addr with
  | none => simp [step?, he] at hs
  | some e =>
    cases e with
    | inbox accepts status pending => simp [step?, he] at hs
    | actor accepts status localState' pending inFlight started =>
      cases hin : inFlight with
      | none => simp [step?, he, hin] at hs
      | some inFlight =>
        cases htr : s.tracked id with
        | none => simp [step?, he, hin, htr] at hs
        | some t =>
          cases hstatus : t.status <;>
            simp [step?, he, hin, htr, hstatus, OccStatus.terminal] at hs
          case some.actor.some.some.selecting =>
            rcases hs with ⟨hinEq, htype, hEq⟩
            have hf : forgetTracked (s.tracked id) = some t := by
              simpa [forgetTerminal] using
                forgetTerminal_liveTargets htr (by simp [hstatus, OccStatus.terminal])
            have hf' : forgetTracked (some t) = some t := by simpa [htr] using hf
            refine ⟨((forgetTerminal s).updateEndpoint addr
                (Endpoint.actor accepts status localState pending none started)).setStatus id
                OccStatus.consumed, ?_, ?_⟩
            · simp [step?, he, hin, htr, hstatus, hinEq, htype,
                forgetTerminal_endpoints, forgetTerminal_tracked, hf, hf']
            · rw [← hEq]
              exact update_setStatus_forget s addr
                (Endpoint.actor accepts status localState pending none started)
                id OccStatus.consumed

theorem step_forgetTerminal_mismatch {s s' : State} {id : OccId}
    (hs : step? s (.mismatch id) = some s') :
    ∃ t, step? (forgetTerminal s) (.mismatch id) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  cases htr : s.tracked id with
  | none => simp [step?, htr] at hs
  | some t =>
    cases hstatus : t.status <;>
      simp [step?, htr, hstatus, OccStatus.terminal] at hs
    case some.delivered =>
      rcases hs with ⟨htype, hEq⟩
      have hf : forgetTracked (s.tracked id) = some t := by
        simpa [forgetTerminal] using
          forgetTerminal_liveTargets htr (by simp [hstatus, OccStatus.terminal])
      have hf' : forgetTracked (some t) = some t := by simpa [htr] using hf
      cases he : s.endpoints t.target with
      | none =>
        refine ⟨(forgetTerminal s).setStatus id OccStatus.mismatch, ?_, ?_⟩
        · simp [step?, htr, hstatus, htype, he, forgetTerminal_tracked, hf, hf']
        · rw [← hEq]
          simp [he, setStatus_forget]
      | some e =>
        refine ⟨((forgetTerminal s).updateEndpoint t.target (e.removePending id)).setStatus id
            OccStatus.mismatch, ?_, ?_⟩
        · simp [step?, htr, hstatus, htype, he, forgetTerminal_tracked, hf, hf',
            forgetTerminal_endpoints]
        · rw [← hEq]
          simp [he, update_setStatus_forget]

theorem step_forgetTerminal_endPanic {s s' : State} {addr : Addr} {id : OccId}
    (hs : step? s (.endPanic addr id) = some s') :
    ∃ t, step? (forgetTerminal s) (.endPanic addr id) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  cases he : s.endpoints addr with
  | none => simp [step?, he] at hs
  | some e =>
    cases e with
    | inbox accepts status pending => simp [step?, he] at hs
    | actor accepts status localState pending inFlight started =>
      cases hin : inFlight with
      | none => simp [step?, he, hin] at hs
      | some inFlight =>
        cases htr : s.tracked id with
        | none => simp [step?, he, hin, htr] at hs
        | some t =>
          cases hstatus : t.status <;>
            simp [step?, he, hin, htr, hstatus, OccStatus.terminal] at hs
          case some.actor.some.some.selecting =>
            rcases hs with ⟨hinEq, htype, hEq⟩
            have hf : forgetTracked (s.tracked id) = some t := by
              simpa [forgetTerminal] using
                forgetTerminal_liveTargets htr (by simp [hstatus, OccStatus.terminal])
            have hf' : forgetTracked (some t) = some t := by simpa [htr] using hf
            refine ⟨((((forgetTerminal s).retireTargeting addr).updateEndpoint addr
                (Endpoint.actor accepts ActorStatus.poisoned localState [] none started)).setStatus id
                OccStatus.panicConsumed), ?_, ?_⟩
            · simp [step?, he, hin, htr, hstatus, hinEq, htype,
                forgetTerminal_endpoints, forgetTerminal_tracked, hf, hf']
            · rw [← hEq]
              exact retire_update_setStatus_forget s addr addr
                (Endpoint.actor accepts ActorStatus.poisoned localState [] none started)
                id OccStatus.panicConsumed

theorem step_forgetTerminal_recv {s s' : State} {inbox : Addr} {id : OccId}
    (hs : step? s (.recv inbox id) = some s') :
    ∃ t, step? (forgetTerminal s) (.recv inbox id) = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  cases he : s.endpoints inbox with
  | none => simp [step?, he] at hs
  | some e =>
    cases e with
    | actor accepts status localState pending inFlight started => simp [step?, he] at hs
    | inbox accepts status pending =>
      cases htr : s.tracked id with
      | none => simp [step?, he, htr] at hs
      | some t =>
        cases hstatus : t.status <;>
          simp [step?, he, htr, hstatus, OccStatus.terminal] at hs
        case some.inbox.some.delivered =>
          rcases hs with ⟨⟨hopen, hmem⟩, ⟨htar, htype⟩, hEq⟩
          have hf : forgetTracked (s.tracked id) = some t := by
            simpa [forgetTerminal] using
              forgetTerminal_liveTargets htr (by simp [hstatus, OccStatus.terminal])
          have hf' : forgetTracked (some t) = some t := by simpa [htr] using hf
          refine ⟨((forgetTerminal s).updateEndpoint inbox
              (Endpoint.inbox accepts status (List.filter (fun x => x != id) pending))).setStatus id
              OccStatus.consumed, ?_, ?_⟩
          · simp [step?, he, htr, hstatus, hopen, hmem, htar, htype,
              forgetTerminal_endpoints, forgetTerminal_tracked, hf, hf']
          · rw [← hEq]
            exact update_setStatus_forget s inbox
              (Endpoint.inbox accepts status (List.filter (fun x => x != id) pending))
              id OccStatus.consumed

/-- Forgetting terminal entries simulates a step: the step on the forgotten
    state succeeds, and forgetting its result gives the same state as
    forgetting the original result.  The witness may retain terminal entries
    created by the step, which is why the results are related by
    `forgetTerminal` rather than equality. -/
theorem step_forgetTerminal {s s' : State} {e : Event}
    (_wf : WellFormed s) (hs : step? s e = some s') :
    ∃ t, step? (forgetTerminal s) e = some t ∧
      forgetTerminal t = forgetTerminal s' := by
  cases e with
  | spawn addr accepts => exact step_forgetTerminal_spawn hs
  | newInbox addr accepts => exact step_forgetTerminal_newInbox hs
  | admit id target msg => exact step_forgetTerminal_admit hs
  | drop id => exact step_forgetTerminal_drop hs
  | deliver id => exact step_forgetTerminal_deliver hs
  | start addr => exact step_forgetTerminal_start hs
  | begin addr id => exact step_forgetTerminal_begin hs
  | endOk addr id localState effects => exact step_forgetTerminal_endOk hs
  | endPanic addr id => exact step_forgetTerminal_endPanic hs
  | mismatch id => exact step_forgetTerminal_mismatch hs
  | recv inbox id => exact step_forgetTerminal_recv hs
  | closeInbox inbox => exact step_forgetTerminal_closeInbox hs
  | stop addr => exact step_forgetTerminal_stop hs
  | cleanup addr => exact step_forgetTerminal_cleanup hs
  | suspend addr => exact step_forgetTerminal_suspend hs
  | resume addr => exact step_forgetTerminal_resume hs

end ActorCore

