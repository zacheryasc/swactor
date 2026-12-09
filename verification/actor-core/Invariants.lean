import Properties

set_option warningAsError true

namespace ActorCore

theorem setStatus_terminal {s : State} {id : OccId} {st : OccStatus} {t : Tracked}
    (h : s.tracked id = some t) (ht : t.status.terminal = true) :
    (s.setStatus id st).tracked id = some t := by
  simp [State.setStatus, h, ht]

theorem setStatus_other {s : State} {x id : OccId} {st : OccStatus}
    (hx : x ≠ id) : (s.setStatus x st).tracked id = s.tracked id := by
  simp only [State.setStatus]
  split
  · rename_i u hu
    split
    · rfl
    · simp [State.setTracked, Ne.symm hx]
  · rfl

theorem setStatusIfNonterminal_terminal {s : State} {id x : OccId} {st : OccStatus}
    {t : Tracked} (h : s.tracked id = some t) (ht : t.status.terminal = true) :
    (s.setStatusIfNonterminal x st).tracked id = some t := by
  by_cases hx : x = id
  · subst x
    simp [State.setStatusIfNonterminal, h, ht]
  · simp only [State.setStatusIfNonterminal]
    split
    · rename_i u hu
      split
      · assumption
      · rw [setStatus_other hx]
        assumption
    · assumption

theorem setTracked_other {s : State} {x id : OccId} {t : Tracked} (hx : x ≠ id) :
    (s.setTracked x t).tracked id = s.tracked id := by
  simp [State.setTracked, Ne.symm hx]

@[simp] theorem dropIds_terminal {s : State} {ids : List OccId} {id : OccId} {t : Tracked}
    (h : s.tracked id = some t) (ht : t.status.terminal = true) :
    (s.dropIds ids).tracked id = some t := by
  induction ids generalizing s with
  | nil => simpa [State.dropIds]
  | cons x xs ih =>
    simp only [State.dropIds, List.foldl]
    apply ih
    exact setStatusIfNonterminal_terminal h ht

@[simp] theorem retireTargeting_terminal {s : State} {a : Addr} {id : OccId} {t : Tracked}
    (h : s.tracked id = some t) (ht : t.status.terminal = true) :
    (s.retireTargeting a).tracked id = some t := by
  unfold State.retireTargeting
  apply dropIds_terminal
  · unfold State.clearPending
    split <;> simpa [State.updateEndpoint] using h
  · exact ht

@[simp] theorem setStatus_terminal_preserved {s : State} {x id : OccId}
    {st : OccStatus} {t : Tracked}
    (ht : s.tracked id = some t) (hterm : t.status.terminal = true) :
    (s.setStatus x st).tracked id = some t := by
  by_cases hx : x = id
  · subst x
    exact setStatus_terminal ht hterm
  · rw [setStatus_other hx]
    exact ht

@[simp] theorem setTracked_terminal_preserved {s : State} {x id : OccId}
    {t' t : Tracked}
    (hfresh : s.tracked x = none) (ht : s.tracked id = some t)
    (_hterm : t.status.terminal = true) :
    (s.setTracked x t').tracked id = some t := by
  by_cases hx : x = id
  · subst x
    rw [hfresh] at ht
    contradiction
  · rw [setTracked_other hx]
    exact ht

@[simp] theorem updateEndpoint_tracked (s : State) (a : Addr) (e : Endpoint) (id : OccId) :
    (s.updateEndpoint a e).tracked id = s.tracked id := by
  simp [State.updateEndpoint]

@[simp] theorem removeEndpoint_tracked (s : State) (a : Addr) (id : OccId) :
    (s.removeEndpoint a).tracked id = s.tracked id := by
  simp [State.removeEndpoint]

@[simp] theorem setNextAddr_tracked (s : State) (n : Nat) (id : OccId) :
    (s.setNextAddr n).tracked id = s.tracked id := by
  simp [State.setNextAddr]

@[simp] theorem setNextOcc_tracked (s : State) (n : Nat) (id : OccId) :
    (s.setNextOcc n).tracked id = s.tracked id := by
  simp [State.setNextOcc]

@[simp] theorem addEndpoint_tracked (s : State) (a : Addr) (e : Endpoint) (id : OccId) :
    (s.addEndpoint a e).tracked id = s.tracked id := by
  simp [State.addEndpoint]

@[simp] theorem clearPending_tracked (s : State) (a : Addr) (id : OccId) :
    (s.clearPending a).tracked id = s.tracked id := by
  simp only [State.clearPending]
  split <;> simp

@[simp] theorem dropAndClearPending_tracked (s : State) (a : Addr) (id : OccId) :
    (s.dropAndClearPending a).tracked id = (s.dropIds (s.pendingOf a)).tracked id := by
  simp [State.dropAndClearPending]

@[simp] theorem setNextAddr_nextAddr (s : State) (n : Nat) : (s.setNextAddr n).nextAddr = n := rfl
@[simp] theorem setNextAddr_endpoints (s : State) (n : Nat) : (s.setNextAddr n).endpoints = s.endpoints := rfl
@[simp] theorem setNextAddr_nextOcc (s : State) (n : Nat) : (s.setNextAddr n).nextOcc = s.nextOcc := rfl
@[simp] theorem setNextOcc_nextOcc (s : State) (n : Nat) : (s.setNextOcc n).nextOcc = n := rfl
@[simp] theorem setNextOcc_endpoints (s : State) (n : Nat) : (s.setNextOcc n).endpoints = s.endpoints := rfl
@[simp] theorem setNextOcc_nextAddr (s : State) (n : Nat) : (s.setNextOcc n).nextAddr = s.nextAddr := rfl

@[simp] theorem updateEndpoint_self (s : State) (a : Addr) (e : Endpoint) :
    (s.updateEndpoint a e).endpoints a = some e := by
  simp [State.updateEndpoint]

@[simp] theorem updateEndpoint_other (s : State) (a x : Addr) (e : Endpoint) (h : x ≠ a) :
    (s.updateEndpoint a e).endpoints x = s.endpoints x := by
  simp [State.updateEndpoint, h]

@[simp] theorem addEndpoint_self (s : State) (a : Addr) (e : Endpoint) :
    (s.addEndpoint a e).endpoints a = some e := by
  simp [State.addEndpoint, State.updateEndpoint]

@[simp] theorem addEndpoint_other (s : State) (a x : Addr) (e : Endpoint) (h : x ≠ a) :
    (s.addEndpoint a e).endpoints x = s.endpoints x := by
  simp [State.addEndpoint, State.updateEndpoint, h]

@[simp] theorem removeEndpoint_self (s : State) (a : Addr) :
    (s.removeEndpoint a).endpoints a = none := by
  simp [State.removeEndpoint]

@[simp] theorem removeEndpoint_other (s : State) (a x : Addr) (h : x ≠ a) :
    (s.removeEndpoint a).endpoints x = s.endpoints x := by
  simp [State.removeEndpoint, h]

@[simp] theorem setTracked_endpoints (s : State) (id : OccId) (t : Tracked) :
    (s.setTracked id t).endpoints = s.endpoints := rfl
@[simp] theorem setTracked_nextAddr (s : State) (id : OccId) (t : Tracked) :
    (s.setTracked id t).nextAddr = s.nextAddr := rfl
@[simp] theorem setTracked_nextOcc (s : State) (id : OccId) (t : Tracked) :
    (s.setTracked id t).nextOcc = s.nextOcc := rfl

@[simp] theorem setStatus_nextAddr (s : State) (id : OccId) (st : OccStatus) :
    (s.setStatus id st).nextAddr = s.nextAddr := by
  simp only [State.setStatus]
  split
  · split <;> simp
  · simp

@[simp] theorem setStatus_nextOcc (s : State) (id : OccId) (st : OccStatus) :
    (s.setStatus id st).nextOcc = s.nextOcc := by
  simp only [State.setStatus]
  split
  · split <;> simp
  · simp

@[simp] theorem setStatusIfNonterminal_endpoints (s : State) (id : OccId) (st : OccStatus) :
    (s.setStatusIfNonterminal id st).endpoints = s.endpoints := by
  simp only [State.setStatusIfNonterminal]
  split
  · split <;> simp
  · simp

@[simp] theorem setStatusIfNonterminal_nextAddr (s : State) (id : OccId) (st : OccStatus) :
    (s.setStatusIfNonterminal id st).nextAddr = s.nextAddr := by
  simp only [State.setStatusIfNonterminal]
  split
  · split <;> simp
  · simp

@[simp] theorem setStatusIfNonterminal_nextOcc (s : State) (id : OccId) (st : OccStatus) :
    (s.setStatusIfNonterminal id st).nextOcc = s.nextOcc := by
  simp only [State.setStatusIfNonterminal]
  split
  · split <;> simp
  · simp

@[simp] theorem clearPending_endpoints_self (s : State) (a : Addr) :
    (s.clearPending a).endpoints a =
      (match s.endpoints a with
       | some e => some (e.withPending [])
       | none => none) := by
  simp only [State.clearPending]
  split <;> simp_all

@[simp] theorem clearPending_endpoints_other (s : State) (a x : Addr) (h : x ≠ a) :
    (s.clearPending a).endpoints x = s.endpoints x := by
  simp only [State.clearPending]
  split <;> simp_all

@[simp] theorem dropIds_cons (s : State) (x : OccId) (xs : List OccId) :
    s.dropIds (x :: xs) = (s.setStatusIfNonterminal x .dropped).dropIds xs := by
  simp [State.dropIds, List.foldl]

@[simp] theorem dropIds_endpoints (s : State) (ids : List OccId) :
    (s.dropIds ids).endpoints = s.endpoints := by
  induction ids generalizing s with
  | nil => simp [State.dropIds]
  | cons x xs ih =>
    rw [dropIds_cons, ih]
    simp

/-- Terminal occurrence statuses are never changed by any transition. -/
theorem step_terminal {s s' : State} {e : Event} {id : OccId} {t : Tracked}
    (hs : step? s e = some s') (ht : s.tracked id = some t)
    (hterm : t.status.terminal = true) :
    s'.tracked id = some t := by
  cases e <;> simp only [step?] at hs
  all_goals
    repeat' (split at hs <;> try contradiction)
    all_goals
      have hEq := Option.some.inj hs
      subst s'
      simp_all
      try grind

theorem consumed_stable {s s' : State} {e : Event} {id : OccId} {t : Tracked}
    (hs : step? s e = some s') (ht : s.tracked id = some t)
    (hstatus : t.status = .consumed) :
    s'.tracked id = some t := by
  apply step_terminal hs ht
  simp [hstatus, OccStatus.terminal]

theorem panicConsumed_stable {s s' : State} {e : Event} {id : OccId} {t : Tracked}
    (hs : step? s e = some s') (ht : s.tracked id = some t)
    (hstatus : t.status = .panicConsumed) :
    s'.tracked id = some t := by
  apply step_terminal hs ht
  simp [hstatus, OccStatus.terminal]

/-- A finite sequence of legal model transitions. -/
inductive Trace : State → List Event → State → Prop where
  | nil : Trace s [] s
  | cons : Trace s events middle → step? middle event = some after →
      Trace s (events ++ [event]) after

/-- Terminal occurrence statuses persist across every legal trace. -/
theorem Trace.terminal_stable {s s' : State} {events : List Event}
    (tr : Trace s events s') :
    ∀ {id : OccId} {t : Tracked}, s.tracked id = some t →
      t.status.terminal = true → s'.tracked id = some t := by
  induction tr with
  | nil =>
    intro id t ht _
    exact ht
  | cons _ step ih =>
    intro id t ht hterm
    exact step_terminal step (ih ht hterm) hterm

structure WellFormed (s : State) : Prop where
  addr_lt_next : ∀ {a e}, s.endpoints a = some e → a < s.nextAddr
  occ_lt_next : ∀ {id t}, s.tracked id = some t → id < s.nextOcc
  pending_tracked : ∀ {a e id}, s.endpoints a = some e → id ∈ Endpoint.pending e →
    ∃ t, s.tracked id = some t ∧ t.target = a ∧ t.status = .delivered
  inFlight_tracked : ∀ {a e id}, s.endpoints a = some e → Endpoint.inFlight e = some id →
    ∃ t, s.tracked id = some t ∧ t.target = a ∧ t.status = .selecting ∧ t.typeOk = true
  pending_nodup : ∀ {a e}, s.endpoints a = some e → (Endpoint.pending e).Nodup
  inFlight_not_pending : ∀ {a e id}, s.endpoints a = some e → Endpoint.inFlight e = some id →
    id ∉ Endpoint.pending e

theorem admitted_not_mem_pending {s : State} (wf : WellFormed s) {id : OccId} {t : Tracked}
    (ht : s.tracked id = some t) (hstatus : t.status = .admitted) :
    ∀ {a e}, s.endpoints a = some e → id ∉ Endpoint.pending e := by
  intro a e he hmem
  rcases wf.pending_tracked he hmem with ⟨t', ht', _, hst'⟩
  rw [ht] at ht'
  injection ht' with hEq
  rw [← hEq, hstatus] at hst'
  contradiction

end ActorCore
