import Invariants

set_option warningAsError true

namespace ActorCore

namespace Endpoint

@[simp] theorem withPending_pending (e : Endpoint) (p : List OccId) :
    (e.withPending p).pending = p := by cases e <;> rfl

@[simp] theorem withPending_inFlight (e : Endpoint) (p : List OccId) :
    (e.withPending p).inFlight = e.inFlight := by cases e <;> rfl

@[simp] theorem withPending_started (e : Endpoint) (p : List OccId) :
    (e.withPending p).started = e.started := by cases e <;> rfl

@[simp] theorem withPending_accepts (e : Endpoint) (p : List OccId) :
    (e.withPending p).accepts = e.accepts := by cases e <;> rfl

@[simp] theorem addPending_pending (e : Endpoint) (id : OccId) :
    (e.addPending id).pending = e.pending ++ [id] := by cases e <;> rfl

@[simp] theorem addPending_inFlight (e : Endpoint) (id : OccId) :
    (e.addPending id).inFlight = e.inFlight := by cases e <;> rfl

@[simp] theorem removePending_pending (e : Endpoint) (id : OccId) :
    (e.removePending id).pending = e.pending.filter (fun x => x != id) := by
  cases e <;> rfl

@[simp] theorem removePending_inFlight (e : Endpoint) (id : OccId) :
    (e.removePending id).inFlight = e.inFlight := by cases e <;> rfl

@[simp] theorem removePending_accepts (e : Endpoint) (id : OccId) :
    (e.removePending id).accepts = e.accepts := by cases e <;> rfl

@[simp] theorem withInFlight_pending (e : Endpoint) (f : Option OccId) :
    (e.withInFlight f).pending = e.pending := by cases e <;> rfl

@[simp] theorem withInFlight_actor_inFlight (t : TypeTag) (s : ActorStatus)
    (l : Nat) (p : List OccId) (started : Bool) (f : Option OccId) :
    ((Endpoint.actor t s l p none started).withInFlight f).inFlight = f := rfl

@[simp] theorem withActorStatus_pending (e : Endpoint) (s : ActorStatus) :
    (e.withActorStatus s).pending = e.pending := by cases e <;> rfl

@[simp] theorem withActorStatus_inFlight (e : Endpoint) (s : ActorStatus) :
    (e.withActorStatus s).inFlight = e.inFlight := by cases e <;> rfl

@[simp] theorem withActorStatus_started (e : Endpoint) (s : ActorStatus) :
    (e.withActorStatus s).started = e.started := by cases e <;> rfl

@[simp] theorem withLocal_pending (e : Endpoint) (l : Nat) :
    (e.withLocal l).pending = e.pending := by cases e <;> rfl

@[simp] theorem withLocal_inFlight (e : Endpoint) (l : Nat) :
    (e.withLocal l).inFlight = e.inFlight := by cases e <;> rfl

@[simp] theorem withInboxStatus_pending (e : Endpoint) (s : InboxStatus) :
    (e.withInboxStatus s).pending = e.pending := by cases e <;> rfl

@[simp] theorem withInboxStatus_inFlight (e : Endpoint) (s : InboxStatus) :
    (e.withInboxStatus s).inFlight = e.inFlight := by cases e <;> rfl

@[simp] theorem mem_removePending {e : Endpoint} {id x : OccId} :
    x ∈ (e.removePending id).pending ↔ x ∈ e.pending ∧ x ≠ id := by
  cases e <;> simp [Endpoint.removePending, List.mem_filter]

@[simp] theorem nodup_removePending {e : Endpoint} {id : OccId}
    (h : e.pending.Nodup) : (e.removePending id).pending.Nodup := by
  cases e <;> simpa [Endpoint.removePending, List.Nodup] using h.filter (fun x => x != id)

end Endpoint

namespace State

@[simp] theorem pendingOf_updateEndpoint_self (s : State) (a : Addr) (e : Endpoint) :
    (s.updateEndpoint a e).pendingOf a = e.pending := by
  simp [State.pendingOf, State.updateEndpoint]

@[simp] theorem pendingOf_updateEndpoint_other (s : State) (a x : Addr) (e : Endpoint)
    (h : x ≠ a) : (s.updateEndpoint a e).pendingOf x = s.pendingOf x := by
  simp [State.pendingOf, State.updateEndpoint, h]

@[simp] theorem pendingOf_addEndpoint_self (s : State) (a : Addr) (e : Endpoint) :
    (s.addEndpoint a e).pendingOf a = e.pending := by
  simp [State.addEndpoint]

@[simp] theorem pendingOf_addEndpoint_other (s : State) (a x : Addr) (e : Endpoint)
    (h : x ≠ a) : (s.addEndpoint a e).pendingOf x = s.pendingOf x := by
  simp [State.addEndpoint, h]

@[simp] theorem pendingOf_removeEndpoint_self (s : State) (a : Addr) :
    (s.removeEndpoint a).pendingOf a = [] := by
  simp [State.pendingOf, State.removeEndpoint]

@[simp] theorem pendingOf_removeEndpoint_other (s : State) (a x : Addr)
    (h : x ≠ a) : (s.removeEndpoint a).pendingOf x = s.pendingOf x := by
  simp [State.pendingOf, State.removeEndpoint, h]

@[simp] theorem pendingOf_clearPending_self (s : State) (a : Addr) :
    (s.clearPending a).pendingOf a = [] := by
  unfold State.clearPending
  split
  · rename_i e he
    simp [State.pendingOf, State.updateEndpoint]
  · rename_i he
    simp [State.pendingOf, he]

@[simp] theorem pendingOf_clearPending_other (s : State) (a x : Addr) (h : x ≠ a) :
    (s.clearPending a).pendingOf x = s.pendingOf x := by
  unfold State.clearPending
  split
  · rename_i e he
    simp [State.pendingOf, State.updateEndpoint, h]
  · rename_i he
    rfl

@[simp] theorem dropIds_pendingOf (s : State) (ids : List OccId) (a : Addr) :
    (s.dropIds ids).pendingOf a = s.pendingOf a := by
  simp [State.pendingOf, dropIds_endpoints]

@[simp] theorem pendingOf_dropAndClearPending_self (s : State) (a : Addr) :
    (s.dropAndClearPending a).pendingOf a = [] := by
  simp [State.dropAndClearPending]

@[simp] theorem pendingOf_dropAndClearPending_other (s : State) (a x : Addr)
    (h : x ≠ a) : (s.dropAndClearPending a).pendingOf x = s.pendingOf x := by
  simp [State.dropAndClearPending, h]

@[simp] theorem setStatus_tracked_self_nonterminal (s : State) (id : OccId)
    (st : OccStatus) (t : Tracked) (h : s.tracked id = some t)
    (ht : t.status.terminal = false) :
    (s.setStatus id st).tracked id = some { t with status := st } := by
  simp [State.setStatus, h, ht, State.setTracked]

@[simp] theorem setStatus_tracked_self_terminal (s : State) (id : OccId)
    (st : OccStatus) (t : Tracked) (h : s.tracked id = some t)
    (ht : t.status.terminal = true) :
    (s.setStatus id st).tracked id = some t := by
  simp [State.setStatus, h, ht]

@[simp] theorem setStatusIfNonterminal_tracked_self_nonterminal (s : State) (id : OccId)
    (st : OccStatus) (t : Tracked) (h : s.tracked id = some t)
    (ht : t.status.terminal = false) :
    (s.setStatusIfNonterminal id st).tracked id = some { t with status := st } := by
  simp [State.setStatusIfNonterminal, h, ht, State.setStatus, State.setTracked]

@[simp] theorem setStatusIfNonterminal_tracked_self_terminal (s : State) (id : OccId)
    (st : OccStatus) (t : Tracked) (h : s.tracked id = some t)
    (ht : t.status.terminal = true) :
    (s.setStatusIfNonterminal id st).tracked id = some t := by
  simp [State.setStatusIfNonterminal, h, ht]

@[simp] theorem setTracked_tracked_self (s : State) (id : OccId) (t : Tracked) :
    (s.setTracked id t).tracked id = some t := by
  simp [State.setTracked]

@[simp] theorem setTracked_pendingOf (s : State) (id : OccId) (t : Tracked) (a : Addr) :
    (s.setTracked id t).pendingOf a = s.pendingOf a := by
  simp [State.pendingOf]

end State

end ActorCore

namespace ActorCore

@[simp] theorem addPending_nodup {e : Endpoint} {id : OccId}
    (h : e.pending.Nodup) (hid : id ∉ e.pending) :
    (e.addPending id).pending.Nodup := by
  cases e <;>
    rw [Endpoint.addPending_pending] <;>
    refine List.nodup_append.mpr ⟨h, by simp, ?_⟩
  all_goals
    intro a ha b hb
    simp at hb
    subst b
    intro hEq
    exact hid (hEq ▸ ha)

@[simp] theorem mem_addPending {e : Endpoint} {id x : OccId} :
    x ∈ (e.addPending id).pending ↔ x ∈ e.pending ∨ x = id := by
  cases e <;> simp [Endpoint.addPending]

theorem not_inFlight_of_admitted {s : State} {a : Addr} {e : Endpoint}
    {id : OccId} {t : Tracked} (wf : WellFormed s)
    (he : s.endpoints a = some e) (ht : s.tracked id = some t)
    (hstatus : t.status = .admitted) :
    Endpoint.inFlight e ≠ some id := by
  intro hin
  rcases wf.inFlight_tracked he hin with ⟨t', ht', _, hsel, _⟩
  rw [ht] at ht'
  injection ht' with hEq
  rw [← hEq, hstatus] at hsel
  contradiction

theorem not_mem_pending_of_admitted' {s : State} {a : Addr} {e : Endpoint}
    {id : OccId} {t : Tracked} (wf : WellFormed s)
    (he : s.endpoints a = some e) (ht : s.tracked id = some t)
    (hstatus : t.status = .admitted) :
    id ∉ Endpoint.pending e :=
  admitted_not_mem_pending wf ht hstatus he

end ActorCore

namespace ActorCore

theorem setStatus_tracked_exists {s : State} {id : OccId} {st : OccStatus}
    {x : OccId} {t : Tracked} (h : (s.setStatus id st).tracked x = some t) :
    ∃ t0, s.tracked x = some t0 := by
  by_cases hx : x = id
  · subst x
    cases hpre : s.tracked id with
    | none => simp [State.setStatus, hpre] at h
    | some t0 => exact ⟨t0, rfl⟩
  · rw [setStatus_other (s := s) (x := id) (id := x) (st := st) (Ne.symm hx)] at h
    exact ⟨t, h⟩

theorem setStatus_wf {s : State} {id : OccId} {st : OccStatus}
    (wf : WellFormed s)
    (hnotp : ∀ {a e}, s.endpoints a = some e → id ∉ Endpoint.pending e)
    (hnotf : ∀ {a e}, s.endpoints a = some e → Endpoint.inFlight e ≠ some id) :
    WellFormed (s.setStatus id st) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro a e he
    rw [setStatus_endpoints] at he
    rw [setStatus_nextAddr]
    exact wf.addr_lt_next he
  · intro x t ht
    rcases setStatus_tracked_exists ht with ⟨t0, ht0⟩
    rw [setStatus_nextOcc]
    exact wf.occ_lt_next ht0
  · intro a e x he hmem
    rw [setStatus_endpoints] at he
    have hx : x ≠ id := by
      intro hEq
      subst x
      exact hnotp he hmem
    rcases wf.pending_tracked he hmem with ⟨t0, ht0, htarget, hstatus⟩
    refine ⟨t0, ?_, htarget, hstatus⟩
    rw [setStatus_other (s := s) (x := id) (id := x) (st := st) (Ne.symm hx)]
    exact ht0
  · intro a e x he hin
    rw [setStatus_endpoints] at he
    have hx : x ≠ id := by
      intro hEq
      subst x
      exact hnotf he hin
    rcases wf.inFlight_tracked he hin with ⟨t0, ht0, htarget, hstatus, htype⟩
    refine ⟨t0, ?_, htarget, hstatus, htype⟩
    rw [setStatus_other (s := s) (x := id) (id := x) (st := st) (Ne.symm hx)]
    exact ht0
  · intro a e he
    rw [setStatus_endpoints] at he
    exact wf.pending_nodup he
  · intro a e x he hin hmem
    rw [setStatus_endpoints] at he
    exact wf.inFlight_not_pending he hin hmem

theorem not_mem_pending_of_target {s : State} {id : OccId} {t : Tracked}
    {target : Addr} (wf : WellFormed s) (ht : s.tracked id = some t)
    (htarget : t.target = target) :
    ∀ {a e}, s.endpoints a = some e → a ≠ target → id ∉ Endpoint.pending e := by
  intro a e he hne hmem
  rcases wf.pending_tracked he hmem with ⟨t', ht', htarget', _⟩
  rw [ht] at ht'
  injection ht' with hEq
  rw [← hEq] at htarget'
  have : target = a := by rw [← htarget, htarget']
  exact hne this.symm

theorem not_inFlight_of_target {s : State} {id : OccId} {t : Tracked}
    {target : Addr} (wf : WellFormed s) (ht : s.tracked id = some t)
    (htarget : t.target = target) :
    ∀ {a e}, s.endpoints a = some e → a ≠ target → Endpoint.inFlight e ≠ some id := by
  intro a e he hne hin
  rcases wf.inFlight_tracked he hin with ⟨t', ht', htarget', _, _⟩
  rw [ht] at ht'
  injection ht' with hEq
  rw [← hEq] at htarget'
  have : target = a := by rw [← htarget, htarget']
  exact hne this.symm

end ActorCore

namespace ActorCore

theorem setStatusIfNonterminal_other {s : State} {x id : OccId} {st : OccStatus}
    (hx : x ≠ id) : (s.setStatusIfNonterminal x st).tracked id = s.tracked id := by
  unfold State.setStatusIfNonterminal
  split
  · rename_i t ht
    split
    · rfl
    · exact setStatus_other hx
  · rfl

theorem setStatusIfNonterminal_tracked_exists {s : State} {x : OccId} {st : OccStatus}
    {id : OccId} {t : Tracked}
    (h : (s.setStatusIfNonterminal x st).tracked id = some t) :
    ∃ t0, s.tracked id = some t0 := by
  by_cases hx : x = id
  · subst x
    unfold State.setStatusIfNonterminal at h
    split at h
    · rename_i t0 ht
      split at h
      · exact ⟨t0, ht⟩
      · exact setStatus_tracked_exists h
    · exact ⟨t, h⟩
  · rw [setStatusIfNonterminal_other (s := s) (x := x) (id := id) (st := st) hx] at h
    exact ⟨t, h⟩

@[simp] theorem dropIds_nextAddr (s : State) (ids : List OccId) :
    (s.dropIds ids).nextAddr = s.nextAddr := by
  induction ids generalizing s with
  | nil => rfl
  | cons x xs ih =>
    rw [dropIds_cons, ih, setStatusIfNonterminal_nextAddr]

@[simp] theorem dropIds_nextOcc (s : State) (ids : List OccId) :
    (s.dropIds ids).nextOcc = s.nextOcc := by
  induction ids generalizing s with
  | nil => rfl
  | cons x xs ih =>
    rw [dropIds_cons, ih, setStatusIfNonterminal_nextOcc]

theorem dropIds_tracked_exists {s : State} {ids : List OccId} {id : OccId} {t : Tracked}
    (h : (s.dropIds ids).tracked id = some t) :
    ∃ t0, s.tracked id = some t0 := by
  induction ids generalizing s with
  | nil => exact ⟨t, h⟩
  | cons x xs ih =>
    rw [dropIds_cons] at h
    rcases ih (s := s.setStatusIfNonterminal x OccStatus.dropped) h with ⟨t0, ht0⟩
    exact setStatusIfNonterminal_tracked_exists ht0

theorem dropIds_tracked_of_not_mem {s : State} {ids : List OccId} {id : OccId}
    (h : id ∉ ids) : (s.dropIds ids).tracked id = s.tracked id := by
  induction ids generalizing s with
  | nil => rfl
  | cons x xs ih =>
    rw [dropIds_cons]
    have hx : id ≠ x := by
      intro hEq
      subst id
      exact h (by simp)
    have hxs : id ∉ xs := by
      intro hmem
      exact h (by simp [hmem])
    rw [ih (s := s.setStatusIfNonterminal x OccStatus.dropped) hxs]
    exact setStatusIfNonterminal_other (Ne.symm hx)

end ActorCore

namespace ActorCore

theorem not_inFlight_of_delivered {s : State} {a : Addr} {e : Endpoint}
    {id : OccId} {t : Tracked} (wf : WellFormed s)
    (he : s.endpoints a = some e) (ht : s.tracked id = some t)
    (hstatus : t.status = .delivered) :
    Endpoint.inFlight e ≠ some id := by
  intro hin
  rcases wf.inFlight_tracked he hin with ⟨t', ht', _, hsel, _⟩
  rw [ht] at ht'
  injection ht' with hEq
  rw [← hEq, hstatus] at hsel
  contradiction

end ActorCore

namespace ActorCore

@[simp] theorem clearPending_nextAddr (s : State) (a : Addr) :
    (s.clearPending a).nextAddr = s.nextAddr := by
  unfold State.clearPending
  split <;> rfl

@[simp] theorem clearPending_nextOcc (s : State) (a : Addr) :
    (s.clearPending a).nextOcc = s.nextOcc := by
  unfold State.clearPending
  split <;> rfl

@[simp] theorem dropAndClearPending_nextAddr (s : State) (a : Addr) :
    (s.dropAndClearPending a).nextAddr = s.nextAddr := by
  simp [State.dropAndClearPending]

@[simp] theorem dropAndClearPending_nextOcc (s : State) (a : Addr) :
    (s.dropAndClearPending a).nextOcc = s.nextOcc := by
  simp [State.dropAndClearPending]

end ActorCore

namespace ActorCore

/-- Version-neutral replacement for the deprecated `if_neg`. -/
theorem if_neg_compat {α : Type u} {c : Prop} [Decidable c] {a b : α}
    (h : ¬ c) : (if c then a else b) = b := by
  simp [h]

/-- Version-neutral replacement for the deprecated `if_pos`. -/
theorem if_pos_compat {α : Type u} {c : Prop} [Decidable c] {a b : α}
    (h : c) : (if c then a else b) = a := by
  simp [h]

end ActorCore
