import Represent
import WFHelpers

set_option warningAsError true

/-!
# Pending-set order irrelevance

`sortPending` canonicalizes the pending queue of every endpoint by sorting it
with `sortIds`.  `PendingPerm` relates two states whose endpoints agree up to a
permutation of their pending lists.  The main result is `step_sortPending`:
any legal step from `s` can be matched by a legal step from `sortPending s`,
landing in a state related to `sortPending s'` by `PendingPerm`.
-/

namespace ActorCore

/-- Sort every endpoint's pending queue. -/
def sortPending (s : State) : State :=
  { s with
    endpoints := fun a =>
      (s.endpoints a).map (fun e => e.withPending (sortIds e.pending)) }

/-- Endpoints are equal once both pending queues are discarded, and their
    pending queues are permutations of one another. -/
structure EndpointPerm (e e' : Endpoint) : Prop where
  shape : e.withPending [] = e'.withPending []
  perm : e.pending.Perm e'.pending

/-- States agree on tracked occurrences, counters, and endpoints up to a
    permutation of each pending queue. -/
structure PendingPerm (s t : State) : Prop where
  tracked_eq : s.tracked = t.tracked
  nextAddr_eq : s.nextAddr = t.nextAddr
  nextOcc_eq : s.nextOcc = t.nextOcc
  endpoints_rel : ∀ a,
    match s.endpoints a, t.endpoints a with
    | none, none => True
    | some e, some e' => EndpointPerm e e'
    | _, _ => False

namespace Endpoint

@[simp] theorem withPending_withPending (e : Endpoint) (p q : List OccId) :
    (e.withPending p).withPending q = e.withPending q := by
  cases e <;> rfl

theorem withPending_self (e : Endpoint) : e.withPending e.pending = e := by
  cases e <;> rfl

theorem withPending_nil_eq (e e' : Endpoint)
    (h : e.withPending [] = e'.withPending []) (p : List OccId) :
    e.withPending p = e'.withPending p := by
  cases e <;> cases e' <;> simp_all [withPending]

@[simp] theorem acceptsDelivery_withPending (e : Endpoint) (p : List OccId) :
    (e.withPending p).acceptsDelivery = e.acceptsDelivery := by
  cases e <;> rfl

end Endpoint

namespace EndpointPerm

theorem refl (e : Endpoint) : EndpointPerm e e :=
  ⟨rfl, List.Perm.refl _⟩

theorem symm {e e' : Endpoint} (h : EndpointPerm e e') : EndpointPerm e' e :=
  ⟨h.shape.symm, h.perm.symm⟩

theorem trans {e e' e'' : Endpoint} (h₁ : EndpointPerm e e')
    (h₂ : EndpointPerm e' e'') : EndpointPerm e e'' :=
  ⟨h₁.shape.trans h₂.shape, h₁.perm.trans h₂.perm⟩

theorem inFlight_eq {e e' : Endpoint} (h : EndpointPerm e e') :
    e.inFlight = e'.inFlight := by
  have := congrArg Endpoint.inFlight h.shape
  simpa using this

theorem pending_mem_iff {e e' : Endpoint} (h : EndpointPerm e e') {id : OccId} :
    id ∈ e.pending ↔ id ∈ e'.pending :=
  h.perm.mem_iff

theorem nodup {e e' : Endpoint} (h : EndpointPerm e e') (he : e.pending.Nodup) :
    e'.pending.Nodup :=
  h.perm.nodup he

end EndpointPerm

/-- `sortIds` only permutes a list. -/
theorem insertId_perm (id : OccId) (ids : List OccId) :
    List.Perm (insertId id ids) (id :: ids) := by
  induction ids with
  | nil => simp [insertId]
  | cons x xs ih =>
    unfold insertId
    split
    · exact List.Perm.refl _
    · exact (List.Perm.cons x ih).trans (List.Perm.swap id x xs)

theorem sortIds_perm (ids : List OccId) : List.Perm (sortIds ids) ids := by
  induction ids with
  | nil => simp [sortIds]
  | cons x xs ih =>
    change List.Perm (insertId x (sortIds xs)) (x :: xs)
    exact (insertId_perm x (sortIds xs)).trans (List.Perm.cons x ih)

theorem sortIds_append_singleton_perm (ids : List OccId) (id : OccId) :
    (sortIds ids ++ [id]).Perm (sortIds (ids ++ [id])) :=
  ((sortIds_perm ids).append (List.Perm.refl _)).trans
    (sortIds_perm (ids ++ [id])).symm

theorem sortIds_filter_perm (ids : List OccId) (f : OccId → Bool) :
    ((sortIds ids).filter f).Perm (sortIds (ids.filter f)) :=
  ((sortIds_perm ids).filter f).trans (sortIds_perm (ids.filter f)).symm

@[simp] theorem sortPending_tracked (s : State) : (sortPending s).tracked = s.tracked := rfl
@[simp] theorem sortPending_nextAddr (s : State) : (sortPending s).nextAddr = s.nextAddr := rfl
@[simp] theorem sortPending_nextOcc (s : State) : (sortPending s).nextOcc = s.nextOcc := rfl

theorem sortPending_endpoints (s : State) (a : Addr) :
    (sortPending s).endpoints a =
      (s.endpoints a).map (fun e => e.withPending (sortIds e.pending)) := rfl

/-- `sortPending` relates to the original state by `PendingPerm`. -/
theorem sortPending_pendingPerm (s : State) : PendingPerm (sortPending s) s := by
  refine ⟨rfl, rfl, rfl, ?_⟩
  intro a
  cases h : s.endpoints a with
  | none => simp [sortPending, h]
  | some e =>
    simp only [sortPending_endpoints, h, Option.map_some]
    exact ⟨by simp, by simpa using sortIds_perm e.pending⟩

namespace PendingPerm

theorem refl (s : State) : PendingPerm s s :=
  ⟨rfl, rfl, rfl, fun a => by cases s.endpoints a <;> simp [EndpointPerm.refl]⟩

theorem symm {s t : State} (h : PendingPerm s t) : PendingPerm t s := by
  refine ⟨h.tracked_eq.symm, h.nextAddr_eq.symm, h.nextOcc_eq.symm, ?_⟩
  intro a
  have h' := h.endpoints_rel a
  cases hs : s.endpoints a <;> cases ht : t.endpoints a <;>
    simp_all [EndpointPerm.symm]

theorem trans {s t u : State} (h₁ : PendingPerm s t) (h₂ : PendingPerm t u) :
    PendingPerm s u := by
  refine ⟨h₁.tracked_eq.trans h₂.tracked_eq,
          h₁.nextAddr_eq.trans h₂.nextAddr_eq,
          h₁.nextOcc_eq.trans h₂.nextOcc_eq, ?_⟩
  intro a
  have h1 := h₁.endpoints_rel a
  have h2 := h₂.endpoints_rel a
  cases hs : s.endpoints a <;> cases ht : t.endpoints a <;> cases hu : u.endpoints a <;>
    simp_all
  exact ⟨h1.shape.trans h2.shape, h1.perm.trans h2.perm⟩

/-- From an endpoint of `t`, recover the corresponding endpoint of `s`. -/
theorem endpoint_exists {s t : State} (h : PendingPerm s t) {a : Addr} {e : Endpoint}
    (he : t.endpoints a = some e) :
    ∃ e0, s.endpoints a = some e0 ∧ EndpointPerm e0 e := by
  have h' := h.endpoints_rel a
  cases hs : s.endpoints a with
  | none => simp [hs, he] at h'
  | some e0 =>
    simp only [hs, he] at h'
    exact ⟨e0, rfl, h'⟩

theorem endpoint_none_iff {s t : State} (h : PendingPerm s t) {a : Addr} :
    t.endpoints a = none ↔ s.endpoints a = none := by
  have h' := h.endpoints_rel a
  constructor
  · intro ht
    cases hs : s.endpoints a <;> simp_all
  · intro hs
    cases ht : t.endpoints a <;> simp_all

/-- `PendingPerm` preserves well-formedness. -/
theorem wf {s t : State} (h : PendingPerm s t) (wf : WellFormed s) : WellFormed t := by
  constructor
  · intro a e he
    obtain ⟨e0, he0, _⟩ := h.endpoint_exists he
    rw [← h.nextAddr_eq]
    exact wf.addr_lt_next he0
  · intro id tr ht
    rw [← h.tracked_eq] at ht
    rw [← h.nextOcc_eq]
    exact wf.occ_lt_next ht
  · intro a e id he hmem
    obtain ⟨e0, he0, hep⟩ := h.endpoint_exists he
    have hmem0 : id ∈ e0.pending := hep.pending_mem_iff.mpr hmem
    obtain ⟨tr, htr, htarget, hstatus⟩ := wf.pending_tracked he0 hmem0
    exact ⟨tr, by rw [← h.tracked_eq]; exact htr, htarget, hstatus⟩
  · intro a e id he hin
    obtain ⟨e0, he0, hep⟩ := h.endpoint_exists he
    have hin0 : e0.inFlight = some id := by rw [hep.inFlight_eq]; exact hin
    obtain ⟨tr, htr, htarget, hstatus, htype⟩ := wf.inFlight_tracked he0 hin0
    exact ⟨tr, by rw [← h.tracked_eq]; exact htr, htarget, hstatus, htype⟩
  · intro a e he
    obtain ⟨e0, he0, hep⟩ := h.endpoint_exists he
    exact hep.nodup (wf.pending_nodup he0)
  · intro a e id he hin hmem
    obtain ⟨e0, he0, hep⟩ := h.endpoint_exists he
    have hin0 : e0.inFlight = some id := by rw [hep.inFlight_eq]; exact hin
    exact wf.inFlight_not_pending he0 hin0 (hep.pending_mem_iff.mpr hmem)

end PendingPerm

/-- Sorting preserves well-formedness. -/
theorem sortPending_wf {s : State} (wf : WellFormed s) : WellFormed (sortPending s) :=
  (sortPending_pendingPerm s).symm.wf wf

end ActorCore

namespace ActorCore

/-! ## `sortPending` commutes with state updates -/

@[simp] theorem sortPending_setNextAddr (s : State) (n : Nat) :
    sortPending (s.setNextAddr n) = (sortPending s).setNextAddr n := rfl

@[simp] theorem sortPending_setNextOcc (s : State) (n : Nat) :
    sortPending (s.setNextOcc n) = (sortPending s).setNextOcc n := rfl

@[simp] theorem sortPending_setTracked (s : State) (id : OccId) (tr : Tracked) :
    sortPending (s.setTracked id tr) = (sortPending s).setTracked id tr := by
  simp only [sortPending, State.setTracked]

theorem sortPending_setStatus (s : State) (id : OccId) (st : OccStatus) :
    sortPending (s.setStatus id st) = (sortPending s).setStatus id st := by
  cases htr : s.tracked id with
  | none => simp [State.setStatus, htr, sortPending]
  | some tr =>
    by_cases hterm : tr.status.terminal = true
    · simp [State.setStatus, htr, hterm, sortPending]
    · simp [State.setStatus, htr, hterm, State.setTracked, sortPending]

theorem sortPending_setStatusIfNonterminal (s : State) (id : OccId) (st : OccStatus) :
    sortPending (s.setStatusIfNonterminal id st) = (sortPending s).setStatusIfNonterminal id st := by
  cases htr : s.tracked id with
  | none => simp [State.setStatusIfNonterminal, htr, sortPending]
  | some tr =>
    by_cases hterm : tr.status.terminal = true
    · simp [State.setStatusIfNonterminal, htr, hterm, sortPending]
    · rw [show s.setStatusIfNonterminal id st = s.setStatus id st by
            simp [State.setStatusIfNonterminal, htr, hterm]]
      rw [sortPending_setStatus]
      rw [show (sortPending s).setStatusIfNonterminal id st = (sortPending s).setStatus id st by
            simp [State.setStatusIfNonterminal, sortPending_tracked, htr, hterm]]

theorem sortPending_dropIds (s : State) (ids : List OccId) :
    sortPending (s.dropIds ids) = (sortPending s).dropIds ids := by
  induction ids generalizing s with
  | nil => simp [State.dropIds]
  | cons x xs ih =>
    rw [dropIds_cons, dropIds_cons, ih, sortPending_setStatusIfNonterminal]

theorem sortPending_clearPending (s : State) (a : Addr) :
    sortPending (s.clearPending a) = (sortPending s).clearPending a := by
  unfold State.clearPending
  split
  · rename_i e he
    rw [State.mk.injEq]
    refine ⟨?_, ?_, ?_, ?_⟩
    · funext x
      by_cases hx : x = a
      · subst hx
        simp [sortPending, State.updateEndpoint, he, Endpoint.withPending_withPending,
          sortIds]
      · simp [sortPending, State.updateEndpoint, he, hx]
    · simp [sortPending, State.updateEndpoint, he]
    · simp [sortPending, State.updateEndpoint, he]
    · simp [sortPending, State.updateEndpoint, he]
  · rename_i he
    rw [State.mk.injEq]
    refine ⟨?_, ?_, ?_, ?_⟩
    · funext x
      by_cases hx : x = a
      · subst hx; simp [sortPending, he]
      · simp [sortPending, he]
    · simp [sortPending, he]
    · simp [sortPending, he]
    · simp [sortPending, he]

theorem sortPending_removeEndpoint (s : State) (a : Addr) :
    sortPending (s.removeEndpoint a) = (sortPending s).removeEndpoint a := by
  simp only [sortPending, State.removeEndpoint]
  congr 1
  funext x
  by_cases hx : x = a <;> simp [hx]

theorem sortPending_addEndpoint_empty (s : State) (a : Addr) (e : Endpoint)
    (hp : e.pending = []) :
    sortPending (s.addEndpoint a e) = (sortPending s).addEndpoint a e := by
  simp only [sortPending, State.addEndpoint, State.updateEndpoint]
  congr 1
  funext x
  by_cases hx : x = a
  · subst hx
    simp only [if_pos, Option.map_some]
    rw [hp]
    simp only [sortIds]
    simpa [hp] using Endpoint.withPending_self e
  · simp [hx]

theorem sortPending_retireTargeting (s : State) (a : Addr) :
    sortPending (s.retireTargeting a) = (sortPending s).retireTargeting a := by
  show sortPending ((s.clearPending a).dropIds ((s.clearPending a).discardableTargeting a)) =
    ((sortPending s).clearPending a).dropIds (((sortPending s).clearPending a).discardableTargeting a)
  have hd : ((sortPending s).clearPending a).discardableTargeting a =
      (s.clearPending a).discardableTargeting a := by
    unfold State.discardableTargeting
    rw [clearPending_nextOcc, clearPending_nextOcc]
    congr 1
    funext id
    rw [clearPending_tracked, clearPending_tracked, sortPending_tracked]
  rw [hd, sortPending_dropIds, sortPending_clearPending]

end ActorCore

namespace ActorCore

namespace PendingPerm

theorem setStatus {s t : State} (h : PendingPerm s t) (id : OccId) (st : OccStatus) :
    PendingPerm (s.setStatus id st) (t.setStatus id st) := by
  cases htr : s.tracked id with
  | none =>
    have htt : t.tracked id = none := by rw [← h.tracked_eq]; exact htr
    refine ⟨?_, ?_, ?_, ?_⟩
    · simpa [State.setStatus, htr, htt] using h.tracked_eq
    · simpa [State.setStatus, htr, htt] using h.nextAddr_eq
    · simpa [State.setStatus, htr, htt] using h.nextOcc_eq
    · intro a; simpa [State.setStatus, htr, htt] using h.endpoints_rel a
  | some tr =>
    have htt : t.tracked id = some tr := by rw [← h.tracked_eq]; exact htr
    by_cases hterm : tr.status.terminal = true
    · refine ⟨?_, ?_, ?_, ?_⟩
      · simpa [State.setStatus, htr, htt, hterm] using h.tracked_eq
      · simpa [State.setStatus, htr, htt, hterm] using h.nextAddr_eq
      · simpa [State.setStatus, htr, htt, hterm] using h.nextOcc_eq
      · intro a; simpa [State.setStatus, htr, htt, hterm] using h.endpoints_rel a
    · refine ⟨?_, ?_, ?_, ?_⟩
      · simp [State.setStatus, htr, htt, hterm, State.setTracked, h.tracked_eq]
      · simpa [State.setStatus, htr, htt, hterm, State.setTracked] using h.nextAddr_eq
      · simpa [State.setStatus, htr, htt, hterm, State.setTracked] using h.nextOcc_eq
      · intro a; simpa [State.setStatus, htr, htt, hterm, State.setTracked]
          using h.endpoints_rel a

theorem setNextAddr {s t : State} (h : PendingPerm s t) (n : Nat) :
    PendingPerm (s.setNextAddr n) (t.setNextAddr n) := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · exact h.tracked_eq
  · simp [State.setNextAddr]
  · exact h.nextOcc_eq
  · intro a; simpa [State.setNextAddr] using h.endpoints_rel a

theorem setNextOcc {s t : State} (h : PendingPerm s t) (n : Nat) :
    PendingPerm (s.setNextOcc n) (t.setNextOcc n) := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · exact h.tracked_eq
  · exact h.nextAddr_eq
  · simp [State.setNextOcc]
  · intro a; simpa [State.setNextOcc] using h.endpoints_rel a

end PendingPerm

/-- Replacing endpoint `a` with `f e0`, where `f` sorts consistently, relates
    the operation on `sortPending s` to sorting the operation on `s`. -/
theorem pendingPerm_updateEndpoint {s : State} {a : Addr} {e0 : Endpoint}
    (he0 : s.endpoints a = some e0) (f : Endpoint → Endpoint)
    (hshape : (f (e0.withPending (sortIds e0.pending))).withPending [] =
      (f e0).withPending [])
    (hperm : (f (e0.withPending (sortIds e0.pending))).pending.Perm
      (sortIds (f e0).pending)) :
    PendingPerm ((sortPending s).updateEndpoint a (f (e0.withPending (sortIds e0.pending))))
      (sortPending (s.updateEndpoint a (f e0))) := by
  refine ⟨rfl, rfl, rfl, ?_⟩
  intro x
  by_cases hx : x = a
  · subst hx
    simp only [sortPending, State.updateEndpoint, if_pos, he0]
    exact ⟨by simpa using hshape, by simpa using hperm⟩
  · simp only [sortPending, State.updateEndpoint, if_neg hx]
    cases hxe : s.endpoints x with
    | none => simp
    | some ex => simp [EndpointPerm.refl]

end ActorCore

namespace ActorCore

namespace Endpoint

@[simp] theorem addPending_withPending_nil (e : Endpoint) (id : OccId) :
    (e.addPending id).withPending [] = e.withPending [] := by
  cases e <;> rfl

@[simp] theorem removePending_withPending_nil (e : Endpoint) (id : OccId) :
    (e.removePending id).withPending [] = e.withPending [] := by
  cases e <;> rfl

theorem addPending_sorted_perm (e : Endpoint) (id : OccId) :
    ((e.withPending (sortIds e.pending)).addPending id).pending.Perm
      (sortIds (e.addPending id).pending) := by
  simpa [Endpoint.addPending] using sortIds_append_singleton_perm e.pending id

theorem removePending_sorted_perm (e : Endpoint) (id : OccId) :
    ((e.withPending (sortIds e.pending)).removePending id).pending.Perm
      (sortIds (e.removePending id).pending) := by
  simpa [Endpoint.removePending] using
    sortIds_filter_perm e.pending (fun x => x != id)

end Endpoint

theorem step_deliver_sortPending {s s' : State} {id : OccId}
    (hs : step? s (.deliver id) = some s') :
    ∃ t, step? (sortPending s) (.deliver id) = some t ∧ PendingPerm t (sortPending s') := by
  simp only [step?] at hs
  split at hs
  · contradiction
  · rename_i tr htr
    split at hs
    · rename_i hstat
      split at hs
      · contradiction
      · rename_i e he
        split at hs
        · rename_i hacc
          have hs' := Option.some.inj hs
          subst s'
          refine ⟨((sortPending s).setStatus id .delivered).updateEndpoint tr.target
              ((e.withPending (sortIds e.pending)).addPending id), ?_, ?_⟩
          · simp only [step?]
            rw [sortPending_tracked]
            rw [htr]
            simp only [hstat]
            rw [show (sortPending s).endpoints tr.target =
                some (e.withPending (sortIds e.pending)) by
              rw [sortPending_endpoints, he]; rfl]
            simp only [Endpoint.acceptsDelivery_withPending, hacc]
            simp
          · rw [← sortPending_setStatus]
            exact pendingPerm_updateEndpoint
              (s := s.setStatus id .delivered) (a := tr.target) (e0 := e)
              (by simp [State.setStatus, htr, hstat, he, OccStatus.terminal])
              (fun x => x.addPending id)
              (by simp)
              (by simpa using Endpoint.addPending_sorted_perm e id)
        · contradiction
    · contradiction

end ActorCore

namespace ActorCore

theorem step_drop_sortPending {s s' : State} {id : OccId}
    (hs : step? s (.drop id) = some s') :
    ∃ t, step? (sortPending s) (.drop id) = some t ∧ PendingPerm t (sortPending s') := by
  simp only [step?] at hs
  split at hs
  · contradiction
  · rename_i tr htr
    split at hs
    · rename_i hcond
      by_cases hdel : tr.status = .delivered
      · cases he : s.endpoints tr.target with
        | none =>
          simp only [he, hdel] at hs
          have hs' := Option.some.inj hs
          subst s'
          have hends : (sortPending s).endpoints tr.target = none := by
            rw [sortPending_endpoints, he]; rfl
          refine ⟨(sortPending s).setStatus id .dropped, ?_, ?_⟩
          · simp only [step?]
            rw [sortPending_tracked, htr]
            simp [hdel, hends]
          · rw [sortPending_setStatus]
            exact PendingPerm.refl _
        | some e =>
          simp only [he, hdel] at hs
          have hs' := Option.some.inj hs
          subst s'
          have hends : (sortPending s).endpoints tr.target =
              some (e.withPending (sortIds e.pending)) := by
            rw [sortPending_endpoints, he]; rfl
          refine ⟨(((sortPending s).updateEndpoint tr.target
              ((e.withPending (sortIds e.pending)).removePending id)).setStatus id .dropped),
            ?_, ?_⟩
          · simp only [step?]
            rw [sortPending_tracked, htr]
            simp [hdel, hends]
          · rw [sortPending_setStatus]
            exact (pendingPerm_updateEndpoint (s := s) (a := tr.target) (e0 := e) he
              (fun x => x.removePending id)
              (by simp)
              (by simpa using Endpoint.removePending_sorted_perm e id)).setStatus id .dropped
      · have hadm : tr.status = .admitted := by simpa [hdel] using hcond
        simp only [hdel, if_false] at hs
        have hs' := Option.some.inj hs
        subst s'
        refine ⟨(sortPending s).setStatus id .dropped, ?_, ?_⟩
        · simp only [step?]
          rw [sortPending_tracked, htr]
          simp [hadm]
        · rw [sortPending_setStatus]
          exact PendingPerm.refl _
    · contradiction

theorem step_mismatch_sortPending {s s' : State} {id : OccId}
    (hs : step? s (.mismatch id) = some s') :
    ∃ t, step? (sortPending s) (.mismatch id) = some t ∧ PendingPerm t (sortPending s') := by
  simp only [step?] at hs
  split at hs
  · contradiction
  · rename_i tr htr
    split at hs
    · rename_i hcond
      cases he : s.endpoints tr.target with
      | none =>
        simp only [he] at hs
        have hs' := Option.some.inj hs
        subst s'
        have hends : (sortPending s).endpoints tr.target = none := by
          rw [sortPending_endpoints, he]; rfl
        refine ⟨(sortPending s).setStatus id .mismatch, ?_, ?_⟩
        · simp only [step?]
          rw [sortPending_tracked, htr]
          simp [hcond, hends]
        · rw [sortPending_setStatus]
          exact PendingPerm.refl _
      | some e =>
        simp only [he] at hs
        have hs' := Option.some.inj hs
        subst s'
        have hends : (sortPending s).endpoints tr.target =
            some (e.withPending (sortIds e.pending)) := by
          rw [sortPending_endpoints, he]; rfl
        refine ⟨(((sortPending s).updateEndpoint tr.target
            ((e.withPending (sortIds e.pending)).removePending id)).setStatus id .mismatch),
          ?_, ?_⟩
        · simp only [step?]
          rw [sortPending_tracked, htr]
          simp [hcond, hends]
        · rw [sortPending_setStatus]
          exact (pendingPerm_updateEndpoint (s := s) (a := tr.target) (e0 := e) he
            (fun x => x.removePending id)
            (by simp)
            (by simpa using Endpoint.removePending_sorted_perm e id)).setStatus id .mismatch
    · contradiction

end ActorCore

namespace ActorCore

/-- Canonical endpoint written by `begin`: drop `id` from the queue and put it
    in flight. -/
def beginEndpoint (id : OccId) (e : Endpoint) : Endpoint :=
  (e.withPending (e.pending.filter (fun x => x != id))).withInFlight (some id)

/-- Canonical endpoint written by `recv`: drop `id` from the queue. -/
def filterEndpoint (id : OccId) (e : Endpoint) : Endpoint :=
  e.withPending (e.pending.filter (fun x => x != id))

theorem beginEndpoint_shape (id : OccId) (e : Endpoint) :
    (beginEndpoint id (e.withPending (sortIds e.pending))).withPending [] =
      (beginEndpoint id e).withPending [] := by
  cases e <;> rfl

theorem beginEndpoint_perm (id : OccId) (e : Endpoint) :
    (beginEndpoint id (e.withPending (sortIds e.pending))).pending.Perm
      (sortIds (beginEndpoint id e).pending) := by
  simpa [beginEndpoint, Endpoint.withInFlight_pending] using
    sortIds_filter_perm e.pending (fun x => x != id)

theorem filterEndpoint_shape (id : OccId) (e : Endpoint) :
    (filterEndpoint id (e.withPending (sortIds e.pending))).withPending [] =
      (filterEndpoint id e).withPending [] := by
  cases e <;> rfl

theorem filterEndpoint_perm (id : OccId) (e : Endpoint) :
    (filterEndpoint id (e.withPending (sortIds e.pending))).pending.Perm
      (sortIds (filterEndpoint id e).pending) := by
  simpa [filterEndpoint] using sortIds_filter_perm e.pending (fun x => x != id)

theorem step_begin_sortPending {s s' : State} {addr : Addr} {id : OccId}
    (hs : step? s (.begin addr id) = some s') :
    ∃ t, step? (sortPending s) (.begin addr id) = some t ∧ PendingPerm t (sortPending s') := by
  cases he : s.endpoints addr with
  | none => simp only [step?, he] at hs; contradiction
  | some e =>
    cases e with
    | inbox a st p => simp only [step?, he] at hs; contradiction
    | actor accepts status localState pending inFlight started =>
      simp only [step?, he] at hs
      split at hs
      · rename_i hguard
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hguard
        rcases hguard with ⟨⟨⟨hrun, hflight⟩, hstarted⟩, hmem⟩
        cases htr : s.tracked id with
        | none => simp only [htr] at hs; contradiction
        | some tr =>
          simp only [htr] at hs
          split at hs
          · rename_i hcond
            simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
            rcases hcond with ⟨⟨htarget, htstatus⟩, htype⟩
            have hs' := Option.some.inj hs
            subst s'
            let e0 : Endpoint := .actor accepts status localState pending inFlight started
            have he' : (s.setStatus id .selecting).endpoints addr = some e0 := by
              rw [setStatus_endpoints]; exact he
            have hends : (sortPending s).endpoints addr =
                some (e0.withPending (sortIds e0.pending)) := by
              rw [sortPending_endpoints, he]; rfl
            have hmemS : id ∈ sortIds pending := mem_sortIds.mpr hmem
            refine ⟨((sortPending s).setStatus id .selecting).updateEndpoint addr
                (beginEndpoint id (e0.withPending (sortIds e0.pending))), ?_, ?_⟩
            · simp only [step?]
              rw [hends, sortPending_tracked, htr]
              simp [e0, beginEndpoint, Endpoint.withPending, Endpoint.withInFlight,
                Endpoint.pending, hrun, hflight, hstarted, hmemS, htarget, htstatus, htype]
            · rw [← sortPending_setStatus]
              exact (pendingPerm_updateEndpoint (s := s.setStatus id .selecting)
                (a := addr) (e0 := e0) he' (beginEndpoint id)
                (beginEndpoint_shape id e0) (beginEndpoint_perm id e0))
          · contradiction
      · contradiction

theorem step_recv_sortPending {s s' : State} {inbox : Addr} {id : OccId}
    (hs : step? s (.recv inbox id) = some s') :
    ∃ t, step? (sortPending s) (.recv inbox id) = some t ∧ PendingPerm t (sortPending s') := by
  cases he : s.endpoints inbox with
  | none => simp only [step?, he] at hs; contradiction
  | some e =>
    cases e with
    | actor a st l p f st' => simp only [step?, he] at hs; contradiction
    | inbox accepts status pending =>
      simp only [step?, he] at hs
      split at hs
      · rename_i hguard
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hguard
        rcases hguard with ⟨hopen, hmem⟩
        cases htr : s.tracked id with
        | none => simp only [htr] at hs; contradiction
        | some tr =>
          simp only [htr] at hs
          split at hs
          · rename_i hcond
            simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
            rcases hcond with ⟨⟨htarget, htstatus⟩, htype⟩
            have hs' := Option.some.inj hs
            subst s'
            let e0 : Endpoint := .inbox accepts status pending
            have hends : (sortPending s).endpoints inbox =
                some (e0.withPending (sortIds e0.pending)) := by
              rw [sortPending_endpoints, he]; rfl
            have hmemS : id ∈ sortIds pending := mem_sortIds.mpr hmem
            refine ⟨((sortPending s).updateEndpoint inbox
                (filterEndpoint id (e0.withPending (sortIds e0.pending)))).setStatus id .consumed,
              ?_, ?_⟩
            · simp only [step?]
              rw [hends, sortPending_tracked, htr]
              simp [e0, filterEndpoint, Endpoint.withPending, Endpoint.pending,
                hopen, hmemS, htarget, htstatus, htype]
            · rw [sortPending_setStatus]
              exact (pendingPerm_updateEndpoint (s := s) (a := inbox) (e0 := e0) he
                (filterEndpoint id) (filterEndpoint_shape id e0) (filterEndpoint_perm id e0)).setStatus
                id .consumed
          · contradiction
      · contradiction

end ActorCore

namespace ActorCore

theorem sortPending_updateEndpoint (s : State) (a : Addr) (e : Endpoint) :
    sortPending (s.updateEndpoint a e) =
      (sortPending s).updateEndpoint a (e.withPending (sortIds e.pending)) := by
  rw [State.mk.injEq]
  refine ⟨?_, ?_, ?_, ?_⟩
  · funext x
    by_cases hx : x = a
    · subst hx; simp [sortPending, State.updateEndpoint]
    · simp [sortPending, State.updateEndpoint, hx]
  · simp [sortPending, State.updateEndpoint]
  · simp [sortPending, State.updateEndpoint]
  · simp [sortPending, State.updateEndpoint]

theorem step_sortPending_of_exact {s s' : State} {e : Event}
    (h : step? (sortPending s) e = some (sortPending s')) :
    ∃ t, step? (sortPending s) e = some t ∧ PendingPerm t (sortPending s') :=
  ⟨sortPending s', h, PendingPerm.refl _⟩

end ActorCore

namespace ActorCore

theorem step_spawn_sortPending {s s' : State} {addr : Addr} {accepts : TypeTag}
    (hs : step? s (.spawn addr accepts) = some s') :
    step? (sortPending s) (.spawn addr accepts) = some (sortPending s') := by
  simp only [step?] at hs
  by_cases haddr : addr = s.nextAddr
  · rw [if_pos haddr] at hs
    cases he : s.endpoints addr with
    | none =>
      rw [he] at hs
      have hs' := Option.some.inj hs
      subst s'
      have hends : (sortPending s).endpoints addr = none := by
        rw [sortPending_endpoints, he]; rfl
      simp only [step?]
      rw [sortPending_nextAddr, if_pos haddr, hends, sortPending_setNextAddr]
      simp [State.addEndpoint, sortPending_updateEndpoint, sortIds, Endpoint.withPending, Endpoint.pending]
    | some e => rw [he] at hs; contradiction
  · rw [if_neg haddr] at hs; contradiction

theorem step_newInbox_sortPending {s s' : State} {addr : Addr} {accepts : TypeTag}
    (hs : step? s (.newInbox addr accepts) = some s') :
    step? (sortPending s) (.newInbox addr accepts) = some (sortPending s') := by
  simp only [step?] at hs
  by_cases haddr : addr = s.nextAddr
  · rw [if_pos haddr] at hs
    cases he : s.endpoints addr with
    | none =>
      rw [he] at hs
      have hs' := Option.some.inj hs
      subst s'
      have hends : (sortPending s).endpoints addr = none := by
        rw [sortPending_endpoints, he]; rfl
      simp only [step?]
      rw [sortPending_nextAddr, if_pos haddr, hends, sortPending_setNextAddr]
      simp [State.addEndpoint, sortPending_updateEndpoint, sortIds, Endpoint.withPending, Endpoint.pending]
    | some e => rw [he] at hs; contradiction
  · rw [if_neg haddr] at hs; contradiction

end ActorCore

namespace ActorCore

theorem step_admit_sortPending {s s' : State} {id : OccId} {target : Addr} {msg : Msg}
    (hs : step? s (.admit id target msg) = some s') :
    step? (sortPending s) (.admit id target msg) = some (sortPending s') := by
  simp only [step?] at hs
  by_cases hid : id = s.nextOcc
  · rw [if_pos hid] at hs
    cases he : s.endpoints target with
    | none => rw [he] at hs; contradiction
    | some e =>
      cases ht : s.tracked id with
      | some tr => simp only [he, ht] at hs; contradiction
      | none =>
        simp only [he, ht] at hs
        have hs' := Option.some.inj hs
        subst s'
        have hends : (sortPending s).endpoints target = some (e.withPending (sortIds e.pending)) := by
          rw [sortPending_endpoints, he]; rfl
        simp only [step?]
        rw [sortPending_nextOcc, if_pos hid, hends, sortPending_tracked, ht]
        simp [sortPending_setNextOcc, sortPending_setTracked, Endpoint.withPending_accepts]
  · rw [if_neg hid] at hs; contradiction

end ActorCore

namespace ActorCore

theorem step_start_sortPending {s s' : State} {addr : Addr}
    (hs : step? s (.start addr) = some s') :
    step? (sortPending s) (.start addr) = some (sortPending s') := by
  simp only [step?] at hs
  cases he : s.endpoints addr with
  | none => simp only [he] at hs; contradiction
  | some e =>
    cases e with
    | inbox a st p => simp only [he] at hs; contradiction
    | actor accepts status localState pending inFlight started =>
      simp only [he] at hs
      split at hs
      · rename_i hguard
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hguard
        rcases hguard with ⟨hfresh, hstarted⟩
        have hs' := Option.some.inj hs
        subst s'
        have hends : (sortPending s).endpoints addr =
            some ((.actor accepts status localState pending inFlight started :
              Endpoint).withPending (sortIds pending)) := by
          rw [sortPending_endpoints, he]; rfl
        simp only [step?]
        rw [hends]
        simp [hfresh, hstarted, sortPending_updateEndpoint, Endpoint.withPending,
          Endpoint.pending]
      · contradiction

theorem step_suspend_sortPending {s s' : State} {addr : Addr}
    (hs : step? s (.suspend addr) = some s') :
    step? (sortPending s) (.suspend addr) = some (sortPending s') := by
  simp only [step?] at hs
  cases he : s.endpoints addr with
  | none => simp only [he] at hs; contradiction
  | some e =>
    cases e with
    | inbox a st p => simp only [he] at hs; contradiction
    | actor accepts status localState pending inFlight started =>
      simp only [he] at hs
      split at hs
      · rename_i hguard
        have hs' := Option.some.inj hs
        subst s'
        have hends : (sortPending s).endpoints addr =
            some ((.actor accepts status localState pending inFlight started :
              Endpoint).withPending (sortIds pending)) := by
          rw [sortPending_endpoints, he]; rfl
        simp only [step?]
        rw [hends]
        simp [hguard, sortPending_updateEndpoint, Endpoint.withPending, Endpoint.pending]
      · contradiction

theorem step_resume_sortPending {s s' : State} {addr : Addr}
    (hs : step? s (.resume addr) = some s') :
    step? (sortPending s) (.resume addr) = some (sortPending s') := by
  simp only [step?] at hs
  cases he : s.endpoints addr with
  | none => simp only [he] at hs; contradiction
  | some e =>
    cases e with
    | inbox a st p => simp only [he] at hs; contradiction
    | actor accepts status localState pending inFlight started =>
      simp only [he] at hs
      split at hs
      · rename_i hguard
        have hs' := Option.some.inj hs
        subst s'
        have hends : (sortPending s).endpoints addr =
            some ((.actor accepts status localState pending inFlight started :
              Endpoint).withPending (sortIds pending)) := by
          rw [sortPending_endpoints, he]; rfl
        simp only [step?]
        rw [hends]
        simp [hguard, sortPending_updateEndpoint, Endpoint.withPending, Endpoint.pending]
      · contradiction

end ActorCore

namespace ActorCore

theorem step_endOk_sortPending {s s' : State} {addr : Addr} {id localState : Nat}
    {effects : List Effect}
    (hs : step? s (.endOk addr id localState effects) = some s') :
    step? (sortPending s) (.endOk addr id localState effects) = some (sortPending s') := by
  simp only [step?] at hs
  cases he : s.endpoints addr with
  | none => simp only [he] at hs; contradiction
  | some e =>
    cases e with
    | inbox a st p => simp only [he] at hs; contradiction
    | actor accepts status oldLocal pending inFlight started =>
      cases hif : inFlight with
      | none => simp only [he, hif] at hs; contradiction
      | some ifl =>
        simp only [he, hif] at hs
        split at hs
        · rename_i hid
          cases htr : s.tracked id with
          | none => simp only [htr] at hs; contradiction
          | some tr =>
            simp only [htr] at hs
            split at hs
            · rename_i hcond
              simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
              rcases hcond with ⟨hsel, htype⟩
              have hs' := Option.some.inj hs
              subst s'
              have hends : (sortPending s).endpoints addr =
                  some ((.actor accepts status oldLocal pending (some ifl) started :
                    Endpoint).withPending (sortIds pending)) := by
                rw [sortPending_endpoints, he, hif]; rfl
              simp only [step?]
              rw [hends, sortPending_tracked, htr]
              simp [hid, hsel, htype, sortPending_setStatus, sortPending_updateEndpoint,
                Endpoint.withPending, Endpoint.pending]
            · contradiction
        · contradiction

end ActorCore

namespace ActorCore

theorem step_endPanic_sortPending {s s' : State} {addr : Addr} {id : OccId}
    (hs : step? s (.endPanic addr id) = some s') :
    step? (sortPending s) (.endPanic addr id) = some (sortPending s') := by
  simp only [step?] at hs
  cases he : s.endpoints addr with
  | none => simp only [he] at hs; contradiction
  | some e =>
    cases e with
    | inbox a st p => simp only [he] at hs; contradiction
    | actor accepts status oldLocal pending inFlight started =>
      cases hif : inFlight with
      | none => simp only [he, hif] at hs; contradiction
      | some ifl =>
        simp only [he, hif] at hs
        split at hs
        · rename_i hid
          cases htr : s.tracked id with
          | none => simp only [htr] at hs; contradiction
          | some tr =>
            simp only [htr] at hs
            split at hs
            · rename_i hcond
              simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
              rcases hcond with ⟨hsel, htype⟩
              have hs' := Option.some.inj hs
              subst s'
              have hends : (sortPending s).endpoints addr =
                  some ((.actor accepts status oldLocal pending (some ifl) started :
                    Endpoint).withPending (sortIds pending)) := by
                rw [sortPending_endpoints, he, hif]; rfl
              simp only [step?]
              rw [hends, sortPending_tracked, htr]
              rw [sortPending_setStatus, sortPending_updateEndpoint,
                sortPending_retireTargeting]
              simp [hid, hsel, htype, Endpoint.withPending, Endpoint.pending, sortIds]
            · contradiction
        · contradiction

end ActorCore

namespace ActorCore

theorem step_closeInbox_sortPending {s s' : State} {inbox : Addr}
    (hs : step? s (.closeInbox inbox) = some s') :
    step? (sortPending s) (.closeInbox inbox) = some (sortPending s') := by
  simp only [step?] at hs
  cases he : s.endpoints inbox with
  | none => simp only [he] at hs; contradiction
  | some e =>
    cases e with
    | actor a st l p f st' => simp only [he] at hs; contradiction
    | inbox accepts status pending =>
      simp only [he] at hs
      split at hs
      · rename_i hopen
        have hs' := Option.some.inj hs
        subst s'
        have hends : (sortPending s).endpoints inbox =
            some ((.inbox accepts status pending : Endpoint).withPending (sortIds pending)) := by
          rw [sortPending_endpoints, he]; rfl
        simp only [step?]
        rw [hends]
        rw [sortPending_removeEndpoint, sortPending_retireTargeting]
        simp [hopen, Endpoint.withPending]
      · contradiction

theorem step_stop_sortPending {s s' : State} {addr : Addr}
    (hs : step? s (.stop addr) = some s') :
    step? (sortPending s) (.stop addr) = some (sortPending s') := by
  simp only [step?] at hs
  cases he : s.endpoints addr with
  | none => simp only [he] at hs; contradiction
  | some e =>
    cases e with
    | inbox a st p => simp only [he] at hs; contradiction
    | actor accepts status oldLocal pending inFlight started =>
      cases hif : inFlight with
      | some ifl => simp [he, hif] at hs
      | none =>
        simp only [he, hif] at hs
        split at hs
        · rename_i hguard
          simp only [Bool.and_eq_true] at hguard
          rcases hguard with ⟨hstatus, _hflight⟩
          have hs' := Option.some.inj hs
          subst s'
          have hends : (sortPending s).endpoints addr =
              some ((.actor accepts status oldLocal pending none started :
                Endpoint).withPending (sortIds pending)) := by
            rw [sortPending_endpoints, he, hif]; rfl
          simp only [step?]
          rw [hends]
          rw [sortPending_updateEndpoint, sortPending_retireTargeting]
          simp [hstatus, Endpoint.withPending, Endpoint.pending, sortIds]
        · contradiction

theorem step_cleanup_sortPending {s s' : State} {addr : Addr}
    (hs : step? s (.cleanup addr) = some s') :
    step? (sortPending s) (.cleanup addr) = some (sortPending s') := by
  simp only [step?] at hs
  cases he : s.endpoints addr with
  | none => simp only [he] at hs; contradiction
  | some e =>
    cases e with
    | inbox a st p => simp only [he] at hs; contradiction
    | actor accepts status oldLocal pending inFlight started =>
      cases hif : inFlight with
      | some ifl => simp [he, hif] at hs
      | none =>
        simp only [he, hif] at hs
        split at hs
        · rename_i hguard
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hguard
          rcases hguard with ⟨⟨hstatus, _hflight⟩, hpend⟩
          have hs' := Option.some.inj hs
          subst s'
          have hends : (sortPending s).endpoints addr =
              some ((.actor accepts status oldLocal pending none started :
                Endpoint).withPending (sortIds pending)) := by
            rw [sortPending_endpoints, he, hif]; rfl
          simp only [step?]
          rw [hends]
          rw [sortPending_removeEndpoint, sortPending_retireTargeting]
          simp [hstatus, hpend, Endpoint.withPending, sortIds]
        · contradiction

end ActorCore

namespace ActorCore

/-- One legal step from `s` is matched by a legal step from `sortPending s`,
    landing in a state related to `sortPending s'` by `PendingPerm`. -/
theorem step_sortPending {s s' : State} {e : Event} (_wf : WellFormed s)
    (hs : step? s e = some s') :
    ∃ t, step? (sortPending s) e = some t ∧ PendingPerm t (sortPending s') := by
  cases e with
  | spawn addr accepts => exact step_sortPending_of_exact (step_spawn_sortPending hs)
  | newInbox addr accepts => exact step_sortPending_of_exact (step_newInbox_sortPending hs)
  | admit id target msg => exact step_sortPending_of_exact (step_admit_sortPending hs)
  | drop id => exact step_drop_sortPending hs
  | deliver id => exact step_deliver_sortPending hs
  | start addr => exact step_sortPending_of_exact (step_start_sortPending hs)
  | begin addr id => exact step_begin_sortPending hs
  | endOk addr id localState effects =>
    exact step_sortPending_of_exact (step_endOk_sortPending hs)
  | endPanic addr id => exact step_sortPending_of_exact (step_endPanic_sortPending hs)
  | mismatch id => exact step_mismatch_sortPending hs
  | recv inbox id => exact step_recv_sortPending hs
  | closeInbox inbox => exact step_sortPending_of_exact (step_closeInbox_sortPending hs)
  | stop addr => exact step_sortPending_of_exact (step_stop_sortPending hs)
  | cleanup addr => exact step_sortPending_of_exact (step_cleanup_sortPending hs)
  | suspend addr => exact step_sortPending_of_exact (step_suspend_sortPending hs)
  | resume addr => exact step_sortPending_of_exact (step_resume_sortPending hs)

end ActorCore
