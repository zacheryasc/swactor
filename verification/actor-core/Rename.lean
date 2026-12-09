import Spec
import Lemmas
import WFHelpers

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

/-! Occurrence renaming and equivariance of the concrete transition relation. -/

/-- A bijective renaming of occurrence identities, represented by mutually
    inverse maps `f` and `g`. -/
structure OccRenaming where
  f : OccId → OccId
  g : OccId → OccId
  gf : ∀ id, g (f id) = id
  fg : ∀ id, f (g id) = id

namespace OccRenaming

theorem injective (ρ : OccRenaming) : Function.Injective ρ.f := by
  intro a b h
  calc a = ρ.g (ρ.f a) := (ρ.gf a).symm
    _ = ρ.g (ρ.f b) := by rw [h]
    _ = b := ρ.gf b

theorem surjective (ρ : OccRenaming) : Function.Surjective ρ.f :=
  fun id => ⟨ρ.g id, ρ.fg id⟩

theorem eq_iff (ρ : OccRenaming) (a b : OccId) : ρ.f a = ρ.f b ↔ a = b :=
  ⟨fun h => ρ.injective h, fun h => by rw [h]⟩

theorem g_eq_iff (ρ : OccRenaming) (a b : OccId) : ρ.g a = ρ.g b ↔ a = b := by
  constructor
  · intro h
    have h' : ρ.f (ρ.g a) = ρ.f (ρ.g b) := by rw [h]
    simpa [ρ.fg] using h'
  · intro h; rw [h]

end OccRenaming

/-- Rename every occurrence id stored in an endpoint. -/
def renameEndpoint (ρ : OccRenaming) : Endpoint → Endpoint
  | .actor t s l p infl started =>
      .actor t s l (p.map ρ.f) (infl.map ρ.f) started
  | .inbox t s p => .inbox t s (p.map ρ.f)

/-- Rename the occurrence identity carried by a tracked occurrence, leaving
    its address, status, and type-check flag untouched. -/
def renameTracked (ρ : OccRenaming) (t : Tracked) : Tracked :=
  { occ := { id := ρ.f t.occ.id, msg := t.occ.msg }
    target := t.target
    status := t.status
    typeOk := t.typeOk }

/-- Rename endpoints and tracked-occurrence keys; addresses and counters are
    left unchanged. -/
def renameState (ρ : OccRenaming) (s : State) : State :=
  { endpoints := fun a => (s.endpoints a).map (renameEndpoint ρ)
    tracked := fun id => (s.tracked (ρ.g id)).map (renameTracked ρ)
    nextAddr := s.nextAddr
    nextOcc := s.nextOcc }

/-- Rename every occurrence-id field of an event; addresses, statuses, local
    state, and effects are unchanged. -/
def renameEvent (ρ : OccRenaming) : Event → Event
  | .spawn addr accepts => .spawn addr accepts
  | .newInbox addr accepts => .newInbox addr accepts
  | .admit id target msg => .admit (ρ.f id) target msg
  | .drop id => .drop (ρ.f id)
  | .deliver id => .deliver (ρ.f id)
  | .start addr => .start addr
  | .begin addr id => .begin addr (ρ.f id)
  | .endOk addr id l eff => .endOk addr (ρ.f id) l eff
  | .endPanic addr id => .endPanic addr (ρ.f id)
  | .mismatch id => .mismatch (ρ.f id)
  | .recv inbox id => .recv inbox (ρ.f id)
  | .closeInbox inbox => .closeInbox inbox
  | .stop addr => .stop addr
  | .cleanup addr => .cleanup addr
  | .suspend addr => .suspend addr
  | .resume addr => .resume addr

namespace renameEndpoint

@[simp] theorem pending (ρ : OccRenaming) (e : Endpoint) :
    (renameEndpoint ρ e).pending = e.pending.map ρ.f := by
  cases e <;> rfl

@[simp] theorem inFlight (ρ : OccRenaming) (e : Endpoint) :
    (renameEndpoint ρ e).inFlight = e.inFlight.map ρ.f := by
  cases e <;> rfl

@[simp] theorem accepts (ρ : OccRenaming) (e : Endpoint) :
    (renameEndpoint ρ e).accepts = e.accepts := by
  cases e <;> rfl

@[simp] theorem localState (ρ : OccRenaming) (e : Endpoint) :
    (renameEndpoint ρ e).localState = e.localState := by
  cases e <;> rfl

@[simp] theorem started (ρ : OccRenaming) (e : Endpoint) :
    (renameEndpoint ρ e).started = e.started := by
  cases e <;> rfl

@[simp] theorem acceptsDelivery (ρ : OccRenaming) (e : Endpoint) :
    (renameEndpoint ρ e).acceptsDelivery = e.acceptsDelivery := by
  cases e <;> rfl

@[simp] theorem isActor (ρ : OccRenaming) (e : Endpoint) :
    (renameEndpoint ρ e).isActor = e.isActor := by
  cases e <;> rfl

@[simp] theorem isInbox (ρ : OccRenaming) (e : Endpoint) :
    (renameEndpoint ρ e).isInbox = e.isInbox := by
  cases e <;> rfl

theorem eq_none_iff (ρ : OccRenaming) {a : Option Endpoint} :
    a.map (renameEndpoint ρ) = none ↔ a = none := by
  cases a <;> simp

end renameEndpoint

namespace renameTracked

@[simp] theorem occ_id (ρ : OccRenaming) (t : Tracked) :
    (renameTracked ρ t).occ.id = ρ.f t.occ.id := rfl

@[simp] theorem occ_msg (ρ : OccRenaming) (t : Tracked) :
    (renameTracked ρ t).occ.msg = t.occ.msg := rfl

@[simp] theorem target (ρ : OccRenaming) (t : Tracked) :
    (renameTracked ρ t).target = t.target := rfl

@[simp] theorem status (ρ : OccRenaming) (t : Tracked) :
    (renameTracked ρ t).status = t.status := rfl

@[simp] theorem typeOk (ρ : OccRenaming) (t : Tracked) :
    (renameTracked ρ t).typeOk = t.typeOk := rfl

end renameTracked

namespace renameState

@[simp] theorem endpoints (ρ : OccRenaming) (s : State) (a : Addr) :
    (renameState ρ s).endpoints a = (s.endpoints a).map (renameEndpoint ρ) := rfl

@[simp] theorem tracked (ρ : OccRenaming) (s : State) (id : OccId) :
    (renameState ρ s).tracked id = (s.tracked (ρ.g id)).map (renameTracked ρ) := rfl

@[simp] theorem tracked_f (ρ : OccRenaming) (s : State) (id : OccId) :
    (renameState ρ s).tracked (ρ.f id) = (s.tracked id).map (renameTracked ρ) := by
  rw [tracked, ρ.gf]

@[simp] theorem nextAddr (ρ : OccRenaming) (s : State) :
    (renameState ρ s).nextAddr = s.nextAddr := rfl

@[simp] theorem nextOcc (ρ : OccRenaming) (s : State) :
    (renameState ρ s).nextOcc = s.nextOcc := rfl

@[simp] theorem endpoint_eq_none (ρ : OccRenaming) (s : State) (a : Addr) :
    (renameState ρ s).endpoints a = none ↔ s.endpoints a = none := by
  simp

@[simp] theorem tracked_eq_none (ρ : OccRenaming) (s : State) (id : OccId) :
    (renameState ρ s).tracked id = none ↔ s.tracked (ρ.g id) = none := by
  simp

@[simp] theorem tracked_f_eq_none (ρ : OccRenaming) (s : State) (id : OccId) :
    (renameState ρ s).tracked (ρ.f id) = none ↔ s.tracked id = none := by
  rw [tracked, ρ.gf]
  simp

end renameState


namespace renameEndpoint

@[simp] theorem withPending (ρ : OccRenaming) (e : Endpoint) (p : List OccId) :
    renameEndpoint ρ (e.withPending p) = (renameEndpoint ρ e).withPending (p.map ρ.f) := by
  cases e <;> rfl

@[simp] theorem map_ne (ρ : OccRenaming) (x y : OccId) :
    (ρ.f x != ρ.f y) = (x != y) := by
  simp only [bne]
  apply Bool.eq_iff_iff.mpr
  by_cases h : x = y
  · subst h
    simp
  · have h' : ρ.f x ≠ ρ.f y := fun hf => h (ρ.injective hf)
    simp [h, h']

@[simp] theorem addPending (ρ : OccRenaming) (e : Endpoint) (id : OccId) :
    renameEndpoint ρ (e.addPending id) = (renameEndpoint ρ e).addPending (ρ.f id) := by
  cases e <;>
    simp [Endpoint.addPending, Endpoint.withPending, Endpoint.pending,
      ActorCore.renameEndpoint, List.map_append]

@[simp] theorem removePending (ρ : OccRenaming) (e : Endpoint) (id : OccId) :
    renameEndpoint ρ (e.removePending id) =
      (renameEndpoint ρ e).removePending (ρ.f id) := by
  cases e <;>
    simp only [Endpoint.removePending, Endpoint.withPending, ActorCore.renameEndpoint,
      Endpoint.pending]
  all_goals
    have hcomp : (fun x => x != ρ.f id) ∘ ρ.f = (fun x => x != id) := by
      funext x
      simp [Function.comp_def, renameEndpoint.map_ne]
    rw [List.filter_map, hcomp]

end renameEndpoint

namespace renameState

@[simp] theorem setNextAddr (ρ : OccRenaming) (s : State) (n : Nat) :
    renameState ρ (s.setNextAddr n) = (renameState ρ s).setNextAddr n := by
  simp [State.setNextAddr, renameState]

@[simp] theorem setNextOcc (ρ : OccRenaming) (s : State) (n : Nat) :
    renameState ρ (s.setNextOcc n) = (renameState ρ s).setNextOcc n := by
  simp [State.setNextOcc, renameState]

@[simp] theorem updateEndpoint (ρ : OccRenaming) (s : State) (a : Addr) (e : Endpoint) :
    renameState ρ (s.updateEndpoint a e) =
      (renameState ρ s).updateEndpoint a (renameEndpoint ρ e) := by
  simp only [State.updateEndpoint, renameState]
  congr 1
  · funext x
    by_cases h : x = a <;> simp [h]

@[simp] theorem removeEndpoint (ρ : OccRenaming) (s : State) (a : Addr) :
    renameState ρ (s.removeEndpoint a) = (renameState ρ s).removeEndpoint a := by
  simp only [State.removeEndpoint, renameState]
  congr 1
  · funext x
    by_cases h : x = a <;> simp [h]

@[simp] theorem addEndpoint (ρ : OccRenaming) (s : State) (a : Addr) (e : Endpoint) :
    renameState ρ (s.addEndpoint a e) =
      (renameState ρ s).addEndpoint a (renameEndpoint ρ e) := by
  simp [State.addEndpoint]

@[simp] theorem setTracked (ρ : OccRenaming) (s : State) (id : OccId) (t : Tracked) :
    renameState ρ (s.setTracked id t) =
      (renameState ρ s).setTracked (ρ.f id) (renameTracked ρ t) := by
  simp only [State.setTracked, renameState]
  congr 1
  · funext x
    by_cases hx : x = ρ.f id
    · subst hx
      simp [ρ.gf]
    · have hg : ρ.g x ≠ id := by
        intro h
        apply hx
        rw [← h, ρ.fg]
      simp [hx, hg]

@[simp] theorem setStatus (ρ : OccRenaming) (s : State) (id : OccId) (st : OccStatus) :
    renameState ρ (s.setStatus id st) = (renameState ρ s).setStatus (ρ.f id) st := by
  simp only [State.setStatus]
  rw [tracked_f]
  cases h : s.tracked id with
  | none => simp [h]
  | some t =>
    simp only [h, Option.map_some, renameTracked.status]
    by_cases ht : t.status.terminal = true
    · simp [ht]
    · simp [ht, ActorCore.renameTracked]

@[simp] theorem setStatusIfNonterminal (ρ : OccRenaming) (s : State) (id : OccId)
    (st : OccStatus) :
    renameState ρ (s.setStatusIfNonterminal id st) =
      (renameState ρ s).setStatusIfNonterminal (ρ.f id) st := by
  simp only [State.setStatusIfNonterminal]
  rw [tracked_f]
  cases h : s.tracked id with
  | none => simp [h]
  | some t =>
    simp only [h, Option.map_some, renameTracked.status]
    by_cases ht : t.status.terminal = true
    · simp [ht]
    · simp [ht, ActorCore.renameTracked]

end renameState

namespace renameState

@[simp] theorem pendingOf (ρ : OccRenaming) (s : State) (a : Addr) :
    (renameState ρ s).pendingOf a = (s.pendingOf a).map ρ.f := by
  unfold State.pendingOf
  rw [renameState.endpoints]
  cases h : s.endpoints a <;> simp [h]

theorem dropIds (ρ : OccRenaming) (s : State) (ids : List OccId) :
    renameState ρ (s.dropIds ids) = (renameState ρ s).dropIds (ids.map ρ.f) := by
  induction ids generalizing s with
  | nil => simp [State.dropIds]
  | cons x xs ih =>
    change renameState ρ ((s.setStatusIfNonterminal x .dropped).dropIds xs)
      = ((renameState ρ s).setStatusIfNonterminal (ρ.f x) .dropped).dropIds
          (List.map ρ.f xs)
    rw [ih (s := s.setStatusIfNonterminal x .dropped)]
    rw [renameState.setStatusIfNonterminal]

@[simp] theorem clearPending (ρ : OccRenaming) (s : State) (a : Addr) :
    renameState ρ (s.clearPending a) = (renameState ρ s).clearPending a := by
  unfold State.clearPending
  rw [renameState.endpoints]
  cases h : s.endpoints a with
  | none => simp [h]
  | some e => simp [h]

end renameState

theorem mem_discardableTargeting_rename (ρ : OccRenaming) (s : State)
    (addr : Addr) (id : OccId)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc) (hid : id < s.nextOcc) :
    ρ.f id ∈ (renameState ρ s).discardableTargeting addr ↔
      id ∈ s.discardableTargeting addr := by
  rw [mem_discardableTargeting, mem_discardableTargeting]
  constructor
  · rintro ⟨hlt, t', ht', htarget, hstatus⟩
    rw [renameState.tracked_f] at ht'
    rcases Option.map_eq_some_iff.mp ht' with ⟨t, ht, rfl⟩
    exact ⟨hid, t, ht, by simpa using htarget, by simpa using hstatus⟩
  · rintro ⟨_, t, ht, htarget, hstatus⟩
    refine ⟨?_, renameTracked ρ t, ?_, by simpa using htarget, by simpa using hstatus⟩
    · simpa using hinto id hid
    · rw [renameState.tracked_f, ht]
      rfl

theorem mem_discardableTargeting_rename_iff (ρ : OccRenaming) (s : State)
    (addr : Addr) (k : OccId)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc) :
    k ∈ (renameState ρ s).discardableTargeting addr ↔
      k ∈ (s.discardableTargeting addr).map ρ.f := by
  rw [List.mem_map]
  constructor
  · intro hk
    have hklt : k < s.nextOcc := by
      have := (mem_discardableTargeting.mp hk).1
      simpa using this
    have hg : ρ.g k < s.nextOcc := hginto k hklt
    have hmem : ρ.g k ∈ s.discardableTargeting addr :=
      (mem_discardableTargeting_rename ρ s addr (ρ.g k) hinto hg).mp (by simpa [ρ.fg] using hk)
    exact ⟨ρ.g k, hmem, ρ.fg k⟩
  · rintro ⟨i, hi, hik⟩
    subst hik
    have hi_lt : i < s.nextOcc := (mem_discardableTargeting.mp hi).1
    exact (mem_discardableTargeting_rename ρ s addr i hinto hi_lt).mpr hi

theorem dropIds_tracked_eq_none {s : State} {ids : List OccId} {id : OccId}
    (h : s.tracked id = none) : (s.dropIds ids).tracked id = none := by
  induction ids generalizing s with
  | nil => simpa [State.dropIds] using h
  | cons x xs ih =>
    rw [dropIds_cons]
    apply ih
    by_cases hx : x = id
    · subst hx
      simp [State.setStatusIfNonterminal, h]
    · rw [setStatusIfNonterminal_other (s := s) (x := x) (id := id) hx]
      exact h

theorem dropIds_tracked_of_mem {s : State} {ids : List OccId} {id : OccId}
    (h : id ∈ ids) :
    (s.dropIds ids).tracked id =
      match s.tracked id with
      | none => none
      | some t => if t.status.terminal then some t else some { t with status := .dropped } := by
  induction ids generalizing s with
  | nil => simp at h
  | cons x xs ih =>
    rw [dropIds_cons]
    by_cases hx : id = x
    · subst hx
      cases htr : s.tracked id with
      | none =>
        have hset : s.setStatusIfNonterminal id .dropped = s := by
          simp [State.setStatusIfNonterminal, htr]
        rw [hset, dropIds_tracked_eq_none htr]
      | some t =>
        by_cases ht : t.status.terminal = true
        · have hset : s.setStatusIfNonterminal id .dropped = s := by
            simp [State.setStatusIfNonterminal, htr, ht]
          rw [hset, dropIds_terminal htr ht]
          simp [htr, ht]
        · have hnt : t.status.terminal = false := by simpa using ht
          have hset : s.setStatusIfNonterminal id .dropped = s.setStatus id .dropped := by
            simp [State.setStatusIfNonterminal, htr, hnt]
          rw [hset]
          have htr' : (s.setStatus id .dropped).tracked id =
              some { t with status := .dropped } := by
            simp [State.setStatus, State.setTracked, htr, hnt]
          have hterm' : ({ t with status := .dropped } : Tracked).status.terminal = true := rfl
          rw [dropIds_terminal htr' hterm']
          simp [htr, ht]
    · have hx' : x ≠ id := fun h' => hx h'.symm
      have hmem : id ∈ xs := by
        have := h
        simp only [List.mem_cons] at this
        rcases this with h' | h'
        · exact absurd h' hx
        · exact h'
      rw [ih (s := s.setStatusIfNonterminal x .dropped) hmem]
      rw [setStatusIfNonterminal_other (s := s) (x := x) (id := id) hx']

theorem dropIds_congr_mem {s : State} {l1 l2 : List OccId}
    (h : ∀ id, id ∈ l1 ↔ id ∈ l2) : s.dropIds l1 = s.dropIds l2 := by
  have htr : ∀ id, (s.dropIds l1).tracked id = (s.dropIds l2).tracked id := by
    intro id
    by_cases hid : id ∈ l1
    · rw [dropIds_tracked_of_mem hid, dropIds_tracked_of_mem ((h id).mp hid)]
    · have hid2 : id ∉ l2 := fun hh => hid ((h id).mpr hh)
      rw [dropIds_tracked_of_not_mem hid, dropIds_tracked_of_not_mem hid2]
  cases h1 : s.dropIds l1 with
  | mk e1 t1 a1 o1 =>
    cases h2 : s.dropIds l2 with
    | mk e2 t2 a2 o2 =>
      rw [State.mk.injEq]
      refine ⟨?_, ?_, ?_, ?_⟩
      · have e1' : e1 = s.endpoints := by
          have := dropIds_endpoints s l1
          rw [h1] at this
          exact this
        have e2' : e2 = s.endpoints := by
          have := dropIds_endpoints s l2
          rw [h2] at this
          exact this
        rw [e1', e2']
      · funext id
        have := htr id
        rw [h1, h2] at this
        simpa using this
      · have a1' : a1 = s.nextAddr := by
          have := dropIds_nextAddr s l1
          rw [h1] at this
          exact this
        have a2' : a2 = s.nextAddr := by
          have := dropIds_nextAddr s l2
          rw [h2] at this
          exact this
        rw [a1', a2']
      · have o1' : o1 = s.nextOcc := by
          have := dropIds_nextOcc s l1
          rw [h1] at this
          exact this
        have o2' : o2 = s.nextOcc := by
          have := dropIds_nextOcc s l2
          rw [h2] at this
          exact this
        rw [o1', o2']

theorem renameState_retireTargeting (ρ : OccRenaming) (s : State) (a : Addr)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc) :
    renameState ρ (s.retireTargeting a) = (renameState ρ s).retireTargeting a := by
  change renameState ρ ((s.clearPending a).dropIds
      ((s.clearPending a).discardableTargeting a))
    = ((renameState ρ s).clearPending a).dropIds
        (((renameState ρ s).clearPending a).discardableTargeting a)
  rw [← renameState.clearPending]
  rw [renameState.dropIds]
  have hnext : (s.clearPending a).nextOcc = s.nextOcc := by
    unfold State.clearPending
    split <;> simp [State.updateEndpoint]
  have hinto' : ∀ i, i < (s.clearPending a).nextOcc → ρ.f i < (s.clearPending a).nextOcc := by
    rw [hnext]
    exact hinto
  have hginto' : ∀ i, i < (s.clearPending a).nextOcc → ρ.g i < (s.clearPending a).nextOcc := by
    rw [hnext]
    exact hginto
  exact dropIds_congr_mem (s := renameState ρ (s.clearPending a))
    (l1 := (s.clearPending a).discardableTargeting a |> List.map ρ.f)
    (l2 := (renameState ρ (s.clearPending a)).discardableTargeting a)
    (fun id => (mem_discardableTargeting_rename_iff ρ (s.clearPending a) a id
      hinto' hginto').symm)

@[simp] theorem mem_pending_f (ρ : OccRenaming) (e : Endpoint) (id : OccId) :
    ρ.f id ∈ (renameEndpoint ρ e).pending ↔ id ∈ e.pending := by
  rw [renameEndpoint.pending, List.mem_map]
  constructor
  · rintro ⟨x, hx, hxf⟩
    rwa [ρ.injective hxf] at hx
  · intro h
    exact ⟨id, h, rfl⟩

theorem filter_ne_map (ρ : OccRenaming) (l : List OccId) (id : OccId) :
    (l.filter (fun x => x != id)).map ρ.f =
      (l.map ρ.f).filter (fun x => x != ρ.f id) := by
  rw [List.filter_map]
  congr 1
  apply List.filter_congr
  intro x _
  simp [Function.comp_def, renameEndpoint.map_ne]

@[simp] theorem renameEndpoint_actor (ρ : OccRenaming) (t : TypeTag) (st : ActorStatus)
    (l : Nat) (p : List OccId) (f : Option OccId) (started : Bool) :
    renameEndpoint ρ (.actor t st l p f started) =
      .actor t st l (p.map ρ.f) (f.map ρ.f) started := rfl

@[simp] theorem renameEndpoint_inbox (ρ : OccRenaming) (t : TypeTag) (st : InboxStatus)
    (p : List OccId) :
    renameEndpoint ρ (.inbox t st p) = .inbox t st (p.map ρ.f) := rfl

theorem step_rename {s s' : State} {e : Event} (ρ : OccRenaming)
    (hfix : ρ.f s.nextOcc = s.nextOcc)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc)
    (hs : step? s e = some s') :
    step? (renameState ρ s) (renameEvent ρ e) = some (renameState ρ s') := by
  have hfixg : ρ.g s.nextOcc = s.nextOcc := by rw [← hfix, ρ.gf, hfix]
  cases e <;> simp only [renameEvent, step?] at hs ⊢
  all_goals
    repeat' (split at hs <;> try contradiction)
  all_goals
      have hEq := Option.some.inj hs
      subst s'
      simp_all [renameTracked, OccRenaming.gf, OccRenaming.fg,
        renameState.addEndpoint, renameState.setNextAddr, renameState.setNextOcc,
        renameState.updateEndpoint, renameState.removeEndpoint, renameState.setTracked,
        renameState.setStatus, renameState.setStatusIfNonterminal, renameState.dropIds,
        renameState.clearPending, renameState_retireTargeting,
        renameEndpoint.addPending, renameEndpoint.removePending,
        renameEndpoint.pending, renameEndpoint.inFlight, renameEndpoint.accepts,
        renameEndpoint.acceptsDelivery, renameState.tracked_f, renameState.pendingOf,
        mem_pending_f, filter_ne_map, hfix, hfixg, Bool.and_eq_true, Bool.or_eq_true,
        List.mem_filter]
      try grind

end ActorCore
