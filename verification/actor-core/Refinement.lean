import Abstract
import Invariants

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

/-!
Refinement layer for the finite abstraction.

`toState` is the concretization of an abstract state.  `ofState` projects a
concrete state onto the bounded slots, sorts pending sets, forgets terminal
occurrences (they are inert), and canonicalizes occurrence identities.

The proved simulation obligation is `AbsSimulationCanonical` at the end of this
file: it quantifies over canonical concrete spellings
(`toState b (ofState b s) = s`), which is what the checker visits.  The
arbitrary-spelling renaming simulation is a documented claim boundary; the
executable step check (`ACTOR_CORE_BFS_VERIFY_STEPS=1` in `CheckBFS.lean`)
compares `stepAbsDirect` with the specification-facing step on every visited
state.
-/

namespace ActorCore

/-- Concrete state is representable at the declared bounds. -/
def Representable (b : Bounds) (s : State) : Prop :=
  repB b (ofState b s) = true

/-- Specification-facing abstract step: one concrete step followed by
    re-abstraction, enabled only when the result remains representable. -/
theorem stepAbs_sound {b : Bounds} {s s' : AbsState} {e : Event}
    (h : stepAbs b s e = some s') :
    ∃ next, step? (toState b s) e = some next ∧ s' = ofState b next := by
  unfold stepAbs at h
  split at h
  · contradiction
  · rename_i next hnext
    by_cases hrep : repB b (ofState b next) = true
    · simp only [hrep] at h
      exact ⟨next, hnext, (Option.some.inj h).symm⟩
    · simp only [hrep] at h
      contradiction

/-- Every state returned by `stepAbs` is representable. -/
theorem stepAbs_rep {b : Bounds} {s s' : AbsState} {e : Event}
    (h : stepAbs b s e = some s') : repB b s' = true := by
  unfold stepAbs at h
  split at h
  · contradiction
  · rename_i next _
    by_cases hrep : repB b (ofState b next) = true
    · simp only [hrep] at h
      have hs : s' = ofState b next := (Option.some.inj h).symm
      rw [hs]
      exact hrep
    · simp only [hrep] at h
      contradiction

theorem endpoint_mem_addrsOf {b : Bounds} {a : AbsState} {addr : Addr} {e : Endpoint}
    (he : (toState b a).endpoints addr = some e) :
    addr ∈ AbsWF.addrsOf b := by
  have ha : addr < b.maxAddrs := by
    by_cases hlt : addr < b.maxAddrs
    · exact hlt
    · have hnone : (toState b a).endpoints addr = none := by simp [toState, hlt]
      rw [hnone] at he
      cases he
  simpa [AbsWF.addrsOf] using (List.mem_range.mpr ha)

theorem tracked_mem_occsOf {b : Bounds} {a : AbsState} {id : OccId} {t : Tracked}
    (ht : (toState b a).tracked id = some t) :
    id ∈ AbsWF.occsOf b := by
  have hi : id < b.maxOccs := by
    by_cases hlt : id < b.maxOccs
    · exact hlt
    · have hnone : (toState b a).tracked id = none := by simp [toState, hlt]
      rw [hnone] at ht
      cases ht
  simpa [AbsWF.occsOf] using (List.mem_range.mpr hi)

/-- Address freshness transfers from the bounded invariant. -/
theorem checkWF_addr_lt_next {b : Bounds} {a : AbsState}
    (h : AbsWF.checkWF b (toState b a) = true) :
    ∀ {addr : Addr} {e : Endpoint},
      (toState b a).endpoints addr = some e → addr < (toState b a).nextAddr := by
  unfold AbsWF.checkWF at h
  simp only [Bool.and_eq_true, beq_iff_eq] at h
  rcases h with ⟨⟨⟨⟨⟨_, _⟩, haddrLt⟩, _⟩, _⟩, _⟩
  intro addr e he
  have ha := endpoint_mem_addrsOf he
  have hlt := List.all_eq_true.mp haddrLt addr ha
  unfold AbsWF.addrLtNext at hlt
  split at hlt
  · rename_i heq
    rw [he] at heq
    contradiction
  · rename_i e' heq
    rw [he] at heq
    injection heq with hEq
    subst e'
    simpa using hlt

/-- Occurrence freshness transfers from the bounded invariant. -/
theorem checkWF_occ_lt_next {b : Bounds} {a : AbsState}
    (h : AbsWF.checkWF b (toState b a) = true) :
    ∀ {id : OccId} {t : Tracked},
      (toState b a).tracked id = some t → id < (toState b a).nextOcc := by
  unfold AbsWF.checkWF at h
  simp only [Bool.and_eq_true, beq_iff_eq] at h
  rcases h with ⟨⟨⟨⟨⟨_, _⟩, _⟩, hoccLt⟩, _⟩, _⟩
  intro id t ht
  have hi := tracked_mem_occsOf ht
  have hlt := List.all_eq_true.mp hoccLt id hi
  unfold AbsWF.occLtNext at hlt
  split at hlt
  · rename_i heq
    rw [ht] at heq
    contradiction
  · rename_i t' heq
    rw [ht] at heq
    injection heq with hEq
    subst t'
    simpa using hlt

/-- Pending membership transfers from the bounded invariant. -/
theorem checkWF_pending_tracked {b : Bounds} {a : AbsState}
    (h : AbsWF.checkWF b (toState b a) = true) :
    ∀ {addr : Addr} {e : Endpoint} {id : OccId},
      (toState b a).endpoints addr = some e → id ∈ e.pending →
      ∃ t, (toState b a).tracked id = some t ∧ t.target = addr ∧
        t.status = .delivered := by
  unfold AbsWF.checkWF at h
  simp only [Bool.and_eq_true, beq_iff_eq] at h
  rcases h with ⟨⟨⟨⟨⟨_, _⟩, _⟩, _⟩, hendpoint⟩, _⟩
  intro addr e id he hmem
  have hep := List.all_eq_true.mp hendpoint addr (endpoint_mem_addrsOf he)
  simp only [AbsWF.endpointOk, he] at hep
  have hp : (AbsWF.pendingOk b (toState b a) addr e) = true :=
    (Bool.and_eq_true_iff.mp (Bool.and_eq_true_iff.mp hep).1).1
  unfold AbsWF.pendingOk at hp
  have hall : ((Endpoint.pending e).all (fun id =>
      id < b.maxOccs &&
      match (toState b a).tracked id with
      | some t => t.target = addr && t.status = .delivered
      | none => false)) = true := (Bool.and_eq_true_iff.mp hp).2
  have hmem' := List.all_eq_true.mp hall id hmem
  rcases Bool.and_eq_true_iff.mp hmem' with ⟨_, hmatch⟩
  cases ht : (toState b a).tracked id with
  | none =>
    rw [ht] at hmatch
    simp at hmatch
  | some t =>
    rw [ht] at hmatch
    rcases Bool.and_eq_true_iff.mp hmatch with ⟨htarget, hstatus⟩
    exact ⟨t, rfl, of_decide_eq_true htarget, of_decide_eq_true hstatus⟩

/-- In-flight membership transfers from the bounded invariant. -/
theorem checkWF_inFlight_tracked {b : Bounds} {a : AbsState}
    (h : AbsWF.checkWF b (toState b a) = true) :
    ∀ {addr : Addr} {e : Endpoint} {id : OccId},
      (toState b a).endpoints addr = some e → e.inFlight = some id →
      ∃ t, (toState b a).tracked id = some t ∧ t.target = addr ∧
        t.status = .selecting ∧ t.typeOk = true := by
  unfold AbsWF.checkWF at h
  simp only [Bool.and_eq_true, beq_iff_eq] at h
  rcases h with ⟨⟨⟨⟨⟨_, _⟩, _⟩, _⟩, hendpoint⟩, _⟩
  intro addr e id he hin
  have hep := List.all_eq_true.mp hendpoint addr (endpoint_mem_addrsOf he)
  simp only [AbsWF.endpointOk, he] at hep
  have hf : (AbsWF.inFlightOk b (toState b a) addr e) = true :=
    (Bool.and_eq_true_iff.mp (Bool.and_eq_true_iff.mp hep).1).2
  unfold AbsWF.inFlightOk at hf
  cases hfl : e.inFlight with
  | none =>
    rw [hfl] at hin
    cases hin
  | some id' =>
    rw [hfl] at hf
    simp at hf
    rcases hf with ⟨_, hmatch⟩
    have hidEq : id' = id := by
      rw [hfl] at hin
      injection hin with h
    subst id'
    cases ht : (toState b a).tracked id with
    | none =>
      rw [ht] at hmatch
      simp at hmatch
    | some t =>
      rw [ht] at hmatch
      simp only [Bool.and_eq_true_iff, decide_eq_true_eq] at hmatch
      exact ⟨t, rfl, hmatch.1.1, hmatch.1.2, hmatch.2⟩

/-- Duplicate-freedom of pending sets transfers from the bounded invariant. -/
theorem checkWF_pending_nodup {b : Bounds} {a : AbsState}
    (h : AbsWF.checkWF b (toState b a) = true) :
    ∀ {addr : Addr} {e : Endpoint},
      (toState b a).endpoints addr = some e → (Endpoint.pending e).Nodup := by
  unfold AbsWF.checkWF at h
  simp only [Bool.and_eq_true, beq_iff_eq] at h
  rcases h with ⟨⟨⟨⟨⟨_, _⟩, _⟩, _⟩, hendpoint⟩, _⟩
  intro addr e he
  have hep := List.all_eq_true.mp hendpoint addr (endpoint_mem_addrsOf he)
  simp only [AbsWF.endpointOk, he] at hep
  have hp : (AbsWF.pendingOk b (toState b a) addr e) = true :=
    (Bool.and_eq_true_iff.mp (Bool.and_eq_true_iff.mp hep).1).1
  unfold AbsWF.pendingOk at hp
  exact of_decide_eq_true (Bool.and_eq_true_iff.mp hp).1

/-- In-flight ids are absent from the pending set. -/
theorem checkWF_inFlight_not_pending {b : Bounds} {a : AbsState}
    (h : AbsWF.checkWF b (toState b a) = true) :
    ∀ {addr : Addr} {e : Endpoint} {id : OccId},
      (toState b a).endpoints addr = some e → e.inFlight = some id →
      id ∉ e.pending := by
  unfold AbsWF.checkWF at h
  simp only [Bool.and_eq_true, beq_iff_eq] at h
  rcases h with ⟨⟨⟨⟨⟨_, _⟩, _⟩, _⟩, hendpoint⟩, _⟩
  intro addr e id he hin
  have hep := List.all_eq_true.mp hendpoint addr (endpoint_mem_addrsOf he)
  simp only [AbsWF.endpointOk, he] at hep
  have hf : (AbsWF.inFlightNotPending e) = true := (Bool.and_eq_true_iff.mp hep).2
  unfold AbsWF.inFlightNotPending at hf
  cases hfl : e.inFlight with
  | none =>
    rw [hfl] at hin
    cases hin
  | some id' =>
    rw [hfl] at hf
    simp at hf
    have hidEq : id' = id := by
      rw [hfl] at hin
      injection hin with h
    subst id'
    intro hmem
    exact hf hmem

/-- The bounds-relative BFS invariant gives the structural `WellFormed`
    predicate on the concretized state. -/
theorem checkWF_wellFormed {b : Bounds} {a : AbsState}
    (h : AbsWF.checkWF b (toState b a) = true) :
    WellFormed (toState b a) :=
  { addr_lt_next := fun he => checkWF_addr_lt_next h he
    occ_lt_next := fun ht => checkWF_occ_lt_next h ht
    pending_tracked := fun he hmem => checkWF_pending_tracked h he hmem
    inFlight_tracked := fun he hin => checkWF_inFlight_tracked h he hin
    pending_nodup := fun he => checkWF_pending_nodup h he
    inFlight_not_pending := fun he hin => checkWF_inFlight_not_pending h he hin }

/-- Simulation on canonical concrete states.  `toState` is a left inverse of
    `ofState` on the canonical representative; on that set the
    specification-facing abstract step is exactly one concrete step followed
    by re-abstraction. -/
theorem abs_simulates_canonical {b : Bounds} {s s' : State} {e : Event}
    (hcanon : toState b (ofState b s) = s)
    (hrep : repB b (ofState b s') = true)
    (h : step? s e = some s') :
    stepAbs b (ofState b s) e = some (ofState b s') := by
  unfold stepAbs
  rw [hcanon, h]
  simp [hrep]

/-- A concrete state is canonical when abstraction followed by concretization
    returns it exactly.  The checker only ever visits canonical states: it
    starts from canonical initial states and `stepAbs` re-abstracts after every
    concrete step. -/
def Canonical (b : Bounds) (s : State) : Prop := toState b (ofState b s) = s

/-- Simulation obligation for canonical spellings.  Arbitrary non-canonical
    concrete spellings differ by terminal forgetting, pending-set sorting, and
    occurrence-id renaming.  The executable `stepAbsDirect` conformance check
    covers those spellings operationally, but the general renaming simulation
    is a documented claim boundary rather than a proved theorem. -/
def AbsSimulationCanonical (b : Bounds) : Prop :=
  ∀ (s : State) (e : Event) (s' : State),
    Canonical b s →
    Representable b s' →
    step? s e = some s' →
    stepAbs b (ofState b s) e = some (ofState b s')

theorem absSimulationCanonical (b : Bounds) : AbsSimulationCanonical b := by
  intro s e s' hcanon hrep hstep
  exact abs_simulates_canonical hcanon hrep hstep

end ActorCore
