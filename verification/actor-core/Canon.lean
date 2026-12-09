import Abstract
import Forget
import «Sort»
import Rename

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

theorem forgetState_apply (o : Option Tracked) :
    (match o with
     | none => none
     | some t => if t.status.terminal then none else some t) = forgetTracked o := by
  cases o <;> rfl

theorem forgetTerminalState_baseAbs_forget (b : Bounds) (s : State) :
    forgetTerminalState (baseAbs (forgetTerminal s) b) =
      forgetTerminalState (baseAbs s b) := by
  rw [AbsState.mk.injEq]
  refine ⟨rfl, ?_, rfl, rfl⟩
  simp only [baseAbs, forgetTerminalState, forgetTerminal, Array.map_ofFn]
  apply Array.ext
  · simp
  · intro i hi1 hi2
    rw [Array.getElem_ofFn, Array.getElem_ofFn]
    simp only [Function.comp_apply]
    cases h : s.tracked i with
    | none => simp [h, forgetTracked]
    | some t =>
        by_cases ht : t.status.terminal = true
        · simp [h, forgetTracked, ht]
        · simp [h, forgetTracked, ht]

theorem ofState_forgetTerminal (b : Bounds) (s : State) :
    ofState b (forgetTerminal s) = ofState b s := by
  calc
    ofState b (forgetTerminal s) =
        canon (canonOcc (forgetTerminalState (baseAbs (forgetTerminal s) b))) := by
      rw [ofState_eq_normalize_baseAbs, normalize_eq]
    _ = canon (canonOcc (forgetTerminalState (baseAbs s b))) := by
      rw [forgetTerminalState_baseAbs_forget]
    _ = ofState b s := by
      rw [ofState_eq_normalize_baseAbs, normalize_eq]

end ActorCore

namespace ActorCore

theorem insertId_pairwise (id : OccId) :
    ∀ {ids : List OccId}, ids.Pairwise (· ≤ ·) → (insertId id ids).Pairwise (· ≤ ·)
  | [], _ => by simp [insertId]
  | x :: xs, h => by
      unfold insertId
      split
      · rename_i hle
        apply List.Pairwise.cons
        · intro y hy
          rcases List.mem_cons.mp hy with rfl | hy
          · exact hle
          · exact Nat.le_trans hle (List.rel_of_pairwise_cons h hy)
        · exact h
      · rename_i hnle
        apply List.Pairwise.cons
        · intro y hy
          rw [mem_insertId] at hy
          rcases hy with rfl | hy
          · exact Nat.le_of_lt (Nat.lt_of_not_le hnle)
          · exact List.rel_of_pairwise_cons h hy
        · exact insertId_pairwise id (List.Pairwise.of_cons h)

theorem sortIds_pairwise : ∀ ids : List OccId, (sortIds ids).Pairwise (· ≤ ·)
  | [] => by simp [sortIds]
  | x :: xs => by
      have h : sortIds (x :: xs) = insertId x (sortIds xs) := by simp [sortIds]
      rw [h]
      exact insertId_pairwise x (sortIds_pairwise xs)

theorem sortIds_eq_of_perm {a b : List OccId} (h : a.Perm b) :
    sortIds a = sortIds b := by
  apply List.Perm.eq_of_pairwise (le := fun x y : OccId => x ≤ y)
  · intro x y _ _ hxy hyx
    exact Nat.le_antisymm hxy hyx
  · exact sortIds_pairwise a
  · exact sortIds_pairwise b
  · exact (sortIds_perm a).trans (h.trans (sortIds_perm b).symm)

theorem canonEndpoint_remap_withPending_sortIds (r : OccId → OccId) (e : Endpoint) :
    canonEndpoint (remapEndpoint r (e.withPending (sortIds e.pending))) =
      canonEndpoint (remapEndpoint r e) := by
  cases e <;> simp only [canonEndpoint, remapEndpoint, Endpoint.withPending,
    Endpoint.pending]
  · rw [sortIds_eq_of_perm ((sortIds_perm _).map r)]
  · rw [sortIds_eq_of_perm ((sortIds_perm _).map r)]

end ActorCore

namespace ActorCore

theorem size_endpoints_forget_baseAbs (s : State) (b : Bounds) :
    (forgetTerminalState (baseAbs s b)).endpoints.size = b.maxAddrs := by
  simp [forgetTerminalState, baseAbs]

theorem baseAbs_endpoint_none (s : State) (b : Bounds) (a : Addr)
    (h : ¬ a < b.maxAddrs) : (baseAbs s b).endpoint a = none := by
  unfold AbsState.endpoint baseAbs
  rw [Array.getD_eq_getD_getElem?, Array.getElem?_ofFn]
  simp [h]

theorem endpoint_forget_baseAbs_none (s : State) (b : Bounds) (a : Addr)
    (h : ¬ a < b.maxAddrs) :
    (forgetTerminalState (baseAbs s b)).endpoint a = none := by
  unfold AbsState.endpoint
  rw [show (forgetTerminalState (baseAbs s b)).endpoints = (baseAbs s b).endpoints
    from rfl]
  exact baseAbs_endpoint_none s b a h

theorem endpoint_forget_baseAbs (s : State) (b : Bounds) (a : Addr)
    (h : a < b.maxAddrs) :
    (forgetTerminalState (baseAbs s b)).endpoint a = s.endpoints a := by
  unfold AbsState.endpoint
  rw [show (forgetTerminalState (baseAbs s b)).endpoints = (baseAbs s b).endpoints
    from rfl]
  exact baseAbs_endpoint s b h

theorem pendingFlag_baseAbs_sortPending (b : Bounds) (s : State) (id : OccId) :
    pendingFlag (forgetTerminalState (baseAbs (sortPending s) b)) id =
      pendingFlag (forgetTerminalState (baseAbs s b)) id := by
  unfold pendingFlag
  simp only [size_endpoints_forget_baseAbs]
  apply List.any_congr rfl
  intro a
  by_cases ham : a < b.maxAddrs
  · rw [endpoint_forget_baseAbs (sortPending s) b a ham,
      endpoint_forget_baseAbs s b a ham, sortPending_endpoints]
    cases h : s.endpoints a with
    | none => simp [h]
    | some e => cases e <;> simp [h, Endpoint.withPending, Endpoint.pending, mem_sortIds] <;> rfl
  · simp [endpoint_forget_baseAbs_none (sortPending s) b a ham,
      endpoint_forget_baseAbs_none s b a ham]

theorem inFlightFlag_baseAbs_sortPending (b : Bounds) (s : State) (id : OccId) :
    inFlightFlag (forgetTerminalState (baseAbs (sortPending s) b)) id =
      inFlightFlag (forgetTerminalState (baseAbs s b)) id := by
  unfold inFlightFlag
  simp only [size_endpoints_forget_baseAbs]
  apply List.any_congr rfl
  intro a
  by_cases ham : a < b.maxAddrs
  · rw [endpoint_forget_baseAbs (sortPending s) b a ham,
      endpoint_forget_baseAbs s b a ham, sortPending_endpoints]
    cases h : s.endpoints a with
    | none => simp [h]
    | some e => cases e <;> simp [h, Endpoint.withPending, Endpoint.inFlight] <;> rfl
  · simp [endpoint_forget_baseAbs_none (sortPending s) b a ham,
      endpoint_forget_baseAbs_none s b a ham]

end ActorCore

namespace ActorCore

theorem occKey_baseAbs_sortPending (b : Bounds) (s : State) (t : Tracked) :
    occKey (forgetTerminalState (baseAbs (sortPending s) b)) t =
      occKey (forgetTerminalState (baseAbs s b)) t := by
  unfold occKey
  rw [pendingFlag_baseAbs_sortPending, inFlightFlag_baseAbs_sortPending]

theorem filterMap_congr_left' {α β : Type} {l : List α} {f g : α → Option β}
    (h : ∀ a, a ∈ l → f a = g a) : l.filterMap f = l.filterMap g := by
  induction l with
  | nil => rw [List.filterMap_nil, List.filterMap_nil]
  | cons x xs ih =>
      rw [List.filterMap_cons, List.filterMap_cons,
        h x (List.mem_cons_self ..),
        ih (fun a ha => h a (List.mem_cons_of_mem _ ha))]

theorem tracked_forget_baseAbs_sortPending (b : Bounds) (s : State) :
    (forgetTerminalState (baseAbs (sortPending s) b)).tracked =
      (forgetTerminalState (baseAbs s b)).tracked := by
  simp [forgetTerminalState, baseAbs, sortPending]

theorem trackedAt_forget_baseAbs_sortPending (b : Bounds) (s : State) (id : OccId) :
    (forgetTerminalState (baseAbs (sortPending s) b)).trackedAt id =
      (forgetTerminalState (baseAbs s b)).trackedAt id := by
  unfold AbsState.trackedAt
  rw [tracked_forget_baseAbs_sortPending]

theorem occEntries_baseAbs_sortPending (b : Bounds) (s : State) :
    occEntries (forgetTerminalState (baseAbs (sortPending s) b)) =
      occEntries (forgetTerminalState (baseAbs s b)) := by
  unfold occEntries
  have hno : (forgetTerminalState (baseAbs (sortPending s) b)).nextOcc =
      (forgetTerminalState (baseAbs s b)).nextOcc := rfl
  rw [hno]
  apply filterMap_congr_left'
  intro id _
  rw [trackedAt_forget_baseAbs_sortPending]

theorem occSorted_baseAbs_sortPending (b : Bounds) (s : State) :
    occSorted (forgetTerminalState (baseAbs (sortPending s) b)) =
      occSorted (forgetTerminalState (baseAbs s b)) := by
  unfold occSorted
  have hkey :
      (occEntries (forgetTerminalState (baseAbs (sortPending s) b))).map
          (fun t => (occKey (forgetTerminalState (baseAbs (sortPending s) b)) t, t)) =
        (occEntries (forgetTerminalState (baseAbs s b))).map
          (fun t => (occKey (forgetTerminalState (baseAbs s b)) t, t)) := by
    rw [occEntries_baseAbs_sortPending]
    apply List.map_congr_left
    intro t _
    rw [occKey_baseAbs_sortPending]
  rw [hkey]

theorem occRemap_baseAbs_sortPending (b : Bounds) (s : State) :
    occRemap (forgetTerminalState (baseAbs (sortPending s) b)) =
      occRemap (forgetTerminalState (baseAbs s b)) := by
  unfold occRemap
  rw [occSorted_baseAbs_sortPending]

end ActorCore

namespace ActorCore

theorem ofState_sortPending (b : Bounds) (s : State) :
    ofState b (sortPending s) = ofState b s := by
  rw [AbsState.mk.injEq]
  refine ⟨?_, ?_, ?_, ?_⟩
  · apply Array.ext
    · rw [size_endpoints_ofState, size_endpoints_ofState]
    · intro i hi1 hi2
      have hi : i < b.maxAddrs := by
        simpa [size_endpoints_ofState] using hi1
      have h1 := endpoints_ofState_getElem? (sortPending s) b hi
      have h2 := endpoints_ofState_getElem? s b hi
      apply Option.some.inj
      rw [← Array.getElem?_eq_getElem hi1, ← Array.getElem?_eq_getElem hi2, h1, h2]
      congr 1
      cases hs : s.endpoints i with
      | none => simp [hs, sortPending_endpoints]
      | some e =>
          simp only [hs, sortPending_endpoints, Option.map_some]
          rw [occRemap_baseAbs_sortPending]
          rw [canonEndpoint_remap_withPending_sortIds]
  · apply Array.ext
    · rw [size_tracked_ofState, size_tracked_ofState]
    · intro i hi1 hi2
      have hi : i < b.maxOccs := by
        simpa [size_tracked_ofState] using hi1
      have h1 := tracked_ofState_getElem? (sortPending s) b hi
      have h2 := tracked_ofState_getElem? s b hi
      apply Option.some.inj
      rw [← Array.getElem?_eq_getElem hi1, ← Array.getElem?_eq_getElem hi2, h1, h2,
        occSorted_baseAbs_sortPending]
  · simp [ofState_eq_normalize_baseAbs, normalize_eq, canon, canonOcc,
      forgetTerminalState, baseAbs, sortPending]
  · simp [ofState_eq_normalize_baseAbs, normalize_eq, canon, canonOcc,
      forgetTerminalState, baseAbs, sortPending]

end ActorCore

namespace ActorCore

theorem ofState_sortPending_forgetTerminal (b : Bounds) (s : State) :
    ofState b (sortPending (forgetTerminal s)) = ofState b s := by
  rw [ofState_sortPending, ofState_forgetTerminal]

theorem baseAbs_toState_ofState (b : Bounds) (s : State) :
    baseAbs (toState b (ofState b s)) b = ofState b s := by
  rw [AbsState.mk.injEq]
  refine ⟨?_, ?_, ?_, ?_⟩
  · simp only [baseAbs]
    apply Array.ext
    · rw [Array.size_ofFn, size_endpoints_ofState]
    · intro i hi1 hi2
      have hi : i < b.maxAddrs := by simpa [size_endpoints_ofState] using hi2
      rw [Array.getElem_ofFn]
      simp [toState, AbsState.endpoint, hi, Array.getD_eq_getD_getElem?,
        Array.getElem?_eq_getElem hi2]
  · simp only [baseAbs]
    apply Array.ext
    · rw [Array.size_ofFn, size_tracked_ofState]
    · intro i hi1 hi2
      have hi : i < b.maxOccs := by simpa [size_tracked_ofState] using hi2
      rw [Array.getElem_ofFn]
      simp [toState, AbsState.trackedAt, hi, Array.getD_eq_getD_getElem?,
        Array.getElem?_eq_getElem hi2]
  · simp [toState, baseAbs]
  · simp [toState, baseAbs]

theorem ofState_toState_ofState (b : Bounds) (s : State)
    (h : normalize (ofState b s) = ofState b s) :
    ofState b (toState b (ofState b s)) = ofState b s := by
  rw [ofState_eq_normalize_baseAbs, baseAbs_toState_ofState, h]

end ActorCore

namespace ActorCore

theorem ofState_renameState (b : Bounds) (ρ : OccRenaming) (s : State)
    (h : forgetTerminalState (baseAbs (renameState ρ s) b) =
      forgetTerminalState (baseAbs s b)) :
    ofState b (renameState ρ s) = ofState b s := by
  calc
    ofState b (renameState ρ s) =
        canon (canonOcc (forgetTerminalState (baseAbs (renameState ρ s) b))) := by
      rw [ofState_eq_normalize_baseAbs, normalize_eq]
    _ = canon (canonOcc (forgetTerminalState (baseAbs s b))) := by
      rw [h]
    _ = ofState b s := by
      rw [ofState_eq_normalize_baseAbs, normalize_eq]

end ActorCore
