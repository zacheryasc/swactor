import Simulation

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

theorem occKeyLe_antisym {a b : OccKey} (h1 : occKeyLe a b = true) (h2 : occKeyLe b a = true) :
    a = b := by
  unfold occKeyLe at h1 h2
  repeat' (split at h1 <;> split at h2)
  all_goals
    simp_all
    try omega
    try (ext <;> omega)
    try (cases a; cases b; simp_all; omega)

end ActorCore

namespace ActorCore

theorem occKeyLe_trans (a b c : OccKey)
    (h1 : occKeyLe a b = true) (h2 : occKeyLe b c = true) : occKeyLe a c = true := by
  unfold occKeyLe at *
  repeat' (split at h1 <;> split at h2 <;> split)
  all_goals
    simp_all
    try omega

theorem occKeyLe_total (a b : OccKey) : (occKeyLe a b || occKeyLe b a) = true := by
  unfold occKeyLe
  repeat' (split)
  all_goals
    simp_all
    try omega

end ActorCore

namespace ActorCore

theorem range_map_g_perm {N : Nat} {ρ : OccRenaming}
    (hfix : ρ.f N = N)
    (hinto : ∀ i, i < N → ρ.f i < N)
    (hginto : ∀ i, i < N → ρ.g i < N) :
    ((List.range N).map ρ.g).Perm (List.range N) := by
  have hgN : ρ.g N = N := by rw [← hfix, ρ.gf, hfix]
  have hnodup : ((List.range N).map ρ.g).Nodup := by
    have hmap : List.Pairwise (fun x y => x ≠ y) ((List.range N).map ρ.g) :=
      List.Pairwise.map ρ.g (S := fun x y => x ≠ y)
        (fun a b hne heq => hne ((ρ.g_eq_iff a b).mp heq)) (List.nodup_range)
    simpa [List.Nodup] using hmap
  apply (List.perm_ext_iff_of_nodup hnodup List.nodup_range).mpr
  intro x
  constructor
  · intro hx
    rcases List.mem_map.mp hx with ⟨i, hi, rfl⟩
    exact List.mem_range.mpr (hginto i (List.mem_range.mp hi))
  · intro hx
    have hxN : x < N := List.mem_range.mp hx
    have hfN : ρ.f x < N := hinto x hxN
    refine List.mem_map.mpr ⟨ρ.f x, List.mem_range.mpr hfN, ?_⟩
    exact ρ.gf x

end ActorCore


namespace ActorCore

@[simp] theorem option_match_self {α : Type} (o : Option α) :
    (match o with | none => none | some t => some t) = o := by
  cases o <;> rfl

def keepNonterminal (t : Tracked) : Option Tracked :=
  if t.status.terminal then none else some t

@[simp] theorem trackedAt_forgetTerminalState (a : AbsState) (i : OccId) :
    (forgetTerminalState a).trackedAt i = (a.trackedAt i).bind keepNonterminal := by
  unfold AbsState.trackedAt forgetTerminalState
  simp only [Array.getD_eq_getD_getElem?, Array.getElem?_map]
  cases h : a.tracked[i]? with
  | none => simp [h]
  | some o =>
    cases o with
    | none => simp [h]
    | some t => by_cases ht : t.status.terminal = true <;>
        simp [h, ht, keepNonterminal]

theorem bind_keep_map_rename (ρ : OccRenaming) (o : Option Tracked) :
    (o.bind keepNonterminal).map (renameTracked ρ) =
      (o.map (renameTracked ρ)).bind keepNonterminal := by
  cases o with
  | none => rfl
  | some t =>
    by_cases ht : t.status.terminal = true <;>
      simp [keepNonterminal, renameTracked, ht]

theorem trackedAt_baseAbs_rename {s : State} (b : Bounds) (wf : WellFormed s)
    (ρ : OccRenaming) (hN : s.nextOcc ≤ b.maxOccs)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc)
    (hgfix : ∀ k, s.nextOcc ≤ k → ρ.g k = k) (i : OccId) :
    (forgetTerminalState (baseAbs (renameState ρ s) b)).trackedAt i =
      ((forgetTerminalState (baseAbs s b)).trackedAt (ρ.g i)).map (renameTracked ρ) := by
  simp only [trackedAt_forgetTerminalState]
  by_cases hi : i < b.maxOccs
  · have hgi_lt : ρ.g i < b.maxOccs := by
      by_cases hiN : i < s.nextOcc
      · exact Nat.lt_of_lt_of_le (hginto i hiN) hN
      · have hiN' : s.nextOcc ≤ i := Nat.le_of_not_lt hiN
        rw [hgfix i hiN']; exact hi
    rw [baseAbs_trackedAt (renameState ρ s) b hi, baseAbs_trackedAt s b hgi_lt]
    simp only [renameState]
    exact (bind_keep_map_rename ρ (s.tracked (ρ.g i))).symm
  · have hiN : s.nextOcc ≤ i := Nat.le_trans hN (Nat.le_of_not_lt hi)
    rw [hgfix i hiN]
    have h1 : (baseAbs (renameState ρ s) b).trackedAt i = none := by
      simp [AbsState.trackedAt, baseAbs, Array.getD_eq_getD_getElem?, Array.getElem?_ofFn, hi]
    have h2 : (baseAbs s b).trackedAt i = none := by
      simp [AbsState.trackedAt, baseAbs, Array.getD_eq_getD_getElem?, Array.getElem?_ofFn, hi]
    rw [h1, h2]
    simp

end ActorCore

namespace ActorCore

theorem filterMap_trackedAt (a : AbsState) (l : List OccId) :
    List.filterMap (fun id => match a.trackedAt id with
      | none => none | some t => some t) l =
    List.filterMap (fun id => a.trackedAt id) l := by
  apply filterMap_congr_left'
  intro id _
  cases a.trackedAt id <;> rfl

theorem occEntries_eq (a : AbsState) :
    occEntries a =
      List.filterMap (fun id => a.trackedAt id) (List.range a.nextOcc) := by
  unfold occEntries
  apply filterMap_congr_left'
  intro id _
  cases a.trackedAt id <;> rfl

theorem occEntries_rename_perm {s : State} (b : Bounds) (wf : WellFormed s)
    (ρ : OccRenaming) (hN : s.nextOcc ≤ b.maxOccs)
    (hfN : ρ.f s.nextOcc = s.nextOcc)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc)
    (hgfix : ∀ k, s.nextOcc ≤ k → ρ.g k = k) :
    List.Perm
      (occEntries (forgetTerminalState (baseAbs (renameState ρ s) b)))
      ((occEntries (forgetTerminalState (baseAbs s b))).map (renameTracked ρ)) := by
  have hnext0 : (forgetTerminalState (baseAbs s b)).nextOcc = s.nextOcc := by
    simp [forgetTerminalState, baseAbs]
  have hnext1 : (forgetTerminalState (baseAbs (renameState ρ s) b)).nextOcc = s.nextOcc := by
    simp [forgetTerminalState, baseAbs, renameState]
  have hgperm : ((List.range s.nextOcc).map ρ.g).Perm (List.range s.nextOcc) :=
    range_map_g_perm hfN hinto hginto
  rw [occEntries_eq, occEntries_eq, hnext0, hnext1, List.map_filterMap]
  let gfun : OccId → Option Tracked := fun i =>
    ((forgetTerminalState (baseAbs s b)).trackedAt i).map (renameTracked ρ)
  change List.Perm
    (List.filterMap (fun i => (forgetTerminalState (baseAbs (renameState ρ s) b)).trackedAt i)
      (List.range s.nextOcc))
    (List.filterMap gfun (List.range s.nextOcc))
  have hfun : (fun i => (forgetTerminalState (baseAbs (renameState ρ s) b)).trackedAt i) =
      fun i => gfun (ρ.g i) := by
    funext i
    exact trackedAt_baseAbs_rename b wf ρ hN hinto hginto hgfix i
  rw [filterMap_congr_left' (l := List.range s.nextOcc) (fun i _ => congrFun hfun i)]
  change List.Perm (List.filterMap (gfun ∘ ρ.g) (List.range s.nextOcc))
    (List.filterMap gfun (List.range s.nextOcc))
  rw [← List.filterMap_map]
  exact List.Perm.filterMap gfun hgperm

end ActorCore

namespace ActorCore

theorem pendingFlag_baseAbs_rename {s : State} (b : Bounds) (ρ : OccRenaming) (id : OccId) :
    pendingFlag (baseAbs (renameState ρ s) b) (ρ.f id) =
      pendingFlag (baseAbs s b) id := by
  unfold pendingFlag
  rw [size_endpoints_baseAbs, size_endpoints_baseAbs]
  rw [List.any_congr rfl (fun a => ?_)]
  by_cases ha : a < b.maxAddrs
  · rw [baseAbs_endpoint (renameState ρ s) b ha, baseAbs_endpoint s b ha]
    simp only [renameState.endpoints, Option.map_map, Function.comp_def]
    rcases he : s.endpoints a with _ | e
    · simp
    · simp only [Option.map_some]
      have := mem_pending_f ρ e id
      simp only [renameEndpoint.pending] at this
      by_cases hm : id ∈ e.pending
      · have hm' : ρ.f id ∈ e.pending.map ρ.f := List.mem_map.mpr ⟨id, hm, rfl⟩
        simp [hm, hm']
      · have hm' : ρ.f id ∉ e.pending.map ρ.f := by
          intro hmem
          rcases List.mem_map.mp hmem with ⟨x, hx, hxf⟩
          have hxid : x = id := ρ.injective hxf
          exact hm (hxid ▸ hx)
        simp [hm, hm']
  · rw [baseAbs_endpoint_none (renameState ρ s) b a ha,
      baseAbs_endpoint_none s b a ha]

theorem inFlightFlag_baseAbs_rename {s : State} (b : Bounds) (ρ : OccRenaming) (id : OccId) :
    inFlightFlag (baseAbs (renameState ρ s) b) (ρ.f id) =
      inFlightFlag (baseAbs s b) id := by
  unfold inFlightFlag
  rw [size_endpoints_baseAbs, size_endpoints_baseAbs]
  rw [List.any_congr rfl (fun a => ?_)]
  by_cases ha : a < b.maxAddrs
  · rw [baseAbs_endpoint (renameState ρ s) b ha, baseAbs_endpoint s b ha]
    simp only [renameState.endpoints, Option.map_map, Function.comp_def]
    rcases he : s.endpoints a with _ | e
    · simp
    · simp only [Option.map_some, renameEndpoint.inFlight]
      by_cases hin : e.inFlight = some id
      · have hin' : e.inFlight.map ρ.f = some (ρ.f id) := by rw [hin]; rfl
        simp [hin, hin']
      · have hin' : e.inFlight.map ρ.f ≠ some (ρ.f id) := by
          intro h
          rcases Option.map_eq_some_iff.mp h with ⟨x, hx, hxf⟩
          have hxid : x = id := ρ.injective hxf
          exact hin (hxid ▸ hx)
        by_cases hmap : ∃ x, e.inFlight = some x ∧ ρ.f x = ρ.f id
        · rcases hmap with ⟨x, hx, hxf⟩
          have hxid : x = id := ρ.injective hxf
          exact False.elim (hin (hxid ▸ hx))
        · simp [hin, show e.inFlight.map ρ.f ≠ some (ρ.f id) from hin']
  · rw [baseAbs_endpoint_none (renameState ρ s) b a ha,
      baseAbs_endpoint_none s b a ha]

end ActorCore

namespace ActorCore

theorem occKey_baseAbs_rename {s : State} (b : Bounds) (ρ : OccRenaming) (t : Tracked) :
    occKey (baseAbs (renameState ρ s) b) (renameTracked ρ t) =
      occKey (baseAbs s b) t := by
  unfold occKey
  simp only [renameTracked]
  simp only [pendingFlag_baseAbs_rename b ρ t.occ.id, inFlightFlag_baseAbs_rename b ρ t.occ.id]
  rfl

end ActorCore

namespace ActorCore

theorem occSorted_perm_entries (a : AbsState) :
    (occSorted a).Perm (occEntries a) := by
  unfold occSorted
  have h := (List.mergeSort_perm
    ((occEntries a).map (fun t => (occKey a t, t)))
    (fun p q : OccKey × Tracked => occKeyLe p.1 q.1)).map Prod.snd
  simpa [List.map_map, Function.comp_def] using h

theorem occSorted_keys_perm_of_entries_perm (ρ : OccRenaming) {a0 a1 : AbsState}
    (hρ : ∀ t, occKey a1 (renameTracked ρ t) = occKey a0 t)
    (h : List.Perm (occEntries a1) ((occEntries a0).map (renameTracked ρ))) :
    List.Perm ((occSorted a1).map (fun t => occKey a1 t))
      ((occSorted a0).map (fun t => occKey a0 t)) := by
  have h1 : List.Perm ((occSorted a1).map (fun t => occKey a1 t))
      ((occEntries a1).map (fun t => occKey a1 t)) :=
    (occSorted_perm_entries a1).map _
  have h2 : List.Perm ((occEntries a1).map (fun t => occKey a1 t))
      (((occEntries a0).map (renameTracked ρ)).map (fun t => occKey a1 t)) :=
    h.map _
  have h2' : ((occEntries a0).map (renameTracked ρ)).map (fun t => occKey a1 t) =
      (occEntries a0).map (fun t => occKey a0 t) := by
    rw [List.map_map]
    apply List.map_congr_left
    intro t _
    exact hρ t
  have h3 : List.Perm (((occEntries a0).map (renameTracked ρ)).map (fun t => occKey a1 t))
      ((occEntries a0).map (fun t => occKey a0 t)) := by rw [h2']
  have h4 : List.Perm ((occEntries a0).map (fun t => occKey a0 t))
      ((occSorted a0).map (fun t => occKey a0 t)) :=
    ((occSorted_perm_entries a0).map _).symm
  exact h1.trans (h2.trans (h3.trans h4))

end ActorCore

namespace ActorCore

end ActorCore

namespace ActorCore

theorem occSorted_keys_eq (a : AbsState) :
    (occSorted a).map (fun t => occKey a t) =
      (((occEntries a).map (fun t => (occKey a t, t))).mergeSort
        (fun p q : OccKey × Tracked => occKeyLe p.1 q.1)).map Prod.fst := by
  unfold occSorted
  simp only [List.map_map, Function.comp_def]
  apply List.map_congr_left
  intro p hp
  have hp' : p ∈ (occEntries a).map (fun t => (occKey a t, t)) :=
    (List.mergeSort_perm _ (fun p q : OccKey × Tracked => occKeyLe p.1 q.1)).mem_iff.mp hp
  rcases List.mem_map.mp hp' with ⟨t, ht, rfl⟩
  rfl

theorem occSorted_keys_pairwise (a : AbsState) :
    List.Pairwise (fun x y => occKeyLe x y = true)
      ((occSorted a).map (fun t => occKey a t)) := by
  rw [occSorted_keys_eq]
  rw [List.map_mergeSort (s := fun x y : OccKey => occKeyLe x y)]
  · exact List.pairwise_mergeSort occKeyLe_trans occKeyLe_total _
  · intro p _ q _; rfl

end ActorCore

namespace ActorCore

theorem occSorted_keys_eq_rename (ρ : OccRenaming) {a0 a1 : AbsState}
    (hρ : ∀ t, occKey a1 (renameTracked ρ t) = occKey a0 t)
    (h : List.Perm (occEntries a1) ((occEntries a0).map (renameTracked ρ))) :
    (occSorted a1).map (fun t => occKey a1 t) =
      (occSorted a0).map (fun t => occKey a0 t) :=
  List.Perm.eq_of_pairwise
    (fun x y _ _ hxy hyx => occKeyLe_antisym hxy hyx)
    (occSorted_keys_pairwise a1) (occSorted_keys_pairwise a0)
    (occSorted_keys_perm_of_entries_perm ρ hρ h)

end ActorCore

namespace ActorCore

theorem tracked_reindex_eq_of_occKey_eq {a0 a1 : AbsState} {t0 t1 : Tracked} {i : OccId}
    (h : occKey a1 t1 = occKey a0 t0) :
    { t0 with occ := { t0.occ with id := i } } =
      { t1 with occ := { t1.occ with id := i } } := by
  rcases t0 with ⟨⟨id0, tag0, val0⟩, target0, status0, typeOk0⟩
  rcases t1 with ⟨⟨id1, tag1, val1⟩, target1, status1, typeOk1⟩
  simp only [occKey, statusRank] at h
  cases status0 <;> cases status1 <;>
    cases typeOk0 <;> cases typeOk1 <;> simp_all

end ActorCore

namespace ActorCore

theorem canonOcc_tracked_eq_of_keys_eq {a0 a1 : AbsState}
    (hsize : a1.tracked.size = a0.tracked.size)
    (hkeys : (occSorted a1).map (fun t => occKey a1 t) =
      (occSorted a0).map (fun t => occKey a0 t)) :
    (canonOcc a1).tracked = (canonOcc a0).tracked := by
  apply Array.ext
  · simp [canonOcc, hsize]
  · intro i hi1 hi2
    have hi1' : i < a1.tracked.size := by simpa [canonOcc] using hi1
    have hi2' : i < a0.tracked.size := by simpa [canonOcc] using hi2
    simp only [canonOcc, Array.getElem_ofFn]
    have hkey := congrArg (fun l => l[i]?) hkeys
    simp only [List.getElem?_map] at hkey
    cases h1 : (occSorted a1)[i]? with
    | none =>
      cases h0 : (occSorted a0)[i]? with
      | none => rfl
      | some t0 => simp [h1, h0] at hkey
    | some t1 =>
      cases h0 : (occSorted a0)[i]? with
      | none => simp [h1, h0] at hkey
      | some t0 =>
        simp only [h1, h0, Option.map_some, Option.some.injEq] at hkey
        change some { t1 with occ := { t1.occ with id := i } } =
          some { t0 with occ := { t0.occ with id := i } }
        exact congrArg some (tracked_reindex_eq_of_occKey_eq (i := i) hkey).symm

end ActorCore
