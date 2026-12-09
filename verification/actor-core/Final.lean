import Simulation
import SimulationFull
import Canon
import Forget
import Rename
import «Sort»
import Represent
import Live
import Refinement

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

/-! ## Forgetting terminal slots does not change occurrence flags -/

theorem pendingFlag_forgetTerminalState (a : AbsState) (id : OccId) :
    pendingFlag (forgetTerminalState a) id = pendingFlag a id := by
  unfold pendingFlag forgetTerminalState
  rfl

theorem inFlightFlag_forgetTerminalState (a : AbsState) (id : OccId) :
    inFlightFlag (forgetTerminalState a) id = inFlightFlag a id := by
  unfold inFlightFlag forgetTerminalState
  rfl

theorem occKey_forgetTerminalState (a : AbsState) (t : Tracked) :
    occKey (forgetTerminalState a) t = occKey a t := by
  unfold occKey
  rw [pendingFlag_forgetTerminalState, inFlightFlag_forgetTerminalState]

theorem occKey_forgetTerminalState_baseAbs_rename {s : State} (b : Bounds) (ρ : OccRenaming)
    (t : Tracked) :
    occKey (forgetTerminalState (baseAbs (renameState ρ s) b)) (renameTracked ρ t) =
      occKey (forgetTerminalState (baseAbs s b)) t := by
  rw [occKey_forgetTerminalState, occKey_forgetTerminalState]
  exact occKey_baseAbs_rename b ρ t

/-! ## Tracked-array lookup across a renaming -/

/-- The renaming form of `trackedAt` at ids below `nextOcc`, avoiding the
global fixed-point hypothesis needed by `SimulationFull`. -/
theorem trackedAt_forget_baseAbs_rename {s : State} (b : Bounds) (wf : WellFormed s)
    (ρ : OccRenaming) (hN : s.nextOcc ≤ b.maxOccs)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc)
    {i : OccId} (hiN : i < s.nextOcc) :
    (forgetTerminalState (baseAbs (renameState ρ s) b)).trackedAt i =
      ((forgetTerminalState (baseAbs s b)).trackedAt (ρ.g i)).map (renameTracked ρ) := by
  simp only [trackedAt_forgetTerminalState]
  have hgi_lt : ρ.g i < b.maxOccs := Nat.lt_of_lt_of_le (hginto i hiN) hN
  have hi_lt : i < b.maxOccs := Nat.lt_of_lt_of_le hiN hN
  rw [baseAbs_trackedAt (renameState ρ s) b hi_lt, baseAbs_trackedAt s b hgi_lt]
  simp only [renameState]
  exact (bind_keep_map_rename ρ (s.tracked (ρ.g i))).symm

/-- Occurrence lists are related by the renaming, using only the hypotheses
that hold below `nextOcc`. -/
theorem occEntries_rename_perm_lt {s : State} (b : Bounds) (wf : WellFormed s)
    (ρ : OccRenaming) (hN : s.nextOcc ≤ b.maxOccs)
    (hfN : ρ.f s.nextOcc = s.nextOcc)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc) :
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
    by_cases hi : i < s.nextOcc
    · exact trackedAt_forget_baseAbs_rename b wf ρ hN hinto hginto hi
    · have h1 : (forgetTerminalState (baseAbs (renameState ρ s) b)).trackedAt i = none := by
        rw [trackedAt_forgetTerminalState]
        by_cases hiM : i < b.maxOccs
        · rw [baseAbs_trackedAt (renameState ρ s) b hiM]
          cases hs : s.tracked (ρ.g i) with
          | none => simp [renameState, hs]
          | some t =>
              exact absurd (by simpa [ρ.fg] using hinto (ρ.g i) (wf.occ_lt_next hs)) hi
        · simp [baseAbs, AbsState.trackedAt, Array.getD_eq_getD_getElem?,
            Array.getElem?_ofFn, hiM]
      have h2 : (forgetTerminalState (baseAbs s b)).trackedAt (ρ.g i) = none := by
        rw [trackedAt_forgetTerminalState]
        by_cases hgiM : ρ.g i < b.maxOccs
        · rw [baseAbs_trackedAt s b hgiM]
          cases hs : s.tracked (ρ.g i) with
          | none => rfl
          | some t =>
              exact absurd (by simpa [ρ.fg] using hinto (ρ.g i) (wf.occ_lt_next hs)) hi
        · simp [baseAbs, AbsState.trackedAt, Array.getD_eq_getD_getElem?,
            Array.getElem?_ofFn, hgiM]
      rw [h1]
      change none = Option.map (renameTracked ρ)
        ((forgetTerminalState (baseAbs s b)).trackedAt (ρ.g i))
      rw [h2]
      rfl
  rw [show (fun i => (forgetTerminalState (baseAbs (renameState ρ s) b)).trackedAt i) =
      (fun i => gfun (ρ.g i)) from hfun]
  change List.Perm (List.filterMap (gfun ∘ ρ.g) (List.range s.nextOcc))
    (List.filterMap gfun (List.range s.nextOcc))
  rw [← List.filterMap_map]
  exact List.Perm.filterMap gfun hgperm

/-- The key sequences of the two forgotten abstract states agree. -/
theorem occSorted_keys_eq_rename_forget {s : State} (b : Bounds) (wf : WellFormed s)
    (ρ : OccRenaming) (hN : s.nextOcc ≤ b.maxOccs)
    (hfN : ρ.f s.nextOcc = s.nextOcc)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc) :
    (occSorted (forgetTerminalState (baseAbs (renameState ρ s) b))).map
        (fun t => occKey (forgetTerminalState (baseAbs (renameState ρ s) b)) t) =
      (occSorted (forgetTerminalState (baseAbs s b))).map
        (fun t => occKey (forgetTerminalState (baseAbs s b)) t) := by
  apply occSorted_keys_eq_rename ρ
    (hρ := fun t => occKey_forgetTerminalState_baseAbs_rename b ρ t)
  exact occEntries_rename_perm_lt b wf ρ hN hfN hinto hginto

end ActorCore

namespace ActorCore

/-! ## Index/rank lemmas for `occRemap` -/

/-- The `find?` used by `occRemap` returns the position of a unique occurrence id. -/
theorem find_zipIdx_occ_id {l : List Tracked} {t : Tracked} {k n : Nat}
    (hl : l[k]? = some t) (hnd : (l.map (fun u => u.occ.id)).Nodup) :
    ((l.zipIdx n).map (fun e => (e.1.occ.id, e.2))).find?
        (fun p => p.1 = t.occ.id) = some (t.occ.id, n + k) := by
  induction k generalizing l n with
  | zero =>
      cases l with
      | nil => simp at hl
      | cons a as =>
          simp only [List.getElem?_cons_zero, Option.some.injEq] at hl
          subst hl
          simp [List.zipIdx_cons]
  | succ k ih =>
      cases l with
      | nil => simp at hl
      | cons a as =>
          simp only [List.getElem?_cons_succ] at hl
          have hnd' : (as.map (fun u => u.occ.id)).Nodup := (List.nodup_cons.mp hnd).2
          have hnotin : a.occ.id ∉ as.map (fun u => u.occ.id) := (List.nodup_cons.mp hnd).1
          have htmem : t ∈ as := List.mem_of_getElem? hl
          have hidmem : t.occ.id ∈ as.map (fun u => u.occ.id) := List.mem_map.mpr ⟨t, htmem, rfl⟩
          have hne : ¬ (a.occ.id = t.occ.id) := fun h => hnotin (h ▸ hidmem)
          have htail := ih (l := as) (n := n + 1) hl hnd'
          rw [List.zipIdx_cons, List.map_cons, List.find?_cons]
          simp only [hne, Bool.false_eq_true, ↓reduceIte]
          rw [htail]
          simp only [decide_false, Bool.false_eq_true, ↓reduceIte, Option.some.injEq,
            Prod.mk.injEq]
          constructor
          · trivial
          · omega

theorem occRemap_eq_of_getElem? {a : AbsState} {k : Nat} {t : Tracked}
    (h : (occSorted a)[k]? = some t)
    (hnd : ((occSorted a).map (fun u => u.occ.id)).Nodup) :
    occRemap a t.occ.id = k := by
  unfold occRemap
  have hfind := find_zipIdx_occ_id (l := occSorted a) (n := 0) h hnd
  simp only [Nat.zero_add] at hfind
  simp only
  rw [hfind]

/-- Alignment: every tracked occurrence stored at slot `id` carries `id`. -/
def AlignedBelow (N : Nat) (a : AbsState) : Prop :=
  ∀ id, id < N → ∀ t, a.trackedAt id = some t → t.occ.id = id

theorem trackedAt_forget_baseAbs_some {s' : State} {b : Bounds} {id : OccId} {t : Tracked}
    (h : (forgetTerminalState (baseAbs s' b)).trackedAt id = some t) :
    s'.tracked id = some t := by
  have hbase := (forgetTerminalState_trackedAt_some h).1
  have hidlt : id < b.maxOccs := by
    by_cases hge : id < b.maxOccs
    · exact hge
    · have hnone : (baseAbs s' b).trackedAt id = none := by
        unfold AbsState.trackedAt
        rw [Array.getD_eq_getD_getElem?]
        have hsize : (baseAbs s' b).tracked.size = b.maxOccs := by simp [baseAbs]
        have hle : (baseAbs s' b).tracked.size ≤ id := by
          rw [hsize]; exact Nat.le_of_not_lt hge
        rw [Array.getElem?_eq_none hle]
        rfl
      rw [hnone] at hbase
      cases hbase
  rw [← baseAbs_trackedAt s' b hidlt]
  exact hbase

theorem alignedBelow_forget_baseAbs {s : State} {b : Bounds}
    (hid : ∀ id t, s.tracked id = some t → t.occ.id = id) :
    AlignedBelow s.nextOcc (forgetTerminalState (baseAbs s b)) := by
  intro id _ t h
  exact hid id t (trackedAt_forget_baseAbs_some h)

theorem alignedBelow_forget_baseAbs_rename {s : State} {b : Bounds} {ρ : OccRenaming}
    (hid : ∀ id t, s.tracked id = some t → t.occ.id = id) :
    AlignedBelow s.nextOcc (forgetTerminalState (baseAbs (renameState ρ s) b)) := by
  intro id _ t h
  have hs := trackedAt_forget_baseAbs_some h
  simp only [renameState] at hs
  rcases Option.map_eq_some_iff.mp hs with ⟨t0, ht0, ht⟩
  have hid0 : t0.occ.id = ρ.g id := hid (ρ.g id) t0 ht0
  subst ht
  simp only [renameTracked]
  rw [hid0, ρ.fg]

/-- `filterMap` that tags each surviving index by itself is a sublist. -/
theorem filterMap_id_sublist {α : Type} (f : Nat → Option α) (l : List Nat) :
    List.Sublist (List.filterMap (fun id => (f id).map (fun _ => id)) l) l := by
  induction l with
  | nil => simp
  | cons a as ih =>
      simp only [List.filterMap_cons]
      cases h : f a with
      | none =>
          exact ih.trans (List.sublist_cons_self a as)
      | some _ =>
          simpa using (List.Sublist.cons_cons a ih)

theorem occEntries_ids_nodup_of_aligned {a : AbsState} {N : Nat}
    (hal : AlignedBelow N a) (hN : a.nextOcc ≤ N) :
    ((occEntries a).map (fun t => t.occ.id)).Nodup := by
  have hmap : (occEntries a).map (fun t => t.occ.id) =
      List.filterMap (fun id => (a.trackedAt id).map (fun _ => id)) (List.range a.nextOcc) := by
    rw [occEntries_eq, List.map_filterMap]
    apply filterMap_congr_left'
    intro id hid
    have hidN : id < N := Nat.lt_of_lt_of_le (List.mem_range.mp hid) hN
    cases hs : a.trackedAt id with
    | none => rfl
    | some t =>
        have hidt : t.occ.id = id := hal id hidN t hs
        simp [hs, hidt]
  rw [hmap]
  exact (filterMap_id_sublist (fun id => a.trackedAt id) (List.range a.nextOcc)).nodup
    (List.nodup_range)

theorem occSorted_ids_nodup_of_aligned {a : AbsState} {N : Nat}
    (hal : AlignedBelow N a) (hN : a.nextOcc ≤ N) :
    ((occSorted a).map (fun t => t.occ.id)).Nodup := by
  have hperm := (occSorted_perm_entries a).map (fun t => t.occ.id)
  exact hperm.symm.nodup (occEntries_ids_nodup_of_aligned hal hN)

end ActorCore

namespace ActorCore

theorem pendingFlag_forget_baseAbs_eq_true (s' : State) (b : Bounds) (x : OccId) :
    pendingFlag (forgetTerminalState (baseAbs s' b)) x = true ↔
      ∃ j, j < b.maxAddrs ∧ ∃ e, s'.endpoints j = some e ∧ x ∈ e.pending := by
  rw [pendingFlag_forgetTerminalState]
  unfold pendingFlag
  rw [List.any_eq_true]
  have hsize : (baseAbs s' b).endpoints.size = b.maxAddrs := by simp [baseAbs]
  constructor
  · rintro ⟨j, hj, hpred⟩
    rw [List.mem_range, hsize] at hj
    rw [baseAbs_endpoint s' b hj] at hpred
    cases he : s'.endpoints j with
    | none => simp [he] at hpred
    | some e => exact ⟨j, hj, e, he, by simpa [he] using hpred⟩
  · rintro ⟨j, hj, e, he, hmem⟩
    refine ⟨j, ?_, ?_⟩
    · rw [List.mem_range, hsize]; exact hj
    · rw [baseAbs_endpoint s' b hj, he]
      simpa using hmem

theorem inFlightFlag_forget_baseAbs_eq_true (s' : State) (b : Bounds) (x : OccId) :
    inFlightFlag (forgetTerminalState (baseAbs s' b)) x = true ↔
      ∃ j, j < b.maxAddrs ∧ ∃ e, s'.endpoints j = some e ∧ e.inFlight = some x := by
  rw [inFlightFlag_forgetTerminalState]
  unfold inFlightFlag
  rw [List.any_eq_true]
  have hsize : (baseAbs s' b).endpoints.size = b.maxAddrs := by simp [baseAbs]
  constructor
  · rintro ⟨j, hj, hpred⟩
    rw [List.mem_range, hsize] at hj
    rw [baseAbs_endpoint s' b hj] at hpred
    cases he : s'.endpoints j with
    | none => simp [he] at hpred
    | some e => exact ⟨j, hj, e, he, by simpa [he] using hpred⟩
  · rintro ⟨j, hj, e, he, hmem⟩
    refine ⟨j, ?_, ?_⟩
    · rw [List.mem_range, hsize]; exact hj
    · rw [baseAbs_endpoint s' b hj, he]
      simpa using hmem

/-- Membership in the key-selected rank list. -/
theorem mem_rankList (a : AbsState) (Q : Tracked → Bool) (k : Nat) :
    k ∈ ((occSorted a).zipIdx.filter (fun p => Q p.1)).map Prod.snd ↔
      ∃ t, (occSorted a)[k]? = some t ∧ Q t = true := by
  rw [List.mem_map]
  constructor
  · rintro ⟨p, hp, hp2⟩
    rw [List.mem_filter] at hp
    rcases hp with ⟨hmem, hQ⟩
    rw [List.mem_zipIdx_iff_getElem?] at hmem
    rw [hp2] at hmem
    exact ⟨p.1, hmem, hQ⟩
  · rintro ⟨t, hk, hQ⟩
    refine ⟨(t, k), ?_, rfl⟩
    rw [List.mem_filter]
    exact ⟨by rwa [List.mem_zipIdx_iff_getElem?], by simpa using hQ⟩

/-- The rank list has distinct entries. -/
theorem rankList_nodup (a : AbsState) (Q : Tracked → Bool) :
    (((occSorted a).zipIdx.filter (fun p => Q p.1)).map Prod.snd).Nodup := by
  have hsub : List.Sublist (((occSorted a).zipIdx.filter (fun p => Q p.1)).map Prod.snd)
      ((occSorted a).zipIdx.map Prod.snd) :=
    (List.filter_sublist (p := fun p => Q p.1) (l := (occSorted a).zipIdx)).map _
  refine hsub.nodup ?_
  rw [List.zipIdx_map_snd]
  exact List.nodup_range'

/-- Selected occurrence ids (in sorted order) permute the pending list. -/
theorem selected_ids_perm {a : AbsState} {P : List OccId} {Q : Tracked → Bool}
    (hids : ((occSorted a).map (fun t => t.occ.id)).Nodup)
    (hpnd : P.Nodup)
    (hpresent : ∀ id, id ∈ P → ∃ (k : Nat), ∃ (t : Tracked), (occSorted a)[k]? = some t ∧ t.occ.id = id)
    (hsel : ∀ (i : Nat) (t : Tracked), (occSorted a)[i]? = some t →
      (Q t = true ↔ t.occ.id ∈ P)) :
    List.Perm (((occSorted a).zipIdx.filter (fun p => Q p.1)).map (fun p => p.1.occ.id)) P := by
  let sel := ((occSorted a).zipIdx.filter (fun p => Q p.1)).map (fun p => p.1.occ.id)
  have hsel_nodup : sel.Nodup := by
    have hsub : List.Sublist sel ((occSorted a).map (fun t => t.occ.id)) := by
      have h1 : List.Sublist sel ((occSorted a).zipIdx.map (fun p => p.1.occ.id)) :=
        (List.filter_sublist (p := fun p => Q p.1) (l := (occSorted a).zipIdx)).map _
      have h2 : (occSorted a).zipIdx.map (fun p => p.1.occ.id) =
          (occSorted a).map (fun t => t.occ.id) := by
        have h : (occSorted a).zipIdx.map Prod.fst = occSorted a := by
          simpa using List.zipIdx_map_fst 0 (occSorted a)
        calc
          (occSorted a).zipIdx.map (fun p => p.1.occ.id) =
              ((occSorted a).zipIdx.map Prod.fst).map (fun t => t.occ.id) := by
            rw [List.map_map]
            rfl
          _ = (occSorted a).map (fun t => t.occ.id) := by rw [h]
      rwa [h2] at h1
    exact hsub.nodup hids
  refine (List.perm_ext_iff_of_nodup hsel_nodup hpnd).mpr ?_
  intro x
  constructor
  · intro hx
    simp only [sel, List.mem_map] at hx
    rcases hx with ⟨p, hp, hpx⟩
    rw [List.mem_filter] at hp
    rcases hp with ⟨hmem, hQ⟩
    rw [List.mem_zipIdx_iff_getElem?] at hmem
    have hxP := (hsel p.2 p.1 hmem).mp hQ
    rwa [hpx] at hxP
  · intro hxP
    rcases hpresent x hxP with ⟨k, t, hk, htx⟩
    have hQ := (hsel k t hk).mpr (by rwa [htx])
    simp only [sel, List.mem_map]
    refine ⟨(t, k), ?_, ?_⟩
    · rw [List.mem_filter]
      exact ⟨by rwa [List.mem_zipIdx_iff_getElem?], hQ⟩
    · exact htx

/-- Main rank lemma: the image of a pending list under `occRemap` permutes the
key-selected positions. -/
theorem map_occRemap_perm_filter (a : AbsState) (P : List OccId) (Q : Tracked → Bool)
    (hids : ((occSorted a).map (fun t => t.occ.id)).Nodup)
    (hpnd : P.Nodup)
    (hpresent : ∀ id, id ∈ P → ∃ (k : Nat), ∃ (t : Tracked), (occSorted a)[k]? = some t ∧ t.occ.id = id)
    (hsel : ∀ (i : Nat) (t : Tracked), (occSorted a)[i]? = some t →
      (Q t = true ↔ t.occ.id ∈ P)) :
    List.Perm (P.map (occRemap a))
      (((occSorted a).zipIdx.filter (fun p => Q p.1)).map Prod.snd) := by
  have hselPerm := selected_ids_perm (a := a) (P := P) (Q := Q) hids hpnd hpresent hsel
  have hmap : (((occSorted a).zipIdx.filter (fun p => Q p.1)).map (fun p => p.1.occ.id)).map
        (occRemap a) =
      ((occSorted a).zipIdx.filter (fun p => Q p.1)).map Prod.snd := by
    rw [List.map_map]
    apply List.map_congr_left
    intro p hp
    rw [List.mem_filter] at hp
    rcases hp with ⟨hmem, hQ⟩
    rw [List.mem_zipIdx_iff_getElem?] at hmem
    exact occRemap_eq_of_getElem? hmem hids
  rw [← hmap]
  exact (hselPerm.map (occRemap a)).symm

end ActorCore

namespace ActorCore

theorem pendingFlag_eq_of_occKey_eq {a0 a1 : AbsState} {t0 t1 : Tracked}
    (h : occKey a1 t1 = occKey a0 t0) :
    pendingFlag a1 t1.occ.id = pendingFlag a0 t0.occ.id := by
  have hp := congrArg OccKey.pending h
  simp only [occKey] at hp
  cases h1 : pendingFlag a1 t1.occ.id <;> cases h0 : pendingFlag a0 t0.occ.id <;>
    simp_all [h1, h0]

theorem target_eq_of_occKey_eq {a0 a1 : AbsState} {t0 t1 : Tracked}
    (h : occKey a1 t1 = occKey a0 t0) : t1.target = t0.target :=
  congrArg OccKey.target h

theorem select_pending_iff_mem (s' : State) (b : Bounds) (wf' : WellFormed s')
    (addr : Addr) (e : Endpoint) (he : s'.endpoints addr = some e)
    (ha : addr < b.maxAddrs)
    (halign : AlignedBelow s'.nextOcc (forgetTerminalState (baseAbs s' b)))
    {i : Nat} {t : Tracked}
    (hget : (occSorted (forgetTerminalState (baseAbs s' b)))[i]? = some t) :
    (((t.target == addr) &&
        pendingFlag (forgetTerminalState (baseAbs s' b)) t.occ.id) = true) ↔
      t.occ.id ∈ e.pending := by
  let a := forgetTerminalState (baseAbs s' b)
  have hnext : a.nextOcc = s'.nextOcc := by simp [a, forgetTerminalState, baseAbs]
  have htmem : t ∈ occEntries a := (mem_occSorted_iff a t).mp (List.mem_of_getElem? hget)
  rcases List.mem_filterMap.mp (by rwa [occEntries_eq] at htmem) with ⟨id, hidrange, htr⟩
  have hidN : id < s'.nextOcc := by
    have := List.mem_range.mp hidrange; simpa [a, forgetTerminalState, baseAbs] using this
  have htr : a.trackedAt id = some t := by
    cases hh : a.trackedAt id with
    | none => simp [hh] at htr
    | some u => simpa [hh] using htr
  have hal : t.occ.id = id := halign id hidN t htr
  have hbase : s'.tracked id = some t := trackedAt_forget_baseAbs_some htr
  constructor
  · intro hQ
    rw [Bool.and_eq_true] at hQ
    rcases hQ with ⟨htgt, hpnd⟩
    have htgt' : t.target = addr := by simpa using htgt
    rcases (pendingFlag_forget_baseAbs_eq_true s' b t.occ.id).mp hpnd with
      ⟨j, hj, e', he', hmem⟩
    have htrack : s'.tracked (t.occ.id) = some t := by simpa [hal] using hbase
    rcases wf'.pending_tracked he' hmem with ⟨t', ht', htar, hst⟩
    have ht'eq : t' = t := by
      rw [htrack] at ht'
      exact (Option.some.inj ht').symm
    subst t'
    have hja : j = addr := by
      rw [← htar]
      exact htgt'
    subst j
    have hee : e' = e := by
      rw [htgt'] at he'
      rw [he'] at he
      exact Option.some.inj he
    subst e'
    exact hmem
  · intro hmem
    rcases wf'.pending_tracked he hmem with ⟨t', ht', htar, hst⟩
    have htrack : s'.tracked (t.occ.id) = some t := by simpa [hal] using hbase
    have ht'eq : t' = t := by
      have ht2 : s'.tracked (t.occ.id) = some t' := by simpa [hal] using ht'
      rw [htrack] at ht2
      exact (Option.some.inj ht2).symm
    subst t'
    rw [Bool.and_eq_true]
    exact ⟨by simpa using htar,
      (pendingFlag_forget_baseAbs_eq_true s' b t.occ.id).mpr ⟨addr, ha, e, he, hmem⟩⟩

theorem select_inFlight_iff_eq (s' : State) (b : Bounds) (wf' : WellFormed s')
    (addr : Addr) (e : Endpoint) (he : s'.endpoints addr = some e)
    (ha : addr < b.maxAddrs)
    (halign : AlignedBelow s'.nextOcc (forgetTerminalState (baseAbs s' b)))
    {f : OccId} (hf : e.inFlight = some f)
    {i : Nat} {t : Tracked}
    (hget : (occSorted (forgetTerminalState (baseAbs s' b)))[i]? = some t) :
    (((t.target == addr) &&
        inFlightFlag (forgetTerminalState (baseAbs s' b)) t.occ.id) = true) ↔
      t.occ.id = f := by
  let a := forgetTerminalState (baseAbs s' b)
  have htmem : t ∈ occEntries a := (mem_occSorted_iff a t).mp (List.mem_of_getElem? hget)
  rcases List.mem_filterMap.mp (by rwa [occEntries_eq] at htmem) with ⟨id, hidrange, htr⟩
  have hidN : id < s'.nextOcc := by
    have := List.mem_range.mp hidrange; simpa [a, forgetTerminalState, baseAbs] using this
  have htr : a.trackedAt id = some t := by
    cases hh : a.trackedAt id with
    | none => simp [hh] at htr
    | some u => simpa [hh] using htr
  have hal : t.occ.id = id := halign id hidN t htr
  have hbase : s'.tracked id = some t := trackedAt_forget_baseAbs_some htr
  constructor
  · intro hQ
    rw [Bool.and_eq_true] at hQ
    rcases hQ with ⟨htgt, hin⟩
    have htgt' : t.target = addr := by simpa using htgt
    rcases (inFlightFlag_forget_baseAbs_eq_true s' b t.occ.id).mp hin with
      ⟨j, hj, e', he', hmem⟩
    have htrack : s'.tracked (t.occ.id) = some t := by simpa [hal] using hbase
    rcases wf'.inFlight_tracked he' hmem with ⟨t', ht', htar, hst, htok⟩
    have ht'eq : t' = t := by
      rw [htrack] at ht'
      exact (Option.some.inj ht').symm
    subst t'
    have hja : j = addr := by
      rw [← htar]
      exact htgt'
    subst j
    have hee : e' = e := by
      rw [htgt'] at he'
      rw [he'] at he
      exact Option.some.inj he
    subst e'
    rw [hf] at hmem
    exact (Option.some.inj hmem).symm
  · intro hidf
    rw [Bool.and_eq_true]
    have htgt : t.target = addr := by
      rcases wf'.inFlight_tracked he hf with ⟨t', ht', htar, hst, htok⟩
      have htrack : s'.tracked (t.occ.id) = some t := by simpa [hal] using hbase
      have ht2 : s'.tracked (t.occ.id) = some t' := by simpa [hidf] using ht'
      rw [htrack] at ht2
      have ht'eq : t' = t := (Option.some.inj ht2).symm
      subst t'
      exact htar
    exact ⟨by simpa using htgt,
      (inFlightFlag_forget_baseAbs_eq_true s' b t.occ.id).mpr
        ⟨addr, ha, e, he, by rw [hidf]; exact hf⟩⟩

end ActorCore

namespace ActorCore

theorem inFlightFlag_eq_of_occKey_eq {a0 a1 : AbsState} {t0 t1 : Tracked}
    (h : occKey a1 t1 = occKey a0 t0) :
    inFlightFlag a1 t1.occ.id = inFlightFlag a0 t0.occ.id := by
  have hp := congrArg OccKey.inFlight h
  simp only [occKey] at hp
  cases h1 : inFlightFlag a1 t1.occ.id <;> cases h0 : inFlightFlag a0 t0.occ.id <;>
    simp_all [h1, h0]

/-- Target 1: the pending list of an endpoint has the same `occRemap` image
multiset under the renaming. -/
theorem endpoint_pending_perm (b : Bounds) (s : State) (wf : WellFormed s)
    (ρ : OccRenaming) (hN : s.nextOcc ≤ b.maxOccs)
    (hfix : ρ.f s.nextOcc = s.nextOcc)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc)
    (hid : ∀ id t, s.tracked id = some t → t.occ.id = id)
    (addr : Addr) (e : Endpoint) (he : s.endpoints addr = some e)
    (ha : addr < b.maxAddrs) :
    List.Perm
      ((e.pending.map ρ.f).map
        (occRemap (forgetTerminalState (baseAbs (renameState ρ s) b))))
      (e.pending.map (occRemap (forgetTerminalState (baseAbs s b)))) := by
  let a0 := forgetTerminalState (baseAbs s b)
  let a1 := forgetTerminalState (baseAbs (renameState ρ s) b)
  let P := e.pending
  let P1 := P.map ρ.f
  let Q0 : Tracked → Bool := fun t => (t.target == addr) && pendingFlag a0 t.occ.id
  let Q1 : Tracked → Bool := fun t => (t.target == addr) && pendingFlag a1 t.occ.id
  have hwf1 : WellFormed (renameState ρ s) := renameState_wf ρ hfix hinto hginto wf
  have he1 : (renameState ρ s).endpoints addr = some (renameEndpoint ρ e) := by
    rw [renameState.endpoints, he]
    rfl
  have hal0 : AlignedBelow s.nextOcc a0 := alignedBelow_forget_baseAbs (s := s) (b := b) hid
  have hal1 : AlignedBelow s.nextOcc a1 :=
    alignedBelow_forget_baseAbs_rename (s := s) (b := b) (ρ := ρ) hid
  have hn0 : a0.nextOcc = s.nextOcc := by simp [a0, forgetTerminalState, baseAbs]
  have hn1 : a1.nextOcc = s.nextOcc := by simp [a1, forgetTerminalState, baseAbs, renameState]
  have hids0 : ((occSorted a0).map (fun t => t.occ.id)).Nodup :=
    occSorted_ids_nodup_of_aligned hal0 (by rw [hn0]; exact Nat.le_refl _)
  have hids1 : ((occSorted a1).map (fun t => t.occ.id)).Nodup :=
    occSorted_ids_nodup_of_aligned hal1 (by rw [hn1]; exact Nat.le_refl _)
  have hpnd0 : P.Nodup := by simpa [P] using wf.pending_nodup he
  have hpresent0 : ∀ id, id ∈ P → ∃ (k : Nat), ∃ (t : Tracked),
      (occSorted a0)[k]? = some t ∧ t.occ.id = id := by
    intro id hidP
    rcases wf.pending_tracked he (by simpa [P] using hidP) with ⟨t, ht, htar, hst⟩
    have hidN : id < s.nextOcc := wf.occ_lt_next ht
    have ht0 : a0.trackedAt id = some t := by
      dsimp [a0]
      rw [trackedAt_forgetTerminalState,
        baseAbs_trackedAt s b (Nat.lt_of_lt_of_le hidN hN), ht]
      simp [keepNonterminal, hst, OccStatus.terminal]
    have htent : t ∈ occEntries a0 := by
      rw [occEntries_eq]
      exact List.mem_filterMap.mpr ⟨id, List.mem_range.mpr (by simpa [a0, forgetTerminalState, baseAbs] using hidN),
        by simpa using ht0⟩
    rcases List.mem_iff_getElem?.mp ((mem_occSorted_iff a0 t).mpr htent) with ⟨k, hk⟩
    exact ⟨k, t, hk, hal0 id hidN t ht0⟩
  have hpresent1 : ∀ id, id ∈ P1 → ∃ (k : Nat), ∃ (t : Tracked),
      (occSorted a1)[k]? = some t ∧ t.occ.id = id := by
    intro id1 hid1
    rcases List.mem_map.mp (by simpa [P1] using hid1) with ⟨id, hidP, hidEq⟩
    subst id1
    rcases wf.pending_tracked he (by simpa [P] using hidP) with ⟨t, ht, htar, hst⟩
    have hidN : id < s.nextOcc := wf.occ_lt_next ht
    have hfN : ρ.f id < s.nextOcc := hinto id hidN
    have ht1 : a1.trackedAt (ρ.f id) = some (renameTracked ρ t) := by
      dsimp [a1]
      rw [trackedAt_forgetTerminalState,
        baseAbs_trackedAt (renameState ρ s) b (Nat.lt_of_lt_of_le hfN hN)]
      simp only [renameState.tracked_f, ht, Option.map_some]
      simp [keepNonterminal, renameTracked, hst, OccStatus.terminal]
    have htent : renameTracked ρ t ∈ occEntries a1 := by
      rw [occEntries_eq]
      exact List.mem_filterMap.mpr ⟨ρ.f id,
        List.mem_range.mpr (by simpa [a1, forgetTerminalState, baseAbs, renameState] using hfN),
        by simpa using ht1⟩
    rcases List.mem_iff_getElem?.mp ((mem_occSorted_iff a1 (renameTracked ρ t)).mpr htent) with ⟨k, hk⟩
    exact ⟨k, renameTracked ρ t, hk, hal1 (ρ.f id) hfN (renameTracked ρ t) ht1⟩
  have hsel0 : ∀ (i : Nat) (t : Tracked), (occSorted a0)[i]? = some t →
      (Q0 t = true ↔ t.occ.id ∈ P) := by
    intro i t hg
    dsimp [Q0, P]
    exact select_pending_iff_mem s b wf addr e he ha hal0 hg
  have hsel1 : ∀ (i : Nat) (t : Tracked), (occSorted a1)[i]? = some t →
      (Q1 t = true ↔ t.occ.id ∈ P1) := by
    intro i t hg
    dsimp [Q1, P1]
    have := select_pending_iff_mem (renameState ρ s) b hwf1 addr (renameEndpoint ρ e) he1 ha hal1 hg
    simpa [P, renameEndpoint.pending] using this
  have hperm0 : List.Perm (P.map (occRemap a0))
      (((occSorted a0).zipIdx.filter (fun p => Q0 p.1)).map Prod.snd) :=
    map_occRemap_perm_filter a0 P Q0 hids0 hpnd0 hpresent0 hsel0
  have hpnd1 : P1.Nodup := by
    dsimp [P1]
    show List.Pairwise (fun x y : OccId => x ≠ y) (P.map ρ.f)
    exact List.Pairwise.map (S := fun x y : OccId => x ≠ y)
      (R := fun x y : OccId => x ≠ y) ρ.f
      (fun a b hne heq => hne (ρ.injective heq))
      (by simpa [List.Nodup, P] using hpnd0)
  have hperm1 : List.Perm (P1.map (occRemap a1))
      (((occSorted a1).zipIdx.filter (fun p => Q1 p.1)).map Prod.snd) :=
    map_occRemap_perm_filter a1 P1 Q1 hids1 hpnd1 hpresent1 hsel1
  have hkeys : (occSorted a1).map (fun t => occKey a1 t) =
      (occSorted a0).map (fun t => occKey a0 t) :=
    occSorted_keys_eq_rename_forget b wf ρ hN hfix hinto hginto
  have hsel_eq : ∀ (i : Nat) (t1 t0 : Tracked),
      (occSorted a1)[i]? = some t1 → (occSorted a0)[i]? = some t0 → Q1 t1 = Q0 t0 := by
    intro i t1 t0 h1 h0
    have hk := congrArg (fun l => l[i]?) hkeys
    simp only [List.getElem?_map, h1, h0, Option.map_some, Option.some.injEq] at hk
    dsimp [Q1, Q0]
    rw [target_eq_of_occKey_eq hk, pendingFlag_eq_of_occKey_eq hk]
  have hlen : (occSorted a1).length = (occSorted a0).length := by
    have := congrArg List.length hkeys
    simpa using this
  have hRR : List.Perm (((occSorted a1).zipIdx.filter (fun p => Q1 p.1)).map Prod.snd)
      (((occSorted a0).zipIdx.filter (fun p => Q0 p.1)).map Prod.snd) := by
    refine (List.perm_ext_iff_of_nodup (rankList_nodup a1 Q1) (rankList_nodup a0 Q0)).mpr ?_
    intro k
    rw [mem_rankList, mem_rankList]
    by_cases hk : k < (occSorted a1).length
    · have hk0 : k < (occSorted a0).length := by omega
      have h1 : (occSorted a1)[k]? = some (occSorted a1)[k] := List.getElem?_eq_getElem hk
      have h0 : (occSorted a0)[k]? = some (occSorted a0)[k] := List.getElem?_eq_getElem hk0
      have hq := hsel_eq k ((occSorted a1)[k]) ((occSorted a0)[k]) h1 h0
      constructor
      · rintro ⟨u, hu, hQu⟩
        rw [h1] at hu
        injection hu with htu
        rw [← htu] at hQu
        exact ⟨(occSorted a0)[k], h0, by rw [← hq]; exact hQu⟩
      · rintro ⟨u, hu, hQu⟩
        rw [h0] at hu
        injection hu with htu
        rw [← htu] at hQu
        exact ⟨(occSorted a1)[k], h1, by rw [hq]; exact hQu⟩
    · have hk0 : ¬ k < (occSorted a0).length := by omega
      have h1n : (occSorted a1)[k]? = none := List.getElem?_eq_none (Nat.le_of_not_lt hk)
      have h0n : (occSorted a0)[k]? = none := List.getElem?_eq_none (Nat.le_of_not_lt hk0)
      simp [h1n, h0n]
  have hfin := hperm1.trans (hRR.trans hperm0.symm)
  simpa [P, P1, a0, a1] using hfin

end ActorCore

namespace ActorCore

/-- In-flight ids have a unique key class, hence their ranks agree pointwise. -/
theorem occRemap_inFlight_eq (b : Bounds) (s : State) (wf : WellFormed s)
    (ρ : OccRenaming) (hN : s.nextOcc ≤ b.maxOccs)
    (hfix : ρ.f s.nextOcc = s.nextOcc)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc)
    (hid : ∀ id t, s.tracked id = some t → t.occ.id = id)
    (addr : Addr) (e : Endpoint) (he : s.endpoints addr = some e)
    (ha : addr < b.maxAddrs) {f : OccId} (hf : e.inFlight = some f) :
    occRemap (forgetTerminalState (baseAbs (renameState ρ s) b)) (ρ.f f) =
      occRemap (forgetTerminalState (baseAbs s b)) f := by
  let a0 := forgetTerminalState (baseAbs s b)
  let a1 := forgetTerminalState (baseAbs (renameState ρ s) b)
  let Q0 : Tracked → Bool := fun t => (t.target == addr) && inFlightFlag a0 t.occ.id
  let Q1 : Tracked → Bool := fun t => (t.target == addr) && inFlightFlag a1 t.occ.id
  have hwf1 : WellFormed (renameState ρ s) := renameState_wf ρ hfix hinto hginto wf
  have he1 : (renameState ρ s).endpoints addr = some (renameEndpoint ρ e) := by
    rw [renameState.endpoints, he]
    rfl
  have hf1 : (renameEndpoint ρ e).inFlight = some (ρ.f f) := by
    rw [renameEndpoint.inFlight, hf]
    rfl
  have hal0 : AlignedBelow s.nextOcc a0 := alignedBelow_forget_baseAbs (s := s) (b := b) hid
  have hal1 : AlignedBelow s.nextOcc a1 :=
    alignedBelow_forget_baseAbs_rename (s := s) (b := b) (ρ := ρ) hid
  have hn0 : a0.nextOcc = s.nextOcc := by simp [a0, forgetTerminalState, baseAbs]
  have hn1 : a1.nextOcc = s.nextOcc := by simp [a1, forgetTerminalState, baseAbs, renameState]
  have hids0 : ((occSorted a0).map (fun t => t.occ.id)).Nodup :=
    occSorted_ids_nodup_of_aligned hal0 (by rw [hn0]; exact Nat.le_refl _)
  have hids1 : ((occSorted a1).map (fun t => t.occ.id)).Nodup :=
    occSorted_ids_nodup_of_aligned hal1 (by rw [hn1]; exact Nat.le_refl _)
  have hpresent0 : ∀ id, id ∈ [f] → ∃ (k : Nat), ∃ (t : Tracked),
      (occSorted a0)[k]? = some t ∧ t.occ.id = id := by
    intro id hidP
    have hidf : id = f := by simpa using hidP
    subst id
    rcases wf.inFlight_tracked he hf with ⟨t, ht, htar, hst, htok⟩
    have hidN : f < s.nextOcc := wf.occ_lt_next ht
    have ht0 : a0.trackedAt f = some t := by
      dsimp [a0]
      rw [trackedAt_forgetTerminalState,
        baseAbs_trackedAt s b (Nat.lt_of_lt_of_le hidN hN), ht]
      simp [keepNonterminal, hst, OccStatus.terminal]
    have htent : t ∈ occEntries a0 := by
      rw [occEntries_eq]
      exact List.mem_filterMap.mpr ⟨f,
        List.mem_range.mpr (by simpa [a0, forgetTerminalState, baseAbs] using hidN),
        by simpa using ht0⟩
    rcases List.mem_iff_getElem?.mp ((mem_occSorted_iff a0 t).mpr htent) with ⟨k, hk⟩
    exact ⟨k, t, hk, hal0 f hidN t ht0⟩
  have hpresent1 : ∀ id, id ∈ [ρ.f f] → ∃ (k : Nat), ∃ (t : Tracked),
      (occSorted a1)[k]? = some t ∧ t.occ.id = id := by
    intro id1 hidP
    have hidEq : id1 = ρ.f f := by simpa using hidP
    subst id1
    rcases wf.inFlight_tracked he hf with ⟨t, ht, htar, hst, htok⟩
    have hidN : f < s.nextOcc := wf.occ_lt_next ht
    have hfN : ρ.f f < s.nextOcc := hinto f hidN
    have ht1 : a1.trackedAt (ρ.f f) = some (renameTracked ρ t) := by
      dsimp [a1]
      rw [trackedAt_forgetTerminalState,
        baseAbs_trackedAt (renameState ρ s) b (Nat.lt_of_lt_of_le hfN hN)]
      simp only [renameState.tracked_f, ht, Option.map_some]
      simp [keepNonterminal, renameTracked, hst, OccStatus.terminal]
    have htent : renameTracked ρ t ∈ occEntries a1 := by
      rw [occEntries_eq]
      exact List.mem_filterMap.mpr ⟨ρ.f f,
        List.mem_range.mpr (by simpa [a1, forgetTerminalState, baseAbs, renameState] using hfN),
        by simpa using ht1⟩
    rcases List.mem_iff_getElem?.mp ((mem_occSorted_iff a1 (renameTracked ρ t)).mpr htent) with ⟨k, hk⟩
    exact ⟨k, renameTracked ρ t, hk, hal1 (ρ.f f) hfN (renameTracked ρ t) ht1⟩
  have hsel0 : ∀ (i : Nat) (t : Tracked), (occSorted a0)[i]? = some t →
      (Q0 t = true ↔ t.occ.id ∈ [f]) := by
    intro i t hg
    dsimp [Q0]
    rw [select_inFlight_iff_eq s b wf addr e he ha hal0 hf hg]
    simp
  have hsel1 : ∀ (i : Nat) (t : Tracked), (occSorted a1)[i]? = some t →
      (Q1 t = true ↔ t.occ.id ∈ [ρ.f f]) := by
    intro i t hg
    dsimp [Q1]
    rw [select_inFlight_iff_eq (renameState ρ s) b hwf1 addr (renameEndpoint ρ e) he1 ha hal1 hf1 hg]
    simp
  have hperm0 : List.Perm ([f].map (occRemap a0))
      (((occSorted a0).zipIdx.filter (fun p => Q0 p.1)).map Prod.snd) :=
    map_occRemap_perm_filter a0 [f] Q0 hids0 (by simp) hpresent0 hsel0
  have hperm1 : List.Perm ([ρ.f f].map (occRemap a1))
      (((occSorted a1).zipIdx.filter (fun p => Q1 p.1)).map Prod.snd) :=
    map_occRemap_perm_filter a1 [ρ.f f] Q1 hids1 (by simp) hpresent1 hsel1
  have hkeys : (occSorted a1).map (fun t => occKey a1 t) =
      (occSorted a0).map (fun t => occKey a0 t) :=
    occSorted_keys_eq_rename_forget b wf ρ hN hfix hinto hginto
  have hsel_eq : ∀ (i : Nat) (t1 t0 : Tracked),
      (occSorted a1)[i]? = some t1 → (occSorted a0)[i]? = some t0 → Q1 t1 = Q0 t0 := by
    intro i t1 t0 h1 h0
    have hk := congrArg (fun l => l[i]?) hkeys
    simp only [List.getElem?_map, h1, h0, Option.map_some, Option.some.injEq] at hk
    dsimp [Q1, Q0]
    rw [target_eq_of_occKey_eq hk, inFlightFlag_eq_of_occKey_eq hk]
  have hlen : (occSorted a1).length = (occSorted a0).length := by
    have := congrArg List.length hkeys
    simpa using this
  have hRR : List.Perm (((occSorted a1).zipIdx.filter (fun p => Q1 p.1)).map Prod.snd)
      (((occSorted a0).zipIdx.filter (fun p => Q0 p.1)).map Prod.snd) := by
    refine (List.perm_ext_iff_of_nodup (rankList_nodup a1 Q1) (rankList_nodup a0 Q0)).mpr ?_
    intro k
    rw [mem_rankList, mem_rankList]
    by_cases hk : k < (occSorted a1).length
    · have hk0 : k < (occSorted a0).length := by omega
      have h1 : (occSorted a1)[k]? = some (occSorted a1)[k] := List.getElem?_eq_getElem hk
      have h0 : (occSorted a0)[k]? = some (occSorted a0)[k] := List.getElem?_eq_getElem hk0
      have hq := hsel_eq k ((occSorted a1)[k]) ((occSorted a0)[k]) h1 h0
      constructor
      · rintro ⟨u, hu, hQu⟩
        rw [h1] at hu
        injection hu with htu
        rw [← htu] at hQu
        exact ⟨(occSorted a0)[k], h0, by rw [← hq]; exact hQu⟩
      · rintro ⟨u, hu, hQu⟩
        rw [h0] at hu
        injection hu with htu
        rw [← htu] at hQu
        exact ⟨(occSorted a1)[k], h1, by rw [hq]; exact hQu⟩
    · have hk0 : ¬ k < (occSorted a0).length := by omega
      have h1n : (occSorted a1)[k]? = none := List.getElem?_eq_none (Nat.le_of_not_lt hk)
      have h0n : (occSorted a0)[k]? = none := List.getElem?_eq_none (Nat.le_of_not_lt hk0)
      simp [h1n, h0n]
  have hperm := hperm1.trans (hRR.trans hperm0.symm)
  have hlist : [occRemap a1 (ρ.f f)] = [occRemap a0 f] := List.singleton_perm.mp hperm
  have hh := (List.cons.injEq (occRemap a1 (ρ.f f)) [] (occRemap a0 f) []).mp hlist
  exact hh.1

end ActorCore

namespace ActorCore

/-- Canonical endpoints agree after transporting an endpoint along the
renaming. -/
theorem canonEndpoint_remap_rename_eq (b : Bounds) (s : State) (wf : WellFormed s)
    (ρ : OccRenaming) (hN : s.nextOcc ≤ b.maxOccs)
    (hfix : ρ.f s.nextOcc = s.nextOcc)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc)
    (hid : ∀ id t, s.tracked id = some t → t.occ.id = id)
    (addr : Addr) (e : Endpoint) (he : s.endpoints addr = some e)
    (ha : addr < b.maxAddrs) :
    canonEndpoint
        (remapEndpoint
          (occRemap (forgetTerminalState (baseAbs (renameState ρ s) b)))
          (renameEndpoint ρ e)) =
      canonEndpoint
        (remapEndpoint (occRemap (forgetTerminalState (baseAbs s b))) e) := by
  cases e with
  | actor accepts status loc pending infl started =>
      have hpend := endpoint_pending_perm b s wf ρ hN hfix hinto hginto hid addr
        (.actor accepts status loc pending infl started) he ha
      have hsort : sortIds ((pending.map ρ.f).map
            (occRemap (forgetTerminalState (baseAbs (renameState ρ s) b)))) =
          sortIds (pending.map (occRemap (forgetTerminalState (baseAbs s b)))) :=
        sortIds_eq_of_perm hpend
      simp only [canonEndpoint, remapEndpoint, renameEndpoint]
      rw [hsort]
      cases infl with
      | none => rfl
      | some f =>
          simp only [Option.map_some]
          rw [occRemap_inFlight_eq b s wf ρ hN hfix hinto hginto hid addr
            (.actor accepts status loc pending (some f) started) he ha (hf := rfl)]
  | inbox accepts status pending =>
      have hpend := endpoint_pending_perm b s wf ρ hN hfix hinto hginto hid addr
        (.inbox accepts status pending) he ha
      have hsort : sortIds ((pending.map ρ.f).map
            (occRemap (forgetTerminalState (baseAbs (renameState ρ s) b)))) =
          sortIds (pending.map (occRemap (forgetTerminalState (baseAbs s b)))) :=
        sortIds_eq_of_perm hpend
      simp only [canonEndpoint, remapEndpoint, renameEndpoint]
      rw [hsort]

end ActorCore

namespace ActorCore

/-- Target 2: renaming occurrences by a bijection that fixes the end of the
occurrence range preserves the canonical abstraction. -/
theorem ofState_renameState' (b : Bounds) (ρ : OccRenaming) (s : State)
    (wf : WellFormed s) (hbound : s.nextOcc ≤ b.maxOccs)
    (hfix : ρ.f s.nextOcc = s.nextOcc)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc)
    (hid : ∀ id t, s.tracked id = some t → t.occ.id = id) :
    ofState b (renameState ρ s) = ofState b s := by
  let a0 := forgetTerminalState (baseAbs s b)
  let a1 := forgetTerminalState (baseAbs (renameState ρ s) b)
  have hkeys : (occSorted a1).map (fun t => occKey a1 t) =
      (occSorted a0).map (fun t => occKey a0 t) :=
    occSorted_keys_eq_rename_forget b wf ρ hbound hfix hinto hginto
  rw [AbsState.mk.injEq]
  refine ⟨?_, ?_, ?_, ?_⟩
  · apply Array.ext
    · rw [size_endpoints_ofState, size_endpoints_ofState]
    · intro i hi1 hi2
      have hi : i < b.maxAddrs := by simpa [size_endpoints_ofState] using hi1
      apply Option.some.inj
      rw [← Array.getElem?_eq_getElem hi1, ← Array.getElem?_eq_getElem hi2,
        endpoints_ofState_getElem? (renameState ρ s) b hi, endpoints_ofState_getElem? s b hi]
      cases he : s.endpoints i with
      | none => simp [he, renameState]
      | some e =>
          simp only [he, Option.map_some, renameState.endpoints]
          exact congrArg (fun x : Endpoint => some (some x))
            (canonEndpoint_remap_rename_eq b s wf ρ hbound hfix hinto hginto hid i e he hi)
  · apply Array.ext
    · rw [size_tracked_ofState, size_tracked_ofState]
    · intro i hi1 hi2
      have hi : i < b.maxOccs := by simpa [size_tracked_ofState] using hi1
      apply Option.some.inj
      rw [← Array.getElem?_eq_getElem hi1, ← Array.getElem?_eq_getElem hi2,
        tracked_ofState_getElem? (renameState ρ s) b hi, tracked_ofState_getElem? s b hi]
      have hlen : (occSorted a1).length = (occSorted a0).length := by
        have := congrArg List.length hkeys
        simpa using this
      by_cases hk : i < (occSorted a1).length
      · have hk0 : i < (occSorted a0).length := by omega
        have h1 : (occSorted a1)[i]? = some (occSorted a1)[i] := List.getElem?_eq_getElem hk
        have h0 : (occSorted a0)[i]? = some (occSorted a0)[i] := List.getElem?_eq_getElem hk0
        have hk' := congrArg (fun l => l[i]?) hkeys
        simp only [List.getElem?_map, h1, h0, Option.map_some, Option.some.injEq] at hk'
        dsimp only [a0, a1] at h1 h0 ⊢
        simp only [h1, h0]
        exact congrArg (fun t => some (some t))
          (tracked_reindex_eq_of_occKey_eq (i := i) hk').symm
      · have hk0 : ¬ i < (occSorted a0).length := by omega
        have h1n : (occSorted a1)[i]? = none := List.getElem?_eq_none (Nat.le_of_not_lt hk)
        have h0n : (occSorted a0)[i]? = none := List.getElem?_eq_none (Nat.le_of_not_lt hk0)
        dsimp only [a0, a1] at h1n h0n ⊢
        simp [h1n, h0n]
  · simp [ofState_eq_normalize_baseAbs, normalize_eq, canon, canonOcc,
      forgetTerminalState, baseAbs, renameState]
  · simp [ofState_eq_normalize_baseAbs, normalize_eq, canon, canonOcc,
      forgetTerminalState, baseAbs, renameState]

end ActorCore
