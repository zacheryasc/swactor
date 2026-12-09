import Abstract
import Forget
import «Sort»
import Rename
import Canon
import Represent
import Live
import Refinement

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

theorem size_endpoints_baseAbs (s : State) (b : Bounds) :
    (baseAbs s b).endpoints.size = b.maxAddrs := by
  simp [baseAbs]

theorem pendingFlag_baseAbs_eq {s t : State} (b : Bounds) (h : PendingPerm s t) (id : OccId) :
    pendingFlag (baseAbs s b) id = pendingFlag (baseAbs t b) id := by
  unfold pendingFlag
  rw [size_endpoints_baseAbs s b, size_endpoints_baseAbs t b]
  rw [List.any_congr rfl (fun a => ?_)]
  by_cases ha : a < b.maxAddrs
  · rw [baseAbs_endpoint s b ha, baseAbs_endpoint t b ha]
    rcases he : s.endpoints a with _ | e
    · have := h.endpoints_rel a
      rw [he] at this
      cases ht : t.endpoints a <;> simp_all
    · have := h.endpoints_rel a
      rw [he] at this
      rcases ht : t.endpoints a with _ | e'
      · simp_all
      · rw [ht] at this
        have hp : id ∈ e.pending ↔ id ∈ e'.pending := this.perm.mem_iff
        simp only [Option.map_some]
        by_cases hm : id ∈ e.pending
        · have hm' : id ∈ e'.pending := hp.mp hm
          simp [hm, hm']
        · have hm' : id ∉ e'.pending := fun h' => hm (hp.mpr h')
          simp [hm, hm']
  · have h1 : (baseAbs s b).endpoint a = none := baseAbs_endpoint_none s b a ha
    have h2 : (baseAbs t b).endpoint a = none := baseAbs_endpoint_none t b a ha
    rw [h1, h2]

theorem inFlightFlag_baseAbs_eq {s t : State} (b : Bounds) (h : PendingPerm s t) (id : OccId) :
    inFlightFlag (baseAbs s b) id = inFlightFlag (baseAbs t b) id := by
  unfold inFlightFlag
  rw [size_endpoints_baseAbs s b, size_endpoints_baseAbs t b]
  rw [List.any_congr rfl (fun a => ?_)]
  by_cases ha : a < b.maxAddrs
  · rw [baseAbs_endpoint s b ha, baseAbs_endpoint t b ha]
    rcases he : s.endpoints a with _ | e
    · have := h.endpoints_rel a
      rw [he] at this
      cases ht : t.endpoints a <;> simp_all
    · have := h.endpoints_rel a
      rw [he] at this
      rcases ht : t.endpoints a with _ | e'
      · simp_all
      · rw [ht] at this
        have h1 : (e.withPending []).inFlight = e.inFlight := by cases e <;> rfl
        have h2 : (e'.withPending []).inFlight = e'.inFlight := by cases e' <;> rfl
        have hs : e.inFlight = e'.inFlight := by
          rw [← h1, ← h2, this.shape]
        simp [hs]
  · have h1 : (baseAbs s b).endpoint a = none := baseAbs_endpoint_none s b a ha
    have h2 : (baseAbs t b).endpoint a = none := baseAbs_endpoint_none t b a ha
    rw [h1, h2]
end ActorCore

namespace ActorCore

theorem occKey_baseAbs_eq {s t : State} (b : Bounds) (h : PendingPerm s t) (tr : Tracked) :
    occKey (baseAbs s b) tr = occKey (baseAbs t b) tr := by
  unfold occKey
  rw [pendingFlag_baseAbs_eq b h tr.occ.id, inFlightFlag_baseAbs_eq b h tr.occ.id]

theorem occKey_forgetTerminalState_baseAbs_eq {s t : State} (b : Bounds) (h : PendingPerm s t)
    (tr : Tracked) :
    occKey (forgetTerminalState (baseAbs s b)) tr =
      occKey (forgetTerminalState (baseAbs t b)) tr := by
  have := occKey_baseAbs_eq b h tr
  simpa [forgetTerminalState, occKey, pendingFlag, inFlightFlag, AbsState.endpoint] using this

theorem tracked_baseAbs_eq {s t : State} (b : Bounds) (h : PendingPerm s t) :
    (baseAbs s b).tracked = (baseAbs t b).tracked := by
  simp [baseAbs, h.tracked_eq]

theorem trackedAt_forgetTerminal_baseAbs_eq {s t : State} (b : Bounds) (h : PendingPerm s t)
    (id : OccId) :
    (forgetTerminalState (baseAbs s b)).trackedAt id =
      (forgetTerminalState (baseAbs t b)).trackedAt id := by
  unfold AbsState.trackedAt forgetTerminalState
  rw [tracked_baseAbs_eq b h]

theorem occEntries_baseAbs_eq {s t : State} (b : Bounds) (h : PendingPerm s t) :
    occEntries (forgetTerminalState (baseAbs s b)) =
      occEntries (forgetTerminalState (baseAbs t b)) := by
  unfold occEntries
  have hno : (forgetTerminalState (baseAbs s b)).nextOcc =
      (forgetTerminalState (baseAbs t b)).nextOcc := by
    simp [forgetTerminalState, baseAbs, h.nextOcc_eq]
  rw [hno]
  apply filterMap_congr_left'
  intro id _
  rw [trackedAt_forgetTerminal_baseAbs_eq b h]

theorem occSorted_baseAbs_eq {s t : State} (b : Bounds) (h : PendingPerm s t) :
    occSorted (forgetTerminalState (baseAbs s b)) =
      occSorted (forgetTerminalState (baseAbs t b)) := by
  simp only [occSorted, occEntries_baseAbs_eq b h]
  have hmap :
      List.map (fun tr => (occKey (forgetTerminalState (baseAbs s b)) tr, tr))
          (occEntries (forgetTerminalState (baseAbs t b))) =
        List.map (fun tr => (occKey (forgetTerminalState (baseAbs t b)) tr, tr))
          (occEntries (forgetTerminalState (baseAbs t b))) := by
    apply List.map_congr_left
    intro tr _
    rw [occKey_forgetTerminalState_baseAbs_eq b h tr]
  rw [hmap]

theorem occRemap_baseAbs_eq {s t : State} (b : Bounds) (h : PendingPerm s t) :
    occRemap (forgetTerminalState (baseAbs s b)) =
      occRemap (forgetTerminalState (baseAbs t b)) := by
  unfold occRemap
  rw [occSorted_baseAbs_eq b h]
end ActorCore

namespace ActorCore

theorem canonEndpoint_endpointPerm (f : OccId → OccId) {e e' : Endpoint}
    (h : EndpointPerm e e') :
    canonEndpoint (remapEndpoint f e) = canonEndpoint (remapEndpoint f e') := by
  rcases h with ⟨hshape, hperm⟩
  have hpm : (List.map f e.pending).Perm (List.map f e'.pending) := hperm.map f
  rcases e with ⟨ta, sa, la, pa, fa, sta⟩ | ⟨ta, sa, pa⟩ <;>
  rcases e' with ⟨tb, sb, lb, pb, fb, stb⟩ | ⟨tb, sb, pb⟩
  · simp only [EndpointPerm, Endpoint.withPending, canonEndpoint, remapEndpoint] at hshape ⊢
    injection hshape with hta hsa hla _ hf hst
    rw [hta, hsa, hla, hst, hf, sortIds_eq_of_perm (by simpa only [Endpoint.pending] using hpm)]
  · simp only [EndpointPerm, Endpoint.withPending] at hshape
    cases hshape
  · simp only [EndpointPerm, Endpoint.withPending] at hshape
    cases hshape
  · simp only [EndpointPerm, Endpoint.withPending, canonEndpoint, remapEndpoint] at hshape ⊢
    injection hshape with hta hsa _
    rw [hta, hsa, sortIds_eq_of_perm (by simpa only [Endpoint.pending] using hpm)]

theorem ofState_pendingPerm (b : Bounds) {s t : State}
    (h : PendingPerm s t) : ofState b s = ofState b t := by
  rw [AbsState.mk.injEq]
  refine ⟨?_, ?_, ?_, ?_⟩
  · apply Array.ext
    · rw [size_endpoints_ofState, size_endpoints_ofState]
    · intro i hi1 hi2
      have hi : i < b.maxAddrs := by simpa [size_endpoints_ofState] using hi1
      apply Option.some.inj
      rw [← Array.getElem?_eq_getElem hi1, ← Array.getElem?_eq_getElem hi2,
        endpoints_ofState_getElem? s b hi, endpoints_ofState_getElem? t b hi,
        occRemap_baseAbs_eq b h]
      rcases he : s.endpoints i with _ | e
      · have := h.endpoints_rel i
        rw [he] at this
        cases ht : t.endpoints i <;> simp_all
      · have := h.endpoints_rel i
        rw [he] at this
        rcases ht : t.endpoints i with _ | e'
        · simp_all
        · rw [ht] at this
          simp only [Option.map_some]
          rw [canonEndpoint_endpointPerm _ this]
  · apply Array.ext
    · rw [size_tracked_ofState, size_tracked_ofState]
    · intro i hi1 hi2
      have hi : i < b.maxOccs := by simpa [size_tracked_ofState] using hi1
      apply Option.some.inj
      rw [← Array.getElem?_eq_getElem hi1, ← Array.getElem?_eq_getElem hi2,
        tracked_ofState_getElem? s b hi, tracked_ofState_getElem? t b hi,
        occSorted_baseAbs_eq b h]
  · simp [ofState_eq_normalize_baseAbs, normalize_eq, canon, canonOcc,
      forgetTerminalState, baseAbs, h.nextAddr_eq]
  · simp [ofState_eq_normalize_baseAbs, normalize_eq, canon, canonOcc,
      forgetTerminalState, baseAbs, h.nextOcc_eq]
end ActorCore

namespace ActorCore

theorem renameState_wf {s : State} (ρ : OccRenaming)
    (hfix : ρ.f s.nextOcc = s.nextOcc)
    (hinto : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc)
    (hginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc)
    (wf : WellFormed s) : WellFormed (renameState ρ s) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro a e he
    simp only [renameState.endpoints, Option.map_eq_some_iff] at he
    rcases he with ⟨e0, he0, rfl⟩
    simpa [renameState] using wf.addr_lt_next he0
  · intro id t ht
    simp only [renameState.tracked, Option.map_eq_some_iff] at ht
    rcases ht with ⟨t0, ht0, rfl⟩
    have hlt0 : ρ.g id < s.nextOcc := wf.occ_lt_next ht0
    have hlt : ρ.f (ρ.g id) < s.nextOcc := hinto _ hlt0
    simpa [ρ.fg] using hlt
  · intro a e id he hmem
    simp only [renameState.endpoints, Option.map_eq_some_iff] at he
    rcases he with ⟨e0, he0, rfl⟩
    have hmem0 : ρ.g id ∈ e0.pending :=
      (mem_pending_f ρ e0 (ρ.g id)).mp (by simpa [ρ.fg] using hmem)
    rcases wf.pending_tracked he0 hmem0 with ⟨t0, ht0, htar, hst⟩
    refine ⟨renameTracked ρ t0, ?_, ?_, ?_⟩
    · simp [renameState, ht0, ρ.fg]
    · simpa [renameTracked] using htar
    · simpa [renameTracked] using hst
  · intro a e id he hin
    simp only [renameState.endpoints, Option.map_eq_some_iff] at he
    rcases he with ⟨e0, he0, rfl⟩
    have hin0 : e0.inFlight = some (ρ.g id) := by
      rcases (Option.map_eq_some_iff.mp (by simpa [renameEndpoint.inFlight] using hin)) with
        ⟨a, ha, haf⟩
      have hga : a = ρ.g id := by rw [← ρ.gf a, haf]
      rw [hga] at ha
      exact ha
    rcases wf.inFlight_tracked he0 hin0 with ⟨t0, ht0, htar, hst, htok⟩
    refine ⟨renameTracked ρ t0, ?_, ?_, ?_, ?_⟩
    · simp [renameState, ht0, ρ.fg]
    · simpa [renameTracked] using htar
    · simpa [renameTracked] using hst
    · simpa [renameTracked] using htok
  · intro a e he
    simp only [renameState.endpoints, Option.map_eq_some_iff] at he
    rcases he with ⟨e0, he0, rfl⟩
    have hmap : List.Pairwise (fun x y => x ≠ y) (e0.pending.map ρ.f) :=
      List.Pairwise.map ρ.f (S := fun x y => x ≠ y)
        (fun a b hne heq => hne (ρ.injective heq)) (wf.pending_nodup he0)
    simpa [renameEndpoint.pending, List.Nodup] using hmap
  · intro a e id he hin hmem
    simp only [renameState.endpoints, Option.map_eq_some_iff] at he
    rcases he with ⟨e0, he0, rfl⟩
    have hin0 : e0.inFlight = some (ρ.g id) := by
      rcases (Option.map_eq_some_iff.mp (by simpa [renameEndpoint.inFlight] using hin)) with
        ⟨a, ha, haf⟩
      have hga : a = ρ.g id := by rw [← ρ.gf a, haf]
      rw [hga] at ha
      exact ha
    have hmem0 : ρ.g id ∈ e0.pending :=
      (mem_pending_f ρ e0 (ρ.g id)).mp (by simpa [ρ.fg] using hmem)
    exact wf.inFlight_not_pending he0 hin0 hmem0
end ActorCore

namespace ActorCore

theorem step_nextOcc {s s' : State} {e : Event} (hs : step? s e = some s') :
    s'.nextOcc = s.nextOcc ∨ s'.nextOcc = s.nextOcc + 1 := by
  cases e <;> simp only [step?] at hs
  all_goals
    repeat' (split at hs <;> try contradiction)
    all_goals
      have hEq := Option.some.inj hs
      subst s'
      simp only [State.setNextOcc, State.setNextAddr, setTracked_nextOcc,
        setStatus_nextOcc, setStatusIfNonterminal_nextOcc, dropIds_nextOcc,
        clearPending_nextOcc, retireTargeting_nextOcc,
        State.updateEndpoint, State.removeEndpoint, State.addEndpoint]
      simp

structure SimSetup (b : Bounds) (s : State) where
  ρ : OccRenaming
  fix_ge : ∀ k, s.nextOcc ≤ k → ρ.f k = k
  gfix_ge : ∀ k, s.nextOcc ≤ k → ρ.g k = k
  into : ∀ i, i < s.nextOcc → ρ.f i < s.nextOcc
  ginto : ∀ i, i < s.nextOcc → ρ.g i < s.nextOcc
  canonEq : toState b (ofState b s) =
    sortPending (renameState ρ (sortPending (forgetTerminal s)))
end ActorCore

namespace ActorCore

theorem absSimulation_relational
    (b : Bounds)
    (hren : ∀ (ρ : OccRenaming) (t : State),
      ρ.f t.nextOcc = t.nextOcc →
      (∀ i, i < t.nextOcc → ρ.f i < t.nextOcc) →
      (∀ i, i < t.nextOcc → ρ.g i < t.nextOcc) →
      ofState b (renameState ρ t) = ofState b t)
    :
    ∀ (s : State) (e : Event) (s' : State),
      WellFormed s → LiveTargets s →
      step? s e = some s' →
      repB b (ofState b s') = true →
      SimSetup b s →
      ∃ e' : Event,
        stepAbs b (ofState b s) e' = some (ofState b s') := by
  intro s e s' wf live hstep hrep hsetup
  rcases step_forgetTerminal wf hstep with ⟨t, ht_step, ht_forget⟩
  have hwfF : WellFormed (forgetTerminal s) := forgetTerminal_wf wf
  rcases step_sortPending hwfF ht_step with ⟨u, hu_step, hu_perm⟩
  have hp_next : (sortPending (forgetTerminal s)).nextOcc = s.nextOcc := by simp
  have hwfP : WellFormed (sortPending (forgetTerminal s)) := sortPending_wf hwfF
  have hfix : hsetup.ρ.f (sortPending (forgetTerminal s)).nextOcc = (sortPending (forgetTerminal s)).nextOcc := by
    rw [hp_next]
    exact hsetup.fix_ge s.nextOcc (Nat.le_refl s.nextOcc)
  have hinto : ∀ i, i < (sortPending (forgetTerminal s)).nextOcc → hsetup.ρ.f i < (sortPending (forgetTerminal s)).nextOcc := by
    intro i hi
    rw [hp_next] at hi ⊢
    exact hsetup.into i hi
  have hginto : ∀ i, i < (sortPending (forgetTerminal s)).nextOcc → hsetup.ρ.g i < (sortPending (forgetTerminal s)).nextOcc := by
    intro i hi
    rw [hp_next] at hi ⊢
    exact hsetup.ginto i hi
  have hren_step : step? (renameState hsetup.ρ (sortPending (forgetTerminal s))) (renameEvent hsetup.ρ e) =
      some (renameState hsetup.ρ u) :=
    step_rename hsetup.ρ hfix hinto hginto hu_step
  have hwfR : WellFormed (renameState hsetup.ρ (sortPending (forgetTerminal s))) :=
    renameState_wf hsetup.ρ hfix hinto hginto hwfP
  rcases step_sortPending hwfR hren_step with ⟨v, hv_step, hv_perm⟩
  have hufix : hsetup.ρ.f u.nextOcc = u.nextOcc := by
    rcases step_nextOcc hu_step with h | h
    · rw [h, hp_next]
      exact hsetup.fix_ge s.nextOcc (Nat.le_refl s.nextOcc)
    · rw [h, hp_next]
      exact hsetup.fix_ge (s.nextOcc + 1) (Nat.le_succ s.nextOcc)
  have huN : u.nextOcc = s.nextOcc ∨ u.nextOcc = s.nextOcc + 1 := by
    rcases step_nextOcc hu_step with h | h
    · left; rwa [hp_next] at h
    · right; rw [h, hp_next]
  have huinto : ∀ i, i < u.nextOcc → hsetup.ρ.f i < u.nextOcc := by
    intro i hi
    rcases huN with hN | hN
    · rw [hN] at hi ⊢
      exact hsetup.into i hi
    · rw [hN] at hi ⊢
      by_cases hiN : i < s.nextOcc
      · have := hsetup.into i hiN
        exact Nat.lt_succ_of_lt this
      · have hiEq : i = s.nextOcc :=
          Nat.le_antisymm (Nat.lt_succ_iff.mp hi) (Nat.le_of_not_lt hiN)
        rw [hiEq, hsetup.fix_ge s.nextOcc (Nat.le_refl s.nextOcc)]
        exact Nat.lt_succ_self _
  have huginto : ∀ i, i < u.nextOcc → hsetup.ρ.g i < u.nextOcc := by
    intro i hi
    rcases huN with hN | hN
    · rw [hN] at hi ⊢
      exact hsetup.ginto i hi
    · rw [hN] at hi ⊢
      by_cases hiN : i < s.nextOcc
      · have := hsetup.ginto i hiN
        exact Nat.lt_succ_of_lt this
      · have hiEq : i = s.nextOcc :=
          Nat.le_antisymm (Nat.lt_succ_iff.mp hi) (Nat.le_of_not_lt hiN)
        rw [hiEq, hsetup.gfix_ge s.nextOcc (Nat.le_refl s.nextOcc)]
        exact Nat.lt_succ_self _
  have hvabs : ofState b v = ofState b s' := by
    calc
      ofState b v = ofState b (sortPending (renameState hsetup.ρ u)) :=
        ofState_pendingPerm b hv_perm
      _ = ofState b (renameState hsetup.ρ u) := ofState_sortPending b _
      _ = ofState b u := hren hsetup.ρ u hufix huinto huginto
      _ = ofState b (sortPending t) := ofState_pendingPerm b hu_perm
      _ = ofState b t := ofState_sortPending b t
      _ = ofState b s' := by
        rw [← ofState_forgetTerminal b t, ht_forget, ofState_forgetTerminal b s']
  refine ⟨renameEvent hsetup.ρ e, ?_⟩
  unfold stepAbs
  have hc : toState b (ofState b s) =
      sortPending (renameState hsetup.ρ (sortPending (forgetTerminal s))) :=
    hsetup.canonEq
  rw [hc, hv_step]
  simp [hvabs, hrep]
/-- Unconditional corollary on canonical concrete spellings. -/
theorem absSimulation_relational_canonical (b : Bounds) :
    ∀ (s : State) (e : Event) (s' : State),
      WellFormed s → LiveTargets s → Canonical b s →
      step? s e = some s' →
      repB b (ofState b s') = true →
      ∃ e' : Event,
        stepAbs b (ofState b s) e' = some (ofState b s') := by
  intro s e s' _wf _live hcanon hstep hrep
  exact ⟨e, abs_simulates_canonical hcanon hrep hstep⟩


end ActorCore
