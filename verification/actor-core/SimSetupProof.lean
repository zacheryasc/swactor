import Final
import Hid
import Simulation
import Represent
import SimulationFull

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

theorem getD_eq_getElem_of_lt {α : Type} {l : List α} {i : Nat} {d : α}
    (h : i < l.length) : l.getD i d = l[i] := by
  rw [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem h]
  rfl

theorem idxOf_eq_of_getElem? {l : List Nat} {k : Nat} {x : Nat}
    (hnd : l.Nodup) (h : l[k]? = some x) : l.idxOf x = k := by
  have hk : k < l.length := by
    rcases List.getElem?_eq_some_iff.mp h with ⟨hk, _⟩
    exact hk
  have hmem : x ∈ l := List.mem_of_getElem? h
  have hix : l.idxOf x < l.length := List.idxOf_lt_length_of_mem hmem
  have hleft : l[l.idxOf x] = x := List.getElem_idxOf hix
  have hright : l[k] = x := by
    have hsome : l[k]? = some l[k] := List.getElem?_eq_getElem hk
    rw [hsome] at h
    exact Option.some.inj h
  have heq : l[l.idxOf x] = l[k] := by rw [hleft, hright]
  exact (List.getElem_inj (h₀ := hix) (h₁ := hk) hnd).mp heq

theorem perm_range_of_nodup_cover {N : Nat} {L : List Nat}
    (hnd : L.Nodup) (hlt : ∀ x, x ∈ L → x < N)
    (hmem : ∀ x, x < N → x ∈ L) :
    L.Perm (List.range N) := by
  rw [List.perm_iff_count]
  intro a
  rw [hnd.count, List.count_range]
  by_cases ha : a < N
  · have ham : a ∈ L := hmem a ha
    simp [ham, ha]
  · have ham : a ∉ L := fun h => ha (hlt a h)
    simp [ham, ha]


theorem canonEndpoint_rename_sort (ρ : OccRenaming) (e : Endpoint) (p : List OccId)
    (hp : p.Perm e.pending) :
    (renameEndpoint ρ (e.withPending p)).withPending
        (sortIds (Endpoint.pending (renameEndpoint ρ (e.withPending p))))
      = canonEndpoint (renameEndpoint ρ e) := by
  cases e <;>
    simp [renameEndpoint, Endpoint.withPending, canonEndpoint, Endpoint.pending,
      sortIds_eq_of_perm (hp.map ρ.f)]

theorem sortPending_rename_sortPending_endpoints (ρ : OccRenaming) (s : State) (a : Addr) :
    (sortPending (renameState ρ (sortPending s))).endpoints a =
      Option.map (fun e => canonEndpoint (renameEndpoint ρ e)) (s.endpoints a) := by
  simp only [sortPending_endpoints, renameState.endpoints]
  rw [Option.map_map, Option.map_map]
  apply Option.map_congr
  intro e he
  exact canonEndpoint_rename_sort ρ e (sortIds e.pending) (sortIds_perm e.pending)

theorem endpoints_toState_ofState (b : Bounds) (s : State) (a : Addr)
    (ha : a < b.maxAddrs) :
    (toState b (ofState b s)).endpoints a =
      Option.map
        (fun e => canonEndpoint
          (remapEndpoint (occRemap (forgetTerminalState (baseAbs s b))) e))
        (s.endpoints a) := by
  simp [toState, ha, AbsState.endpoint, endpoints_ofState_getElem? s b ha,
    Array.getD_eq_getD_getElem?]

theorem tracked_sortPending_rename_sortPending (ρ : OccRenaming) (s : State) (i : OccId) :
    (sortPending (renameState ρ (sortPending s))).tracked i =
      (s.tracked (ρ.g i)).map (renameTracked ρ) := by
  simp [sortPending_tracked, renameState.tracked]

theorem tracked_toState_ofState (b : Bounds) (s : State) (i : OccId)
    (hi : i < b.maxOccs) :
    (toState b (ofState b s)).tracked i =
      (match (occSorted (forgetTerminalState (baseAbs s b)))[i]? with
       | some t => some { t with occ := { t.occ with id := i } }
       | none => none) := by
  simp [toState, hi, AbsState.trackedAt, Array.getD_eq_getD_getElem?,
    tracked_ofState_getElem? s b hi]
  cases h : (occSorted (forgetTerminalState (baseAbs s b)))[i]? <;> simp [h]

end ActorCore

namespace ActorCore

def simSetup_exists (b : Bounds) (s : State) (wf : WellFormed s)
    (live : LiveTargets s) (aligned : OccIdAligned s)
    (hAddr : s.nextAddr ≤ b.maxAddrs) (hOcc : s.nextOcc ≤ b.maxOccs) :
    SimSetup b s := by
  let a0 : AbsState := forgetTerminalState (baseAbs s b)
  let N : Nat := s.nextOcc
  let S : List OccId := (occSorted a0).map (fun t => t.occ.id)
  let C : List OccId := (List.range N).filter (fun x => !(S.contains x))
  let L : List OccId := S ++ C
  have hnext_a0 : a0.nextOcc = N := by simp [a0, N, forgetTerminalState, baseAbs]
  have hal : AlignedBelow s.nextOcc a0 := alignedBelow_forget_baseAbs (s := s) (b := b) (fun id t ht => aligned ht)
  have hSnd : S.Nodup := by
    dsimp [S]
    refine occSorted_ids_nodup_of_aligned hal ?_
    rw [hnext_a0]
    exact Nat.le_refl N
  have hSlt : ∀ x, x ∈ S → x < N := by
    intro x hx
    simp only [S, List.mem_map] at hx
    rcases hx with ⟨t, ht, rfl⟩
    have htent : t ∈ occEntries a0 := (mem_occSorted_iff a0 t).mp ht
    rw [occEntries_eq] at htent
    rcases List.mem_filterMap.mp htent with ⟨id, hidrange, htr⟩
    have hidN : id < a0.nextOcc := List.mem_range.mp hidrange
    have hidlt : id < s.nextOcc := by simpa [hnext_a0] using hidN
    have hidt : t.occ.id = id := hal id hidlt t htr
    rw [hidt]
    exact hidlt
  have hCnd : C.Nodup :=
    (List.filter_sublist (p := fun x => !(S.contains x)) (l := List.range N)).nodup
      (List.nodup_range)
  have hClt : ∀ x, x ∈ C → x < N := by
    intro x hx
    exact List.mem_range.mp (List.mem_filter.mp hx).1
  have hLnd : L.Nodup := by
    dsimp [L]
    rw [List.nodup_append]
    refine ⟨hSnd, hCnd, ?_⟩
    intro a ha c hc hEq
    subst c
    have hcontra : S.contains a = true := List.contains_iff_mem.mpr ha
    have hp : (!(S.contains a)) = true := (List.mem_filter.mp hc).2
    simp [hcontra] at hp
    exact hp ha
  have hLlt : ∀ x, x ∈ L → x < N := by
    intro x hx
    rcases List.mem_append.mp hx with h | h
    · exact hSlt x h
    · exact hClt x h
  have hLmem : ∀ x, x < N → x ∈ L := by
    intro x hx
    by_cases hxS : x ∈ S
    · exact List.mem_append.mpr (Or.inl hxS)
    · refine List.mem_append.mpr (Or.inr ?_)
      refine List.mem_filter.mpr ⟨List.mem_range.mpr hx, ?_⟩
      simp [List.contains_eq_mem, hxS]
  have hLperm : L.Perm (List.range N) := perm_range_of_nodup_cover hLnd hLlt hLmem
  have hLlen : L.length = N := by
    have := hLperm.length_eq
    simpa using this
  let f : OccId → OccId := fun x => if x < N then L.idxOf x else x
  let g : OccId → OccId := fun x => if x < N then L.getD x x else x
  have hfg : ∀ k, f (g k) = k := by
    intro k
    by_cases hk : k < N
    · have hkL : k < L.length := by rw [hLlen]; exact hk
      have hgk : g k = L[k] := by
        dsimp [g]
        rw [if_pos hk]
        exact getD_eq_getElem_of_lt hkL
      have hklt : L[k] < N := hLlt (L[k]) (List.getElem_mem hkL)
      have hidx : L.idxOf (L[k]) = k :=
        idxOf_eq_of_getElem? hLnd (List.getElem?_eq_getElem hkL)
      simp [f, hgk, hklt, hidx]
    · have hgk : g k = k := by simp [g, hk]
      simp [f, hgk, hk]
  have hgf : ∀ k, g (f k) = k := by
    intro k
    by_cases hk : k < N
    · have hkL : k < L.length := by rw [hLlen]; exact hk
      have hmem : k ∈ L := hLmem k hk
      have hidxlt : L.idxOf k < L.length := List.idxOf_lt_length_of_mem hmem
      have hidxN : L.idxOf k < N := by rw [← hLlen]; exact hidxlt
      have hget : L.getD (L.idxOf k) (L.idxOf k) = L[L.idxOf k] :=
        getD_eq_getElem_of_lt hidxlt
      have hidxget : L[L.idxOf k] = k := List.getElem_idxOf hidxlt
      dsimp [f, g]
      rw [if_pos hk, if_pos hidxN, getD_eq_getElem_of_lt hidxlt]
      exact hidxget
    · simp [f, g, hk]
  let ρ : OccRenaming := ⟨f, g, hgf, hfg⟩
  have hfS : ∀ i (hi : i < S.length), f (S[i]'hi) = i := by
    intro i hi
    have hiL : i < L.length := by
      have hle : S.length ≤ L.length := by simp [L]
      omega
    have hSi_lt : S[i] < N := hSlt (S[i]) (List.getElem_mem (l := S) hi)
    have hLi : L[i]? = some (S[i]'hi) := by
      dsimp [L]
      rw [List.getElem?_append_left (l₁ := S) (l₂ := C) hi]
      exact List.getElem?_eq_getElem hi
    have hidx : L.idxOf (S[i]) = i := idxOf_eq_of_getElem? hLnd hLi
    simp [f, hSi_lt, hidx]
  have hgS : ∀ i (hi : i < S.length), g i = S[i]'hi := by
    intro i hi
    have hiL : i < L.length := by
      have hle : S.length ≤ L.length := by simp [L]
      omega
    have hiN : i < N := by rw [← hLlen]; exact hiL
    have hLi : L[i] = S[i]'hi := by
      have h1 : L[i]? = some L[i] := List.getElem?_eq_getElem hiL
      dsimp [L] at h1 ⊢
      rw [List.getElem?_append_left (l₁ := S) (l₂ := C) hi] at h1
      have h2 : S[i]? = some (S[i]'hi) := List.getElem?_eq_getElem hi
      rw [h2] at h1
      exact (Option.some.inj h1).symm
    dsimp [g]
    rw [if_pos hiN]
    rw [getD_eq_getElem_of_lt hiL]
    exact hLi

  let r0 : OccId → OccId := occRemap a0
  have hforget_tracked_eq_a0 : ∀ id, id < b.maxOccs →
      (forgetTerminal s).tracked id = a0.trackedAt id := by
    intro id hid
    dsimp [a0]
    rw [trackedAt_forgetTerminalState, baseAbs_trackedAt s b hid]
    cases h : s.tracked id with
    | none => rfl
    | some t =>
      by_cases ht : t.status.terminal = true
      · simp [forgetTracked, keepNonterminal, ht]
      · simp [forgetTracked, keepNonterminal, ht]
  have hf_eq_remap_tracked : ∀ {id : OccId} {t : Tracked},
      s.tracked id = some t → t.status.terminal = false → ρ.f id = r0 id := by
    intro id t ht hnt
    have hidN : id < N := by
      have := wf.occ_lt_next ht
      exact this
    have hidt : t.occ.id = id := aligned ht
    have ht0 : a0.trackedAt id = some t := by
      dsimp [a0]
      rw [trackedAt_forgetTerminalState, baseAbs_trackedAt s b (Nat.lt_of_lt_of_le hidN hOcc)]
      simp [keepNonterminal, hnt, ht]
    have htent : t ∈ occEntries a0 := by
      rw [occEntries_eq]
      exact List.mem_filterMap.mpr
        ⟨id, List.mem_range.mpr (by simpa [a0, forgetTerminalState, baseAbs] using hidN),
          by simpa using ht0⟩
    rcases List.mem_iff_getElem?.mp ((mem_occSorted_iff a0 t).mpr htent) with ⟨k, hk⟩
    have hSval : S[k]? = some (t.occ.id) := by
      dsimp [S]
      rw [List.getElem?_map, hk]
      rfl
    have hklen : k < S.length := by
      rcases List.getElem?_eq_some_iff.mp hSval with ⟨h, _⟩
      exact h
    have hSk : S[k]'hklen = t.occ.id := by
      have h1 : S[k]? = some (S[k]'hklen) := List.getElem?_eq_getElem hklen
      rw [hSval] at h1
      exact (Option.some.inj h1).symm
    have hfid : ρ.f (t.occ.id) = k := by
      rw [← hSk]
      exact hfS k hklen
    have hr : r0 (t.occ.id) = k :=
      occRemap_eq_of_getElem? (a := a0) (t := t) hk hSnd
    rw [← hidt]
    exact hfid.trans hr.symm
  have hcanon_endpoint : ∀ a e, s.endpoints a = some e →
      canonEndpoint (renameEndpoint ρ e) = canonEndpoint (remapEndpoint r0 e) := by
    intro a e he
    have hpend : ∀ x, x ∈ Endpoint.pending e → ρ.f x = r0 x := by
      intro x hx
      rcases wf.pending_tracked he hx with ⟨t, ht, htar, hst⟩
      exact hf_eq_remap_tracked ht (by rw [hst]; rfl)
    have hinfl : ∀ x, Endpoint.inFlight e = some x → ρ.f x = r0 x := by
      intro x hx
      rcases wf.inFlight_tracked he hx with ⟨t, ht, htar, hst, htok⟩
      exact hf_eq_remap_tracked ht (by rw [hst]; rfl)
    cases e with
    | actor acc st loc p infl started =>
      have hp : p.map ρ.f = p.map r0 := List.map_congr_left hpend
      have hi : Option.map ρ.f infl = Option.map r0 infl :=
        Option.map_congr (fun x hx => hinfl x hx)
      simp [canonEndpoint, renameEndpoint, remapEndpoint, hp, hi]
    | inbox acc st p =>
      have hp : p.map ρ.f = p.map r0 := List.map_congr_left hpend
      simp [canonEndpoint, renameEndpoint, remapEndpoint, hp]

  have hfixN : ∀ k, N ≤ k → f k = k := by
    intro k hk
    dsimp [f]
    rw [if_neg (Nat.not_lt.mpr hk)]
  have hgfixN : ∀ k, N ≤ k → g k = k := by
    intro k hk
    dsimp [g]
    rw [if_neg (Nat.not_lt.mpr hk)]
  have hintoN : ∀ i, i < N → f i < N := by
    intro i hi
    have hmem : i ∈ L := hLmem i hi
    have hidxlt : L.idxOf i < L.length := List.idxOf_lt_length_of_mem hmem
    dsimp [f]
    rw [if_pos hi]
    show L.idxOf i < N
    rw [← hLlen]
    exact hidxlt
  have hgintoN : ∀ i, i < N → g i < N := by
    intro i hi
    have hiL : i < L.length := by rw [hLlen]; exact hi
    have hli : L[i] < N := hLlt (L[i]) (List.getElem_mem (l := L) hiL)
    dsimp [g]
    rw [if_pos hi, getD_eq_getElem_of_lt hiL]
    exact hli
  refine ⟨ρ, hfixN, hgfixN, hintoN, hgintoN, ?_⟩
  · rw [State.mk.injEq]
    refine ⟨?_, ?_, ?_, ?_⟩
    · funext a
      by_cases ha : a < b.maxAddrs
      · rw [endpoints_toState_ofState b s a ha,
          sortPending_rename_sortPending_endpoints ρ (forgetTerminal s) a,
          forgetTerminal_endpoints]
        apply Option.map_congr
        intro e he
        exact (hcanon_endpoint a e he).symm
      · have hnone : s.endpoints a = none := by
          cases h : s.endpoints a with
          | none => rfl
          | some e =>
            have hlt : a < b.maxAddrs := Nat.lt_of_lt_of_le (wf.addr_lt_next h) hAddr
            exact absurd hlt ha
        simp [toState, ha, hnone, sortPending_endpoints, renameState.endpoints]
    · funext i
      by_cases hi : i < b.maxOccs
      · rw [tracked_toState_ofState b s i hi,
            tracked_sortPending_rename_sortPending ρ (forgetTerminal s) i]
        by_cases hiS : i < S.length
        · let hlt : i < (occSorted a0).length := by simpa [S] using hiS
          let t : Tracked := (occSorted a0)[i]'hlt
          have hget : (occSorted a0)[i]? = some t := List.getElem?_eq_getElem hlt
          have hSval : S[i]'hiS = t.occ.id := by
            dsimp [S, t]
            rw [List.getElem_map]
          have hSi_lt : S[i]'hiS < N := hSlt _ (List.getElem_mem hiS)
          have hmax : S[i]'hiS < b.maxOccs := Nat.lt_of_lt_of_le hSi_lt hOcc
          have htent : t ∈ occEntries a0 :=
            (mem_occSorted_iff a0 t).mp (List.getElem_mem hlt)
          rw [occEntries_eq] at htent
          rcases List.mem_filterMap.mp htent with ⟨id, hidrange, htr⟩
          have hidN : id < s.nextOcc := by simpa [hnext_a0] using List.mem_range.mp hidrange
          have hidt : t.occ.id = id := hal id hidN t htr
          have ha0 : a0.trackedAt (t.occ.id) = some t := by
            rw [hidt]
            exact htr
          have htrS : (forgetTerminal s).tracked (S[i]'hiS) = some t := by
            rw [hforget_tracked_eq_a0 (S[i]'hiS) hmax, hSval]
            exact ha0
          have hfSval : ρ.f (t.occ.id) = i := by
            rw [← hSval]
            exact hfS i hiS
          have hρg : ρ.g i = S[i]'hiS := hgS i hiS
          rw [hρg, htrS, hget]
          simp [renameTracked, hfSval]
        · have hlen : (occSorted a0).length = S.length := by simp [S]
          have hiLen : (occSorted a0).length ≤ i := by
            rw [hlen]
            exact Nat.le_of_not_lt hiS
          have hnoneSorted : (occSorted a0)[i]? = none := List.getElem?_eq_none hiLen
          rw [hnoneSorted]
          have hxmax : ρ.g i < b.maxOccs := by
            by_cases hiN : i < N
            · exact Nat.lt_of_lt_of_le (hgintoN i hiN) hOcc
            · have hgi : ρ.g i = i := hgfixN i (Nat.le_of_not_lt hiN)
              rw [hgi]
              exact hi
          have htrX : (forgetTerminal s).tracked (ρ.g i) = a0.trackedAt (ρ.g i) :=
            hforget_tracked_eq_a0 (ρ.g i) hxmax
          rw [htrX]
          have hnoneA0 : a0.trackedAt (ρ.g i) = none := by
            cases h : a0.trackedAt (ρ.g i) with
            | none => rfl
            | some t =>
              exfalso
              have htrF : (forgetTerminal s).tracked (ρ.g i) = some t := by
                rw [hforget_tracked_eq_a0 (ρ.g i) hxmax, h]
              have hxN : ρ.g i < N := (forgetTerminal_wf wf).occ_lt_next htrF
              have htent : t ∈ occEntries a0 := by
                rw [occEntries_eq]
                exact List.mem_filterMap.mpr
                  ⟨ρ.g i,
                    List.mem_range.mpr
                      (by simpa [a0, forgetTerminalState, baseAbs] using hxN), h⟩
              rcases List.mem_iff_getElem?.mp
                  ((mem_occSorted_iff a0 t).mpr htent) with ⟨k, hk⟩
              have hSvalk : S[k]? = some (t.occ.id) := by
                dsimp [S]
                rw [List.getElem?_map, hk]
                rfl
              have hklen : k < S.length := by
                rcases List.getElem?_eq_some_iff.mp hSvalk with ⟨hk', _⟩
                exact hk'
              have hSk : S[k]'hklen = t.occ.id := by
                have h1 : S[k]? = some (S[k]'hklen) := List.getElem?_eq_getElem hklen
                rw [hSvalk] at h1
                exact (Option.some.inj h1).symm
              have hxSk : S[k]'hklen = ρ.g i :=
                hSk.trans (hal (ρ.g i) hxN t h)
              have hfSk : f (S[k]'hklen) = k := hfS k hklen
              have hfx : f (ρ.g i) = i := hfg i
              rw [hxSk] at hfSk
              have hki : k = i := by
                rw [hfSk] at hfx
                exact hfx
              omega
          rw [hnoneA0]
          rfl
      · have hnone : (toState b (ofState b s)).tracked i = none := by
          simp [toState, hi]
        rw [hnone]
        have hNi : N ≤ i := Nat.le_trans hOcc (Nat.le_of_not_lt hi)
        have hgfix_i : ρ.g i = i := hgfixN i hNi
        have hnone_s : s.tracked i = none := by
          cases h : s.tracked i with
          | none => rfl
          | some t => exact absurd (wf.occ_lt_next h) (Nat.not_lt.mpr hNi)
        simp [sortPending_tracked, renameState.tracked, forgetTerminal_tracked,
          hgfix_i, hnone_s]
    · simp [toState, ofState, normalize, canon, canonOcc, sortPending, renameState]
    · simp [toState, ofState, normalize, canon, canonOcc, sortPending, renameState]

end ActorCore
