import Abstract
import WF
import Check
import Limits
import Live

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

namespace ActorCore

def sumEndpoints (s : State) (f : Endpoint → Nat) : Nat :=
  ((List.range (s.nextAddr + 1)).map (fun a =>
    match s.endpoints a with
    | some e => f e
    | none => 0)).sum

def sumTracked (s : State) (f : Tracked → Nat) : Nat :=
  ((List.range (s.nextOcc + 1)).map (fun id =>
    match s.tracked id with
    | some t => f t
    | none => 0)).sum

def boundsFor (s : State) : Bounds :=
  { maxAddrs := s.nextAddr + 1
    maxOccs := s.nextOcc + 1
    maxTag := sumEndpoints s Endpoint.accepts + sumTracked s (fun t => t.occ.msg.tag) + 1
    maxValue := sumTracked s (fun t => t.occ.msg.value) + 1
    maxLocal := sumEndpoints s Endpoint.localState + 1 }

theorem le_sum_of_mem {l : List Nat} {x : Nat} (h : x ∈ l) : x ≤ l.sum := by
  induction l with
  | nil => exact absurd h (List.not_mem_nil)
  | cons a as ih =>
      rw [List.sum_cons]
      rcases List.mem_cons.mp h with rfl | h
      · exact Nat.le_add_right _ _
      · exact Nat.le_trans (ih h) (Nat.le_add_left _ _)

theorem lt_sum_succ_of_mem {l : List Nat} {x : Nat} (h : x ∈ l) : x < l.sum + 1 :=
  Nat.lt_succ_of_le (le_sum_of_mem h)

@[simp] theorem accepts_remapEndpoint (remap : OccId → OccId) (e : Endpoint) :
    (remapEndpoint remap e).accepts = e.accepts := by cases e <;> rfl

@[simp] theorem localState_remapEndpoint (remap : OccId → OccId) (e : Endpoint) :
    (remapEndpoint remap e).localState = e.localState := by cases e <;> rfl

@[simp] theorem accepts_canonEndpoint (e : Endpoint) :
    (canonEndpoint e).accepts = e.accepts := by cases e <;> rfl

@[simp] theorem localState_canonEndpoint (e : Endpoint) :
    (canonEndpoint e).localState = e.localState := by cases e <;> rfl

theorem mem_insertId {id : OccId} : ∀ {x : OccId} {ids : List OccId},
    x ∈ insertId id ids ↔ x = id ∨ x ∈ ids
  | x, [] => by simp [insertId]
  | x, y :: ys => by
      unfold insertId
      split
      · simp only [List.mem_cons, or_assoc, or_left_comm, or_comm]
      · simp only [List.mem_cons]
        rw [mem_insertId]
        simp only [or_assoc, or_left_comm, or_comm]

theorem mem_sortIds {x : OccId} : ∀ {ids : List OccId}, x ∈ sortIds ids ↔ x ∈ ids
  | [] => by simp [sortIds]
  | y :: ys => by
      have h : sortIds (y :: ys) = insertId y (sortIds ys) := by simp [sortIds]
      rw [h, mem_insertId, mem_sortIds, List.mem_cons]

theorem pending_canon_remap {remap : OccId → OccId} (e : Endpoint) (id : OccId) :
    id ∈ (canonEndpoint (remapEndpoint remap e)).pending ↔
      ∃ x, x ∈ e.pending ∧ remap x = id := by
  cases e <;>
    simp [canonEndpoint, remapEndpoint, Endpoint.pending, mem_sortIds, List.mem_map]

theorem inFlight_canon_remap {remap : OccId → OccId} (e : Endpoint) (id : OccId) :
    (canonEndpoint (remapEndpoint remap e)).inFlight = some id ↔
      ∃ x, e.inFlight = some x ∧ remap x = id := by
  cases e <;> simp [canonEndpoint, remapEndpoint, Endpoint.inFlight]

theorem length_occSorted (s : AbsState) :
    (occSorted s).length = (occEntries s).length := by
  simp [occSorted]

theorem length_occEntries_le (s : AbsState) :
    (occEntries s).length ≤ s.nextOcc := by
  unfold occEntries
  calc
    _ ≤ (List.range s.nextOcc).length := List.length_filterMap_le _ _
    _ = s.nextOcc := List.length_range

theorem occRemap_lt_succ (s : AbsState) {id : OccId} (hid : id < s.nextOcc) :
    occRemap s id < s.nextOcc + 1 := by
  unfold occRemap
  dsimp only
  cases hfind : ((occSorted s).zipIdx.map (fun entry => (entry.1.occ.id, entry.2))).find?
      (fun pair => pair.1 = id) with
  | none =>
      simp only [hfind]
      exact Nat.lt_succ_of_lt hid
  | some pair =>
      simp only [hfind]
      have hmem : pair ∈ ((occSorted s).zipIdx.map (fun entry => (entry.1.occ.id, entry.2))) :=
        List.mem_of_find?_eq_some hfind
      simp only [List.mem_map] at hmem
      rcases hmem with ⟨entry, hentry, heq⟩
      rw [← heq]
      have hz := List.mem_zipIdx hentry
      have hlen : entry.2 < (occSorted s).length := by
        have := hz.2.1
        simpa using this
      have hle : (occSorted s).length ≤ s.nextOcc := by
        rw [length_occSorted]; exact length_occEntries_le s
      exact Nat.lt_succ_of_le (Nat.le_trans (Nat.le_of_lt hlen) hle)

def baseAbs (s : State) (b : Bounds) : AbsState :=
  { endpoints := Array.ofFn (fun i : Fin b.maxAddrs => s.endpoints i.val)
    tracked := Array.ofFn (fun i : Fin b.maxOccs => s.tracked i.val)
    nextAddr := s.nextAddr
    nextOcc := s.nextOcc }

def forgetTerminalState (a : AbsState) : AbsState :=
  { a with tracked := a.tracked.map (fun o =>
      match o with
      | none => none
      | some t => if t.status.terminal then none else some t) }

theorem ofState_eq_normalize_baseAbs (b : Bounds) (s : State) :
    ofState b s = normalize (baseAbs s b) := rfl

theorem normalize_eq (a : AbsState) :
    normalize a = canon (canonOcc (forgetTerminalState a)) := rfl

theorem baseAbs_endpoint (s : State) (b : Bounds) {a : Addr}
    (h : a < b.maxAddrs) : (baseAbs s b).endpoint a = s.endpoints a := by
  show (Array.ofFn (fun i : Fin b.maxAddrs => s.endpoints i.val)).getD a none = s.endpoints a
  rw [Array.getD_eq_getD_getElem?, Array.getElem?_ofFn]
  simp [h]

theorem baseAbs_trackedAt (s : State) (b : Bounds) {id : OccId}
    (h : id < b.maxOccs) : (baseAbs s b).trackedAt id = s.tracked id := by
  show (Array.ofFn (fun i : Fin b.maxOccs => s.tracked i.val)).getD id none = s.tracked id
  rw [Array.getD_eq_getD_getElem?, Array.getElem?_ofFn]
  simp [h]

theorem forgetTerminalState_trackedAt_some {a : AbsState} {id : OccId} {t : Tracked}
    (h : (forgetTerminalState a).trackedAt id = some t) :
    a.trackedAt id = some t ∧ t.status.terminal = false := by
  unfold forgetTerminalState AbsState.trackedAt at h
  rw [Array.getD_eq_getD_getElem?, Array.getElem?_map] at h
  cases hget : a.tracked[id]? with
  | none => simp [hget] at h
  | some u =>
      have hdu : a.trackedAt id = u := by
        unfold AbsState.trackedAt
        rw [Array.getD_eq_getD_getElem?, hget]
        rfl
      simp only [hget, Option.map_some, Option.getD_some] at h
      cases u with
      | none => simp at h
      | some u' =>
          simp only at h
          split at h
          · simp at h
          · rename_i hterm
            simp only [Option.some.injEq] at h
            subst h
            exact ⟨by simp [hdu], by simpa using hterm⟩

theorem mem_occSorted_iff (s : AbsState) (t : Tracked) :
    t ∈ occSorted s ↔ t ∈ occEntries s := by
  constructor
  · intro h
    simp only [occSorted, List.mem_map, List.mem_mergeSort] at h
    rcases h with ⟨a, ⟨u, hu, rfl⟩, hst⟩
    have hut : u = t := by simpa using hst
    rw [hut] at hu
    exact hu
  · intro h
    simp only [occSorted, List.mem_map, List.mem_mergeSort]
    exact ⟨(occKey s t, t), ⟨t, h, rfl⟩, rfl⟩

theorem endpointBounded_of_forall (b : Bounds) (e : Endpoint)
    (hacc : e.accepts < b.maxTag)
    (hlocal : e.localState < b.maxLocal)
    (hp : ∀ id, id ∈ e.pending → id < b.maxOccs)
    (hf : ∀ id, e.inFlight = some id → id < b.maxOccs) :
    endpointBounded b e = true := by
  cases e with
  | actor t st l p f started =>
      simp only [endpointBounded, Endpoint.accepts, Endpoint.localState,
        Endpoint.pending, Endpoint.inFlight]
      repeat' rw [Bool.and_eq_true]
      refine ⟨decide_eq_true hacc, ⟨⟨decide_eq_true hlocal, ?_⟩, ?_⟩⟩
      · rw [List.all_eq_true]
        intro id hid
        exact decide_eq_true (hp id hid)
      · cases f with
        | none => rfl
        | some id => exact decide_eq_true (hf id rfl)
  | inbox t st p =>
      simp only [endpointBounded, Endpoint.accepts, Endpoint.pending]
      repeat' rw [Bool.and_eq_true]
      refine ⟨decide_eq_true hacc, ?_⟩
      rw [List.all_eq_true]
      intro id hid
      exact decide_eq_true (hp id hid)

theorem trackedBounded_of (b : Bounds) (t : Tracked)
    (htarget : t.target < b.maxAddrs)
    (htag : t.occ.msg.tag < b.maxTag)
    (hvalue : t.occ.msg.value < b.maxValue) :
    trackedBounded b t = true := by
  simp only [trackedBounded]
  repeat' rw [Bool.and_eq_true]
  exact ⟨⟨decide_eq_true htarget, decide_eq_true htag⟩, decide_eq_true hvalue⟩

theorem size_endpoints_ofState (s : State) (b : Bounds) :
    (ofState b s).endpoints.size = b.maxAddrs := by
  rw [ofState_eq_normalize_baseAbs, normalize_eq]
  simp [canon, canonOcc, forgetTerminalState, baseAbs]

theorem size_tracked_ofState (s : State) (b : Bounds) :
    (ofState b s).tracked.size = b.maxOccs := by
  rw [ofState_eq_normalize_baseAbs, normalize_eq]
  simp [canon, canonOcc, forgetTerminalState, baseAbs]

theorem endpoints_ofState_getElem? (s : State) (b : Bounds) {i : Nat}
    (hi : i < b.maxAddrs) :
    (ofState b s).endpoints[i]? =
      some (Option.map
        (fun e => canonEndpoint (remapEndpoint (occRemap (forgetTerminalState (baseAbs s b))) e))
        (s.endpoints i)) := by
  rw [ofState_eq_normalize_baseAbs, normalize_eq]
  simp only [canon, canonOcc, forgetTerminalState, baseAbs,
    Array.getElem?_map, Array.getElem?_ofFn, Option.map_map]
  simp [hi] <;> rfl

theorem tracked_ofState_getElem? (s : State) (b : Bounds) {i : Nat}
    (hi : i < b.maxOccs) :
    (ofState b s).tracked[i]? =
      some (match (occSorted (forgetTerminalState (baseAbs s b)))[i]? with
       | some t => some { t with occ := { t.occ with id := i } }
       | none => none) := by
  rw [ofState_eq_normalize_baseAbs, normalize_eq]
  simp only [canon, canonOcc, forgetTerminalState, baseAbs,
    Array.getElem?_ofFn, Array.size_map]
  simp [hi, Array.size_ofFn] <;> rfl

theorem repB_ofState_boundsFor (s : State) (wf : WellFormed s) (live : LiveTargets s) :
    repB (boundsFor s) (ofState (boundsFor s) s) = true := by
  let b := boundsFor s
  change repB b (ofState b s) = true
  let a := forgetTerminalState (baseAbs s b)
  have hszE : (ofState b s).endpoints.size = b.maxAddrs := size_endpoints_ofState s b
  have hszT : (ofState b s).tracked.size = b.maxOccs := size_tracked_ofState s b
  have hnextA : (ofState b s).nextAddr ≤ b.maxAddrs := by
    rw [ofState_eq_normalize_baseAbs, normalize_eq]
    simp [canon, canonOcc, forgetTerminalState, baseAbs, b, boundsFor]
  have hnextO : (ofState b s).nextOcc ≤ b.maxOccs := by
    rw [ofState_eq_normalize_baseAbs, normalize_eq]
    simp [canon, canonOcc, forgetTerminalState, baseAbs, b, boundsFor]
  have hallE : (ofState b s).endpoints.all
      (fun entry => match entry with
        | none => true
        | some e => endpointBounded b e) = true := by
    rw [Array.all_eq_true]
    intro i hi
    have hi' : i < b.maxAddrs := by
      simpa [size_endpoints_ofState s b] using hi
    have hiaddr : i < s.nextAddr + 1 := by
      simpa [b, boundsFor] using hi'
    have hopt := endpoints_ofState_getElem? s b hi'
    have hget : (ofState b s).endpoints[i] =
        Option.map
          (fun e => canonEndpoint (remapEndpoint (occRemap a) e))
          (s.endpoints i) := by
      have hh := Array.getElem?_eq_getElem hi
      rw [hopt] at hh
      exact (Option.some.inj hh).symm
    cases he : s.endpoints i with
    | none =>
        rw [hget, he]
        rfl
    | some e =>
        have hget' : (ofState b s).endpoints[i] =
            some (canonEndpoint (remapEndpoint (occRemap a) e)) := by
          rw [hget, he]
          rfl
        rw [hget']
        show endpointBounded b (canonEndpoint (remapEndpoint (occRemap a) e)) = true
        apply endpointBounded_of_forall
        · rw [accepts_canonEndpoint, accepts_remapEndpoint]
          have hmem : e.accepts ∈
              ((List.range (s.nextAddr + 1)).map (fun a =>
                match s.endpoints a with
                | some e => e.accepts
                | none => 0)) := by
            rw [List.mem_map]
            exact ⟨i, List.mem_range.mpr hiaddr, by rw [he]⟩
          have hlt := lt_sum_succ_of_mem hmem
          have hle : sumEndpoints s Endpoint.accepts + 1 ≤ b.maxTag := by
            show sumEndpoints s Endpoint.accepts + 1 ≤
              sumEndpoints s Endpoint.accepts + sumTracked s (fun t => t.occ.msg.tag) + 1
            exact Nat.add_le_add_right (Nat.le_add_right _ _) 1
          exact Nat.lt_of_lt_of_le hlt hle
        · rw [localState_canonEndpoint, localState_remapEndpoint]
          have hmem : e.localState ∈
              ((List.range (s.nextAddr + 1)).map (fun a =>
                match s.endpoints a with
                | some e => e.localState
                | none => 0)) := by
            rw [List.mem_map]
            exact ⟨i, List.mem_range.mpr hiaddr, by rw [he]⟩
          have hlt := lt_sum_succ_of_mem hmem
          show e.localState < b.maxLocal
          exact hlt
        · intro id hid
          rcases (pending_canon_remap (remap := occRemap a) e id).mp hid with ⟨x, hxmem, hxid⟩
          rcases wf.pending_tracked he hxmem with ⟨t, ht, _, _⟩
          have hxnext : x < a.nextOcc := by
            simpa [a, forgetTerminalState, baseAbs] using wf.occ_lt_next ht
          have hr := occRemap_lt_succ a hxnext
          rw [← hxid]
          show occRemap a x < s.nextOcc + 1
          simpa [a, forgetTerminalState, baseAbs] using hr
        · intro id hid
          rcases (inFlight_canon_remap (remap := occRemap a) e id).mp hid with ⟨x, hx, hxid⟩
          rcases wf.inFlight_tracked he hx with ⟨t, ht, _, _, _⟩
          have hxnext : x < a.nextOcc := by
            simpa [a, forgetTerminalState, baseAbs] using wf.occ_lt_next ht
          have hr := occRemap_lt_succ a hxnext
          rw [← hxid]
          show occRemap a x < s.nextOcc + 1
          simpa [a, forgetTerminalState, baseAbs] using hr
  have hallT : (ofState b s).tracked.all
      (fun entry => match entry with
        | none => true
        | some t => trackedBounded b t) = true := by
    rw [Array.all_eq_true]
    intro i hi
    have hi' : i < b.maxOccs := by
      simpa [size_tracked_ofState s b] using hi
    have hopt := tracked_ofState_getElem? s b hi'
    have hget : (ofState b s).tracked[i] =
        (match (occSorted a)[i]? with
         | some t => some { t with occ := { t.occ with id := i } }
         | none => none) := by
      have hh := Array.getElem?_eq_getElem hi
      rw [hopt] at hh
      exact (Option.some.inj hh).symm
    rw [hget]
    cases hs : (occSorted a)[i]? with
    | none => rfl
    | some t =>
        show trackedBounded b { t with occ := { t.occ with id := i } } = true
        have htmem : t ∈ occSorted a := by
          rcases List.getElem?_eq_some_iff.mp hs with ⟨hj, hjeq⟩
          rw [← hjeq]
          exact List.getElem_mem hj
        have htentries : t ∈ occEntries a := (mem_occSorted_iff a t).mp htmem
        rcases List.mem_filterMap.mp htentries with ⟨j, hjrange, htrackedAt⟩
        have haj : a.trackedAt j = some t := by
          cases h : a.trackedAt j with
          | none => simp [h] at htrackedAt
          | some u => simpa [h] using htrackedAt
        have hbase := forgetTerminalState_trackedAt_some
          (a := baseAbs s b) (id := j) (t := t) (by simpa [a] using haj)
        rcases hbase with ⟨hbaseAt, hterm⟩
        have hjlt : j < b.maxOccs := by
          have hj : j < s.nextOcc := by
            have := List.mem_range.mp hjrange
            simpa [a, forgetTerminalState, baseAbs] using this
          show j < s.nextOcc + 1
          exact Nat.lt_succ_of_lt hj
        have hstr : s.tracked j = some t := by
          rw [← baseAbs_trackedAt s b hjlt]
          exact hbaseAt
        rcases live hstr hterm with ⟨e, he⟩
        have htarget : t.target < b.maxAddrs := by
          show t.target < s.nextAddr + 1
          exact Nat.lt_succ_of_lt (wf.addr_lt_next he)
        have hjnext : j < s.nextOcc + 1 := by
          have hj : j < s.nextOcc := by
            have := List.mem_range.mp hjrange
            simpa [a, forgetTerminalState, baseAbs, b, boundsFor] using this
          exact Nat.lt_succ_of_lt hj
        have htagmem : t.occ.msg.tag ∈
            ((List.range (s.nextOcc + 1)).map (fun id =>
              match s.tracked id with
              | some u => u.occ.msg.tag
              | none => 0)) := by
          rw [List.mem_map]
          exact ⟨j, List.mem_range.mpr hjnext, by rw [hstr]⟩
        have htaglt := lt_sum_succ_of_mem htagmem
        have htag : t.occ.msg.tag < b.maxTag := by
          have hle : sumTracked s (fun t => t.occ.msg.tag) + 1 ≤ b.maxTag := by
            show sumTracked s (fun t => t.occ.msg.tag) + 1 ≤
              sumEndpoints s Endpoint.accepts + sumTracked s (fun t => t.occ.msg.tag) + 1
            exact Nat.add_le_add_right (Nat.le_add_left _ _) 1
          exact Nat.lt_of_lt_of_le htaglt hle
        have hvalmem : t.occ.msg.value ∈
            ((List.range (s.nextOcc + 1)).map (fun id =>
              match s.tracked id with
              | some u => u.occ.msg.value
              | none => 0)) := by
          rw [List.mem_map]
          exact ⟨j, List.mem_range.mpr hjnext, by rw [hstr]⟩
        have hval : t.occ.msg.value < b.maxValue := by
          have hvallt := lt_sum_succ_of_mem hvalmem
          show t.occ.msg.value < b.maxValue
          exact hvallt
        exact trackedBounded_of b { t with occ := { t.occ with id := i } } htarget htag hval
  rw [hszE] at hallE
  rw [hszT] at hallT
  rw [repB]
  simp only [hszE, hszT, hnextA, hnextO, Bool.and_eq_true, decide_eq_true_eq]
  simp only [true_and, and_true]
  exact ⟨hallE, hallT⟩

theorem exists_bounds_representable (s : State) (wf : WellFormed s) (live : LiveTargets s) :
    ∃ b : Bounds, repB b (ofState b s) = true :=
  ⟨boundsFor s, repB_ofState_boundsFor s wf live⟩

/-- Every trace from the empty state reaches a state representable at some
    bounds.  `WellFormed` and the selecting-in-flight discipline are propagated
    by `trace_wf`/`Trace.discipline`; `LiveTargets` is propagated by
    `Trace.liveTargets`. -/
theorem reachable_representable {s : State} {events : List Event}
    (tr : Trace emptyState events s) :
    ∃ b : Bounds, repB b (ofState b s) = true := by
  have hwf : WellFormed emptyState := emptyState_wf
  have hdisc : InFlightDiscipline emptyState := emptyState_discipline
  have hlive : LiveTargets s := Trace.liveTargets tr hwf hdisc emptyState_liveTargets
  exact exists_bounds_representable s (trace_wf tr hwf) hlive

end ActorCore
