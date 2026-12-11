import History

set_option warningAsError true
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace Switchboard.Peering

/-!
Liveness and convergence boundary (G12).

The peering transition relation is a safety model: every reachable state
satisfies `WF`, but no scheduler, network, or delivery assumption is part of
`Trace`. This module makes the liveness boundary explicit and proves the local
parts that do not need one:

* `announce_idempotent` and `announce_repeat_stable`: once a valid record has
  been announced, re-delivering it is a fixed point. This is record-layer
  convergence (no oscillation under duplicate delivery), not global peer-map
  convergence.
* `open_stream_not_forced`: an adversarial schedule can tick for any finite
  number of steps while an open stream remains pending, so safety does not
  imply start liveness.
* `tick_trace`: tick-only traces preserve the ACL, streams, sessions, and
  records, so they also cannot make peer maps converge.

`WeakFairStart` and `FairGossip` are the external scheduling assumptions a
future liveness theorem would consume. They are definitions, not theorems, and
the model does not claim that a real OS/network scheduler satisfies them.
-/

/-- A max/tie-break merge is absorbing on its own result. -/
theorem better_absorb (a b : Record) :
    Record.better (Record.better a b) b = Record.better a b := by
  unfold Record.better
  repeat' first | split | omega | rfl

/-- `mergeRecord` is idempotent when both records are valid. -/
theorem mergeRecord_idem {current incoming : Record}
    (hc : current.valid = true) (hi : incoming.valid = true) :
    mergeRecord (mergeRecord current incoming) incoming = mergeRecord current incoming := by
  unfold mergeRecord
  rw [if_pos hc]
  have hv : (Record.better current incoming).valid = true := Record.better_valid hc hi
  rw [if_pos hv]
  exact better_absorb current incoming

/-- Merging the same valid record into a node-keyed map twice equals merging it
    once. This is the convergence (fixed-point) law used by announcements. -/
theorem mergeMap_idem (m : Node → Option Record) (r : Record) (hr : r.valid = true) :
    mergeMap (mergeMap m r) r = mergeMap m r := by
  funext n
  by_cases hn : n = r.node
  · subst hn
    simp only [mergeMap, hr, if_true]
    cases hm : m r.node with
    | none => simp [mergeRecord, hr, Record.better_idem r hr]
    | some old =>
      by_cases ho : old.valid = true
      · simp [mergeRecord_idem ho hr]
      · simp [mergeRecord, ho, hr, Record.better_idem r hr]
  · simp [mergeMap, hr, hn]

/-- A valid record insertion is idempotent, including the full-map drop case. -/
theorem insert_idem (m : RecordMap.MapState) (r : Record) (hr : r.valid = true) :
    RecordMap.insert (RecordMap.insert m r) r = RecordMap.insert m r := by
  simp only [RecordMap.insert, hr, if_true]
  by_cases present : r.node ∈ m.nodes
  · simp [present, mergeMap_idem m.entries r hr]
  · by_cases room : m.nodes.length < MAX_RECORDS
    · simp [present, room, mergeMap_idem m.entries r hr]
    · simp [present, room]

/-- MAP-STABLE: after one successful valid announcement, announcing the same
    record again leaves the record projection unchanged. -/
theorem announce_idempotent {s : State} {sender : Node} {r : Record}
    (valid : r.valid = true) {s1 : State}
    (step : step? s (.announce sender r) = some s1) :
    step? s1 (.announce sender r) = some s1 := by
  simp only [step?] at step
  split at step
  · rename_i hcond
    cases step
    simp only [step?]
    rw [if_pos hcond]
    simp [insert_idem s.records r valid]
  · cases step

/-- Any number of repeated announcements after the first is a stuttering
    suffix: the whole state is already at its fixed point. -/
theorem announce_repeat_stable {s : State} {sender : Node} {r : Record}
    (step : step? s (.announce sender r) = some s) :
    ∀ n, Trace s s (List.replicate n (.announce sender r)) := by
  intro n
  induction n with
  | zero => exact .empty
  | succ n ih =>
    rw [List.replicate_succ]
    exact Trace.next ih (.intro step)

/-- MAP-STABLE: the first successful valid announcement reaches a whole-state
    fixed point; every later duplicate is a stuttering trace from that state. -/
theorem announce_converges {s : State} {sender : Node} {r : Record}
    (valid : r.valid = true) {s1 : State}
    (step : step? s (.announce sender r) = some s1) :
    step? s1 (.announce sender r) = some s1 ∧
      ∀ n, Trace s1 s1 (List.replicate n (.announce sender r)) := by
  have stable := announce_idempotent valid step
  exact ⟨stable, announce_repeat_stable stable⟩

/-- `tick` is always accepted. -/
theorem tick_enabled (s : State) (p : Node) :
    ∃ s', step? s (.tick p) = some s' :=
  ⟨_, rfl⟩

/-- A tick-only trace preserves the authority state and the record map. This
    makes the scheduler's silence observable rather than assumed away. -/
theorem tick_trace (s : State) (p : Node) (n : Nat) :
    ∃ s', Trace s s' (List.replicate n (.tick p)) ∧ s'.memory = s.memory ∧
      s'.streams = s.streams ∧ s'.sessions = s.sessions ∧ s'.records = s.records := by
  induction n with
  | zero => exact ⟨s, .empty, rfl, rfl, rfl, rfl⟩
  | succ n ih =>
    obtain ⟨s', tr, hmem, hstreams, hsessions, hrecords⟩ := ih
    let next : State := { s' with rate := fun q => if q = p then 0 else s'.rate q }
    refine ⟨next, ?_, ?_, ?_, ?_, ?_⟩
    · rw [List.replicate_succ]
      exact Trace.next tr (.intro rfl)
    · simp [next, hmem]
    · simp [next, hstreams]
    · simp [next, hsessions]
    · simp [next, hrecords]

/-- No finite number of scheduler ticks forces an open stream to start. A
    liveness theorem must therefore assume fairness and eventual selection. -/
theorem open_stream_not_forced {s : State} (id : StreamId) (st : Stream) (p : Node)
    (stored : s.streams id = some st) :
    ∀ n, ∃ s', Trace s s' (List.replicate n (.tick p)) ∧ s'.streams id = some st := by
  intro n
  obtain ⟨s', tr, _, hstreams, _, _⟩ := tick_trace s p n
  exact ⟨s', tr, by rw [hstreams]; exact stored⟩

/-- Tick-only schedules also leave the local record map unchanged; peer-map
    convergence cannot follow from safety plus eventual ticking. -/
theorem records_unchanged_under_ticks {s : State} (p : Node) (n : Nat) :
    ∃ s', Trace s s' (List.replicate n (.tick p)) ∧ s'.records = s.records := by
  obtain ⟨s', tr, _, _, _, hrecords⟩ := tick_trace s p n
  exact ⟨s', tr, hrecords⟩

/-- External weak fairness for start selection: every suffix of the schedule
    contains a `startStream` for `id`. This must hold of the scheduler; it is
    deliberately not derivable from `Trace`. -/
def WeakFairStart (schedule : Nat → Event) (id : StreamId) : Prop :=
  ∀ n, ∃ k, n ≤ k ∧ schedule k = .startStream id

/-- External fairness for record dissemination: every suffix contains a gossip
    or snapshot from the named sender. A global convergence theorem would need
    this plus a model of every peer's store; this model has no remote stores. -/
def FairGossip (schedule : Nat → Event) (sender : Node) : Prop :=
  ∀ n, ∃ k, n ≤ k ∧
    (∃ records, schedule k = .gossip sender records) ∨
    (∃ records bytes, schedule k = .snapshot sender records bytes)

end Switchboard.Peering
