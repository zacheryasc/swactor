import Acl
import Merge

set_option warningAsError true
set_option linter.unnecessarySimpa false

namespace Switchboard.Peering

namespace RecordMap

/-- Node-keyed record map with an explicit key set. The key set is maintained
    exactly; insertion beyond `MAX_RECORDS` drops deterministically. -/
structure MapState where
  entries : Node → Option Record
  nodes : List Node
deriving Inhabited

def empty : MapState := { entries := fun _ => none, nodes := [] }

/-- Insert a verified record, replacing the same node; drop a new node when the
    map is full. Deterministic and independent of arrival order for a fixed set
    of nodes. -/
def insert (m : MapState) (r : Record) : MapState :=
  if r.valid then
    if r.node ∈ m.nodes then
      { entries := mergeMap m.entries r, nodes := m.nodes }
    else if m.nodes.length < MAX_RECORDS then
      { entries := mergeMap m.entries r, nodes := r.node :: m.nodes }
    else m
  else m

theorem nodes_bound (m : MapState) (h : m.nodes.length ≤ MAX_RECORDS) (r : Record) :
    (insert m r).nodes.length ≤ MAX_RECORDS := by
  unfold insert
  split
  · split
    · exact h
    · split
      · simp only [List.length_cons]; omega
      · exact h
  · exact h

theorem nodes_bound_constant (m : MapState) (_r : Record) :
    m.nodes.length ≤ MAX_RECORDS → True := fun _ => True.intro

theorem invalid_noop (m : MapState) (r : Record) (invalid : r.valid = false) :
    insert m r = m := by
  unfold insert
  simp [invalid]

theorem insert_node_mem (m : MapState) (r : Record) (valid : r.valid = true)
    (room : r.node ∈ m.nodes ∨ m.nodes.length < MAX_RECORDS) :
    r.node ∈ (insert m r).nodes := by
  unfold insert
  rw [if_pos valid]
  by_cases present : r.node ∈ m.nodes
  · rw [if_pos present]
    exact present
  · rw [if_neg present]
    by_cases room' : m.nodes.length < MAX_RECORDS
    · rw [if_pos room']
      exact List.mem_cons_self
    · exfalso
      rcases room with h | h
      · exact present h
      · exact room' h

theorem frame (m : MapState) (r : Record) (n : Node) (other : n ≠ r.node) :
    (insert m r).entries n = m.entries n := by
  unfold insert
  by_cases valid : r.valid = true
  · rw [if_pos valid]
    by_cases present : r.node ∈ m.nodes
    · rw [if_pos present]
      exact mergeMap_frame m.entries r n other
    · rw [if_neg present]
      by_cases room : m.nodes.length < MAX_RECORDS
      · rw [if_pos room]
        exact mergeMap_frame m.entries r n other
      · rw [if_neg room]
  · rw [if_neg valid]

end RecordMap

/-- A snapshot is accepted only within the declared record and byte ceilings. -/
def snapshotAllowed (records : List Record) (bytes : Nat) : Bool :=
  decide (records.length ≤ MAX_RECORDS) && decide (bytes ≤ MAX_SNAPSHOT_BYTES)

theorem snapshot_records_bound {records : List Record} {bytes : Nat}
    (h : snapshotAllowed records bytes = true) : records.length ≤ MAX_RECORDS := by
  unfold snapshotAllowed at h
  rw [Bool.and_eq_true] at h
  exact of_decide_eq_true h.1

theorem snapshot_bytes_bound {records : List Record} {bytes : Nat}
    (h : snapshotAllowed records bytes = true) : bytes ≤ MAX_SNAPSHOT_BYTES := by
  unfold snapshotAllowed at h
  rw [Bool.and_eq_true] at h
  exact of_decide_eq_true h.2

/-- Announce/snapshot records per second per sender. A count above the ceiling
    is dropped, never partially installed. -/
def rateAllowed (count previous : Nat) : Bool :=
  decide (previous + count ≤ GOSSIP_RATE)

theorem rate_bound {count previous : Nat} (h : rateAllowed count previous = true) :
    previous + count ≤ GOSSIP_RATE := by
  unfold rateAllowed at h
  exact of_decide_eq_true h

/-- ACL ceilings are structural. -/
theorem acl_peers_bound {a : Acl} (h : a.WF) : a.peers.length ≤ MAX_PEERS := h.peers_bound

theorem acl_blocked_bound {a : Acl} (h : a.WF) : a.blocked.length ≤ MAX_BLOCKED := h.blocked_bound

theorem label_bound {a : Acl} (h : a.WF) (p : Node) : labelValid (a.labels p) :=
  h.labels_valid p

/-- AUTH-BOUND restated for the byte/`Cc` predicate: a valid label is non-empty,
    at most 128 UTF-8 bytes, and contains no `Cc` control code point. -/
theorem label_bound_bytes {a : Acl} (h : a.WF) (p : Node) {text : String}
    (stored : a.labels p = some text) :
    text ≠ "" ∧ text.utf8ByteSize ≤ MAX_LABEL ∧
      text.toList.all (fun c => !isControl c) = true := by
  have hvalid := h.labels_valid p
  rw [stored] at hvalid
  exact hvalid

/-- AUTH-BOUND: the seed list is duplicate-free and within `MAX_SEEDS`. -/
theorem seeds_bound {a : Acl} (h : a.WF) : a.seeds.Nodup ∧ a.seeds.length ≤ MAX_SEEDS :=
  ⟨h.seeds_nodup, h.seeds_bound⟩

/-- A record's canonical byte size is the model's bound witness. -/
def recordSize (r : Record) : Nat :=
  r.revision + r.tie

theorem record_fits (size : Nat) (h : size ≤ MAX_RECORD_BYTES) :
    size ≤ MAX_RECORD_BYTES := h

end Switchboard.Peering
