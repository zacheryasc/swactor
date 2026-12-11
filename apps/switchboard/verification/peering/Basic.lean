set_option warningAsError true

/-!
Basic peering vocabulary. Identities are naturals in the model; a concrete
implementation supplies the authenticated Ed25519 public key. Sets are
duplicate-free lists with explicit `Nodup` invariants so the model remains
executable without Mathlib.
-/

namespace Switchboard.Peering

abbrev Node := Nat
abbrev ConnId := Nat
abbrev StreamId := Nat
abbrev SessionId := Nat
abbrev BoundaryId := Nat

def MAX_PEERS : Nat := 256
def MAX_BLOCKED : Nat := 256
def MAX_LABEL : Nat := 128
def MAX_RECORDS : Nat := 256
def MAX_RECORD_BYTES : Nat := 4096
def MAX_SNAPSHOT_BYTES : Nat := 65536
def MAX_GOSSIP_BYTES : Nat := 4096
def GOSSIP_RATE : Nat := 64
def MAX_SEEDS : Nat := 64

inductive Cap where
  | shell
  | copy
  | telemetry
  | machine
deriving DecidableEq, Repr, Inhabited, Hashable

namespace Cap

def all : List Cap := [.shell, .copy, .telemetry, .machine]

def name : Cap → String
  | .shell => "shell"
  | .copy => "copy"
  | .telemetry => "telemetry"
  | .machine => "machine"

def parse? : String → Option Cap
  | "shell" => some .shell
  | "copy" => some .copy
  | "telemetry" => some .telemetry
  | "machine" => some .machine
  | _ => none

/-- Capabilities whose request is checked at stream dispatch. -/
def streamCap : Cap → Bool
  | .shell | .copy => true
  | _ => false

/-- Capabilities whose request is checked when the connection is accepted. -/
def connCap : Cap → Bool
  | .telemetry | .machine => true
  | _ => false

/-- Operations that create processes. -/
def processCap : Cap → Bool
  | .shell | .machine => true
  | _ => false

theorem streamCap_not_connCap (c : Cap) : streamCap c = true → connCap c = false := by
  cases c <;> decide

end Cap

/-- A local alias plus the capability set. Labels are hints. -/
structure Grant where
  caps : List Cap := []
  label : Option String := none
deriving DecidableEq, Repr

/-- Node-local capability ACL. `peers` is admission plus grants; `blocked` wins
    over both `peers` and `seeds`; `seeds` confer no capability. -/
structure Acl where
  node : Node
  peers : List Node
  caps : Node → List Cap
  labels : Node → Option String
  blocked : List Node
  seeds : List Node
deriving Inhabited

def remove (p : Node) (l : List Node) : List Node :=
  l.filter (fun q => decide (q ≠ p))

theorem mem_remove (p q : Node) (l : List Node) :
    q ∈ remove p l ↔ q ∈ l ∧ q ≠ p := by
  unfold remove
  simp [List.mem_filter]

theorem nodup_remove (p : Node) (l : List Node) (h : l.Nodup) :
    (remove p l).Nodup := by
  unfold remove
  induction l with
  | nil => simp
  | cons x xs ih =>
    simp only [List.filter_cons]
    split
    · exact List.nodup_cons.mpr ⟨by
        intro hx
        exact (List.nodup_cons.mp h).1 (List.mem_filter.mp hx).1,
        ih (List.nodup_cons.mp h).2⟩
    · exact ih (List.nodup_cons.mp h).2

theorem length_remove_le (p : Node) (l : List Node) :
    (remove p l).length ≤ l.length := by
  unfold remove
  exact List.length_filter_le _ l

namespace Acl

def empty (node : Node) (seeds : List Node) : Acl :=
  { node := node, peers := [], caps := fun _ => [], labels := fun _ => none
    blocked := [], seeds := remove node seeds }

def allows (a : Acl) (p : Node) (c : Cap) : Prop :=
  p ∉ a.blocked ∧ p ∈ a.peers ∧ c ∈ a.caps p

def allowsB (a : Acl) (p : Node) (c : Cap) : Bool :=
  decide (p ∉ a.blocked) && decide (p ∈ a.peers) && decide (c ∈ a.caps p)

theorem allowsB_eq (a : Acl) (p : Node) (c : Cap) :
    a.allowsB p c = true ↔ a.allows p c := by
  unfold allowsB allows
  simp [Bool.and_eq_true, and_assoc]

def admitted (a : Acl) (p : Node) : Prop :=
  p ≠ a.node ∧ p ∉ a.blocked ∧ (p ∈ a.peers ∨ p ∈ a.seeds)

def admittedB (a : Acl) (p : Node) : Bool :=
  decide (p ≠ a.node) && decide (p ∉ a.blocked) &&
    (decide (p ∈ a.peers) || decide (p ∈ a.seeds))

theorem admittedB_eq (a : Acl) (p : Node) :
    a.admittedB p = true ↔ a.admitted p := by
  unfold admittedB admitted
  simp [Bool.and_eq_true, Bool.or_eq_true, and_assoc]

/-- Executable admitted set. The node itself is never admitted. -/
def admittedSet (a : Acl) : List Node :=
  (a.peers ++ a.seeds).filter
    (fun p => decide (p ∉ a.blocked) && decide (p ≠ a.node))

def grantAcl (a : Acl) (p : Node) (caps : Option (List Cap))
    (label : Option String) : Acl :=
  { a with
    peers := List.insert p a.peers
    blocked := remove p a.blocked
    caps := fun q => if q = p then (match caps with
      | some cs => cs
      | none => a.caps q) else a.caps q
    labels := fun q => if q = p then (match label with
      | some l => some l
      | none => a.labels q) else a.labels q }

def grant? (a : Acl) (p : Node) (caps : Option (List Cap))
    (label : Option String) : Option Acl :=
  if p = a.node then none
  else if p ∈ a.peers ∨ a.peers.length < MAX_PEERS then
    some (a.grantAcl p caps label)
  else none

def revoke (a : Acl) (p : Node) (caps : Option (List Cap)) : Acl :=
  { a with
    caps := fun q =>
      if q = p then
        match caps with
        | some cs => (a.caps q).filter (fun c => !decide (c ∈ cs))
        | none => []
      else a.caps q }

def dropAcl (a : Acl) (p : Node) : Acl :=
  { a with
    peers := remove p a.peers
    blocked := List.insert p a.blocked
    caps := fun q => if q = p then [] else a.caps q
    labels := fun q => if q = p then none else a.labels q }

def drop? (a : Acl) (p : Node) : Option Acl :=
  if p = a.node then none
  else if p ∈ a.blocked ∨ a.blocked.length < MAX_BLOCKED then
    some (a.dropAcl p)
  else none

theorem allows_iff (a : Acl) (p : Node) (c : Cap) :
    a.allows p c ↔ p ∉ a.blocked ∧ p ∈ a.peers ∧ c ∈ a.caps p := Iff.rfl

theorem blocked_not_allows (a : Acl) (p : Node) (c : Cap) (h : p ∈ a.blocked) :
    ¬a.allows p c := fun allowed => allowed.1 h

theorem not_peer_not_allows (a : Acl) (p : Node) (c : Cap) (h : p ∉ a.peers) :
    ¬a.allows p c := fun allowed => h allowed.2.1

theorem admits_not_allows_of_seed (a : Acl) (p : Node) (c : Cap)
    (_seed : p ∈ a.seeds) (absent : p ∉ a.peers) : ¬a.allows p c :=
  not_peer_not_allows a p c absent

theorem admitted_mem_admittedSet (a : Acl) (p : Node) (h : a.admitted p) :
    p ∈ a.admittedSet := by
  obtain ⟨hne, hblocked, hpeers⟩ := h
  unfold admittedSet
  simp only [List.mem_filter, List.mem_append]
  exact ⟨hpeers, by simp [hblocked, hne]⟩

theorem admittedSet_admitted (a : Acl) (p : Node) (h : p ∈ a.admittedSet) :
    a.admitted p := by
  unfold admittedSet at h
  simp only [List.mem_filter, List.mem_append, Bool.and_eq_true, decide_eq_true_eq] at h
  obtain ⟨hpeers, hblocked, hne⟩ := h
  exact ⟨hne, hblocked, hpeers⟩

theorem admittedSet_mem_iff (a : Acl) (p : Node) :
    p ∈ a.admittedSet ↔ a.admitted p :=
  ⟨admittedSet_admitted a p, admitted_mem_admittedSet a p⟩

end Acl

/-- The Unicode `Cc` control code points: U+0000–U+001F and U+007F–U+009F.
    This is exactly Rust `char::is_control`. -/
def isControl (c : Char) : Bool :=
  decide (c.toNat < 0x20 || (0x7F ≤ c.toNat && c.toNat ≤ 0x9F))

/-- A label is valid UTF-8 by construction, at most 128 UTF-8 bytes, non-empty,
    and contains no `Cc` control code point. `String.length` is a scalar count
    and must not be used: the implementation bounds `str::len()` bytes. -/
def labelValid (label : Option String) : Prop :=
  match label with
  | none => True
  | some text =>
    text ≠ "" ∧ text.utf8ByteSize ≤ MAX_LABEL ∧
      text.toList.all (fun c => !isControl c) = true

/-- Executable form of `labelValid`. -/
def labelValidB (label : Option String) : Bool :=
  match label with
  | none => true
  | some text =>
    decide (text ≠ "") && decide (text.utf8ByteSize ≤ MAX_LABEL) &&
      text.toList.all (fun c => !isControl c)

theorem labelValidB_eq (label : Option String) : labelValidB label = true ↔ labelValid label := by
  cases label with
  | none => simp [labelValidB, labelValid]
  | some text => simp [labelValidB, labelValid, Bool.and_eq_true, and_assoc]

/-- A self-signed, revisioned advertisement. `tie` stands for the signature
    bytes used by the implementation's equal-revision tie-break. -/
structure Record where
  node : Node
  revision : Nat
  tie : Nat
  valid : Bool
deriving DecidableEq, Repr, Inhabited

end Switchboard.Peering
