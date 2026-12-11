import Acl

set_option warningAsError true
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000
set_option maxRecDepth 100000

/-!
Post-parse ACL document validation.

`AclDoc` is the decoded `access.json` plus the bootstrap seed list, not raw
JSON bytes: duplicate object keys, duplicate set members, and unknown fields
have already been handled by serde at this boundary. The Rust side keeps
byte-level parsing under the fuzz lane; this module models every validation
class the decoder hands to `Access::state_from_document`.

Validation is split into a shared check list (`docChecks`), an executable
acceptance predicate (`docOK`), a typed first-error classifier (`docError?`),
and the accepted ACL (`ofDoc`). This keeps the well-formedness proof independent
of error precedence while still giving every rejection a stated reason.
-/

namespace Switchboard.Peering

inductive DocError where
  | unknownField
  | versionMismatch
  | foreignNode
  | tooManyPeers
  | tooManyBlocked
  | tooManySeeds
  | duplicatePeer
  | duplicateBlocked
  | duplicateSeed
  | selfGrant
  | unknownCapability
  | invalidLabel
  | selfBlock
  | overlap
deriving DecidableEq, Repr

structure DocPeer where
  key : Node
  caps : List String
  label : Option String := none
  /-- Decoded field names, present only to make unknown-field rejection a
      post-parse class. Production `deny_unknown_fields` rejects before this
      boundary; adapters always leave this empty. -/
  fields : List String := []
deriving Repr, Inhabited

structure AclDoc where
  version : Nat
  node : Node
  peers : List DocPeer
  blocked : List Node
  seeds : List Node := []
  fields : List String := []
deriving Repr, Inhabited

def docFieldNames : List String := ["version", "node", "peers", "blocked"]

def peerFieldNames : List String := ["key", "caps", "label"]

def fieldsKnown (d : AclDoc) : Bool :=
  d.fields.all (fun f => f ∈ docFieldNames) &&
    d.peers.all (fun dp => dp.fields.all (fun f => f ∈ peerFieldNames))

def peerKeys (d : AclDoc) : List Node := d.peers.map DocPeer.key

def peerGrant? (d : AclDoc) (p : Node) : Option DocPeer :=
  d.peers.find? (fun dp => decide (dp.key = p))

def parsedCaps (dp : DocPeer) : Option (List Cap) :=
  dp.caps.mapM Cap.parse?

/-- Canonical capability list: the four known capabilities in declaration
    order. This models the `BTreeSet` normalization serde performs before the
    model boundary, and is always duplicate-free. -/
def capSet (xs : List Cap) : List Cap := Cap.all.filter (fun c => c ∈ xs)

theorem capAll_nodup : Cap.all.Nodup := by decide

theorem capSet_nodup (xs : List Cap) : (capSet xs).Nodup := by
  unfold capSet
  exact List.nodup_filter (fun c => c ∈ xs) capAll_nodup

theorem mem_capSet (xs : List Cap) (c : Cap) : c ∈ capSet xs ↔ c ∈ xs := by
  unfold capSet Cap.all
  constructor
  · intro h; exact of_decide_eq_true (List.mem_filter.mp h).2
  · intro h
    refine List.mem_filter.mpr ⟨?_, by simpa using h⟩
    cases c <;> simp

/-- The ACL installed by an accepted document. Seeds never carry capabilities;
    the local node is removed from the seed set exactly as `Access::load` does. -/
def Acl.ofDoc (d : AclDoc) : Acl :=
  { node := d.node
    peers := peerKeys d
    caps := fun p =>
      match peerGrant? d p with
      | some dp => capSet ((parsedCaps dp).getD [])
      | none => []
    labels := fun p => (peerGrant? d p).bind (fun dp => dp.label)
    blocked := d.blocked
    seeds := remove d.node d.seeds }

/-- Every validation condition, in first-error order. -/
def docChecks (node : Node) (d : AclDoc) : List (Bool × DocError) :=
  [ (fieldsKnown d, .unknownField),
    (decide (d.version = 1), .versionMismatch),
    (decide (d.node = node), .foreignNode),
    (decide (d.peers.length ≤ MAX_PEERS), .tooManyPeers),
    (decide (d.blocked.length ≤ MAX_BLOCKED), .tooManyBlocked),
    (decide (d.seeds.length ≤ MAX_SEEDS), .tooManySeeds),
    (decide (peerKeys d).Nodup, .duplicatePeer),
    (decide d.blocked.Nodup, .duplicateBlocked),
    (decide d.seeds.Nodup, .duplicateSeed),
    (d.peers.all (fun dp => decide (dp.key ≠ node)), .selfGrant),
    (d.peers.all (fun dp => (parsedCaps dp).isSome), .unknownCapability),
    (d.peers.all (fun dp => labelValidB dp.label), .invalidLabel),
    (decide (node ∉ d.blocked), .selfBlock),
    (d.peers.all (fun dp => decide (dp.key ∉ d.blocked)), .overlap) ]

def docOK (node : Node) (d : AclDoc) : Bool :=
  (docChecks node d).all (fun check => check.1)

def docError? (node : Node) (d : AclDoc) : Option DocError :=
  ((docChecks node d).find? (fun check => !check.1)).map (fun check => check.2)

def validateDoc (node : Node) (d : AclDoc) : Except DocError Acl :=
  match docError? node d with
  | some error => .error error
  | none => .ok (Acl.ofDoc d)

theorem docChecks_true {node : Node} {d : AclDoc} (h : docOK node d = true) :
    ∀ check ∈ docChecks node d, check.1 = true := by
  unfold docOK at h
  rw [List.all_eq_true] at h
  exact h

theorem docError_none_docOK {node : Node} {d : AclDoc}
    (h : docError? node d = none) : docOK node d = true := by
  unfold docError? at h
  cases hf : (docChecks node d).find? (fun check => !check.1) with
  | none =>
    unfold docOK
    rw [List.all_eq_true]
    intro check hmem
    have hnone := (List.find?_eq_none.mp hf) check hmem
    cases hc : check.1 with
    | false => simp [hc] at hnone
    | true => rfl
  | some found => simp [hf] at h

/-- A rejected document reports the first failing class. -/
theorem validateDoc_rejects {node : Node} {d : AclDoc} {error : DocError}
    (h : docError? node d = some error) : validateDoc node d = .error error := by
  unfold validateDoc
  rw [h]

theorem validateDoc_accepts {node : Node} {d : AclDoc}
    (h : docError? node d = none) : validateDoc node d = .ok (Acl.ofDoc d) := by
  unfold validateDoc
  rw [h]

/-- An accepted document fixes the local node. -/
theorem validateDoc_node {node : Node} {d : AclDoc} {a : Acl}
    (h : validateDoc node d = .ok a) : a.node = node := by
  unfold validateDoc at h
  split at h
  · cases h
  · rename_i hnone
    simp only [Except.ok.injEq] at h
    subst h
    have hall := docChecks_true (docError_none_docOK hnone)
    have hcheck := hall (decide (d.node = node), .foreignNode) (by simp [docChecks])
    simpa [Acl.ofDoc] using of_decide_eq_true hcheck

/-- A rejected class is rejected for the stated reason: every error constructor
    has a concrete triggering document and the validator returns it. -/
theorem reject_unknownField :
    ∃ node d, validateDoc node d = .error .unknownField := by
  refine ⟨9, ⟨1, 9, [], [], [], ["bogus"]⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_versionMismatch :
    ∃ node d, validateDoc node d = .error .versionMismatch := by
  refine ⟨9, ⟨2, 9, [], [], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_foreignNode :
    ∃ node d, validateDoc node d = .error .foreignNode := by
  refine ⟨9, ⟨1, 8, [], [], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_tooManyPeers :
    ∃ node d, validateDoc node d = .error .tooManyPeers := by
  refine ⟨9, ⟨1, 9, List.replicate (MAX_PEERS + 1) { key := 1, caps := [] },
    [], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_tooManyBlocked :
    ∃ node d, validateDoc node d = .error .tooManyBlocked := by
  refine ⟨9, ⟨1, 9, [], List.replicate (MAX_BLOCKED + 1) 1, [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_tooManySeeds :
    ∃ node d, validateDoc node d = .error .tooManySeeds := by
  refine ⟨9, ⟨1, 9, [], [], List.replicate (MAX_SEEDS + 1) 1, []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_duplicatePeer :
    ∃ node d, validateDoc node d = .error .duplicatePeer := by
  refine ⟨9, ⟨1, 9, [{ key := 1, caps := ["shell"] }, { key := 1, caps := ["copy"] }],
    [], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_duplicateBlocked :
    ∃ node d, validateDoc node d = .error .duplicateBlocked := by
  refine ⟨9, ⟨1, 9, [], [1, 1], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_duplicateSeed :
    ∃ node d, validateDoc node d = .error .duplicateSeed := by
  refine ⟨9, ⟨1, 9, [], [], [1, 1], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_selfGrant :
    ∃ node d, validateDoc node d = .error .selfGrant := by
  refine ⟨9, ⟨1, 9, [{ key := 9, caps := ["shell"] }], [], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_unknownCapability :
    ∃ node d, validateDoc node d = .error .unknownCapability := by
  refine ⟨9, ⟨1, 9, [{ key := 1, caps := ["bogus"] }], [], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_invalidLabel :
    ∃ node d, validateDoc node d = .error .invalidLabel := by
  refine ⟨9, ⟨1, 9, [{ key := 1, caps := ["shell"], label := some ("bad" ++ String.singleton (Char.ofNat 7)) }],
    [], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_selfBlock :
    ∃ node d, validateDoc node d = .error .selfBlock := by
  refine ⟨9, ⟨1, 9, [], [9], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

theorem reject_overlap :
    ∃ node d, validateDoc node d = .error .overlap := by
  refine ⟨9, ⟨1, 9, [{ key := 1, caps := ["shell"] }], [1], [], []⟩, ?_⟩
  apply validateDoc_rejects
  decide

/-- Every accepted document yields a well-formed ACL. -/
theorem Acl.ofDoc_wf {node : Node} {d : AclDoc} (h : docOK node d = true) :
    (Acl.ofDoc d).WF := by
  have hok := docChecks_true h
  have hcond (check : Bool × DocError) (hmem : check ∈ docChecks node d) : check.1 = true :=
    hok check hmem
  have hversion : d.version = 1 := of_decide_eq_true (hcond (decide (d.version = 1), .versionMismatch) (by simp [docChecks]))
  have hnode : d.node = node := of_decide_eq_true (hcond (decide (d.node = node), .foreignNode) (by simp [docChecks]))
  have hpeers : d.peers.length ≤ MAX_PEERS := of_decide_eq_true (hcond (decide (d.peers.length ≤ MAX_PEERS), .tooManyPeers) (by simp [docChecks]))
  have hblocked : d.blocked.length ≤ MAX_BLOCKED :=
    of_decide_eq_true (hcond (decide (d.blocked.length ≤ MAX_BLOCKED), .tooManyBlocked) (by simp [docChecks]))
  have hseeds : d.seeds.length ≤ MAX_SEEDS := of_decide_eq_true (hcond (decide (d.seeds.length ≤ MAX_SEEDS), .tooManySeeds) (by simp [docChecks]))
  have hpeerKeys : (peerKeys d).Nodup := of_decide_eq_true (hcond (decide (peerKeys d).Nodup, .duplicatePeer) (by simp [docChecks]))
  have hblockedNodup : d.blocked.Nodup := of_decide_eq_true (hcond (decide d.blocked.Nodup, .duplicateBlocked) (by simp [docChecks]))
  have hseedsNodup : d.seeds.Nodup := of_decide_eq_true (hcond (decide d.seeds.Nodup, .duplicateSeed) (by simp [docChecks]))
  have hself : d.peers.all (fun dp => decide (dp.key ≠ node)) = true :=
    hcond (d.peers.all (fun dp => decide (dp.key ≠ node)), .selfGrant) (by simp [docChecks])
  have hcaps : d.peers.all (fun dp => (parsedCaps dp).isSome) = true :=
    hcond (d.peers.all (fun dp => (parsedCaps dp).isSome), .unknownCapability) (by simp [docChecks])
  have hlabels : d.peers.all (fun dp => labelValidB dp.label) = true :=
    hcond (d.peers.all (fun dp => labelValidB dp.label), .invalidLabel) (by simp [docChecks])
  have hnodeBlocked : node ∉ d.blocked := by
    simpa using of_decide_eq_true (hcond (decide (node ∉ d.blocked), .selfBlock) (by simp [docChecks]))
  have hoverlap : d.peers.all (fun dp => decide (dp.key ∉ d.blocked)) = true :=
    hcond (d.peers.all (fun dp => decide (dp.key ∉ d.blocked)), .overlap) (by simp [docChecks])
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro hp
    simp only [Acl.ofDoc, peerKeys] at hp
    obtain ⟨dp, hdp, hkey⟩ := List.mem_map.mp hp
    have hne := of_decide_eq_true ((List.all_eq_true.mp hself) dp hdp)
    exact hne (hkey.trans hnode)
  · intro hb
    exact hnodeBlocked (by simpa [Acl.ofDoc, ← hnode] using hb)
  · intro hseed
    exact ((mem_remove d.node d.node d.seeds).mp hseed).2 rfl
  · intro p hp hpb
    simp only [Acl.ofDoc, peerKeys] at hp
    obtain ⟨dp, hdp, hkey⟩ := List.mem_map.mp hp
    have hall := List.all_eq_true.mp hoverlap
    have hnp : p ∉ d.blocked := by
      have hmem : dp.key ∉ d.blocked := of_decide_eq_true (hall dp hdp)
      simpa [hkey] using hmem
    exact hnp hpb
  · simpa [Acl.ofDoc, peerKeys] using hpeerKeys
  · simpa [Acl.ofDoc] using hblockedNodup
  · simpa [Acl.ofDoc] using nodup_remove d.node d.seeds hseedsNodup
  · simpa [Acl.ofDoc, peerKeys] using hpeers
  · simpa [Acl.ofDoc] using hblocked
  · exact Nat.le_trans (length_remove_le d.node d.seeds) hseeds
  · intro p
    simp only [Acl.ofDoc]
    cases h : peerGrant? d p with
    | none => simpa [h] using labelValid_none
    | some dp =>
      exact (labelValidB_eq dp.label).mp
        ((List.all_eq_true.mp hlabels) dp (List.mem_of_find?_eq_some h))
  · intro p
    simp only [Acl.ofDoc]
    cases h : peerGrant? d p with
    | none => simp
    | some dp => exact capSet_nodup ((parsedCaps dp).getD [])

theorem validateDoc_wf {node : Node} {d : AclDoc} {a : Acl}
    (h : validateDoc node d = .ok a) : a.WF := by
  unfold validateDoc at h
  split at h
  · cases h
  · rename_i hnone
    simp only [Except.ok.injEq] at h
    subst h
    exact Acl.ofDoc_wf (docError_none_docOK hnone)

end Switchboard.Peering
