import Basic
import Std.Data.HashMap

set_option warningAsError true
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000

/-!
ACL-only finite quotient.

The quotient covers the local ACL document and its startup boundary: grants,
revocations, drops, admission refresh, connection baselines, label classes,
commit outcomes, restart, and missing/corrupt load. It deliberately excludes
streams, sessions, records, and names, which have their own quotients and do
not decide ACL authorization.

Representability boundary: labels are represented by validity class (none,
valid, invalid) rather than string content; revisions are a monotone counter
that does not feed the authorization predicate and are not quotiented; the
seed set is a bounded subset of the peer domain; and the document domain is
the finite set of peer/capability/blocked/label tuples under the declared
bounds. Startup with an accepted document is represented by the initial states
whose `disk` holds that document; a corrupt document is a refusing event.
-/

namespace Switchboard.Peering

structure AclBounds where
  /-- Peer slots including the local node at index 0. -/
  peers : Nat := 2
  /-- Compared capability bits. Four bits model the production vocabulary. -/
  caps : Nat := 2
  /-- Maximum blocked keys. -/
  blocked : Nat := 1
  /-- Maximum bootstrap seeds. -/
  seeds : Nat := 1
  /-- Connection slots. -/
  conns : Nat := 1
deriving Repr, DecidableEq, Inhabited

namespace AclBounds

def fromString? (text : String) : Option AclBounds :=
  match (text.splitOn ",").map String.toNat? with
  | [some p, some c, some b, some s, some k] =>
    if p < 2 || c = 0 || k = 0 then none
    else some { peers := p, caps := c, blocked := b, seeds := s, conns := k }
  | _ => none

end AclBounds

def bit (n : Nat) : Nat := 1 <<< n

def hasBit (mask n : Nat) : Bool := mask.testBit n

def withBit (mask n : Nat) : Nat := mask ||| bit n

def withoutBit (mask n : Nat) : Nat :=
  if mask.testBit n then mask - bit n else mask

def popcount (mask peers : Nat) : Nat :=
  ((List.range peers).filter (fun i => mask.testBit i)).length

/-- One accepted ACL document as the startup boundary exposes it to the
    quotient. `Document.lean` owns full typed `DocError` reachability; every
    rejected class maps to the single `loadCorrupt` event (no successor). -/
structure QuotDoc where
  peerCaps : Array Nat
  present : Nat
  blocked : Nat
  labels : Array Nat
deriving Repr, BEq

instance : Hashable QuotDoc where
  hash d :=
    mixHash (hash d.peerCaps.toList)
      (mixHash (hash d.present) (mixHash (hash d.blocked) (hash d.labels.toList)))

structure AclConnAbs where
  peer : Nat
  /-- 0 = no accept gate; `c + 1` = capability bit `c`. -/
  gate : Nat
  /-- Capability mask observed at accept. -/
  baseline : Nat
  /-- A revoke/drop completed after accept. -/
  dirty : Bool := false
  isOpen : Bool := true
deriving Repr, BEq, DecidableEq, Hashable

structure AclState where
  peerCaps : Array Nat
  present : Nat
  blocked : Nat
  seeds : Nat
  labels : Array Nat
  conns : Array (Option AclConnAbs)
  disk : Option QuotDoc
deriving Repr, BEq

instance : Hashable AclState where
  hash s :=
    mixHash (hash s.peerCaps.toList)
      (mixHash (hash s.present)
        (mixHash (hash s.blocked)
          (mixHash (hash s.seeds)
            (mixHash (hash s.labels.toList)
              (mixHash (hash s.conns.toList) (hash s.disk))))))

namespace AclState

def capsAt (s : AclState) (p : Nat) : Nat := s.peerCaps.getD p 0

def labelAt (s : AclState) (p : Nat) : Nat := s.labels.getD p 0

def allows (s : AclState) (p c : Nat) : Prop :=
  p ≠ 0 ∧ hasBit s.present p = true ∧ hasBit s.blocked p = false ∧
    hasBit (s.capsAt p) c = true

def admitted (s : AclState) (p : Nat) : Prop :=
  p ≠ 0 ∧ hasBit s.blocked p = false ∧
    (hasBit s.present p = true ∨ hasBit s.seeds p = true)

instance (s : AclState) (p c : Nat) : Decidable (s.allows p c) := by
  unfold allows; infer_instance

instance (s : AclState) (p : Nat) : Decidable (s.admitted p) := by
  unfold admitted; infer_instance

def allowsB (s : AclState) (p c : Nat) : Bool := decide (s.allows p c)

def admittedB (s : AclState) (p : Nat) : Bool := decide (s.admitted p)

def gateAllows (s : AclState) (c : AclConnAbs) : Bool :=
  if c.gate = 0 then true
  else s.allowsB c.peer (c.gate - 1)

def baselineAllowed (s : AclState) (c : AclConnAbs) : Bool :=
  (c.baseline &&& s.capsAt c.peer) = c.baseline

def keepConn (s : AclState) (c : AclConnAbs) : Bool :=
  c.isOpen && !c.dirty && s.admittedB c.peer && s.gateAllows c && s.baselineAllowed c

def refreshConns (s : AclState) : AclState :=
  { s with conns := s.conns.map (fun entry =>
      entry.map (fun conn => { conn with isOpen := s.keepConn conn })) }

/-- Mark every connection of `peers` dirty; the following refresh closes what
    the revoke/drop generation change invalidated. -/
def markDirty (s : AclState) (peers : Nat) : AclState :=
  { s with conns := s.conns.map (fun entry =>
      entry.map (fun conn =>
        if conn.peer < 32 && hasBit peers conn.peer then
          { conn with dirty := true }
        else conn)) }

def closeAll (s : AclState) : AclState :=
  { s with conns := s.conns.map (fun entry => entry.map (fun conn => { conn with isOpen := false })) }

def doc (s : AclState) : QuotDoc :=
  { peerCaps := s.peerCaps, present := s.present, blocked := s.blocked, labels := s.labels }

def setSeeds (s : AclState) (seeds : Nat) : AclState := { s with seeds := seeds }

def empty (b : AclBounds) : AclState :=
  { peerCaps := Array.replicate b.peers 0
    present := 0
    blocked := 0
    seeds := 0
    labels := Array.replicate b.peers 0
    conns := Array.replicate b.conns none
    disk := none }

def ofDoc (b : AclBounds) (seeds : Nat) (document : QuotDoc) : AclState :=
  { peerCaps := document.peerCaps
    present := document.present
    blocked := document.blocked
    seeds := seeds
    labels := document.labels
    conns := Array.replicate b.conns none
    disk := some document }

def loadDoc (s : AclState) (document : QuotDoc) : AclState :=
  { s with
    peerCaps := document.peerCaps
    present := document.present
    blocked := document.blocked
    labels := document.labels
    disk := some document }

def restart (s : AclState) : AclState :=
  let next :=
    match s.disk with
    | some document => s.loadDoc document
    | none =>
      { s with
        peerCaps := Array.replicate s.peerCaps.size 0
        present := 0
        blocked := 0
        labels := Array.replicate s.labels.size 0 }
  next.closeAll

def docWF (b : AclBounds) (d : QuotDoc) : Bool :=
  d.peerCaps.size == b.peers && d.labels.size == b.peers &&
    !hasBit d.present 0 && !hasBit d.blocked 0 &&
    (d.present &&& d.blocked) == 0 &&
    decide (popcount d.blocked b.peers ≤ b.blocked) &&
    (List.range b.peers).all (fun p =>
      (hasBit d.present p || d.peerCaps.getD p 0 == 0) &&
      (hasBit d.present p || d.labels.getD p 0 == 0) &&
      decide (d.labels.getD p 0 < 2))

def inBounds (b : AclBounds) (s : AclState) : Bool :=
  s.peerCaps.size == b.peers && s.labels.size == b.peers && s.conns.size == b.conns &&
    !hasBit s.present 0 && !hasBit s.blocked 0 && !hasBit s.seeds 0 &&
    (s.present &&& s.blocked) == 0 &&
    decide (popcount s.blocked b.peers ≤ b.blocked) &&
    decide (popcount s.seeds b.peers ≤ b.seeds) &&
    (List.range b.peers).all (fun p => decide (s.labels.getD p 0 < 2)) &&
    (match s.disk with | some document => docWF b document | none => true)

end AclState

open AclState

inductive AclOutcome where
  | success
  | failBefore
  | failAfter
deriving Repr, BEq, DecidableEq

inductive AclEvent where
  /-- `label`: 0 none, 1 valid, 2 invalid. -/
  | grant (p mask label : Nat) (outcome : AclOutcome)
  | revoke (p c : Nat) (outcome : AclOutcome)
  | drop (p : Nat) (outcome : AclOutcome)
  | connect (slot p gate : Nat)
  | disconnect (slot : Nat)
  | aclChange
  | admissionRefresh
  | restart
  | loadMissing
  | loadCorrupt
deriving Repr, BEq, DecidableEq

namespace AclState

def setConn (s : AclState) (slot : Nat) (v : Option AclConnAbs) : AclState :=
  { s with conns := s.conns.set! slot v }

def grantCandidate (s : AclState) (p mask label : Nat) : QuotDoc :=
  { peerCaps := s.peerCaps.set! p mask
    present := withBit s.present p
    blocked := withoutBit s.blocked p
    labels := s.labels.set! p (if label = 0 then s.labelAt p else 1) }

def revokeCandidate (s : AclState) (p c : Nat) : QuotDoc :=
  { peerCaps := s.peerCaps.set! p (withoutBit (s.capsAt p) c)
    present := s.present
    blocked := s.blocked
    labels := s.labels }

def dropCandidate (s : AclState) (p : Nat) : QuotDoc :=
  { peerCaps := s.peerCaps.set! p 0
    present := withoutBit s.present p
    blocked := withBit s.blocked p
    labels := s.labels.set! p 0 }

def commit (s : AclState) (candidate : QuotDoc) (outcome : AclOutcome) : AclState :=
  match outcome with
  | .success => (s.loadDoc candidate).refreshConns
  | .failBefore => s
  | .failAfter => { s with disk := some candidate }

/-- Executable quotient transition. `none` is a rejected event. -/
def step (b : AclBounds) (s : AclState) : AclEvent → Option AclState
  | .grant p mask label outcome =>
    if p ≠ 0 ∧ p < b.peers ∧ mask < 2 ^ b.caps ∧ label < 2 ∧
        (hasBit s.present p = true ∨ popcount s.present b.peers < b.peers - 1) then
      some (s.commit (s.grantCandidate p mask label) outcome)
    else none
  | .revoke p c outcome =>
    if p ≠ 0 ∧ p < b.peers ∧ c < b.caps then
      let next := s.commit (s.revokeCandidate p c) outcome
      match outcome with
      | .success => some ((next.markDirty (bit p)).refreshConns)
      | _ => some next
    else none
  | .drop p outcome =>
    if p ≠ 0 ∧ p < b.peers ∧
        (hasBit s.blocked p = true || popcount s.blocked b.peers < b.blocked) then
      let next := s.commit (s.dropCandidate p) outcome
      match outcome with
      | .success => some ((next.markDirty (bit p)).refreshConns)
      | _ => some next
    else none
  | .connect slot p gate =>
    if slot < b.conns ∧ s.conns.getD slot none = none ∧ s.admittedB p = true ∧
        gate ≤ b.caps then
      let conn : AclConnAbs :=
        { peer := p, gate := gate, baseline := s.capsAt p, dirty := false, isOpen := true }
      if s.gateAllows conn then some (s.setConn slot (some conn)) else none
    else none
  | .disconnect slot =>
    if slot < b.conns then
      match s.conns.getD slot none with
      | none => none
      | some conn => some (s.setConn slot (some { conn with isOpen := false }))
    else none
  | .aclChange => some s.refreshConns
  | .admissionRefresh => some s.refreshConns
  | .restart => some s.restart
  | .loadMissing =>
    some (({ s with
      disk := none
      peerCaps := Array.replicate s.peerCaps.size 0
      present := 0
      blocked := 0
      labels := Array.replicate s.labels.size 0 }).closeAll)
  | .loadCorrupt => none

end AclState

/-- Invariants checked on every reached state. -/
def checkWF (b : AclBounds) (s : AclState) : Bool :=
  s.inBounds b &&
    s.conns.all (fun entry =>
      match entry with
      | none => true
      | some conn => !conn.isOpen || s.keepConn conn)

/-- Peer subsets of `{1, …, peers-1}` with cardinality at most `limit`. -/
def subsets (b : AclBounds) (limit : Nat) : List Nat :=
  (List.range (2 ^ b.peers)).filter (fun mask =>
    !hasBit mask 0 && popcount mask b.peers ≤ limit)

def maskArrays (b : AclBounds) : List (Array Nat) :=
  let start := [Array.replicate b.peers 0]
  (List.range (b.peers - 1)).foldl (fun acc i =>
    acc.flatMap (fun arr =>
      (List.range (2 ^ b.caps)).map (fun mask => arr.set! (i + 1) mask))) start

def labelArrays (b : AclBounds) : List (Array Nat) :=
  let start := [Array.replicate b.peers 0]
  (List.range (b.peers - 1)).foldl (fun acc i =>
    acc.flatMap (fun arr => [0, 1].map (fun label => arr.set! (i + 1) label))) start

def docDomain (b : AclBounds) : List QuotDoc :=
  (maskArrays b).flatMap (fun caps =>
    (labelArrays b).flatMap (fun labels =>
      (subsets b b.blocked).flatMap (fun blocked =>
        (subsets b b.blocked).filterMap (fun present =>
          if present &&& blocked = 0 then
            let document : QuotDoc :=
              { peerCaps := caps, present := present, blocked := blocked, labels := labels }
            if docWF b document then some document else none
          else none))))

def initialStates (b : AclBounds) : List AclState :=
  let seeds := subsets b b.seeds
  let missing := seeds.map (fun mask => (AclState.empty b).setSeeds mask)
  let loaded := (docDomain b).flatMap (fun document =>
    seeds.map (fun mask => AclState.ofDoc b mask document))
  missing ++ loaded

/-- Event alphabet for a declared bound. Invalid parameters are still included;
    the transition rejects them, which records the denial boundary. -/
def eventsFor (b : AclBounds) : List AclEvent :=
  let peers := (List.range b.peers).filter (· ≠ 0)
  let caps := List.range b.caps
  let outcomes := [AclOutcome.success, .failBefore, .failAfter]
  let grants := peers.flatMap (fun p =>
    (List.range (2 ^ b.caps)).flatMap (fun mask =>
      (List.range 3).flatMap (fun label =>
        outcomes.map (fun outcome => AclEvent.grant p mask label outcome))))
  let invalidGrants :=
    peers.flatMap (fun p =>
      [AclEvent.grant p (2 ^ b.caps) 0 .success,
       AclEvent.grant p 0 2 .success,
       AclEvent.grant 0 0 0 .success])
  let revokes := peers.flatMap (fun p =>
    caps.flatMap (fun c => outcomes.map (fun outcome => AclEvent.revoke p c outcome)))
  let drops := peers.flatMap (fun p => outcomes.map (fun outcome => AclEvent.drop p outcome))
  let invalidDrops := [AclEvent.drop 0 .success]
  let connects := (List.range b.conns).flatMap (fun slot =>
    peers.flatMap (fun p => (List.range (b.caps + 2)).map (fun gate =>
      AclEvent.connect slot p gate)))
  let disconnects := (List.range b.conns).map AclEvent.disconnect
  grants ++ invalidGrants ++ revokes ++ drops ++ invalidDrops ++ connects ++ disconnects ++
    [AclEvent.aclChange, AclEvent.admissionRefresh, AclEvent.restart,
     AclEvent.loadMissing, AclEvent.loadCorrupt]

end Switchboard.Peering
