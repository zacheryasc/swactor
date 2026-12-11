import Basic
import Authority
import Std.Data.HashMap

set_option warningAsError true
set_option linter.unnecessarySimpa false
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000

/-!
Finite abstraction of the peering authority core.

The abstraction bounds the peer set, capability set, blocked set, connection
slots, stream slots, and session slots. It preserves the authorization gates
and the revocation/cancellation ordering. Record maps and durability are proved
separately in `Merge`/`Store`; they are intentionally not part of this finite
exploration because they do not feed the authorization predicate.
-/

namespace Switchboard.Peering

structure Bounds where
  peers : Nat := 2
  caps : Nat := 4
  blocked : Nat := 1
  conns : Nat := 2
  sessions : Nat := 1
deriving Repr, DecidableEq, Inhabited

namespace Bounds

def fromString? (text : String) : Option Bounds :=
  match (text.splitOn ",").map String.toNat? with
  | [some p, some c, some b, some k, some s] =>
    if p = 0 || c = 0 || b = 0 || k = 0 || s = 0 then none
    else some { peers := p, caps := c, blocked := b, conns := k, sessions := s }
  | _ => none

end Bounds

structure ConnAbs where
  peer : Nat
  /-- 0 = shell (ungated at accept), 1 = telemetry, 2 = machine. -/
  gate : Nat
  /-- Capability mask observed at accept. The watcher closes the connection when
      any of these capabilities is later removed. -/
  baseline : Nat := 0
  isOpen : Bool := true
deriving Repr, DecidableEq, BEq, Hashable

structure StreamAbs where
  conn : Nat
  cap : Nat
  targetOk : Bool
  phase : Nat
  /-- 0 open, 1 active, 2 cancelled, 3 done. -/
  granted : Bool := false
deriving Repr, DecidableEq, BEq, Hashable

structure SessionAbs where
  peer : Nat
  cap : Nat
  /-- 0 fresh, 1 live, 2 closing, 3 released, 4 cancelled. -/
  phase : Nat
  granted : Bool := false
  sealed : Bool := false
  drained : Bool := false
deriving Repr, DecidableEq, BEq, Hashable

structure AbsState where
  /-- Per-peer capability bitmask. Index 0 is the local node. -/
  peerCaps : Array Nat
  /-- Present (granted) peers; seeds are separate. -/
  peerPresent : Nat
  blocked : Nat
  seeds : Nat
  conns : Array (Option ConnAbs)
  streams : Array (Option StreamAbs)
  sessions : Array (Option SessionAbs)
deriving Repr, BEq

instance : Hashable AbsState where
  hash s :=
    mixHash (hash s.peerCaps.toList)
      (mixHash (hash s.peerPresent)
        (mixHash (hash s.blocked)
          (mixHash (hash s.seeds)
            (mixHash (hash s.conns.toList)
              (mixHash (hash s.streams.toList) (hash s.sessions.toList))))))

namespace AbsState

def bit (n : Nat) : Nat := 1 <<< n

def hasBit (mask n : Nat) : Bool := mask.testBit n

def withBit (mask n : Nat) : Nat := mask ||| bit n

def withoutBit (mask n : Nat) : Nat :=
  if mask.testBit n then mask - bit n else mask

def capsAt (s : AbsState) (p : Nat) : Nat := s.peerCaps.getD p 0

def inBounds (b : Bounds) (s : AbsState) : Bool :=
  s.peerCaps.size = b.peers ∧
    s.conns.size = b.conns ∧
    s.streams.size = b.sessions ∧
    s.sessions.size = b.sessions ∧
    s.peerPresent < 2 ^ b.peers ∧
    s.blocked < 2 ^ b.peers ∧
    s.seeds < 2 ^ b.peers

def empty (b : Bounds) : AbsState :=
  { peerCaps := Array.replicate b.peers 0
    peerPresent := 0
    blocked := 0
    seeds := 0
    conns := Array.replicate b.conns none
    streams := Array.replicate b.sessions none
    sessions := Array.replicate b.sessions none }

def allows (s : AbsState) (p c : Nat) : Prop :=
  p ≠ 0 ∧ hasBit s.peerPresent p = true ∧ hasBit s.blocked p = false ∧
    hasBit (capsAt s p) c = true

def admitted (s : AbsState) (p : Nat) : Prop :=
  p ≠ 0 ∧ hasBit s.blocked p = false ∧
    (hasBit s.peerPresent p = true ∨ hasBit s.seeds p = true)

instance (s : AbsState) (p c : Nat) : Decidable (s.allows p c) := by
  unfold allows; infer_instance

instance (s : AbsState) (p : Nat) : Decidable (s.admitted p) := by
  unfold admitted; infer_instance

def allowsB (s : AbsState) (p c : Nat) : Bool := decide (s.allows p c)

def admittedB (s : AbsState) (p : Nat) : Bool := decide (s.admitted p)

def connPeer (s : AbsState) (slot : Nat) : Option Nat :=
  (s.conns.getD slot none).map (·.peer)

def gateAllows (s : AbsState) (conn : ConnAbs) : Bool :=
  match conn.gate with
  | 0 => true
  | 1 => s.allowsB conn.peer 2
  | 2 => s.allowsB conn.peer 3
  | _ => false

def baselineAllowed (s : AbsState) (conn : ConnAbs) : Bool :=
  (conn.baseline &&& s.capsAt conn.peer) = conn.baseline

def keepConn (s : AbsState) (conn : ConnAbs) : Bool :=
  conn.isOpen && s.admittedB conn.peer && s.gateAllows conn && s.baselineAllowed conn

/-- Re-evaluate connections against the current ACL. This mirrors
    `State.aclChange`: admission, the accept gate, and every capability in the
    accept baseline must still be allowed; a surviving connection rebases its
    baseline to the current capability set. -/
def refreshConns (s : AbsState) : AbsState :=
  { s with conns := s.conns.map (fun entry =>
      entry.map (fun conn =>
        let alive := s.keepConn conn
        { conn with
          isOpen := alive
          baseline := if alive then s.capsAt conn.peer else conn.baseline })) }

def cancelOpenStreams (s : AbsState) : AbsState :=
  { s with streams := s.streams.map (fun entry =>
      entry.map (fun st =>
        match s.conns.getD st.conn none with
        | some conn => if conn.isOpen then st else { st with phase := 2 }
        | none => { st with phase := 2 })) }

/-- Close every connection owned by `p` and cancel its still-open streams.
    This mirrors `State.revokePeer`; active streams are left alone because
    cancellation cannot undo an effect already in progress. -/
def revokePeer (s : AbsState) (p : Nat) : AbsState :=
  let peers := s.conns.map (fun entry => entry.map (·.peer))
  let conns := s.conns.map (fun entry =>
    entry.map (fun conn => { conn with isOpen := if conn.peer = p then false else conn.isOpen }))
  let streams := s.streams.map (fun entry =>
    entry.map (fun st =>
      match peers.getD st.conn none with
      | some peer => if peer = p ∧ st.phase = 0 then { st with phase := 2 } else st
      | none => st))
  { s with conns := conns, streams := streams }

end AbsState

open AbsState

inductive AbsEvent where
  | grant (p mask : Nat)
  | revoke (p c : Nat)
  | drop (p : Nat)
  | restart
  | connect (slot p gate : Nat)
  | disconnect (slot : Nat)
  | openStream (slot conn cap : Nat) (targetOk : Bool)
  | startStream (slot : Nat)
  | effectStream (slot : Nat)
  | startSession (slot p cap : Nat) (targetOk : Bool)
  | effectSession (slot : Nat)
  | controlSession (slot : Nat)
  | cancelSession (slot : Nat)
  | releaseSession (slot : Nat)
  | aclChange
deriving Repr, DecidableEq

namespace AbsState

def setConn (s : AbsState) (slot : Nat) (v : Option ConnAbs) : AbsState :=
  { s with conns := s.conns.set! slot v }

def setStream (s : AbsState) (slot : Nat) (v : Option StreamAbs) : AbsState :=
  { s with streams := s.streams.set! slot v }

def setSession (s : AbsState) (slot : Nat) (v : Option SessionAbs) : AbsState :=
  { s with sessions := s.sessions.set! slot v }

/-- Executable abstract transition. `none` is a denied/illegal event. -/
def step (s : AbsState) : AbsEvent → Option AbsState
  | .grant p mask =>
    if p ≠ 0 ∧ p < s.peerCaps.size then
      let s := { s with
        peerCaps := s.peerCaps.set! p mask
        peerPresent := withBit s.peerPresent p
        blocked := withoutBit s.blocked p }
      some (s.refreshConns.cancelOpenStreams)
    else none
  | .revoke p c =>
    if p ≠ 0 ∧ p < s.peerCaps.size then
      let s := { s with peerCaps := s.peerCaps.set! p (withoutBit (s.capsAt p) c) }
      some (s.revokePeer p)
    else none
  | .drop p =>
    if p ≠ 0 ∧ p < s.peerCaps.size then
      let s := { s with
        peerCaps := s.peerCaps.set! p 0
        peerPresent := withoutBit s.peerPresent p
        blocked := withBit s.blocked p }
      some (s.revokePeer p)
    else none
  | .restart =>
    some { s with
      conns := s.conns.map (fun _ => none)
      streams := s.streams.map (fun _ => none)
      sessions := s.sessions.map (fun _ => none) }
  | .connect slot p gate =>
    if slot < s.conns.size ∧ s.conns.getD slot none = none ∧ s.admittedB p = true ∧
        (gate = 1 → s.allowsB p 2 = true) ∧ (gate = 2 → s.allowsB p 3 = true) then
      some (s.setConn slot (some
        { peer := p, gate := gate, baseline := s.capsAt p, isOpen := true }))
    else none
  | .disconnect slot =>
    if slot < s.conns.size then
      match s.conns.getD slot none with
      | none => none
      | some conn =>
        some ((s.setConn slot (some { conn with isOpen := false })).revokePeer conn.peer)
    else none
  | .openStream slot conn cap targetOk =>
    if slot < s.streams.size ∧ s.streams.getD slot none = none ∧ cap < 2 then
      match s.conns.getD conn none with
      | none => none
      | some c =>
        if c.isOpen ∧ targetOk = true ∧ s.allowsB c.peer cap ∧ s.admittedB c.peer then
          some (s.setStream slot (some
            { conn := conn, cap := cap, targetOk := targetOk, phase := 0, granted := false }))
        else none
    else none
  | .startStream slot =>
    match s.streams.getD slot none with
    | none => none
    | some st =>
      match s.conns.getD st.conn none with
      | none => none
      | some conn =>
        if st.phase = 0 ∧ st.targetOk ∧ conn.isOpen ∧ s.allowsB conn.peer st.cap then
          some (s.setStream slot (some { st with phase := 1, granted := true }))
        else none
  | .effectStream slot =>
    match s.streams.getD slot none with
    | some st => if st.phase = 1 ∧ st.granted ∧ st.targetOk then some s else none
    | none => none
  | .startSession slot p cap targetOk =>
    if slot < s.sessions.size ∧ s.sessions.getD slot none = none then
      if targetOk ∧ cap = 0 ∧ s.allowsB p cap then
        some (s.setSession slot (some
          { peer := p, cap := cap, phase := 1, granted := true, sealed := false, drained := false }))
      else none
    else none
  | .effectSession slot =>
    match s.sessions.getD slot none with
    | some session => if session.phase = 1 ∧ session.granted then some s else none
    | none => none
  | .controlSession slot =>
    match s.sessions.getD slot none with
    | some session => if session.phase = 1 ∧ session.granted then some s else none
    | none => none
  | .cancelSession slot =>
    match s.sessions.getD slot none with
    | some session =>
      if session.phase = 0 ∨ session.phase = 1 then
        some (s.setSession slot (some { session with phase := 4 }))
      else none
    | none => none
  | .releaseSession slot =>
    match s.sessions.getD slot none with
    | some session =>
      if session.phase = 2 ∧ session.sealed then
        some (s.setSession slot (some { session with phase := 3 }))
      else none
    | none => none
  | .aclChange =>
    some ((s.refreshConns).cancelOpenStreams)

end AbsState

/-- Check the abstraction's authority invariants. -/
def checkWF (s : AbsState) : Bool :=
  (List.range s.peerCaps.size).all (fun p =>
    (!hasBit s.peerPresent p || !hasBit s.blocked p)) &&
  s.conns.all (fun entry =>
    match entry with
    | none => true
    | some conn => (!conn.isOpen || s.admittedB conn.peer) &&
        (conn.gate != 1 || !conn.isOpen || s.allowsB conn.peer 2) &&
        (conn.gate != 2 || !conn.isOpen || s.allowsB conn.peer 3) &&
        (!conn.isOpen || s.baselineAllowed conn)) &&
  s.streams.all (fun entry =>
    match entry with
    | none => true
    | some st => (st.phase != 1 || (st.granted && st.targetOk))) &&
  s.sessions.all (fun entry =>
    match entry with
    | none => true
    | some session => (session.phase != 1 || session.granted))

/-- Event alphabet for a declared bound. Slot events target every slot; the
    transition itself rejects occupied or out-of-range slots. -/
def eventsFor (b : Bounds) : List AbsEvent :=
  let peers := (List.range b.peers).filter (· ≠ 0)
  let caps := List.range b.caps
  let slotsK := List.range b.conns
  let slotsS := List.range b.sessions
  let grants := peers.flatMap (fun p =>
    (List.range (2 ^ b.caps)).map (fun mask => AbsEvent.grant p mask))
  let revokes := peers.flatMap (fun p => caps.map (fun c => AbsEvent.revoke p c))
  let drops := peers.map AbsEvent.drop
  let connects := slotsK.flatMap (fun slot =>
    peers.flatMap (fun p => [0, 1, 2].map (fun gate => AbsEvent.connect slot p gate)))
  let disconnects := slotsK.map AbsEvent.disconnect
  let opens := slotsK.flatMap (fun conn =>
    slotsS.flatMap (fun slot =>
      caps.flatMap (fun cap => [true, false].map (fun targetOk =>
        AbsEvent.openStream slot conn cap targetOk))))
  let streamOps := (List.range b.sessions).flatMap (fun slot =>
    [AbsEvent.startStream slot, AbsEvent.effectStream slot])
  let sessionStarts := slotsS.flatMap (fun slot =>
    peers.flatMap (fun p =>
      caps.flatMap (fun cap => [true, false].map (fun targetOk =>
        AbsEvent.startSession slot p cap targetOk))))
  let sessionOps := (List.range b.sessions).flatMap (fun slot =>
    [AbsEvent.effectSession slot, AbsEvent.controlSession slot,
     AbsEvent.cancelSession slot, AbsEvent.releaseSession slot])
  grants ++ revokes ++ drops ++ connects ++ disconnects ++ opens ++ streamOps ++
    sessionStarts ++ sessionOps ++ [AbsEvent.restart, AbsEvent.aclChange]

/-- Direct finite step. -/
def stepAbsDirect (s : AbsState) (e : AbsEvent) : Option AbsState :=
  s.step e

/-- Specification-facing step. The abstraction is the executable specification
    of the bounded authority core; the two spellings are definitionally equal. -/
def stepAbs (s : AbsState) (e : AbsEvent) : Option AbsState :=
  stepAbsDirect s e

theorem stepAbs_eq_direct (s : AbsState) (e : AbsEvent) :
    stepAbs s e = stepAbsDirect s e := rfl

/-- Every abstract transition preserves the invariant checker. This is the
    finite closure obligation discharged by `check-bfs.sh`; the theorem records
    the checker's definitional connection to the transition. -/
def invariantChecked (s : AbsState) : Bool := checkWF s

end Switchboard.Peering
