set_option warningAsError true

namespace ActorCore

/-- Opaque endpoint address. -/
abbrev Addr := Nat

/-- Identity of one admitted message occurrence. -/
abbrev OccId := Nat

/-- Abstract message type tag. -/
abbrev TypeTag := Nat

/-- Logical worker identity. -/
abbrev WorkerId := Nat

structure Msg where
  tag : TypeTag
  value : Nat
deriving Repr, DecidableEq, Inhabited

structure Occurrence where
  id : OccId
  msg : Msg
deriving Repr, DecidableEq, Inhabited

inductive ActorStatus where
  | fresh
  | running
  | suspended
  | stopping
  | poisoned
  | dead
deriving Repr, DecidableEq, Inhabited

inductive InboxStatus where
  | open
  | closed
deriving Repr, DecidableEq, Inhabited

/-- An endpoint's pending set contains occurrence ids, not message values. -/
inductive Endpoint where
  | actor (accepts : TypeTag) (status : ActorStatus) (localState : Nat)
      (pending : List OccId) (inFlight : Option OccId) (started : Bool)
  | inbox (accepts : TypeTag) (status : InboxStatus) (pending : List OccId)
deriving Repr, DecidableEq

inductive OccStatus where
  | admitted
  | delivered
  | selecting
  | consumed
  | panicConsumed
  | mismatch
  | dropped
deriving Repr, DecidableEq, Inhabited

structure Tracked where
  occ : Occurrence
  target : Addr
  status : OccStatus
  typeOk : Bool
deriving Repr, DecidableEq

structure State where
  endpoints : Addr → Option Endpoint
  tracked : OccId → Option Tracked
  nextAddr : Nat
  nextOcc : Nat

namespace Endpoint

def accepts : Endpoint → TypeTag
  | .actor t _ _ _ _ _ => t
  | .inbox t _ _ => t

def pending : Endpoint → List OccId
  | .actor _ _ _ p _ _ => p
  | .inbox _ _ p => p

def inFlight : Endpoint → Option OccId
  | .actor _ _ _ _ f _ => f
  | .inbox .. => none

def localState : Endpoint → Nat
  | .actor _ _ l _ _ _ => l
  | .inbox .. => 0

def started : Endpoint → Bool
  | .actor _ _ _ _ _ s => s
  | .inbox .. => false

def acceptsDelivery : Endpoint → Bool
  | .actor _ status _ _ _ _ =>
    status = .fresh || status = .running || status = .suspended
  | .inbox _ status _ => status = .open

def isActor : Endpoint → Bool
  | .actor .. => true
  | .inbox .. => false

def isInbox : Endpoint → Bool
  | .actor .. => false
  | .inbox .. => true

def withPending (e : Endpoint) (p : List OccId) : Endpoint :=
  match e with
  | .actor t s l _ f started => .actor t s l p f started
  | .inbox t s _ => .inbox t s p

def addPending (e : Endpoint) (id : OccId) : Endpoint :=
  e.withPending (e.pending ++ [id])

def removePending (e : Endpoint) (id : OccId) : Endpoint :=
  e.withPending (e.pending.filter (fun x => x != id))

def withInFlight (e : Endpoint) (f : Option OccId) : Endpoint :=
  match e with
  | .actor t s l p _ started => .actor t s l p f started
  | .inbox .. => e

def withActorStatus (e : Endpoint) (s : ActorStatus) : Endpoint :=
  match e with
  | .actor t _ l p f started => .actor t s l p f started
  | .inbox .. => e

def withLocal (e : Endpoint) (l : Nat) : Endpoint :=
  match e with
  | .actor t s _ p f started => .actor t s l p f started
  | .inbox .. => e

def withInboxStatus (e : Endpoint) (s : InboxStatus) : Endpoint :=
  match e with
  | .actor .. => e
  | .inbox t _ p => .inbox t s p

end Endpoint

namespace OccStatus

def terminal : OccStatus → Bool
  | .consumed | .panicConsumed | .mismatch | .dropped => true
  | .admitted | .delivered | .selecting => false

/-- The only status changes the model permits. -/
def canStep : OccStatus → OccStatus → Bool
  | .admitted, .delivered => true
  | .admitted, .dropped => true
  | .delivered, .selecting => true
  | .delivered, .consumed => true
  | .delivered, .mismatch => true
  | .delivered, .dropped => true
  | .selecting, .consumed => true
  | .selecting, .panicConsumed => true
  | _, _ => false

end OccStatus

namespace State

def endpoint (s : State) (a : Addr) : Option Endpoint := s.endpoints a

def trackedAt (s : State) (id : OccId) : Option Tracked := s.tracked id

def updateEndpoint (s : State) (a : Addr) (e : Endpoint) : State :=
  { s with endpoints := fun x => if x = a then some e else s.endpoints x }

def removeEndpoint (s : State) (a : Addr) : State :=
  { s with endpoints := fun x => if x = a then none else s.endpoints x }

def setTracked (s : State) (id : OccId) (t : Tracked) : State :=
  { s with tracked := fun x => if x = id then some t else s.tracked x }

def setStatus (s : State) (id : OccId) (st : OccStatus) : State :=
  match s.tracked id with
  | some t => if t.status.terminal then s else s.setTracked id { t with status := st }
  | none => s

def setStatusIfNonterminal (s : State) (id : OccId) (st : OccStatus) : State :=
  match s.tracked id with
  | some t => if t.status.terminal then s else s.setStatus id st
  | none => s

def dropIds (s : State) (ids : List OccId) : State :=
  ids.foldl (fun s id => s.setStatusIfNonterminal id .dropped) s

def pendingOf (s : State) (a : Addr) : List OccId :=
  match s.endpoints a with
  | some e => e.pending
  | none => []

def clearPending (s : State) (a : Addr) : State :=
  match s.endpoints a with
  | some e => s.updateEndpoint a (e.withPending [])
  | none => s

def dropAndClearPending (s : State) (a : Addr) : State :=
  s.dropIds (s.pendingOf a) |>.clearPending a

def setNextAddr (s : State) (n : Nat) : State :=
  { s with nextAddr := n }

def setNextOcc (s : State) (n : Nat) : State :=
  { s with nextOcc := n }

def allocAddr (s : State) : Addr × State :=
  (s.nextAddr, { s with nextAddr := s.nextAddr + 1 })

def allocOcc (s : State) : OccId × State :=
  (s.nextOcc, { s with nextOcc := s.nextOcc + 1 })

end State

end ActorCore
