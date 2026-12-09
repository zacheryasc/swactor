import Invariants

set_option warningAsError true

namespace ActorCore

def emptyState : State :=
  { endpoints := fun _ => none
    tracked := fun _ => none
    nextAddr := 0
    nextOcc := 0 }

def applyEvents (s : State) : List Event → Option State
  | [] => some s
  | event :: rest =>
    match step? s event with
    | none => none
    | some next => applyEvents next rest

def Event.name : Event → String
  | .spawn .. => "spawn"
  | .newInbox .. => "newInbox"
  | .admit .. => "admit"
  | .drop .. => "drop"
  | .deliver .. => "deliver"
  | .start .. => "start"
  | .begin .. => "begin"
  | .endOk .. => "endOk"
  | .endPanic .. => "endPanic"
  | .mismatch .. => "mismatch"
  | .recv .. => "recv"
  | .closeInbox .. => "closeInbox"
  | .stop .. => "stop"
  | .cleanup .. => "cleanup"
  | .suspend .. => "suspend"
  | .resume .. => "resume"

def runTracked (s : State) : List Event → Option (State × List Event)
  | [] => some (s, [])
  | event :: rest =>
    match step? s event with
    | none => none
    | some next =>
      match runTracked next rest with
      | none => none
      | some (final, events) => some (final, event :: events)

def addrs : List Addr := [0, 1, 2]
def occurrences : List OccId := [0, 1, 2, 3]

def pendingOk (s : State) (a : Addr) (e : Endpoint) : Bool :=
  (Endpoint.pending e).Nodup &&
    (Endpoint.pending e).all (fun id =>
      match s.tracked id with
      | some t => t.target = a && t.status = .delivered
      | none => false)

def inFlightOk (s : State) (a : Addr) (e : Endpoint) : Bool :=
  match Endpoint.inFlight e with
  | none => true
  | some id =>
    match s.tracked id with
    | some t => t.target = a && t.status = .selecting && t.typeOk
    | none => false

def inFlightNotPending (e : Endpoint) : Bool :=
  match Endpoint.inFlight e with
  | none => true
  | some id => !(id ∈ Endpoint.pending e)

def endpointOk (s : State) (a : Addr) : Bool :=
  match s.endpoints a with
  | none => true
  | some e => pendingOk s a e && inFlightOk s a e && inFlightNotPending e

def terminalOk (s : State) (id : OccId) : Bool :=
  match s.tracked id with
  | none => true
  | some t =>
    if t.status.terminal then
      addrs.all (fun a =>
        match s.endpoints a with
        | none => true
        | some e => !(id ∈ Endpoint.pending e) && Endpoint.inFlight e != some id)
    else true

def addrLtNext (s : State) : Bool :=
  addrs.all (fun a => match s.endpoints a with
    | none => true
    | some _ => a < s.nextAddr)

def occLtNext (s : State) : Bool :=
  occurrences.all (fun id => match s.tracked id with
    | none => true
    | some _ => id < s.nextOcc)

def checkWF (s : State) : Bool :=
  s.endpoints s.nextAddr == none &&
  s.tracked s.nextOcc == none &&
  addrLtNext s &&
  occLtNext s &&
  addrs.all (endpointOk s) &&
  occurrences.all (terminalOk s)

def alphabet : List Event :=
  [ .newInbox 0 0
  , .newInbox 0 1
  , .spawn 0 0
  , .spawn 0 1
  , .start 0
  , .admit 0 0 (Msg.mk 0 0)
  , .admit 0 0 (Msg.mk 1 0)
  , .admit 1 0 (Msg.mk 0 0)
  , .drop 0
  , .deliver 0
  , .deliver 1
  , .begin 0 0
  , .begin 0 1
  , .endOk 0 0 0 []
  , .endPanic 0 0
  , .mismatch 0
  , .recv 0 0
  , .closeInbox 0
  , .stop 0
  , .cleanup 0
  , .suspend 0
  , .resume 0
  ]

def sequencesUpTo (alphabet : List Event) : Nat → List (List Event)
  | 0 => [[]]
  | n + 1 =>
    let shorter := sequencesUpTo alphabet n
    shorter ++ shorter.flatMap (fun pre => alphabet.map (fun event => pre ++ [event]))

def initialStates : List State :=
  [ emptyState
  , (applyEvents emptyState [.newInbox 0 0]).getD emptyState
  , (applyEvents emptyState [.spawn 0 0, .start 0]).getD emptyState
  , (applyEvents emptyState [.spawn 0 0, .start 0, .newInbox 1 0]).getD emptyState
  ]

/-- Walk every state reachable within `depth` steps from the declared initial
    states, calling `f` once per reachable state occurrence.  This replaces the
    materialized sequence list for differential checking. -/
partial def walkStates (depth : Nat) (f : State → IO Unit) : IO Unit := do
  let rec go (state : State) (n : Nat) : IO Unit := do
    f state
    if n > 0 then
      for event in alphabet do
        match step? state event with
        | none => pure ()
        | some next => go next (n - 1)
  for start in initialStates do
    go start depth

def checkAll (depth : Nat) : IO Unit := do
  let sequences := sequencesUpTo alphabet depth
  let mut checked := 0
  let mut reached := 0
  let mut failures := 0
  let mut mask : Nat := 0
  for start in initialStates do
    if !checkWF start then
      IO.println "initial state violates the finite invariant"
      failures := failures + 1
    for sequence in sequences do
      checked := checked + 1
      match runTracked start sequence with
      | none => pure ()
      | some (state, events) =>
        reached := reached + 1
        for event in events do
          let index := alphabet.idxOf event
          if index < alphabet.length then
            mask := mask ||| (1 <<< index)
        if !checkWF state then
          failures := failures + 1
          if failures ≤ 10 then
            IO.println s!"invariant failure after {repr sequence}"
  let covered := (List.range alphabet.length).filter (fun i => (mask >>> i) &&& 1 = 1)
  let missing := (List.range alphabet.length).filter (fun i => (mask >>> i) &&& 1 = 0)
  IO.println s!"bounded check: depth={depth}, sequences={checked}, reached={reached}, failures={failures}"
  IO.println s!"action coverage: {covered.length}/{alphabet.length} (mask={mask})"
  if !missing.isEmpty then
    IO.println s!"uncovered action indices: {missing}"
  if failures != 0 then
    IO.Process.exit 1

def main : IO Unit := do
  let depth ← match ← IO.getEnv "ACTOR_CORE_DEPTH" with
    | some value => pure (value.toNat?.getD 4)
    | none => pure 4
  checkAll depth

end ActorCore

def checkMain : IO Unit := ActorCore.main
