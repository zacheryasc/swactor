import Spec
import Std.Data.HashMap

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

/-!
A finite abstraction of the actor-core transition system.

The concrete `State` uses total functions over `Nat`, so it is not finite.
`AbsState` keeps the same transition relation but only over the finite address
and occurrence domains selected by `Bounds`; `toState` is the concretization
and `ofState` the abstraction map used by the BFS checker.

`stepAbs` is the transition relation lifted to the abstract domain.  It is
defined by concretizing, taking one concrete step, and then re-abstracting only
when the result stays inside the declared bounds.  This definition makes the
simulation obligation explicit and keeps the executable model in lockstep with
`Spec.lean`.
-/

namespace ActorCore

structure Bounds where
  maxAddrs : Nat := 3
  maxOccs : Nat := 4
  maxTag : Nat := 2
  maxValue : Nat := 1
  maxLocal : Nat := 1
deriving Repr, DecidableEq, Inhabited

namespace Bounds

def fromString? (text : String) : Option Bounds :=
  match (text.splitOn ",").map String.toNat? with
  | [some a, some o, some t, some v, some l] =>
    if a = 0 || o = 0 || t = 0 || v = 0 || l = 0 then none
    else some { maxAddrs := a, maxOccs := o, maxTag := t, maxValue := v, maxLocal := l }
  | _ => none

end Bounds

structure AbsState where
  endpoints : Array (Option Endpoint)
  tracked : Array (Option Tracked)
  nextAddr : Nat
  nextOcc : Nat
deriving Repr, BEq

deriving instance Hashable for ActorStatus
deriving instance Hashable for InboxStatus
deriving instance Hashable for OccStatus
deriving instance Hashable for Msg
deriving instance Hashable for Occurrence
deriving instance Hashable for Tracked
deriving instance Hashable for Endpoint

instance : Hashable AbsState where
  hash s :=
    mixHash (hash s.endpoints.toList)
      (mixHash (hash s.tracked.toList)
        (mixHash (hash s.nextAddr) (hash s.nextOcc)))

namespace AbsState

def endpoint (s : AbsState) (a : Addr) : Option Endpoint :=
  s.endpoints.getD a none

def trackedAt (s : AbsState) (id : OccId) : Option Tracked :=
  s.tracked.getD id none

end AbsState

/-- Concretize an abstract state.  Slots outside the bound are absent. -/
def toState (b : Bounds) (s : AbsState) : State :=
  { endpoints := fun a => if a < b.maxAddrs then s.endpoint a else none
    tracked := fun id => if id < b.maxOccs then s.trackedAt id else none
    nextAddr := s.nextAddr
    nextOcc := s.nextOcc }

/-- Pending sets are multisets: neither delivery order nor selection order is
    observable in the contract.  Canonicalizing keeps one representative per
    set, which is a sound symmetry reduction for the finite exploration. -/
def insertId (id : OccId) : List OccId → List OccId
  | [] => [id]
  | x :: xs => if id ≤ x then id :: x :: xs else x :: insertId id xs

def sortIds (ids : List OccId) : List OccId :=
  ids.foldr insertId []

def canonEndpoint : Endpoint → Endpoint
  | .actor t st l p f started => .actor t st l (sortIds p) f started
  | .inbox t st p => .inbox t st (sortIds p)

def canon (s : AbsState) : AbsState :=
  { s with endpoints := s.endpoints.map (fun o => o.map canonEndpoint) }

def statusRank : OccStatus → Nat
  | .admitted => 0
  | .delivered => 1
  | .selecting => 2
  | .consumed => 3
  | .panicConsumed => 4
  | .mismatch => 5
  | .dropped => 6

def pendingFlag (s : AbsState) (id : OccId) : Bool :=
  (List.range s.endpoints.size).any (fun a =>
    match s.endpoint a with
    | some e => id ∈ e.pending
    | none => false)

def inFlightFlag (s : AbsState) (id : OccId) : Bool :=
  (List.range s.endpoints.size).any (fun a =>
    match s.endpoint a with
    | some e => e.inFlight = some id
    | none => false)

def boolLt (a b : Bool) : Bool := !a && b

structure OccKey where
  target : Nat
  status : Nat
  typeOk : Nat
  tag : Nat
  value : Nat
  pending : Nat
  inFlight : Nat
deriving Repr, BEq

def occKeyLe (a b : OccKey) : Bool :=
  if a.target ≠ b.target then a.target < b.target
  else if a.status ≠ b.status then a.status < b.status
  else if a.typeOk ≠ b.typeOk then a.typeOk < b.typeOk
  else if a.tag ≠ b.tag then a.tag < b.tag
  else if a.value ≠ b.value then a.value < b.value
  else if a.pending ≠ b.pending then a.pending < b.pending
  else a.inFlight ≤ b.inFlight

def occKey (s : AbsState) (t : Tracked) : OccKey :=
  { target := t.target
    status := statusRank t.status
    typeOk := if t.typeOk then 1 else 0
    tag := t.occ.msg.tag
    value := t.occ.msg.value
    pending := if pendingFlag s t.occ.id then 1 else 0
    inFlight := if inFlightFlag s t.occ.id then 1 else 0 }

def remapEndpoint (remap : OccId → OccId) : Endpoint → Endpoint
  | .actor t st l p f started =>
    .actor t st l (p.map remap) (f.map remap) started
  | .inbox t st p => .inbox t st (p.map remap)

def occEntries (s : AbsState) : List Tracked :=
  (List.range s.nextOcc).filterMap (fun id =>
    match s.trackedAt id with
    | none => none
    | some t => some t)

def occSorted (s : AbsState) : List Tracked :=
  let keyed := (occEntries s).map (fun t => (occKey s t, t))
  (List.mergeSort keyed (fun a b => occKeyLe a.1 b.1)).map Prod.snd

/-- The occurrence-id renaming induced by canonicalization.  Ids absent from
    the nonterminal tracked set are left unchanged. -/
def occRemap (s : AbsState) (id : OccId) : OccId :=
  let mapping := (occSorted s).zipIdx.map (fun entry => (entry.1.occ.id, entry.2))
  match mapping.find? (fun pair => pair.1 = id) with
  | some pair => pair.2
  | none => id

/-- Canonicalize occurrence identities.  Allocated but terminal ids are
    interchangeable holes; nonterminal occurrences are sorted by observable
    content and assigned the smallest ids. -/
def canonOcc (s : AbsState) : AbsState :=
  let sorted := occSorted s
  let remap := occRemap s
  { endpoints := s.endpoints.map (fun o => o.map (remapEndpoint remap))
    tracked := Array.ofFn (fun i : Fin s.tracked.size =>
      match sorted[i.val]? with
      | some t => some { t with occ := { t.occ with id := i.val } }
      | none => none)
    nextAddr := s.nextAddr
    nextOcc := s.nextOcc }

/-- Canonical form: sorted pending sets, no terminal tracked entries, and
    canonical occurrence identities. -/
def normalize (s : AbsState) : AbsState :=
  let s := { s with tracked := s.tracked.map (fun o =>
    match o with
    | none => none
    | some t => if t.status.terminal then none else some t) }
  canon (canonOcc s)

/-- Abstract a concrete state by projecting onto the first `A`/`O` slots,
    canonicalizing pending sets, and forgetting terminal occurrences.  Terminal
    statuses are inert: no transition changes them and no transition that
    mentions such an id is enabled, so forgetting them preserves every future
    behavior while removing a large source of state duplication. -/
def ofState (b : Bounds) (s : State) : AbsState :=
  normalize
    { endpoints := Array.ofFn (fun i : Fin b.maxAddrs => s.endpoints i.val)
      tracked := Array.ofFn (fun i : Fin b.maxOccs => s.tracked i.val)
      nextAddr := s.nextAddr
      nextOcc := s.nextOcc }

def endpointBounded (b : Bounds) (e : Endpoint) : Bool :=
  e.accepts < b.maxTag &&
  (match e with
   | .actor _ _ l pending inFlight _ =>
     l < b.maxLocal &&
     pending.all (fun id => id < b.maxOccs) &&
     (match inFlight with
      | none => true
      | some id => id < b.maxOccs)
   | .inbox _ _ pending => pending.all (fun id => id < b.maxOccs))

def trackedBounded (b : Bounds) (t : Tracked) : Bool :=
  t.target < b.maxAddrs &&
  t.occ.msg.tag < b.maxTag &&
  t.occ.msg.value < b.maxValue

/-- Executable representability: array sizes, cursors, endpoint fields, and
    message classes all lie inside the declared bounds. -/
def repB (b : Bounds) (s : AbsState) : Bool :=
  s.endpoints.size = b.maxAddrs &&
  s.tracked.size = b.maxOccs &&
  s.nextAddr ≤ b.maxAddrs &&
  s.nextOcc ≤ b.maxOccs &&
  s.endpoints.all (fun entry =>
    match entry with
    | none => true
    | some e => endpointBounded b e) &&
  s.tracked.all (fun entry =>
    match entry with
    | none => true
    | some t => trackedBounded b t)

namespace AbsState

def setEndpoint (s : AbsState) (a : Addr) (e : Endpoint) : AbsState :=
  if a < s.endpoints.size then
    { s with endpoints := s.endpoints.set! a (some e) }
  else s

def removeEndpoint (s : AbsState) (a : Addr) : AbsState :=
  if a < s.endpoints.size then
    { s with endpoints := s.endpoints.set! a none }
  else s

def setTracked (s : AbsState) (id : OccId) (t : Tracked) : AbsState :=
  if id < s.tracked.size then
    { s with tracked := s.tracked.set! id (some t) }
  else s

def setStatus (s : AbsState) (id : OccId) (st : OccStatus) : AbsState :=
  match s.trackedAt id with
  | some t => if t.status.terminal then s else s.setTracked id { t with status := st }
  | none => s

def setStatusIfNonterminal (s : AbsState) (id : OccId) (st : OccStatus) : AbsState :=
  match s.trackedAt id with
  | some t => if t.status.terminal then s else s.setStatus id st
  | none => s

def dropIds (s : AbsState) (ids : List OccId) : AbsState :=
  ids.foldl (fun s id => s.setStatusIfNonterminal id .dropped) s

def pendingOf (s : AbsState) (a : Addr) : List OccId :=
  match s.endpoint a with
  | some e => e.pending
  | none => []

def updateEndpoint (s : AbsState) (a : Addr) (f : Endpoint → Endpoint) : AbsState :=
  match s.endpoint a with
  | some e => s.setEndpoint a (f e)
  | none => s

def clearPending (s : AbsState) (a : Addr) : AbsState :=
  s.updateEndpoint a (fun e => e.withPending [])

def dropAndClearPending (s : AbsState) (a : Addr) : AbsState :=
  s.dropIds (s.pendingOf a) |>.clearPending a

def discardableTargeting (s : AbsState) (addr : Addr) : List OccId :=
  (List.range s.tracked.size).filter (fun id =>
    match s.trackedAt id with
    | some t => t.target = addr && (t.status = .admitted || t.status = .delivered)
    | none => false)

def retireTargeting (s : AbsState) (addr : Addr) : AbsState :=
  let s1 := s.clearPending addr
  s1.dropIds (s1.discardableTargeting addr)

end AbsState

/-- Direct executable transition on the abstract arrays.  This mirrors
    `Spec.step?` field by field; `stepAbs` below is the specification-facing
    version used by the refinement theorem. -/
def stepAbsDirectRaw (b : Bounds) (s : AbsState) : Event → Option AbsState
  | .spawn addr accepts =>
    if addr = s.nextAddr && s.nextAddr < b.maxAddrs && s.endpoint addr = none then
      let next := s.setEndpoint addr (.actor accepts .fresh 0 [] none false)
      let next := { next with nextAddr := s.nextAddr + 1 }
      if repB b next then some next else none
    else none
  | .newInbox addr accepts =>
    if addr = s.nextAddr && s.nextAddr < b.maxAddrs && s.endpoint addr = none then
      let next := s.setEndpoint addr (.inbox accepts .open [])
      let next := { next with nextAddr := s.nextAddr + 1 }
      if repB b next then some next else none
    else none
  | .admit id target msg =>
    if id = s.nextOcc && id < b.maxOccs && target < b.maxAddrs then
      match s.endpoint target with
      | none => none
      | some e =>
        match s.trackedAt id with
        | some _ => none
        | none =>
          let t : Tracked :=
            { occ := { id := id, msg := msg }
              target := target
              status := .admitted
              typeOk := msg.tag == e.accepts }
          let next := { s.setTracked id t with nextOcc := s.nextOcc + 1 }
          if repB b next then some next else none
    else none
  | .deliver id =>
    match s.trackedAt id with
    | none => none
    | some t =>
      if t.status = .admitted then
        match s.endpoint t.target with
        | none => none
        | some e =>
          if e.acceptsDelivery then
            let next := (s.setStatus id .delivered).updateEndpoint t.target (fun e => e.addPending id)
            if repB b next then some next else none
          else none
      else none
  | .drop id =>
    match s.trackedAt id with
    | none => none
    | some t =>
      if t.status = .admitted || t.status = .delivered then
        let s1 :=
          if t.status = .delivered then
            match s.endpoint t.target with
            | some e => s.updateEndpoint t.target (fun e => e.removePending id)
            | none => s
          else s
        let next := s1.setStatus id .dropped
        if repB b next then some next else none
      else none
  | .start addr =>
    match s.endpoint addr with
    | none => none
    | some (.actor accepts status localState pending inFlight started) =>
      if status = .fresh && started = false then
        let next := s.setEndpoint addr (.actor accepts .running localState pending inFlight true)
        if repB b next then some next else none
      else none
    | some (.inbox ..) => none
  | .begin addr id =>
    match s.endpoint addr with
    | none => none
    | some (.actor accepts status localState pending inFlight started) =>
      if status = .running && inFlight = none && started = true && id ∈ pending then
        match s.trackedAt id with
        | none => none
        | some t =>
          if t.target = addr && t.status = .delivered && t.typeOk then
            let next := (s.setStatus id .selecting).setEndpoint addr
              (.actor accepts status localState (pending.filter (fun x => x != id)) (some id) started)
            if repB b next then some next else none
          else none
      else none
    | some (.inbox ..) => none
  | .endOk addr id localState _effects =>
    match s.endpoint addr with
    | none => none
    | some (.actor accepts status _ pending (some inFlight) started) =>
      if inFlight = id then
        match s.trackedAt id with
        | none => none
        | some t =>
          if t.status = .selecting && t.typeOk then
            let next := (s.setStatus id .consumed).setEndpoint addr
              (.actor accepts status localState pending none started)
            if repB b next then some next else none
          else none
      else none
    | some (.actor ..) => none
    | some (.inbox ..) => none
  | .endPanic addr id =>
    match s.endpoint addr with
    | none => none
    | some (.actor accepts _status localState _pending (some inFlight) started) =>
      if inFlight = id then
        match s.trackedAt id with
        | none => none
        | some t =>
          if t.status = .selecting && t.typeOk then
            let s1 := s.retireTargeting addr
            let s2 := s1.setEndpoint addr
              (.actor accepts .poisoned localState [] none started)
            let next := s2.setStatus id .panicConsumed
            if repB b next then some next else none
          else none
      else none
    | some (.actor ..) => none
    | some (.inbox ..) => none
  | .mismatch id =>
    match s.trackedAt id with
    | none => none
    | some t =>
      if t.status = .delivered && !t.typeOk then
        let s1 :=
          match s.endpoint t.target with
          | some _ => s.updateEndpoint t.target (fun e => e.removePending id)
          | none => s
        let next := s1.setStatus id .mismatch
        if repB b next then some next else none
      else none
  | .recv inbox id =>
    match s.endpoint inbox with
    | none => none
    | some (.inbox accepts status pending) =>
      if status = .open && id ∈ pending then
        match s.trackedAt id with
        | none => none
        | some t =>
          if t.target = inbox && t.status = .delivered && t.typeOk then
            let next := (s.setStatus id .consumed).setEndpoint inbox
              (.inbox accepts status (pending.filter (fun x => x != id)))
            if repB b next then some next else none
          else none
      else none
    | some (.actor ..) => none
  | .closeInbox inbox =>
    match s.endpoint inbox with
    | none => none
    | some (.inbox _accepts status _pending) =>
      if status = .open then
        let next := (s.retireTargeting inbox).removeEndpoint inbox
        if repB b next then some next else none
      else none
    | some (.actor ..) => none
  | .stop addr =>
    match s.endpoint addr with
    | none => none
    | some (.actor accepts status localState _pending inFlight started) =>
      if (status = .running || status = .fresh || status = .suspended) && inFlight = none then
        let s1 := s.retireTargeting addr
        let next := s1.setEndpoint addr
          (.actor accepts .stopping localState [] none started)
        if repB b next then some next else none
      else none
    | some (.inbox ..) => none
  | .cleanup addr =>
    match s.endpoint addr with
    | none => none
    | some (.actor _accepts status _localState pending inFlight _started) =>
      if (status = .stopping || status = .poisoned) && inFlight = none && pending = [] then
        let next := (s.retireTargeting addr).removeEndpoint addr
        if repB b next then some next else none
      else none
    | some (.inbox ..) => none
  | .suspend addr =>
    match s.endpoint addr with
    | none => none
    | some (.actor accepts status localState pending inFlight started) =>
      if status = .running && inFlight = none then
        let next := s.setEndpoint addr
          (.actor accepts .suspended localState pending inFlight started)
        if repB b next then some next else none
      else none
    | some (.inbox ..) => none
  | .resume addr =>
    match s.endpoint addr with
    | none => none
    | some (.actor accepts status localState pending inFlight started) =>
      if status = .suspended then
        let next := s.setEndpoint addr
          (.actor accepts .running localState pending inFlight started)
        if repB b next then some next else none
      else none
    | some (.inbox ..) => none

/-- One abstract transition.  The step is only taken when the concrete result
    remains representable at the declared bounds. -/
def stepAbs (b : Bounds) (s : AbsState) (event : Event) : Option AbsState :=
  match step? (toState b s) event with
  | none => none
  | some next =>
    let abstracted := ofState b next
    if repB b abstracted then some abstracted else none

def stepAbsDirect (b : Bounds) (s : AbsState) (event : Event) : Option AbsState :=
  match stepAbsDirectRaw b s event with
  | none => none
  | some next => some (normalize next)

/-- Effects kept in the finite event alphabet.  The model records effects in
    `endOk`; applying them is a separate semantic layer. -/
def effectsFor (_b : Bounds) : List (List Effect) := [[]]

/-- State-local candidate events.  This is a conservative superset of the
    legal events at `s`: every event that `stepAbs` can take is generated.
    Filtering by the state keeps BFS branching proportional to the live
    endpoints and occurrences rather than to the full cartesian alphabet. -/
def candidateEvents (b : Bounds) (s : AbsState) : List Event :=
  let tags := List.range b.maxTag
  let values := List.range b.maxValue
  let locals := List.range b.maxLocal
  let tracked := (List.range s.tracked.size).filterMap (fun id =>
    match s.tracked.getD id none with
    | none => none
    | some t => some (id, t))
  let endpoints := (List.range s.endpoints.size).filterMap (fun a =>
    match s.endpoints.getD a none with
    | none => none
    | some e => some (a, e))
  let spawns :=
    if s.nextAddr < b.maxAddrs then
      tags.flatMap (fun tag => [.spawn s.nextAddr tag, .newInbox s.nextAddr tag])
    else []
  let admits :=
    if s.nextOcc < b.maxOccs then
      (List.range b.maxAddrs).flatMap (fun target =>
        tags.flatMap (fun tag =>
          values.map (fun value => .admit s.nextOcc target ⟨tag, value⟩)))
    else []
  let occurrenceEvents := tracked.flatMap (fun (id, t) =>
    [.drop id]
    ++ (if t.status = .admitted then [.deliver id] else [])
    ++ (if t.status = .delivered && !t.typeOk then [.mismatch id] else [])
    ++ (match s.endpoints.getD t.target none with
        | some (.actor _ status _ pending inFlight _) =>
          (if t.status = .delivered && id ∈ pending then [.begin t.target id] else [])
          ++ (if inFlight = some id then
                (locals.map (fun l => .endOk t.target id l []) ++ [.endPanic t.target id])
              else [])
        | some (.inbox _ status pending) =>
          (if t.status = .delivered && status = .open && id ∈ pending then
             [.recv t.target id]
           else [])
        | none => []))
  let lifecycleEvents := endpoints.flatMap (fun (a, e) =>
    match e with
    | .inbox _ .open _ => [.closeInbox a]
    | .inbox _ .closed _ => []
    | .actor _ status _ _ inFlight _ =>
      [.start a, .stop a, .cleanup a, .suspend a, .resume a]
      ++ (if inFlight = none then [] else []))
  spawns ++ admits ++ occurrenceEvents ++ lifecycleEvents

/-- The finite event alphabet induced by the bounds. -/
def eventsFor (b : Bounds) : List Event :=
  let addrs := List.range b.maxAddrs
  let occs := List.range b.maxOccs
  let tags := List.range b.maxTag
  let values := List.range b.maxValue
  let locals := List.range b.maxLocal
  addrs.flatMap (fun a =>
    tags.flatMap (fun tag => [.spawn a tag, .newInbox a tag]))
  ++ occs.flatMap (fun id =>
       addrs.flatMap (fun target =>
         tags.flatMap (fun tag =>
           values.map (fun value => .admit id target ⟨tag, value⟩))))
  ++ occs.flatMap (fun id => [.drop id, .deliver id, .mismatch id])
  ++ addrs.flatMap (fun a =>
       [.start a, .closeInbox a, .stop a, .cleanup a, .suspend a, .resume a])
  ++ addrs.flatMap (fun a =>
       occs.flatMap (fun id => [.begin a id, .endPanic a id]))
  ++ addrs.flatMap (fun a =>
       occs.flatMap (fun id =>
         locals.flatMap (fun l =>
           (effectsFor b).map (fun effects => .endOk a id l effects))))
  ++ addrs.flatMap (fun a => occs.map (fun id => .recv a id))

namespace AbsWF

def addrsOf (b : Bounds) : List Addr := List.range b.maxAddrs
def occsOf (b : Bounds) : List OccId := List.range b.maxOccs

def pendingOk (b : Bounds) (s : State) (a : Addr) (e : Endpoint) : Bool :=
  (Endpoint.pending e).Nodup &&
    (Endpoint.pending e).all (fun id =>
      id < b.maxOccs &&
      match s.tracked id with
      | some t => t.target = a && t.status = .delivered
      | none => false)

def inFlightOk (b : Bounds) (s : State) (a : Addr) (e : Endpoint) : Bool :=
  match Endpoint.inFlight e with
  | none => true
  | some id =>
    id < b.maxOccs &&
    match s.tracked id with
    | some t => t.target = a && t.status = .selecting && t.typeOk
    | none => false

def inFlightNotPending (e : Endpoint) : Bool :=
  match Endpoint.inFlight e with
  | none => true
  | some id => !(id ∈ Endpoint.pending e)

def endpointOk (b : Bounds) (s : State) (a : Addr) : Bool :=
  match s.endpoints a with
  | none => true
  | some e => pendingOk b s a e && inFlightOk b s a e && inFlightNotPending e

def terminalOk (b : Bounds) (s : State) (id : OccId) : Bool :=
  match s.tracked id with
  | none => true
  | some t =>
    if t.status.terminal then
      addrsOf b |>.all (fun a =>
        match s.endpoints a with
        | none => true
        | some e => !(id ∈ Endpoint.pending e) && Endpoint.inFlight e != some id)
    else true

def addrLtNext (b : Bounds) (s : State) : Bool :=
  addrsOf b |>.all (fun a => match s.endpoints a with
    | none => true
    | some _ => a < s.nextAddr)

def occLtNext (b : Bounds) (s : State) : Bool :=
  occsOf b |>.all (fun id => match s.tracked id with
    | none => true
    | some _ => id < s.nextOcc)

/-- Bounds-relative structural invariant.  This is `checkWF` generalized from
    the depth checker's fixed `[0,1,2]`/`[0..3]` domains. -/
def checkWF (b : Bounds) (s : State) : Bool :=
  s.endpoints s.nextAddr == none &&
  s.tracked s.nextOcc == none &&
  addrLtNext b s &&
  occLtNext b s &&
  (addrsOf b).all (endpointOk b s) &&
  (occsOf b).all (terminalOk b s)

end AbsWF

end ActorCore
