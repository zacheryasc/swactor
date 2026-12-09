import Basic

set_option warningAsError true

namespace ActorCore

/-- Effects reported by a handler. v0 records them but does not apply them. -/
inductive Effect where
  | send (target : Addr) (tag : TypeTag) (value : Nat)
  | stopSelf
  | suspendSelf
deriving Repr, DecidableEq

/-- One model transition. Delivery and drop are explicit choices, so the
    weak contract is represented by the set of legal event sequences. -/
inductive Event where
  | spawn (addr : Addr) (accepts : TypeTag)
  | newInbox (addr : Addr) (accepts : TypeTag)
  | admit (id : OccId) (target : Addr) (msg : Msg)
  | drop (id : OccId)
  | deliver (id : OccId)
  | start (addr : Addr)
  | begin (addr : Addr) (id : OccId)
  | endOk (addr : Addr) (id : OccId) (localState : Nat) (effects : List Effect)
  | endPanic (addr : Addr) (id : OccId)
  | mismatch (id : OccId)
  | recv (inbox : Addr) (id : OccId)
  | closeInbox (inbox : Addr)
  | stop (addr : Addr)
  | cleanup (addr : Addr)
  | suspend (addr : Addr)
  | resume (addr : Addr)
deriving Repr, DecidableEq

namespace State

def addEndpoint (s : State) (a : Addr) (e : Endpoint) : State :=
  s.updateEndpoint a e

/-- Occurrences whose message is still queued (admitted or delivered) at
    `addr`.  They are listed from the finite tracked prefix so the transition
    relation remains executable. -/
def discardableTargeting (s : State) (addr : Addr) : List OccId :=
  (List.range s.nextOcc).filter (fun id =>
    match s.tracked id with
    | some t => t.target = addr && (t.status = .admitted || t.status = .delivered)
    | none => false)

/-- Retire every message targeted at an endpoint that can no longer accept
    delivery: clear the pending queue and mark all queued occurrences dropped.
    Terminal statuses are never rewritten, so each occurrence is discarded at
    most once. -/
def retireTargeting (s : State) (addr : Addr) : State :=
  let s1 := s.clearPending addr
  s1.dropIds (s1.discardableTargeting addr)

end State

/-- Executable weak transition. `none` means the event is not legal in `s`. -/
def step? (s : State) : Event → Option State
  | .spawn addr accepts =>
    if addr = s.nextAddr then
      match s.endpoints addr with
      | none =>
        some (s.addEndpoint addr (.actor accepts .fresh 0 [] none false)
          |>.setNextAddr (s.nextAddr + 1))
      | some _ => none
    else none
  | .newInbox addr accepts =>
    if addr = s.nextAddr then
      match s.endpoints addr with
      | none =>
        some (s.addEndpoint addr (.inbox accepts .open [])
          |>.setNextAddr (s.nextAddr + 1))
      | some _ => none
    else none
  | .admit id target msg =>
    if id = s.nextOcc then
      match s.endpoints target with
      | none => none
      | some e =>
        match s.tracked id with
        | some _ => none
        | none =>
          let t : Tracked :=
            { occ := { id := id, msg := msg }
              target := target
              status := .admitted
              typeOk := msg.tag == e.accepts }
          some (s.setTracked id t |>.setNextOcc (s.nextOcc + 1))
    else none
  | .deliver id =>
    match s.tracked id with
    | none => none
    | some t =>
      if t.status = .admitted then
        match s.endpoints t.target with
        | none => none
        | some e =>
          if e.acceptsDelivery then
            some (s.setStatus id .delivered
              |>.updateEndpoint t.target (e.addPending id))
          else none
      else none
  | .drop id =>
    match s.tracked id with
    | none => none
    | some t =>
      if t.status = .admitted || t.status = .delivered then
        let s1 :=
          if t.status = .delivered then
            match s.endpoints t.target with
            | some e => s.updateEndpoint t.target (e.removePending id)
            | none => s
          else s
        some (s1.setStatus id .dropped)
      else none
  | .start addr =>
    match s.endpoints addr with
    | none => none
    | some (.actor accepts status localState pending inFlight started) =>
      if status = .fresh && started = false then
        some (s.updateEndpoint addr
          (.actor accepts .running localState pending inFlight true))
      else none
    | some (.inbox ..) => none
  | .begin addr id =>
    match s.endpoints addr with
    | none => none
    | some (.actor accepts status localState pending inFlight started) =>
      if status = .running && inFlight = none && started = true && id ∈ pending then
        match s.tracked id with
        | none => none
        | some t =>
          if t.target = addr && t.status = .delivered && t.typeOk then
            some (s.setStatus id .selecting
              |>.updateEndpoint addr
                (.actor accepts status localState (pending.filter (fun x => x != id))
                  (some id) started))
          else none
      else none
    | some (.inbox ..) => none
  | .endOk addr id localState _effects =>
    match s.endpoints addr with
    | none => none
    | some (.actor accepts status _ pending (some inFlight) started) =>
      if inFlight = id then
        match s.tracked id with
        | none => none
        | some t =>
          if t.status = .selecting && t.typeOk then
            some (s.updateEndpoint addr
                (.actor accepts status localState pending none started)
              |>.setStatus id .consumed)
          else none
      else none
    | some (.actor ..) => none
    | some (.inbox ..) => none
  | .endPanic addr id =>
    match s.endpoints addr with
    | none => none
    | some (.actor accepts _status localState _ (some inFlight) started) =>
      if inFlight = id then
        match s.tracked id with
        | none => none
        | some t =>
          if t.status = .selecting && t.typeOk then
            let s1 := s.retireTargeting addr
            let s2 := s1.updateEndpoint addr
              (.actor accepts .poisoned localState [] none started)
            some (s2.setStatus id .panicConsumed)
          else none
      else none
    | some (.actor ..) => none
    | some (.inbox ..) => none
  | .mismatch id =>
    match s.tracked id with
    | none => none
    | some t =>
      if t.status = .delivered && !t.typeOk then
        let s1 :=
          match s.endpoints t.target with
          | some e => s.updateEndpoint t.target (e.removePending id)
          | none => s
        some (s1.setStatus id .mismatch)
      else none
  | .recv inbox id =>
    match s.endpoints inbox with
    | none => none
    | some (.inbox accepts status pending) =>
      if status = .open && id ∈ pending then
        match s.tracked id with
        | none => none
        | some t =>
          if t.target = inbox && t.status = .delivered && t.typeOk then
            some (s.updateEndpoint inbox
                (.inbox accepts status (pending.filter (fun x => x != id)))
              |>.setStatus id .consumed)
          else none
      else none
    | some (.actor ..) => none
  | .closeInbox inbox =>
    match s.endpoints inbox with
    | none => none
    | some (.inbox _accepts status _pending) =>
      if status = .open then
        some (s.retireTargeting inbox |>.removeEndpoint inbox)
      else none
    | some (.actor ..) => none
  | .stop addr =>
    match s.endpoints addr with
    | none => none
    | some (.actor accepts status localState _pending inFlight started) =>
      if (status = .running || status = .fresh || status = .suspended) && inFlight = none then
        let s1 := s.retireTargeting addr
        some (s1.updateEndpoint addr
          (.actor accepts .stopping localState [] none started))
      else none
    | some (.inbox ..) => none
  | .cleanup addr =>
    match s.endpoints addr with
    | none => none
    | some (.actor _accepts status _localState pending inFlight _started) =>
      if (status = .stopping || status = .poisoned) && inFlight = none && pending = [] then
        some (s.retireTargeting addr |>.removeEndpoint addr)
      else none
    | some (.inbox ..) => none
  | .suspend addr =>
    match s.endpoints addr with
    | none => none
    | some (.actor accepts status localState pending inFlight started) =>
      if status = .running && inFlight = none then
        some (s.updateEndpoint addr
          (.actor accepts .suspended localState pending inFlight started))
      else none
    | some (.inbox ..) => none
  | .resume addr =>
    match s.endpoints addr with
    | none => none
    | some (.actor accepts status localState pending inFlight started) =>
      if status = .suspended then
        some (s.updateEndpoint addr
          (.actor accepts .running localState pending inFlight started))
      else none
    | some (.inbox ..) => none

end ActorCore
