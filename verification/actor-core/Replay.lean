import Admin

set_option warningAsError true

namespace ActorCore

structure Case where
  name : String
  policy : String := "local"
  commands : List String
  expected : List String
deriving Repr

structure Pending where
  name : String
  policy : String := "local"
  commands : List String := []
  expected : List String := []
  inExpect : Bool := false
deriving Repr

def finishPending (pending : Option Pending) (acc : List Case) : List Case :=
  match pending with
  | none => acc
  | some p =>
    { name := p.name
      policy := p.policy
      commands := p.commands.reverse
      expected := p.expected.reverse } :: acc

def parseCases (lines : List String) : List Case :=
  let rec go (lines : List String) (pending : Option Pending) (acc : List Case) : List Case :=
    match lines with
    | [] => finishPending pending acc
    | line :: rest =>
      let line := line.trimAscii.toString
      if line.isEmpty || line.startsWith "#" then
        go rest pending acc
      else
        let parts := (line.splitOn " ").filter (fun x => !x.isEmpty)
        match parts with
        | "case" :: name :: policy :: _ =>
          go rest (some { name := name, policy := policy }) (finishPending pending acc)
        | "case" :: name :: _ =>
          go rest (some { name := name }) (finishPending pending acc)
        | ["expect"] =>
          match pending with
          | some p => go rest (some { p with inExpect := true }) acc
          | none => go rest none acc
        | _ =>
          match pending with
          | some p =>
            if p.inExpect then
              go rest (some { p with expected := line :: p.expected }) acc
            else
              go rest (some { p with commands := line :: p.commands }) acc
          | none => go rest none acc
  (go lines none []).reverse

structure World where
  spec : State
  names : List (String × Addr)
  labels : List (String × OccId)
  observations : List String
  /-- `local` keeps delivery explicit (the oracle protocol); `runtime` mirrors
      the process-local runtime, where a typed send auto-delivers and a
      wrong-typed send is eagerly discarded. -/
  policy : String := "local"
  /-- 0 = off, 1 = basic, 2 = detailed. -/
  metricsLevel : Nat := 1
  metricsGeneration : Nat := 0
  workers : Nat := 1

def World.initial : World :=
  { spec :=
      { endpoints := fun _ => none
        tracked := fun _ => none
        nextAddr := 0
        nextOcc := 0 }
    names := []
    labels := []
    observations := [] }

def World.obs (w : World) (observation : String) : World :=
  { w with observations := w.observations ++ [observation] }

def findName (names : List (String × Addr)) (name : String) : Option Addr :=
  match names.find? (fun entry => entry.1 == name) with
  | some entry => some entry.2
  | none => none

def nameOfAddr (names : List (String × Addr)) (addr : Addr) : String :=
  match names.find? (fun entry => entry.2 == addr) with
  | some entry => entry.1
  | none => toString addr

def findLabel (labels : List (String × OccId)) (label : String) : Option OccId :=
  match labels.find? (fun entry => entry.1 == label) with
  | some entry => some entry.2
  | none => none

def labelOf (labels : List (String × OccId)) (id : OccId) : String :=
  match labels.find? (fun entry => entry.2 == id) with
  | some entry => entry.1
  | none => s!"?{id}"

def endpointNamed (w : World) (name : String) : Option (Addr × Endpoint) :=
  match findName w.names name with
  | none => none
  | some addr =>
    match w.spec.endpoints addr with
    | none => none
    | some endpoint => some (addr, endpoint)

def boolStr (b : Bool) : String := if b then "true" else "false"

def levelName : Nat → String
  | 0 => "off"
  | 1 => "basic"
  | _ => "detailed"

def parseLevel : String → Option Nat
  | "off" => some 0
  | "basic" => some 1
  | "detailed" => some 2
  | _ => none

/-- Append several observations in one command. -/
def World.obsAll (w : World) (lines : List String) : World :=
  { w with observations := w.observations ++ lines }

/-- Labels discarded when a target is retired: queued deliveries in pending
    order, then admitted-but-undelivered occurrences in allocation order. -/
def droppedLabels (spec : State) (labels : List (String × OccId)) (addr : Addr) : List String :=
  let pending :=
    match spec.endpoints addr with
    | some e => Endpoint.pending e
    | none => []
  let admitted := (List.range spec.nextOcc).filterMap (fun id =>
    match spec.tracked id with
    | some t => if t.target = addr && t.status = .admitted then some id else none
    | none => none)
  (pending ++ admitted).map (fun id => s!"dropped {labelOf labels id}")

def actorCount (w : World) : Nat :=
  (w.names.filter (fun entry =>
    match w.spec.endpoints entry.2 with
    | some (.actor ..) => true
    | _ => false)).length

/-- Eagerly discard an admitted wrong-typed occurrence the way the local
    runtime does: the occurrence is accepted for routing, then dropped before
    anyone can observe it in a pending set. The model reaches `mismatch` by
    the legal deliver-then-mismatch path; the intermediate deliver is not
    reported because it is not observable. -/
def eagerMismatch (w : World) (id : OccId) (label : String) (target : String) :
    Except String World :=
  match w.spec.tracked id with
  | none => .error s!"untracked occurrence: {label}"
  | some _ =>
    match step? w.spec (.deliver id) with
    | none =>
      -- A non-accepting endpoint (stopping/poisoned/closed) discards the
      -- message without reaching the receiver-side type gate.
      match step? w.spec (.drop id) with
      | none => .error s!"eager drop rejected for {label}"
      | some spec => .ok ({ w with spec := spec }.obs s!"dropped {label}")
    | some delivered =>
      match step? delivered (.mismatch id) with
      | none => .error s!"eager mismatch rejected for {label}"
      | some spec =>
        .ok ({ w with spec := spec }.obs s!"mismatch {label} {target}")

def deliverOccurrence (w : World) (id : OccId) (label : String) (target : String) :
    Except String World :=
  match step? w.spec (.deliver id) with
  | none => .error s!"delivery rejected for {label}"
  | some spec => .ok ({ w with spec := spec }.obs s!"delivered {label} {target}")

/-- Apply every delivered, well-typed occurrence pending on a running actor.
    The local runtime performs the same selection serially on its next tick.
    Observations stay at the public boundary (`flushed`); begin/end are model
    transitions here, not fabricated user-visible events. -/
partial def flushActor (w : World) (name : String) (addr : Addr) : Except String World :=
  let rec go (w : World) (count : Nat) : World × Nat :=
    match w.spec.endpoints addr with
    | some (.actor _ .running localState pending none true) =>
      match pending with
      | id :: _ =>
        match w.spec.tracked id with
        | some t =>
          if t.status = .delivered && t.typeOk then
            match step? w.spec (.begin addr id) with
            | some selected =>
              match step? selected (.endOk addr id localState []) with
              | some spec => go { w with spec := spec } (count + 1)
              | none => (w, count)
            | none => (w, count)
          else (w, count)
        | none => (w, count)
      | [] => (w, count)
    | _ => (w, count)
  let (w, count) := go w 0
  .ok (w.obs s!"flushed {name} {count}")

def World.apply (w : World) (event : Event) : Except String World :=
  match step? w.spec event with
  | some spec => .ok { w with spec := spec }
  | none => .error s!"illegal transition: {repr event}"

def runCommand (w : World) (line : String) : Except String World :=
  let parts := (line.splitOn " ").filter (fun x => !x.isEmpty)
  match parts with
  | ["config", "workers", count] =>
    match count.toNat? with
    | none => .error s!"invalid worker count: {count}"
    | some count =>
      if count = 0 then .error "worker count must be positive"
      else .ok ({ w with workers := count }.obs s!"workers {count}")
  | ["actor", name, accepts] =>
    match accepts.toNat? with
    | none => .error s!"invalid actor type: {accepts}"
    | some tag =>
      let addr := w.spec.nextAddr
      match step? w.spec (.spawn addr tag) with
      | none => .error s!"spawn rejected for {name}"
      | some spec =>
        let w := { w with spec := spec, names := (name, addr) :: w.names }
        let w := w.obs s!"spawned {name}"
        if w.policy = "runtime" then
          match step? w.spec (.start addr) with
          | none => .error s!"auto-start rejected for {name}"
          | some started => .ok ({ w with spec := started }.obs s!"started {name}")
        else .ok w
  | ["inbox", name, accepts] =>
    match accepts.toNat? with
    | none => .error s!"invalid inbox type: {accepts}"
    | some tag =>
      let addr := w.spec.nextAddr
      match step? w.spec (.newInbox addr tag) with
      | none => .error s!"inbox creation rejected for {name}"
      | some spec =>
        let w := { w with spec := spec, names := (name, addr) :: w.names }
        .ok (w.obs s!"inbox_created {name}")
  | ["start", name] =>
    match findName w.names name with
    | none => .error s!"unknown endpoint: {name}"
    | some addr =>
      match step? w.spec (.start addr) with
      | none => .error s!"start rejected for {name}"
      | some spec => .ok ({ w with spec := spec }.obs s!"started {name}")
  | ["send", target, label, tag, value] =>
    match tag.toNat?, value.toNat? with
    | some tag, some value =>
      match findName w.names target with
      | none => .ok (w.obs s!"rejected {target}")
      | some addr =>
        match w.spec.endpoints addr with
        | none => .ok (w.obs s!"rejected {target}")
        | some endpoint =>
          let id := w.spec.nextOcc
          match step? w.spec (.admit id addr (Msg.mk tag value)) with
          | none => .error s!"admission rejected for {target}"
          | some spec =>
            let w := { w with spec := spec, labels := (label, id) :: w.labels }
            let accepted := w.obs s!"accepted {target} {label} {tag} {value}"
            if tag == endpoint.accepts then
              if w.policy = "runtime" then
                deliverOccurrence accepted id label target
              else
                .ok accepted
            else
              eagerMismatch accepted id label target
    | _, _ => .error s!"invalid send arguments: {line}"
  | ["deliver", label] =>
    match findLabel w.labels label with
    | none => .error s!"unknown occurrence: {label}"
    | some id =>
      let target :=
        match w.spec.tracked id with
        | some tracked => nameOfAddr w.names tracked.target
        | none => "?"
      deliverOccurrence w id label target
  | ["drop", label] =>
    match findLabel w.labels label with
    | none => .error s!"unknown occurrence: {label}"
    | some id =>
      match step? w.spec (.drop id) with
      | none => .error s!"drop rejected for {label}"
      | some spec => .ok ({ w with spec := spec }.obs s!"dropped {label}")
  | ["begin", name] =>
    match endpointNamed w name with
    | none => .error s!"unknown endpoint: {name}"
    | some (addr, endpoint) =>
      match endpoint with
      | .inbox .. => .error s!"not an actor: {name}"
      | .actor .. =>
        match Endpoint.pending endpoint with
      | [] => .error s!"no pending occurrence for {name}"
      | id :: _ =>
        match w.spec.tracked id with
        | none => .error s!"untracked occurrence: {id}"
        | some tracked =>
          if tracked.typeOk then
            match step? w.spec (.begin addr id) with
            | none => .error s!"begin rejected for {name}"
            | some spec =>
              .ok ({ w with spec := spec }.obs s!"began {name} {labelOf w.labels id}")
          else
            let label := labelOf w.labels id
            let target := nameOfAddr w.names tracked.target
            match step? w.spec (.mismatch id) with
            | none => .error s!"mismatch rejected for {label}"
            | some spec =>
              .ok ({ w with spec := spec }.obs s!"mismatch {label} {target}")
  | ["end", name] =>
    match endpointNamed w name with
    | none => .error s!"unknown endpoint: {name}"
    | some (addr, endpoint) =>
      match endpoint with
      | .inbox .. => .error s!"not an actor: {name}"
      | .actor _ _ localState _ _ _ =>
        match Endpoint.inFlight endpoint with
      | none => .error s!"no in-flight handler for {name}"
      | some id =>
        match step? w.spec (.endOk addr id localState []) with
        | none => .error s!"end rejected for {name}"
        | some spec =>
          .ok ({ w with spec := spec }.obs s!"handled {name} {labelOf w.labels id}")
  | ["panic", name] =>
    match endpointNamed w name with
    | none => .error s!"unknown endpoint: {name}"
    | some (addr, endpoint) =>
      match endpoint with
      | .inbox .. => .error s!"not an actor: {name}"
      | .actor .. =>
        match Endpoint.inFlight endpoint with
      | none => .error s!"no in-flight handler for {name}"
      | some id =>
        match step? w.spec (.endPanic addr id) with
        | none => .error s!"panic rejected for {name}"
        | some spec =>
          .ok (({ w with spec := spec }.obs s!"panicked {name} {labelOf w.labels id}").obsAll
            (droppedLabels w.spec w.labels addr))
  | ["crash", name, label, value] =>
    match endpointNamed w name, value.toNat? with
    | some (addr, .actor accepts _ _ _ _ _), some value =>
      let id := w.spec.nextOcc
      match step? w.spec (.admit id addr (Msg.mk accepts value)) with
      | none => .error s!"admission rejected for {name}"
      | some admitted =>
        let w := { w with spec := admitted, labels := (label, id) :: w.labels }
        let w := w.obs s!"accepted {name} {label} {accepts} {value}"
        match deliverOccurrence w id label name with
        | .error error => .error error
        | .ok delivered =>
          match step? delivered.spec (.begin addr id) with
          | none => .error s!"begin rejected for {name}"
          | some selected =>
            match step? selected (.endPanic addr id) with
            | none => .error s!"panic rejected for {name}"
            | some spec =>
              .ok (({ delivered with spec := spec }.obs s!"panicked {name} {label}").obsAll
                (droppedLabels selected delivered.labels addr))
    | some (_, .inbox ..), _ => .error s!"not an actor: {name}"
    | none, _ => .error s!"unknown endpoint: {name}"
    | _, none => .error s!"invalid value: {value}"
  | ["flush", name] =>
    match endpointNamed w name with
    | none => .error s!"unknown endpoint: {name}"
    | some (addr, .actor ..) => flushActor w name addr
    | some (_, .inbox ..) => .error s!"not an actor: {name}"
  | ["recv", name] =>
    match endpointNamed w name with
    | none => .error s!"unknown endpoint: {name}"
    | some (addr, endpoint) =>
      match endpoint with
      | .actor .. => .error s!"not an inbox: {name}"
      | .inbox .. =>
        match Endpoint.pending endpoint with
      | [] => .ok (w.obs s!"empty {name}")
      | id :: _ =>
        match w.spec.tracked id with
        | none => .error s!"untracked occurrence: {id}"
        | some tracked =>
          if tracked.typeOk then
            match step? w.spec (.recv addr id) with
            | none => .error s!"receive rejected for {name}"
            | some spec =>
              .ok ({ w with spec := spec }.obs s!"received {name} {labelOf w.labels id}")
          else
            let label := labelOf w.labels id
            let target := nameOfAddr w.names tracked.target
            match step? w.spec (.mismatch id) with
            | none => .error s!"mismatch rejected for {label}"
            | some spec =>
              .ok ({ w with spec := spec }.obs s!"mismatch {label} {target}")
  | ["close", name] =>
    match findName w.names name with
    | none => .error s!"unknown endpoint: {name}"
    | some addr =>
      match step? w.spec (.closeInbox addr) with
      | none => .error s!"close rejected for {name}"
      | some spec =>
        .ok (({ w with spec := spec }.obs s!"closed {name}").obsAll
          (droppedLabels w.spec w.labels addr))
  | ["stop", name] =>
    match findName w.names name with
    | none => .error s!"unknown endpoint: {name}"
    | some addr =>
      match step? w.spec (.stop addr) with
      | none => .error s!"stop rejected for {name}"
      | some spec =>
        .ok (({ w with spec := spec }.obs s!"stop_requested {name}").obsAll
          (droppedLabels w.spec w.labels addr))
  | ["cleanup", name] =>
    match findName w.names name with
    | none => .error s!"unknown endpoint: {name}"
    | some addr =>
      match step? w.spec (.cleanup addr) with
      | none => .error s!"cleanup rejected for {name}"
      | some spec =>
        .ok (({ w with spec := spec }.obs s!"cleaned {name}").obsAll
          (droppedLabels w.spec w.labels addr))
  | ["suspend", name] =>
    match findName w.names name with
    | none => .error s!"unknown endpoint: {name}"
    | some addr =>
      match step? w.spec (.suspend addr) with
      | none => .error s!"suspend rejected for {name}"
      | some spec => .ok ({ w with spec := spec }.obs s!"suspended {name}")
  | ["resume", name] =>
    match findName w.names name with
    | none => .error s!"unknown endpoint: {name}"
    | some addr =>
      match step? w.spec (.resume addr) with
      | none => .error s!"resume rejected for {name}"
      | some spec => .ok ({ w with spec := spec }.obs s!"resumed {name}")
  | ["admin", "list"] =>
    .ok (w.obs s!"admin_list {actorCount w}")
  | ["admin", "inspect", name] =>
    match endpointNamed w name with
    | some (_, .actor _ status _ _ _ started) =>
      let suspended := status = .suspended
      let stopping := status = .stopping
      let poisoned := status = .poisoned
      .ok (w.obs s!"inspected {name} started={boolStr started} suspended={boolStr suspended} stopping={boolStr stopping} poisoned={boolStr poisoned}")
    | _ => .ok (w.obs s!"admin_missing {name}")
  | ["admin", "stop", name] =>
    match findName w.names name with
    | none => .ok (w.obs s!"admin_missing {name}")
    | some addr =>
      match adminStep? w.spec (.stop addr) with
      | none => .ok (w.obs s!"admin_missing {name}")
      | some spec =>
        .ok (({ w with spec := spec }.obs s!"admin_stopped {name}").obsAll
          (droppedLabels w.spec w.labels addr))
  | ["admin", "suspend", name] =>
    match findName w.names name with
    | none => .ok (w.obs s!"admin_missing {name}")
    | some addr =>
      match adminStep? w.spec (.suspend addr) with
      | none => .ok (w.obs s!"admin_missing {name}")
      | some spec => .ok ({ w with spec := spec }.obs s!"admin_suspended {name}")
  | ["admin", "resume", name] =>
    match findName w.names name with
    | none => .ok (w.obs s!"admin_missing {name}")
    | some addr =>
      match adminStep? w.spec (.resume addr) with
      | none => .ok (w.obs s!"admin_missing {name}")
      | some spec => .ok ({ w with spec := spec }.obs s!"admin_resumed {name}")
  | ["admin", "replace", name, value] =>
    match findName w.names name, value.toNat? with
    | some addr, some value =>
      match adminStep? w.spec (.replace addr value) with
      | none => .ok (w.obs s!"admin_missing {name}")
      | some spec => .ok ({ w with spec := spec }.obs s!"admin_replaced {name} {value}")
    | none, _ => .ok (w.obs s!"admin_missing {name}")
    | _, none => .error s!"invalid local state: {value}"
  | ["admin", "state", name] =>
    match endpointNamed w name with
    | some (_, .actor _ _ state _ _ _) => .ok (w.obs s!"state {name} {state}")
    | _ => .ok (w.obs s!"admin_missing {name}")
  | ["metrics", "set", level] =>
    match parseLevel level with
    | none => .error s!"invalid metrics level: {level}"
    | some next =>
      let previous := w.metricsLevel
      let generation := if previous == next then w.metricsGeneration else w.metricsGeneration + 1
      .ok ({ w with metricsLevel := next, metricsGeneration := generation }
        |>.obs s!"metrics_set {levelName previous} {levelName next} {generation}")
  | ["metrics", "get"] =>
    let enabled := w.metricsLevel != 0
    .ok (w.obs s!"metrics_state {levelName w.metricsLevel} {w.metricsGeneration} {boolStr enabled}")
  | ["tick"] =>
    .ok (w.obs "ticked")
  | _ => .error s!"unknown command: {line}"

def runCommands (commands : List String) (w : World) : Except String World :=
  match commands with
  | [] => .ok w
  | command :: rest =>
    match runCommand w command with
    | .error error => .error s!"{command}: {error}"
    | .ok w => runCommands rest w

def runCaseWorld (c : Case) : Except String World :=
  let initial := { World.initial with policy := c.policy }
  runCommands c.commands initial

def runCase (c : Case) : Except String (List String) :=
  let initial := { World.initial with policy := c.policy }
  match runCommands c.commands initial with
  | .error error => .error s!"{c.name}: {error}"
  | .ok w =>
    if w.observations == c.expected then
      .ok w.observations
    else
      .error s!"{c.name}: observation mismatch\nexpected: {repr c.expected}\nactual:   {repr w.observations}"

def parseCasesFromFile (text : String) : List Case :=
  parseCases (text.splitOn "\n")

end ActorCore

open ActorCore

def main : IO Unit := do
  let path ←
    match ← IO.getEnv "ACTOR_CORE_CASES" with
    | some path => pure path
    | none => pure "cases/core.cases"
  let text ← IO.FS.readFile path
  let cases := parseCasesFromFile text
  if cases.isEmpty then
    IO.eprintln "no cases"
    IO.Process.exit 2
  let generate ←
    match ← IO.getEnv "ACTOR_CORE_GENERATE" with
    | some "1" => pure true
    | _ => pure false
  if generate then
    let mut out := ""
    for c in cases do
      match runCaseWorld c with
      | .error error =>
        IO.eprintln s!"FAIL {c.name}: {error}"
        IO.Process.exit 1
      | .ok w =>
        out := out ++ s!"case {c.name} {c.policy}\n" ++
          String.intercalate "\n" c.commands ++ "\nexpect\n" ++
          String.intercalate "\n" w.observations ++ "\n"
    IO.print out
    IO.Process.exit 0
  let mut checked := 0
  for c in cases do
    match runCase c with
    | .ok _ =>
      IO.println s!"PASS {c.name}"
      checked := checked + 1
    | .error error =>
      IO.eprintln s!"FAIL {error}"
      IO.Process.exit 1
  IO.println s!"Actor oracle: {checked} cases passed"
