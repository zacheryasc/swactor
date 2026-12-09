import Replay

set_option warningAsError true
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000

/-!
Deterministic, coverage-guided conformance corpus generator.

Two policies are generated from the same seed:

* `runtime` mirrors the process-local runtime: typed sends auto-deliver and a
  wrong-typed send is eagerly discarded. Every command in this corpus is
  replayable through the public Rust API.
* `local` keeps delivery explicit and additionally emits `deliver`, `begin`,
  `end`, `panic`, and `drop`. These commands are checked by the Lean oracle;
  they need the (optional) core trace hook to be observed in Rust and are
  therefore listed as unsupported rows for the Rust replayer.

The generator mutates previously retained command lists, keeps only inputs that
add an action kind or a model-state signature, and writes the retained corpus.
-/

namespace ActorCore

namespace Fuzz

structure Rng where
  seed : UInt64
deriving Repr, Inhabited

def Rng.next (r : Rng) : UInt64 × Rng :=
  let seed := r.seed * 6364136223846793005 + 1442695040888963407
  (seed, { seed := seed })

def Rng.below (r : Rng) (n : Nat) : Nat × Rng :=
  if n = 0 then (0, r)
  else
    let (value, r) := r.next
    ((value >>> 33).toNat % n, r)

def getNatEnv (name : String) (fallback : Nat) : IO Nat := do
  match ← IO.getEnv name with
  | some value => pure (value.toNat?.getD fallback)
  | none => pure fallback

def getEnvOr (name : String) (fallback : String) : IO String := do
  match ← IO.getEnv name with
  | some value => pure value
  | none => pure fallback

def firstWord (line : String) : String :=
  match (line.splitOn " ").filter (fun x => !x.isEmpty) with
  | word :: _ => word
  | [] => line

def endpointTag : Endpoint → TypeTag
  | .actor accepts .. => accepts
  | .inbox accepts .. => accepts

def actors (w : World) : List (String × Addr × Endpoint) :=
  w.names.filterMap (fun (name, addr) =>
    match w.spec.endpoints addr with
    | some endpoint@(.actor ..) => some (name, addr, endpoint)
    | _ => none)

def inboxes (w : World) : List (String × Addr × Endpoint) :=
  w.names.filterMap (fun (name, addr) =>
    match w.spec.endpoints addr with
    | some endpoint@(.inbox ..) => some (name, addr, endpoint)
    | _ => none)

def labelsWith (w : World) (accept : OccStatus → Bool) : List String :=
  (w.labels.filter (fun entry =>
    match w.spec.tracked entry.2 with
    | some tracked => accept tracked.status
    | none => false)).map (fun entry => entry.1)

def actorWithStatus (w : World) (status : ActorStatus) : List (String × Addr × Endpoint) :=
  (actors w).filter (fun entry =>
    match entry.2.2 with
    | .actor _ s .. => s = status
    | _ => false)

def actorEntries (w : World) : List (String × Endpoint) :=
  (actors w).map (fun entry => (entry.1, entry.2.2))

def pendingActorEntries (w : World) : List (String × Endpoint) :=
  (actorEntries w).filter (fun entry =>
    match entry.2 with
    | .actor _ _ _ pending inFlight _ =>
      inFlight = none && !pending.isEmpty
    | _ => false)

def inflightActorEntries (w : World) : List (String × Endpoint) :=
  (actorEntries w).filter (fun entry =>
    match entry.2 with
    | .actor _ _ _ _ inFlight _ => inFlight.isSome
    | _ => false)

def runningNormalActors (w : World) : List (String × Endpoint) :=
  (actorEntries w).filter (fun entry =>
    match entry.2 with
    | .actor accepts .running .. => accepts != 2
    | _ => false)

def runningPanicActors (w : World) : List (String × Endpoint) :=
  (actorEntries w).filter (fun entry =>
    match entry.2 with
    | .actor 2 .running _ pending none _ => pending.isEmpty
    | _ => false)

def liveNames (w : World) : List String :=
  w.names.filterMap (fun (name, addr) =>
    match w.spec.endpoints addr with
    | some _ => some name
    | none => none)

def pick (rng : Rng) (xs : List α) : Option (α × Rng) :=
  match xs with
  | [] => none
  | _ =>
    let (index, rng) := Rng.below rng xs.length
    match xs.drop index with
    | value :: _ => some (value, rng)
    | [] => none

def applyCommand (w : World) (command : String) : Option (World × String) :=
  match runCommand w command with
  | .ok w' => some (w', command)
  | .error _ => none

def stateSignature (w : World) : String :=
  let endpoints := w.names.map (fun entry =>
    match w.spec.endpoints entry.2 with
    | none => entry.1 ++ "=-"
    | some endpoint => entry.1 ++ "=" ++ toString (repr endpoint))
  let tracked := (List.range w.spec.nextOcc).map (fun id =>
    match w.spec.tracked id with
    | none => "-"
    | some occurrence => toString (repr occurrence))
  s!"{w.spec.nextAddr}/{w.spec.nextOcc}/" ++
    String.intercalate ";" endpoints ++ "/" ++ String.intercalate ";" tracked

structure Coverage where
  actions : List String := []
  states : List String := []
deriving Repr, Inhabited

def isStoppingName (w : World) (name : String) : Bool :=
  match findName w.names name with
  | none => false
  | some addr =>
    match w.spec.endpoints addr with
    | some (.actor _ status ..) => status = .stopping || status = .poisoned
    | _ => false

def hasPendingName (w : World) (name : String) : Bool :=
  match findName w.names name with
  | none => false
  | some addr =>
    match w.spec.endpoints addr with
    | some (.actor _ _ _ pending ..) => !pending.isEmpty
    | _ => false

/-- Admin transitions where the model and the public runtime agree.  The
    runtime's suspend/resume/stop flags are idempotent for any live actor slot,
    while `Admin.lean` reuses the core lifecycle preconditions; commands outside
    this subset are model-checked but excluded from the runtime corpus. -/
def adminSafe (w : World) (command : String) : Bool :=
  let endpointOfName (name : String) : Option Endpoint :=
    match findName w.names name with
    | none => none
    | some addr => w.spec.endpoints addr
  let parts := (command.splitOn " ").filter (fun x => !x.isEmpty)
  match parts with
  | ["admin", "suspend", name] =>
    match endpointOfName name with
    | none => true
    | some (.actor _ status _ _ inFlight _) =>
      status = .running && inFlight.isNone
    | some (.inbox ..) => false
  | ["admin", "resume", name] =>
    match endpointOfName name with
    | none => true
    | some (.actor _ status ..) => status = .suspended || status = .running
    | some (.inbox ..) => false
  | ["admin", "stop", name] =>
    match endpointOfName name with
    | none => true
    | some (.actor _ status _ _ inFlight _) =>
      (status = .running || status = .fresh || status = .suspended) && inFlight.isNone
    | some (.inbox ..) => false
  | ["admin", "replace", name, _] =>
    match endpointOfName name with
    | none => true
    | some (.actor ..) => true
    | some (.inbox ..) => false
  | _ => true

/-- Commands the public runtime replayer can follow without losing scheduled
    work: a stopping actor must be cleaned before any other tick, and a
    delivered actor message must be flushed before any other tick. -/
def runtimeSafe (commands : List String) : Bool :=
  let initial := { World.initial with policy := "runtime" }
  let rec go (commands : List String) (w : World) : Bool :=
    match commands with
    | [] => true
    | command :: rest =>
      let stopping := (actors w).filter (fun entry =>
        match entry.2.2 with
        | .actor _ status .. => status = .stopping || status = .poisoned
        | _ => false) |>.map (fun entry => entry.1)
      let pending := (actorEntries w).filter (fun entry =>
        match entry.2 with
        | .actor _ _ _ ids .. => !ids.isEmpty
        | _ => false) |>.map (fun entry => entry.1)
      let parts := (command.splitOn " ").filter (fun x => !x.isEmpty)
      if !stopping.isEmpty then
        match parts with
        | ["cleanup", name] => stopping.contains name && go rest ((runCommand w command).toOption.getD w)
        | _ => false
      else if !pending.isEmpty then
        match parts with
        | ["flush", name] => pending.contains name && go rest ((runCommand w command).toOption.getD w)
        | _ => false
      else if !adminSafe w command then false
      else
        match runCommand w command with
        | .error _ => false
        | .ok w' => go rest w'
  go commands initial

def Coverage.addAction (coverage : Coverage) (key : String) : Coverage :=
  if coverage.actions.contains key then coverage
  else { coverage with actions := key :: coverage.actions }

def Coverage.addState (coverage : Coverage) (key : String) : Coverage :=
  if coverage.states.contains key then coverage
  else { coverage with states := key :: coverage.states }

def coverageOf (initial : World) (commands : List String) :
    Option (Coverage × List String) :=
  let rec go (commands : List String) (w : World) (coverage : Coverage) :
      Option (Coverage × List String) :=
    match commands with
    | [] => some (coverage, w.observations)
    | command :: rest =>
      let before := w.observations.length
      match runCommand w command with
      | .error _ => none
      | .ok w' =>
        let fresh := w'.observations.drop before
        let keys := fresh.map (fun line => firstWord command ++ ":" ++ firstWord line)
        let coverage := keys.foldl Coverage.addAction coverage
        let coverage := coverage.addState (stateSignature w')
        go rest w' coverage
  go commands initial {}

def isFresh (coverage : Coverage) (caseCoverage : Coverage) : Bool :=
  caseCoverage.actions.any (fun key => !coverage.actions.contains key) ||
    caseCoverage.states.any (fun key => !coverage.states.contains key)

def mergeCoverage (coverage : Coverage) (caseCoverage : Coverage) : Coverage :=
  { actions := caseCoverage.actions.foldl (fun acc key =>
      if acc.contains key then acc else key :: acc) coverage.actions
    states := caseCoverage.states.foldl (fun acc key =>
      if acc.contains key then acc else key :: acc) coverage.states }

/-- Choose one valid command for the current model state. The caller retries
    with a fresh draw when a generated command is rejected. -/
def genCommand (rng : Rng) (w : World) (policy : String)
    (nextActor nextInbox nextLabel : Nat) :
    Rng × Nat × Nat × Nat × String :=
  let (choice, rng) := Rng.below rng 18
  let actorList := actors w
  let inboxList := inboxes w
  let anyNames := liveNames w
  let actorNames := actorList.map (fun entry => entry.1)
  let inboxNames := inboxList.map (fun entry => entry.1)
  let fresh := actorWithStatus w .fresh
  let running := actorWithStatus w .running
  let suspended := actorWithStatus w .suspended
  let stopping := (actors w).filter (fun entry =>
    match entry.2.2 with
    | .actor _ status .. => status = .stopping || status = .poisoned
    | _ => false)
  let normalRunning := runningNormalActors w
  let panicRunning := runningPanicActors w
  let pendingActors := pendingActorEntries w
  let inflight := inflightActorEntries w
  let openInboxes := (inboxes w).filter (fun entry =>
    match entry.2.2 with
    | .inbox _ .open _ => true
    | _ => false)
  let anyAdmitted := labelsWith w (fun status => status = .admitted)
  let anyDroppable := labelsWith w (fun status => status = .admitted || status = .delivered)
  let tagChoice := fun (accepts : Nat) (rng : Rng) =>
    let (wrong, rng) := Rng.below rng 4
    let (value, rng) := Rng.below rng 10
    let tag := if wrong = 0 then (accepts + 1) % 3 else accepts
    (tag, value, rng)
  let stoppingNames := stopping.map (fun entry => entry.1)
  let runningNames := running.map (fun entry => entry.1)
  let suspendedNames := suspended.map (fun entry => entry.1)
  let resumeNames := suspendedNames ++ runningNames
  if policy = "runtime" && !stoppingNames.isEmpty then
    match pick rng stoppingNames with
    | some (name, rng) => (rng, nextActor, nextInbox, nextLabel, s!"cleanup {name}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if policy = "runtime" && !pendingActors.isEmpty then
    match pick rng pendingActors with
    | some ((name, _), rng) => (rng, nextActor, nextInbox, nextLabel, s!"flush {name}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if actorList.isEmpty && inboxList.isEmpty then
    let (tag, rng) := Rng.below rng 3
    (rng, nextActor + 1, nextInbox, nextLabel, s!"actor a{nextActor} {tag}")
  else if choice = 0 && nextActor < 4 && (policy = "local" || pendingActors.isEmpty) then
    let (tag, rng) := Rng.below rng 3
    (rng, nextActor + 1, nextInbox, nextLabel, s!"actor a{nextActor} {tag}")
  else if choice = 1 && nextInbox < 3 then
    let (tag, rng) := Rng.below rng 2
    (rng, nextActor, nextInbox + 1, nextLabel, s!"inbox i{nextInbox} {tag}")
  else if choice = 2 && policy = "local" then
    match pick rng fresh with
    | some ((name, _, _), rng) => (rng, nextActor, nextInbox, nextLabel, s!"start {name}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 3 && !openInboxes.isEmpty then
    match pick rng openInboxes with
    | some ((name, _, endpoint), rng) =>
      let (tag, value, rng) := tagChoice (endpointTag endpoint) rng
      (rng, nextActor, nextInbox, nextLabel + 1, s!"send {name} m{nextLabel} {tag} {value}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 4 && !normalRunning.isEmpty then
    match pick rng normalRunning with
    | some ((name, endpoint), rng) =>
      let (tag, value, rng) := tagChoice (endpointTag endpoint) rng
      (rng, nextActor, nextInbox, nextLabel + 1, s!"send {name} m{nextLabel} {tag} {value}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 5 && policy = "runtime" && !normalRunning.isEmpty then
    match pick rng normalRunning with
    | some ((name, _), rng) => (rng, nextActor, nextInbox, nextLabel, s!"flush {name}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 5 && policy = "local" && !anyAdmitted.isEmpty then
    match pick rng anyAdmitted with
    | some (label, rng) => (rng, nextActor, nextInbox, nextLabel, s!"deliver {label}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 6 && policy = "local" && !pendingActors.isEmpty then
    match pick rng pendingActors with
    | some ((name, _), rng) => (rng, nextActor, nextInbox, nextLabel, s!"begin {name}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 7 && policy = "local" && !inflight.isEmpty then
    match pick rng inflight with
    | some ((name, _), rng) =>
      let (panic, rng) := Rng.below rng 3
      let command := if panic = 0 then s!"panic {name}" else s!"end {name}"
      (rng, nextActor, nextInbox, nextLabel, command)
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 8 && policy = "local" && !anyDroppable.isEmpty then
    match pick rng anyDroppable with
    | some (label, rng) => (rng, nextActor, nextInbox, nextLabel, s!"drop {label}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 8 && policy = "runtime" && !panicRunning.isEmpty then
    match pick rng panicRunning with
    | some ((name, _), rng) =>
      (rng, nextActor, nextInbox, nextLabel + 1, s!"crash {name} p{nextLabel} 1")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 9 && !openInboxes.isEmpty then
    match pick rng openInboxes with
    | some ((name, _, _), rng) => (rng, nextActor, nextInbox, nextLabel, s!"recv {name}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 10 && !openInboxes.isEmpty then
    match pick rng openInboxes with
    | some ((name, _, _), rng) => (rng, nextActor, nextInbox, nextLabel, s!"close {name}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 11 && !running.isEmpty then
    match pick rng running with
    | some ((name, _, _), rng) =>
      let (op, rng) := Rng.below rng 3
      let command :=
        if op = 0 then s!"suspend {name}"
        else if op = 1 then s!"admin suspend {name}"
        else s!"admin stop {name}"
      (rng, nextActor, nextInbox, nextLabel, command)
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 12 && !suspended.isEmpty then
    match pick rng suspended with
    | some ((name, _, _), rng) =>
      let (admin, rng) := Rng.below rng 2
      (rng, nextActor, nextInbox, nextLabel,
        if admin = 0 then s!"resume {name}" else s!"admin resume {name}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 13 && !stopping.isEmpty then
    match pick rng stopping with
    | some ((name, _, _), rng) => (rng, nextActor, nextInbox, nextLabel, s!"cleanup {name}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 14 && !anyNames.isEmpty then
    let (op, rng) := Rng.below rng 5
    let candidates :=
      match op with
      | 2 => runningNames
      | 3 => resumeNames
      | _ => anyNames
    match pick rng candidates with
    | some (name, rng) =>
      let command :=
        match op with
        | 0 => s!"admin inspect {name}"
        | 1 => s!"admin stop {name}"
        | 2 => s!"admin suspend {name}"
        | 3 => s!"admin resume {name}"
        | _ => s!"admin state {name}"
      (rng, nextActor, nextInbox, nextLabel, command)
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 15 && !actorNames.isEmpty then
    match pick rng actorNames with
    | some (name, rng) =>
      let (state, rng) := Rng.below rng 5
      (rng, nextActor, nextInbox, nextLabel, s!"admin replace {name} {state}")
    | none => (rng, nextActor, nextInbox, nextLabel, "admin list")
  else if choice = 16 then
    let (level, rng) := Rng.below rng 3
    let name := match level with | 0 => "off" | 1 => "basic" | _ => "detailed"
    (rng, nextActor, nextInbox, nextLabel, s!"metrics set {name}")
  else if choice = 17 && policy = "runtime" &&
      pendingActors.isEmpty && stoppingNames.isEmpty then
    let (op, rng) := Rng.below rng 2
    (rng, nextActor, nextInbox, nextLabel, if op = 0 then "tick" else "admin list")
  else
    let (command, rng) :=
      if choice = 17 then
        let (get, rng) := Rng.below rng 2
        (if get = 0 then "metrics get" else "admin list", rng)
      else
        ("metrics get", rng)
    (rng, nextActor, nextInbox, nextLabel, command)

partial def generateCommands (rng : Rng) (policy : String) (workers steps : Nat) :
    Rng × List String :=
  let initial := { World.initial with policy := policy, workers := workers }
  let start := s!"config workers {workers}"
  let rec loop (rng : Rng) (w : World) (commands : List String)
      (nextActor nextInbox nextLabel remaining attempts : Nat) : Rng × List String :=
    if remaining = 0 || attempts = 0 then (rng, commands.reverse)
    else
      let (rng, nextActor', nextInbox', nextLabel', command) :=
        genCommand rng w policy nextActor nextInbox nextLabel
      match applyCommand w command with
      | some (w', command) =>
        loop rng w' (command :: commands) nextActor' nextInbox' nextLabel'
          (remaining - 1) (attempts - 1)
      | none =>
        loop rng w commands nextActor nextInbox nextLabel remaining (attempts - 1)
  match runCommand initial start with
  | .ok w => loop rng w [start] 0 0 0 steps (steps * 40)
  | .error _ => (rng, [])

def renderCase (name policy commands expected : String) : String :=
  let commands := if commands.isEmpty then "" else commands
  let expected := if expected.isEmpty then "" else expected
  s!"case {name} {policy}\n{commands}\nexpect\n{expected}\n"

structure Candidate where
  name : String
  policy : String
  commands : List String
  expected : List String
deriving Repr, Inhabited

def candidateOf (name policy commands : String) : Option Candidate :=
  match coverageOf { World.initial with policy := policy } (commands.splitOn "\n" |>.filter (fun x => !x.isEmpty)) with
  | none => none
  | some (_, observations) =>
    some { name := name, policy := policy
           commands := commands.splitOn "\n" |>.filter (fun x => !x.isEmpty)
           expected := observations }

def render (candidate : Candidate) : String :=
  renderCase candidate.name candidate.policy
    (String.intercalate "\n" candidate.commands)
    (String.intercalate "\n" candidate.expected)

def mutate (rng : Rng) (base : Candidate) (pool : List String) : Candidate × Rng :=
  let (kind, rng) := Rng.below rng 3
  let commands := base.commands
  if commands.isEmpty then (base, rng)
  else if kind = 0 then
    let (index, rng) := Rng.below rng commands.length
    ({ base with commands := commands.eraseIdx index }, rng)
  else if kind = 1 then
    let (index, rng) := Rng.below rng commands.length
    let command := commands.getD index "admin list"
    ({ base with commands := commands.insertIdx index command }, rng)
  else
    match pick rng pool with
    | none => (base, rng)
    | some (command, rng) =>
      let (index, rng) := Rng.below rng commands.length
      ({ base with commands := commands.set index command }, rng)

def normalizeCandidate (candidate : Candidate) : Option Candidate :=
  match coverageOf { World.initial with policy := candidate.policy } candidate.commands with
  | none => none
  | some (_, observations) => some { candidate with expected := observations }

/-- Hand-written seeds guarantee that the generated corpus exercises every
    command in the replay language, including the internal commands that only
    the Lean oracle replays. Random generation and mutation then add coverage
    beyond the seeds. -/
def seedTemplates (policy : String) : List (List String) :=
  if policy = "runtime" then
    [ [ "config workers 4"
      , "inbox i0 0", "inbox i1 0", "inbox i2 1"
      , "send i0 m0 0 1", "send i1 m1 0 2", "send i2 m2 1 3"
      , "recv i0", "recv i1", "recv i2"
      , "actor a0 0", "actor a1 1"
      , "admin list", "metrics set detailed", "metrics get", "tick" ]
    , [ "config workers 2"
      , "actor a0 0", "actor a1 1"
      , "admin inspect a0", "admin inspect a1"
      , "admin suspend a0", "admin resume a0"
      , "send a0 m0 0 4", "flush a0"
      , "send a1 m1 1 5", "flush a1"
      , "admin stop a0", "cleanup a0", "admin list" ]
    , [ "config workers 2"
      , "actor a0 2", "crash a0 p0 1", "cleanup a0"
      , "inbox i0 0", "send i0 m0 1 7", "recv i0" ]
    , [ "config workers 4"
      , "actor a0 0", "actor a1 0", "actor a2 1", "actor a3 0"
      , "send a0 m0 0 1", "flush a0"
      , "send a1 m1 0 2", "flush a1"
      , "send a2 m2 1 3", "flush a2"
      , "send a3 m3 0 4", "flush a3"
      , "admin list", "tick", "metrics get" ] ]
  else
    [ [ "config workers 1"
      , "actor a 0", "start a"
      , "send a m0 0 1", "deliver m0", "begin a", "end a"
      , "send a m1 0 2", "deliver m1", "begin a", "panic a", "cleanup a" ]
    , [ "inbox i 0", "send i m0 0 3", "deliver m0", "recv i"
      , "send i m1 0 4", "deliver m1", "drop m1", "close i", "send i m2 0 5" ]
    , [ "inbox i 0", "send i m0 1 6" ]
    , [ "actor a 1", "start a", "send a m0 1 7", "deliver m0", "stop a", "cleanup a" ]
    , [ "actor a 0", "start a", "suspend a", "resume a" ]
    , [ "config workers 2", "actor a 0", "start a"
      , "admin inspect a", "admin suspend a", "admin resume a"
      , "admin stop a", "cleanup a", "admin list"
      , "metrics get", "metrics set detailed", "metrics get" ] ]

def runLoop (seed : Nat) (baseCount mutations : Nat) (policy : String) :
    IO Unit := do
  let workers ← getNatEnv "ACTOR_FUZZ_WORKERS" 2
  let minSteps ← getNatEnv "ACTOR_FUZZ_MIN_STEPS" 16
  let maxSteps ← getNatEnv "ACTOR_FUZZ_MAX_STEPS" 24
  let startRng := { seed := UInt64.ofNat (seed + 1) }
  let mut rng := startRng
  let mut retained : List Candidate := []
  let mut coverage : Coverage := {}
  let mut candidates := 0
  let mut templateIndex := 0
  for commands in seedTemplates policy do
    match candidateOf s!"seed_{templateIndex}" policy (String.intercalate "\n" commands) with
    | none => pure ()
    | some candidate =>
      retained := retained ++ [candidate]
      match coverageOf { World.initial with policy := policy } candidate.commands with
      | none => pure ()
      | some (caseCoverage, _) => coverage := mergeCoverage coverage caseCoverage
    templateIndex := templateIndex + 1
  for index in [0:baseCount] do
    let (stepsPick, rng') := Rng.below rng maxSteps
    let steps := minSteps + stepsPick % (maxSteps - minSteps + 1)
    let (rng'', commands) := generateCommands rng' policy workers steps
    rng := rng''
    candidates := candidates + 1
    match candidateOf s!"fuzz_{seed}_{index}" policy (String.intercalate "\n" commands) with
    | none => pure ()
    | some candidate =>
      match coverageOf { World.initial with policy := policy } candidate.commands with
      | none => pure ()
      | some (caseCoverage, _) =>
        if retained.isEmpty || isFresh coverage caseCoverage then
          retained := retained ++ [candidate]
          coverage := mergeCoverage coverage caseCoverage
        else pure ()
  let pool := ["admin list", "metrics get", "tick", "config workers 2"]
  let mut mutationIndex := 0
  for _ in [0:mutations] do
    if !retained.isEmpty then
      let (baseIndex, rng') := Rng.below rng retained.length
      let base := retained.getD baseIndex (retained.getD 0 { name := "", policy := policy, commands := [], expected := [] })
      let (candidate, rng'') := mutate rng' base (base.commands ++ pool)
      rng := rng''
      candidates := candidates + 1
      match normalizeCandidate candidate with
      | none => pure ()
      | some candidate =>
        match coverageOf { World.initial with policy := policy } candidate.commands with
        | none => pure ()
        | some (caseCoverage, _) =>
          if isFresh coverage caseCoverage &&
              (policy != "runtime" || runtimeSafe candidate.commands) then
            retained := retained ++ [{ candidate with name := s!"fuzz_{seed}_mut{mutationIndex}" }]
            coverage := mergeCoverage coverage caseCoverage
          else pure ()
      mutationIndex := mutationIndex + 1
  if retained.isEmpty then
    IO.eprintln s!"fuzz seed={seed} policy={policy}: no valid cases generated"
    IO.Process.exit 1
  let text := "# generated by Fuzz.lean seed=" ++ toString seed ++
    " policy=" ++ policy ++ " retained=" ++ toString retained.length ++ "\n" ++
    String.intercalate "\n" (retained.map render)
  let path := if policy = "local" then "cases/model.cases" else "cases/generated.cases"
  IO.FS.writeFile path text
  IO.println s!"fuzz seed={seed} policy={policy} candidates={candidates} corpus={retained.length} actions={coverage.actions.length} states={coverage.states.length}"

end Fuzz

end ActorCore

def fuzzMain : IO Unit := do
  let seed ← ActorCore.Fuzz.getNatEnv "ACTOR_FUZZ_SEED" 0
  let cases ← ActorCore.Fuzz.getNatEnv "ACTOR_FUZZ_CASES" 64
  let mutations ← ActorCore.Fuzz.getNatEnv "ACTOR_FUZZ_MUTATIONS" 64
  let mode ← ActorCore.Fuzz.getEnvOr "ACTOR_FUZZ_MODE" "runtime"
  if mode = "both" || mode = "runtime" then
    ActorCore.Fuzz.runLoop seed cases mutations "runtime"
  if mode = "both" || mode = "model" then
    ActorCore.Fuzz.runLoop seed cases mutations "local"

#eval fuzzMain
