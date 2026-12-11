import Replay

set_option warningAsError true
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000
set_option maxRecDepth 10000

/-!
Deterministic, seeded case generator. Each round produces replayable command
histories for the shared oracle (`cases/generated.cases`) and model-only
histories (`cases/model.cases`). Retention keeps a case when it adds an action
kind or a new state signature.
-/

namespace Switchboard.Peering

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

def getSeedEnv (name : String) (fallback : Nat) : IO Nat := do
  match ← IO.getEnv name with
  | some value => pure (value.toNat?.getD fallback)
  | none => pure fallback

def capName (c : Cap) : String := Cap.name c

def capsText (caps : List Cap) : String :=
  if caps.isEmpty then "-" else String.intercalate "," (caps.map capName)

def optCap : Option Cap → String
  | none => "-"
  | some c => Cap.name c

def stateSignature (w : Replay.World) : String :=
  let a := w.state.memory
  let peers := a.peers.map (fun p => s!"{p}:{capsText (a.caps p)}:{a.labels p}")
  let conns := (List.range 4).map (fun slot =>
    match w.state.conns slot with
    | none => "-"
    | some conn => s!"{conn.peer}/{optCap conn.gateCap}/{conn.isOpen}")
  let streams := (List.range 4).map (fun slot =>
    match w.state.streams slot with
    | none => "-"
    | some st => s!"{st.peer}/{Cap.name st.cap}/{Replay.phaseName st.phase}/{st.granted}/{st.target}")
  let sessions := (List.range 4).map (fun slot =>
    match w.state.sessions slot with
    | none => "-"
    | some session => s!"{session.peer}/{Cap.name session.cap}/{Replay.sessionPhaseName session.phase}/{session.granted}")
  s!"{a.peers}|{a.blocked}|{a.seeds}|{peers}|{conns}|{streams}|{sessions}"

def randomCaps (rng : Rng) : List Cap × Rng :=
  let (mask, rng) := Rng.below rng 16
  let caps := (List.range 4).filterMap (fun i =>
    if (mask >>> i) &&& 1 = 1 then Cap.all[i]? else none)
  (caps, rng)

/-- One command for each `Spec.Event` constructor. Denial/setup spellings are
    used where the constructor only has a rejecting form (`loadCorrupt`,
    `releaseSession`) or where a successful form needs a prior history. -/
def commandFor (rng : Rng) (w : Replay.World) : String × Rng :=
  let (kind, rng) := Rng.below rng 24
  let (peer, rng) := Rng.below rng 2
  let (slot, rng) := Rng.below rng 3
  let (second, rng) := Rng.below rng 3
  let (capIndex, rng) := Rng.below rng 4
  let (third, rng) := Rng.below rng 4
  let cap := match Cap.all[capIndex]? with | some c => c | none => .shell
  let other := match Cap.all[third]? with | some c => c | none => .copy
  match kind with
  | 0 =>
    let (caps, rng) := randomCaps rng
    (s!"grant {peer + 1} {capsText caps}", rng)
  | 1 =>
    let (caps, rng) := randomCaps rng
    (s!"revoke {peer + 1} {capsText caps}", rng)
  | 2 => (s!"drop {peer + 1}", rng)
  | 3 => ("restart", rng)
  | 4 => ("denyLoadCorrupt", rng)
  | 5 =>
    let gate := match second with
      | 0 => "none" | 1 => capName cap | 2 => capName other | _ => "machine"
    (s!"connect {slot} {peer + 1} {gate}", rng)
  | 6 => (s!"disconnect {slot}", rng)
  | 7 =>
    let target := if second = 0 then "node" else "wrong"
    (s!"open {slot} {second % 2} {capName cap} {target}", rng)
  | 8 => (s!"start {slot}", rng)
  | 9 => (s!"effect {slot}", rng)
  | 10 =>
    let target := if second = 0 then "node" else "wrong"
    (s!"startSession {slot} {peer + 1} {capName cap} {target}", rng)
  | 11 => (s!"effectSession {slot}", rng)
  | 12 => (s!"controlSession {slot}", rng)
  | 13 => (s!"cancelSession {slot}", rng)
  | 14 => (s!"denyReleaseSession {slot}", rng)
  | 15 =>
    let (count, rng) := Rng.below rng 4
    let valid := if second = 0 then "true" else "false"
    (s!"gossip {peer + 1} {count} {valid}", rng)
  | 16 =>
    let (count, rng) := Rng.below rng 4
    let (bytes, rng) := Rng.below rng 3
    (s!"snapshot {peer + 1} {count} {(bytes + 1) * 128}", rng)
  | 17 =>
    let (revision, rng) := Rng.below rng 4
    let valid := if second = 0 then "true" else "false"
    (s!"announce {peer + 1} {revision} {valid}", rng)
  | 18 =>
    let (observed, rng) := Rng.below rng 4
    let verified := if second = 0 then "true" else "false"
    (s!"resign {observed} {verified}", rng)
  | 19 => (s!"tick {peer}", rng)
  | 20 => ("aclChange", rng)
  | 21 =>
    let name := match second with | 0 => "alice" | 1 => "bob" | _ => "x"
    (s!"nameRemember {name} {peer + 1}", rng)
  | 22 =>
    let name := match second with | 0 => "alice" | 1 => "bob" | _ => "x"
    (s!"nameForget {name}", rng)
  | _ =>
    let p := peer + 1
    let command := if w.state.memory.admittedB p then "describe" else "denyDescribe"
    (s!"{command} {p}", rng)

def capsOfMask (mask : Nat) : List Cap :=
  (List.range 4).filterMap (fun i =>
    if (mask >>> i) &&& 1 = 1 then Cap.all[i]? else none)

def controlLabel : String := "bad" ++ String.singleton (Char.ofNat 127) ++ "x"

def boundaryLabel : String := String.ofList (List.replicate 128 'x')

def longLabel : String := String.ofList (List.replicate 129 'x')

def gateText : Nat → String
  | 0 => "none"
  | n + 1 => match Cap.all[n]? with | some c => Cap.name c | none => "none"

/-- One ACL command constructor. Denial forms are separate commands so the
shared corpus records a rejected transition as a state-preserving step. -/
def aclCommandFor (rng : Rng) (w : Replay.World) : String × Rng :=
  let (kind, rng) := Rng.below rng 27
  let (peerIndex, rng) := Rng.below rng 3
  let p := peerIndex + 1
  let (mask, rng) := Rng.below rng 16
  let (slot, rng) := Rng.below rng 2
  let (gate, rng) := Rng.below rng 5
  let (capIndex, rng) := Rng.below rng 4
  let cap := match Cap.all[capIndex]? with | some c => c | none => .shell
  let caps := capsText (capsOfMask mask)
  match kind with
  | 0 => (s!"grant {p} {caps}", rng)
  | 1 => (s!"grantKeep {p}", rng)
  | 2 => (s!"grantLabel {p} {caps} label", rng)
  | 3 => (s!"grantLabel {p} {caps} {boundaryLabel}", rng)
  | 4 => (s!"denyGrantLabel {p} {caps} {controlLabel}", rng)
  | 5 => (s!"denyGrantLabel {p} {caps} {longLabel}", rng)
  | 6 => (s!"revoke {p} {capName cap}", rng)
  | 7 => (s!"revokeAll {p}", rng)
  | 8 => (s!"drop {p}", rng)
  | 9 => ("restart", rng)
  | 10 => ("denyLoadCorrupt", rng)
  | 11 => (s!"grantFail {p} {caps} before", rng)
  | 12 => (s!"grantFail {p} {caps} after", rng)
  | 13 => (s!"revokeFail {p} {capName cap} before", rng)
  | 14 => (s!"revokeFail {p} {capName cap} after", rng)
  | 15 => (s!"dropFail {p} before", rng)
  | 16 => (s!"dropFail {p} after", rng)
  | 17 => ("denyGrant 9 shell", rng)
  | 18 => ("denyDrop 9", rng)
  | 19 => ("aclChange", rng)
  | 20 => (s!"connect {slot} {p} {gateText gate}", rng)
  | 21 => (s!"disconnect {slot}", rng)
  | 22 => (s!"grant {p} -", rng)
  | 23 => ("grantFlood 260", rng)
  | 24 => ("dropFlood 260", rng)
  | 25 => ("startupSeeds 64", rng)
  | _ => ("denyStartupSeeds 65", rng)

def commandKind (line : String) : String :=
  match (line.splitOn " ").filter (fun x => !x.isEmpty) with
  | command :: _ => command
  | [] => ""

def isExpect (line : String) : Bool := commandKind line = "expect"

/-- Replay to a candidate's final signature. Observations are executed, not
skipped: the minimizer must never drop a command that an intermediate
expectation depends on while preserving only the final state. -/
def replaySignature (lines : List String) : Option String :=
  let rec go (w : Replay.World) (rest : List String) : Option String :=
    match rest with
    | [] => some (stateSignature w)
    | line :: tail =>
      match Replay.step w line with
      | .ok next => go next tail
      | .error _ => none
  go { state := State.initial 9 [] } lines

/-- Directed seed history: every `Spec.Event` constructor appears in a form the
    shared runner accepts. This is the retention floor for the generated
    corpus; random cases add depth and interleavings on top. -/
def coverageCommands : List String := [
  "grant 1 shell,copy,telemetry,machine",
  "connect 0 1 none",
  "open 0 0 shell node",
  "start 0",
  "effect 0",
  "startSession 0 1 shell node",
  "effectSession 0",
  "controlSession 0",
  "cancelSession 0",
  "denyReleaseSession 0",
  "disconnect 0",
  "restart",
  "denyLoadCorrupt",
  "gossip 1 1 true",
  "snapshot 2 1 128",
  "announce 1 2 true",
  "record 9 1 0 true",
  "resign 1 true",
  "tick 1",
  "aclChange",
  "nameRemember alice 1",
  "nameForget alice",
  "describe 1",
  "denyDescribe 2",
  "grant 2 shell",
  "revoke 2 shell",
  "drop 2"
]

def coverageCommandsOk : Bool := (replaySignature coverageCommands).isSome

/-- `(command, resulting-state)` pairs for a replayable history. Retention uses
    these keys so a case is kept when it reaches a transition the corpus has not
    seen, not merely when its final state is new. -/
def transitionKeys (lines : List String) : List String :=
  let rec go (w : Replay.World) (rest : List String) (acc : List String) : List String :=
    match rest with
    | [] => acc
    | line :: tail =>
      if isExpect line then go w tail acc
      else
        match Replay.step w line with
        | .ok next => go next tail (s!"{commandKind line}|{stateSignature next}" :: acc)
        | .error _ => go w tail acc
  go { state := State.initial 9 [] } lines []

def takeExpects : List String → List String × List String
  | [] => ([], [])
  | line :: rest =>
    if isExpect line then
      let (obs, tail) := takeExpects rest
      (line :: obs, tail)
    else ([], line :: rest)

partial def splitUnits : List String → List (List String)
  | [] => []
  | line :: rest =>
    if isExpect line then splitUnits rest
    else
      let (obs, tail) := takeExpects rest
      (line :: obs) :: splitUnits tail

def removeAt (n : Nat) (xs : List α) : List α :=
  xs.take n ++ xs.drop (n + 1)

partial def minimizeUnits (target : String) (fuel : Nat)
    (units : List (List String)) : List (List String) :=
  if fuel = 0 then units
  else
    let rec scan (seen : List (List String)) (rest : List (List String)) :
        Option (List (List String)) :=
      match rest with
      | [] => none
      | unit :: tail =>
        let candidate := seen.reverse ++ tail
        if replaySignature (candidate.flatten) = some target then some candidate
        else scan (seen ++ [unit]) tail
    match scan [] units with
    | some next => minimizeUnits target (fuel - 1) next
    | none => units

/-- A rejected command must replay as a grammar error rather than a silent
no-op. The minimizer keeps the last-observed signature and drops redundant
units; the self-test checks both properties on a redundant grant history. -/
def minimizeSelfTest : Bool :=
  let commands := ["grant 1 shell", "grant 1 copy", "grant 1 copy",
    "expect admitted 1 true"]
  let target := (replaySignature commands).getD ""
  let reduced := (minimizeUnits target 16 (splitUnits commands)).flatten
  replaySignature reduced = some target && reduced.length < commands.length

structure AclRun where
  name : String
  commands : List String
  signature : String
  actions : List String
  transitions : List String
deriving Repr

def observations (rng : Rng) (w : Replay.World) : List String × Rng :=
  let (peer, rng) := Rng.below rng 3
  let (capIndex, rng) := Rng.below rng 4
  let cap := match Cap.all[capIndex]? with | some c => c | none => .shell
  let allow := s!"expect allow {peer} {capName cap} {w.state.memory.allowsB peer cap}"
  let admitted := s!"expect admitted {peer} {w.state.memory.admittedB peer}"
  let stream :=
    match w.state.streams 0 with
    | some st => [s!"expect stream 0 {Replay.phaseName st.phase}"]
    | none => []
  let session :=
    match w.state.sessions 0 with
    | some session => [s!"expect session 0 {Replay.sessionPhaseName session.phase}"]
    | none => []
  ([allow, admitted] ++ stream ++ session, rng)

partial def aclGo (rng : Rng) (w : Replay.World) (n : Nat) (commands : List String)
    (transitions kinds : List String) :
    List String × List String × List String × Replay.World × Rng :=
  if n = 0 then (commands, transitions, kinds, w, rng)
  else
    let (command, rng) := aclCommandFor rng w
    let kind := commandKind command
    let kinds := if kinds.contains kind then kinds else kind :: kinds
    let key := s!"{kind}|{stateSignature w}"
    let transitions :=
      if transitions.contains key then transitions else key :: transitions
    match Replay.step w command with
    | .ok next =>
      let (obs, rng) := observations rng next
      aclGo rng next (n - 1) (commands ++ [command] ++ obs) transitions kinds
    | .error _ => aclGo rng w (n - 1) commands transitions kinds

def buildAclRun (rng : Rng) (steps : Nat) (name : String) : AclRun × Rng :=
  let (commands, transitions, kinds, w, rng) :=
    aclGo rng { state := State.initial 9 [] } steps [] [] []
  ({ name, commands, signature := stateSignature w, actions := kinds.reverse
     transitions }, rng)

def aclFuzzMain : IO Unit := do
  unless minimizeSelfTest do
    throw (IO.userError "acl-fuzz: minimizer self-test failed")
  IO.println "acl-fuzz: minimizer self-test ok"
  let seed ← getSeedEnv "PEERING_FUZZ_SEED" 0
  let count ← getNatEnv "PEERING_FUZZ_ACL_CASES" 18
  let steps ← getNatEnv "PEERING_FUZZ_ACL_STEPS" 20
  let modelPath :=
    match ← IO.getEnv "PEERING_FUZZ_ACL_MODEL" with
    | some path => path
    | none => "cases/acl-model.cases"
  let runtimePath :=
    match ← IO.getEnv "PEERING_FUZZ_ACL_RUNTIME" with
    | some path => path
    | none => "cases/acl-runtime.cases"
  let mut rng : Rng := { seed := UInt64.ofNat (seed + 104729) }
  let mut actions : List String := []
  let mut seenActions : List String := []
  let mut signatures : List String := []
  let mut transitions : List String := []
  let mut kept : Nat := 0
  let mut modelLines : List String := []
  let mut runtimeLines : List String := []
  for i in List.range count do
    let (run, next) := buildAclRun rng steps s!"acl_{seed}_{i}"
    rng := next
    seenActions := seenActions ++ run.actions.filter (fun a => !seenActions.contains a)
    let newAction := run.actions.any (fun action => !actions.contains action)
    let newSignature := !signatures.contains run.signature
    let newTransition := run.transitions.any (fun key => !transitions.contains key)
    if newAction || newSignature || newTransition then
      kept := kept + 1
      actions := actions ++ run.actions.filter (fun a => !actions.contains a)
      signatures := run.signature :: signatures
      transitions := transitions ++ run.transitions.filter (fun k => !transitions.contains k)
      modelLines := modelLines ++ ["case " ++ run.name] ++ run.commands ++ [""]
      runtimeLines := runtimeLines ++ ["case " ++ run.name] ++ run.commands ++ [""]
  IO.FS.writeFile modelPath (String.intercalate "\n" modelLines)
  IO.FS.writeFile runtimePath (String.intercalate "\n" runtimeLines)
  if kept == 0 then
    throw (IO.userError "acl-fuzz: no cases retained")
  let required := ["grant", "grantKeep", "grantLabel", "denyGrantLabel", "revoke",
    "revokeAll", "drop", "restart", "denyLoadCorrupt", "grantFail", "revokeFail",
    "dropFail", "denyGrant", "denyDrop", "aclChange", "connect", "disconnect",
    "grantFlood", "dropFlood", "startupSeeds", "denyStartupSeeds"]
  let missing := required.filter (fun action => !seenActions.contains action)
  if !missing.isEmpty then
    throw (IO.userError s!"acl-fuzz: action coverage missing {missing}")
  let metricsPath :=
    match ← IO.getEnv "PEERING_FUZZ_ACL_METRICS" with
    | some path => path
    | none => "cases/acl-fuzz.json"
  let actionsJson := String.intercalate "," (seenActions.map (fun action => "\"" ++ action ++ "\""))
  IO.FS.writeFile metricsPath
    ("{\"seed\":" ++ toString seed ++ ",\"generated\":" ++ toString count ++
     ",\"retained\":" ++ toString kept ++ ",\"steps\":" ++ toString steps ++
     ",\"transitions\":" ++ toString transitions.length ++
     ",\"minimizer_self_test\":true,\"actions\":[" ++ actionsJson ++ "]}\n")
  IO.println s!"acl-fuzz: seed={seed} generated={count} retained={kept} steps={steps} transitions={transitions.length}"

structure Candidate where
  name : String
  commands : List String
  signature : String
  actions : List String
deriving Repr

/-- Reduce a retained random case with the shared delta-debugger. The final
    state signature is the preservation target, and every retained expectation
    must still hold because `replaySignature` executes observations. The
    directed constructor seed is never passed through this path, so it stays
    verbatim. -/
def minimizeCandidate (candidate : Candidate) : Candidate :=
  let commands := (minimizeUnits candidate.signature 16 (splitUnits candidate.commands)).flatten
  let actions := commands.filterMap (fun line =>
    match (line.splitOn " ").filter (fun x => !x.isEmpty) with
    | command :: _ => some command
    | [] => none)
  { candidate with commands, actions }

def minimizeCandidateSelfTest : Bool :=
  let candidate : Candidate := {
    name := "minimize-fixture"
    commands := ["grant 1 shell", "grant 1 copy", "grant 1 copy",
      "expect admitted 1 true", "expect allow 1 copy true"]
    signature := (replaySignature ["grant 1 shell", "grant 1 copy", "grant 1 copy",
      "expect admitted 1 true", "expect allow 1 copy true"]).getD ""
    actions := ["grant", "grant", "grant", "expect", "expect"]
  }
  let reduced := minimizeCandidate candidate
  replaySignature reduced.commands = some reduced.signature &&
    reduced.commands.length < candidate.commands.length

partial def go (rng : Rng) (w : Replay.World) (n : Nat) (commands : List String) :
    List String × Replay.World × Rng :=
  if n = 0 then (commands, w, rng)
  else
    let (command, rng) := commandFor rng w
    match Replay.step w command with
    | .ok next =>
      let (obs, rng) := observations rng next
      go rng next (n - 1) (commands ++ [command] ++ obs)
    | .error _ => go rng w (n - 1) commands

def buildCandidate (rng : Rng) (steps : Nat) (name : String) : Candidate × Rng :=
  let (commands, w, rng) := go rng { state := State.initial 9 [] } steps []
  let actions := commands.filterMap (fun line =>
    match (line.splitOn " ").filter (fun x => !x.isEmpty) with
    | command :: _ => some command
    | [] => none)
  ({ name, commands, signature := stateSignature w, actions }, rng)

/-- Mutate a command while preserving the grammar. Capabilities, gates, targets,
    and block/admit actions flip; the caller re-observes the resulting history. -/
def mutateCommand (rng : Rng) (line : String) : String × Rng :=
  let parts := (line.splitOn " ").filter (fun x => !x.isEmpty)
  let (choice, rng) := Rng.below rng 6
  match parts with
  | ["grant", p, _] =>
    let (caps, rng) := randomCaps rng
    (s!"grant {p} {capsText caps}", rng)
  | ["revoke", p, _] =>
    let (caps, rng) := randomCaps rng
    (s!"revoke {p} {capsText caps}", rng)
  | ["drop", p] =>
    if choice % 2 == 0 then (s!"grant {p} shell,copy", rng) else (line, rng)
  | ["connect", slot, p, gate] =>
    let gate := match choice % 3 with | 0 => "none" | 1 => "telemetry" | _ => "machine"
    (s!"connect {slot} {p} {gate}", rng)
  | ["open", slot, conn, cap, target] =>
    let target := if target = "node" then "wrong" else "node"
    (s!"open {slot} {conn} {cap} {target}", rng)
  | ["start", slot] => (s!"denyStart {slot}", rng)
  | ["denyStart", slot] => (s!"start {slot}", rng)
  | _ => (line, rng)

/-- Replay a command list, dropping stale expectations and regenerating them
    from the resulting state. Rejected commands are omitted. -/
def normalize (rng : Rng) (commands : List String) : Candidate × Rng :=
  let rec go (rng : Rng) (w : Replay.World) (lines : List String) (acc : List String) :
      List String × Replay.World × Rng :=
    match lines with
    | [] => (acc, w, rng)
    | line :: rest =>
      let parts := (line.splitOn " ").filter (fun x => !x.isEmpty)
      match parts with
      | "expect" :: _ => go rng w rest acc
      | _ =>
        match Replay.step w line with
        | .ok next =>
          let (obs, rng) := observations rng next
          go rng next rest (acc ++ [line] ++ obs)
        | .error _ => go rng w rest acc
  let (commands, w, rng) := go rng { state := State.initial 9 [] } commands []
  let actions := commands.filterMap (fun line =>
    match (line.splitOn " ").filter (fun x => !x.isEmpty) with
    | command :: _ => some command
    | [] => none)
  ({ name := "mutated", commands, signature := stateSignature w, actions }, rng)

def writeCase (path : String) (candidate : Candidate) : IO Unit := do
  let lines := ["case " ++ candidate.name] ++ candidate.commands ++ [""]
  IO.FS.writeFile path (String.intercalate "\n" lines)

def fuzzMain : IO Unit := do
  unless coverageCommandsOk do
    throw (IO.userError "fuzz: directed constructor seed does not replay")
  unless minimizeCandidateSelfTest do
    throw (IO.userError "fuzz: retained-case minimizer self-test failed")
  let seed ← getSeedEnv "PEERING_FUZZ_SEED" 0
  let count ← getNatEnv "PEERING_FUZZ_CASES" 32
  let steps ← getNatEnv "PEERING_FUZZ_STEPS" 24
  let modelPath :=
    match ← IO.getEnv "PEERING_FUZZ_MODEL" with
    | some path => path
    | none => "cases/model.cases"
  let runtimePath :=
    match ← IO.getEnv "PEERING_FUZZ_RUNTIME" with
    | some path => path
    | none => "cases/generated.cases"
  let mut rng : Rng := { seed := UInt64.ofNat seed }
  let mut actions : List String := []
  let mut signatures : List String := []
  let mut transitions : List String := transitionKeys coverageCommands
  let mut kept : Nat := 0
  let coverageLines := ["case " ++ s!"coverage_{seed}"] ++ coverageCommands ++ [""]
  let mut modelLines : List String := coverageLines
  let mut runtimeLines : List String := coverageLines
  let mut last : Option Candidate := none
  for i in List.range count do
    let (base, next) := buildCandidate rng steps s!"fuzz_{seed}_{i}"
    let (candidate, next) ←
      match last with
      | some previous =>
        let (mutation, next) := Rng.below next 2
        if mutation == 0 then
          let (mutated, next) := normalize next (previous.commands.map (fun line =>
            let (line, _) := mutateCommand next line
            line))
          pure ({ mutated with name := s!"fuzz_{seed}_{i}" }, next)
        else pure (base, next)
      | none => pure (base, next)
    let candidate := minimizeCandidate candidate
    last := some candidate
    rng := next
    let candidateTransitions := transitionKeys candidate.commands
    let newAction := candidate.actions.any (fun action => !actions.contains action)
    let newSignature := !signatures.contains candidate.signature
    let newTransition := candidateTransitions.any (fun key => !transitions.contains key)
    if newAction || newSignature || newTransition then
      kept := kept + 1
      actions := actions ++ candidate.actions.filter (fun a => !actions.contains a)
      signatures := candidate.signature :: signatures
      transitions := transitions ++ candidateTransitions.filter (fun key => !transitions.contains key)
      modelLines := modelLines ++ ["case " ++ candidate.name] ++ candidate.commands ++ [""]
      runtimeLines := runtimeLines ++ ["case " ++ candidate.name] ++ candidate.commands ++ [""]
  IO.FS.writeFile modelPath (String.intercalate "\n" modelLines)
  IO.FS.writeFile runtimePath (String.intercalate "\n" runtimeLines)
  if kept == 0 then
    throw (IO.userError "fuzz: no cases retained")
  IO.println s!"fuzz: seed={seed} generated={count} retained={kept} steps={steps}"
  aclFuzzMain

end Fuzz

end Switchboard.Peering

def fuzzMainEntry : IO Unit := Switchboard.Peering.Fuzz.fuzzMain
