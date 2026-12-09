import Abstract
import Check
import Discipline

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

/-!
Breadth-first closure of the finite abstract transition system.

Unlike `Check.lean`, this checker terminates on a fixed point of the reachable
state set rather than on a depth bound.  It reports `closure=false` and exits
non-zero on a state cap or timeout, so a partial exploration can never be
mistaken for a complete one.
-/

namespace ActorCore

namespace BFS

def emptyState : State :=
  { endpoints := fun _ => none
    tracked := fun _ => none
    nextAddr := 0
    nextOcc := 0 }

def emptyAbs (b : Bounds) : AbsState :=
  { endpoints := Array.replicate b.maxAddrs (none : Option Endpoint)
    tracked := Array.replicate b.maxOccs (none : Option Tracked)
    nextAddr := 0
    nextOcc := 0 }

structure Result where
  states : Nat
  edges : Nat
  maxDepth : Nat
  failures : Nat
  closure : Bool
  elapsedMs : Nat
  bounds : Bounds
  eventCount : Nat
deriving Repr

structure Exploration where
  result : Result
  visited : Std.HashMap AbsState Nat

def json (r : Result) : String :=
  let b := r.bounds
  "{\"bounds\":{\"addrs\":" ++ toString b.maxAddrs ++
  ",\"occs\":" ++ toString b.maxOccs ++
  ",\"tags\":" ++ toString b.maxTag ++
  ",\"values\":" ++ toString b.maxValue ++
  ",\"locals\":" ++ toString b.maxLocal ++ "}," ++
  "\"states\":" ++ toString r.states ++
  ",\"edges\":" ++ toString r.edges ++
  ",\"max_depth\":" ++ toString r.maxDepth ++
  ",\"failures\":" ++ toString r.failures ++
  ",\"closure\":" ++ toString r.closure ++
  ",\"elapsed_ms\":" ++ toString r.elapsedMs ++
  ",\"events\":" ++ toString r.eventCount ++ "}"

def getNatEnv (name : String) (fallback : Nat) : IO Nat := do
  match ← IO.getEnv name with
  | some value => pure (value.toNat?.getD fallback)
  | none => pure fallback

def boundsFromEnv : IO Bounds := do
  match ← IO.getEnv "ACTOR_CORE_BFS_BOUNDS" with
  | none => pure {}
  | some text =>
    match Bounds.fromString? text with
    | some b => pure b
    | none => throw (IO.userError s!"invalid ACTOR_CORE_BFS_BOUNDS: {text}")

partial def explore (b : Bounds) (declaredEvents : Nat) (maxStates : Nat)
    (deadlineMs : Nat) (startMs : Nat) (verifySteps fullAlphabet : Bool)
    (queue : Array AbsState) (head : Nat)
    (visited : Std.HashMap AbsState Nat) (edges failures maxDepth : Nat) :
    IO Exploration := do
  let now ← IO.monoMsNow
  let overTime := deadlineMs != 0 && now - startMs ≥ deadlineMs
  let overStates := maxStates != 0 && visited.size > maxStates
  if head ≥ queue.size || overTime || overStates then
    let result : Result :=
      { states := visited.size, edges := edges, maxDepth := maxDepth
        failures := failures, closure := head ≥ queue.size && !overTime && !overStates
        elapsedMs := now - startMs, bounds := b, eventCount := declaredEvents }
    return { result := result, visited := visited }
  let current := queue.getD head (emptyAbs b)
  let depth := visited.getD current 0
  let events := if fullAlphabet then eventsFor b else candidateEvents b current
  let mut queue := queue
  let mut visited := visited
  let mut edges := edges
  let mut failures := failures
  let mut maxDepth := maxDepth
  for event in events do
    match stepAbsDirect b current event with
    | none =>
      if verifySteps then
        match stepAbs b current event with
        | none => pure ()
        | some _ =>
          failures := failures + 1
          IO.println s!"bfs step mismatch (direct none, spec some): {repr event}"
    | some next =>
      edges := edges + 1
      if verifySteps && stepAbs b current event != some next then
        failures := failures + 1
        IO.println s!"bfs step mismatch: state={repr current} event={repr event}" 
      if !visited.contains next then
        visited := visited.insert next (depth + 1)
        queue := queue.push next
        if depth + 1 > maxDepth then maxDepth := depth + 1
        if !AbsWF.checkWF b (toState b next) then
          failures := failures + 1
          if failures ≤ 10 then
            IO.println s!"bfs invariant failure: depth={depth + 1} state={repr next} event={repr event}"
        if !checkDiscipline (toState b next) then
          failures := failures + 1
          if failures ≤ 10 then
            IO.println s!"bfs discipline failure: depth={depth + 1} state={repr next} event={repr event}"
  explore b declaredEvents maxStates deadlineMs startMs verifySteps fullAlphabet queue (head + 1) visited edges failures maxDepth

def run (b : Bounds) (maxStates deadlineMs : Nat) : IO Exploration := do
  let events := eventsFor b
  let verifySteps := (← IO.getEnv "ACTOR_CORE_BFS_VERIFY_STEPS").isSome
  let fullAlphabet := (← IO.getEnv "ACTOR_CORE_BFS_FULL_ALPHABET").isSome
  let start ← IO.monoMsNow
  let allInitials := initialStates.map (ofState b)
  let initials := allInitials.filter (fun s => repB b s)
  let mut failures := 0
  if initials.length != allInitials.length then
    IO.eprintln "bfs: a declared initial state is outside the bounds; refusing partial-seed exploration"
    IO.Process.exit 1
  for initial in initials do
    if !AbsWF.checkWF b (toState b initial) then
      IO.println "bfs initial state violates the finite invariant"
      failures := failures + 1
    if !checkDiscipline (toState b initial) then
      IO.println "bfs initial state violates the in-flight discipline"
      failures := failures + 1
  let visited := initials.foldl (fun m s => m.insert s 0) (∅ : Std.HashMap AbsState Nat)
  let exploration ← explore b events.length maxStates deadlineMs start verifySteps
    fullAlphabet initials.toArray 0 visited 0 failures 0
  let result := exploration.result
  IO.println s!"bfs: bounds=({b.maxAddrs},{b.maxOccs},{b.maxTag},{b.maxValue},{b.maxLocal}) events={events.length} states={result.states} edges={result.edges} max_depth={result.maxDepth} failures={result.failures} closure={result.closure} elapsed_ms={result.elapsedMs}"
  IO.FS.writeFile "cases/bfs-metrics.json" (json result ++ "\n")
  pure exploration

def differential (b : Bounds) (depth : Nat) (exploration : Exploration) : IO Unit := do
  let checked ← IO.mkRef 0
  let missing ← IO.mkRef 0
  walkStates depth (fun state => do
    let abstracted := ofState b state
    if repB b abstracted then
      checked.modify (· + 1)
      if !exploration.visited.contains abstracted then
        missing.modify (· + 1)
        let count ← missing.get
        if count ≤ 10 then
          IO.println s!"differential miss at depth {depth}")
  let checkedCount ← checked.get
  let missingCount ← missing.get
  IO.println s!"differential: depth={depth} states={checkedCount} missing={missingCount}"
  if missingCount != 0 then
    IO.eprintln "differential: depth-checker state missing from BFS closure"
    IO.Process.exit 1

end BFS

def bfsMain : IO Unit := do
  let b ← BFS.boundsFromEnv
  let maxStates ← BFS.getNatEnv "ACTOR_CORE_BFS_MAX_STATES" 200000
  let timeoutSec ← BFS.getNatEnv "ACTOR_CORE_BFS_TIMEOUT" 120
  let exploration ← BFS.run b maxStates (timeoutSec * 1000)
  let result := exploration.result
  match ← BFS.getNatEnv "ACTOR_CORE_BFS_DIFF_DEPTH" 0 with
  | 0 => pure ()
  | depth => BFS.differential b depth exploration
  if !result.closure then
    IO.eprintln "bfs: exploration incomplete (state cap or timeout); refusing to report closure"
    IO.Process.exit 1
  if result.failures != 0 then
    IO.eprintln "bfs: invariant failures"
    IO.Process.exit 1

end ActorCore

