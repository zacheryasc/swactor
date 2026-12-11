import Abstract
import Check

set_option warningAsError true
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000

namespace Switchboard.Peering

namespace BFS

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
  "{\"bounds\":{\"peers\":" ++ toString b.peers ++
  ",\"caps\":" ++ toString b.caps ++
  ",\"blocked\":" ++ toString b.blocked ++
  ",\"conns\":" ++ toString b.conns ++
  ",\"sessions\":" ++ toString b.sessions ++ "}," ++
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
  match ← IO.getEnv "PEERING_BFS_BOUNDS" with
  | none => pure {}
  | some text =>
    match Bounds.fromString? text with
    | some b => pure b
    | none => throw (IO.userError s!"invalid PEERING_BFS_BOUNDS: {text}")

partial def explore (b : Bounds) (declaredEvents : Nat) (maxStates : Nat)
    (deadlineMs : Nat) (startMs : Nat) (diffDepth : Nat)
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
  let current := queue.getD head (AbsState.empty b)
  let depth := visited.getD current 0
  let events := eventsFor b
  let mut queue := queue
  let mut visited := visited
  let mut edges := edges
  let mut failures := failures
  let mut maxDepth := maxDepth
  for event in events do
    match stepAbsDirect current event with
    | none => pure ()
    | some next =>
      edges := edges + 1
      if stepAbs current event != some next then
        failures := failures + 1
        IO.println s!"bfs step mismatch: {repr current} {repr event}"
      if !visited.contains next then
        visited := visited.insert next (depth + 1)
        queue := queue.push next
        if depth + 1 > maxDepth then maxDepth := depth + 1
        if !checkWF next then
          failures := failures + 1
          if failures ≤ 10 then
            IO.println s!"bfs invariant failure: depth={depth + 1} state={repr next} event={repr event}"
  explore b declaredEvents maxStates deadlineMs startMs diffDepth queue (head + 1)
    visited edges failures maxDepth

def run (b : Bounds) (maxStates deadlineMs : Nat) : IO Exploration := do
  let events := eventsFor b
  let start ← IO.monoMsNow
  let initials := Check.initialStates b
  let mut failures := 0
  for initial in initials do
    if !checkWF initial then
      failures := failures + 1
      IO.println "bfs initial state violates the invariant"
  let visited := initials.foldl (fun m s => m.insert s 0) (∅ : Std.HashMap AbsState Nat)
  let exploration ← explore b events.length maxStates deadlineMs start 0
    initials.toArray 0 visited 0 failures 0
  let result := exploration.result
  IO.println s!"bfs: bounds=({b.peers},{b.caps},{b.blocked},{b.conns},{b.sessions}) events={events.length} states={result.states} edges={result.edges} max_depth={result.maxDepth} failures={result.failures} closure={result.closure} elapsed_ms={result.elapsedMs}"
  let metricsPath := (← IO.getEnv "PEERING_BFS_METRICS").getD "cases/bfs-metrics.json"
  IO.FS.writeFile metricsPath (json result ++ "\n")
  pure exploration

/-- Every depth-checker reachable state must already be in the BFS closure. -/
def differential (b : Bounds) (depth : Nat) (exploration : Exploration) : IO Unit := do
  let missing ← IO.mkRef 0
  let checked ← IO.mkRef 0
  let rec walk (s : AbsState) (n : Nat) : IO Unit := do
    checked.modify (· + 1)
    unless exploration.visited.contains s do
      missing.modify (· + 1)
      if (← missing.get) ≤ 10 then
        IO.println s!"differential miss at depth {depth}: {repr s}"
    if n > 0 then
      for event in eventsFor b do
        match s.step event with
        | none => pure ()
        | some next => walk next (n - 1)
  for initial in Check.initialStates b do
    walk initial depth
  IO.println s!"differential: depth={depth} states={← checked.get} missing={← missing.get}"
  if (← missing.get) != 0 then
    IO.eprintln "differential: depth-checker state missing from BFS closure"
    IO.Process.exit 1

end BFS

def bfsMain : IO Unit := do
  let b ← BFS.boundsFromEnv
  let maxStates ← BFS.getNatEnv "PEERING_BFS_MAX_STATES" 2000000
  let timeoutSec ← BFS.getNatEnv "PEERING_BFS_TIMEOUT" 600
  let exploration ← BFS.run b maxStates (timeoutSec * 1000)
  let result := exploration.result
  match ← BFS.getNatEnv "PEERING_BFS_DIFF_DEPTH" 0 with
  | 0 => pure ()
  | depth => BFS.differential b depth exploration
  if !result.closure then
    IO.eprintln "bfs: exploration incomplete (state cap or timeout); refusing to report closure"
    IO.Process.exit 1
  if result.failures != 0 then
    IO.eprintln "bfs: invariant failures"
    IO.Process.exit 1

end Switchboard.Peering
