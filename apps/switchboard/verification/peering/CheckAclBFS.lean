import AclQuotient

set_option warningAsError true
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000

namespace Switchboard.Peering

namespace AclBFS

structure Result where
  states : Nat
  edges : Nat
  maxDepth : Nat
  failures : Nat
  closure : Bool
  elapsedMs : Nat
  bounds : AclBounds
  eventCount : Nat
  initialStates : Nat
deriving Repr

structure Exploration where
  result : Result
  visited : Std.HashMap AclState Nat

def json (r : Result) : String :=
  let b := r.bounds
  "{\"bounds\":{\"peers\":" ++ toString b.peers ++
  ",\"caps\":" ++ toString b.caps ++
  ",\"blocked\":" ++ toString b.blocked ++
  ",\"seeds\":" ++ toString b.seeds ++
  ",\"conns\":" ++ toString b.conns ++ "}," ++
  "\"states\":" ++ toString r.states ++
  ",\"edges\":" ++ toString r.edges ++
  ",\"max_depth\":" ++ toString r.maxDepth ++
  ",\"failures\":" ++ toString r.failures ++
  ",\"closure\":" ++ toString r.closure ++
  ",\"elapsed_ms\":" ++ toString r.elapsedMs ++
  ",\"events\":" ++ toString r.eventCount ++
  ",\"initial_states\":" ++ toString r.initialStates ++ "}"

def getNatEnv (name : String) (fallback : Nat) : IO Nat := do
  match ← IO.getEnv name with
  | some value => pure (value.toNat?.getD fallback)
  | none => pure fallback

def boundsFromEnv : IO AclBounds := do
  match ← IO.getEnv "PEERING_ACL_BOUNDS" with
  | none => pure {}
  | some text =>
    match AclBounds.fromString? text with
    | some b => pure b
    | none => throw (IO.userError s!"invalid PEERING_ACL_BOUNDS: {text}")

partial def explore (b : AclBounds) (declaredEvents : Nat) (maxStates : Nat)
    (deadlineMs : Nat) (startMs : Nat)
    (queue : Array AclState) (head : Nat)
    (visited : Std.HashMap AclState Nat) (edges failures maxDepth : Nat) :
    IO Exploration := do
  let now ← IO.monoMsNow
  let overTime := deadlineMs != 0 && now - startMs ≥ deadlineMs
  let overStates := maxStates != 0 && visited.size > maxStates
  if head ≥ queue.size || overTime || overStates then
    let result : Result :=
      { states := visited.size, edges := edges, maxDepth := maxDepth
        failures := failures, closure := head ≥ queue.size && !overTime && !overStates
        elapsedMs := now - startMs, bounds := b, eventCount := declaredEvents
        initialStates := 0 }
    return { result := result, visited := visited }
  let current := queue.getD head (AclState.empty b)
  let depth := visited.getD current 0
  let events := eventsFor b
  let mut queue := queue
  let mut visited := visited
  let mut edges := edges
  let mut failures := failures
  let mut maxDepth := maxDepth
  for event in events do
    match current.step b event with
    | none => pure ()
    | some next =>
      edges := edges + 1
      if !visited.contains next then
        visited := visited.insert next (depth + 1)
        queue := queue.push next
        if depth + 1 > maxDepth then maxDepth := depth + 1
        if !checkWF b next then
          failures := failures + 1
          if failures ≤ 10 then
            IO.println s!"acl-bfs invariant failure: depth={depth + 1} state={repr next} event={repr event}"
  explore b declaredEvents maxStates deadlineMs startMs queue (head + 1)
    visited edges failures maxDepth

def run (b : AclBounds) (maxStates deadlineMs : Nat) : IO Exploration := do
  let events := eventsFor b
  let start ← IO.monoMsNow
  let initials := initialStates b
  let mut failures := 0
  for initial in initials do
    if !checkWF b initial then
      failures := failures + 1
      IO.println s!"acl-bfs initial state violates the invariant: {repr initial}"
  let visited := initials.foldl (fun m s => m.insert s 0) (∅ : Std.HashMap AclState Nat)
  let exploration ← explore b events.length maxStates deadlineMs start
    initials.toArray 0 visited 0 failures 0
  let result := { exploration.result with initialStates := initials.length }
  IO.println s!"acl-bfs: bounds=({b.peers},{b.caps},{b.blocked},{b.seeds},{b.conns}) events={events.length} initial_states={initials.length} states={result.states} edges={result.edges} max_depth={result.maxDepth} failures={result.failures} closure={result.closure} elapsed_ms={result.elapsedMs}"
  let path :=
    match ← IO.getEnv "PEERING_ACL_METRICS" with
    | some path => path
    | none => "cases/acl-bfs-metrics.json"
  IO.FS.writeFile path (json result ++ "\n")
  pure exploration

/-- Every depth-checker reachable state must already be in the BFS closure. -/
def differential (b : AclBounds) (depth : Nat) (exploration : Exploration) : IO Unit := do
  let missing ← IO.mkRef 0
  let checked ← IO.mkRef 0
  let rec walk (s : AclState) (n : Nat) : IO Unit := do
    checked.modify (· + 1)
    unless exploration.visited.contains s do
      missing.modify (· + 1)
      if (← missing.get) ≤ 10 then
        IO.println s!"acl differential miss at depth {depth}: {repr s}"
    if n > 0 then
      for event in eventsFor b do
        match s.step b event with
        | none => pure ()
        | some next => walk next (n - 1)
  for initial in initialStates b do
    walk initial depth
  IO.println s!"acl differential: depth={depth} states={← checked.get} missing={← missing.get}"
  if (← missing.get) != 0 then
    IO.eprintln "acl differential: depth-checker state missing from BFS closure"
    IO.Process.exit 1

end AclBFS

def aclBfsMain : IO Unit := do
  let b ← AclBFS.boundsFromEnv
  let maxStates ← AclBFS.getNatEnv "PEERING_ACL_MAX_STATES" 2000000
  let timeoutSec ← AclBFS.getNatEnv "PEERING_ACL_TIMEOUT" 600
  let exploration ← AclBFS.run b maxStates (timeoutSec * 1000)
  let result := exploration.result
  match ← AclBFS.getNatEnv "PEERING_ACL_DIFF_DEPTH" 0 with
  | 0 => pure ()
  | depth => AclBFS.differential b depth exploration
  if !result.closure then
    IO.eprintln "acl-bfs: exploration incomplete (state cap or timeout); refusing to report closure"
    IO.Process.exit 1
  if result.failures != 0 then
    IO.eprintln "acl-bfs: invariant failures"
    IO.Process.exit 1

end Switchboard.Peering
