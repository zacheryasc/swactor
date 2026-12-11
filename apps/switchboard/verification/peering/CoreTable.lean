import BfsCorpus

set_option warningAsError true
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000

/-!
Export the total transition table for bounded core equivalence.

Unlike `BfsCorpus`, which exports only admitted edges, this table records one
row for every reachable state crossed with every event in the declared
alphabet: either `deny` or the canonical target state index. The Rust core
replays every row, so a denied event and a successful event are both checked.

The table is bounded by the same finite abstraction as `CheckBFS.run`: its
states are the reachable quotient, not arbitrary syntactic states. The Rust
core domain is peers <= 64 and caps <= 32; wider declarations are refused.
-/

namespace Switchboard.Peering

namespace BFS

def coreDomainOk (b : Bounds) : Bool :=
  b.peers ≤ 64 && b.caps ≤ 32

def writeCoreTable (path : System.FilePath) (b : Bounds)
    (exploration : Exploration) : IO Unit := do
  let states :=
    (exploration.visited.toList.map (fun (state, _) => (stateKey state, state))).mergeSort
      (fun left right => left.1 < right.1)
  let stateArray := states.toArray
  let indexRef ← IO.mkRef (∅ : Std.HashMap AbsState Nat)
  for i in List.range stateArray.size do
    match stateArray[i]? with
    | some (_, state) => indexRef.modify (fun index => index.insert state i)
    | none => throw (IO.userError "state index out of range")
  let index ← indexRef.get
  let events := eventsFor b
  IO.FS.withFile path .write (fun handle => do
    handle.putStrLn s!"# bounds={b.peers},{b.caps},{b.blocked},{b.conns},{b.sessions}"
    handle.putStrLn s!"states {stateArray.size}"
    handle.putStrLn s!"events {events.length}"
    handle.putStrLn s!"rows {stateArray.size * events.length}"
    for i in List.range stateArray.size do
      match stateArray[i]? with
      | some (key, _) => handle.putStrLn s!"state {i} {key}"
      | none => throw (IO.userError "state index out of range")
    for i in List.range stateArray.size do
      match stateArray[i]? with
      | none => throw (IO.userError "state index out of range")
      | some (_, state) =>
        for (event, k) in events.zipIdx do
          let rowHead := s!"row {i} {k} {eventKey event}"
          match state.step event with
          | none => handle.putStrLn s!"{rowHead} deny"
          | some next =>
            match index[next]? with
            | some target => handle.putStrLn s!"{rowHead} ok {target}"
            | none => throw (IO.userError "transition target missing from closure"))
  IO.println s!"core table: {path} states={stateArray.size} events={events.length} rows={stateArray.size * events.length}"

def coreTableMain : IO Unit := do
  let b ← boundsFromEnv
  unless coreDomainOk b do
    IO.eprintln s!"core table: bounds ({b.peers},{b.caps}) exceed the Rust core domain (peers <= 64, caps <= 32)"
    IO.Process.exit 1
  let maxStates ← getNatEnv "PEERING_BFS_MAX_STATES" 2000000
  let timeoutSec ← getNatEnv "PEERING_BFS_TIMEOUT" 600
  let exploration ← run b maxStates (timeoutSec * 1000)
  if !exploration.result.closure then
    IO.eprintln "core table: exploration incomplete; refusing to export a partial table"
    IO.Process.exit 1
  if exploration.result.failures != 0 then
    IO.eprintln "core table: invariant failures"
    IO.Process.exit 1
  let path :=
    match ← IO.getEnv "PEERING_CORE_TABLE" with
    | some path => path
    | none => "cases/core-table.tsv"
  writeCoreTable path b exploration

end BFS

end Switchboard.Peering
