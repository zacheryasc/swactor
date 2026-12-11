import CheckBFS

set_option warningAsError true
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000

/-!
Export every transition admitted by the finite BFS abstraction.

The corpus is deliberately a transition table, not a set of reachability
traces: a Rust replay can load the source canonical state, apply the event
through the production-backed adapter, and compare the full canonical result.
That makes every explored edge an independent oracle check.
-/

namespace Switchboard.Peering

namespace BFS

def boolText (value : Bool) : String :=
  if value then "1" else "0"

def stateKey (s : AbsState) : String :=
  let caps := String.intercalate "," (s.peerCaps.toList.map toString)
  let conns := String.intercalate "," (s.conns.toList.map fun
    | none => "-"
    | some conn => s!"{conn.peer}/{conn.gate}/{conn.baseline}/{boolText conn.isOpen}")
  let streams := String.intercalate "," (s.streams.toList.map fun
    | none => "-"
    | some st =>
      s!"{st.conn}/{st.cap}/{boolText st.targetOk}/{st.phase}/{boolText st.granted}")
  let sessions := String.intercalate "," (s.sessions.toList.map fun
    | none => "-"
    | some session =>
      s!"{session.peer}/{session.cap}/{session.phase}/{boolText session.granted}/" ++
      s!"{boolText session.sealed}/{boolText session.drained}")
  s!"{caps}|{s.peerPresent}|{s.blocked}|{s.seeds}|{conns}|{streams}|{sessions}"

def eventKey : AbsEvent → String
  | .grant p mask => s!"grant {p} {mask}"
  | .revoke p cap => s!"revoke {p} {cap}"
  | .drop p => s!"drop {p}"
  | .restart => "restart"
  | .connect slot p gate => s!"connect {slot} {p} {gate}"
  | .disconnect slot => s!"disconnect {slot}"
  | .openStream slot conn cap targetOk =>
    s!"open {slot} {conn} {cap} {if targetOk then "node" else "wrong"}"
  | .startStream slot => s!"start {slot}"
  | .effectStream slot => s!"effect {slot}"
  | .startSession slot p cap targetOk =>
    s!"startSession {slot} {p} {cap} {if targetOk then "node" else "wrong"}"
  | .effectSession slot => s!"effectSession {slot}"
  | .controlSession slot => s!"controlSession {slot}"
  | .cancelSession slot => s!"cancelSession {slot}"
  | .releaseSession slot => s!"releaseSession {slot}"
  | .aclChange => "aclChange"

/-- Deterministic export: states sorted by canonical key, edges grouped by
    source state in the same order. -/
def writeCorpus (path : System.FilePath) (b : Bounds) (exploration : Exploration) : IO Unit := do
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
  IO.FS.withFile path .write (fun handle => do
    handle.putStrLn s!"# bounds={b.peers},{b.caps},{b.blocked},{b.conns},{b.sessions}"
    handle.putStrLn s!"states {stateArray.size}"
    for i in List.range stateArray.size do
      match stateArray[i]? with
      | some (key, _) => handle.putStrLn s!"state {i} {key}"
      | none => throw (IO.userError "state index out of range")
    let mut edges := 0
    for i in List.range stateArray.size do
      match stateArray[i]? with
      | none => throw (IO.userError "state index out of range")
      | some (_, state) =>
      for event in eventsFor b do
        match state.step event with
        | none => pure ()
        | some next =>
          match index[next]? with
          | none => throw (IO.userError "transition target missing from closure")
          | some target =>
            edges := edges + 1
            handle.putStrLn s!"edge {i}|{eventKey event}|{target}"
    handle.putStrLn s!"edges {edges}")
  IO.println s!"bfs corpus: {path} states={stateArray.size}"

def corpusMain : IO Unit := do
  let b ← boundsFromEnv
  let maxStates ← getNatEnv "PEERING_BFS_MAX_STATES" 2000000
  let timeoutSec ← getNatEnv "PEERING_BFS_TIMEOUT" 600
  let exploration ← run b maxStates (timeoutSec * 1000)
  if !exploration.result.closure then
    IO.eprintln "bfs corpus: exploration incomplete; refusing to export a partial corpus"
    IO.Process.exit 1
  if exploration.result.failures != 0 then
    IO.eprintln "bfs corpus: invariant failures"
    IO.Process.exit 1
  let path :=
    match ← IO.getEnv "PEERING_BFS_CORPUS" with
    | some path => path
    | none => "cases/bfs-transitions.txt"
  writeCorpus path b exploration

end BFS

end Switchboard.Peering
