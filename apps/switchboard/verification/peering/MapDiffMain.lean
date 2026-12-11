import Replay

set_option warningAsError true

open Switchboard.Peering

/-- Differential record-map oracle. Reads `PEERING_DIFF_CASES`, replays each
    case through the executable model, and prints the canonical full map. The
    Rust peer-map test compares this stdout against `PeerRecordStore`. -/
def main : IO Unit := do
  let path := (← IO.getEnv "PEERING_DIFF_CASES").getD "cases/diff.cases"
  let text ← IO.FS.readFile path
  let cases := Replay.parseCases (text.splitOn "\n")
  for c in cases do
    let mut world : Replay.World := { state := State.initial 0 [] }
    for command in c.commands do
      match Replay.step world command with
      | .ok next => world := next
      | .error message => throw (IO.userError s!"{c.name}: {command}: {message}")
    IO.println s!"{c.name}\t{Replay.recordMapText world.state.records}"
