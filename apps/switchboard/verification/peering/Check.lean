import Abstract
import Invariants

set_option warningAsError true
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000

namespace Switchboard.Peering

namespace Check

def initialStates (b : Bounds) : List AbsState :=
  let empty := AbsState.empty b
  let granted :=
    match empty.step (.grant 1 1) with
    | some next => next
    | none => empty
  let connected :=
    match granted.step (.connect 0 1 0) with
    | some next => next
    | none => granted
  let streaming :=
    match connected.step (.openStream 0 0 0 true) with
    | some next => next
    | none => connected
  [empty, granted, connected, streaming]

def walk (b : Bounds) (depth : Nat) : IO (Nat × Nat) := do
  let alphabet := eventsFor b
  let states ← IO.mkRef 0
  let failures ← IO.mkRef 0
  let rec go (s : AbsState) (n : Nat) : IO Unit := do
    states.modify (· + 1)
    unless checkWF s do
      failures.modify (· + 1)
      if (← failures.get) ≤ 10 then
        IO.println s!"checkWF failure: {repr s}"
    if n > 0 then
      for event in alphabet do
        match s.step event with
        | none => pure ()
        | some next => go next (n - 1)
  for initial in initialStates b do
    unless checkWF initial do
      failures.modify (· + 1)
    go initial depth
  pure (← states.get, ← failures.get)

def run (b : Bounds) (depth : Nat) : IO Unit := do
  let (states, failures) ← walk b depth
  IO.println s!"check: bounds=({b.peers},{b.caps},{b.blocked},{b.conns},{b.sessions}) depth={depth} states={states} failures={failures}"
  if failures != 0 then
    IO.eprintln "check: invariant failures"
    IO.Process.exit 1

end Check

def checkMain : IO Unit := do
  let b ←
    match ← IO.getEnv "PEERING_BOUNDS" with
    | none => pure {}
    | some text =>
      match Bounds.fromString? text with
      | some b => pure b
      | none => throw (IO.userError s!"invalid PEERING_BOUNDS: {text}")
  let depth :=
    match ← IO.getEnv "PEERING_DEPTH" with
    | some text => text.toNat?.getD 4
    | none => 4
  Check.run b depth

end Switchboard.Peering
