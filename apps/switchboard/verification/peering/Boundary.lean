import Bounds
import Labels

set_option warningAsError true
set_option linter.unusedVariables false

/-!
Ceiling and ceiling+1 checks for model-only bounds. Runtime ceilings are
checked by `tests/peering_boundaries.rs`; this file keeps the normative model
constants from drifting away from the boundary matrix.
-/

namespace Switchboard.Peering

namespace Boundary

def recordAt (n : Nat) : Record :=
  { node := n + 1, revision := 1, tie := 0, valid := true }

def checks : List (String × Bool) :=
  [ ("snapshot records 256", snapshotAllowed (List.replicate 256 (recordAt 0)) 65536),
    ("snapshot records 257", !snapshotAllowed (List.replicate 257 (recordAt 0)) 65536),
    ("snapshot bytes 65535", snapshotAllowed [] 65535),
    ("snapshot bytes 65536", snapshotAllowed [] 65536),
    ("snapshot bytes 65537", !snapshotAllowed [] 65537),
    ("gossip rate 63", rateAllowed 63 0),
    ("gossip rate 64", rateAllowed 64 0),
    ("gossip rate 65", !rateAllowed 65 0),
    ("gossip cumulative 64", rateAllowed 1 63),
    ("gossip cumulative 65", !rateAllowed 1 64),
]

def labelChecks : List (String × Bool) :=
  Labels.explicit.map (fun (text, expected) =>
    (text, labelValidB (some text) == expected))

def boundaryMain : IO Unit := do
  let mut failures := 0
  let mut count := 0
  for (name, ok) in checks ++ labelChecks do
    count := count + 1
    if !ok then
      failures := failures + 1
      IO.eprintln s!"boundary: {name} failed"
  if failures != 0 then
    IO.Process.exit 1
  IO.println s!"boundary: {count} ceiling checks passed"

end Boundary

end Switchboard.Peering
