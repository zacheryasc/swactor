import Replay

set_option warningAsError true

/-!
Trace-conformance coverage gate. `Replay.step` accepts every command form used
by the shared corpus; this file checks that the corpus actually exercises each
`Spec.Event` constructor, including denial-only constructors such as
`loadCorrupt` and `releaseSession`.
-/

namespace Switchboard.Peering

namespace Conformance

/-- Every constructor of `Spec.Event`, in declaration order. -/
def allKinds : List String := [
  "grant", "revoke", "drop", "restart", "loadCorrupt",
  "connect", "disconnect", "openStream", "startStream", "effectStream",
  "startSession", "effectSession", "controlSession", "cancelSession",
  "releaseSession", "gossip", "snapshot", "announce", "resign", "tick",
  "aclChange", "nameRemember", "nameForget", "describe"
]

def command (line : String) : String :=
  match (line.splitOn " ").filter (fun part => !part.isEmpty) with
  | [] => ""
  | first :: _ => first

/-- Map a corpus command to the `Event` constructor it drives. Setup and
    observation commands return `none`. -/
def constructorOf (line : String) : Option String :=
  match command line with
  | "grant" | "label" => some "grant"
  | "revoke" => some "revoke"
  | "drop" => some "drop"
  | "restart" => some "restart"
  | "loadCorrupt" | "denyLoadCorrupt" => some "loadCorrupt"
  | "connect" | "denyConnect" => some "connect"
  | "disconnect" => some "disconnect"
  | "open" | "denyOpen" => some "openStream"
  | "start" | "denyStart" => some "startStream"
  | "effect" | "denyEffect" => some "effectStream"
  | "startSession" | "denyStartSession" => some "startSession"
  | "effectSession" => some "effectSession"
  | "controlSession" | "denyControlSession" => some "controlSession"
  | "cancelSession" => some "cancelSession"
  | "releaseSession" | "denyReleaseSession" => some "releaseSession"
  | "gossip" | "denyGossip" => some "gossip"
  | "snapshot" | "denySnapshot" => some "snapshot"
  | "announce" | "denyAnnounce" => some "announce"
  | "resign" | "denyResign" => some "resign"
  | "tick" => some "tick"
  | "aclChange" => some "aclChange"
  | "nameRemember" => some "nameRemember"
  | "nameForget" => some "nameForget"
  | "describe" | "denyDescribe" => some "describe"
  | _ => none

def conformanceMain : IO Unit := do
  let path :=
    match ← IO.getEnv "PEERING_CONFORMANCE" with
    | some path => path
    | none => "cases/conformance.cases"
  let count ← Replay.runFile path
  let text ← IO.FS.readFile path
  let mut seen : List String := []
  for raw in text.splitOn "\n" do
    let line := raw.trimAscii.toString
    if line.isEmpty || line.startsWith "#" || line.startsWith "case " then
      pure ()
    else
      match constructorOf line with
      | some kind =>
        if !seen.contains kind then
          seen := seen ++ [kind]
      | none =>
        if !(line.startsWith "expect " || line.startsWith "record ") then
          throw (IO.userError s!"conformance: unclassified command: {line}")
  let missing := allKinds.filter (fun kind => !seen.contains kind)
  if !missing.isEmpty then
    throw (IO.userError s!"conformance: missing event constructors: {missing}")
  IO.println s!"conformance: {count} cases, {allKinds.length} event constructors covered"

end Conformance

end Switchboard.Peering
