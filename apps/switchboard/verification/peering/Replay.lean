import Spec
import Invariants

set_option warningAsError true
set_option linter.unusedVariables false
set_option maxHeartbeats 1000000

namespace Switchboard.Peering

namespace Replay

structure World where
  state : State
deriving Inhabited

def nat? (text : String) : Except String Nat :=
  match text.toNat? with
  | some n => .ok n
  | none => .error s!"invalid number: {text}"

def cap? (text : String) : Except String Cap :=
  match Cap.parse? text with
  | some cap => .ok cap
  | none => .error s!"invalid capability: {text}"

def bool? (text : String) : Except String Bool :=
  if text = "true" then .ok true
  else if text = "false" then .ok false
  else .error s!"invalid boolean: {text}"

def outcome? (text : String) : Except String CommitOutcome :=
  match text with
  | "before" => .ok .failBeforeRename
  | "after" => .ok .failAfterRename
  | "success" => .ok .success
  | other => .error s!"invalid commit outcome: {other}"

def caps? (text : String) : Except String (List Cap) :=
  if text = "-" || text = "none" then .ok []
  else
    let parts := text.splitOn ","
    let rec go (parts : List String) (acc : List Cap) : Except String (List Cap) :=
      match parts with
      | [] => .ok acc.reverse
      | part :: rest => do
        let cap ← cap? part
        go rest (cap :: acc)
    go parts []


def phaseName : StreamPhase → String
  | .open => "open"
  | .active => "active"
  | .cancelled => "cancelled"
  | .done => "done"

def sessionPhaseName : SessionPhase → String
  | .fresh => "fresh"
  | .live => "live"
  | .closing => "closing"
  | .released => "released"
  | .cancelled => "cancelled"

def recordText (r : Record) : String :=
  s!"{r.node}:{r.revision}:{r.tie}:{r.valid}"

/-- Canonical full record-map text. Order is numeric node order; the complete
    tie-break value is included so equal-revision merges are observable. -/
def recordMapText (m : RecordMap.MapState) : String :=
  String.intercalate ";" ((List.mergeSort m.nodes (fun a b => a ≤ b)).filterMap (fun n =>
    match m.entries n with
    | none => none
    | some record => some (recordText record)))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

def hex (n : Nat) : String :=
  if n < 16 then String.ofList [hexDigit n]
  else hex (n / 16) ++ String.ofList [hexDigit (n % 16)]

def escape (text : String) : String :=
  String.join (text.toList.map (fun c =>
    if c.isAlphanum || c = '_' || c = '-' then c.toString
    else "%" ++ hex c.toNat))

def capsText (caps : List Cap) : String :=
  String.intercalate "," ((Cap.all.filter (fun c => c ∈ caps)).map Cap.name)

def labelText : Option String → String
  | none => "-"
  | some label => escape label

def sortedNats (xs : List Nat) : String :=
  String.intercalate "," ((List.mergeSort xs (fun a b => a ≤ b)).map toString)

def aclText (a : Acl) : String :=
  let peers := (List.mergeSort a.peers (fun x y => x ≤ y)).map (fun p =>
    s!"{p}:{capsText (a.caps p)}:{labelText (a.labels p)}")
  s!"{a.node}:{String.intercalate "," peers}:{sortedNats a.blocked}:{sortedNats a.seeds}"

def diskText : Option Acl → String
  | none => "none"
  | some a => s!"acl({aclText a})"

def connsText (w : World) : String :=
  String.intercalate "," ((List.range 8).filterMap (fun slot =>
    match w.state.conns slot with
    | none => none
    | some conn =>
      let gate := match conn.gateCap with
        | none => "-"
        | some cap => Cap.name cap
      some s!"{slot}:{conn.peer}:{gate}:{conn.isOpen}"))

def streamsText (w : World) : String :=
  String.intercalate "," ((List.range 8).filterMap (fun slot =>
    match w.state.streams slot with
    | none => none
    | some st => some s!"{slot}:{st.conn}:{st.peer}:{Cap.name st.cap}:{st.target}:{phaseName st.phase}:{st.granted}"))

def sessionsText (w : World) : String :=
  String.intercalate "," ((List.range 8).filterMap (fun slot =>
    match w.state.sessions slot with
    | none => none
    | some session => some s!"{slot}:{session.peer}:{Cap.name session.cap}:{session.target}:{sessionPhaseName session.phase}:{session.granted}:{session.sealed}:{session.boundary}"))

def recordsText (w : World) : String :=
  String.intercalate "," ((List.mergeSort w.state.records.nodes (fun a b => a ≤ b)).filterMap (fun node =>
    match w.state.records.entries node with
    | none => none
    | some record => some s!"{record.node}:{record.revision}:{record.valid}"))

def rateText (w : World) : String :=
  String.intercalate "," ((List.range 9).filterMap (fun p =>
    let value := w.state.rate p
    if value = 0 then none else some s!"{p}:{value}"))

def namesText (w : World) (names : List String) : String :=
  let unique := names.foldl (fun acc name => if acc.contains name then acc else acc ++ [name]) []
  String.intercalate "," ((List.mergeSort unique (fun a b => a ≤ b)).filterMap (fun name =>
    match w.state.names name with
    | none => none
    | some p => some s!"{escape name}:{p}"))

def canonical (w : World) (names : List String) : String :=
  let a := w.state.memory
  s!"node={a.node};disk={diskText w.state.disk};peers={String.intercalate "," ((List.mergeSort a.peers (fun x y => x ≤ y)).map (fun p => s!"{p}:{capsText (a.caps p)}:{labelText (a.labels p)}"))};blocked={sortedNats a.blocked};seeds={sortedNats a.seeds};admission=[{sortedNats w.state.admission.admitted.eraseDups}];conns=[{connsText w}];streams=[{streamsText w}];sessions=[{sessionsText w}];records=[{recordsText w}];rate=[{rateText w}];names=[{namesText w names}]"

def apply (w : World) (event : Event) : Except String World :=
  match step? w.state event with
  | some state => .ok { state := state }
  | none => .error "event rejected by the model"

def expect (w : World) (line : String) : Except String World :=
  match (line.splitOn " ").filter (fun x => !x.isEmpty) with
  | ["allow", p, c, expected] => do
    let p ← nat? p
    let c ← cap? c
    let expected ← bool? expected
    if w.state.memory.allowsB p c == expected then .ok w
    else .error s!"allow {p} {Cap.name c}: expected {expected}"
  | ["admitted", p, expected] => do
    let p ← nat? p
    let expected ← bool? expected
    if w.state.memory.admittedB p == expected then .ok w
    else .error s!"admitted {p}: expected {expected}"
  | ["stream", slot, expected] => do
    let slot ← nat? slot
    match w.state.streams slot with
    | none => .error "missing stream"
    | some st =>
      if phaseName st.phase == expected then .ok w
      else .error s!"stream {slot}: expected {expected}, got {phaseName st.phase}"
  | ["stream_granted", slot, expected] => do
    let slot ← nat? slot
    let expected ← bool? expected
    match w.state.streams slot with
    | none => .error "missing stream"
    | some st =>
      if st.granted == expected then .ok w
      else .error s!"stream {slot} granted mismatch"
  | ["session", slot, expected] => do
    let slot ← nat? slot
    match w.state.sessions slot with
    | none => .error "missing session"
    | some session =>
      if sessionPhaseName session.phase == expected then .ok w
      else .error s!"session {slot}: expected {expected}"
  | ["session_granted", slot, expected] => do
    let slot ← nat? slot
    let expected ← bool? expected
    match w.state.sessions slot with
    | none => .error "missing session"
    | some session =>
      if session.granted == expected then .ok w
      else .error s!"session {slot} granted mismatch"
  | ["revision", p, expected] => do
    let p ← nat? p
    let expected ← nat? expected
    match w.state.records.entries p with
    | none => .error s!"missing record for {p}"
    | some record =>
      if record.revision == expected then .ok w
      else .error s!"revision {p}: expected {expected}, got {record.revision}"
  | ["records", expected] => do
    let expected ← nat? expected
    if w.state.records.nodes.length == expected then .ok w
    else .error s!"records: expected {expected}, got {w.state.records.nodes.length}"
  | ["record", p, revision, tie, valid] => do
    let p ← nat? p
    let revision ← nat? revision
    let tie ← nat? tie
    let valid ← bool? valid
    match w.state.records.entries p with
    | none => .error s!"missing exact record for {p}"
    | some record =>
      if record.revision == revision && record.tie == tie && record.valid == valid then .ok w
      else .error s!"record {p}: expected {revision}/{tie}/{valid}, got {record.revision}/{record.tie}/{record.valid}"
  | ["map", expected] =>
    let actual := recordMapText w.state.records
    if actual == expected then .ok w
    else .error s!"record map: expected {expected}, got {actual}"
  | ["acl", expected] =>
    let actual := aclText w.state.memory
    if actual == expected then .ok w
    else .error s!"acl: expected {expected}, got {actual}"
  | ["authorize", p, gate, expected] => do
    let p ← nat? p
    let gate :=
      if gate = "-" || gate = "none" then none
      else match Cap.parse? gate with | some cap => some cap | none => none
    let expected ← bool? expected
    if admittedConn w.state.memory p gate == expected then .ok w
    else .error s!"authorize {p}: expected {expected}"
  | ["conn", slot, expected] => do
    let slot ← nat? slot
    let expected ← bool? expected
    match w.state.conns slot with
    | none => .error "missing connection"
    | some conn =>
      if conn.isOpen == expected then .ok w
      else .error s!"conn {slot}: expected open={expected}"
  | ["rate", p, expected] => do
    let p ← nat? p
    let expected ← nat? expected
    if w.state.rate p == expected then .ok w
    else .error s!"rate {p}: expected {expected}, got {w.state.rate p}"
  | ["name", name, expected] => do
    let actual := w.state.names name
    if expected = "-" then
      match actual with
      | none => .ok w
      | some p => .error s!"name {name}: expected unbound, got {p}"
    else do
      let p ← nat? expected
      if actual = some p then .ok w
      else .error s!"name {name}: expected {p}"
  | _ => .error s!"invalid expectation: {line}"

def step (w : World) (line : String) : Except String World :=
  let parts := (line.splitOn " ").filter (fun x => !x.isEmpty)
  match parts with
  | ["grant", p, caps] => do
    let p ← nat? p
    let caps ← caps? caps
    apply w (.grant p (some caps) none .success)
  | ["grantKeep", p] => do
    let p ← nat? p
    apply w (.grant p none none .success)
  | ["grantLabel", p, caps, label] => do
    let p ← nat? p
    let caps ← caps? caps
    apply w (.grant p (some caps) (some label) .success)
  | ["label", p, label] => do
    let p ← nat? p
    apply w (.grant p none (some label) .success)
  | ["denyGrant", p, caps] => do
    let p ← nat? p
    let caps ← caps? caps
    match step? w.state (.grant p (some caps) none .success) with
    | none => .ok w
    | some _ => .error "grant unexpectedly accepted"
  | ["denyGrantKeep", p] => do
    let p ← nat? p
    match step? w.state (.grant p none none .success) with
    | none => .ok w
    | some _ => .error "grant unexpectedly accepted"
  | ["denyGrantLabel", p, caps, label] => do
    let p ← nat? p
    let caps ← caps? caps
    match step? w.state (.grant p (some caps) (some label) .success) with
    | none => .ok w
    | some _ => .error "grant unexpectedly accepted"
  | ["grantFail", p, caps, outcome] => do
    let p ← nat? p
    let caps ← caps? caps
    let outcome ← outcome? outcome
    apply w (.grant p (some caps) none outcome)
  | ["grantKeepFail", p, outcome] => do
    let p ← nat? p
    let outcome ← outcome? outcome
    apply w (.grant p none none outcome)
  | ["grantLabelFail", p, caps, label, outcome] => do
    let p ← nat? p
    let caps ← caps? caps
    let outcome ← outcome? outcome
    apply w (.grant p (some caps) (some label) outcome)
  | ["revokeFail", p, caps, outcome] => do
    let p ← nat? p
    let caps ← caps? caps
    let outcome ← outcome? outcome
    apply w (.revoke p (some caps) outcome)
  | ["revokeAllFail", p, outcome] => do
    let p ← nat? p
    let outcome ← outcome? outcome
    apply w (.revoke p none outcome)
  | ["dropFail", p, outcome] => do
    let p ← nat? p
    let outcome ← outcome? outcome
    apply w (.drop p outcome)
  | ["revoke", p, caps] => do
    let p ← nat? p
    let caps ← caps? caps
    apply w (.revoke p (some caps) .success)
  | ["revokeAll", p] => do
    let p ← nat? p
    apply w (.revoke p none .success)
  | ["denyRevoke", p, caps] => do
    let p ← nat? p
    let caps ← caps? caps
    match step? w.state (.revoke p (some caps) .success) with
    | none => .ok w
    | some _ => .error "revoke unexpectedly accepted"
  | ["denyRevokeAll", p] => do
    let p ← nat? p
    match step? w.state (.revoke p none .success) with
    | none => .ok w
    | some _ => .error "revoke unexpectedly accepted"
  | ["drop", p] => do
    let p ← nat? p
    apply w (.drop p .success)
  | ["denyDrop", p] => do
    let p ← nat? p
    match step? w.state (.drop p .success) with
    | none => .ok w
    | some _ => .error "drop unexpectedly accepted"
  | ["connect", slot, p, gate] => do
    let slot ← nat? slot
    let p ← nat? p
    let gate :=
      if gate = "none" then none
      else match Cap.parse? gate with | some cap => some cap | none => none
    apply w (.connect slot p gate)
  | ["disconnect", slot] => do
    let slot ← nat? slot
    apply w (.disconnect slot)
  | ["open", slot, conn, cap, target] => do
    let slot ← nat? slot
    let conn ← nat? conn
    let cap ← cap? cap
    let target := if target = "node" then w.state.memory.node else 999
    apply w (.openStream slot conn cap target)
  | ["denyOpen", slot, conn, cap, target] => do
    let slot ← nat? slot
    let conn ← nat? conn
    let cap ← cap? cap
    let target := if target = "node" then w.state.memory.node else 999
    match step? w.state (.openStream slot conn cap target) with
    | none => .ok w
    | some _ => .error "stream open unexpectedly accepted"
  | ["start", slot] => do
    let slot ← nat? slot
    apply w (.startStream slot)
  | ["denyStart", slot] => do
    let slot ← nat? slot
    match step? w.state (.startStream slot) with
    | none => .ok w
    | some _ => .error "stream start unexpectedly accepted"
  | ["denyConnect", slot, p, gate] => do
    let slot ← nat? slot
    let p ← nat? p
    let gate :=
      if gate = "none" then none
      else match Cap.parse? gate with | some cap => some cap | none => none
    match step? w.state (.connect slot p gate) with
    | none => .ok w
    | some _ => .error "connect unexpectedly accepted"
  | ["denyEffect", slot] => do
    let slot ← nat? slot
    match step? w.state (.effectStream slot) with
    | none => .ok w
    | some _ => .error "effect unexpectedly accepted"
  | ["effect", slot] => do
    let slot ← nat? slot
    apply w (.effectStream slot)
  | ["startSession", slot, p, cap, target] => do
    let slot ← nat? slot
    let p ← nat? p
    let cap ← cap? cap
    let target := if target = "node" then w.state.memory.node else 999
    apply w (.startSession slot p cap target slot)
  | ["denyStartSession", slot, p, cap, target] => do
    let slot ← nat? slot
    let p ← nat? p
    let cap ← cap? cap
    let target := if target = "node" then w.state.memory.node else 999
    match step? w.state (.startSession slot p cap target slot) with
    | none => .ok w
    | some _ => .error "session start unexpectedly accepted"
  | ["effectSession", slot] => do
    let slot ← nat? slot
    apply w (.effectSession slot)
  | ["denyEffectSession", slot] => do
    let slot ← nat? slot
    match step? w.state (.effectSession slot) with
    | none => .ok w
    | some _ => .error "session effect unexpectedly accepted"
  | ["cancelSession", slot] => do
    let slot ← nat? slot
    apply w (.cancelSession slot)
  | ["releaseSession", slot] => do
    let slot ← nat? slot
    apply w (.releaseSession slot)
  | ["denyReleaseSession", slot] => do
    let slot ← nat? slot
    match step? w.state (.releaseSession slot) with
    | none => .ok w
    | some _ => .error "session release unexpectedly accepted"
  | ["aclChange"] => apply w .aclChange
  | ["restart"] => apply w .restart
  | ["startupSeeds", count] => do
    let count ← nat? count
    if count > MAX_SEEDS then .error "bootstrap seed list exceeds MAX_SEEDS"
    else
      let seeds := (List.range count).map (· + 10)
      .ok { state := State.initial 9 seeds }
  | ["denyStartupSeeds", count] => do
    let count ← nat? count
    if count ≤ MAX_SEEDS then .error "bootstrap seed list unexpectedly accepted"
    else .ok w
  | ["grantFlood", count] => do
    let count ← nat? count
    let world := (List.range count).foldl (fun w index =>
      let p := index + 1
      if p = 9 then w else
      match step? w.state (.grant p (some [.shell]) none .success) with
      | some next => { state := next }
      | none => w) w
    .ok world
  | ["dropFlood", count] => do
    let count ← nat? count
    let world := (List.range count).foldl (fun w index =>
      let p := index + 1
      if p = 9 then w else
      match step? w.state (.drop p .success) with
      | some next => { state := next }
      | none => w) w
    .ok world
  | ["denyLoadCorrupt"] =>
    match step? w.state .loadCorrupt with
    | none => .ok w
    | some _ => .error "loadCorrupt unexpectedly accepted"
  | ["controlSession", slot] => do
    let slot ← nat? slot
    apply w (.controlSession slot)
  | ["denyControlSession", slot] => do
    let slot ← nat? slot
    match step? w.state (.controlSession slot) with
    | none => .ok w
    | some _ => .error "session control unexpectedly accepted"
  | ["gossip", p, count, valid] => do
    let p ← nat? p
    let count ← nat? count
    let valid ← bool? valid
    let records := (List.range count).map (fun i =>
      { node := i + 1, revision := 1, tie := i, valid })
    apply w (.gossip p records)
  | ["denyGossip", p, count] => do
    let p ← nat? p
    let count ← nat? count
    let records := (List.range count).map (fun i =>
      { node := i + 1, revision := 1, tie := i, valid := true })
    match step? w.state (.gossip p records) with
    | none => .ok w
    | some _ => .error "gossip unexpectedly accepted"
  | ["snapshot", p, count, bytes] => do
    let p ← nat? p
    let count ← nat? count
    let bytes ← nat? bytes
    let records := (List.range count).map (fun i =>
      { node := i + 1, revision := 1, tie := i, valid := true })
    apply w (.snapshot p records bytes)
  | ["denySnapshot", p, count, bytes] => do
    let p ← nat? p
    let count ← nat? count
    let bytes ← nat? bytes
    let records := (List.range count).map (fun i =>
      { node := i + 1, revision := 1, tie := i, valid := true })
    match step? w.state (.snapshot p records bytes) with
    | none => .ok w
    | some _ => .error "snapshot unexpectedly accepted"
  | ["announce", p, revision, valid] => do
    let p ← nat? p
    let revision ← nat? revision
    let valid ← bool? valid
    -- Production's `PeerRecord::verify` rejects revision zero; normalize the
    -- command's abstract validity flag so the model and store agree.
    apply w (.announce p { node := p, revision, tie := 0, valid := valid && decide (revision > 0) })
  | ["denyAnnounce", p, revision] => do
    let p ← nat? p
    let revision ← nat? revision
    match step? w.state (.announce p { node := p, revision, tie := 0, valid := false }) with
    | none => .ok w
    | some _ => .error "announce unexpectedly accepted"
  | ["resign", observed, verified] => do
    let observed ← nat? observed
    let verified ← bool? verified
    apply w (.resign observed verified)
  | ["denyResign", observed, verified] => do
    let observed ← nat? observed
    let verified ← bool? verified
    match step? w.state (.resign observed verified) with
    | none => .ok w
    | some _ => .error "resign unexpectedly accepted"
  | ["tick", p] => do
    let p ← nat? p
    apply w (.tick p)
  | ["nameRemember", name, p] => do
    let p ← nat? p
    apply w (.nameRemember name p)
  | ["nameForget", name] => apply w (.nameForget name)
  | ["describe", p] => do
    let p ← nat? p
    apply w (.describe p)
  | ["denyDescribe", p] => do
    let p ← nat? p
    match step? w.state (.describe p) with
    | none => .ok w
    | some _ => .error "describe unexpectedly accepted"
  | ["record", p, revision, tie, valid] => do
    let p ← nat? p
    let revision ← nat? revision
    let tie ← nat? tie
    let valid ← bool? valid
    -- Match `PeerRecord::verify`: a zero revision cannot enter the store.
    .ok { state := { w.state with
      records := RecordMap.insert w.state.records
        { node := p, revision, tie, valid := valid && decide (revision > 0) } } }
  | "expect" :: rest => expect w (String.intercalate " " rest)
  | _ => .error s!"invalid command: {line}"

structure Case where
  name : String
  commands : List String
deriving Repr

structure Pending where
  name : String
  commands : List String := []
deriving Repr

def parseCases (lines : List String) : List Case :=
  let rec go (lines : List String) (pending : Option Pending) (acc : List Case) : List Case :=
    match lines with
    | [] =>
      match pending with
      | none => acc.reverse
      | some p => { name := p.name, commands := p.commands.reverse } :: acc.reverse
    | line :: rest =>
      let line := line.trimAscii.toString
      if line.isEmpty || line.startsWith "#" then go rest pending acc
      else
        let parts := (line.splitOn " ").filter (fun x => !x.isEmpty)
        match parts with
        | "case" :: name :: _ =>
          let acc :=
            match pending with
            | none => acc
            | some p => { name := p.name, commands := p.commands.reverse } :: acc
          go rest (some { name := name }) acc
        | _ =>
          match pending with
          | none => go rest pending acc
          | some p => go rest (some { p with commands := line :: p.commands }) acc
  go lines none []

def namesOf (case : Case) : List String :=
  case.commands.filterMap (fun line =>
    match (line.splitOn " ").filter (fun x => !x.isEmpty) with
    | ["nameRemember", name, _] => some name
    | ["nameForget", name] => some name
    | _ => none)

def runCase (case : Case) : IO (List String) := do
  let names := namesOf case
  let mut world : World := { state := State.initial 9 [] }
  let mut states : List String := []
  for command in case.commands do
    match step world command with
    | .ok next =>
      world := next
      states := states ++ [canonical world names]
    | .error message => throw (IO.userError s!"{case.name}: {command}: {message}")
  pure states

def runFile (path : String) : IO (Nat × List String) := do
  let text ← IO.FS.readFile path
  let cases := parseCases (text.splitOn "\n")
  let mut trace : List String := []
  for case in cases do
    let states ← runCase case
    let mut index : Nat := 0
    for state in states do
      index := index + 1
      trace := trace ++ [s!"{case.name}\t{index}\t{state}"]
  pure (cases.length, trace)

end Replay

def replayMain : IO Unit := do
  let paths :=
    match ← IO.getEnv "PEERING_CASES" with
    | some text => text.splitOn ":"
    | none => ["cases/authority.cases", "cases/streams.cases", "cases/records.cases"]
  let mut total := 0
  let mut trace : List String := []
  for path in paths do
    let (count, lines) ← Replay.runFile path
    total := total + count
    trace := trace ++ lines
  match ← IO.getEnv "PEERING_TRACE" with
  | some path => IO.FS.writeFile path (String.intercalate "\n" trace ++ "\n")
  | none => pure ()
  IO.println s!"replay: {total} cases passed"

end Switchboard.Peering

