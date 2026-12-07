set_option warningAsError true

namespace Switchboard.FileCopy

inductive Phase where
  | awaitAdmission | receiving | marked | ready | publishing | published | success | failed | unknown
  deriving DecidableEq

inductive Event where
  | admit (authorized targetMatches : Bool)
  | bytes (count : Nat)
  | marker | fin | beginPublish | published | failed | lost | ack
  deriving DecidableEq

structure State where
  phase : Phase
  remaining : Nat
  requireFin : Bool

/-- Events report observations, not commands to perform I/O. In particular, the
    model trusts admission, clean framing, and backend publication reports. -/
def State.new (bytes : Nat) (requireFin : Bool) : State :=
  ⟨.awaitAdmission, bytes, requireFin⟩

/-- Rejection is `none`: the caller retains the old state. Counts are modeled by
    naturals; the byte accounting theorem bounds accepted counts by the declaration. -/
def State.step (s : State) (event : Event) : Option State :=
  match s.phase, event with
  | .awaitAdmission, .admit authorized targetMatches =>
    if authorized && targetMatches then some {s with phase := .receiving} else none
  | .receiving, .bytes count =>
    if count ≤ s.remaining then some {s with remaining := s.remaining - count} else none
  | .receiving, .marker =>
    if s.remaining = 0 then some {s with phase := if s.requireFin then .marked else .ready}
    else none
  | .marked, .fin => some {s with phase := .ready}
  | .ready, .beginPublish => some {s with phase := .publishing}
  | .publishing, .published => some {s with phase := .published}
  | .published, .ack => some {s with phase := .success}
  | .awaitAdmission, .failed | .receiving, .failed | .marked, .failed
  | .ready, .failed | .publishing, .failed
  | .awaitAdmission, .lost | .receiving, .lost | .marked, .lost | .ready, .lost =>
    some {s with phase := .failed}
  | .publishing, .lost | .published, .lost => some {s with phase := .unknown}
  | _, _ => none

/-- Legal traces record observations newest first. Rejected events change neither
    state nor evidence. -/
inductive Trace : State → List Event → State → Prop where
  | empty : Trace state [] state
  | next : Trace start events before → before.step event = some after →
      Trace start (event :: events) after

def Event.payload : Event → Nat
  | .bytes count => count
  | _ => 0

private theorem stepAccounting {before after : State} {event : Event}
    (h : before.step event = some after) :
    event.payload + after.remaining = before.remaining ∧ after.requireFin = before.requireFin := by
  cases before with
  | mk phase remaining requireFin =>
    cases phase <;> cases event <;> simp only [State.step, Option.some.injEq, reduceCtorEq] at h <;>
      (try split at h <;> simp only [Option.some.injEq, reduceCtorEq] at h) <;>
      subst after <;> simp [Event.payload] <;> omega

/-- No legal sequence can accept more payload than declared; the original mode
    is also retained along the whole trace. -/
theorem traceAccounting (h : Trace (State.new bytes requireFin) events after) :
    (events.map Event.payload).sum + after.remaining = bytes ∧ after.requireFin = requireFin := by
  induction h with
  | empty => simp [State.new]
  | next _ step ih =>
    have account := stepAccounting step
    constructor
    · simp only [List.map_cons, List.sum_cons]
      omega
    · exact account.2.trans ih.2

private def admitted (events : List Event) : Prop := .admit true true ∈ events

private def marked (s : State) (events : List Event) : Prop :=
  admitted events ∧ s.remaining = 0 ∧ .marker ∈ events

private def framed (s : State) (events : List Event) : Prop :=
  marked s events ∧ (s.requireFin = true → .fin ∈ events)

private def Evidence (s : State) (events : List Event) : Prop :=
  match s.phase with
  | .awaitAdmission => .beginPublish ∉ events
  | .receiving => .beginPublish ∉ events ∧ admitted events
  | .marked => .beginPublish ∉ events ∧ marked s events
  | .ready => .beginPublish ∉ events ∧ framed s events
  | .publishing | .unknown => framed s events
  | .published | .success => framed s events ∧ .published ∈ events
  | .failed => True

private theorem stepEvidence (h : before.step event = some after) (e : Evidence before events) :
    Evidence after (event :: events) := by
  cases before with
  | mk phase remaining requireFin =>
    cases phase <;> cases event <;> simp only [State.step, Option.some.injEq, reduceCtorEq] at h <;>
      (try split at h <;> simp only [Option.some.injEq, reduceCtorEq] at h) <;>
      subst after <;> cases requireFin <;> simp_all [Evidence, framed, marked, admitted]

private theorem traceEvidence (h : Trace (State.new bytes requireFin) events after) :
    Evidence after events := by
  induction h with
  | empty => simp [Evidence, State.new]
  | next _ step ih => exact stepEvidence step ih

/-- Beginning native publication requires matching authorized admission,
    exact payload length, the marker, and a FIN in QUIC mode. It cannot replay. -/
theorem publishRequiresVerifiedPayload (trace : Trace (State.new bytes requireFin) events before)
    (begin : before.step .beginPublish = some after) :
    .admit true true ∈ events ∧ (events.map Event.payload).sum = bytes ∧
      .marker ∈ events ∧ (requireFin = true → .fin ∈ events) ∧ .beginPublish ∉ events := by
  have ready : before.phase = .ready := by
    cases before with | mk phase remaining mode => cases phase <;> simp [State.step] at begin ⊢
  have proof := traceEvidence trace
  simp only [Evidence, ready, framed, marked, admitted] at proof
  have account := traceAccounting trace
  have framed := proof.2
  exact ⟨framed.1.1, by simpa [framed.1.2.1] using account.1, framed.1.2.2,
    fun fin => framed.2 (account.2.trans fin), proof.1⟩

/-- A success phase cannot be reached with an acknowledgment alone. -/
theorem successRequiresPublication (trace : Trace (State.new bytes requireFin) events after)
    (success : after.phase = .success) : .published ∈ events := by
  have proof := traceEvidence trace
  simp only [Evidence, success] at proof
  exact proof.2

/-- A disconnect cannot claim that an in-flight publication had no effect. -/
theorem lossAfterCommitBegins {before : State}
    (h : before.phase = Phase.publishing ∨ before.phase = Phase.published) :
    before.step .lost = some {before with phase := .unknown} := by
  rcases h with h | h <;> simp [State.step, h]

def Phase.terminal : Phase → Bool
  | .success | .failed | .unknown => true
  | _ => false

theorem terminalRejects {before : State} {event : Event}
    (h : before.phase.terminal = true) : before.step event = none := by
  cases before with
  | mk phase remaining requireFin => cases phase <;> cases event <;> simp_all [Phase.terminal, State.step]

/-- Once terminal, even an arbitrary sequence of attempted observations cannot
    add a legal event, let alone replay publication. -/
theorem terminalTrace (trace : Trace before events after) (h : before.phase.terminal = true) :
    events = [] ∧ after = before := by
  induction trace with
  | empty => exact ⟨rfl, rfl⟩
  | next _ step ih =>
    obtain ⟨_, rfl⟩ := ih
    simp [terminalRejects h] at step

private def Phase.name : Phase → String
  | .awaitAdmission => "await_admission"
  | .receiving => "receiving"
  | .marked => "marked"
  | .ready => "ready"
  | .publishing => "publishing"
  | .published => "published"
  | .success => "success"
  | .failed => "failed"
  | .unknown => "unknown"

private def parseCount (text : String) : Option Nat := do
  let count ← text.toNat?
  if count < 2 ^ 64 then some count else none

private def parseEvent : String → Option Event
  | "admit" => some (.admit true true)
  | "unauthorized" => some (.admit false true)
  | "wrong_target" => some (.admit true false)
  | "marker" => some .marker
  | "fin" => some .fin
  | "begin" => some .beginPublish
  | "published" => some .published
  | "fail" => some .failed
  | "lost" => some .lost
  | "ack" => some .ack
  | text => match text.splitOn ":" with
    | ["bytes", count] => (parseCount count).map .bytes
    | _ => none

private def checkCase (line : String) : IO Unit := do
  let name :: mode :: length :: steps := (line.splitOn " ").filter (! ·.isEmpty)
    | throw (IO.userError s!"invalid copy case: {line}")
  let mode ← match mode with
    | "quic" => pure true
    | "ipc" => pure false
    | _ => throw (IO.userError s!"{name}: invalid mode {mode}")
  let some count := parseCount length | throw (IO.userError s!"{name}: invalid length {length}")
  let some finalPhase := steps.getLast? | throw (IO.userError s!"{name}: missing final phase")
  let mut state := State.new count mode
  for step in steps.dropLast do
    let [action, expected] := step.splitOn "=" | throw (IO.userError s!"{name}: invalid step {step}")
    let some event := parseEvent action | throw (IO.userError s!"{name}: invalid action {action}")
    let next := state.step event
    let actual := if next.isSome then "accept" else "reject"
    unless actual == expected do
      throw (IO.userError s!"{name}: {action}: expected {expected}, got {actual}")
    state := next.getD state
  unless state.phase.name == finalPhase do
    throw (IO.userError s!"{name}: expected phase {finalPhase}, got {state.phase.name}")

end Switchboard.FileCopy

def main : IO Unit := do
  let cases ← IO.FS.readFile "copy-cases.txt"
  let mut checked := 0
  for line in cases.splitOn "\n" do
    let line := line.trimAscii.toString
    unless line.isEmpty || line.startsWith "#" do
      Switchboard.FileCopy.checkCase line
      checked := checked + 1
  if checked == 0 then throw (IO.userError "no copy cases")
  IO.println s!"Switchboard copy model: {checked} histories passed"
