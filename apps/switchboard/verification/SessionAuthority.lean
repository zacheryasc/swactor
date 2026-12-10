namespace Switchboard

abbrev SessionId := Nat
abbrev PeerId := Nat
abbrev BoundaryId := Nat

/-- Observations abstract the authenticated transport and the native containment backend.
    A concrete implementation must justify these premises at the event, not from stale state. -/
structure Policy (Observation : Type) where
  /-- The local ACL grants this peer the capability required by the session. -/
  granted : PeerId → Prop
  member : PeerId
  boundary : SessionId → BoundaryId
  distinct : ∀ {a b}, boundary a = boundary b → a = b
  /-- The peer is authenticated and the request belongs to this logical session. -/
  authenticated : Observation → SessionId → PeerId → Prop
  /-- User code starts inside an enforced boundary with the required policy installed. -/
  confinedSpawn : Observation → SessionId → BoundaryId → Prop
  /-- New admission is sealed and the entire owned boundary is empty. -/
  sealedEmpty : Observation → SessionId → BoundaryId → Prop

inductive Phase where
  | fresh | live | closing | released
  deriving DecidableEq

inductive Control where
  | stdin | resize | cancel

def Control.next : Control → Phase
  | .stdin | .resize => .live
  | .cancel => .closing

inductive Operation (Observation : Type) where
  | start (peer target : PeerId) (boundary : BoundaryId) (report : Observation)
  | control (command : Control) (peer target : PeerId) (report : Observation)
  | close
  | release (boundary : BoundaryId) (report : Observation)

inductive Event (Observation : Type) where
  | session (id : SessionId) (operation : Operation Observation)
  | internal

inductive LocalStep (p : Policy Obs) (id : SessionId) (before : Phase) :
    Operation Obs → Phase → Prop where
  | start : before = .fresh → p.granted peer → target = p.member →
      p.authenticated report id peer → boundary = p.boundary id →
      p.confinedSpawn report id boundary →
      LocalStep p id before (.start peer target boundary report) .live
  | control : before = .live → p.granted peer → target = p.member →
      p.authenticated report id peer →
      LocalStep p id before (.control cmd peer target report) cmd.next
  | close : before = .fresh ∨ before = .live → LocalStep p id before .close .closing
  | release : before = .closing → boundary = p.boundary id → p.sealedEmpty report id boundary →
      LocalStep p id before (.release boundary report) .released

abbrev State := SessionId → Phase

def update (state : State) (id : SessionId) (phase : Phase) : State :=
  fun other => if other = id then phase else state other

inductive Step (p : Policy Obs) : State → Event Obs → State → Prop where
  | session : ∀ {id : SessionId}, LocalStep p id (before id) op phase →
      Step p before (.session id op) (update before id phase)
  | internal : Step p before .internal before

inductive History (p : Policy Obs) : State → State → Prop where
  | empty : History p state state
  | next : Step p before event middle → History p middle after → History p before after

variable {id other : SessionId}

theorem spawnRequiresAuthorityAndContainment
    (h : Step p before (.session id (.start peer target boundary report)) after) :
    before id = .fresh ∧ after id = .live ∧ p.granted peer ∧ target = p.member ∧
    p.authenticated report id peer ∧ boundary = p.boundary id ∧ p.confinedSpawn report id boundary := by
  cases h with
  | session h =>
    cases h with
    | start fromFresh hp ht ha hb hc => exact ⟨fromFresh, by simp [update], hp, ht, ha, hb, hc⟩

theorem controlRequiresAuthority
    (h : Step p before (.session id (.control cmd peer target report)) after) :
    before id = .live ∧ p.granted peer ∧ target = p.member ∧ p.authenticated report id peer := by
  cases h with
  | session h =>
    cases h with
    | control fromLive hp ht ha => exact ⟨fromLive, hp, ht, ha⟩

theorem releaseRequiresOwnedEmptyBoundary
    (h : Step p before (.session id (.release boundary report)) after) :
    before id = .closing ∧ after id = .released ∧ boundary = p.boundary id ∧
    p.sealedEmpty report id boundary := by
  cases h with
  | session h =>
    cases h with
    | release fromClosing hb he => exact ⟨fromClosing, by simp [update], hb, he⟩

theorem otherSessionUnchanged
    (h : Step p before (.session id op) after) (different : other ≠ id) :
    after other = before other := by
  cases h with
  | session h => simp [update, different]

theorem releaseCannotTargetAnotherBoundary
    (h : Step p before (.session id (.release boundary report)) after) (different : other ≠ id) :
    boundary ≠ p.boundary other := by
  intro same
  have owned := (releaseRequiresOwnedEmptyBoundary h).2.2.1
  exact different (p.distinct (same.symm.trans owned))

private theorem Control.nextNotFresh (cmd : Control) : cmd.next ≠ .fresh := by
  cases cmd <;> decide

private theorem stepNeverMakesFresh
    (h : Step p before event after) (used : before id ≠ .fresh) : after id ≠ .fresh := by
  cases h with
  | internal => exact used
  | session h =>
    unfold update
    split
    · cases h <;> first | decide | exact Control.nextNotFresh _
    · exact used

private theorem historyNeverMakesFresh
    (h : History p before after) (used : before id ≠ .fresh) : after id ≠ .fresh := by
  induction h with
  | empty => exact used
  | next step _ ih => exact ih (stepNeverMakesFresh step used)

/-- Reconnect and any intervening events cannot start the same logical request twice. -/
theorem noReplay
    (first : Step p before (.session id (.start peer target boundary report)) live)
    (between : History p live later)
    (again : Step p later (.session id (.start peer' target' boundary' report')) after) : False := by
  have started := (spawnRequiresAuthorityAndContainment first).2.1
  have used : live id ≠ .fresh := by rw [started]; decide
  exact historyNeverMakesFresh between used (spawnRequiresAuthorityAndContainment again).1

namespace Actor

inductive Outcome where
  | exited (status : Int)
  | cancelled
  | launchFailed
  deriving BEq, DecidableEq

inductive Phase where
  | pending | starting | running | closing (outcome : Outcome) | finished
  deriving BEq, DecidableEq

inductive Observation where
  | started | exited (status : Int) | launchFailed | cancel | outputDrained | sealedEmpty

inductive Input where
  | begin | report (lease : BoundaryId) (observation : Observation)

inductive Command where
  | launch | seal
  deriving BEq, DecidableEq

structure State where
  phase : Phase := .pending
  drained : Bool := false
  sealed : Bool := false
  deriving Inhabited

structure Actions where
  ready : Bool := false
  command : Option Command := none

structure Decision extends Actions where
  complete : Option Outcome := none

def mayComplete (s : State) : Outcome → Bool
  | .exited _ => s.sealed && s.drained
  | _ => s.sealed

def settle (s : State) (actions : Actions) : State × Decision :=
  match s.phase with
  | .closing outcome =>
    if mayComplete s outcome then
      ({ s with phase := .finished }, { toActions := actions, complete := some outcome })
    else (s, { toActions := actions })
  | _ => (s, { toActions := actions })

def observe (s : State) (observation : Observation) : Option (State × Actions) :=
  let stop : Actions := { command := some .seal }
  match s.phase, observation with
  | .starting, .started => some ({ s with phase := .running }, { ready := true })
  | .starting, .exited n =>
    some ({ s with phase := .closing (.exited n) }, { stop with ready := true })
  | .running, .exited n => some ({ s with phase := .closing (.exited n) }, stop)
  | .starting, .launchFailed => some ({ s with phase := .closing .launchFailed }, stop)
  | .starting, .cancel | .running, .cancel =>
    some ({ s with phase := .closing .cancelled }, stop)
  | .closing (.exited _), .cancel => some ({ s with phase := .closing .cancelled }, {})
  | .starting, .outputDrained | .running, .outputDrained | .closing _, .outputDrained =>
    some ({ s with drained := true }, {})
  | .closing _, .sealedEmpty => some ({ s with sealed := true }, {})
  | _, _ => none

def transition (lease : BoundaryId) (s : State) : Input → State × Decision
  | .begin =>
    if s.phase = .pending then ({ s with phase := .starting }, { command := some .launch })
    else (s, {})
  | .report observed observation =>
    if observed = lease then
      match observe s observation with
      | some (next, actions) => settle next actions
      | none => (s, {})
    else (s, {})

theorem foreignReportHasNoEffect (foreign : observed ≠ lease) :
    transition lease s (.report observed observation) = (s, {}) := by
  simp [transition, foreign]

theorem finishedIsTerminal (finished : s.phase = .finished) :
    transition lease s input = (s, {}) := by
  cases input <;> simp [transition, observe, finished]

private theorem settleDoesNotPublishReady (s : State) (actions : Actions) :
    (settle s actions).2.ready = actions.ready := by
  unfold settle
  split <;> try rfl
  split <;> rfl

theorem closingDoesNotPublishReady (closing : s.phase = .closing outcome) :
    (transition lease s input).2.ready = false := by
  cases input with
  | begin => simp [transition, closing]
  | report observed obs =>
    by_cases own : observed = lease
    · cases obs <;> cases outcome <;> simp [transition, own, observe, closing] <;>
        exact settleDoesNotPublishReady _ _
    · simp [transition, own]

private theorem settledCompletionHasEvidence
    (reported : (settle s actions).2.complete = some outcome) :
    mayComplete s outcome = true := by
  unfold settle at reported
  split at reported <;> try contradiction
  split at reported
  next enabled =>
    injection reported with same
    simpa [← same] using enabled
  next => contradiction

/-- Completion requires sealed emptiness for all outcomes, and output drain
    for normal exit, including facts learned in the completing transition. -/
theorem completionNeedsEvidence
    (reported : (transition lease s input).2.complete = some outcome) :
    mayComplete (transition lease s input).1 outcome = true := by
  cases input with
  | begin =>
    by_cases pending : s.phase = .pending <;> simp [transition, pending] at reported
  | report observed obs =>
    by_cases own : observed = lease
    · cases result : observe s obs with
      | none => simp [transition, own, result] at reported
      | some pair =>
        rcases pair with ⟨next, actions⟩
        simp only [transition, if_pos own, result] at reported ⊢
        have evidence := settledCompletionHasEvidence reported
        unfold settle
        split <;> try exact evidence
        split <;> cases outcome <;> exact evidence
    · simp [transition, own] at reported

/-- Cleanup can finish a cancelled session without a drain observation. -/
theorem sealedCancellationDoesNotWaitForDrain (closing : s.phase = .closing .cancelled) :
    (transition lease s (.report lease .sealedEmpty)).2.complete = some .cancelled := by
  simp [transition, observe, closing, settle, mayComplete]

def Decision.names (d : Decision) : List String :=
  (if d.ready then ["ready"] else []) ++
  (match d.command with
  | some .launch => ["launch"]
  | some .seal => ["seal"]
  | none => []) ++
  (match d.complete with
  | some (.exited status) => [s!"exit:{status}"]
  | some .cancelled => ["cancelled"]
  | some .launchFailed => ["failed"]
  | none => [])

def parseObservation (text : String) : Option Observation :=
  match text with
  | "started" => some .started
  | "failed" => some .launchFailed
  | "cancel" => some .cancel
  | "drained" => some .outputDrained
  | "empty" => some .sealedEmpty
  | _ =>
    match text.splitOn ":" with
    | ["exit", status] => status.toInt?.map .exited
    | _ => none

def parseInput (text : String) : Option Input :=
  if text = "begin" then some .begin
  else if text.startsWith "other:" then
    (parseObservation (String.intercalate ":" (text.splitOn ":").tail)).map (.report 2)
  else (parseObservation text).map (.report 1)

def checkCase (line : String) : IO Unit := do
  let name :: steps := line.splitOn " " | throw (IO.userError "missing session case name")
  let mut state : State := {}
  for step in steps do
    let [input, expected] := step.splitOn "=" | throw (IO.userError s!"{name}: invalid step {step}")
    let some inputEvent := parseInput input | throw (IO.userError s!"{name}: invalid input {input}")
    let (next, decision) := transition 1 state inputEvent
    let actual := String.intercalate "," decision.names
    if actual != expected then
      throw (IO.userError s!"{name}: {input}: expected '{expected}', got '{actual}'")
    state := next

end Actor

end Switchboard

def main : IO Unit := do
  let cases ← IO.FS.readFile "session-cases.txt"
  let mut checked := 0
  for line in cases.splitOn "\n" do
    let line := line.trimAscii.toString
    unless line.isEmpty || line.startsWith "#" do
      Switchboard.Actor.checkCase line
      checked := checked + 1
  if checked == 0 then throw (IO.userError "no session cases")
  IO.println s!"Switchboard session model: {checked} histories passed"
