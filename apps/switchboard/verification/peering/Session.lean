import Basic

set_option warningAsError true
set_option linter.unnecessarySimpa false

/-!
Generalized session authority. This mirrors the existing
`verification/SessionAuthority.lean` gate and replaces the pinned-peer
predicate with a capability-indexed grant, adding an explicit revoke
transition. The original model remains the gate for session/copy semantics.
-/

namespace Switchboard.Peering.SessionModel

abbrev Observation := Nat
abbrev Peer := Nat
abbrev SessionId := Nat
abbrev BoundaryId := Nat

structure Policy where
  /-- The local ACL grants this peer the session capability. -/
  granted : Peer → Cap → Prop
  member : Peer
  boundary : SessionId → BoundaryId
  distinct : ∀ {a b}, boundary a = boundary b → a = b
  authenticated : Observation → SessionId → Peer → Prop
  confinedSpawn : Observation → SessionId → BoundaryId → Prop
  sealedEmpty : Observation → SessionId → BoundaryId → Prop

inductive Phase where
  | fresh
  | live
  | closing
  | released
deriving DecidableEq, Repr

inductive Control where
  | stdin
  | resize
  | cancel
deriving Repr

def Control.next : Control → Phase
  | .stdin | .resize => .live
  | .cancel => .closing

theorem Control.nextNotFresh (cmd : Control) : cmd.next ≠ .fresh := by
  cases cmd <;> decide

inductive Operation where
  | start (peer target : Peer) (cap : Cap) (boundary : BoundaryId) (report : Observation)
  | control (command : Control) (peer target : Peer) (cap : Cap) (report : Observation)
  | revoke (peer : Peer) (cap : Cap)
  | close
  | release (boundary : BoundaryId) (report : Observation)
deriving Repr

inductive Event where
  | session (id : SessionId) (operation : Operation)
  | internal

inductive LocalStep (p : Policy) (id : SessionId) (before : Phase) :
    Operation → Phase → Prop where
  | start : before = .fresh → p.granted peer cap → target = p.member →
      p.authenticated report id peer → boundary = p.boundary id →
      p.confinedSpawn report id boundary →
      LocalStep p id before (.start peer target cap boundary report) .live
  | control : before = .live → p.granted peer cap → target = p.member →
      p.authenticated report id peer →
      LocalStep p id before (.control cmd peer target cap report) cmd.next
  | revoke : before = .live → ¬p.granted peer cap →
      LocalStep p id before (.revoke peer cap) .closing
  | close : before = .fresh ∨ before = .live → LocalStep p id before .close .closing
  | release : before = .closing → boundary = p.boundary id → p.sealedEmpty report id boundary →
      LocalStep p id before (.release boundary report) .released

abbrev State := SessionId → Phase

def update (state : State) (id : SessionId) (phase : Phase) : State :=
  fun other => if other = id then phase else state other

inductive Step (p : Policy) : State → Event → State → Prop where
  | session (id : SessionId) : LocalStep p id (before id) op phase →
      Step p before (.session id op) (update before id phase)
  | internal : Step p before .internal before

inductive History (p : Policy) : State → State → Prop where
  | empty : History p state state
  | next : Step p before event middle → History p middle after → History p before after

variable {id other : SessionId}

theorem spawnRequiresAuthorityAndContainment {p : Policy} {before after : State}
    {peer target : Peer} {cap : Cap} {boundary : BoundaryId} {report : Observation}
    (h : Step p before (.session id (.start peer target cap boundary report)) after) :
    before id = .fresh ∧ after id = .live ∧ p.granted peer cap ∧ target = p.member ∧
      p.authenticated report id peer ∧ boundary = p.boundary id ∧
        p.confinedSpawn report id boundary := by
  cases h with
  | session _sid h =>
    cases h with
    | start fromFresh hp ht ha hb hc =>
      exact ⟨fromFresh, by simp [update], hp, ht, ha, hb, hc⟩

theorem controlRequiresAuthority {p : Policy} {before after : State}
    {cmd : Control} {peer target : Peer} {cap : Cap} {report : Observation}
    (h : Step p before (.session id (.control cmd peer target cap report)) after) :
    before id = .live ∧ p.granted peer cap ∧ target = p.member ∧
      p.authenticated report id peer := by
  cases h with
  | session _sid h =>
    cases h with
    | control fromLive hp ht ha => exact ⟨fromLive, hp, ht, ha⟩

theorem releaseRequiresOwnedEmptyBoundary {p : Policy} {before after : State}
    {boundary : BoundaryId} {report : Observation}
    (h : Step p before (.session id (.release boundary report)) after) :
    before id = .closing ∧ after id = .released ∧ boundary = p.boundary id ∧
      p.sealedEmpty report id boundary := by
  cases h with
  | session _sid h =>
    cases h with
    | release fromClosing hb he => exact ⟨fromClosing, by simp [update], hb, he⟩

theorem otherSessionUnchanged {p : Policy} {before after : State} {op : Operation}
    (h : Step p before (.session id op) after) (different : other ≠ id) :
    after other = before other := by
  cases h with
  | session _sid h => simp [update, different]

theorem LocalStep.not_fresh {p : Policy} {id : SessionId} {before after : Phase}
    {op : Operation} (h : LocalStep p id before op after) (_used : before ≠ .fresh) :
    after ≠ .fresh := by
  cases h <;> first | decide | exact Control.nextNotFresh _

private theorem stepNeverMakesFresh {p : Policy} {before after : State} {event : Event}
    (h : Step p before event after) (used : before id ≠ .fresh) : after id ≠ .fresh := by
  cases h with
  | internal => exact used
  | session sid h =>
    by_cases same : id = sid
    · subst same
      simpa [update] using LocalStep.not_fresh h used
    · simpa [update, same] using used

private theorem historyNeverMakesFresh {p : Policy} {before after : State}
    (h : History p before after) (used : before id ≠ .fresh) : after id ≠ .fresh := by
  induction h with
  | empty => exact used
  | next step _ ih => exact ih (stepNeverMakesFresh step used)

/-- Reconnect and revocation cannot replay the same logical session start. -/
theorem noReplay {p : Policy} {before live later after : State}
    {peer target : Peer} {cap : Cap} {boundary : BoundaryId} {report : Observation}
    {peer' target' : Peer} {cap' : Cap} {boundary' : BoundaryId} {report' : Observation}
    (first : Step p before (.session id (.start peer target cap boundary report)) live)
    (between : History p live later)
    (again : Step p later (.session id (.start peer' target' cap' boundary' report')) after) :
    False := by
  have started := (spawnRequiresAuthorityAndContainment first).2.1
  have used : live id ≠ .fresh := by rw [started]; decide
  exact historyNeverMakesFresh between used
    (spawnRequiresAuthorityAndContainment again).1

/-- A revoked capability prevents any new start for that pair. -/
theorem revokedNoStart {p : Policy} {before after : State}
    {peer target : Peer} {cap : Cap} {boundary : BoundaryId} {report : Observation}
    (revoked : ¬p.granted peer cap)
    (start : Step p before (.session id (.start peer target cap boundary report)) after) :
    False :=
  revoked (spawnRequiresAuthorityAndContainment start).2.2.1

/-- Revocation moves a live session to closing without a new start. -/
theorem revokeToClosing {p : Policy} {before after : State} {peer : Peer} {cap : Cap}
    (h : Step p before (.session id (.revoke peer cap)) after)
    (_live : before id = .live) (_revoked : ¬p.granted peer cap) :
    after id = .closing := by
  cases h with
  | session _sid h =>
    cases h with
    | revoke _ _ => simp [update]

end Switchboard.Peering.SessionModel
