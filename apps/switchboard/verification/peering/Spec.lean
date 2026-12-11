import Basic
import Acl
import Document
import Store
import Admission
import Authority
import Merge
import Bounds
import Session
import Copy

set_option warningAsError true
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace Switchboard.Peering

structure State where
  /-- Live ACL snapshot. -/
  memory : Acl
  /-- Last complete committed ACL file, if any. -/
  disk : Option Acl
  admission : Admission
  conns : ConnId → Option Conn
  streams : StreamId → Option Stream
  sessions : SessionId → Option Session
  records : RecordMap.MapState
  rate : Node → Nat
  names : String → Option Node
deriving Inhabited

namespace State

def setConn (s : State) (c : ConnId) (v : Option Conn) : State :=
  { s with conns := fun x => if x = c then v else s.conns x }

def setStream (s : State) (id : StreamId) (v : Option Stream) : State :=
  { s with streams := fun x => if x = id then v else s.streams x }

def setSession (s : State) (id : SessionId) (v : Option Session) : State :=
  { s with sessions := fun x => if x = id then v else s.sessions x }

/-- Close every connection owned by `p`, and cancel its still-open streams.
    Active effects are intentionally left alone: cancellation cannot undo an
    effect already in progress. -/
def revokePeer (s : State) (p : Node) : State :=
  let conns := fun c =>
    match s.conns c with
    | some conn => some { conn with isOpen := if conn.peer = p then false else conn.isOpen }
    | none => none
  let streams := fun id =>
    match s.streams id with
    | some st =>
      some { st with phase :=
        if st.peer = p ∧ st.phase = .open then .cancelled else st.phase }
    | none => none
  { s with conns := conns, streams := streams }

/-- Gate, admission, and baseline capability conditions for keeping a
    connection open. This mirrors the production `revocation_decision`. -/
def connGateOk (a : Acl) (c : Conn) : Bool :=
  match c.gateCap with
  | none => true
  | some cap => a.allowsB c.peer cap

def connBaselineOk (a : Acl) (c : Conn) : Bool :=
  c.baseline.all (fun cap => a.allowsB c.peer cap)

def connRefresh (a : Acl) (c : Conn) : Bool :=
  c.isOpen && connGateOk a c && a.admittedB c.peer && connBaselineOk a c

theorem connRefresh_parts {a : Acl} {c : Conn} (h : connRefresh a c = true) :
    c.isOpen = true ∧ connGateOk a c = true ∧ a.admittedB c.peer = true ∧
      connBaselineOk a c = true := by
  simpa [connRefresh, Bool.and_eq_true, and_assoc] using h

theorem connRefresh_isOpen {a : Acl} {c : Conn} (h : connRefresh a c = true) :
    c.isOpen = true :=
  (connRefresh_parts h).1

theorem connRefresh_gate {a : Acl} {c : Conn} (h : connRefresh a c = true) :
    connGateOk a c = true :=
  (connRefresh_parts h).2.1

theorem connRefresh_admitted {a : Acl} {c : Conn} (h : connRefresh a c = true) :
    a.admittedB c.peer = true :=
  (connRefresh_parts h).2.2.1

theorem connRefresh_baseline {a : Acl} {c : Conn} (h : connRefresh a c = true) :
    connBaselineOk a c = true :=
  (connRefresh_parts h).2.2.2

/-- Re-evaluate every connection against the ACL. A connection closes when
    admission is lost, its accept gate is denied, or any capability in its
    accept baseline is no longer allowed. Open streams on a closed connection
    are cancelled. -/
def aclChange (s : State) : State :=
  let conns := fun c =>
    match s.conns c with
    | some conn =>
      let alive := connRefresh s.memory conn
      some { conn with
        isOpen := alive
        -- The watcher rebases on every update that does not close the
        -- connection; a later removal of a capability added by this update is
        -- then a baseline loss for the connection.
        baseline := (if alive then s.memory.caps conn.peer else conn.baseline) }
    | none => none
  let s1 := { s with conns := conns }
  let streams := fun id =>
    match s1.streams id with
    | some st =>
      some { st with phase :=
        if (match s1.conns st.conn with
            | some conn => conn.isOpen
            | none => false) then st.phase else .cancelled }
    | none => none
  { s1 with streams := streams }

/-- AUTH-REVOKE/ACL-3: a connection closes when any capability in its accept
    baseline is no longer allowed, even if its accept gate and admission hold. -/
theorem aclChange_closes_on_baseline_loss (s : State) (c : ConnId) (conn : Conn)
    (cap : Cap) (stored : s.conns c = some conn) (held : conn.isOpen = true)
    (baseline : cap ∈ conn.baseline) (denied : s.memory.allowsB conn.peer cap = false) :
    ∃ next, s.aclChange.conns c = some next ∧ next.isOpen = false := by
  have hbase : connBaselineOk s.memory conn = false := by
    cases h : connBaselineOk s.memory conn with
    | false => rfl
    | true =>
      have hall := List.all_eq_true.mp (by simpa [connBaselineOk] using h)
      have hcap := hall cap baseline
      simp [denied] at hcap
  refine ⟨{ conn with
    isOpen := connRefresh s.memory conn
    baseline := (if connRefresh s.memory conn then s.memory.caps conn.peer else conn.baseline) },
    ?_, ?_⟩
  · simp [State.aclChange, stored]
  · simp [connRefresh, hbase, held]

/-- ACL-3: an update that retains admission, the accept gate, and every
    baseline capability does not close the connection. -/
theorem aclChange_preserves_open (s : State) (c : ConnId) (conn : Conn)
    (stored : s.conns c = some conn) (held : conn.isOpen = true)
    (admitted : s.memory.admittedB conn.peer = true)
    (gate : connGateOk s.memory conn = true)
    (baseline : connBaselineOk s.memory conn = true) :
    ∃ next, s.aclChange.conns c = some next ∧ next.isOpen = true := by
  let next : Conn :=
    { conn with
      isOpen := connRefresh s.memory conn
      baseline := (if connRefresh s.memory conn then s.memory.caps conn.peer else conn.baseline) }
  refine ⟨next, ?_, ?_⟩
  · simp [next, State.aclChange, stored]
  · simp [next, connRefresh, held, admitted, gate, baseline]

/-- ACL-3: a connection that survives an ACL update rebases its baseline to the
    current capabilities, matching the production watcher. -/
theorem aclChange_refreshes_baseline (s : State) (c : ConnId) (conn : Conn)
    (stored : s.conns c = some conn) (alive : connRefresh s.memory conn = true) :
    ∃ next, s.aclChange.conns c = some next ∧
      next.baseline = s.memory.caps conn.peer := by
  let next : Conn :=
    { conn with
      isOpen := connRefresh s.memory conn
      baseline := (if connRefresh s.memory conn then s.memory.caps conn.peer else conn.baseline) }
  refine ⟨next, ?_, ?_⟩
  · simp [next, State.aclChange, stored]
  · simp [next, alive]

def restart (s : State) : State :=
  let fallback := Acl.empty s.memory.node s.memory.seeds
  let loaded := s.disk.getD fallback
  { s with
    memory := loaded
    admission := Admission.refresh loaded
    conns := fun _ => none
    streams := fun _ => none
    sessions := fun _ => none }

def initial (node : Node) (seeds : List Node) : State :=
  let acl := Acl.empty node seeds
  { memory := acl
    disk := none
    admission := Admission.refresh acl
    conns := fun _ => none
    streams := fun _ => none
    sessions := fun _ => none
    records := RecordMap.empty
    rate := fun _ => 0
    names := fun _ => none }

/-- Startup from a decoded ACL document. `document` installs the accepted ACL in
    both memory and the committed-disk slot, matching `Access::load` on an
    existing valid `access.json`; `missing` installs the empty fallback;
    `corrupt` refuses startup and therefore has no successor state. -/
def loaded (node : Node) (seeds : List Node) (doc : AclDoc) : Option State :=
  -- The seed set is runtime bootstrap input, not part of `access.json`.
  -- Overwrite the document-carried copy before validation so the caller's
  -- seeds are the only source of acceptance and installation, exactly as
  -- `Access::load` validates its `seeds` argument separately from the file.
  match validateDoc node { doc with seeds := seeds } with
  | .error _ => none
  | .ok acl =>
    some { memory := acl
           disk := some acl
           admission := Admission.refresh acl
           conns := fun _ => none
           streams := fun _ => none
           sessions := fun _ => none
           records := RecordMap.empty
           rate := fun _ => 0
           names := fun _ => none }

inductive Startup where
  | missing
  | document (doc : AclDoc)
  | corrupt
deriving Repr

def startup (node : Node) (seeds : List Node) (kind : Startup) : Option State :=
  if seeds.length ≤ MAX_SEEDS ∧ seeds.Nodup then
    match kind with
    | .missing => some (initial node seeds)
    | .document doc => loaded node seeds doc
    | .corrupt => none
  else none

end State

inductive Event where
  | grant (p : Node) (caps : Option (List Cap)) (label : Option String) (outcome : CommitOutcome)
  | revoke (p : Node) (caps : Option (List Cap)) (outcome : CommitOutcome)
  | drop (p : Node) (outcome : CommitOutcome)
  | restart
  | loadCorrupt
  | connect (c : ConnId) (p : Node) (gate : Option Cap)
  | disconnect (c : ConnId)
  | openStream (id : StreamId) (c : ConnId) (cap : Cap) (target : Node)
  | startStream (id : StreamId)
  | effectStream (id : StreamId)
  | startSession (id : SessionId) (p : Node) (cap : Cap) (target : Node) (boundary : BoundaryId)
  | effectSession (id : SessionId)
  | controlSession (id : SessionId)
  | cancelSession (id : SessionId)
  | releaseSession (id : SessionId)
  | gossip (sender : Node) (records : List Record)
  | snapshot (sender : Node) (records : List Record) (bytes : Nat)
  | announce (sender : Node) (record : Record)
  | resign (observed : Nat) (verified : Bool)
  | tick (p : Node)
  | aclChange
  | nameRemember (name : String) (p : Node)
  | nameForget (name : String)
  | describe (p : Node)
deriving Repr

namespace Event

def isLocalMutation : Event → Bool
  | .grant .. | .revoke .. | .drop .. => true
  | _ => false

/-- Events that can only carry peer-map or alias information. -/
def isHint : Event → Bool
  | .gossip .. | .snapshot .. | .announce .. | .resign .. | .nameRemember .. | .nameForget .. => true
  | _ => false

end Event

/-- Merge every record in a batch; invalid entries are ignored by
    `RecordMap.insert`. -/
def mergeBatch (m : RecordMap.MapState) (records : List Record) : RecordMap.MapState :=
  records.foldl RecordMap.insert m

def admittedConn (a : Acl) (p : Node) (gate : Option Cap) : Bool :=
  a.admittedB p &&
    match gate with
    | none => true
    | some cap => a.allowsB p cap

/-- Local grants reject duplicate capability lists and invalid labels. The
    runtime validates both before staging the ACL. -/
def grantInputValid (caps : Option (List Cap)) (label : Option String) : Bool :=
  (match caps with
   | none => true
   | some cs => decide cs.Nodup) &&
    labelValidB label

namespace State

def commitLocal (s : State) (candidate : Acl) (outcome : CommitOutcome) : State :=
  let d := (Durable.mk s.memory s.disk).commit candidate outcome
  { s with memory := d.memory, disk := d.disk, admission := Admission.refresh d.memory }

end State

/-- Executable protocol step. Illegal and denied events return `none`; they do
    not mutate state. Denial is represented by `none`, not by a sentinel event. -/
def step? (s : State) : Event → Option State
  | .grant p caps label outcome =>
    if grantInputValid caps label then
      match s.memory.grant? p caps label with
      | none => none
      | some candidate =>
        some ((s.commitLocal candidate outcome).aclChange)
    else none
  | .revoke p caps outcome =>
    let candidate := s.memory.revoke p caps
    let next := s.commitLocal candidate outcome
    match outcome with
    | .success => some (next.revokePeer p)
    | _ => some next
  | .drop p outcome =>
    match s.memory.drop? p with
    | none => none
    | some candidate =>
      let next := s.commitLocal candidate outcome
      match outcome with
      | .success => some (next.revokePeer p)
      | _ => some next
  | .restart => some s.restart
  | .loadCorrupt => none
  | .connect c p gate =>
    if s.conns c = none ∧ admittedConn s.memory p gate then
      some (s.setConn c (some
        { peer := p, gateCap := gate, baseline := s.memory.caps p, isOpen := true }))
    else none
  | .disconnect c =>
    match s.conns c with
    | none => none
    | some conn => some ((s.setConn c (some { conn with isOpen := false })).revokePeer conn.peer)
  | .openStream id c cap target =>
    match s.conns c with
    | none => none
    | some conn =>
      if conn.isOpen ∧ cap.streamCap = true ∧
          target = s.memory.node ∧ s.memory.allowsB conn.peer cap ∧
          s.memory.admittedB conn.peer ∧ s.streams id = none then
        some (s.setStream id (some
          { conn := c, peer := conn.peer, cap := cap, target := target
            phase := .open, granted := false }))
      else none
  | .startStream id =>
    match s.streams id with
    | none => none
    | some st =>
      match Authority.startStream s.memory st with
      | none => none
      | some st' => some (s.setStream id (some { st' with granted := true }))
  | .effectStream id =>
    match s.streams id with
    | some st =>
      if st.phase = .active ∧ st.granted ∧ st.target = s.memory.node then some s else none
    | none => none
  | .startSession id p cap target boundary =>
    if s.sessions id = none then
      match Authority.startSession s.memory
          { peer := p, cap := cap, target := target, phase := .fresh
            granted := false, sealed := false, drained := false, boundary := boundary } with
      | none => none
      | some session => some (s.setSession id (some session))
    else none
  | .effectSession id =>
    match s.sessions id with
    | some session =>
      if Authority.effectSession session = some session then
        if session.target = s.memory.node then some s else none
      else none
    | none => none
  | .controlSession id =>
    match s.sessions id with
    | some session => if Authority.controlSession session = some session then some s else none
    | none => none
  | .cancelSession id =>
    match s.sessions id with
    | none => none
    | some session =>
      match Authority.cancelSession session with
      | none => none
      | some next => some (s.setSession id (some next))
  | .releaseSession id =>
    match s.sessions id with
    | none => none
    | some session =>
      match Authority.releaseSession session with
      | none => none
      | some next => some (s.setSession id (some next))
  | .gossip sender records =>
    if sender ≠ s.memory.node ∧ records.length ≤ GOSSIP_RATE then
      let next := mergeBatch s.records records
      some { s with records := next, rate := fun n => if n = sender then s.rate n + records.length else s.rate n }
    else none
  | .snapshot sender records bytes =>
    if sender ≠ s.memory.node ∧ snapshotAllowed records bytes then
      some { s with records := mergeBatch s.records records }
    else none
  | .announce sender record =>
    if sender ≠ s.memory.node ∧ record.valid = true then
      some { s with records := RecordMap.insert s.records record }
    else none
  | .resign observed verified =>
    match s.records.entries s.memory.node with
    | none => none
    | some self =>
      match resign observed self.revision verified with
      | none => none
      | some next =>
        some { s with records := RecordMap.insert s.records { self with revision := next, valid := true } }
  | .tick p => some { s with rate := fun n => if n = p then 0 else s.rate n }
  | .aclChange => some s.aclChange
  | .nameRemember name p =>
    match s.names name with
    | none => some { s with names := fun n => if n = name then some p else s.names n }
    | some existing => if existing = p then some s else none
  | .nameForget name => some { s with names := fun n => if n = name then none else s.names n }
  | .describe p => if s.memory.admittedB p then some s else none

inductive Step (s : State) : Event → State → Prop where
  | intro {event next} : step? s event = some next → Step s event next

def Step.after {s : State} {event : Event} {next : State} (_ : Step s event next) : State := next

inductive Trace (initial : State) : State → List Event → Prop where
  | empty : Trace initial initial []
  | next {before after : State} {event : Event} {rest : List Event} :
      Trace initial before rest → Step before event after → Trace initial after (event :: rest)

namespace Guarantees

/-- AUTH-DENY: absent grant, absent capability, or blocked key denies. -/
theorem allows_false_iff (a : Acl) (p : Node) (c : Cap) :
    ¬a.allows p c ↔ p ∈ a.blocked ∨ p ∉ a.peers ∨ c ∉ a.caps p := by
  constructor
  · intro denied
    by_cases blocked : p ∈ a.blocked
    · exact Or.inl blocked
    · by_cases peer : p ∈ a.peers
      · by_cases cap : c ∈ a.caps p
        · exact absurd ⟨blocked, peer, cap⟩ denied
        · exact Or.inr (Or.inr cap)
      · exact Or.inr (Or.inl peer)
  · rintro (blocked | peer | cap) allowed
    · exact allowed.1 blocked
    · exact peer allowed.2.1
    · exact cap allowed.2.2

/-- AUTH-EXACT: an effect selected by the stream gate implies the local ACL
    allowed the exact capability when the stream was started. -/
theorem stream_gate_requires_allows {a : Acl} {st st' : Stream}
    (h : Authority.startStream a st = some st') : a.allows st.peer st.cap :=
  Authority.start_stream_requires_allows h

theorem session_gate_requires_allows {a : Acl} {st st' : Session}
    (h : Authority.startSession a st = some st') : a.allows st.peer st.cap :=
  Authority.start_session_requires_allows h

theorem session_gate_requires_shell {a : Acl} {st st' : Session}
    (h : Authority.startSession a st = some st') : st.cap = .shell :=
  Authority.start_session_requires_shell h

/-- AUTH-EXACT: an accepted stream request requires the capability and the
    local target at request time; `startStream` re-checks them after any
    interleaved ACL change. -/
theorem open_stream_requires_allows {s : State} {id : StreamId} {c : ConnId}
    {cap : Cap} {target : Node} {next : State}
    (h : step? s (.openStream id c cap target) = some next) :
    ∃ conn, s.conns c = some conn ∧ s.memory.allows conn.peer cap := by
  simp only [step?] at h
  cases hc : s.conns c with
  | none => simp [hc] at h
  | some conn =>
    simp only [hc] at h
    by_cases hgate : conn.isOpen ∧ cap.streamCap = true ∧ target = s.memory.node ∧
        s.memory.allowsB conn.peer cap ∧ s.memory.admittedB conn.peer ∧ s.streams id = none
    · rw [if_pos hgate] at h
      exact ⟨conn, rfl, (Acl.allowsB_eq s.memory conn.peer cap).mp hgate.2.2.2.1⟩
    · rw [if_neg hgate] at h
      cases h

/-- AUTH-ORTH: a grant of one capability does not enable another. -/
theorem grant_orthogonal (a : Acl) (p : Node) (cs : List Cap) (label : Option String)
    {a' : Acl} (h : a.grant? p (some cs) label = some a') {c : Cap}
    (absent : c ∉ cs) : ¬a'.allows p c := by
  intro allowed
  exact absent ((Acl.grant_allows_self_some a p cs label h c).mp allowed)

/-- AUTH-ADMIT: admission alone never confers a capability on a seed. -/
theorem admit_not_allows (a : Acl) (p : Node) (c : Cap)
    (seed : p ∈ a.seeds) (absent : p ∉ a.peers) : ¬a.allows p c :=
  Acl.admits_not_allows_of_seed a p c seed absent

/-- AUTH-NODELEG: B's decision uses B's ACL only. -/
structure Fleet where
  aclA : Acl
  aclB : Acl

inductive FleetEvent where
  | requestB (p : Node) (cap : Cap)

def fleetStep (f : Fleet) : FleetEvent → Option Fleet
  | .requestB p cap => if f.aclB.allowsB p cap then some f else none

theorem no_proxy_step (f : Fleet) (p : Node) (cap : Cap) {f' : Fleet}
    (h : fleetStep f (.requestB p cap) = some f') : f.aclB.allows p cap := by
  change (if f.aclB.allowsB p cap then some f else none) = some f' at h
  by_cases hc : f.aclB.allowsB p cap = true
  · exact (Acl.allowsB_eq f.aclB p cap).mp hc
  · rw [if_neg hc] at h
    cases h

/-- AUTH-DURABLE: a successful local mutation installs the same complete ACL
    in memory and on disk. -/
theorem commit_success_memory_disk (s : State) (candidate : Acl)
    (outcome : CommitOutcome) (success : outcome = .success) :
    (s.commitLocal candidate outcome).memory = candidate ∧
      (s.commitLocal candidate outcome).disk = some candidate := by
  subst success
  exact Durable.commit_success (Durable.mk s.memory s.disk) candidate

/-- AUTH-DURABLE: a failure before rename changes neither memory nor disk. -/
theorem commit_fail_before_unchanged (s : State) (candidate : Acl) :
    (s.commitLocal candidate .failBeforeRename).memory = s.memory ∧
      (s.commitLocal candidate .failBeforeRename).disk = s.disk := by
  simp [State.commitLocal, Durable.commit]

/-- AUTH-DURABLE: a rename followed by a failed directory sync leaves memory
    unchanged and disk holding the new complete ACL. -/
theorem commit_fail_after_disk_complete (s : State) (candidate : Acl) :
    (s.commitLocal candidate .failAfterRename).memory = s.memory ∧
      (s.commitLocal candidate .failAfterRename).disk = some candidate := by
  exact Durable.commit_fail_after_memory_unchanged (Durable.mk s.memory s.disk) candidate

/-- AUTH-RESTART: restart loads exactly the committed ACL (or the empty
    fallback when no file exists). -/
theorem restart_loads_disk (s : State) :
    s.restart.memory = s.disk.getD (Acl.empty s.memory.node s.memory.seeds) := by
  simp [State.restart]

/-- AUTH-RESTART: a corrupt ACL refuses startup. -/
theorem loadCorrupt_refuses (s : State) : step? s .loadCorrupt = none := rfl

/-- AUTH-RESTART: a missing `access.json` starts from the empty fallback. -/
theorem startup_missing (node : Node) (seeds : List Node)
    (hbound : seeds.length ≤ MAX_SEEDS) (hseed : seeds.Nodup) :
    State.startup node seeds .missing = some (State.initial node seeds) := by
  simp [State.startup, hbound, hseed]

/-- AUTH-RESTART: an accepted document is installed as both memory and disk.
    The document's own `seeds` field is overwritten by the runtime bootstrap
    seeds before validation, matching `Access::load`. -/
theorem startup_document (node : Node) (seeds : List Node) (doc : AclDoc) (acl : Acl)
    (hbound : seeds.length ≤ MAX_SEEDS) (hseed : seeds.Nodup)
    (h : validateDoc node { doc with seeds := seeds } = .ok acl) :
    ∃ state, State.startup node seeds (.document doc) = some state ∧
      state.memory = acl ∧ state.disk = some acl ∧
      (∀ c, state.conns c = none) ∧ (∀ id, state.streams id = none) ∧
      (∀ id, state.sessions id = none) := by
  simp only [State.startup]
  rw [if_pos ⟨hbound, hseed⟩]
  simp only [State.loaded, h]
  exact ⟨_, rfl, rfl, rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl⟩

/-- AUTH-RESTART: any rejected document (corrupt, foreign, wrong version,
    unknown field/capability, self/overlap, over-bound, invalid label) refuses
    startup with no successor state. -/
theorem startup_rejected (node : Node) (seeds : List Node) (doc : AclDoc)
    (error : DocError) (h : validateDoc node { doc with seeds := seeds } = .error error)
    (hbound : seeds.length ≤ MAX_SEEDS) (hseed : seeds.Nodup) :
    State.startup node seeds (.document doc) = none := by
  unfold State.startup
  rw [if_pos ⟨hbound, hseed⟩]
  simp [State.loaded, h]

/-- AUTH-RESTART: a corrupt document refuses startup; no successor state exists. -/
theorem startup_corrupt_refuses (node : Node) (seeds : List Node) :
    State.startup node seeds .corrupt = none := by
  unfold State.startup
  split <;> rfl

/-- AUTH-BLOCKED: a blocked key permits no capability. -/
theorem blocked_wins (a : Acl) (p : Node) (c : Cap) (h : p ∈ a.blocked) :
    ¬a.allows p c :=
  Acl.blocked_not_allows a p c h

/-- AUTH-SELF: no local event can grant or drop the local node. -/
theorem self_grant_refused (s : State) (caps : Option (List Cap)) (label : Option String)
    (outcome : CommitOutcome) : step? s (.grant s.memory.node caps label outcome) = none := by
  simp [step?, Acl.grant_not_self]

theorem self_drop_refused (s : State) (outcome : CommitOutcome) :
    step? s (.drop s.memory.node outcome) = none := by
  simp [step?, Acl.drop_not_self]

/-- AUTH-CONNGATE: a telemetry/machine connection is accepted only when the
    capability is present. -/
theorem conn_gate (s : State) (c : ConnId) (p : Node) (cap : Cap) {next : State}
    (h : step? s (.connect c p (some cap)) = some next) : s.memory.allows p cap := by
  simp only [step?] at h
  split at h
  · rename_i hcond
    have hgate : admittedConn s.memory p (some cap) = true := hcond.2
    unfold admittedConn at hgate
    rw [Bool.and_eq_true] at hgate
    exact (Acl.allowsB_eq s.memory p cap).mp hgate.2
  · contradiction

/-- AUTH-COPYSCOPE: denied copy requests cannot enter the copy state machine. -/
theorem copy_denied_no_effect (authorized targetMatches : Bool)
    (denied : authorized = false ∨ targetMatches = false) (bytes : Nat) :
    Copy.admit authorized targetMatches bytes true = none :=
  Copy.copy_gate_before_effect authorized targetMatches denied

/-- MAP-VERIFY: an invalid record never enters the map. -/
theorem merge_invalid_noop (m : RecordMap.MapState) (r : Record) (invalid : r.valid = false) :
    RecordMap.insert m r = m :=
  RecordMap.invalid_noop m r invalid

/-- MAP-ORDER: merge keeps the maximum revision/tie winner. -/
theorem map_order (a b : Record) :
    (Record.better a b).revision = (Record.better b a).revision ∧
      (Record.better a b).tie = (Record.better b a).tie :=
  Record.merge_comm a b

/-- MAP-CONFLUENCE: merge laws hold independent of arrival order. -/
theorem map_confluence (a b c : Record) :
    (Record.better (Record.better a b) c).revision =
        (Record.better a (Record.better b c)).revision ∧
      (Record.better (Record.better a b) c).tie =
        (Record.better a (Record.better b c)).tie :=
  Record.merge_assoc a b c

/-- MAP-SELF: unverified self records cannot force a re-sign. -/
theorem self_unverified_noop (observed current : Nat) :
    resign observed current false = none :=
  resign_unverified observed current

/-- MAP-BOUND: the record map stays within the declared ceiling. -/
theorem map_bound (m : RecordMap.MapState) (h : m.nodes.length ≤ MAX_RECORDS) (r : Record) :
    (RecordMap.insert m r).nodes.length ≤ MAX_RECORDS :=
  RecordMap.nodes_bound m h r

/-- META-TOTAL: denied events return `none`; accepted events produce one next
    state deterministically. -/
theorem step_deterministic (s : State) (event : Event) {a b : State}
    (ha : step? s event = some a) (hb : step? s event = some b) : a = b := by
  rw [ha] at hb
  exact Option.some.inj hb

end Guarantees

end Switchboard.Peering
