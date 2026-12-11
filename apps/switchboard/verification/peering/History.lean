import Spec
import Invariants
import Reachability

set_option warningAsError true
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace Switchboard.Peering

/-!
Historical authorization witness (G13).

`WF` is a current-state invariant. A live session or granted stream carries
`granted = true`, but that flag alone does not say that a start gate actually
succeeded against the ACL at the time of the start. This module adds an
independent ghost history over a trace:

* `StartWitness` records a successful `startStream`/`startSession` gate and the
  complete ACL snapshot used by that gate;
* `HistoryTrace` ties each recorded witness to the exact transition that
  produced it;
* `HistoryOK` is the trace-relative invariant that every current grant has a
  matching witness in the history;
* `trace_history` proves every `Trace` carries such a history, and
  `granted_stream_start_authorized` / `live_session_start_authorized` expose the
  historical authorization fact.

The result is "authorized at start", not "authorized now". A later revoke may
deny the pair while an already-started effect remains in flight, which is the
declared `AUTH-INFLIGHT` semantics.
-/

/-- A successful start gate. `stream`/`session` select the started slot; the
    other selector is `none`. `acl` is the complete local ACL at the transition,
    before any later mutation. -/
structure StartWitness where
  stream : Option StreamId
  session : Option SessionId
  peer : Node
  cap : Cap
  target : Node
  acl : Acl
deriving Inhabited

/-- Witness for a successful stream start in `s`, if one exists. -/
def streamWitness? (s : State) (id : StreamId) : Option StartWitness :=
  match s.streams id with
  | none => none
  | some st =>
    match Authority.startStream s.memory st with
    | none => none
    | some _ =>
      some
        { stream := some id
          session := none
          peer := st.peer
          cap := st.cap
          target := st.target
          acl := s.memory }

/-- Witness for a successful session start in `s`, if one exists. -/
def sessionWitness? (s : State) (id : SessionId) (p : Node) (cap : Cap)
    (target : Node) (boundary : BoundaryId) : Option StartWitness :=
  if s.sessions id = none then
    match Authority.startSession s.memory
        { peer := p, cap := cap, target := target, phase := .fresh
          granted := false, sealed := false, drained := false, boundary := boundary } with
    | none => none
    | some _ =>
      some
        { stream := none
          session := some id
          peer := p
          cap := cap
          target := target
          acl := s.memory }
  else none

/-- The witnesses contributed by one event: at most the single successful
    start gate it fires. Other events contribute none. -/
def startWitnesses (s : State) : Event → List StartWitness
  | .startStream id =>
    match streamWitness? s id with
    | none => []
    | some w => [w]
  | .startSession id p cap target boundary =>
    match sessionWitness? s id p cap target boundary with
    | none => []
    | some w => [w]
  | _ => []

theorem streamWitness?_sound {s : State} {id : StreamId} {w : StartWitness}
    (h : streamWitness? s id = some w) :
    ∃ st st', s.streams id = some st ∧ Authority.startStream s.memory st = some st' ∧
      w.stream = some id ∧ w.session = none ∧ w.peer = st.peer ∧ w.cap = st.cap ∧
      w.target = st.target ∧ w.acl = s.memory ∧ w.target = w.acl.node ∧
      w.acl.allows w.peer w.cap := by
  unfold streamWitness? at h
  split at h
  · cases h
  · rename_i st stored
    split at h
    · cases h
    · rename_i st' started
      simp only [Option.some.injEq] at h
      subst h
      exact ⟨st, st', stored, started, rfl, rfl, rfl, rfl, rfl, rfl,
        Authority.start_stream_requires_target started,
        Authority.start_stream_requires_allows started⟩

theorem sessionWitness?_sound {s : State} {id : SessionId} {p : Node} {cap : Cap}
    {target : Node} {boundary : BoundaryId} {w : StartWitness}
    (h : sessionWitness? s id p cap target boundary = some w) :
    s.sessions id = none ∧ w.stream = none ∧ w.session = some id ∧ w.peer = p ∧
      w.cap = cap ∧ w.target = target ∧ w.acl = s.memory ∧ w.target = w.acl.node ∧
      w.acl.allows w.peer w.cap := by
  unfold sessionWitness? at h
  split at h
  · rename_i absent
    split at h
    · cases h
    · rename_i session started
      simp only [Option.some.injEq] at h
      subst h
      exact ⟨absent, rfl, rfl, rfl, rfl, rfl, rfl,
        Authority.start_session_requires_target started,
        Authority.start_session_requires_allows started⟩
  · cases h

/-- A ghost history: the witnessed start events along a trace, in order. -/
inductive HistoryTrace (initial : State) : State → List Event → List StartWitness → Prop where
  | empty : HistoryTrace initial initial [] []
  | next {before after : State} {event : Event} {rest : List Event}
      {ws : List StartWitness} :
      HistoryTrace initial before rest ws →
      step? before event = some after →
      HistoryTrace initial after (event :: rest) (ws ++ startWitnesses before event)

/-- Every executable trace has a ghost history. -/
theorem HistoryTrace.ofTrace {initial : State} {s : State} {events : List Event}
    (trace : Trace initial s events) :
    ∃ ws, HistoryTrace initial s events ws := by
  induction trace with
  | empty => exact ⟨[], .empty⟩
  | next htrace hstep ih =>
    rcases ih with ⟨ws, hws⟩
    cases hstep with
    | intro heq =>
      exact ⟨ws ++ startWitnesses _ _, HistoryTrace.next hws heq⟩

/-- A current grant is matched by a historical start witness for the same slot,
    peer, capability, and target. The witness retains the ACL snapshot that
    admitted the start even if later transitions revoke the capability. -/
structure HistoryOK (s : State) (ws : List StartWitness) : Prop where
  streams : ∀ id st, s.streams id = some st → st.granted = true →
    ∃ w, w ∈ ws ∧ w.stream = some id ∧ w.peer = st.peer ∧ w.cap = st.cap ∧
      w.target = st.target ∧ w.target = w.acl.node ∧ w.acl.allows w.peer w.cap
  sessions : ∀ id session, s.sessions id = some session → session.granted = true →
    ∃ w, w ∈ ws ∧ w.session = some id ∧ w.peer = session.peer ∧ w.cap = session.cap ∧
      w.target = session.target ∧ w.target = w.acl.node ∧ w.acl.allows w.peer w.cap

namespace HistoryOK

theorem initial (node : Node) (seeds : List Node) :
    HistoryOK (State.initial node seeds) [] := by
  refine ⟨?_, ?_⟩
  · intro id st stored granted
    simp [State.initial] at stored
  · intro id session stored granted
    simp [State.initial] at stored

/-- Replace the state with one whose stream and session maps are unchanged. -/
theorem frame {s s' : State} {ws : List StartWitness} (h : HistoryOK s ws)
    (hs : s'.streams = s.streams) (hse : s'.sessions = s.sessions) :
    HistoryOK s' ws := by
  refine ⟨?_, ?_⟩
  · intro id st stored granted
    rw [hs] at stored
    exact h.streams id st stored granted
  · intro id session stored granted
    rw [hse] at stored
    exact h.sessions id session stored granted

/-- Adding witnesses preserves the current-state match. -/
theorem mono {s : State} {ws ws' : List StartWitness} (h : HistoryOK s ws)
    (sub : ∀ w, w ∈ ws → w ∈ ws') : HistoryOK s ws' := by
  refine ⟨?_, ?_⟩
  · intro id st stored granted
    obtain ⟨w, hw, rest⟩ := h.streams id st stored granted
    exact ⟨w, sub w hw, rest⟩
  · intro id session stored granted
    obtain ⟨w, hw, rest⟩ := h.sessions id session stored granted
    exact ⟨w, sub w hw, rest⟩

theorem commitLocal {s : State} {ws : List StartWitness} (candidate : Acl)
    (outcome : CommitOutcome) (h : HistoryOK s ws) :
    HistoryOK (s.commitLocal candidate outcome) ws :=
  h.frame (by simp [State.commitLocal]) (by simp [State.commitLocal])

theorem setConn {s : State} {ws : List StartWitness} (c : ConnId) (value : Option Conn)
    (h : HistoryOK s ws) : HistoryOK (s.setConn c value) ws :=
  h.frame (by simp [State.setConn]) (by simp [State.setConn])

theorem restart {s : State} {ws : List StartWitness} (_h : HistoryOK s ws) :
    HistoryOK s.restart ws := by
  refine ⟨?_, ?_⟩
  · intro id st stored granted
    simp [State.restart] at stored
  · intro id session stored granted
    simp [State.restart] at stored

/-- A one-slot stream replacement preserves the history when the new value is
    either ungranted or has a matching witness in the existing history. -/
theorem setStream {s : State} {ws : List StartWitness} (h : HistoryOK s ws)
    (id : StreamId) (value : Option Stream)
    (hnew : ∀ st, value = some st → st.granted = true →
      ∃ w, w ∈ ws ∧ w.stream = some id ∧ w.peer = st.peer ∧ w.cap = st.cap ∧
        w.target = st.target ∧ w.target = w.acl.node ∧ w.acl.allows w.peer w.cap) :
    HistoryOK (s.setStream id value) ws := by
  refine ⟨?_, ?_⟩
  · intro id' st stored granted
    unfold State.setStream at stored
    dsimp only at stored
    by_cases same : id' = id
    · subst id'
      rw [if_pos rfl] at stored
      cases stored
      exact hnew _ rfl granted
    · rw [if_neg same] at stored
      exact h.streams id' st stored granted
  · intro id' session stored granted
    unfold State.setStream at stored
    dsimp only at stored
    exact h.sessions id' session stored granted

/-- A one-slot session replacement preserves the history when the new value is
    either ungranted or has a matching witness in the existing history. -/
theorem setSession {s : State} {ws : List StartWitness} (h : HistoryOK s ws)
    (id : SessionId) (value : Option Session)
    (hnew : ∀ session, value = some session → session.granted = true →
      ∃ w, w ∈ ws ∧ w.session = some id ∧ w.peer = session.peer ∧
        w.cap = session.cap ∧ w.target = session.target ∧ w.target = w.acl.node ∧
        w.acl.allows w.peer w.cap) :
    HistoryOK (s.setSession id value) ws := by
  refine ⟨?_, ?_⟩
  · intro id' st stored granted
    unfold State.setSession at stored
    dsimp only at stored
    exact h.streams id' st stored granted
  · intro id' session stored granted
    unfold State.setSession at stored
    dsimp only at stored
    by_cases same : id' = id
    · subst id'
      rw [if_pos rfl] at stored
      cases stored
      exact hnew _ rfl granted
    · rw [if_neg same] at stored
      exact h.sessions id' session stored granted

theorem revokePeer_stream_fields {s : State} {p : Node} {id : StreamId} {st : Stream}
    (h : (s.revokePeer p).streams id = some st) :
    ∃ st0, s.streams id = some st0 ∧ st.peer = st0.peer ∧ st.cap = st0.cap ∧
      st.target = st0.target ∧ st.granted = st0.granted := by
  unfold State.revokePeer at h
  dsimp only at h
  split at h
  · rename_i old stored
    simp only [Option.some.injEq] at h
    subst h
    exact ⟨old, stored, rfl, rfl, rfl, rfl⟩
  · cases h

theorem revokePeer {s : State} {ws : List StartWitness} (p : Node)
    (h : HistoryOK s ws) : HistoryOK (s.revokePeer p) ws := by
  refine ⟨?_, ?_⟩
  · intro id st stored granted
    obtain ⟨st0, stored0, peer, cap, target, granted0⟩ :=
      revokePeer_stream_fields stored
    have granted0' : st0.granted = true := by
      rw [← granted0]; exact granted
    obtain ⟨w, hw, hstream, hpeer, hcap, htarget, hnode, hallows⟩ :=
      h.streams id st0 stored0 granted0'
    exact ⟨w, hw, hstream, by rw [hpeer, peer], by rw [hcap, cap],
      by rw [htarget, target], hnode, hallows⟩
  · intro id session stored granted
    exact h.sessions id session (by simpa [State.revokePeer] using stored) granted

theorem aclChange_stream_fields {s : State} {id : StreamId} {st : Stream}
    (h : s.aclChange.streams id = some st) :
    ∃ st0, s.streams id = some st0 ∧ st.peer = st0.peer ∧ st.cap = st0.cap ∧
      st.target = st0.target ∧ st.granted = st0.granted := by
  unfold State.aclChange at h
  dsimp only at h
  split at h
  · rename_i old stored
    simp only [Option.some.injEq] at h
    subst h
    exact ⟨old, stored, rfl, rfl, rfl, rfl⟩
  · cases h

theorem aclChange {s : State} {ws : List StartWitness} (h : HistoryOK s ws) :
    HistoryOK s.aclChange ws := by
  refine ⟨?_, ?_⟩
  · intro id st stored granted
    obtain ⟨st0, stored0, peer, cap, target, granted0⟩ :=
      aclChange_stream_fields stored
    have granted0' : st0.granted = true := by
      rw [← granted0]; exact granted
    obtain ⟨w, hw, hstream, hpeer, hcap, htarget, hnode, hallows⟩ :=
      h.streams id st0 stored0 granted0'
    exact ⟨w, hw, hstream, by rw [hpeer, peer], by rw [hcap, cap],
      by rw [htarget, target], hnode, hallows⟩
  · intro id session stored granted
    exact h.sessions id session (by simpa [State.aclChange] using stored) granted

/-- The main ghost-history preservation lemma: a successful transition either
    appends the witness for a start gate that fired, or leaves every current
    grant matched by an earlier witness. -/
theorem step {s : State} {event : Event} {next : State} {ws : List StartWitness}
    (h : HistoryOK s ws) (heq : step? s event = some next) :
    HistoryOK next (ws ++ startWitnesses s event) := by
  cases event with
  | grant p caps label outcome =>
    simp only [step?] at heq
    split at heq
    · cases grant : s.memory.grant? p caps label with
      | none => simp [grant] at heq
      | some candidate =>
        simp [grant] at heq
        cases heq
        simpa [startWitnesses] using (h.commitLocal candidate outcome).aclChange
    · cases heq
  | revoke p caps outcome =>
    cases outcome with
    | success =>
      simp only [step?, startWitnesses] at heq ⊢
      cases heq
      simpa [startWitnesses] using (h.commitLocal (s.memory.revoke p caps) .success).revokePeer p
    | failBeforeRename =>
      simp only [step?, startWitnesses] at heq ⊢
      cases heq
      simpa [startWitnesses] using h.commitLocal (s.memory.revoke p caps) .failBeforeRename
    | failAfterRename =>
      simp only [step?, startWitnesses] at heq ⊢
      cases heq
      simpa [startWitnesses] using h.commitLocal (s.memory.revoke p caps) .failAfterRename
  | drop p outcome =>
    simp only [step?] at heq
    cases hdrop : s.memory.drop? p with
    | none => simp [hdrop] at heq
    | some candidate =>
      cases outcome with
      | success =>
        simp [hdrop, startWitnesses] at heq ⊢
        cases heq
        simpa [startWitnesses] using (h.commitLocal candidate .success).revokePeer p
      | failBeforeRename =>
        simp [hdrop, startWitnesses] at heq ⊢
        cases heq
        simpa [startWitnesses] using h.commitLocal candidate .failBeforeRename
      | failAfterRename =>
        simp [hdrop, startWitnesses] at heq ⊢
        cases heq
        simpa [startWitnesses] using h.commitLocal candidate .failAfterRename
  | restart =>
    simp only [step?, startWitnesses] at heq ⊢
    cases heq
    simpa [startWitnesses] using h.restart
  | loadCorrupt =>
    simp only [step?] at heq
    simp at heq
  | connect c p gate =>
    simp only [step?] at heq
    split at heq
    · cases heq
      simpa [startWitnesses] using h.setConn c (some
        { peer := p, gateCap := gate, baseline := s.memory.caps p, isOpen := true })
    · cases heq
  | disconnect c =>
    simp only [step?] at heq
    cases stored : s.conns c with
    | none => simp [stored] at heq
    | some conn =>
      simp [stored] at heq
      cases heq
      simpa [startWitnesses] using (h.setConn c (some { conn with isOpen := false })).revokePeer conn.peer
  | openStream id c cap target =>
    simp only [step?] at heq
    cases stored : s.conns c with
    | none => simp [stored] at heq
    | some conn =>
      simp [stored] at heq
      rcases heq with ⟨_, rfl⟩
      have hmono : HistoryOK s (ws ++ startWitnesses s (.openStream id c cap target)) := by
        simpa [startWitnesses] using h
      refine hmono.setStream id (some
        { conn := c, peer := conn.peer, cap := cap, target := target
          phase := .open, granted := false }) ?_
      intro st hvalue granted
      simp only [Option.some.injEq] at hvalue
      subst hvalue
      simp at granted
  | startStream id =>
    simp only [step?] at heq
    cases stored : s.streams id with
    | none => simp [stored] at heq
    | some st =>
      simp [stored] at heq
      cases started : Authority.startStream s.memory st with
      | none => simp [started] at heq
      | some st' =>
        simp [started] at heq
        cases heq
        let w : StartWitness :=
          { stream := some id, session := none, peer := st.peer, cap := st.cap
            target := st.target, acl := s.memory }
        have hw : startWitnesses s (.startStream id) = [w] := by
          simp [startWitnesses, streamWitness?, stored, started, w]
        have hmono : HistoryOK s (ws ++ startWitnesses s (.startStream id)) :=
          h.mono (fun x hx => List.mem_append.mpr (Or.inl hx))
        rw [hw] at hmono ⊢
        refine hmono.setStream id (some { st' with granted := true }) ?_
        intro st0 hvalue granted
        simp only [Option.some.injEq] at hvalue
        subst hvalue
        have hpeer : st'.peer = st.peer := Authority.start_stream_peer_unchanged started
        have hcap : st'.cap = st.cap := Authority.start_stream_cap_unchanged started
        have htarget : st'.target = st.target := Authority.start_stream_target_unchanged started
        have htargetNode : st.target = s.memory.node :=
          Authority.start_stream_requires_target started
        have hallows : s.memory.allows st.peer st.cap :=
          Authority.start_stream_requires_allows started
        exact ⟨w, List.mem_append.mpr (Or.inr (by simp)),
          by simp [w], by simp [w, hpeer], by simp [w, hcap],
          by simp [w, htarget, htargetNode], by simp [w, htargetNode],
          by simpa [w] using hallows⟩
  | effectStream id =>
    simp only [step?] at heq
    cases stored : s.streams id with
    | none => simp [stored] at heq
    | some st =>
      simp [stored] at heq
      rcases heq with ⟨_, rfl⟩
      simpa [startWitnesses] using h
  | startSession id p cap target boundary =>
    simp only [step?] at heq
    split at heq
    · rename_i absent
      cases started : Authority.startSession s.memory
          { peer := p, cap := cap, target := target, phase := .fresh
            granted := false, sealed := false, drained := false
            boundary := boundary } with
      | none => simp [started] at heq
      | some session =>
        simp [started] at heq
        cases heq
        let w : StartWitness :=
          { stream := none, session := some id, peer := p, cap := cap
            target := target, acl := s.memory }
        have hw : startWitnesses s (.startSession id p cap target boundary) = [w] := by
          simp [startWitnesses, sessionWitness?, absent, started, w]
        have hmono : HistoryOK s
            (ws ++ startWitnesses s (.startSession id p cap target boundary)) :=
          h.mono (fun x hx => List.mem_append.mpr (Or.inl hx))
        rw [hw] at hmono ⊢
        refine hmono.setSession id (some session) ?_
        intro session0 hvalue granted
        simp only [Option.some.injEq] at hvalue
        subst hvalue
        have htarget : session.target = s.memory.node := by
          rw [Authority.start_session_target_unchanged started]
          exact Authority.start_session_requires_target started
        have htargetInput : target = s.memory.node :=
          Authority.start_session_requires_target started
        have hpeer : session.peer = p := by
          rw [Authority.start_session_peer_unchanged started]
        have hcap : session.cap = cap := by
          rw [Authority.start_session_cap_unchanged started]
        have hallows : s.memory.allows p cap :=
          Authority.start_session_requires_allows started
        exact ⟨w, List.mem_append.mpr (Or.inr (by simp)),
          by simp [w], by simp [w, hpeer], by simp [w, hcap],
          by simp [w, htarget, htargetInput], by simp [w, htargetInput], by simpa [w] using hallows⟩
    · cases heq
  | effectSession id =>
    simp only [step?] at heq
    cases stored : s.sessions id with
    | none => simp [stored] at heq
    | some session =>
      simp [stored] at heq
      rcases heq with ⟨_, _, rfl⟩
      simpa [startWitnesses] using h
  | controlSession id =>
    simp only [step?] at heq
    cases stored : s.sessions id with
    | none => simp [stored] at heq
    | some session =>
      simp [stored] at heq
      rcases heq with ⟨_, rfl⟩
      simpa [startWitnesses] using h
  | cancelSession id =>
    simp only [step?] at heq
    cases stored : s.sessions id with
    | none => simp [stored] at heq
    | some session =>
      simp [stored] at heq
      cases cancelled : Authority.cancelSession session with
      | none => simp [cancelled] at heq
      | some nextSession =>
        simp [cancelled] at heq
        cases heq
        refine (h.mono (fun x hx => List.mem_append.mpr (Or.inl hx))).setSession id (some nextSession) ?_
        intro session0 hvalue granted
        simp only [Option.some.injEq] at hvalue
        subst hvalue
        have golden : session.granted = true := by
          rw [← Authority.cancel_granted cancelled]
          exact granted
        obtain ⟨w, hw, hstream, hpeer, hcap, htarget, hnode, hallows⟩ :=
          h.sessions id session stored golden
        exact ⟨w, List.mem_append.mpr (Or.inl hw), hstream,
          by rw [Authority.cancel_peer_unchanged cancelled]; exact hpeer,
          by rw [Authority.cancel_cap_unchanged cancelled]; exact hcap,
          by rw [Authority.cancel_target_unchanged cancelled]; exact htarget,
          hnode, hallows⟩
  | releaseSession id =>
    simp only [step?] at heq
    cases stored : s.sessions id with
    | none => simp [stored] at heq
    | some session =>
      simp [stored] at heq
      cases released : Authority.releaseSession session with
      | none => simp [released] at heq
      | some nextSession =>
        simp [released] at heq
        cases heq
        refine (h.mono (fun x hx => List.mem_append.mpr (Or.inl hx))).setSession id (some nextSession) ?_
        intro session0 hvalue granted
        simp only [Option.some.injEq] at hvalue
        subst hvalue
        have golden : session.granted = true := by
          rw [← Authority.release_granted released]
          exact granted
        obtain ⟨w, hw, hstream, hpeer, hcap, htarget, hnode, hallows⟩ :=
          h.sessions id session stored golden
        exact ⟨w, List.mem_append.mpr (Or.inl hw), hstream,
          by rw [Authority.release_peer_unchanged released]; exact hpeer,
          by rw [Authority.release_cap_unchanged released]; exact hcap,
          by rw [Authority.release_target_unchanged released]; exact htarget,
          hnode, hallows⟩
  | gossip sender records =>
    simp only [step?] at heq
    split at heq
    · cases heq
      simpa [startWitnesses] using h.frame (by rfl) (by rfl)
    · simp at heq
  | snapshot sender records bytes =>
    simp only [step?] at heq
    split at heq
    · cases heq
      simpa [startWitnesses] using h.frame (by rfl) (by rfl)
    · cases heq
  | announce sender record =>
    simp only [step?] at heq
    split at heq
    · cases heq
      simpa [startWitnesses] using h.frame (by rfl) (by rfl)
    · cases heq
  | resign observed verified =>
    simp only [step?] at heq
    cases stored : s.records.entries s.memory.node with
    | none => simp [stored] at heq
    | some self =>
      simp [stored] at heq
      cases resigned : resign observed self.revision verified with
      | none => simp [resigned] at heq
      | some revision =>
        simp [resigned] at heq
        cases heq
        simpa [startWitnesses] using h.frame (by rfl) (by rfl)
  | tick p =>
    simp only [step?, startWitnesses] at heq ⊢
    cases heq
    simpa [startWitnesses] using h.frame (by rfl) (by rfl)
  | aclChange =>
    simp only [step?, startWitnesses] at heq ⊢
    cases heq
    have hnil : ws ++ [] = ws := List.append_nil ws
    rw [hnil]
    exact h.aclChange
  | nameRemember name p =>
    simp only [step?, startWitnesses] at heq ⊢
    split at heq
    · cases heq
      simpa [startWitnesses] using h.frame (by rfl) (by rfl)
    · split at heq
      · cases heq
        simpa [startWitnesses] using h.frame (by rfl) (by rfl)
      · cases heq
  | nameForget name =>
    simp only [step?, startWitnesses] at heq ⊢
    cases heq
    simpa [startWitnesses] using h.frame (by rfl) (by rfl)
  | describe p =>
    simp only [step?] at heq
    split at heq
    · cases heq
      simp [startWitnesses]
      exact h
    · cases heq

end HistoryOK

/-- The ghost history preserves `HistoryOK` from the initial state. -/
theorem HistoryOK.ofHistory {initial : State} {s : State} {events : List Event}
    {ws : List StartWitness} (h : HistoryTrace initial s events ws)
    (hinit : HistoryOK initial []) : HistoryOK s ws := by
  induction h with
  | empty => exact hinit
  | next _ heq ih => exact ih.step heq

/-- Every trace carries a matching ghost history. -/
theorem trace_history {initial : State} (hinit : HistoryOK initial []) {s : State}
    {events : List Event} (trace : Trace initial s events) :
    ∃ ws, HistoryTrace initial s events ws ∧ HistoryOK s ws := by
  obtain ⟨ws, hws⟩ := HistoryTrace.ofTrace trace
  exact ⟨ws, hws, HistoryOK.ofHistory hws hinit⟩

/-- G13: a granted stream in a reachable state has a historical start gate for
    the same peer and capability, authorized by the ACL snapshot at that
    transition. -/
theorem granted_stream_start_authorized {initial : State} (hinit : HistoryOK initial [])
    {s : State} {events : List Event} (trace : Trace initial s events)
    {id : StreamId} {st : Stream} (stored : s.streams id = some st)
    (granted : st.granted = true) :
    ∃ (w : StartWitness) (ws : List StartWitness), HistoryTrace initial s events ws ∧
      w ∈ ws ∧ w.stream = some id ∧ w.peer = st.peer ∧ w.cap = st.cap ∧
      w.target = st.target ∧ w.target = w.acl.node ∧ w.acl.allows w.peer w.cap := by
  obtain ⟨ws, htrace, hok⟩ := trace_history hinit trace
  obtain ⟨w, hw, rest⟩ := hok.streams id st stored granted
  exact ⟨w, ws, htrace, hw, rest⟩

/-- G13 for live sessions: `WF` gives `granted`, the ghost history supplies the
    authorizing start snapshot. -/
theorem live_session_start_authorized {initial : State} (hinit : HistoryOK initial [])
    (hwf : WF initial) {s : State} {events : List Event} (trace : Trace initial s events)
    {id : SessionId} {session : Session} (stored : s.sessions id = some session)
    (live : session.phase = .live) :
    ∃ (w : StartWitness) (ws : List StartWitness), HistoryTrace initial s events ws ∧
      w ∈ ws ∧ w.session = some id ∧ w.peer = session.peer ∧ w.cap = session.cap ∧
      w.target = session.target ∧ w.target = w.acl.node ∧ w.acl.allows w.peer w.cap := by
  have hgranted : session.granted = true :=
    (WF.trace_invariant hwf trace).sessions_target id session stored live |>.2
  obtain ⟨ws, htrace, hok⟩ := trace_history hinit trace
  obtain ⟨w, hw, rest⟩ := hok.sessions id session stored hgranted
  exact ⟨w, ws, htrace, hw, rest⟩

end Switchboard.Peering
