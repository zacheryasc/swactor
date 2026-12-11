import Spec

set_option warningAsError true
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace Switchboard.Peering

/-- Structural invariants checked by the depth and BFS checkers. The ACL,
    admission cache, record bounds, and the authority evidence carried by live
    streams and sessions are the safety-relevant state. -/
structure WF (s : State) : Prop where
  acl_wf : s.memory.WF
  disk_wf : ∀ a, s.disk = some a → a.WF
  admission_exact : s.admission.admitted = s.memory.admittedSet
  records_bound : s.records.nodes.length ≤ MAX_RECORDS
  records_valid : ∀ n r, s.records.entries n = some r → r.valid = true
  conns_admitted : ∀ c conn, s.conns c = some conn → conn.isOpen = true →
    s.memory.admitted conn.peer
  conns_gate : ∀ c conn cap, s.conns c = some conn → conn.gateCap = some cap →
    conn.isOpen = true → s.memory.allows conn.peer cap
  streams_target : ∀ id st, s.streams id = some st → st.granted = true →
    st.target = s.memory.node
  sessions_target : ∀ id session, s.sessions id = some session → session.phase = .live →
    session.target = s.memory.node ∧ session.granted = true

namespace WF

theorem initial (node : Node) (seeds : List Node) (hseed : seeds.Nodup)
    (hbound : seeds.length ≤ MAX_SEEDS) : WF (State.initial node seeds) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · exact Acl.WF.empty node seeds hseed hbound
  · intro a h; simp [State.initial] at h
  · simp [State.initial, Admission.refresh]
  · simp [State.initial, RecordMap.empty]
  · intro n r h; simp [State.initial, RecordMap.empty] at h
  · intro c conn h; simp [State.initial] at h
  · intro c conn cap h; simp [State.initial] at h
  · intro id st h; simp [State.initial] at h
  · intro id session h; simp [State.initial] at h

/-- Every startup outcome either refuses or installs a well-formed state. -/
theorem startup_wf (node : Node) (seeds : List Node) (hseed : seeds.Nodup)
    (hbound : seeds.length ≤ MAX_SEEDS) (kind : State.Startup) {s : State}
    (h : State.startup node seeds kind = some s) : WF s := by
  cases kind with
  | missing =>
    simp only [State.startup] at h
    rw [if_pos ⟨hbound, hseed⟩] at h
    simp only [Option.some.injEq] at h
    subst h
    exact initial node seeds hseed hbound
  | document doc =>
    simp only [State.startup] at h
    rw [if_pos ⟨hbound, hseed⟩] at h
    simp only [State.loaded] at h
    split at h
    · cases h
    · rename_i acl hvalidate
      simp only [Option.some.injEq] at h
      subst h
      have hwf : acl.WF := validateDoc_wf hvalidate
      exact ⟨hwf, (fun a ha => by
          have hEq : acl = a := by simpa using ha
          subst hEq
          exact hwf),
        rfl, by simp [RecordMap.empty],
        (fun n r hr => by simp [RecordMap.empty] at hr),
        (fun c conn hc => by simp at hc),
        (fun c conn cap hc => by simp at hc),
        (fun id st hs => by simp at hs),
        (fun id session hs => by simp at hs)⟩
  | corrupt =>
    simp [State.startup] at h

/-- A successful local mutation's memory is the candidate ACL. -/
theorem commit_memory_wf (s : State) (candidate : Acl) (outcome : CommitOutcome)
    (cand_wf : candidate.WF) (old_wf : s.memory.WF) :
    (s.commitLocal candidate outcome).memory.WF := by
  unfold State.commitLocal
  cases outcome <;> simp [Durable.commit]
  · exact cand_wf
  · exact old_wf
  · exact old_wf

/-- A commit outcome preserves the admission snapshot relation. -/
theorem commit_admission (s : State) (candidate : Acl) (outcome : CommitOutcome) :
    (s.commitLocal candidate outcome).admission =
      Admission.refresh (s.commitLocal candidate outcome).memory := by
  unfold State.commitLocal
  cases outcome <;> simp [Durable.commit]

end WF

/-- Start-stream evidence: a granted stream names the local node as target. -/
theorem start_stream_target (s : State) (id : StreamId) {next : State}
    (h : step? s (.startStream id) = some next) :
    ∃ st st', s.streams id = some st ∧ Authority.startStream s.memory st = some st' := by
  simp only [step?] at h
  cases hs : s.streams id with
  | none => simp [hs] at h
  | some st =>
    cases hstart : Authority.startStream s.memory st with
    | none => simp [hs, hstart] at h
    | some st' => exact ⟨st, st', rfl, hstart⟩

/-- A started stream is active and carries a successful gate witness. -/
theorem start_stream_evidence (s : State) (id : StreamId) {next : State}
    (h : step? s (.startStream id) = some next) :
    ∃ st st', s.streams id = some st ∧ Authority.startStream s.memory st = some st' ∧
      st.target = s.memory.node ∧ s.memory.allows st.peer st.cap := by
  obtain ⟨st, st', hs, hstart⟩ := start_stream_target s id h
  exact ⟨st, st', hs, hstart, Authority.start_stream_requires_target hstart,
    Authority.start_stream_requires_allows hstart⟩

/-- A live session's effect carries target and grant evidence. -/
theorem effect_session_evidence (s : State) (id : SessionId) {next : State}
    (h : step? s (.effectSession id) = some next) :
    ∃ session, s.sessions id = some session ∧ session.phase = .live ∧
      session.granted = true ∧ session.target = s.memory.node := by
  simp only [step?] at h
  cases hs : s.sessions id with
  | none => simp [hs] at h
  | some session =>
    by_cases heffect : Authority.effectSession session = some session
    · simp [hs, heffect] at h
      by_cases htarget : session.target = s.memory.node
      · exact ⟨session, rfl, Authority.effect_requires_live heffect,
          Authority.effect_requires_grant heffect, htarget⟩
      · simp [htarget] at h
    · simp [hs, heffect] at h

/-- A live session's effect target is the receiving node. -/
theorem effect_session_target (s : State) (id : SessionId) {next : State}
    (h : step? s (.effectSession id) = some next) :
    ∃ session, s.sessions id = some session ∧ session.target = s.memory.node := by
  obtain ⟨session, hs, _, _, target⟩ := effect_session_evidence s id h
  exact ⟨session, hs, target⟩

/-- A successful revoke denies the removed capability at the next state. -/
theorem revoke_no_new_start (s : State) (p : Node) (c : Cap) {next : State}
    (h : step? s (.revoke p (some [c]) .success) = some next) :
    ¬next.memory.allows p c := by
  simp only [step?] at h
  simp at h
  rcases h with ⟨rfl, _⟩
  simpa [State.commitLocal, State.revokePeer, Durable.commit] using
    Acl.revoke_removed_cap s.memory p [c] c (by simp)

/-- A successful drop denies every capability for the key. -/
theorem drop_no_new_start (s : State) (p : Node) (c : Cap) {next : State}
    (h : step? s (.drop p .success) = some next) :
    ¬next.memory.allows p c := by
  simp only [step?] at h
  cases hdrop : s.memory.drop? p with
  | none => simp [hdrop] at h
  | some candidate =>
    simp [hdrop] at h
    rcases h with ⟨rfl, _⟩
    simpa [State.commitLocal, State.revokePeer, Durable.commit] using
      Acl.drop_not_allows s.memory p c hdrop

/-- Snapshot/announce record batches preserve the map ceiling. -/
theorem mergeBatch_bound (m : RecordMap.MapState) (records : List Record)
    (h : m.nodes.length ≤ MAX_RECORDS) :
    (mergeBatch m records).nodes.length ≤ MAX_RECORDS := by
  unfold mergeBatch
  induction records generalizing m with
  | nil => exact h
  | cons r rest ih =>
    exact ih (RecordMap.insert m r) (RecordMap.nodes_bound m h r)

theorem gossip_bound (s : State) (sender : Node) (records : List Record) {next : State}
    (h : step? s (.gossip sender records) = some next) (bound : s.records.nodes.length ≤ MAX_RECORDS) :
    next.records.nodes.length ≤ MAX_RECORDS := by
  simp only [step?] at h
  split at h
  · rcases h with ⟨rfl, _⟩
    exact mergeBatch_bound s.records records bound
  · cases h

theorem snapshot_bound (s : State) (sender : Node) (records : List Record) (bytes : Nat)
    {next : State} (h : step? s (.snapshot sender records bytes) = some next)
    (bound : s.records.nodes.length ≤ MAX_RECORDS) :
    next.records.nodes.length ≤ MAX_RECORDS := by
  simp only [step?] at h
  split at h
  · rcases h with ⟨rfl, _⟩
    exact mergeBatch_bound s.records records bound
  · cases h

theorem announce_bound (s : State) (sender : Node) (record : Record) {next : State}
    (h : step? s (.announce sender record) = some next) (bound : s.records.nodes.length ≤ MAX_RECORDS) :
    next.records.nodes.length ≤ MAX_RECORDS := by
  simp only [step?] at h
  split at h
  · rcases h with ⟨rfl, _⟩
    exact RecordMap.nodes_bound s.records bound record
  · cases h

theorem resign_frame (s : State) (observed : Nat) (verified : Bool) {next : State}
    (h : step? s (.resign observed verified) = some next) :
    next.memory = s.memory ∧ next.admission = s.admission := by
  simp only [step?] at h
  split at h
  · cases h
  · split at h
    · cases h
    · cases h
      simp

/-- Peer-map and alias events never mutate the ACL or admission. -/
theorem hint_event_frame (s : State) (sender : Node) (records : List Record)
    {next : State} (h : step? s (.gossip sender records) = some next) :
    next.memory = s.memory ∧ next.admission = s.admission := by
  simp only [step?] at h
  split at h
  · rcases h with ⟨rfl, _⟩; exact ⟨rfl, rfl⟩
  · cases h

theorem snapshot_frame (s : State) (sender : Node) (records : List Record) (bytes : Nat)
    {next : State} (h : step? s (.snapshot sender records bytes) = some next) :
    next.memory = s.memory ∧ next.admission = s.admission := by
  simp only [step?] at h
  split at h
  · rcases h with ⟨rfl, _⟩; exact ⟨rfl, rfl⟩
  · cases h

theorem announce_frame (s : State) (sender : Node) (record : Record) {next : State}
    (h : step? s (.announce sender record) = some next) :
    next.memory = s.memory ∧ next.admission = s.admission := by
  simp only [step?] at h
  split at h
  · rcases h with ⟨rfl, _⟩; exact ⟨rfl, rfl⟩
  · cases h

theorem name_frame (s : State) (name : String) (p : Node) {next : State}
    (h : step? s (.nameRemember name p) = some next) :
    next.memory = s.memory ∧ next.admission = s.admission := by
  simp only [step?] at h
  split at h
  · injection h with hnext
    subst next
    exact ⟨rfl, rfl⟩
  · split at h
    · injection h with hnext
      subst next
      exact ⟨rfl, rfl⟩
    · cases h

/-- AUTH-INFLIGHT: once a session is live and granted, an effect does not
    re-check the current ACL. Revocation can stop new starts but cannot undo an
    effect already in progress. -/
theorem inflight_effect_independent (s : State) (id : SessionId) (session : Session)
    (stored : s.sessions id = some session) (live : session.phase = .live)
    (granted : session.granted = true) (target : session.target = s.memory.node) :
    step? s (.effectSession id) = some s := by
  simp [step?, stored, Authority.effectSession, live, granted, target]

end Switchboard.Peering
