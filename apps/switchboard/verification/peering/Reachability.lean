import Spec
import Invariants
import Bounds

set_option warningAsError true
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace Switchboard.Peering

/-- The state invariant minus connection evidence. A commit may invalidate old
    connection gates; `aclChangeCore` re-establishes them from the new ACL. -/
structure CoreWF (s : State) : Prop where
  acl_wf : s.memory.WF
  disk_wf : ∀ a, s.disk = some a → a.WF
  admission_exact : s.admission.admitted = s.memory.admittedSet
  records_bound : s.records.nodes.length ≤ MAX_RECORDS
  records_valid : ∀ n r, s.records.entries n = some r → r.valid = true
  streams_target : ∀ id st, s.streams id = some st → st.granted = true →
    st.target = s.memory.node
  sessions_target : ∀ id session, s.sessions id = some session → session.phase = .live →
    session.target = s.memory.node ∧ session.granted = true

namespace RecordMap

theorem insert_valid (m : MapState) (r : Record)
    (hvalid : ∀ n x, m.entries n = some x → x.valid = true) :
    ∀ n x, (insert m r).entries n = some x → x.valid = true := by
  intro n x hx
  unfold insert at hx
  split at hx
  · rename_i rvalid
    split at hx
    · exact mergeMap_valid rvalid hvalid hx
    · split at hx
      · exact mergeMap_valid rvalid hvalid hx
      · exact hvalid n x hx
  · exact hvalid n x hx

end RecordMap

theorem mergeBatch_valid (m : RecordMap.MapState) (records : List Record)
    (hvalid : ∀ n x, m.entries n = some x → x.valid = true) :
    ∀ n x, (mergeBatch m records).entries n = some x → x.valid = true := by
  unfold mergeBatch
  induction records generalizing m with
  | nil => simpa using hvalid
  | cons r rest ih =>
    exact ih (RecordMap.insert m r) (RecordMap.insert_valid m r hvalid)

namespace WF

theorem toCore (h : WF s) : CoreWF s :=
  { acl_wf := h.acl_wf, disk_wf := h.disk_wf, admission_exact := h.admission_exact
    records_bound := h.records_bound, records_valid := h.records_valid
    streams_target := h.streams_target, sessions_target := h.sessions_target }

theorem grantInput_caps {caps : Option (List Cap)} {label : Option String}
    (h : grantInputValid caps label = true) :
    ∀ cs, caps = some cs → cs.Nodup := by
  intro cs hcs
  subst caps
  unfold grantInputValid at h
  rw [Bool.and_eq_true] at h
  exact of_decide_eq_true h.1

theorem grantInput_label {caps : Option (List Cap)} {label : Option String}
    (h : grantInputValid caps label = true) : labelValid label :=
  (labelValidB_eq label).mp (by
    unfold grantInputValid at h
    rw [Bool.and_eq_true] at h
    exact h.2)

/-- Closing a peer's connections and cancelling its still-open streams
    preserves the state invariant. -/
theorem revokePeer {s : State} (h : WF s) (p : Node) : WF (s.revokePeer p) := by
  refine ⟨h.acl_wf, h.disk_wf, h.admission_exact, h.records_bound, h.records_valid,
    ?_, ?_, ?_, h.sessions_target⟩
  · intro c conn hc hopen
    unfold State.revokePeer at hc
    dsimp only at hc
    split at hc
    · rename_i old held
      simp only [Option.some.injEq] at hc
      subst conn
      by_cases same : old.peer = p
      · simp [same] at hopen
      · have oldopen : old.isOpen = true := by simpa [same] using hopen
        exact h.conns_admitted c old held oldopen
    · cases hc
  · intro c conn cap hc hgate hopen
    unfold State.revokePeer at hc
    dsimp only at hc
    split at hc
    · rename_i old held
      simp only [Option.some.injEq] at hc
      subst conn
      by_cases same : old.peer = p
      · simp [same] at hopen
      · have oldopen : old.isOpen = true := by simpa [same] using hopen
        have oldgate : old.gateCap = some cap := by simpa [same] using hgate
        exact h.conns_gate c old cap held oldgate oldopen
    · cases hc
  · intro id st hs hgranted
    unfold State.revokePeer at hs
    dsimp only at hs
    split at hs
    · rename_i old held
      simp only [Option.some.injEq] at hs
      subst st
      exact h.streams_target id old held (by simpa using hgranted)
    · cases hs

/-- Re-evaluating connection gates preserves the state invariant. The old
    admission evidence is subsumed by the refresh predicate itself. -/
theorem aclChangeCore (s : State) (h : CoreWF s)
    (_hadm : ∀ c conn, s.conns c = some conn → conn.isOpen = true →
      s.memory.admitted conn.peer) : WF s.aclChange := by
  refine ⟨h.acl_wf, h.disk_wf, h.admission_exact, h.records_bound, h.records_valid,
    ?_, ?_, ?_, h.sessions_target⟩
  · intro c conn hc hopen
    unfold State.aclChange at hc
    dsimp only at hc
    split at hc
    · rename_i old held
      simp only [Option.some.injEq] at hc
      subst conn
      have hadm_new : s.memory.admittedB old.peer = true :=
        State.connRefresh_admitted hopen
      exact (Acl.admittedB_eq s.memory old.peer).mp hadm_new
    · cases hc
  · intro c conn cap hc hgate hopen
    unfold State.aclChange at hc
    dsimp only at hc
    split at hc
    · rename_i old held
      simp only [Option.some.injEq] at hc
      subst conn
      have hgate_new : State.connGateOk s.memory old = true :=
        State.connRefresh_gate hopen
      cases gate : old.gateCap with
      | none =>
        rw [gate] at hgate
        cases hgate
      | some cap' =>
        rw [gate] at hgate
        simp only [Option.some.injEq] at hgate
        subst hgate
        have hmem : s.aclChange.memory = s.memory := by simp [State.aclChange]
        rw [hmem]
        exact (Acl.allowsB_eq s.memory old.peer cap').mp
          (by simpa [State.connGateOk, gate] using hgate_new)
    · cases hc
  · intro id st hs hgranted
    unfold State.aclChange at hs
    dsimp only at hs
    split at hs
    · rename_i old held
      simp only [Option.some.injEq] at hs
      subst st
      exact h.streams_target id old held (by simpa using hgranted)
    · cases hs

theorem aclChange {s : State} (h : WF s) : WF s.aclChange :=
  aclChangeCore s h.toCore h.conns_admitted

/-- Replacing one connection slot preserves the invariant when the new value is
    admitted and its gate capability is allowed whenever it is open. -/
theorem setConn {s : State} (h : WF s) (c : ConnId) (value : Option Conn)
    (hadm : ∀ conn, value = some conn → conn.isOpen = true →
      s.memory.admitted conn.peer)
    (hgate : ∀ conn cap, value = some conn → conn.gateCap = some cap →
      conn.isOpen = true → s.memory.allows conn.peer cap) :
    WF (s.setConn c value) := by
  refine ⟨h.acl_wf, h.disk_wf, h.admission_exact, h.records_bound, h.records_valid,
    ?_, ?_, h.streams_target, h.sessions_target⟩
  · intro c' conn hc hopen
    unfold State.setConn at hc
    dsimp only at hc
    by_cases same : c' = c
    · subst c'
      rw [if_pos rfl] at hc
      cases hc
      exact hadm _ rfl hopen
    · rw [if_neg same] at hc
      exact h.conns_admitted c' conn hc hopen
  · intro c' conn cap hc hgate' hopen
    unfold State.setConn at hc
    dsimp only at hc
    by_cases same : c' = c
    · subst c'
      rw [if_pos rfl] at hc
      cases hc
      exact hgate _ cap rfl hgate' hopen
    · rw [if_neg same] at hc
      exact h.conns_gate c' conn cap hc hgate' hopen

theorem grant_admitted_mono {a : Acl} (p : Node) (caps : Option (List Cap))
    (label : Option String) {a' : Acl} (h : a.grant? p caps label = some a') :
    ∀ q, a.admitted q → a'.admitted q := by
  intro q hq
  obtain ⟨qne, qblocked, qmem⟩ := hq
  refine ⟨?_, ?_, ?_⟩
  · rw [Acl.grant_node a p caps label h]
    exact qne
  · rw [Acl.grant_blocked_remove a p caps label h]
    intro hm
    exact qblocked (mem_remove p q a.blocked |>.mp hm).1
  · rw [Acl.grant_peers a p caps label h]
    rcases qmem with qpeer | qseed
    · exact Or.inl (List.mem_insert_iff.mpr (Or.inr qpeer))
    · rw [Acl.grant_seeds a p caps label h]
      exact Or.inr qseed

theorem commitLocal_core {s : State} (h : CoreWF s) (candidate : Acl)
    (outcome : CommitOutcome) (hcand : candidate.WF) (hnode : candidate.node = s.memory.node) :
    CoreWF (s.commitLocal candidate outcome) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · exact commit_memory_wf s candidate outcome hcand h.acl_wf
  · intro a hd
    cases outcome with
    | success =>
      simp [State.commitLocal, Durable.commit] at hd
      subst hd
      exact hcand
    | failBeforeRename =>
      simp [State.commitLocal, Durable.commit] at hd
      exact h.disk_wf a hd
    | failAfterRename =>
      simp [State.commitLocal, Durable.commit] at hd
      subst hd
      exact hcand
  · simpa [Admission.refresh] using congrArg Admission.admitted (commit_admission s candidate outcome)
  · simpa [State.commitLocal] using h.records_bound
  · intro n r hr
    simpa [State.commitLocal] using h.records_valid n r hr
  · intro id st hs hgranted
    have ht := h.streams_target id st hs hgranted
    cases outcome with
    | success =>
      simpa [State.commitLocal, Durable.commit, hnode] using ht
    | failBeforeRename =>
      simpa [State.commitLocal, Durable.commit] using ht
    | failAfterRename =>
      simpa [State.commitLocal, Durable.commit, hnode] using ht
  · intro id session hs hlive
    have ht := h.sessions_target id session hs hlive
    cases outcome with
    | success =>
      simpa [State.commitLocal, Durable.commit, hnode] using ht
    | failBeforeRename =>
      simpa [State.commitLocal, Durable.commit] using ht
    | failAfterRename =>
      simpa [State.commitLocal, Durable.commit, hnode] using ht

/-- A validated local grant stages a well-formed candidate and re-evaluates
    connection gates against the committed ACL. -/
theorem grant_step {s : State} (p : Node) (caps : Option (List Cap))
    (label : Option String) (outcome : CommitOutcome) {next : State}
    (h : WF s) (step : step? s (.grant p caps label outcome) = some next) : WF next := by
  simp only [step?] at step
  split at step
  · rename_i hvalid
    cases hg : s.memory.grant? p caps label with
    | none => simp [hg] at step
    | some candidate =>
      simp [hg] at step
      cases step
      obtain ⟨hne, _, _⟩ := (Acl.grant?_some_iff s.memory p caps label candidate).mp hg
      have hcaps := grantInput_caps hvalid
      have hlabel := grantInput_label hvalid
      have hcand : candidate.WF :=
        Acl.grant_wf s.memory p caps label hne hg h.acl_wf hcaps hlabel
      have hcore : CoreWF (s.commitLocal candidate outcome) :=
        commitLocal_core h.toCore candidate outcome hcand
        (Acl.grant_node s.memory p caps label hg)
      have hadm : ∀ c conn, (s.commitLocal candidate outcome).conns c = some conn →
          conn.isOpen = true → (s.commitLocal candidate outcome).memory.admitted conn.peer := by
        intro c conn hc hopen
        have hconn : s.conns c = some conn := by simpa [State.commitLocal] using hc
        have oldadm : s.memory.admitted conn.peer := h.conns_admitted c conn hconn hopen
        cases outcome with
        | success =>
          simpa [State.commitLocal, Durable.commit] using
            (grant_admitted_mono p caps label hg conn.peer oldadm)
        | failBeforeRename =>
          simpa [State.commitLocal, Durable.commit] using oldadm
        | failAfterRename =>
          simpa [State.commitLocal, Durable.commit] using oldadm
      exact aclChangeCore _ hcore hadm
  · cases step

/-- Replacing one stream slot preserves the invariant when the new stream is
    granted only for the local target. -/
theorem setStream {s : State} (h : WF s) (id : StreamId) (value : Option Stream)
    (htarget : ∀ st, value = some st → st.granted = true → st.target = s.memory.node) :
    WF (s.setStream id value) := by
  refine ⟨h.acl_wf, h.disk_wf, h.admission_exact, h.records_bound, h.records_valid,
    h.conns_admitted, h.conns_gate, ?_, h.sessions_target⟩
  intro id' st hs hgranted
  unfold State.setStream at hs
  dsimp only at hs
  by_cases same : id' = id
  · subst id'
    rw [if_pos rfl] at hs
    cases hs
    exact htarget _ rfl hgranted
  · rw [if_neg same] at hs
    exact h.streams_target id' st hs hgranted

/-- Replacing one session slot preserves the invariant when a live session is
    local and granted. -/
theorem setSession {s : State} (h : WF s) (id : SessionId) (value : Option Session)
    (htarget : ∀ session, value = some session → session.phase = .live →
      session.target = s.memory.node ∧ session.granted = true) :
    WF (s.setSession id value) := by
  refine ⟨h.acl_wf, h.disk_wf, h.admission_exact, h.records_bound, h.records_valid,
    h.conns_admitted, h.conns_gate, h.streams_target, ?_⟩
  intro id' session hs hlive
  unfold State.setSession at hs
  dsimp only at hs
  by_cases same : id' = id
  · subst id'
    rw [if_pos rfl] at hs
    cases hs
    exact htarget _ rfl hlive
  · rw [if_neg same] at hs
    exact h.sessions_target id' session hs hlive

/-- Replacing the record map preserves the invariant when the replacement has
    a valid, bounded map. -/
theorem records {s : State} (h : WF s) (m : RecordMap.MapState)
    (bound : m.nodes.length ≤ MAX_RECORDS)
    (valid : ∀ n r, m.entries n = some r → r.valid = true) :
    WF { s with records := m } :=
  ⟨h.acl_wf, h.disk_wf, h.admission_exact, bound, valid, h.conns_admitted,
    h.conns_gate, h.streams_target, h.sessions_target⟩

/-- Restart reloads a complete durable ACL and drops all live transport state. -/
theorem restart_step (s : State) (h : WF s) : WF s.restart := by
  have hloaded : (s.disk.getD (Acl.empty s.memory.node s.memory.seeds)).WF := by
    cases hd : s.disk with
    | none =>
      simp only [Option.getD_none]
      exact Acl.WF.empty s.memory.node s.memory.seeds h.acl_wf.seeds_nodup h.acl_wf.seeds_bound
    | some a =>
      simp only [Option.getD_some]
      exact h.disk_wf a hd
  refine ⟨?_, h.disk_wf, ?_, h.records_bound, h.records_valid, ?_, ?_, ?_, ?_⟩
  · simpa [State.restart] using hloaded
  · simp [State.restart, Admission.refresh]
  · intro c conn hc
    simp [State.restart] at hc
  · intro c conn cap hc
    simp [State.restart] at hc
  · intro id st hs
    simp [State.restart] at hs
  · intro id session hs
    simp [State.restart] at hs

theorem tick_step {s : State} (p : Node) {next : State}
    (h : WF s) (step : step? s (.tick p) = some next) : WF next := by
  simp only [step?] at step
  cases step
  exact ⟨h.acl_wf, h.disk_wf, h.admission_exact, h.records_bound, h.records_valid,
    h.conns_admitted, h.conns_gate, h.streams_target, h.sessions_target⟩

theorem nameRemember_step {s : State} (name : String) (p : Node) {next : State}
    (h : WF s) (step : step? s (.nameRemember name p) = some next) : WF next := by
  simp only [step?] at step
  split at step
  · injection step with hnext
    subst next
    exact ⟨h.acl_wf, h.disk_wf, h.admission_exact, h.records_bound, h.records_valid,
      h.conns_admitted, h.conns_gate, h.streams_target, h.sessions_target⟩
  · split at step
    · injection step with hnext
      subst next
      exact ⟨h.acl_wf, h.disk_wf, h.admission_exact, h.records_bound, h.records_valid,
        h.conns_admitted, h.conns_gate, h.streams_target, h.sessions_target⟩
    · cases step

theorem nameForget_step {s : State} (name : String) {next : State}
    (h : WF s) (step : step? s (.nameForget name) = some next) : WF next := by
  simp only [step?] at step
  cases step
  exact ⟨h.acl_wf, h.disk_wf, h.admission_exact, h.records_bound, h.records_valid,
    h.conns_admitted, h.conns_gate, h.streams_target, h.sessions_target⟩

theorem aclChange_step {s : State} {next : State}
    (h : WF s) (step : step? s .aclChange = some next) : WF next := by
  simp only [step?] at step
  cases step
  exact h.aclChange

theorem describe_step {s : State} (p : Node) {next : State}
    (h : WF s) (step : step? s (.describe p) = some next) : WF next := by
  simp only [step?] at step
  split at step
  · cases step
    exact h
  · cases step

theorem connect_step {s : State} (c : ConnId) (p : Node) (gate : Option Cap)
    {next : State} (h : WF s) (step : step? s (.connect c p gate) = some next) :
    WF next := by
  simp only [step?] at step
  split at step
  · rename_i hcond
    cases step
    refine h.setConn c (some
      { peer := p, gateCap := gate, baseline := s.memory.caps p, isOpen := true }) ?_ ?_
    · intro conn hv hopen
      cases hv
      have h1 := hcond.2
      unfold admittedConn at h1
      rw [Bool.and_eq_true] at h1
      exact (Acl.admittedB_eq s.memory p).mp h1.1
    · intro conn cap hv hcap hopen
      cases hv
      have h1 := hcond.2
      unfold admittedConn at h1
      rw [Bool.and_eq_true] at h1
      cases gate with
      | none => simp at hcap
      | some cap' =>
        cases hcap
        have hallow : s.memory.allowsB p cap = true := by
          simpa using h1.2
        exact (Acl.allowsB_eq s.memory p cap).mp hallow
  · cases step

theorem disconnect_step {s : State} (c : ConnId) {next : State}
    (h : WF s) (step : step? s (.disconnect c) = some next) : WF next := by
  simp only [step?] at step
  cases hc : s.conns c with
  | none => simp [hc] at step
  | some conn =>
    simp [hc] at step
    cases step
    have hset : WF (s.setConn c (some { conn with isOpen := false })) := by
      refine h.setConn c _ ?_ ?_
      · intro conn' hv hopen
        cases hv
        simp at hopen
      · intro conn' cap hv hgate hopen
        cases hv
        simp at hopen
    exact hset.revokePeer conn.peer

theorem open_stream_step {s : State} (id : StreamId) (c : ConnId) (cap : Cap)
    (target : Node) {next : State} (h : WF s)
    (step : step? s (.openStream id c cap target) = some next) : WF next := by
  simp only [step?] at step
  cases hc : s.conns c with
  | none => simp [hc] at step
  | some conn =>
    simp [hc] at step
    rcases step with ⟨_, hnext⟩
    subst next
    apply h.setStream id (some
      { conn := c, peer := conn.peer, cap := cap, target := target
        phase := .open, granted := false })
    intro st hv hgranted
    cases hv
    simp at hgranted

theorem start_stream_step {s : State} (id : StreamId) {next : State}
    (h : WF s) (step : step? s (.startStream id) = some next) : WF next := by
  simp only [step?] at step
  cases hs : s.streams id with
  | none => simp [hs] at step
  | some st =>
    simp [hs] at step
    cases hstart : Authority.startStream s.memory st with
    | none => simp [hstart] at step
    | some st' =>
      simp [hstart] at step
      cases step
      apply h.setStream id (some { st' with granted := true })
      intro st0 hv hgranted
      cases hv
      rw [Authority.start_stream_target_unchanged hstart]
      exact Authority.start_stream_requires_target hstart

theorem effect_stream_step {s : State} (id : StreamId) {next : State}
    (h : WF s) (step : step? s (.effectStream id) = some next) : WF next := by
  simp only [step?] at step
  cases hs : s.streams id with
  | none => simp [hs] at step
  | some st =>
    simp [hs] at step
    rcases step with ⟨_, hnext⟩
    subst next
    exact h

theorem start_session_step {s : State} (id : SessionId) (p : Node) (cap : Cap)
    (target : Node) (boundary : BoundaryId) {next : State} (h : WF s)
    (step : step? s (.startSession id p cap target boundary) = some next) : WF next := by
  simp only [step?] at step
  split at step
  · rename_i hnone
    cases hstart : Authority.startSession s.memory
        { peer := p, cap := cap, target := target, phase := .fresh
          granted := false, sealed := false, drained := false, boundary := boundary } with
    | none => simp [hstart] at step
    | some session =>
      simp [hstart] at step
      cases step
      apply h.setSession id (some session)
      intro s0 hv hlive
      cases hv
      exact ⟨by
        rw [Authority.start_session_target_unchanged hstart]
        exact Authority.start_session_requires_target hstart,
        Authority.start_session_granted hstart⟩
  · cases step

theorem effect_session_step {s : State} (id : SessionId) {next : State}
    (h : WF s) (step : step? s (.effectSession id) = some next) : WF next := by
  simp only [step?] at step
  cases hs : s.sessions id with
  | none => simp [hs] at step
  | some session =>
    simp [hs] at step
    rcases step with ⟨_, _, hnext⟩
    subst next
    exact h

theorem control_session_step {s : State} (id : SessionId) {next : State}
    (h : WF s) (step : step? s (.controlSession id) = some next) : WF next := by
  simp only [step?] at step
  cases hs : s.sessions id with
  | none => simp [hs] at step
  | some session =>
    simp [hs] at step
    rcases step with ⟨_, hnext⟩
    subst next
    exact h

theorem cancel_session_step {s : State} (id : SessionId) {next : State}
    (h : WF s) (step : step? s (.cancelSession id) = some next) : WF next := by
  simp only [step?] at step
  cases hs : s.sessions id with
  | none => simp [hs] at step
  | some session =>
    simp [hs] at step
    cases hc : Authority.cancelSession session with
    | none => simp [hc] at step
    | some nextSession =>
      simp [hc] at step
      cases step
      apply h.setSession id (some nextSession)
      intro s0 hv hlive
      cases hv
      rw [Authority.cancel_phase hc] at hlive
      cases hlive

theorem release_session_step {s : State} (id : SessionId) {next : State}
    (h : WF s) (step : step? s (.releaseSession id) = some next) : WF next := by
  simp only [step?] at step
  cases hs : s.sessions id with
  | none => simp [hs] at step
  | some session =>
    simp [hs] at step
    cases hc : Authority.releaseSession session with
    | none => simp [hc] at step
    | some nextSession =>
      simp [hc] at step
      cases step
      apply h.setSession id (some nextSession)
      intro s0 hv hlive
      cases hv
      rw [Authority.release_phase hc] at hlive
      cases hlive

theorem gossip_step {s : State} (sender : Node) (records : List Record) {next : State}
    (h : WF s) (step : step? s (.gossip sender records) = some next) : WF next := by
  simp only [step?] at step
  split at step
  · rcases step with ⟨_, hnext⟩
    exact ⟨h.acl_wf, h.disk_wf, h.admission_exact,
      mergeBatch_bound s.records records h.records_bound,
      mergeBatch_valid s.records records h.records_valid, h.conns_admitted, h.conns_gate,
      h.streams_target, h.sessions_target⟩
  · cases step

theorem snapshot_step {s : State} (sender : Node) (records : List Record) (bytes : Nat)
    {next : State} (h : WF s) (step : step? s (.snapshot sender records bytes) = some next) :
    WF next := by
  simp only [step?] at step
  split at step
  · rcases step with ⟨_, hnext⟩
    exact ⟨h.acl_wf, h.disk_wf, h.admission_exact,
      mergeBatch_bound s.records records h.records_bound,
      mergeBatch_valid s.records records h.records_valid, h.conns_admitted, h.conns_gate,
      h.streams_target, h.sessions_target⟩
  · cases step

theorem announce_step {s : State} (sender : Node) (record : Record) {next : State}
    (h : WF s) (step : step? s (.announce sender record) = some next) : WF next := by
  simp only [step?] at step
  split at step
  · rcases step with ⟨_, hnext⟩
    exact ⟨h.acl_wf, h.disk_wf, h.admission_exact,
      RecordMap.nodes_bound s.records h.records_bound record,
      RecordMap.insert_valid s.records record h.records_valid, h.conns_admitted, h.conns_gate,
      h.streams_target, h.sessions_target⟩
  · cases step

theorem resign_step {s : State} (observed : Nat) (verified : Bool) {next : State}
    (h : WF s) (step : step? s (.resign observed verified) = some next) : WF next := by
  simp only [step?] at step
  cases hself : s.records.entries s.memory.node with
  | none => simp [hself] at step
  | some self =>
    simp [hself] at step
    cases hres : resign observed self.revision verified with
    | none => simp [hres] at step
    | some revision =>
      simp [hres] at step
      cases step
      exact h.records (RecordMap.insert s.records { self with revision := revision, valid := true })
        (RecordMap.nodes_bound s.records h.records_bound _)
        (RecordMap.insert_valid s.records { self with revision := revision, valid := true }
          h.records_valid)

/-- Successful revocation commits the filtered ACL and closes only the revoked
    peer's connections. -/
theorem revoke_success_step {s : State} (p : Node) (caps : Option (List Cap))
    {next : State} (h : WF s)
    (step : step? s (.revoke p caps .success) = some next) : WF next := by
  simp only [step?] at step
  cases step
  have hcand : (s.memory.revoke p caps).WF := Acl.revoke_wf s.memory p caps h.acl_wf
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · simpa [State.commitLocal, State.revokePeer, Durable.commit] using hcand
  · intro a ha
    simp [State.commitLocal, State.revokePeer, Durable.commit] at ha
    subst a
    exact hcand
  · simp [State.commitLocal, State.revokePeer, Durable.commit, Admission.refresh]
  · simpa [State.commitLocal, State.revokePeer] using h.records_bound
  · intro n r hr
    simpa [State.commitLocal, State.revokePeer] using h.records_valid n r hr
  · intro c conn hc hopen
    unfold State.revokePeer at hc
    dsimp only at hc
    split at hc
    · rename_i old held
      simp only [Option.some.injEq] at hc
      subst conn
      by_cases same : old.peer = p
      · simp [same] at hopen
      · have oldopen : old.isOpen = true := by simpa [same] using hopen
        have oldadm : s.memory.admitted old.peer := h.conns_admitted c old held oldopen
        change (s.memory.revoke p caps).admitted old.peer
        exact (Acl.revoke_admitted s.memory p caps old.peer).mpr oldadm
    · cases hc
  · intro c conn cap hc hgate hopen
    unfold State.revokePeer at hc
    dsimp only at hc
    split at hc
    · rename_i old held
      simp only [Option.some.injEq] at hc
      subst conn
      by_cases same : old.peer = p
      · simp [same] at hopen
      · have oldopen : old.isOpen = true := by simpa [same] using hopen
        have oldgate : old.gateCap = some cap := by simpa [same] using hgate
        have oldallow : s.memory.allows old.peer cap :=
          h.conns_gate c old cap held oldgate oldopen
        change (s.memory.revoke p caps).allows old.peer cap
        exact (Acl.revoke_preserves_allows_other s.memory p old.peer caps same cap).mpr oldallow
    · cases hc
  · intro id st hs hgranted
    unfold State.revokePeer at hs
    dsimp only at hs
    split at hs
    · rename_i old held
      simp only [Option.some.injEq] at hs
      subst st
      have oldgranted : old.granted = true := by simpa using hgranted
      have ht := h.streams_target id old held oldgranted
      change old.target = s.memory.node
      exact ht
    · cases hs
  · intro id session hs hlive
    have ht := h.sessions_target id session hs hlive
    change session.target = s.memory.node ∧ session.granted = true
    exact ht

/-- Successful drop commits the blocked ACL and closes the dropped peer's
    connections. -/
theorem drop_success_step {s : State} (p : Node) {next : State}
    (h : WF s) (step : step? s (.drop p .success) = some next) : WF next := by
  simp only [step?] at step
  cases hdrop : s.memory.drop? p with
  | none => simp [hdrop] at step
  | some candidate =>
    simp [hdrop] at step
    cases step
    obtain ⟨hne, _, heq⟩ := (Acl.drop?_some_iff s.memory p candidate).mp hdrop
    subst candidate
    have hcand : (s.memory.dropAcl p).WF := Acl.drop_wf s.memory p hne hdrop h.acl_wf
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    · simpa [State.commitLocal, State.revokePeer, Durable.commit] using hcand
    · intro a ha
      simp [State.commitLocal, State.revokePeer, Durable.commit] at ha
      subst a
      exact hcand
    · simp [State.commitLocal, State.revokePeer, Durable.commit, Admission.refresh]
    · simpa [State.commitLocal, State.revokePeer] using h.records_bound
    · intro n r hr
      simpa [State.commitLocal, State.revokePeer] using h.records_valid n r hr
    · intro c conn hc hopen
      unfold State.revokePeer at hc
      dsimp only at hc
      split at hc
      · rename_i old held
        simp only [Option.some.injEq] at hc
        subst conn
        by_cases same : old.peer = p
        · simp [same] at hopen
        · have oldopen : old.isOpen = true := by simpa [same] using hopen
          have oldadm : s.memory.admitted old.peer := h.conns_admitted c old held oldopen
          change (s.memory.dropAcl p).admitted old.peer
          exact (Acl.drop_admitted_other s.memory p old.peer same).mpr oldadm
      · cases hc
    · intro c conn cap hc hgate hopen
      unfold State.revokePeer at hc
      dsimp only at hc
      split at hc
      · rename_i old held
        simp only [Option.some.injEq] at hc
        subst conn
        by_cases same : old.peer = p
        · simp [same] at hopen
        · have oldopen : old.isOpen = true := by simpa [same] using hopen
          have oldgate : old.gateCap = some cap := by simpa [same] using hgate
          have oldallow : s.memory.allows old.peer cap :=
            h.conns_gate c old cap held oldgate oldopen
          change (s.memory.dropAcl p).allows old.peer cap
          exact (Acl.drop_allows_other s.memory p old.peer same cap).mpr oldallow
      · cases hc
    · intro id st hs hgranted
      unfold State.revokePeer at hs
      dsimp only at hs
      split at hs
      · rename_i old held
        simp only [Option.some.injEq] at hs
        subst st
        have oldgranted : old.granted = true := by simpa using hgranted
        have ht := h.streams_target id old held oldgranted
        change old.target = s.memory.node
        exact ht
      · cases hs
    · intro id session hs hlive
      have ht := h.sessions_target id session hs hlive
      change session.target = s.memory.node ∧ session.granted = true
      exact ht

theorem commit_fail_before {s : State} (h : WF s) (candidate : Acl)
    (_hcand : candidate.WF) : WF (s.commitLocal candidate .failBeforeRename) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · simpa [State.commitLocal, Durable.commit] using h.acl_wf
  · intro a ha
    simpa [State.commitLocal, Durable.commit] using h.disk_wf a ha
  · simpa [State.commitLocal, Durable.commit, Admission.refresh] using h.admission_exact
  · simpa [State.commitLocal, Durable.commit] using h.records_bound
  · intro n r hr
    simpa [State.commitLocal, Durable.commit] using h.records_valid n r hr
  · intro c conn hc hopen
    simpa [State.commitLocal, Durable.commit] using h.conns_admitted c conn hc hopen
  · intro c conn cap hc hgate hopen
    simpa [State.commitLocal, Durable.commit] using h.conns_gate c conn cap hc hgate hopen
  · intro id st hs hgranted
    simpa [State.commitLocal, Durable.commit] using h.streams_target id st hs hgranted
  · intro id session hs hlive
    simpa [State.commitLocal, Durable.commit] using h.sessions_target id session hs hlive

theorem commit_fail_after {s : State} (h : WF s) (candidate : Acl)
    (hcand : candidate.WF) : WF (s.commitLocal candidate .failAfterRename) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · simpa [State.commitLocal, Durable.commit] using h.acl_wf
  · intro a ha
    simp [State.commitLocal, Durable.commit] at ha
    subst a
    exact hcand
  · simpa [State.commitLocal, Durable.commit, Admission.refresh] using h.admission_exact
  · simpa [State.commitLocal, Durable.commit] using h.records_bound
  · intro n r hr
    simpa [State.commitLocal, Durable.commit] using h.records_valid n r hr
  · intro c conn hc hopen
    simpa [State.commitLocal, Durable.commit] using h.conns_admitted c conn hc hopen
  · intro c conn cap hc hgate hopen
    simpa [State.commitLocal, Durable.commit] using h.conns_gate c conn cap hc hgate hopen
  · intro id st hs hgranted
    simpa [State.commitLocal, Durable.commit] using h.streams_target id st hs hgranted
  · intro id session hs hlive
    simpa [State.commitLocal, Durable.commit] using h.sessions_target id session hs hlive

/-- Unbounded inductive safety: every protocol step preserves `WF`. -/
theorem step {s : State} {event : Event} {next : State}
    (h : WF s) (step : Step s event next) : WF next := by
  cases step with
  | intro heq =>
    cases event with
    | grant p caps label outcome =>
      exact grant_step p caps label outcome h heq
    | revoke p caps outcome =>
      cases outcome with
      | success => exact revoke_success_step p caps h heq
      | failBeforeRename =>
        simp only [step?] at heq
        cases heq
        exact commit_fail_before h _ (Acl.revoke_wf s.memory p caps h.acl_wf)
      | failAfterRename =>
        simp only [step?] at heq
        cases heq
        exact commit_fail_after h _ (Acl.revoke_wf s.memory p caps h.acl_wf)
    | drop p outcome =>
      cases outcome with
      | success => exact drop_success_step p h heq
      | failBeforeRename =>
        simp only [step?] at heq
        cases hdrop : s.memory.drop? p with
        | none => simp [hdrop] at heq
        | some candidate =>
          simp [hdrop] at heq
          cases heq
          exact commit_fail_before h candidate
            (Acl.drop_wf s.memory p ((Acl.drop?_some_iff s.memory p candidate).mp hdrop).1 hdrop h.acl_wf)
      | failAfterRename =>
        simp only [step?] at heq
        cases hdrop : s.memory.drop? p with
        | none => simp [hdrop] at heq
        | some candidate =>
          simp [hdrop] at heq
          cases heq
          exact commit_fail_after h candidate
            (Acl.drop_wf s.memory p ((Acl.drop?_some_iff s.memory p candidate).mp hdrop).1 hdrop h.acl_wf)
    | restart =>
      simp only [step?] at heq
      cases heq
      exact restart_step s h
    | loadCorrupt =>
      simp only [step?] at heq
      cases heq
    | connect c p gate => exact connect_step c p gate h heq
    | disconnect c => exact disconnect_step c h heq
    | openStream id c cap target => exact open_stream_step id c cap target h heq
    | startStream id => exact start_stream_step id h heq
    | effectStream id => exact effect_stream_step id h heq
    | startSession id p cap target boundary =>
      exact start_session_step id p cap target boundary h heq
    | effectSession id => exact effect_session_step id h heq
    | controlSession id => exact control_session_step id h heq
    | cancelSession id => exact cancel_session_step id h heq
    | releaseSession id => exact release_session_step id h heq
    | gossip sender records => exact gossip_step sender records h heq
    | snapshot sender records bytes => exact snapshot_step sender records bytes h heq
    | announce sender record => exact announce_step sender record h heq
    | resign observed verified => exact resign_step observed verified h heq
    | tick p => exact tick_step p h heq
    | aclChange => exact aclChange_step h heq
    | nameRemember name p => exact nameRemember_step name p h heq
    | nameForget name => exact nameForget_step name h heq
    | describe p => exact describe_step p h heq

/-- The invariant holds for every state reachable from a well-formed initial
    state. This is an unbounded induction over the trace relation, not a BFS
    bound. -/
theorem trace_invariant {initial : State} (hinit : WF initial)
    {s : State} {events : List Event} (trace : Trace initial s events) : WF s := by
  induction trace with
  | empty => exact hinit
  | next _ step ih => exact WF.step ih step

end WF

namespace Guarantees

/-- Unbounded initialization: the empty ACL with duplicate-free seeds satisfies
    `WF`, so every trace from it carries the invariant. -/
theorem initial_wf (node : Node) (seeds : List Node) (hseed : seeds.Nodup)
    (hbound : seeds.length ≤ MAX_SEEDS) : WF (State.initial node seeds) :=
  WF.initial node seeds hseed hbound

theorem trace_from_initial (node : Node) (seeds : List Node) (hseed : seeds.Nodup)
    (hbound : seeds.length ≤ MAX_SEEDS)
    {s : State} {events : List Event} (trace : Trace (State.initial node seeds) s events) :
    WF s :=
  WF.trace_invariant (WF.initial node seeds hseed hbound) trace

theorem reachable_acl_wf {initial : State} (hinit : WF initial) {s : State}
    {events : List Event} (trace : Trace initial s events) : s.memory.WF :=
  (WF.trace_invariant hinit trace).acl_wf

theorem reachable_disk_wf {initial : State} (hinit : WF initial) {s : State}
    {events : List Event} (trace : Trace initial s events) :
    ∀ a, s.disk = some a → a.WF :=
  (WF.trace_invariant hinit trace).disk_wf

theorem reachable_admission_exact {initial : State} (hinit : WF initial) {s : State}
    {events : List Event} (trace : Trace initial s events) :
    s.admission.admitted = s.memory.admittedSet :=
  (WF.trace_invariant hinit trace).admission_exact

theorem reachable_records_bound {initial : State} (hinit : WF initial) {s : State}
    {events : List Event} (trace : Trace initial s events) :
    s.records.nodes.length ≤ MAX_RECORDS :=
  (WF.trace_invariant hinit trace).records_bound

theorem reachable_records_valid {initial : State} (hinit : WF initial) {s : State}
    {events : List Event} (trace : Trace initial s events) :
    ∀ n r, s.records.entries n = some r → r.valid = true :=
  (WF.trace_invariant hinit trace).records_valid

/-- Every open connection in every reachable state is transport-admitted. -/
theorem reachable_open_conn_admitted {initial : State} (hinit : WF initial) {s : State}
    {events : List Event} (trace : Trace initial s events) {c : ConnId} {conn : Conn}
    (stored : s.conns c = some conn) (isOpen : conn.isOpen = true) :
    s.memory.admitted conn.peer :=
  (WF.trace_invariant hinit trace).conns_admitted c conn stored isOpen

/-- Every open telemetry/machine connection in every reachable state has the
    gating capability. -/
theorem reachable_open_conn_gate {initial : State} (hinit : WF initial) {s : State}
    {events : List Event} (trace : Trace initial s events) {c : ConnId} {conn : Conn}
    {cap : Cap} (stored : s.conns c = some conn) (gate : conn.gateCap = some cap)
    (isOpen : conn.isOpen = true) : s.memory.allows conn.peer cap :=
  (WF.trace_invariant hinit trace).conns_gate c conn cap stored gate isOpen

/-- Every granted stream in every reachable state targets the local node. -/
theorem reachable_granted_stream_target {initial : State} (hinit : WF initial)
    {s : State} {events : List Event} (trace : Trace initial s events) {id : StreamId}
    {st : Stream} (stored : s.streams id = some st) (granted : st.granted = true) :
    st.target = s.memory.node :=
  (WF.trace_invariant hinit trace).streams_target id st stored granted

/-- Every live session in every reachable state is local and granted. -/
theorem reachable_live_session {initial : State} (hinit : WF initial) {s : State}
    {events : List Event} (trace : Trace initial s events) {id : SessionId}
    {session : Session} (stored : s.sessions id = some session)
    (live : session.phase = .live) :
    session.target = s.memory.node ∧ session.granted = true :=
  (WF.trace_invariant hinit trace).sessions_target id session stored live

end Guarantees

end Switchboard.Peering
