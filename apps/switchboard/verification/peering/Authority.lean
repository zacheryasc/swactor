import Acl

set_option warningAsError true
set_option linter.unnecessarySimpa false

namespace Switchboard.Peering

inductive StreamPhase where
  | open
  | active
  | cancelled
  | done
deriving DecidableEq, Repr, Inhabited

/-- A single multiplexed shell/copy stream. `target` is the member named by the
    request; authorization requires it to equal the receiving node. -/
structure Stream where
  conn : ConnId
  peer : Node
  cap : Cap
  target : Node
  phase : StreamPhase := .open
  granted : Bool := false
deriving Repr, Inhabited, DecidableEq

structure Conn where
  peer : Node
  /-- `some cap` for telemetry/machine connections checked at accept; `none`
      for shell connections whose streams check `shell`/`copy` at dispatch. -/
  gateCap : Option Cap
  /-- Capabilities the peer held when the connection was accepted. The watcher
      closes the connection when any of them is no longer allowed. -/
  baseline : List Cap := []
  isOpen : Bool := true
deriving Repr, Inhabited, DecidableEq

inductive SessionPhase where
  | fresh
  | live
  | closing
  | released
  | cancelled
deriving DecidableEq, Repr, Inhabited

/-- A shell/exec session. `granted` is set only by a successful start gate and
    is evidence that the local ACL allowed `(peer, cap)` at that event. -/
structure Session where
  peer : Node
  cap : Cap
  target : Node
  phase : SessionPhase := .fresh
  granted : Bool := false
  sealed : Bool := false
  drained : Bool := false
  boundary : BoundaryId
deriving Repr, Inhabited, DecidableEq

namespace Authority

def Stream.gate (a : Acl) (s : Stream) : Prop :=
  s.target = a.node ∧ a.allows s.peer s.cap

def Conn.authorized (a : Acl) (c : Conn) : Prop :=
  match c.gateCap with
  | none => True
  | some cap => a.allows c.peer cap

def startStream (a : Acl) (s : Stream) : Option Stream :=
  if s.phase = .open ∧ s.target = a.node ∧ a.allowsB s.peer s.cap then
    some { s with phase := .active }
  else none

def startSession (a : Acl) (s : Session) : Option Session :=
  if s.phase = .fresh ∧ s.target = a.node ∧ s.cap = .shell ∧ a.allowsB s.peer s.cap then
    some { s with phase := .live, granted := true }
  else none

def controlSession (s : Session) : Option Session :=
  if s.phase = .live ∧ s.granted then some s else none

def effectSession (s : Session) : Option Session :=
  if s.phase = .live ∧ s.granted then some s else none

def cancelSession (s : Session) : Option Session :=
  if s.phase = .fresh ∨ s.phase = .live then
    some { s with phase := .cancelled }
  else none

def releaseSession (s : Session) : Option Session :=
  if s.phase = .closing ∧ s.sealed then
    some { s with phase := .released }
  else none

theorem start_stream_requires_allows {a : Acl} {s s' : Stream}
    (h : startStream a s = some s') : a.allows s.peer s.cap := by
  unfold startStream at h
  by_cases hc : s.phase = .open ∧ s.target = a.node ∧ a.allowsB s.peer s.cap
  · exact (Acl.allowsB_eq a s.peer s.cap).mp hc.2.2
  · rw [if_neg hc] at h
    cases h

theorem start_stream_requires_target {a : Acl} {s s' : Stream}
    (h : startStream a s = some s') : s.target = a.node := by
  unfold startStream at h
  by_cases hc : s.phase = .open ∧ s.target = a.node ∧ a.allowsB s.peer s.cap
  · exact hc.2.1
  · rw [if_neg hc] at h
    cases h

theorem start_stream_requires_open {a : Acl} {s s' : Stream}
    (h : startStream a s = some s') : s.phase = .open := by
  unfold startStream at h
  by_cases hc : s.phase = .open ∧ s.target = a.node ∧ a.allowsB s.peer s.cap
  · exact hc.1
  · rw [if_neg hc] at h
    cases h

theorem start_stream_active {a : Acl} {s s' : Stream}
    (h : startStream a s = some s') : s'.phase = .active := by
  unfold startStream at h
  by_cases hc : s.phase = .open ∧ s.target = a.node ∧ a.allowsB s.peer s.cap
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem start_session_requires_allows {a : Acl} {s s' : Session}
    (h : startSession a s = some s') : a.allows s.peer s.cap := by
  unfold startSession at h
  by_cases hc : s.phase = .fresh ∧ s.target = a.node ∧ s.cap = .shell ∧ a.allowsB s.peer s.cap
  · exact (Acl.allowsB_eq a s.peer s.cap).mp hc.2.2.2
  · rw [if_neg hc] at h
    cases h

/-- Sessions are shell/exec sessions only; telemetry and machine capabilities
    are connection gates and cannot start a session. -/
theorem start_session_requires_shell {a : Acl} {s s' : Session}
    (h : startSession a s = some s') : s.cap = .shell := by
  unfold startSession at h
  by_cases hc : s.phase = .fresh ∧ s.target = a.node ∧ s.cap = .shell ∧ a.allowsB s.peer s.cap
  · exact hc.2.2.1
  · rw [if_neg hc] at h
    cases h

theorem start_session_requires_target {a : Acl} {s s' : Session}
    (h : startSession a s = some s') : s.target = a.node := by
  unfold startSession at h
  by_cases hc : s.phase = .fresh ∧ s.target = a.node ∧ s.cap = .shell ∧ a.allowsB s.peer s.cap
  · exact hc.2.1
  · rw [if_neg hc] at h
    cases h

theorem start_stream_peer_unchanged {a : Acl} {s s' : Stream}
    (h : startStream a s = some s') : s'.peer = s.peer := by
  unfold startStream at h
  by_cases hc : s.phase = .open ∧ s.target = a.node ∧ a.allowsB s.peer s.cap
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem start_stream_cap_unchanged {a : Acl} {s s' : Stream}
    (h : startStream a s = some s') : s'.cap = s.cap := by
  unfold startStream at h
  by_cases hc : s.phase = .open ∧ s.target = a.node ∧ a.allowsB s.peer s.cap
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem start_session_peer_unchanged {a : Acl} {s s' : Session}
    (h : startSession a s = some s') : s'.peer = s.peer := by
  unfold startSession at h
  by_cases hc : s.phase = .fresh ∧ s.target = a.node ∧ s.cap = .shell ∧ a.allowsB s.peer s.cap
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem start_session_cap_unchanged {a : Acl} {s s' : Session}
    (h : startSession a s = some s') : s'.cap = s.cap := by
  unfold startSession at h
  by_cases hc : s.phase = .fresh ∧ s.target = a.node ∧ s.cap = .shell ∧ a.allowsB s.peer s.cap
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem cancel_peer_unchanged {s s' : Session} (h : cancelSession s = some s') :
    s'.peer = s.peer := by
  unfold cancelSession at h
  by_cases hc : s.phase = .fresh ∨ s.phase = .live
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem cancel_cap_unchanged {s s' : Session} (h : cancelSession s = some s') :
    s'.cap = s.cap := by
  unfold cancelSession at h
  by_cases hc : s.phase = .fresh ∨ s.phase = .live
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem cancel_target_unchanged {s s' : Session} (h : cancelSession s = some s') :
    s'.target = s.target := by
  unfold cancelSession at h
  by_cases hc : s.phase = .fresh ∨ s.phase = .live
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem release_peer_unchanged {s s' : Session} (h : releaseSession s = some s') :
    s'.peer = s.peer := by
  unfold releaseSession at h
  by_cases hc : s.phase = .closing ∧ s.sealed
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem release_cap_unchanged {s s' : Session} (h : releaseSession s = some s') :
    s'.cap = s.cap := by
  unfold releaseSession at h
  by_cases hc : s.phase = .closing ∧ s.sealed
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem release_target_unchanged {s s' : Session} (h : releaseSession s = some s') :
    s'.target = s.target := by
  unfold releaseSession at h
  by_cases hc : s.phase = .closing ∧ s.sealed
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem cancel_granted {s s' : Session} (h : cancelSession s = some s') :
    s'.granted = s.granted := by
  unfold cancelSession at h
  by_cases hc : s.phase = .fresh ∨ s.phase = .live
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem release_granted {s s' : Session} (h : releaseSession s = some s') :
    s'.granted = s.granted := by
  unfold releaseSession at h
  by_cases hc : s.phase = .closing ∧ s.sealed
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem start_stream_target_unchanged {a : Acl} {s s' : Stream}
    (h : startStream a s = some s') : s'.target = s.target := by
  unfold startStream at h
  by_cases hc : s.phase = .open ∧ s.target = a.node ∧ a.allowsB s.peer s.cap
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem start_session_target_unchanged {a : Acl} {s s' : Session}
    (h : startSession a s = some s') : s'.target = s.target := by
  unfold startSession at h
  by_cases hc : s.phase = .fresh ∧ s.target = a.node ∧ s.cap = .shell ∧ a.allowsB s.peer s.cap
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem start_session_granted {a : Acl} {s s' : Session}
    (h : startSession a s = some s') : s'.granted = true := by
  unfold startSession at h
  by_cases hc : s.phase = .fresh ∧ s.target = a.node ∧ s.cap = .shell ∧ a.allowsB s.peer s.cap
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem start_session_fresh {a : Acl} {s s' : Session}
    (h : startSession a s = some s') : s.phase = .fresh := by
  unfold startSession at h
  by_cases hc : s.phase = .fresh ∧ s.target = a.node ∧ s.cap = .shell ∧ a.allowsB s.peer s.cap
  · exact hc.1
  · rw [if_neg hc] at h
    cases h

theorem effect_requires_grant {s s' : Session} (h : effectSession s = some s') :
    s.granted = true := by
  unfold effectSession at h
  by_cases hc : s.phase = .live ∧ s.granted
  · exact hc.2
  · rw [if_neg hc] at h
    cases h

theorem effect_requires_live {s s' : Session} (h : effectSession s = some s') :
    s.phase = .live := by
  unfold effectSession at h
  by_cases hc : s.phase = .live ∧ s.granted
  · exact hc.1
  · rw [if_neg hc] at h
    cases h

theorem control_requires_live {s s' : Session} (h : controlSession s = some s') :
    s.phase = .live ∧ s.granted = true := by
  unfold controlSession at h
  by_cases hc : s.phase = .live ∧ s.granted
  · exact hc
  · rw [if_neg hc] at h
    cases h

theorem release_requires_sealed {s s' : Session} (h : releaseSession s = some s') :
    s.phase = .closing ∧ s.sealed = true := by
  unfold releaseSession at h
  by_cases hc : s.phase = .closing ∧ s.sealed
  · exact hc
  · rw [if_neg hc] at h
    cases h

theorem cancel_phase {s s' : Session} (h : cancelSession s = some s') :
    s'.phase = .cancelled := by
  unfold cancelSession at h
  by_cases hc : s.phase = .fresh ∨ s.phase = .live
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem release_phase {s s' : Session} (h : releaseSession s = some s') :
    s'.phase = .released := by
  unfold releaseSession at h
  by_cases hc : s.phase = .closing ∧ s.sealed
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  · rw [if_neg hc] at h
    cases h

theorem cancel_requires_live {s s' : Session} (h : cancelSession s = some s') :
    s.phase = .fresh ∨ s.phase = .live := by
  unfold cancelSession at h
  by_cases hc : s.phase = .fresh ∨ s.phase = .live
  · exact hc
  · rw [if_neg hc] at h
    cases h

end Authority

end Switchboard.Peering
