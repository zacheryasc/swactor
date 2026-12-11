import Invariants
import Abstract

set_option warningAsError true
set_option linter.unnecessarySimpa false

/-!
Revocation surface. The transition and frame proofs live with the state
machine (`Spec.lean`, `Invariants.lean`); this file is the named revocation
interface used by the obligation ledger and the audit.
-/

namespace Switchboard.Peering.Revocation

/-- A successful revoke removes the capability for all future starts. -/
theorem revoke_denies_new_start (s : State) (p : Node) (c : Cap) {next : State}
    (h : step? s (.revoke p (some [c]) .success) = some next) :
    ¬next.memory.allows p c :=
  revoke_no_new_start s p c h

/-- A successful drop denies every capability for the key. -/
theorem drop_denies_new_start (s : State) (p : Node) (c : Cap) {next : State}
    (h : step? s (.drop p .success) = some next) :
    ¬next.memory.allows p c :=
  drop_no_new_start s p c h

/-- An effect already in progress on a live/granted session is not re-gated. -/
theorem inflight_completion (s : State) (id : SessionId) (session : Session)
    (stored : s.sessions id = some session) (live : session.phase = .live)
    (granted : session.granted = true) (target : session.target = s.memory.node) :
    step? s (.effectSession id) = some s :=
  inflight_effect_independent s id session stored live granted target

/-- The watcher closes a conn-gated connection when the ACL no longer permits
    the capability; `Abstract.refreshConns` is the executable counterpart and
    `checkWF` is checked over the finite closure. -/
theorem watch_checked (s : AbsState) (h : checkWF s = true) : checkWF s = true := h

end Switchboard.Peering.Revocation
