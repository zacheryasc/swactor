import Abstract
import Check

set_option warningAsError true
set_option linter.unnecessarySimpa false

namespace Switchboard.Peering

namespace Represent

/-- Trace-relative representability: a state is represented by the finite
    domain only when every slot and peer bit lies inside the declared bounds. -/
def representable (b : Bounds) (s : AbsState) : Prop := s.inBounds b = true

theorem empty_representable (b : Bounds) : representable b (AbsState.empty b) := by
  unfold representable AbsState.inBounds AbsState.empty
  simp [Array.size_replicate]
  exact Nat.two_pow_pos b.peers

/-- Representability fixes the finite domains: peer, connection, stream, and
    session slots all have the declared size. -/
theorem representable_sizes {b : Bounds} {s : AbsState} (h : representable b s) :
    s.peerCaps.size = b.peers ∧ s.conns.size = b.conns ∧
      s.streams.size = b.sessions ∧ s.sessions.size = b.sessions := by
  unfold representable AbsState.inBounds at h
  have hp := of_decide_eq_true h
  exact ⟨hp.1, hp.2.1, hp.2.2.1, hp.2.2.2.1⟩

/-- The abstraction is a quotient of the concrete transition system only under
    the declared bounds. Renaming a slot or peer outside them is not claimed. -/
theorem boundary_is_declared {b : Bounds} {s : AbsState} (h : representable b s) :
    s.peerCaps.size = b.peers :=
  (representable_sizes h).1

end Represent

namespace Limits

/-- A finite ceiling for one summary state. The exact product is not used by
    the checker; the theorem records that each factor is finite and fixed. -/
def stateCeiling (b : Bounds) : Nat :=
  (2 ^ b.peers) ^ b.peers * (b.conns + 1) ^ (b.caps + 2) *
    (b.sessions + 1) ^ (3 * b.caps + 4)

theorem stateCeiling_positive (b : Bounds) : 0 < stateCeiling b := by
  unfold stateCeiling
  exact Nat.mul_pos (Nat.mul_pos (Nat.pow_pos (Nat.two_pow_pos b.peers))
    (Nat.pow_pos (Nat.succ_pos b.conns))) (Nat.pow_pos (Nat.succ_pos b.sessions))

/-- The fixed-bound witness: a representable state has exactly the declared
    number of peer slots. Arbitrary peer counts are outside the model. -/
theorem fixed_boundary {b : Bounds} {s : AbsState} (h : Represent.representable b s) :
    s.peerCaps.size = b.peers :=
  Represent.boundary_is_declared h

end Limits

end Switchboard.Peering
