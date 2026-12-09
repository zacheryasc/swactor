import Refinement
import Check

set_option warningAsError true

/-!
Evidence for the representativeness boundary.

The fixed CI bounds are a finite slice, not a quotient of arbitrary tags.  The
state reached by spawning an actor that accepts type tag `2` is well-formed and
reachable, but it is not representable at the default `(3,4,2,1,1)` bounds
because `maxTag = 2` and the endpoint accepts `2`.  A theorem that the fixed
bounds represent every finite concrete trace is therefore false; the honest
claim is the trace-relative parametrization documented in `obligations.md`.
-/

namespace ActorCore

def tagTwoState : State :=
  match step? emptyState (.spawn 0 2) with
  | some s => s
  | none => emptyState

theorem tagTwoState_reachable : step? emptyState (.spawn 0 2) = some tagTwoState := by
  simp [tagTwoState, step?, emptyState]

theorem tagTwoState_endpoint :
    tagTwoState.endpoints 0 = some (.actor 2 .fresh 0 [] none false) := by
  simp [tagTwoState, step?, emptyState, State.addEndpoint, State.updateEndpoint,
    State.setNextAddr]

theorem fixed_bounds_reject_tag_two :
    repB ⟨3, 4, 2, 1, 1⟩ (ofState ⟨3, 4, 2, 1, 1⟩ tagTwoState) = false := by
  native_decide

/-- The same state is representable once the tag bound is raised: the fixed
    CI bound is a parameter choice, not a quotient of arbitrary tags. -/
theorem tag_two_represented_with_maxTag_three :
    repB ⟨3, 4, 3, 1, 1⟩ (ofState ⟨3, 4, 3, 1, 1⟩ tagTwoState) = true := by
  native_decide

end ActorCore
