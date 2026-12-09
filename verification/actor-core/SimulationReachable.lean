import SimulationUnconditional
import Hid
import Live
import Represent

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

/-- The next-address cursor only stays put or advances by one. -/
theorem step_nextAddr {s s' : State} {e : Event} (hs : step? s e = some s') :
    s'.nextAddr = s.nextAddr ∨ s'.nextAddr = s.nextAddr + 1 := by
  cases e <;> simp only [step?] at hs
  all_goals
    repeat' (split at hs <;> try contradiction)
    all_goals
      have hEq := Option.some.inj hs
      subst s'
      simp only [State.setNextOcc, State.setNextAddr, setTracked_nextAddr,
        setStatus_nextAddr, setStatusIfNonterminal_nextAddr, dropIds_nextAddr,
        clearPending_nextAddr, retireTargeting_nextAddr,
        State.updateEndpoint, State.removeEndpoint, State.addEndpoint]
      simp

/-- A concrete step from a state reachable from `emptyState` is simulated by
    an abstract step at the trace-relative bounds of the target state.  This is
    the unconditional non-canonical simulation statement: the bounds are chosen
    after the step, so terminal forgetting, pending sorting, and occurrence
    renaming are all absorbed. -/
theorem absSimulation_reachable {s s' : State} {events : List Event} {e : Event}
    (tr : Trace emptyState events s) (hstep : step? s e = some s') :
    ∃ b : Bounds, ∃ e' : Event,
      stepAbs b (ofState b s) e' = some (ofState b s') := by
  let tr' : Trace emptyState (events ++ [e]) s' := .cons tr hstep
  have wfS : WellFormed s := trace_wf tr emptyState_wf
  have liveS : LiveTargets s :=
    Trace.liveTargets tr emptyState_wf emptyState_discipline emptyState_liveTargets
  have alignS : OccIdAligned s :=
    Trace.occIdAligned tr emptyState_occIdAligned
  have wfS' : WellFormed s' := trace_wf tr' emptyState_wf
  have liveS' : LiveTargets s' :=
    Trace.liveTargets tr' emptyState_wf emptyState_discipline emptyState_liveTargets
  have alignS' : OccIdAligned s' :=
    Trace.occIdAligned tr' emptyState_occIdAligned
  let b := boundsFor s'
  have hrep : repB b (ofState b s') = true :=
    repB_ofState_boundsFor s' wfS' liveS'
  have hAddr : s.nextAddr ≤ b.maxAddrs := by
    rcases step_nextAddr hstep with h | h <;> simp [b, boundsFor, h] <;> omega
  have hOcc : s.nextOcc ≤ b.maxOccs := by
    rcases step_nextOcc hstep with h | h <;> simp [b, boundsFor, h] <;> omega
  rcases absSimulation b s e s' wfS liveS alignS hAddr hOcc hstep hrep with ⟨e', he'⟩
  exact ⟨b, e', he'⟩

end ActorCore
