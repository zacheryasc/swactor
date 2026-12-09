import Discipline
import WF

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false

/-!
Handler effects.

`Spec.endOk` records the effects a handler emitted (`send`, `stopSelf`,
`suspendSelf`) but does not apply them in the core transition: the handler's
return and the effects it performed are separate runtime steps.  This file
gives the missing application layer.  Each effect is a legal core event:

* `send` allocates the next occurrence and admits it to the target;
* `stopSelf` is a `stop` at the handler's actor;
* `suspendSelf` is a `suspend` at the handler's actor.

The core transition remains independent of the recorded list
(`endOk_effects_irrelevant`); applying effects afterwards is a trace
extension, and it preserves `WellFormed` and the selecting-in-flight
discipline.
-/

namespace ActorCore

/-- Apply one recorded handler effect at `actor`. -/
def applyEffect? (s : State) (actor : Addr) : Effect → Option State
  | .send target tag value =>
    step? s (.admit s.nextOcc target (Msg.mk tag value))
  | .stopSelf => step? s (.stop actor)
  | .suspendSelf => step? s (.suspend actor)

def applyEffects? (s : State) (actor : Addr) : List Effect → Option State
  | [] => some s
  | effect :: rest =>
    match applyEffect? s actor effect with
    | none => none
    | some next => applyEffects? next actor rest

/-- Every single effect is one core event, so it preserves well-formedness. -/
theorem applyEffect?_wf {s s' : State} {actor : Addr} {effect : Effect}
    (h : applyEffect? s actor effect = some s') (wf : WellFormed s) :
    WellFormed s' := by
  cases effect with
  | send target tag value =>
    exact step_wf (by simpa [applyEffect?] using h) wf
  | stopSelf =>
    exact step_wf (by simpa [applyEffect?] using h) wf
  | suspendSelf =>
    exact step_wf (by simpa [applyEffect?] using h) wf

/-- Every single effect preserves the selecting-in-flight discipline. -/
theorem applyEffect?_discipline {s s' : State} {actor : Addr} {effect : Effect}
    (h : applyEffect? s actor effect = some s') (disc : InFlightDiscipline s) :
    InFlightDiscipline s' := by
  cases effect with
  | send target tag value =>
    exact step_discipline (by simpa [applyEffect?] using h) disc
  | stopSelf =>
    exact step_discipline (by simpa [applyEffect?] using h) disc
  | suspendSelf =>
    exact step_discipline (by simpa [applyEffect?] using h) disc

theorem applyEffects?_wf {s s' : State} {actor : Addr} {effects : List Effect}
    (h : applyEffects? s actor effects = some s') (wf : WellFormed s) :
    WellFormed s' := by
  induction effects generalizing s with
  | nil =>
    simp only [applyEffects?] at h
    injection h with hEq
    subst s'
    exact wf
  | cons effect rest ih =>
    simp only [applyEffects?] at h
    split at h
    · contradiction
    · rename_i next hnext
      exact ih h (applyEffect?_wf hnext wf)

theorem applyEffects?_discipline {s s' : State} {actor : Addr} {effects : List Effect}
    (h : applyEffects? s actor effects = some s') (disc : InFlightDiscipline s) :
    InFlightDiscipline s' := by
  induction effects generalizing s with
  | nil =>
    simp only [applyEffects?] at h
    injection h with hEq
    subst s'
    exact disc
  | cons effect rest ih =>
    simp only [applyEffects?] at h
    split at h
    · contradiction
    · rename_i next hnext
      exact ih h (applyEffect?_discipline hnext disc)

/-- A successful effect application extends the core trace by one event. -/
theorem applyEffect?_trace {s s' : State} {actor : Addr} {effect : Effect}
    (h : applyEffect? s actor effect = some s') :
    ∃ event : Event, step? s event = some s' := by
  cases effect with
  | send target tag value =>
    exact ⟨.admit s.nextOcc target (Msg.mk tag value), h⟩
  | stopSelf =>
    exact ⟨.stop actor, h⟩
  | suspendSelf =>
    exact ⟨.suspend actor, h⟩

theorem Trace.append {s m m' : State} {e1 e2 : List Event}
    (h1 : Trace s e1 m) (h2 : Trace m e2 m') : Trace s (e1 ++ e2) m' := by
  induction h2 with
  | nil => simpa using h1
  | cons tr step ih =>
    have h := Trace.cons ih step
    simpa [List.append_assoc] using h

/-- Applying a list of effects extends the core trace by the corresponding
    events, ending at the same state. -/
theorem applyEffects?_trace {s s' : State} {actor : Addr} {effects : List Effect}
    (h : applyEffects? s actor effects = some s') :
    ∃ events : List Event, Trace s events s' := by
  induction effects generalizing s with
  | nil =>
    simp only [applyEffects?] at h
    injection h with hEq
    subst s'
    exact ⟨[], .nil⟩
  | cons effect rest ih =>
    simp only [applyEffects?] at h
    split at h
    · contradiction
    · rename_i next hnext
      rcases applyEffect?_trace hnext with ⟨event, hevent⟩
      rcases ih h with ⟨events, htrace⟩
      have hfirst : Trace s [event] next := .cons .nil hevent
      refine ⟨[event] ++ events, ?_⟩
      simpa using Trace.append hfirst htrace

end ActorCore
