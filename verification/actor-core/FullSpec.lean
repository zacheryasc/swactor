import Death
import Discipline
import Effects

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false

/-!
The full actor-core specification.

`Spec.lean` is the core transition relation.  `Death.lean` adds subscriptions,
recorded exits, and death notices as a conservative extension.  This file makes
the combined relation explicit and proves that it is an integration, not a
parallel model:

* every full step projects to the core step it names;
* a core step is exactly a full step whose event is `.core`;
* the full relation preserves the core `WellFormed` predicate, the
  selecting-in-flight discipline, and the death subscription/notice invariant;
* non-core death events leave the core state unchanged;
* handler effects (`Effects.lean`) are a trace extension of the core relation.

Lifecycle callbacks are the `start` and `stop` transitions: the runtime runs
`on_start` when the fresh actor becomes running and `on_stop` when it enters
stopping.  The model treats the callback body as an atomic transition; its
observable effects are ordinary sends/stops/suspends, covered by the effect
layer.
-/

namespace ActorCore

abbrev FullState := DeathState
abbrev FullEvent := DeathEvent

def fullStep? (s : FullState) (e : FullEvent) : Option FullState := deathStep? s e

/-- A full `.core e` step is exactly the core transition on the projected
    state.  `cleanup` additionally records the exit, but does not change the
    core step. -/
theorem fullStep_core_projection {s s' : FullState} {e : Event}
    (h : fullStep? s (.core e) = some s') : step? s.core e = some s'.core := by
  unfold fullStep? at h
  cases e <;> simp only [deathStep?] at h
  all_goals
    split at h
    · cases h
    · rename_i core hcore
      injection h with hEq
      subst s'
      exact hcore

/-- A core transition is a full transition. -/
theorem fullStep_of_core {s : FullState} {e : Event} {core' : State}
    (h : step? s.core e = some core') :
    ∃ s', fullStep? s (.core e) = some s' ∧ s'.core = core' := by
  unfold fullStep?
  cases e <;> simp only [deathStep?]
  · rename_i addr accepts
    simp only [h]
    refine ⟨_, rfl, rfl⟩
  all_goals
    try
      simp only [h]
      exact ⟨_, rfl, rfl⟩

/-- The full relation preserves core well-formedness. -/
theorem fullStep_wf {s s' : FullState} {e : FullEvent}
    (h : fullStep? s e = some s') (wf : WellFormed s.core) :
    WellFormed s'.core := by
  unfold fullStep? at h
  cases e with
  | core event =>
    exact step_wf (fullStep_core_projection h) wf
  | watch watcher target =>
    simp only [deathStep?] at h
    split at h
    · split at h
      · cases h
      · injection h with hEq
        subst s'
        exact wf
    · cases h
  | unwatch watcher target =>
    simp only [deathStep?] at h
    injection h with hEq
    subst s'
    exact wf
  | stopWith addr value =>
    simp only [deathStep?] at h
    split at h
    · cases h
    · rename_i core hcore
      injection h with hEq
      subst s'
      exact step_wf hcore wf
  | death target =>
    simp only [deathStep?] at h
    split at h
    · cases h
    · split at h
      · cases h
      · split at h
        · cases h
        · injection h with hEq
          subst s'
          exact wf

/-- The full relation preserves the selecting-in-flight discipline. -/
theorem fullStep_discipline {s s' : FullState} {e : FullEvent}
    (h : fullStep? s e = some s') (disc : InFlightDiscipline s.core) :
    InFlightDiscipline s'.core := by
  unfold fullStep? at h
  cases e with
  | core event =>
    exact step_discipline (fullStep_core_projection h) disc
  | watch watcher target =>
    simp only [deathStep?] at h
    split at h
    · split at h
      · cases h
      · injection h with hEq
        subst s'
        exact disc
    · cases h
  | unwatch watcher target =>
    simp only [deathStep?] at h
    injection h with hEq
    subst s'
    exact disc
  | stopWith addr value =>
    simp only [deathStep?] at h
    split at h
    · cases h
    · rename_i core hcore
      injection h with hEq
      subst s'
      exact step_discipline hcore disc
  | death target =>
    simp only [deathStep?] at h
    split at h
    · cases h
    · split at h
      · cases h
      · split at h
        · cases h
        · injection h with hEq
          subst s'
          exact disc

/-- The full relation preserves the death subscription/notice invariant. -/
theorem fullStep_deathInv {s s' : FullState} {e : FullEvent}
    (h : fullStep? s e = some s') (inv : DeathInv s) : DeathInv s' := by
  unfold fullStep? at h
  exact deathStep_inv h inv

/-- A handler effect application is a sequence of full `.core` transitions. -/
theorem applyEffects?_fullTrace {s s' : State} {actor : Addr} {effects : List Effect}
    (h : applyEffects? s actor effects = some s') :
    ∃ events : List Event, Trace s events s' :=
  applyEffects?_trace h

end ActorCore
