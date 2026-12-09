import Spec

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

/-!
`CORE-DEATH`: monitors and watchers.

The core transition system in `Spec.lean` deliberately omits subscription
bookkeeping.  This file adds it as a conservative extension: a `DeathState`
wraps a core `State` and adds subscriptions, recorded exits, and delivered
notifications.  The extension only reads core endpoints; it never changes the
core transition relation.

Properties:

* a subscription exists only after a live target and is removed by delivery;
* a death notification is enabled only after the target endpoint is gone and
  an exit record exists;
* each subscription receives at most one notification;
* the notification carries the recorded reason and exit value.
-/

namespace ActorCore

inductive ExitReason where
  | stopped
  | completed
  | panicked
  | nodeDown
deriving Repr, DecidableEq

structure ExitInfo where
  reason : ExitReason
  value : Option Nat
deriving Repr, DecidableEq

structure DownNotice where
  watcher : Addr
  target : Addr
  reason : ExitReason
  value : Option Nat
deriving Repr, DecidableEq

structure DeathState where
  core : State
  watchers : List (Addr × Addr)
  exits : List (Addr × ExitInfo)
  down : List DownNotice
  exitValues : List (Addr × Nat)

inductive DeathEvent where
  | core (event : Event)
  | watch (watcher target : Addr)
  | unwatch (watcher target : Addr)
  | stopWith (addr : Addr) (value : Nat)
  | death (target : Addr)
deriving Repr, DecidableEq

namespace DeathState

def hasWatcher (s : DeathState) (w t : Addr) : Bool := (w, t) ∈ s.watchers

def hasNotice (s : DeathState) (w t : Addr) : Bool :=
  s.down.any (fun n => n.watcher = w && n.target = t)

def exitOf (s : DeathState) (t : Addr) : Option ExitInfo :=
  match s.exits.find? (fun pair => pair.1 = t) with
  | some pair => some pair.2
  | none => none

def setExit (s : DeathState) (t : Addr) (info : ExitInfo) : DeathState :=
  { s with exits := (t, info) :: s.exits.filter (fun pair => pair.1 != t) }

def takeExitValue (s : DeathState) (a : Addr) : Option Nat × DeathState :=
  match s.exitValues.find? (fun pair => pair.1 = a) with
  | some pair =>
    (some pair.2, { s with exitValues := s.exitValues.filter (fun p => p.1 != a) })
  | none => (none, s)

end DeathState

/-- Reason recorded when the core removes an actor. -/
def exitInfoFor (s : DeathState) (addr : Addr) : ExitInfo :=
  let (value, s) := s.takeExitValue addr
  match s.core.endpoints addr with
  | some (.actor _ .poisoned _ _ _ _) => { reason := .panicked, value := value }
  | _ =>
    match value with
    | some v => { reason := .completed, value := some v }
    | none => { reason := .stopped, value := none }

/-- One death-extension transition. -/
def deathStep? (s : DeathState) : DeathEvent → Option DeathState
  | .core (.cleanup addr) =>
    match step? s.core (.cleanup addr) with
    | none => none
    | some core =>
      let info := exitInfoFor s addr
      some { s with core := core, exits := (addr, info) :: s.exits.filter (fun p => p.1 != addr) }
  | .core event =>
    match step? s.core event with
    | none => none
    | some core => some { s with core := core }
  | .watch watcher target =>
    match s.core.endpoints target with
    | some (.actor ..) =>
      if s.hasWatcher watcher target || s.hasNotice watcher target then none
      else some { s with watchers := (watcher, target) :: s.watchers }
    | _ => none
  | .unwatch watcher target =>
    some { s with watchers := s.watchers.filter (fun pair => pair != (watcher, target)) }
  | .stopWith addr value =>
    match step? s.core (.stop addr) with
    | none => none
    | some core =>
      some { s with core := core, exitValues := (addr, value) :: s.exitValues.filter (fun p => p.1 != addr) }
  | .death target =>
    match s.core.endpoints target with
    | some _ => none
    | none =>
      match s.exits.find? (fun pair => pair.1 = target) with
      | none => none
      | some exitPair =>
        match s.watchers.find? (fun pair => pair.2 = target) with
        | none => none
        | some watchPair =>
          some { s with
            watchers := s.watchers.filter (fun pair => pair != watchPair)
            down := s.down ++ [{ watcher := watchPair.1, target := target
                                 reason := exitPair.2.reason, value := exitPair.2.value }] }

/-- A death delivery is enabled only after the target endpoint is removed. -/
theorem death_requires_removed {s s' : DeathState} {target : Addr}
    (h : deathStep? s (.death target) = some s') :
    s.core.endpoints target = none := by
  simp [deathStep?] at h
  split at h
  · contradiction
  · assumption

/-- A death delivery is enabled only when an exit record exists. -/
theorem death_requires_exit {s s' : DeathState} {target : Addr}
    (h : deathStep? s (.death target) = some s') :
    ∃ info, (target, info) ∈ s.exits := by
  simp [deathStep?] at h
  split at h
  · contradiction
  · split at h
    · contradiction
    · rename_i pair hpair
      have hmem := List.mem_of_find?_eq_some (p := fun (p : Addr × ExitInfo) => p.1 = target) (a := pair) hpair
      have hpred := List.find?_some (p := fun (p : Addr × ExitInfo) => p.1 = target) hpair
      have hEq : pair = (target, pair.2) := by
        cases pair with
        | mk a info =>
          have ha : a = target := by simpa using hpred
          simp [ha]
      rw [hEq] at hmem
      exact ⟨pair.2, hmem⟩

/-- A delivered notification carries the recorded reason and value. -/
theorem death_carries_exit {s s' : DeathState} {target : Addr}
    (h : deathStep? s (.death target) = some s') :
    ∃ notice, notice ∈ s'.down ∧ notice.target = target ∧
      ∃ info, (target, info) ∈ s.exits ∧ notice.reason = info.reason ∧
        notice.value = info.value := by
  simp [deathStep?] at h
  split at h
  · contradiction
  · split at h
    · contradiction
    · rename_i exitPair hexit
      split at h
      · contradiction
      · rename_i watchPair _
        simp only [Option.some.injEq] at h
        subst s'
        have hmem := List.mem_of_find?_eq_some (p := fun (p : Addr × ExitInfo) => p.1 = target) (a := exitPair) hexit
        have hpred := List.find?_some (p := fun (p : Addr × ExitInfo) => p.1 = target) hexit
        have hEq : exitPair = (target, exitPair.2) := by
          cases exitPair with
          | mk a info =>
            have ha : a = target := by simpa using hpred
            simp [ha]
        rw [hEq] at hmem
        refine ⟨{ watcher := watchPair.1, target := target
                  reason := exitPair.2.reason, value := exitPair.2.value }, ?_, rfl, exitPair.2,
          hmem, rfl, rfl⟩
        simp


/-! ### At-most-once delivery -/

/-- Subscription/notice discipline: watchers are duplicate-free, recorded
    notices are unique per (watcher, target) pair, and a notified pair is no
    longer a watcher, so it cannot be notified again. -/
def downPairs (s : DeathState) : List (Addr × Addr) :=
  s.down.map (fun n => (n.watcher, n.target))

def DeathInv (s : DeathState) : Prop :=
  s.watchers.Nodup ∧
  (downPairs s).Nodup ∧
  (∀ w t, (w, t) ∈ s.watchers → s.hasNotice w t = false)

theorem hasNotice_true_of_mem {s : DeathState} {n : DownNotice}
    (h : n ∈ s.down) : s.hasNotice n.watcher n.target = true := by
  unfold DeathState.hasNotice
  apply List.any_eq_true.mpr
  refine ⟨n, h, ?_⟩
  simp

theorem hasNotice_append {s : DeathState} {n : DownNotice} {w t : Addr} :
    ({ s with down := s.down ++ [n] }).hasNotice w t =
      (s.hasNotice w t || (n.watcher = w && n.target = t)) := by
  simp [DeathState.hasNotice, List.any_append]

/-- Every event preserves the subscription/notice discipline. -/
theorem deathStep_inv {s s' : DeathState} {e : DeathEvent}
    (h : deathStep? s e = some s') (inv : DeathInv s) : DeathInv s' := by
  cases e with
  | core event =>
    cases event <;> simp only [deathStep?] at h
    all_goals
      split at h
      · cases h
      · rename_i core hcore
        have hs := Option.some.inj h
        subst s'
        exact ⟨inv.1, inv.2.1, inv.2.2⟩
  | watch watcher target =>
    simp only [deathStep?] at h
    cases he : s.core.endpoints target with
    | none => simp [he] at h
    | some e =>
      cases e with
      | inbox _ _ _ => simp [he] at h
      | actor accepts status localState pending inFlight started =>
        simp only [he] at h
        by_cases hcond : (s.hasWatcher watcher target || s.hasNotice watcher target) = true
        · simp [hcond] at h
        · simp [hcond] at h
          subst s'
          have hfresh : (s.hasWatcher watcher target || s.hasNotice watcher target) = false := by
            simpa using hcond
          rw [Bool.or_eq_false_iff] at hfresh
          refine ⟨?_, inv.2.1, ?_⟩
          · rw [DeathState.hasWatcher] at hfresh
            simpa [DeathState.hasWatcher] using
              List.nodup_cons.mpr ⟨of_decide_eq_false hfresh.1, inv.1⟩
          · intro w t hmem
            rcases List.mem_cons.mp hmem with hEq | hold
            · injection hEq with hw ht
              subst hw
              subst ht
              exact hfresh.2
            · exact inv.2.2 w t hold
  | unwatch watcher target =>
    simp only [deathStep?] at h
    have hs := Option.some.inj h
    subst s'
    refine ⟨?_, inv.2.1, ?_⟩
    · exact inv.1.filter _
    · intro w t hmem
      exact inv.2.2 w t (List.mem_filter.mp hmem).1
  | stopWith addr value =>
    simp only [deathStep?] at h
    split at h
    · cases h
    · rename_i core hcore
      have hs := Option.some.inj h
      subst s'
      exact ⟨inv.1, inv.2.1, inv.2.2⟩
  | death target =>
    simp only [deathStep?] at h
    split at h
    · cases h
    · split at h
      · cases h
      · rename_i exitPair hexit
        split at h
        · cases h
        · rename_i watchPair hwatch
          have hs := Option.some.inj h
          subst s'
          rcases watchPair with ⟨watcher, watched⟩
          have hpred := List.find?_some hwatch
          simp only [decide_eq_true_eq] at hpred
          subst watched
          have hmemWatch : (watcher, target) ∈ s.watchers :=
            List.mem_of_find?_eq_some hwatch
          have hnot : s.hasNotice watcher target = false :=
            inv.2.2 watcher target hmemWatch
          have hfilterNotMem : (watcher, target) ∉
              s.watchers.filter (fun pair => pair != (watcher, target)) := by
            intro hmem
            have hfalse := (List.mem_filter.mp hmem).2
            simp at hfalse
          have hdownNot : (watcher, target) ∉ downPairs s := by
            intro hmem
            rcases List.mem_map.mp hmem with ⟨n, hn, hEq⟩
            have htrue := hasNotice_true_of_mem hn
            injection hEq with hw ht
            rw [hw, ht] at htrue
            rw [htrue] at hnot
            cases hnot
          refine ⟨?_, ?_, ?_⟩
          · exact inv.1.filter _
          · simp only [downPairs, List.map_append, List.map_cons, List.map_nil]
            exact List.nodup_append.mpr
              ⟨inv.2.1, by simp, by
                intro a ha b hb
                simp only [List.mem_singleton] at hb
                subst hb
                intro hEq
                exact hdownNot (hEq ▸ ha)⟩
          · intro w t hmem
            have hmem' := List.mem_filter.mp hmem
            have hold : (w, t) ∈ s.watchers := hmem'.1
            have hne : (w, t) ≠ (watcher, target) := by
              intro hEq
              have hfalse := hmem'.2
              rw [hEq] at hfalse
              simp at hfalse
            unfold DeathState.hasNotice
            rw [List.any_append]
            simp only [List.any_cons, List.any_nil, Bool.or_false]
            change (s.hasNotice w t ||
              (decide (watcher = w) && decide (target = t))) = false
            rw [inv.2.2 w t hold]
            have hcheck : (decide (watcher = w) && decide (target = t)) = false := by
              by_cases hw : watcher = w
              · by_cases ht : target = t
                · exfalso
                  exact hne (by rw [hw, ht])
                · simp [hw, ht]
              · simp [hw]
            rw [hcheck, Bool.false_or]

/-- The pair delivered by a death event leaves the watcher list. -/
theorem death_removes_watcher {s s' : DeathState} {target : Addr}
    (h : deathStep? s (.death target) = some s') (inv : DeathInv s) :
    ∃ w, (∃ n, n ∈ s'.down ∧ n.watcher = w ∧ n.target = target) ∧
      (w, target) ∉ s'.watchers := by
  simp only [deathStep?] at h
  split at h
  · cases h
  · split at h
    · cases h
    · rename_i exitPair hexit
      split at h
      · cases h
      · rename_i watchPair hwatch
        have hs := Option.some.inj h
        subst s'
        rcases watchPair with ⟨watcher, watched⟩
        have hpred := List.find?_some hwatch
        simp only [decide_eq_true_eq] at hpred
        subst watched
        refine ⟨watcher, ?_, ?_⟩
        · refine ⟨{ watcher := watcher, target := target
                    reason := exitPair.2.reason, value := exitPair.2.value }, ?_, rfl, rfl⟩
          simp
        · intro hmem
          have hmem' : (watcher, target) ∈
              s.watchers.filter (fun pair => pair != (watcher, target)) := hmem
          have hfalse := (List.mem_filter.mp hmem').2
          simp at hfalse

/-- A death event only removes subscriptions. -/
theorem death_watchers_subset {s s' : DeathState} {target : Addr}
    (h : deathStep? s (.death target) = some s') :
    ∀ {p}, p ∈ s'.watchers → p ∈ s.watchers := by
  intro p hmem
  simp only [deathStep?] at h
  split at h
  · cases h
  · split at h
    · cases h
    · split at h
      · cases h
      · rename_i watchPair hwatch
        have hs := Option.some.inj h
        subst s'
        exact (List.mem_filter.mp hmem).1

/-- A delivered notice is not duplicated by a later death event for the same
    target: the disposed pair is no longer a watcher, and the discipline
    prevents a notified pair from being re-added. -/
theorem death_no_repeat {s s' s'' : DeathState} {target : Addr}
    (h : deathStep? s (.death target) = some s')
    (inv : DeathInv s)
    (hnext : deathStep? s' (.death target) = some s'') :
    ∀ w, s'.hasNotice w target = true → (w, target) ∉ s''.watchers := by
  intro w hnotice hmem
  have inv' : DeathInv s' := deathStep_inv h inv
  have hmem' : (w, target) ∈ s'.watchers := death_watchers_subset hnext hmem
  have hfalse := inv'.2.2 w target hmem'
  rw [hnotice] at hfalse
  cases hfalse

end ActorCore
