import Driver

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

/-!
`ENGINE-NR`, `ENGINE-WAKE`, and `IMPL-PROGRESS` at the multi-worker scheduler
level.

`Driver.lean` models one driver and one worker.  This file adds the missing
round-robin scheduling layer: a worker is owned by at most one driver, a tick
clears ownership, and one fair round processes every runnable worker exactly
once.  It is a scheduling abstraction, not a refinement of the OS executor.
-/

namespace ActorCore

structure ScheduledWorker where
  pending : Nat
  processed : Nat
  owner : Option Nat
deriving Repr, DecidableEq

structure Fleet where
  workers : List ScheduledWorker
  clock : Nat
deriving Repr, DecidableEq

def ScheduledWorker.acquire (w : ScheduledWorker) (driver : Nat) :
    Option ScheduledWorker :=
  match w.owner with
  | some _ => none
  | none => some { w with owner := some driver }

def ScheduledWorker.release (w : ScheduledWorker) : ScheduledWorker :=
  { w with owner := none }

def ScheduledWorker.roundStep (w : ScheduledWorker) : ScheduledWorker :=
  if w.pending = 0 then { w with owner := none }
  else { w with pending := w.pending - 1, processed := w.processed + 1, owner := none }

/-- One fair round: every worker with pending work processes exactly one item. -/
def Fleet.round (f : Fleet) : Fleet :=
  { workers := f.workers.map ScheduledWorker.roundStep
    clock := f.clock + 1 }

theorem acquire_owned {w w' : ScheduledWorker} {driver driver' : Nat}
    (h : w.owner = some driver) (ha : w.acquire driver' = some w') : False := by
  simp [ScheduledWorker.acquire, h] at ha

theorem acquire_clears_none {w w' : ScheduledWorker} {driver : Nat}
    (h : w.owner = none) (ha : w.acquire driver = some w') :
    w'.owner = some driver := by
  simp [ScheduledWorker.acquire, h] at ha
  subst w'
  rfl

theorem roundStep_clears_owner (w : ScheduledWorker) :
    (w.roundStep).owner = none := by
  by_cases h : w.pending = 0 <;> simp [ScheduledWorker.roundStep, h]

theorem roundStep_progress {w : ScheduledWorker} (hp : 0 < w.pending) :
    (w.roundStep).processed = w.processed + 1 ∧
      (w.roundStep).pending = w.pending - 1 := by
  have hne : w.pending ≠ 0 := by omega
  simp [ScheduledWorker.roundStep, hne]

/-- A fair round processes every runnable worker exactly once. -/
theorem round_progress {f : Fleet} {w : ScheduledWorker}
    (hmem : w ∈ f.workers) (hpending : 0 < w.pending) :
    w.roundStep ∈ (f.round).workers ∧
      (w.roundStep).processed = w.processed + 1 ∧
      (w.roundStep).pending = w.pending - 1 := by
  refine ⟨?_, roundStep_progress hpending⟩
  unfold Fleet.round
  exact List.mem_map.mpr ⟨w, hmem, rfl⟩

end ActorCore
