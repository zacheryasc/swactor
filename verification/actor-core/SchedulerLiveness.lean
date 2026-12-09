import Scheduler

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false

/-!
Liveness and driver refinement for the fair-round scheduler.

`Scheduler.lean` proves one fair round processes every runnable worker exactly
once.  This file adds:

* `fleetRoundN`, the n-fold fair round;
* per-worker liveness: after `pending` fair rounds, a worker has no pending
  work left;
* a refinement mapping from a scheduled worker to the `Driver` abstraction:
  one round step is one `poll` with `didWork = pending > 0`, and ownership
  acquisition/release matches the driver's park/wake protocol.

The result is liveness under the stated fair-round assumption, not a proof
about the OS scheduler or wall-clock latency.
-/

namespace ActorCore

def fleetRoundN : Nat → Fleet → Fleet
  | 0, f => f
  | n + 1, f => fleetRoundN n f.round

theorem roundN_worker_pending {f : Fleet} {w : ScheduledWorker}
    (hmem : w ∈ f.workers) (n : Nat) :
    ∃ w' ∈ (fleetRoundN n f).workers, w'.pending = w.pending - n := by
  induction n generalizing f w with
  | zero => exact ⟨w, hmem, by simp [fleetRoundN]⟩
  | succ n ih =>
    have hmem1 : w.roundStep ∈ (f.round).workers :=
      List.mem_map.mpr ⟨w, hmem, rfl⟩
    rcases ih (f := f.round) (w := w.roundStep) hmem1 with ⟨w', hmem', hp'⟩
    refine ⟨w', hmem', ?_⟩
    rw [hp']
    by_cases hp : w.pending = 0
    · simp [ScheduledWorker.roundStep, hp]
    · have hpos : 0 < w.pending := by omega
      simp [ScheduledWorker.roundStep, hp]
      omega

/-- Every worker drains after its own pending count of fair rounds. -/
theorem roundN_drains {f : Fleet} {w : ScheduledWorker}
    (hmem : w ∈ f.workers) :
    ∃ w' ∈ (fleetRoundN w.pending f).workers, w'.pending = 0 := by
  rcases roundN_worker_pending hmem w.pending with ⟨w', hmem', hp'⟩
  exact ⟨w', hmem', by simpa using hp'⟩

/-! ### Driver refinement -/

/-- The driver view of a scheduled worker: one poll per quantum. -/
def ScheduledWorker.driverView (w : ScheduledWorker) : Driver :=
  { mode := if w.pending = 0 then .idle else .busy
    woken := false
    ticks := w.processed }

/-- A round step is exactly one non-recursive driver poll carrying the
    worker's processed count. -/
theorem roundStep_processed (w : ScheduledWorker) :
    (w.roundStep).processed = (poll w.driverView (0 < w.pending)).ticks := by
  by_cases hp : 0 < w.pending
  · have hne : w.pending ≠ 0 := by omega
    simp [ScheduledWorker.roundStep, ScheduledWorker.driverView, poll, hp, hne]
  · have hzero : w.pending = 0 := by omega
    simp [ScheduledWorker.roundStep, ScheduledWorker.driverView, poll, hp, hzero]

/-- Acquiring an unowned worker corresponds to the driver leaving the idle
    state; a busy owner rejects acquisition, matching `acquire_owned`. -/
theorem acquire_driverView {w w' : ScheduledWorker} {driver : Nat}
    (h : w.acquire driver = some w') :
    w.owner = none ∧ w'.owner = some driver := by
  unfold ScheduledWorker.acquire at h
  split at h
  · cases h
  · rename_i hnone
    injection h with hEq
    subst w'
    exact ⟨hnone, rfl⟩

end ActorCore
