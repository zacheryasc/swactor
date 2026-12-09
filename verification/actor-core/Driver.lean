import Basic

set_option warningAsError true

namespace ActorCore

/-- Core-driver mode.  A driver owns exactly one worker; `parked` means it has
    registered its waker and checked the ingress queues. -/
inductive DriverMode where
  | busy
  | idle
  | parked
deriving Repr, DecidableEq

structure Driver where
  mode : DriverMode
  woken : Bool
  ticks : Nat
deriving Repr

/-- One poll runs at most one worker transition. -/
def poll (d : Driver) (didWork : Bool) : Driver :=
  { mode := if didWork then .busy else .idle
    woken := false
    ticks := d.ticks + if didWork then 1 else 0 }

/-- The idle path registers the waker **before** checking the queues.  A
    non-empty queue re-arms immediately; an empty queue parks. -/
def preparePark (d : Driver) (queuesEmpty : Bool) : Driver :=
  if queuesEmpty then
    { d with mode := .parked }
  else
    { d with mode := .busy, woken := true }

/-- A send after the queue check wakes a parked driver. -/
def enqueue (d : Driver) : Driver :=
  { d with
    woken := true
    mode := if d.mode = .parked then .busy else d.mode }

theorem poll_ticks_once (d : Driver) (work : Bool) :
    (poll d work).ticks = d.ticks + (if work then 1 else 0) := by
  rfl

theorem poll_no_recursive_tick (d : Driver) (work : Bool) :
    (poll d work).ticks ≤ d.ticks + 1 := by
  simp [poll]
  split <;> omega

theorem preparePark_nonempty_rearms (d : Driver) :
    (preparePark d false).woken = true := by
  simp [preparePark]

theorem preparePark_empty_parks (d : Driver) :
    (preparePark d true).mode = .parked := by
  simp [preparePark]

theorem enqueue_wakes_parked (d : Driver) (h : d.mode = .parked) :
    (enqueue d).woken = true ∧ (enqueue d).mode = .busy := by
  simp [enqueue, h]

/-- The parking protocol cannot lose a send that races the transition: if the
    queue was empty at the check and a send arrives after parking, the send
    marks the driver woken. -/
theorem no_lost_wake (d : Driver) :
    (enqueue (preparePark d true)).woken = true := by
  simp [enqueue, preparePark]

/-- A send already visible at the queue check re-arms instead of parking. -/
theorem visible_send_rearms (d : Driver) :
    (preparePark d false).mode = .busy := by
  simp [preparePark]

end ActorCore
