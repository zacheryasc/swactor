import Acl

set_option warningAsError true
set_option linter.unnecessarySimpa false

namespace Switchboard.Peering

/-- Outcomes of the staged-write commit protocol. `failAfterRename` models a
    rename that succeeded but whose directory sync failed: the new file is
    complete and visible, while the in-memory snapshot is unchanged. -/
inductive CommitOutcome where
  | success
  | failBeforeRename
  | failAfterRename
deriving DecidableEq, Repr, Inhabited

/-- Durable ACL state: the committed file (if any) and the live snapshot. -/
structure Durable where
  memory : Acl
  disk : Option Acl
deriving Inhabited

namespace Durable

def commit (d : Durable) (candidate : Acl) : CommitOutcome → Durable
  | .success => { memory := candidate, disk := some candidate }
  | .failBeforeRename => d
  | .failAfterRename => { memory := d.memory, disk := some candidate }

def restart (d : Durable) (fallback : Acl) : Durable :=
  { memory := d.disk.getD fallback, disk := d.disk }

theorem commit_success (d : Durable) (candidate : Acl) :
    (d.commit candidate .success).memory = candidate ∧
      (d.commit candidate .success).disk = some candidate := by
  simp [commit]

theorem commit_fail_before_unchanged (d : Durable) (candidate : Acl) :
    d.commit candidate .failBeforeRename = d := rfl

theorem commit_fail_after_memory_unchanged (d : Durable) (candidate : Acl) :
    (d.commit candidate .failAfterRename).memory = d.memory ∧
      (d.commit candidate .failAfterRename).disk = some candidate := by
  simp [commit]

theorem restart_loads_disk (d : Durable) (fallback : Acl) :
    (d.restart fallback).memory = d.disk.getD fallback ∧
      (d.restart fallback).disk = d.disk := by
  simp [restart]

theorem restart_after_success (d : Durable) (candidate fallback : Acl) :
    ((d.commit candidate .success).restart fallback).memory = candidate := by
  simp [restart, commit]

theorem restart_after_fail_after (d : Durable) (candidate fallback : Acl) :
    (d.commit candidate .failAfterRename).restart fallback =
      { memory := candidate, disk := some candidate } := by
  simp [restart, commit]

/-- A failed rename leaves the old complete file in place. -/
theorem restart_after_fail_before (d : Durable) (candidate fallback : Acl) :
    (d.commit candidate .failBeforeRename).restart fallback =
      { memory := d.disk.getD fallback, disk := d.disk } := by
  simp [restart, commit]

/-- Restart never produces a partial ACL: memory equals either the previous
    complete file or, when none exists, the empty fallback. -/
theorem restart_is_complete (d : Durable) (fallback : Acl) :
    (d.restart fallback).memory = d.disk.getD fallback :=
  (restart_loads_disk d fallback).1

end Durable

end Switchboard.Peering
