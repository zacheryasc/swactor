import Basic

set_option warningAsError true
set_option linter.unnecessarySimpa false

namespace Switchboard.Peering

namespace Record

/-- Higher revision wins; equal revisions use the lexicographically smaller
    signature byte string (`tie`). Only verified records participate. -/
def wins (r s : Record) : Prop :=
  r.valid = true ∧ s.valid = true ∧
    (r.revision > s.revision ∨ (r.revision = s.revision ∧ r.tie < s.tie))

/-- Deterministic winner of two verified records. -/
def better (r s : Record) : Record :=
  if r.revision > s.revision then r
  else if s.revision > r.revision then s
  else if r.tie ≤ s.tie then r
  else s

def monotone (current incoming : Record) : Prop :=
  current.valid = true → incoming.valid = true → incoming.revision ≥ current.revision

theorem better_valid {r s : Record} (hr : r.valid = true) (hs : s.valid = true) :
    (better r s).valid = true := by
  unfold better
  split
  · exact hr
  · split
    · exact hs
    · split
      · exact hr
      · exact hs

theorem better_is_one (r s : Record) :
    better r s = r ∨ better r s = s := by
  unfold better
  split
  · exact Or.inl rfl
  · split
    · exact Or.inr rfl
    · split
      · exact Or.inl rfl
      · exact Or.inr rfl

theorem better_revision_ge_left {r s : Record} (_hr : r.valid = true) (_hs : s.valid = true) :
    (better r s).revision ≥ r.revision := by
  unfold better
  split
  · omega
  · split
    · omega
    · split
      · omega
      · omega

theorem better_revision_ge_right {r s : Record} (_hr : r.valid = true) (_hs : s.valid = true) :
    (better r s).revision ≥ s.revision := by
  unfold better
  split
  · omega
  · split
    · omega
    · split
      · omega
      · omega

theorem better_idem (r : Record) (_h : r.valid = true) : better r r = r := by
  unfold better
  split
  · rfl
  · split
    · rfl
    · rfl

theorem better_revision_comm (r s : Record) :
    (better r s).revision = (better s r).revision := by
  unfold better
  repeat' first | split | omega

theorem better_tie_comm (r s : Record) :
    (better r s).tie = (better s r).tie := by
  unfold better
  repeat' first | split | omega

/-- Merge order is independent of arrival order: the winner's revision and
    tie-break key agree for either argument order. -/
theorem merge_comm (r s : Record) :
    (better r s).revision = (better s r).revision ∧
      (better r s).tie = (better s r).tie :=
  ⟨better_revision_comm r s, better_tie_comm r s⟩

theorem better_revision_assoc (a b c : Record) :
    (better (better a b) c).revision = (better a (better b c)).revision := by
  unfold better
  repeat' first | split | omega

theorem better_tie_assoc (a b c : Record) :
    (better (better a b) c).tie = (better a (better b c)).tie := by
  unfold better
  repeat' first | split | omega

/-- Merge is associative on the observable ordering key. -/
theorem merge_assoc (a b c : Record) :
    (better (better a b) c).revision = (better a (better b c)).revision ∧
      (better (better a b) c).tie = (better a (better b c)).tie :=
  ⟨better_revision_assoc a b c, better_tie_assoc a b c⟩

/-- Merge is idempotent. -/
theorem merge_idem (r s : Record) (same : r = s) : better r s = r := by
  subst same
  unfold better
  repeat' first | split | rfl

/-- Equal-revision merges choose the smaller tie deterministically. -/
theorem merge_equal_revision {r s : Record} (same : r.revision = s.revision) :
    (better r s).tie = if r.tie ≤ s.tie then r.tie else s.tie := by
  unfold better
  have h1 : ¬r.revision > s.revision := by omega
  have h2 : ¬s.revision > r.revision := by omega
  simp [h1, h2]
  split <;> rfl

end Record

/-- On a fixed node, merge keeps the `better` of the two records. -/
def mergeRecord (current incoming : Record) : Record :=
  if current.valid then Record.better current incoming else incoming

/-- Merge an incoming record into the node-keyed map. Invalid records leave the
    map unchanged. -/
def mergeMap (m : Node → Option Record) (r : Record) : Node → Option Record :=
  if r.valid then
    fun n => if n = r.node then
      match m n with
      | none => some r
      | some old => some (mergeRecord old r)
    else m n
  else m

theorem mergeMap_invalid (m : Node → Option Record) (r : Record)
    (invalid : r.valid = false) : mergeMap m r = m := by
  unfold mergeMap
  simp [invalid]

theorem mergeMap_insert (m : Node → Option Record) (r : Record)
    (valid : r.valid = true) (absent : m r.node = none) :
    mergeMap m r r.node = some r := by
  unfold mergeMap
  simp [valid, absent]

theorem mergeMap_frame (m : Node → Option Record) (r : Record) (n : Node)
    (other : n ≠ r.node) : mergeMap m r n = m n := by
  unfold mergeMap
  split
  · simp [other]
  · rfl

theorem mergeMap_valid {m : Node → Option Record} {r : Record}
    (valid : r.valid = true) (mvalid : ∀ n x, m n = some x → x.valid = true)
    {n : Node} {x : Record} (h : mergeMap m r n = some x) : x.valid = true := by
  unfold mergeMap at h
  by_cases hv : r.valid = true
  · rw [if_pos hv] at h
    change (if n = r.node then
      (match m n with
       | none => some r
       | some old => some (mergeRecord old r))
      else m n) = some x at h
    by_cases hn : n = r.node
    · rw [if_pos hn] at h
      cases hm : m n with
      | none =>
        rw [hm] at h
        simp only [Option.some.injEq] at h
        subst h
        exact valid
      | some old =>
        rw [hm] at h
        simp only [Option.some.injEq] at h
        subst h
        unfold mergeRecord
        by_cases hov : old.valid = true
        · simp [hov]; exact Record.better_valid hov valid
        · simp [hov]; exact valid
    · rw [if_neg hn] at h
      exact mvalid n x h
  · rw [if_neg hv] at h
    exact mvalid n x h

/-- Self-resign adopts `observed + 1` only from a verified self record that is
    at least the current revision. -/
def resign (observed current : Nat) (verified : Bool) : Option Nat :=
  if verified && observed ≥ current then some (observed + 1) else none

theorem resign_monotone {observed current next : Nat} {verified : Bool}
    (h : resign observed current verified = some next) :
    next > current ∧ next > observed := by
  unfold resign at h
  by_cases hc : verified && observed ≥ current
  · rw [if_pos hc] at h
    simp only [Option.some.injEq] at h
    subst h
    have hge : observed ≥ current := by
      have hc' : verified = true ∧ observed ≥ current := by
        simpa [Bool.and_eq_true] using hc
      exact hc'.2
    omega
  · rw [if_neg hc] at h
    cases h

theorem resign_unverified (observed current : Nat) :
    resign observed current false = none := by
  unfold resign
  rfl

theorem resign_takes_successor {observed current : Nat} (hge : observed ≥ current) :
    resign observed current true = some (observed + 1) := by
  unfold resign
  simp [hge]

end Switchboard.Peering
