import Basic

set_option warningAsError true

namespace ActorCore

/-- One worker pass over the ingress queues.  The model keeps the queue
    discipline symbolic: `budget` bounds each drain, spawns are installed
    before staged local messages are delivered, and transfer items for
    uninstalled actors park in a FIFO until a later spawn batch installs the
    destination. -/
structure Exec where
  spawnQ : List Addr
  transferQ : List (Addr × Nat)
  adminQ : List Addr
  installed : List Addr
  deferred : List (Addr × Nat)
  delivered : List (Addr × Nat)
  administeredItems : List Addr
  budget : Nat
  spawned : Nat
  transferred : Nat
  administered : Nat
deriving Repr

def drain (b : Nat) (q : List α) : List α × List α := (q.take b, q.drop b)

@[simp] theorem drain_fst_append_snd {α : Type} (b : Nat) (q : List α) :
    (drain b q).1 ++ (drain b q).2 = q := by
  simp [drain]

theorem drain_fst_length_le {α : Type} (b : Nat) (q : List α) :
    (drain b q).1.length ≤ b := by
  simp [drain]
  omega

def pass (e : Exec) : Exec :=
  let spawn1 := drain e.budget e.spawnQ
  let installed1 := e.installed ++ spawn1.1
  let transfer1 := drain e.budget e.transferQ
  let ready1 := transfer1.1.filter (fun item => item.1 ∈ installed1)
  let parked1 := transfer1.1.filter (fun item => item.1 ∉ installed1)
  let admin1 := drain e.budget e.adminQ
  let spawn2 := drain e.budget spawn1.2
  let installed2 := installed1 ++ spawn2.1
  let ready2 := parked1.filter (fun item => item.1 ∈ installed2)
  let parked2 := parked1.filter (fun item => item.1 ∉ installed2)
  { spawnQ := spawn2.2
    transferQ := transfer1.2
    adminQ := admin1.2
    installed := installed2
    deferred := e.deferred ++ parked2
    delivered := e.delivered ++ ready1 ++ ready2
    administeredItems := e.administeredItems ++ admin1.1
    budget := e.budget
    spawned := spawn1.1.length + spawn2.1.length
    transferred := transfer1.1.length
    administered := admin1.1.length }

theorem mem_filter_not {α : Type} {p : α → Bool} {q : List α} {x : α}
    (h : x ∈ q.filter p) : p x = true := by
  simpa using (List.mem_filter.mp h).2

/-- The pass delivers only to installed actors: every item in the two ready
    partitions targets an address in `installed2`. -/
theorem pass_ready_targets_installed (e : Exec) {item : Addr × Nat}
    (h : item ∈
      (drain e.budget e.transferQ).1.filter (fun i => i.1 ∈ e.installed ++ (drain e.budget e.spawnQ).1) ∨
      item ∈
        (((drain e.budget e.transferQ).1.filter (fun i => i.1 ∉ e.installed ++ (drain e.budget e.spawnQ).1)).filter
          (fun i => i.1 ∈ e.installed ++ (drain e.budget e.spawnQ).1 ++ (drain e.budget (drain e.budget e.spawnQ).2).1))) :
    item.1 ∈ e.installed ++ (drain e.budget e.spawnQ).1 ++ (drain e.budget (drain e.budget e.spawnQ).2).1 := by
  rcases h with h | h
  · have hp := of_decide_eq_true (List.mem_filter.mp h).2
    simp only [List.mem_append] at hp ⊢
    exact Or.inl hp
  · have hp := of_decide_eq_true (List.mem_filter.mp h).2
    simp only [List.mem_append] at hp ⊢
    exact hp

theorem pass_spawn_budget (e : Exec) :
    (pass e).spawned ≤ 2 * e.budget := by
  simp [pass, drain]
  omega

theorem pass_transfer_budget (e : Exec) :
    (pass e).transferred ≤ e.budget := by
  simp [pass, drain]
  omega

theorem pass_admin_budget (e : Exec) :
    (pass e).administered ≤ e.budget := by
  simp [pass, drain]
  omega

theorem take_take_drop (b : Nat) (q : List α) :
    List.take b q ++ (List.take b (List.drop b q) ++ List.drop (b + b) q) = q := by
  have h : List.drop (b + b) q = List.drop b (List.drop b q) := by
    rw [List.drop_drop]
  rw [h]
  rw [List.take_append_drop b (List.drop b q)]
  exact List.take_append_drop b q

theorem pass_spawn_exact (e : Exec) :
    (pass e).installed.drop e.installed.length ++ (pass e).spawnQ =
      (drain e.budget e.spawnQ).1 ++ (drain e.budget e.spawnQ).2 := by
  simp [pass, drain]
  exact take_take_drop e.budget e.spawnQ

theorem pass_admin_exact (e : Exec) :
    (pass e).administeredItems.drop e.administeredItems.length ++ (pass e).adminQ =
      e.adminQ := by
  simp [pass, drain, List.take_append_drop]


/-- A pass neither loses, duplicates, nor invents transfer items: the remaining
    queue, the items delivered in this pass, and the items deferred in this pass
    are a permutation of the input queue.  Installing spawns only decides
    between `delivered` and `deferred`; it never changes membership. -/
theorem pass_transfer_exact (e : Exec) :
    List.Perm e.transferQ
      ((pass e).transferQ ++
        ((pass e).delivered.drop e.delivered.length) ++
        ((pass e).deferred.drop e.deferred.length)) := by
  let b := e.budget
  let taken := (drain b e.transferQ).1
  let rest := (drain b e.transferQ).2
  let spawn1 := (drain b e.spawnQ).1
  let installed1 := e.installed ++ spawn1
  let ready1 := taken.filter (fun i => i.1 ∈ installed1)
  let parked1 := taken.filter (fun i => i.1 ∉ installed1)
  let spawn2 := (drain b (drain b e.spawnQ).2).1
  let installed2 := installed1 ++ spawn2
  let ready2 := parked1.filter (fun i => i.1 ∈ installed2)
  let parked2 := parked1.filter (fun i => i.1 ∉ installed2)
  have hdrain : taken ++ rest = e.transferQ := drain_fst_append_snd b e.transferQ
  have hpart1 : List.Perm (ready1 ++ parked1) taken := by
    have h := List.filter_append_perm (fun i : Addr × Nat => i.1 ∈ installed1) taken
    simpa [ready1, parked1] using h
  have hpart2 : List.Perm (ready2 ++ parked2) parked1 := by
    have h := List.filter_append_perm (fun i : Addr × Nat => i.1 ∈ installed2) parked1
    simpa [ready2, parked2] using h
  have htarget : ((pass e).transferQ ++
        ((pass e).delivered.drop e.delivered.length) ++
        ((pass e).deferred.drop e.deferred.length)) =
      rest ++ ((ready1 ++ ready2) ++ parked2) := by
    simp [pass, drain, b, taken, rest, spawn1, installed1, ready1, parked1, spawn2,
      installed2, ready2, parked2]
  rw [htarget]
  have h1 : List.Perm e.transferQ (taken ++ rest) :=
    hdrain ▸ (List.Perm.refl (taken ++ rest) : List.Perm (taken ++ rest) (taken ++ rest))
  have h2 : List.Perm (taken ++ rest) ((ready1 ++ parked1) ++ rest) :=
    List.Perm.append hpart1.symm (List.Perm.refl rest)
  have h3 : List.Perm ((ready1 ++ parked1) ++ rest)
      ((ready1 ++ (ready2 ++ parked2)) ++ rest) :=
    List.Perm.append_right rest (List.Perm.append_left ready1 hpart2.symm)
  have h4 : List.Perm ((ready1 ++ (ready2 ++ parked2)) ++ rest)
      (rest ++ (ready1 ++ (ready2 ++ parked2))) := List.perm_append_comm
  have h5 : rest ++ (ready1 ++ (ready2 ++ parked2)) =
      rest ++ ((ready1 ++ ready2) ++ parked2) := by
    rw [List.append_assoc ready1 ready2 parked2]
  exact h5 ▸ h1.trans (h2.trans (h3.trans h4))

end ActorCore
