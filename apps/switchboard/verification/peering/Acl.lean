import Basic

set_option warningAsError true
set_option linter.unnecessarySimpa false

namespace Switchboard.Peering

namespace List

theorem nodup_filter {α : Type} (p : α → Bool) {l : List α} (h : l.Nodup) :
    (l.filter p).Nodup := by
  induction l with
  | nil => simp
  | cons x xs ih =>
    simp only [List.filter_cons]
    split
    · exact List.nodup_cons.mpr ⟨fun hx => (List.nodup_cons.mp h).1 (List.mem_filter.mp hx).1,
        ih (List.nodup_cons.mp h).2⟩
    · exact ih (List.nodup_cons.mp h).2

theorem nodup_insert [BEq α] [LawfulBEq α] {a : α} {l : List α} (h : l.Nodup) :
    (List.insert a l).Nodup := by
  rw [List.insert_eq]
  split
  · exact h
  · rename_i absent
    exact List.nodup_cons.mpr ⟨absent, h⟩

end List

theorem labelValid_none : labelValid (none : Option String) := trivial

namespace Acl

/-- Structural well-formedness of the local ACL. The runtime enforces these
    invariants at load and at every mutation; only `grant` may remove `p` from
    `blocked`, and no operation may grant or block the local node. -/
structure WF (a : Acl) : Prop where
  node_not_peer : a.node ∉ a.peers
  node_not_blocked : a.node ∉ a.blocked
  node_not_seed : a.node ∉ a.seeds
  disjoint : ∀ p, p ∈ a.peers → p ∉ a.blocked
  peers_nodup : a.peers.Nodup
  blocked_nodup : a.blocked.Nodup
  seeds_nodup : a.seeds.Nodup
  peers_bound : a.peers.length ≤ MAX_PEERS
  blocked_bound : a.blocked.length ≤ MAX_BLOCKED
  seeds_bound : a.seeds.length ≤ MAX_SEEDS
  labels_valid : ∀ p, labelValid (a.labels p)
  caps_nodup : ∀ p, (a.caps p).Nodup

theorem WF.empty (node : Node) (seeds : List Node) (hseed : seeds.Nodup)
    (hbound : seeds.length ≤ MAX_SEEDS) : (Acl.empty node seeds).WF := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · simp [Acl.empty]
  · simp [Acl.empty]
  · unfold Acl.empty remove
    simp
  · intro p hp; simp [Acl.empty] at hp
  · simp [Acl.empty]
  · simp [Acl.empty]
  · unfold Acl.empty
    exact nodup_remove node seeds hseed
  · simp [Acl.empty]
  · simp [Acl.empty]
  · unfold Acl.empty
    exact Nat.le_trans (length_remove_le node seeds) hbound
  · intro p; unfold Acl.empty; simp [labelValid]
  · intro p; simp [Acl.empty]

theorem grant_not_self (a : Acl) (caps : Option (List Cap)) (label : Option String) :
    a.grant? a.node caps label = none := by
  unfold Acl.grant?
  simp

theorem drop_not_self (a : Acl) : a.drop? a.node = none := by
  unfold Acl.drop?
  simp

theorem grant?_some_iff (a : Acl) (p : Node) (caps : Option (List Cap))
    (label : Option String) (a' : Acl) :
    a.grant? p caps label = some a' ↔
      p ≠ a.node ∧ (p ∈ a.peers ∨ a.peers.length < MAX_PEERS) ∧
        a' = a.grantAcl p caps label := by
  unfold Acl.grant?
  by_cases hnode : p = a.node
  · simp [hnode]
  · by_cases hbound : p ∈ a.peers ∨ a.peers.length < MAX_PEERS
    · simp [hnode, hbound, eq_comm]
    · simp [hnode, hbound]

theorem drop?_some_iff (a : Acl) (p : Node) (a' : Acl) :
    a.drop? p = some a' ↔
      p ≠ a.node ∧ (p ∈ a.blocked ∨ a.blocked.length < MAX_BLOCKED) ∧
        a' = a.dropAcl p := by
  unfold Acl.drop?
  by_cases hnode : p = a.node
  · simp [hnode]
  · by_cases hbound : p ∈ a.blocked ∨ a.blocked.length < MAX_BLOCKED
    · simp [hnode, hbound, eq_comm]
    · simp [hnode, hbound]

theorem grant_blocked_remove (a : Acl) (p : Node) (caps : Option (List Cap))
    (label : Option String) {a' : Acl} (h : a.grant? p caps label = some a') :
    a'.blocked = remove p a.blocked := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p caps label a').mp h
  cases heq
  simp [Acl.grantAcl]

theorem grant_peers (a : Acl) (p : Node) (caps : Option (List Cap))
    (label : Option String) {a' : Acl} (h : a.grant? p caps label = some a') :
    a'.peers = List.insert p a.peers := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p caps label a').mp h
  cases heq
  simp [Acl.grantAcl]

theorem grant_node (a : Acl) (p : Node) (caps : Option (List Cap))
    (label : Option String) {a' : Acl} (h : a.grant? p caps label = some a') :
    a'.node = a.node := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p caps label a').mp h
  cases heq
  rfl

theorem grant_seeds (a : Acl) (p : Node) (caps : Option (List Cap))
    (label : Option String) {a' : Acl} (h : a.grant? p caps label = some a') :
    a'.seeds = a.seeds := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p caps label a').mp h
  cases heq
  rfl

theorem grant_caps_self_some (a : Acl) (p : Node) (cs : List Cap)
    (label : Option String) {a' : Acl} (h : a.grant? p (some cs) label = some a') :
    a'.caps p = cs := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p (some cs) label a').mp h
  cases heq
  simp [Acl.grantAcl]

theorem grant_caps_self_none (a : Acl) (p : Node) (label : Option String)
    {a' : Acl} (h : a.grant? p none label = some a') : a'.caps p = a.caps p := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p none label a').mp h
  cases heq
  simp [Acl.grantAcl]

theorem grant_caps_other (a : Acl) (p q : Node) (caps : Option (List Cap))
    (label : Option String) {a' : Acl} (h : a.grant? p caps label = some a')
    (hne : q ≠ p) : a'.caps q = a.caps q := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p caps label a').mp h
  cases heq
  clear h
  simp [Acl.grantAcl, hne]

theorem grant_labels_other (a : Acl) (p q : Node) (caps : Option (List Cap))
    (label : Option String) {a' : Acl} (h : a.grant? p caps label = some a')
    (hne : q ≠ p) : a'.labels q = a.labels q := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p caps label a').mp h
  cases heq
  clear h
  simp [Acl.grantAcl, hne]

theorem grant_labels_self_some (a : Acl) (p : Node) (caps : Option (List Cap))
    (l : String) {a' : Acl} (h : a.grant? p caps (some l) = some a') :
    a'.labels p = some l := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p caps (some l) a').mp h
  cases heq
  simp [Acl.grantAcl]

theorem grant_labels_self_none (a : Acl) (p : Node) (caps : Option (List Cap))
    {a' : Acl} (h : a.grant? p caps none = some a') : a'.labels p = a.labels p := by
  obtain ⟨_, _, heq⟩ := (grant?_some_iff a p caps none a').mp h
  cases heq
  simp [Acl.grantAcl]

theorem grant_allows_self (a : Acl) (p : Node) (caps : Option (List Cap))
    (label : Option String) {a' : Acl} (h : a.grant? p caps label = some a') :
    ∀ c, a'.allows p c ↔ c ∈ (match caps with | some cs => cs | none => a.caps p) := by
  intro c
  have hb := grant_blocked_remove a p caps label h
  have hp := grant_peers a p caps label h
  have notblocked : p ∉ a'.blocked := by
    rw [hb]; exact fun hm => (mem_remove p p a.blocked).mp hm |>.2 rfl
  have peer : p ∈ a'.peers := by
    rw [hp]; exact List.mem_insert_iff.mpr (Or.inl rfl)
  cases caps with
  | none =>
    have hc := grant_caps_self_none a p label h
    simp only
    constructor
    · intro allowed; rw [← hc]; exact allowed.2.2
    · intro capmem; exact ⟨notblocked, peer, by rw [hc]; exact capmem⟩
  | some cs =>
    have hc := grant_caps_self_some a p cs label h
    simp only
    constructor
    · intro allowed; rw [← hc]; exact allowed.2.2
    · intro capmem; exact ⟨notblocked, peer, by rw [hc]; exact capmem⟩

theorem grant_allows_self_some (a : Acl) (p : Node) (cs : List Cap)
    (label : Option String) {a' : Acl} (h : a.grant? p (some cs) label = some a') :
    ∀ c, a'.allows p c ↔ c ∈ cs := by
  intro c
  simpa using grant_allows_self a p (some cs) label h c

theorem grant_allows_other (a : Acl) (p q : Node) (caps : Option (List Cap))
    (label : Option String) {a' : Acl} (h : a.grant? p caps label = some a')
    (hne : q ≠ p) : ∀ c, a'.allows q c ↔ a.allows q c := by
  intro c
  have hb := grant_blocked_remove a p caps label h
  have hp := grant_peers a p caps label h
  have hc := grant_caps_other a p q caps label h hne
  rw [allows_iff, allows_iff, hb, hp, hc]
  constructor
  · rintro ⟨hblocked, hpeer, hcap⟩
    refine ⟨?_, ?_, hcap⟩
    · intro old
      exact hblocked (List.mem_filter.mpr ⟨old, by simp [hne]⟩)
    · rcases List.mem_insert_iff.mp hpeer with rfl | old
      · exact absurd rfl hne
      · exact old
  · rintro ⟨hblocked, hpeer, hcap⟩
    refine ⟨?_, List.mem_insert_iff.mpr (Or.inr hpeer), hcap⟩
    rw [mem_remove p q a.blocked]
    exact fun hm => hblocked hm.1

theorem revoke_preserves_allows_other (a : Acl) (p q : Node)
    (caps : Option (List Cap)) (hne : q ≠ p) :
    ∀ c, (a.revoke p caps).allows q c ↔ a.allows q c := by
  intro c
  unfold Acl.revoke allows
  simp [hne]

theorem revoke_removed_cap (a : Acl) (p : Node) (cs : List Cap) (c : Cap)
    (mem : c ∈ cs) : ¬(a.revoke p (some cs)).allows p c := by
  intro allowed
  unfold Acl.revoke Acl.allows at allowed
  simp only at allowed
  obtain ⟨_, _, hcap⟩ := allowed
  have hf := List.mem_filter.mp hcap
  have hnot : ¬c ∈ cs := by simpa using hf.2
  exact hnot mem

theorem revoke_no_caps (a : Acl) (p : Node) (c : Cap) :
    ¬(a.revoke p none).allows p c := by
  intro allowed
  unfold Acl.revoke allows at allowed
  simp at allowed

theorem revoke_wf (a : Acl) (p : Node) (caps : Option (List Cap)) (h : a.WF) :
    (a.revoke p caps).WF := by
  refine ⟨h.node_not_peer, h.node_not_blocked, h.node_not_seed, h.disjoint,
    h.peers_nodup, h.blocked_nodup, h.seeds_nodup, h.peers_bound, h.blocked_bound,
    h.seeds_bound, ?_, ?_⟩
  · intro q
    by_cases same : q = p
    · subst same
      simpa [Acl.revoke] using h.labels_valid q
    · simpa [Acl.revoke, same] using h.labels_valid q
  · intro q
    by_cases same : q = p
    · subst same
      cases caps with
      | none => simpa [Acl.revoke] using (List.nodup_nil : ([] : List Cap).Nodup)
      | some cs =>
        simpa [Acl.revoke] using
          (List.nodup_filter (fun c => !decide (c ∈ cs)) (h.caps_nodup q))
    · simpa [Acl.revoke, same] using h.caps_nodup q

theorem drop_peers (a : Acl) (p : Node) {a' : Acl} (h : a.drop? p = some a') :
    a'.peers = remove p a.peers := by
  obtain ⟨_, _, heq⟩ := (drop?_some_iff a p a').mp h
  cases heq
  rfl

theorem drop_blocked (a : Acl) (p : Node) {a' : Acl} (h : a.drop? p = some a') :
    a'.blocked = List.insert p a.blocked := by
  obtain ⟨_, _, heq⟩ := (drop?_some_iff a p a').mp h
  cases heq
  rfl

theorem drop_node (a : Acl) (p : Node) {a' : Acl} (h : a.drop? p = some a') :
    a'.node = a.node := by
  obtain ⟨_, _, heq⟩ := (drop?_some_iff a p a').mp h
  cases heq
  rfl

theorem drop_seeds (a : Acl) (p : Node) {a' : Acl} (h : a.drop? p = some a') :
    a'.seeds = a.seeds := by
  obtain ⟨_, _, heq⟩ := (drop?_some_iff a p a').mp h
  cases heq
  rfl

theorem drop_caps_self (a : Acl) (p : Node) {a' : Acl} (h : a.drop? p = some a') :
    a'.caps p = [] := by
  obtain ⟨_, _, heq⟩ := (drop?_some_iff a p a').mp h
  cases heq
  simp [Acl.dropAcl]

theorem drop_labels_self (a : Acl) (p : Node) {a' : Acl} (h : a.drop? p = some a') :
    a'.labels p = none := by
  obtain ⟨_, _, heq⟩ := (drop?_some_iff a p a').mp h
  cases heq
  simp [Acl.dropAcl]

theorem revoke_admitted (a : Acl) (p : Node) (caps : Option (List Cap)) (q : Node) :
    (a.revoke p caps).admitted q ↔ a.admitted q := by
  rfl

theorem drop_admitted_other (a : Acl) (p q : Node) (hne : q ≠ p) :
    (a.dropAcl p).admitted q ↔ a.admitted q := by
  unfold Acl.dropAcl Acl.admitted
  simp [mem_remove, hne]

theorem drop_allows_other (a : Acl) (p q : Node) (hne : q ≠ p) (c : Cap) :
    (a.dropAcl p).allows q c ↔ a.allows q c := by
  unfold Acl.dropAcl Acl.allows
  simp [mem_remove, hne]

theorem drop_labels_other (a : Acl) (p q : Node) {a' : Acl}
    (h : a.drop? p = some a') (hne : q ≠ p) : a'.labels q = a.labels q := by
  obtain ⟨_, _, heq⟩ := (drop?_some_iff a p a').mp h
  cases heq
  simp [Acl.dropAcl, hne]

theorem drop_caps_other (a : Acl) (p q : Node) {a' : Acl}
    (h : a.drop? p = some a') (hne : q ≠ p) : a'.caps q = a.caps q := by
  obtain ⟨_, _, heq⟩ := (drop?_some_iff a p a').mp h
  cases heq
  simp [Acl.dropAcl, hne]

theorem drop_blocked_mem (a : Acl) (p : Node) {a' : Acl} (h : a.drop? p = some a') :
    p ∈ a'.blocked := by
  rw [drop_blocked a p h]
  exact List.mem_insert_iff.mpr (Or.inl rfl)

theorem drop_not_allows (a : Acl) (p : Node) (c : Cap) {a' : Acl}
    (h : a.drop? p = some a') : ¬a'.allows p c := by
  intro allowed
  exact allowed.1 (drop_blocked_mem a p h)

theorem drop_wf (a : Acl) (p : Node) (hne : p ≠ a.node) {a' : Acl}
    (h : a.drop? p = some a') (hwf : a.WF) : a'.WF := by
  have hp := drop_peers a p h
  have hb := drop_blocked a p h
  have hn := drop_node a p h
  have hse := drop_seeds a p h
  have hbound := ((drop?_some_iff a p a').mp h).2.1
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [hp, hn]; exact fun hm => hwf.node_not_peer ((mem_remove p a.node a.peers).mp hm).1
  · rw [hb, hn]
    intro hm
    rcases List.mem_insert_iff.mp hm with same | old
    · exact hne same.symm
    · exact hwf.node_not_blocked old
  · rw [hn, hse]; exact hwf.node_not_seed
  · intro q hq hqb
    rw [hp] at hq
    rw [hb] at hqb
    have hq' := (mem_remove p q a.peers).mp hq
    rcases List.mem_insert_iff.mp hqb with same | old
    · exact hq'.2 same
    · exact hwf.disjoint q hq'.1 old
  · rw [hp]; exact nodup_remove p a.peers hwf.peers_nodup
  · rw [hb]; exact List.nodup_insert hwf.blocked_nodup
  · rw [hse]; exact hwf.seeds_nodup
  · rw [hp]
    exact Nat.le_trans (length_remove_le p a.peers) hwf.peers_bound
  · rw [hb, List.insert_eq]
    split
    · exact hwf.blocked_bound
    · rename_i absent
      have lt : a.blocked.length < MAX_BLOCKED := hbound.resolve_left absent
      simp only [List.length_cons]
      omega
  · rw [hse]; exact hwf.seeds_bound
  · intro q
    by_cases same : q = p
    · rw [same]; rw [drop_labels_self a p h]; exact labelValid_none
    · rw [drop_labels_other a p q h same]; exact hwf.labels_valid q
  · intro q
    by_cases same : q = p
    · rw [same]; rw [drop_caps_self a p h]; exact List.nodup_nil
    · rw [drop_caps_other a p q h same]; exact hwf.caps_nodup q

theorem grant_wf (a : Acl) (p : Node) (caps : Option (List Cap))
    (label : Option String) (hne : p ≠ a.node) {a' : Acl}
    (h : a.grant? p caps label = some a')
    (hwf : a.WF) (hcaps : ∀ cs, caps = some cs → cs.Nodup)
    (hlabel : labelValid label) : a'.WF := by
  have hp := grant_peers a p caps label h
  have hb := grant_blocked_remove a p caps label h
  have hn := grant_node a p caps label h
  have hse := grant_seeds a p caps label h
  have hbound := ((grant?_some_iff a p caps label a').mp h).2.1
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [hp, hn]; intro hm
    rcases List.mem_insert_iff.mp hm with same | old
    · exact hne same.symm
    · exact hwf.node_not_peer old
  · rw [hb, hn]; exact fun hm => hwf.node_not_blocked ((mem_remove p a.node a.blocked).mp hm).1
  · rw [hn, hse]; exact hwf.node_not_seed
  · intro q hq hqb
    rw [hp] at hq
    rw [hb] at hqb
    rcases List.mem_insert_iff.mp hq with same | old
    · exact ((mem_remove p q a.blocked).mp hqb).2 same
    · have qb := ((mem_remove p q a.blocked).mp hqb).1
      exact hwf.disjoint q old qb
  · rw [hp]; exact List.nodup_insert hwf.peers_nodup
  · rw [hb]; exact nodup_remove p a.blocked hwf.blocked_nodup
  · rw [hse]; exact hwf.seeds_nodup
  · rw [hp, List.insert_eq]
    by_cases present : p ∈ a.peers
    · rw [if_pos present]; exact hwf.peers_bound
    · rw [if_neg present]
      have lt := hbound.resolve_left present
      simp only [List.length_cons]
      omega
  · rw [hb]
    exact Nat.le_trans (length_remove_le p a.blocked) hwf.blocked_bound
  · rw [hse]; exact hwf.seeds_bound
  · intro q
    by_cases same : q = p
    · rw [same]
      cases label with
      | none => rw [grant_labels_self_none a p caps h]; exact hwf.labels_valid p
      | some l => rw [grant_labels_self_some a p caps l h]; exact hlabel
    · rw [grant_labels_other a p q caps label h same]
      exact hwf.labels_valid q
  · intro q
    by_cases same : q = p
    · rw [same]
      cases caps with
      | none => rw [grant_caps_self_none a p label h]; exact hwf.caps_nodup p
      | some cs => rw [grant_caps_self_some a p cs label h]; exact hcaps cs rfl
    · rw [grant_caps_other a p q caps label h same]
      exact hwf.caps_nodup q

end Acl

end Switchboard.Peering
