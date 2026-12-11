import Acl

set_option warningAsError true
set_option linter.unnecessarySimpa false

namespace Switchboard.Peering

/-- The transport admission cache is exactly the ACL's admitted set. It can be
    refreshed from a snapshot but never grants a capability. -/
structure Admission where
  admitted : List Node
deriving Repr, Inhabited

namespace Admission

def refresh (a : Acl) : Admission := { admitted := a.admittedSet }

theorem mem_refresh (a : Acl) (p : Node) :
    p ∈ (refresh a).admitted ↔ a.admitted p := by
  unfold refresh
  exact Acl.admittedSet_mem_iff a p

/-- Admission alone never authorizes a capability. A seed has no grant, so
    every capability is denied until an explicit local `grant`. -/
theorem admission_not_capability (a : Acl) (p : Node) (c : Cap)
    (seed : p ∈ a.seeds) (absent : p ∉ a.peers) :
    ¬a.allows p c :=
  Acl.admits_not_allows_of_seed a p c seed absent

/-- Dialing requires membership in the admitted set. -/
theorem dial_requires_admission (a : Acl) (p : Node) (h : a.admitted p) :
    p ∈ (refresh a).admitted :=
  (mem_refresh a p).mpr h

theorem dial_not_admitted (a : Acl) (p : Node) (h : ¬a.admitted p) :
    p ∉ (refresh a).admitted :=
  fun hm => h ((mem_refresh a p).mp hm)

end Admission

end Switchboard.Peering
