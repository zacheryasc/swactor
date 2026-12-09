import Lemmas

set_option warningAsError true
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

theorem remove_endpoint_wf {s : State} {a : Addr} (wf : WellFormed s) :
    WellFormed (s.removeEndpoint a) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x e he
    by_cases hx : x = a
    · subst x
      simp [State.removeEndpoint] at he
    · simp only [State.removeEndpoint, if_neg_compat hx] at he
      exact wf.addr_lt_next he
  · intro id t ht
    rw [removeEndpoint_tracked] at ht
    exact wf.occ_lt_next ht
  · intro x e id he hmem
    by_cases hx : x = a
    · subst x
      simp [State.removeEndpoint] at he
    · simp only [State.removeEndpoint, if_neg_compat hx] at he
      exact wf.pending_tracked he hmem
  · intro x e id he hin
    by_cases hx : x = a
    · subst x
      simp [State.removeEndpoint] at he
    · simp only [State.removeEndpoint, if_neg_compat hx] at he
      exact wf.inFlight_tracked he hin
  · intro x e he
    by_cases hx : x = a
    · subst x
      simp [State.removeEndpoint] at he
    · simp only [State.removeEndpoint, if_neg_compat hx] at he
      exact wf.pending_nodup he
  · intro x e id he hin hmem
    by_cases hx : x = a
    · subst x
      simp [State.removeEndpoint] at he
    · simp only [State.removeEndpoint, if_neg_compat hx] at he
      exact wf.inFlight_not_pending he hin hmem

theorem update_endpoint_filter_pending_wf {s : State} {a : Addr} {e e' : Endpoint}
    {id : OccId} (wf : WellFormed s) (he : s.endpoints a = some e)
    (hA : a < s.nextAddr)
    (hp : e'.pending = e.pending.filter (fun x => x != id))
    (hi : e'.inFlight = e.inFlight) :
    WellFormed (s.updateEndpoint a e') := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      exact hA
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.addr_lt_next hex
  · intro id' t' ht'
    exact wf.occ_lt_next ht'
  · intro x ex id' hex hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hp] at hmem
      simp only [List.mem_filter] at hmem
      exact wf.pending_tracked he hmem.1
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_tracked hex hmem
  · intro x ex id' hex hin
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hi] at hin
      exact wf.inFlight_tracked he hin
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_tracked hex hin
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hp]
      exact (wf.pending_nodup he).filter (fun x => x != id)
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_nodup hex
  · intro x ex id' hex hin hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hp] at hmem
      simp only [List.mem_filter] at hmem
      rw [hi] at hin
      exact wf.inFlight_not_pending he hin hmem.1
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_not_pending hex hin hmem

end ActorCore

namespace ActorCore

theorem update_endpoint_add_pending_wf {s : State} {a : Addr} {e e' : Endpoint}
    {id : OccId} {t : Tracked} (wf : WellFormed s) (he : s.endpoints a = some e)
    (hA : a < s.nextAddr)
    (hp : e'.pending = e.pending ++ [id]) (hi : e'.inFlight = e.inFlight)
    (ht : s.tracked id = some t) (htarget : t.target = a)
    (hstatus : t.status = .delivered)
    (hnotp : id ∉ e.pending) (hnotf : e.inFlight ≠ some id) :
    WellFormed (s.updateEndpoint a e') := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      exact hA
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.addr_lt_next hex
  · intro id' t' ht'
    exact wf.occ_lt_next ht'
  · intro x ex id' hex hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hp] at hmem
      simp only [List.mem_append, List.mem_singleton] at hmem
      rcases hmem with hmem | rfl
      · exact wf.pending_tracked he hmem
      · exact ⟨t, ht, htarget, hstatus⟩
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_tracked hex hmem
  · intro x ex id' hex hin
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hi] at hin
      exact wf.inFlight_tracked he hin
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_tracked hex hin
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hp]
      refine List.nodup_append.mpr ⟨wf.pending_nodup he, by simp, ?_⟩
      intro y hy z hz
      simp at hz
      subst z
      intro hEq
      exact hnotp (hEq ▸ hy)
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_nodup hex
  · intro x ex id' hex hin hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hi] at hin
      rw [hp] at hmem
      simp only [List.mem_append, List.mem_singleton] at hmem
      rcases hmem with hmem | rfl
      · exact wf.inFlight_not_pending he hin hmem
      · exact hnotf hin
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_not_pending hex hin hmem

end ActorCore

namespace ActorCore

theorem update_endpoint_begin_wf {s : State} {a : Addr} {e e' : Endpoint}
    {id : OccId} {t : Tracked} (wf : WellFormed s) (he : s.endpoints a = some e)
    (hA : a < s.nextAddr)
    (hp : e'.pending = e.pending.filter (fun x => x != id))
    (hi : e'.inFlight = some id)
    (ht : s.tracked id = some t) (hstatus : t.status = .delivered)
    (htarget : t.target = a) (htype : t.typeOk = true)
    (hmem : id ∈ e.pending) (hpreflight : e.inFlight = none) :
    WellFormed ((s.setStatus id .selecting).updateEndpoint a e') := by
  have hnt : t.status.terminal = false := by
    simp [hstatus, OccStatus.terminal]
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, setStatus_nextAddr]
      exact hA
    · simp only [State.updateEndpoint, if_neg_compat hx, setStatus_endpoints] at hex
      have := wf.addr_lt_next hex
      simp only [State.updateEndpoint, setStatus_nextAddr]
      exact this
  · intro id' t' ht'
    rcases setStatus_tracked_exists ht' with ⟨t0, ht0⟩
    simp only [State.updateEndpoint, setStatus_nextOcc]
    exact wf.occ_lt_next ht0
  · intro x ex id' hex hmem'
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hp] at hmem'
      simp only [List.mem_filter] at hmem'
      rcases hmem' with ⟨hmem', hne⟩
      have hne' : id' ≠ id := by simpa using hne
      rcases wf.pending_tracked he hmem' with ⟨t', ht', htarget', hstatus'⟩
      refine ⟨t', ?_, htarget', hstatus'⟩
      simp only [State.updateEndpoint]
      rw [setStatus_other (s := s) (x := id) (id := id') (st := .selecting) (Ne.symm hne')]
      exact ht'
    · simp only [State.updateEndpoint, if_neg_compat hx, setStatus_endpoints] at hex
      rcases wf.pending_tracked hex hmem' with ⟨t', ht', htarget', hstatus'⟩
      have hne : id' ≠ id := by
        intro hEq
        subst id'
        exact not_mem_pending_of_target wf ht htarget hex hx hmem'
      refine ⟨t', ?_, htarget', hstatus'⟩
      simp only [State.updateEndpoint]
      rw [setStatus_other (s := s) (x := id) (id := id') (st := .selecting) (Ne.symm hne)]
      exact ht'
  · intro x ex id' hex hin
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hi] at hin
      injection hin with hid'
      subst id'
      refine ⟨{ t with status := .selecting }, ?_, htarget, rfl, htype⟩
      simp only [State.updateEndpoint]
      rw [State.setStatus_tracked_self_nonterminal s id .selecting t ht hnt]
    · simp only [State.updateEndpoint, if_neg_compat hx, setStatus_endpoints] at hex
      have hne : id' ≠ id := by
        intro hEq
        subst id'
        exact not_inFlight_of_target wf ht htarget hex hx hin
      rcases wf.inFlight_tracked hex hin with ⟨t', ht', htarget', hstatus', htype'⟩
      refine ⟨t', ?_, htarget', hstatus', htype'⟩
      simp only [State.updateEndpoint]
      rw [setStatus_other (s := s) (x := id) (id := id') (st := .selecting) (Ne.symm hne)]
      exact ht'
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hp]
      exact (wf.pending_nodup he).filter (fun x => x != id)
    · simp only [State.updateEndpoint, if_neg_compat hx, setStatus_endpoints] at hex
      exact wf.pending_nodup hex
  · intro x ex id' hex hin hmem'
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with hex'
      subst hex'
      rw [hi] at hin
      injection hin with hid'
      subst id'
      rw [hp] at hmem'
      simp only [List.mem_filter] at hmem'
      simpa using hmem'.2
    · simp only [State.updateEndpoint, if_neg_compat hx, setStatus_endpoints] at hex
      exact wf.inFlight_not_pending hex hin hmem'

end ActorCore

namespace ActorCore

theorem update_endpoint_wf {s : State} {a : Addr} {e e' : Endpoint}
    (wf : WellFormed s) (he : s.endpoints a = some e) (hA : a < s.nextAddr)
    (hp : e'.pending = e.pending) (hi : e'.inFlight = e.inFlight) :
    WellFormed (s.updateEndpoint a e') := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      exact hA
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.addr_lt_next hex
  · intro id t ht
    exact wf.occ_lt_next ht
  · intro x ex id hex hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hp] at hmem
      exact wf.pending_tracked he hmem
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_tracked hex hmem
  · intro x ex id hex hin
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hi] at hin
      exact wf.inFlight_tracked he hin
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_tracked hex hin
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hp]
      exact wf.pending_nodup he
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_nodup hex
  · intro x ex id hex hin hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hp] at hmem
      rw [hi] at hin
      exact wf.inFlight_not_pending he hin hmem
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_not_pending hex hin hmem

theorem update_endpoint_wf_clear_flight {s : State} {a : Addr} {e e' : Endpoint}
    (wf : WellFormed s) (he : s.endpoints a = some e) (hA : a < s.nextAddr)
    (hp : e'.pending = e.pending) (hi : e'.inFlight = none) :
    WellFormed (s.updateEndpoint a e') := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      exact hA
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.addr_lt_next hex
  · intro id t ht
    exact wf.occ_lt_next ht
  · intro x ex id hex hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hp] at hmem
      exact wf.pending_tracked he hmem
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_tracked hex hmem
  · intro x ex id hex hin
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hi] at hin
      cases hin
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_tracked hex hin
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hp]
      exact wf.pending_nodup he
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_nodup hex
  · intro x ex id hex hin hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hi] at hin
      cases hin
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_not_pending hex hin hmem

theorem update_endpoint_wf_clear_pending {s : State} {a : Addr} {e e' : Endpoint}
    (wf : WellFormed s) (he : s.endpoints a = some e) (hA : a < s.nextAddr)
    (hp : e'.pending = []) (hi : e'.inFlight = none) :
    WellFormed (s.updateEndpoint a e') := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      exact hA
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.addr_lt_next hex
  · intro id t ht
    exact wf.occ_lt_next ht
  · intro x ex id hex hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hp] at hmem
      cases hmem
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_tracked hex hmem
  · intro x ex id hex hin
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hi] at hin
      cases hin
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_tracked hex hin
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hp]
      simp
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.pending_nodup hex
  · intro x ex id hex hin hmem
    by_cases hx : x = a
    · subst x
      simp only [State.updateEndpoint, if_pos_compat] at hex
      injection hex with h
      subst ex
      rw [hi] at hin
      cases hin
    · simp only [State.updateEndpoint, if_neg_compat hx] at hex
      exact wf.inFlight_not_pending hex hin hmem


theorem update_endpoint_remove_pending_setStatus_wf {s : State} {a : Addr}
    {e e' : Endpoint} {id : OccId} {t : Tracked} {st : OccStatus}
    (wf : WellFormed s) (he : s.endpoints a = some e) (hA : a < s.nextAddr)
    (hp : e'.pending = e.pending.filter (fun x => x != id))
    (hi : e'.inFlight = e.inFlight)
    (ht : s.tracked id = some t) (htarget : t.target = a)
    (hstatus : t.status = .delivered) :
    WellFormed ((s.updateEndpoint a e').setStatus id st) := by
  have hu := update_endpoint_filter_pending_wf wf he hA hp hi
  refine setStatus_wf hu ?_ ?_
  · intro b eb heb hmem
    by_cases hb : b = a
    · subst b
      simp only [State.updateEndpoint, if_pos_compat] at heb
      injection heb with heb'
      subst eb
      rw [hp] at hmem
      simp only [List.mem_filter] at hmem
      simpa using hmem.2
    · simp only [State.updateEndpoint, if_neg_compat hb] at heb
      exact not_mem_pending_of_target wf ht htarget heb hb hmem
  · intro b eb heb hin
    by_cases hb : b = a
    · subst b
      simp only [State.updateEndpoint, if_pos_compat] at heb
      injection heb with heb'
      subst eb
      rw [hi] at hin
      exact not_inFlight_of_delivered wf he ht hstatus hin
    · simp only [State.updateEndpoint, if_neg_compat hb] at heb
      exact not_inFlight_of_target wf ht htarget heb hb hin

theorem update_endpoint_clear_flight_setStatus_wf {s : State} {a : Addr}
    {e e' : Endpoint} {id : OccId} {t : Tracked} {st : OccStatus}
    (wf : WellFormed s) (he : s.endpoints a = some e) (hA : a < s.nextAddr)
    (hp : e'.pending = e.pending)
    (hi : e'.inFlight = none)
    (ht : s.tracked id = some t) (hnotpending : id ∉ e.pending)
    (htarget : t.target = a) :
    WellFormed ((s.updateEndpoint a e').setStatus id st) := by
  have hu := update_endpoint_wf_clear_flight wf he hA hp hi
  refine setStatus_wf hu ?_ ?_
  · intro b eb heb hmem
    by_cases hb : b = a
    · subst b
      simp only [State.updateEndpoint, if_pos_compat] at heb
      injection heb with heb'
      subst eb
      rw [hp] at hmem
      exact hnotpending hmem
    · simp only [State.updateEndpoint, if_neg_compat hb] at heb
      exact not_mem_pending_of_target wf ht htarget heb hb hmem
  · intro b eb heb hin
    by_cases hb : b = a
    · subst b
      simp only [State.updateEndpoint, if_pos_compat] at heb
      injection heb with heb'
      subst eb
      rw [hi] at hin
      cases hin
    · simp only [State.updateEndpoint, if_neg_compat hb] at heb
      exact not_inFlight_of_target wf ht htarget heb hb hin

end ActorCore

namespace ActorCore

theorem not_mem_of_other_pending {s : State} {a x : Addr} {e ex : Endpoint}
    {id : OccId} (wf : WellFormed s) (he : s.endpoints a = some e)
    (hex : s.endpoints x = some ex) (hne : x ≠ a) (hmem : id ∈ Endpoint.pending e) :
    id ∉ Endpoint.pending ex := by
  intro hmem'
  rcases wf.pending_tracked he hmem with ⟨t1, ht1, ht1a, _⟩
  rcases wf.pending_tracked hex hmem' with ⟨t2, ht2, ht2x, _⟩
  rw [ht1] at ht2
  injection ht2 with hEq
  subst t2
  exact hne (ht2x.symm.trans ht1a)

theorem not_mem_of_other_inFlight {s : State} {a x : Addr} {e ex : Endpoint}
    {id : OccId} (wf : WellFormed s) (he : s.endpoints a = some e)
    (hex : s.endpoints x = some ex) (hne : x ≠ a) (hmem : id ∈ Endpoint.pending e)
    (hin : Endpoint.inFlight ex = some id) : False := by
  rcases wf.pending_tracked he hmem with ⟨t1, ht1, ht1a, _⟩
  rcases wf.inFlight_tracked hex hin with ⟨t2, ht2, ht2x, _, _⟩
  rw [ht1] at ht2
  injection ht2 with hEq
  subst t2
  exact hne (ht2x.symm.trans ht1a)

theorem drop_and_clear_pending_wf {s : State} {a : Addr} {e : Endpoint}
    (wf : WellFormed s) (he : s.endpoints a = some e) :
    WellFormed (s.dropAndClearPending a) := by
  have hA : a < s.nextAddr := wf.addr_lt_next he
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      rw [State.dropAndClearPending, clearPending_endpoints_self (s.dropIds (s.pendingOf a)) a] at hex
      simpa [State.dropAndClearPending] using hA
    · rw [State.dropAndClearPending, clearPending_endpoints_other (s.dropIds (s.pendingOf a)) a x hx] at hex
      rw [dropIds_endpoints] at hex
      have := wf.addr_lt_next hex
      simpa [State.dropAndClearPending] using this
  · intro id t ht
    have ht' : (s.dropIds (s.pendingOf a)).tracked id = some t := by
      simpa [State.dropAndClearPending] using ht
    rcases dropIds_tracked_exists ht' with ⟨t0, ht0⟩
    rw [dropAndClearPending_nextOcc]
    exact wf.occ_lt_next ht0
  · intro x ex id hex hmem
    by_cases hx : x = a
    · subst x
      rw [State.dropAndClearPending, clearPending_endpoints_self (s.dropIds (s.pendingOf a)) a] at hex
      rw [dropIds_endpoints, he] at hex
      injection hex with hex'
      subst ex
      cases e <;> simp at hmem
    · rw [State.dropAndClearPending, clearPending_endpoints_other (s.dropIds (s.pendingOf a)) a x hx] at hex
      rw [dropIds_endpoints] at hex
      have hnotmem : id ∉ Endpoint.pending e := by
        intro hmem'
        exact (not_mem_of_other_pending wf hex he (Ne.symm hx) hmem) hmem'
      have htrack : (s.dropIds (s.pendingOf a)).tracked id = s.tracked id :=
        dropIds_tracked_of_not_mem (by simpa [State.pendingOf, he] using hnotmem)
      rw [State.dropAndClearPending, clearPending_tracked, htrack]
      exact wf.pending_tracked hex hmem
  · intro x ex id hex hin
    by_cases hx : x = a
    · subst x
      rw [State.dropAndClearPending, clearPending_endpoints_self (s.dropIds (s.pendingOf a)) a] at hex
      rw [dropIds_endpoints, he] at hex
      injection hex with hex'
      subst ex
      rw [Endpoint.withPending_inFlight] at hin
      have hnotmem : id ∉ Endpoint.pending e := wf.inFlight_not_pending he hin
      have htrack : (s.dropIds (s.pendingOf a)).tracked id = s.tracked id :=
        dropIds_tracked_of_not_mem (by simpa [State.pendingOf, he] using hnotmem)
      rw [State.dropAndClearPending, clearPending_tracked, htrack]
      exact wf.inFlight_tracked he hin
    · rw [State.dropAndClearPending, clearPending_endpoints_other (s.dropIds (s.pendingOf a)) a x hx] at hex
      rw [dropIds_endpoints] at hex
      have hnotmem : id ∉ Endpoint.pending e := by
        intro hmem
        exact not_mem_of_other_inFlight wf he hex hx hmem hin
      have htrack : (s.dropIds (s.pendingOf a)).tracked id = s.tracked id :=
        dropIds_tracked_of_not_mem (by simpa [State.pendingOf, he] using hnotmem)
      rw [State.dropAndClearPending, clearPending_tracked, htrack]
      exact wf.inFlight_tracked hex hin
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      rw [State.dropAndClearPending, clearPending_endpoints_self (s.dropIds (s.pendingOf a)) a] at hex
      rw [dropIds_endpoints, he] at hex
      injection hex with hex'
      subst ex
      cases e <;> simp
    · rw [State.dropAndClearPending, clearPending_endpoints_other (s.dropIds (s.pendingOf a)) a x hx] at hex
      rw [dropIds_endpoints] at hex
      exact wf.pending_nodup hex
  · intro x ex id hex hin hmem
    by_cases hx : x = a
    · subst x
      rw [State.dropAndClearPending, clearPending_endpoints_self (s.dropIds (s.pendingOf a)) a] at hex
      rw [dropIds_endpoints, he] at hex
      injection hex with hex'
      subst ex
      simp [Endpoint.withPending_pending] at hmem
    · rw [State.dropAndClearPending, clearPending_endpoints_other (s.dropIds (s.pendingOf a)) a x hx] at hex
      rw [dropIds_endpoints] at hex
      exact wf.inFlight_not_pending hex hin hmem

end ActorCore

namespace ActorCore

theorem remove_endpoint_drop_wf {s : State} {a : Addr} {e : Endpoint}
    (wf : WellFormed s) (he : s.endpoints a = some e) :
    WellFormed ((s.dropIds (e.pending)).removeEndpoint a) := by
  have hA : a < s.nextAddr := wf.addr_lt_next he
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      rw [State.removeEndpoint] at hex
      simp at hex
    · rw [State.removeEndpoint] at hex
      simp only [if_neg_compat hx] at hex
      rw [dropIds_endpoints] at hex
      have := wf.addr_lt_next hex
      simpa [State.removeEndpoint, dropIds_nextAddr, hx] using this
  · intro id t ht
    rw [removeEndpoint_tracked] at ht
    rcases dropIds_tracked_exists ht with ⟨t0, ht0⟩
    simpa [State.removeEndpoint, dropIds_nextOcc] using wf.occ_lt_next ht0
  · intro x ex id hex hmem
    by_cases hx : x = a
    · subst x
      rw [State.removeEndpoint] at hex
      simp at hex
    · rw [State.removeEndpoint] at hex
      simp only [if_neg_compat hx] at hex
      rw [dropIds_endpoints] at hex
      have hnotmem : id ∉ Endpoint.pending e := by
        intro hmem'
        exact (not_mem_of_other_pending wf hex he (Ne.symm hx) hmem) hmem'
      rw [removeEndpoint_tracked, dropIds_tracked_of_not_mem (by simpa [State.pendingOf, he] using hnotmem)]
      exact wf.pending_tracked hex hmem
  · intro x ex id hex hin
    by_cases hx : x = a
    · subst x
      rw [State.removeEndpoint] at hex
      simp at hex
    · rw [State.removeEndpoint] at hex
      simp only [if_neg_compat hx] at hex
      rw [dropIds_endpoints] at hex
      have hnotmem : id ∉ Endpoint.pending e := by
        intro hmem
        exact not_mem_of_other_inFlight wf he hex hx hmem hin
      rw [removeEndpoint_tracked, dropIds_tracked_of_not_mem (by simpa [State.pendingOf, he] using hnotmem)]
      exact wf.inFlight_tracked hex hin
  · intro x ex hex
    by_cases hx : x = a
    · subst x
      rw [State.removeEndpoint] at hex
      simp at hex
    · rw [State.removeEndpoint] at hex
      simp only [if_neg_compat hx] at hex
      rw [dropIds_endpoints] at hex
      exact wf.pending_nodup hex
  · intro x ex id hex hin hmem
    by_cases hx : x = a
    · subst x
      rw [State.removeEndpoint] at hex
      simp at hex
    · rw [State.removeEndpoint] at hex
      simp only [if_neg_compat hx] at hex
      rw [dropIds_endpoints] at hex
      exact wf.inFlight_not_pending hex hin hmem


/-- Clearing a pending queue preserves the structural invariant. -/
theorem clear_pending_wf {s : State} {a : Addr} (wf : WellFormed s) :
    WellFormed (s.clearPending a) := by
  unfold State.clearPending
  split
  · rename_i e he
    have hA : a < s.nextAddr := wf.addr_lt_next he
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
    · intro x ex hx
      by_cases hxa : x = a
      · subst x
        simp only [State.updateEndpoint, if_pos_compat] at hx
        exact hA
      · simp only [State.updateEndpoint, if_neg_compat hxa] at hx
        exact wf.addr_lt_next hx
    · intro id t ht
      have ht' : s.tracked id = some t := by simpa [State.updateEndpoint] using ht
      simpa [State.updateEndpoint] using wf.occ_lt_next ht'
    · intro x ex id hx hmem
      by_cases hxa : x = a
      · subst x
        simp only [State.updateEndpoint, if_pos_compat] at hx hmem
        injection hx with hEq
        subst ex
        simpa [Endpoint.withPending_pending] using hmem
      · simp only [State.updateEndpoint, if_neg_compat hxa] at hx
        exact wf.pending_tracked hx hmem
    · intro x ex id hx hin
      by_cases hxa : x = a
      · subst x
        simp only [State.updateEndpoint, if_pos_compat] at hx
        injection hx with hEq
        subst ex
        have hin' : Endpoint.inFlight e = some id := by simpa using hin
        simpa [Endpoint.withPending_started, Endpoint.withPending_accepts] using
          wf.inFlight_tracked he hin'
      · simp only [State.updateEndpoint, if_neg_compat hxa] at hx
        exact wf.inFlight_tracked hx hin
    · intro x ex hx
      by_cases hxa : x = a
      · subst x
        simp only [State.updateEndpoint, if_pos_compat] at hx
        injection hx with hEq
        subst ex
        simp [Endpoint.withPending_pending]
      · simp only [State.updateEndpoint, if_neg_compat hxa] at hx
        exact wf.pending_nodup hx
    · intro x ex id hx hin hmem
      by_cases hxa : x = a
      · subst x
        simp only [State.updateEndpoint, if_pos_compat] at hx hmem
        injection hx with hEq
        subst ex
        simpa [Endpoint.withPending_pending] using hmem
      · simp only [State.updateEndpoint, if_neg_compat hxa] at hx
        exact wf.inFlight_not_pending hx hin hmem
  · exact wf

/-- Dropping terminal statuses one at a time preserves well-formedness when
    every dropped id is absent from every pending set and in-flight slot. -/
theorem dropIds_wf {s : State} {ids : List OccId}
    (wf : WellFormed s)
    (hp : ∀ id, id ∈ ids → ∀ {a e}, s.endpoints a = some e →
      id ∉ Endpoint.pending e)
    (hf : ∀ id, id ∈ ids → ∀ {a e}, s.endpoints a = some e →
      Endpoint.inFlight e ≠ some id) :
    WellFormed (s.dropIds ids) := by
  induction ids generalizing s with
  | nil => simpa [State.dropIds] using wf
  | cons x xs ih =>
    rw [dropIds_cons]
    have hxP : ∀ {a e}, s.endpoints a = some e → x ∉ Endpoint.pending e :=
      hp x (by simp)
    have hxF : ∀ {a e}, s.endpoints a = some e → Endpoint.inFlight e ≠ some x :=
      hf x (by simp)
    have hwf1 : WellFormed (s.setStatusIfNonterminal x .dropped) := by
      unfold State.setStatusIfNonterminal
      split
      · rename_i t ht
        split
        · exact wf
        · exact setStatus_wf wf hxP hxF
      · exact wf
    apply ih (s := s.setStatusIfNonterminal x OccStatus.dropped) hwf1
    · intro id hid a e he
      rw [setStatusIfNonterminal_endpoints] at he
      exact hp id (by simp [hid]) he
    · intro id hid a e he
      rw [setStatusIfNonterminal_endpoints] at he
      exact hf id (by simp [hid]) he

theorem mem_discardableTargeting {s : State} {addr id : OccId} :
    id ∈ s.discardableTargeting addr ↔
      id < s.nextOcc ∧ ∃ t, s.tracked id = some t ∧ t.target = addr ∧
        (t.status = .admitted ∨ t.status = .delivered) := by
  unfold State.discardableTargeting
  rw [List.mem_filter, List.mem_range]
  constructor
  · rintro ⟨hlt, hpred⟩
    cases ht : s.tracked id with
    | none => simp [ht] at hpred
    | some t =>
      simp only [ht, Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq] at hpred
      exact ⟨hlt, t, rfl, hpred⟩
  · rintro ⟨hlt, t, ht, htarget, hst⟩
    refine ⟨hlt, ?_⟩
    simp [ht, htarget, hst]

/-- Discharged targeting ids are not in any pending queue once the target's
    own queue is cleared. -/
theorem discardableTargeting_not_pending {s : State} {a : Addr}
    (wf : WellFormed s) :
    ∀ id, id ∈ (s.clearPending a).discardableTargeting a →
      ∀ {b e}, (s.clearPending a).endpoints b = some e →
        id ∉ Endpoint.pending e := by
  intro id hid b e he hmem
  obtain ⟨_, t, ht, htarget, _⟩ := mem_discardableTargeting.mp hid
  have hts : s.tracked id = some t := by simpa using ht
  by_cases hb : b = a
  · subst b
    rw [clearPending_endpoints_self] at he
    cases hsa : s.endpoints a with
    | none =>
      rw [hsa] at he
      cases he
    | some e0 =>
      rw [hsa] at he
      injection he with hEq
      subst e
      simpa [Endpoint.withPending_pending] using hmem
  · have he' : s.endpoints b = some e := by
      rwa [clearPending_endpoints_other (s := s) (a := a) (x := b) hb] at he
    rcases wf.pending_tracked he' hmem with ⟨t', ht', htarget', _⟩
    rw [hts] at ht'
    injection ht' with hEq
    rw [← hEq] at htarget'
    exact hb (htarget.symm.trans htarget').symm

/-- Discharged targeting ids are not in any in-flight slot. -/
theorem discardableTargeting_not_inFlight {s : State} {a : Addr}
    (wf : WellFormed s) :
    ∀ id, id ∈ (s.clearPending a).discardableTargeting a →
      ∀ {b e}, (s.clearPending a).endpoints b = some e →
        Endpoint.inFlight e ≠ some id := by
  intro id hid b e he hin
  obtain ⟨_, t, ht, _htarget, hstat⟩ := mem_discardableTargeting.mp hid
  have hts : s.tracked id = some t := by simpa using ht
  have hsel : t.status = .selecting := by
    by_cases hb : b = a
    · subst b
      rw [clearPending_endpoints_self] at he
      cases hsa : s.endpoints a with
      | none =>
        rw [hsa] at he
        cases he
      | some e0 =>
        rw [hsa] at he
        injection he with hEq
        subst e
        have hin' : Endpoint.inFlight e0 = some id := by
          simpa using hin
        rcases wf.inFlight_tracked hsa hin' with ⟨t', ht', _, hst, _⟩
        rw [hts] at ht'
        injection ht' with hEq2
        rw [← hEq2] at hst
        exact hst
    · have he' : s.endpoints b = some e := by
        rwa [clearPending_endpoints_other (s := s) (a := a) (x := b) hb] at he
      rcases wf.inFlight_tracked he' hin with ⟨t', ht', _, hst, _⟩
      rw [hts] at ht'
      injection ht' with hEq2
      rw [← hEq2] at hst
      exact hst
  rcases hstat with h | h <;> rw [hsel] at h <;> cases h

@[simp] theorem retireTargeting_endpoints (s : State) (a : Addr) :
    (s.retireTargeting a).endpoints = (s.clearPending a).endpoints := by
  unfold State.retireTargeting
  rw [dropIds_endpoints]

theorem retireTargeting_tracked_exists {s : State} {a : Addr} {id : OccId} {t : Tracked}
    (h : (s.retireTargeting a).tracked id = some t) :
    ∃ t0, s.tracked id = some t0 := by
  unfold State.retireTargeting at h
  rcases dropIds_tracked_exists h with ⟨t0, ht0⟩
  exact ⟨t0, by simpa using ht0⟩

@[simp] theorem retireTargeting_nextAddr (s : State) (a : Addr) :
    (s.retireTargeting a).nextAddr = s.nextAddr := by
  unfold State.retireTargeting
  rw [dropIds_nextAddr, clearPending_nextAddr]

@[simp] theorem retireTargeting_nextOcc (s : State) (a : Addr) :
    (s.retireTargeting a).nextOcc = s.nextOcc := by
  unfold State.retireTargeting
  rw [dropIds_nextOcc, clearPending_nextOcc]

/-- Retiring an endpoint's queued messages preserves well-formedness. -/
theorem retireTargeting_wf {s : State} {a : Addr} (wf : WellFormed s) :
    WellFormed (s.retireTargeting a) := by
  unfold State.retireTargeting
  exact dropIds_wf (clear_pending_wf wf)
    (discardableTargeting_not_pending wf)
    (discardableTargeting_not_inFlight wf)

end ActorCore
