import WFHelpers
import ContractExtensions

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option maxHeartbeats 800000

/-!
Occurrence retirement at stop, close, panic, and cleanup (`CORE-DELIVERY`,
`CORE-LIFE`, `CORE-PANIC`).

Retirement is defined in `Spec.lean` as clear-pending followed by dropping every
tracked occurrence that is still queued (`admitted` or `delivered`) and targets
the retired endpoint.  This file proves:

* each queued occurrence targeting a retired address is dropped exactly once
  (`setStatusIfNonterminal` never rewrites a terminal status, and
  `Trace.terminal_stable` shows the result cannot be overwritten later);
* after a stop, close, cleanup, or panic step, every occurrence targeting the
  retired address is terminal, given the handler discipline: no `selecting`
  occurrence targets a retired endpoint except the panicking handler itself.
  That is the "conditional on handler termination" half.
-/

namespace ActorCore

/-! ### Generic drop lemmas -/

theorem dropIds_mem_terminal {s : State} {ids : List OccId} {id : OccId}
    (hmem : id ∈ ids) {t : Tracked} (ht : s.tracked id = some t) :
    ∃ t', (s.dropIds ids).tracked id = some t' ∧ t'.status.terminal = true := by
  induction ids generalizing s with
  | nil => cases hmem
  | cons x xs ih =>
    rw [dropIds_cons]
    by_cases hx : x = id
    · subst x
      by_cases hterm : t.status.terminal = true
      · have hkeep : (s.setStatusIfNonterminal id .dropped).tracked id = some t :=
          setStatusIfNonterminal_terminal ht hterm
        exact ⟨t, by
          rw [dropIds_terminal (s := s.setStatusIfNonterminal id .dropped)
            (ids := xs) hkeep hterm], hterm⟩
      · have hnt : t.status.terminal = false := by simpa using hterm
        have hset := State.setStatusIfNonterminal_tracked_self_nonterminal (s := s)
          (id := id) (st := .dropped) (t := t) ht hnt
        exact ⟨{ t with status := .dropped }, by
          rw [dropIds_terminal (s := s.setStatusIfNonterminal id .dropped)
            (ids := xs) hset (by simp [OccStatus.terminal])], by simp [OccStatus.terminal]⟩
    · have hxs : id ∈ xs := by
        rcases List.mem_cons.mp hmem with hid | hmem'
        · exact absurd hid.symm hx
        · exact hmem'
      have ht' : (s.setStatusIfNonterminal x .dropped).tracked id = some t := by
        rw [setStatusIfNonterminal_other (s := s) (x := x) (id := id) hx]
        exact ht
      exact ih (s := s.setStatusIfNonterminal x .dropped) hxs ht'

theorem dropIds_mem_nonterminal_dropped {s : State} {ids : List OccId} {id : OccId}
    (hmem : id ∈ ids) {t : Tracked} (ht : s.tracked id = some t)
    (hnt : t.status.terminal = false) :
    ∃ t', (s.dropIds ids).tracked id = some t' ∧ t'.status = .dropped := by
  induction ids generalizing s with
  | nil => cases hmem
  | cons x xs ih =>
    rw [dropIds_cons]
    by_cases hx : x = id
    · subst x
      have hset := State.setStatusIfNonterminal_tracked_self_nonterminal (s := s) (id := id)
        (st := .dropped) (t := t) ht hnt
      exact ⟨{ t with status := .dropped }, by
        rw [dropIds_terminal (s := s.setStatusIfNonterminal id .dropped)
          (ids := xs) hset (by simp [OccStatus.terminal])], rfl⟩
    · have hxs : id ∈ xs := by
        rcases List.mem_cons.mp hmem with hid | hmem'
        · exact absurd hid.symm hx
        · exact hmem'
      have ht' : (s.setStatusIfNonterminal x .dropped).tracked id = some t := by
        rw [setStatusIfNonterminal_other (s := s) (x := x) (id := id) hx]
        exact ht
      exact ih (s := s.setStatusIfNonterminal x .dropped) hxs ht'

theorem mem_retireTargeting_ids {s : State} {a id : OccId} :
    id ∈ (s.clearPending a).discardableTargeting a ↔
      id < s.nextOcc ∧ ∃ t, s.tracked id = some t ∧ t.target = a ∧
        (t.status = .admitted ∨ t.status = .delivered) := by
  rw [mem_discardableTargeting]
  constructor
  · rintro ⟨hlt, t, ht, htarget, hst⟩
    have ht' : s.tracked id = some t := by simpa using ht
    exact ⟨by simpa using hlt, t, ht', htarget, hst⟩
  · rintro ⟨hlt, t, ht, htarget, hst⟩
    exact ⟨by simpa using hlt, t, by simpa using ht, htarget, hst⟩

/-- A queued occurrence targeting a retired address is dropped. -/
theorem retireTargeting_queued {s : State} {a id : OccId} {t : Tracked}
    (ht : s.tracked id = some t) (hlt : id < s.nextOcc) (htarget : t.target = a)
    (hst : t.status = .admitted ∨ t.status = .delivered) :
    ∃ t', (s.retireTargeting a).tracked id = some t' ∧ t'.status = .dropped := by
  have hmem : id ∈ (s.clearPending a).discardableTargeting a :=
    mem_retireTargeting_ids.mpr ⟨hlt, t, by simpa using ht, htarget, hst⟩
  have ht' : (s.clearPending a).tracked id = some t := by simpa using ht
  have hnt : t.status.terminal = false := by
    rcases hst with h | h <;> rw [h] <;> rfl
  unfold State.retireTargeting
  exact dropIds_mem_nonterminal_dropped hmem ht' hnt

/-- No queued occurrence targeting a retired address survives retirement. -/
theorem retireTargeting_queued_impossible {s : State} {a id : OccId}
    (wf : WellFormed s) :
    ∀ {t : Tracked}, (s.retireTargeting a).tracked id = some t → t.target = a →
      (t.status = .admitted ∨ t.status = .delivered) → False := by
  intro t ht htarget hst
  rcases retireTargeting_tracked_exists ht with ⟨t0, ht0⟩
  by_cases hmem : id ∈ (s.clearPending a).discardableTargeting a
  · have ht1 : (s.clearPending a).tracked id = some t0 := by simpa using ht0
    rcases dropIds_mem_terminal hmem ht1 with ⟨t', ht', hterm⟩
    have ht'' : (s.retireTargeting a).tracked id = some t' := by
      unfold State.retireTargeting
      exact ht'
    rw [ht] at ht''
    injection ht'' with hEq
    rw [← hEq] at hterm
    rcases hst with h | h <;> rw [h] at hterm <;> simp [OccStatus.terminal] at hterm
  · have ht1 : (s.clearPending a).tracked id = some t0 := by simpa using ht0
    have ht2 : (s.retireTargeting a).tracked id = some t0 := by
      unfold State.retireTargeting
      rw [dropIds_tracked_of_not_mem hmem]
      exact ht1
    rw [ht] at ht2
    injection ht2 with hEq
    apply hmem
    exact mem_retireTargeting_ids.mpr
      ⟨wf.occ_lt_next ht0, t0, ht0, hEq ▸ htarget, hEq ▸ hst⟩

/-- An occurrence `id` targeting a retired address is terminal afterwards,
    given that this particular occurrence is not an active handler. -/
theorem retireTargeting_terminal_at {s : State} {a : Addr} {id : OccId}
    (wf : WellFormed s)
    (hsel : ∀ {t}, s.tracked id = some t → t.target = a →
      t.status = .selecting → False) :
    ∀ {t}, (s.retireTargeting a).tracked id = some t → t.target = a →
      t.status.terminal = true := by
  intro t ht htarget
  rcases retireTargeting_tracked_exists ht with ⟨t0, ht0⟩
  by_cases hmem : id ∈ (s.clearPending a).discardableTargeting a
  · have ht1 : (s.clearPending a).tracked id = some t0 := by simpa using ht0
    rcases dropIds_mem_terminal hmem ht1 with ⟨t', ht', hterm⟩
    have ht'' : (s.retireTargeting a).tracked id = some t' := by
      unfold State.retireTargeting
      exact ht'
    rw [ht] at ht''
    injection ht'' with hEq
    rw [hEq]
    exact hterm
  · have ht1 : (s.clearPending a).tracked id = some t0 := by simpa using ht0
    have ht2 : (s.retireTargeting a).tracked id = some t0 := by
      unfold State.retireTargeting
      rw [dropIds_tracked_of_not_mem hmem]
      exact ht1
    rw [ht] at ht2
    injection ht2 with hEq
    subst hEq
    cases hst : t.status with
    | admitted =>
      exfalso
      apply hmem
      exact mem_retireTargeting_ids.mpr
        ⟨wf.occ_lt_next ht0, t, ht0, htarget, Or.inl hst⟩
    | delivered =>
      exfalso
      apply hmem
      exact mem_retireTargeting_ids.mpr
        ⟨wf.occ_lt_next ht0, t, ht0, htarget, Or.inr hst⟩
    | selecting => exact absurd hst (hsel ht0 htarget)
    | consumed | panicConsumed | mismatch | dropped => rfl

/-- Every occurrence targeting an address is terminal after retirement, given
    that no handler is actively selecting such an occurrence. -/
theorem retireTargeting_retires {s : State} {a : Addr} (wf : WellFormed s)
    (hsel : ∀ {id t}, s.tracked id = some t → t.target = a →
      t.status = .selecting → False) :
    ∀ {id t}, (s.retireTargeting a).tracked id = some t → t.target = a →
      t.status.terminal = true := by
  intro id t ht htarget
  exact retireTargeting_terminal_at (id := id) wf
    (fun {t} ht0 htarget0 hst0 => hsel ht0 htarget0 hst0) ht htarget

/-! ### Endpoint retirement steps -/

theorem stop_retires {s s' : State} {addr : Addr}
    (hs : step? s (.stop addr) = some s') (wf : WellFormed s)
    (hsel : ∀ {id t}, s.tracked id = some t → t.target = addr →
      t.status = .selecting → False) :
    ∀ {id t}, s'.tracked id = some t → t.target = addr → t.status.terminal = true := by
  intro id t ht htarget
  cases h : s.endpoints addr with
  | none => simp [step?, h] at hs
  | some e =>
    cases e with
    | inbox _ _ _ => simp [step?, h] at hs
    | actor accepts status localState pending inFlight started =>
      simp only [step?, h] at hs
      split at hs
      · rename_i hcond
        have hEq := Option.some.inj hs
        subst s'
        have ht' : (s.retireTargeting addr).tracked id = some t := by
          simpa [State.updateEndpoint] using ht
        exact retireTargeting_retires wf hsel ht' htarget
      · cases hs

theorem closeInbox_retires {s s' : State} {inbox : Addr}
    (hs : step? s (.closeInbox inbox) = some s') (wf : WellFormed s)
    (hsel : ∀ {id t}, s.tracked id = some t → t.target = inbox →
      t.status = .selecting → False) :
    ∀ {id t}, s'.tracked id = some t → t.target = inbox → t.status.terminal = true := by
  intro id t ht htarget
  cases h : s.endpoints inbox with
  | none => simp [step?, h] at hs
  | some e =>
    cases e with
    | actor _ _ _ => simp [step?, h] at hs
    | inbox accepts status pending =>
      simp only [step?, h] at hs
      split at hs
      · rename_i hcond
        have hEq := Option.some.inj hs
        subst s'
        have ht' : (s.retireTargeting inbox).tracked id = some t := by
          simpa [State.removeEndpoint] using ht
        exact retireTargeting_retires wf hsel ht' htarget
      · cases hs

theorem cleanup_retires {s s' : State} {addr : Addr}
    (hs : step? s (.cleanup addr) = some s') (wf : WellFormed s)
    (hsel : ∀ {id t}, s.tracked id = some t → t.target = addr →
      t.status = .selecting → False) :
    ∀ {id t}, s'.tracked id = some t → t.target = addr → t.status.terminal = true := by
  intro id t ht htarget
  cases h : s.endpoints addr with
  | none => simp [step?, h] at hs
  | some e =>
    cases e with
    | inbox _ _ _ => simp [step?, h] at hs
    | actor accepts status localState pending inFlight started =>
      simp only [step?, h] at hs
      split at hs
      · rename_i hcond
        have hEq := Option.some.inj hs
        subst s'
        have ht' : (s.retireTargeting addr).tracked id = some t := by
          simpa [State.removeEndpoint] using ht
        exact retireTargeting_retires wf hsel ht' htarget
      · cases hs

/-- After `endPanic`, every occurrence targeting the panicked actor is
    terminal, provided any `selecting` occurrence targeting it is the panicking
    handler itself. -/
theorem endPanic_retires {s s' : State} {addr : Addr} {handler : OccId}
    (hs : step? s (.endPanic addr handler) = some s') (wf : WellFormed s)
    (hsel : ∀ {id t}, s.tracked id = some t → t.target = addr →
      t.status = .selecting → id = handler) :
    ∀ {id t}, s'.tracked id = some t → t.target = addr → t.status.terminal = true := by
  intro id t ht htarget
  cases h : s.endpoints addr with
  | none => simp [step?, h] at hs
  | some e =>
    cases e with
    | inbox _ _ _ => simp [step?, h] at hs
    | actor accepts status localState pending inFlight started =>
      cases inFlight with
      | none => simp [step?, h] at hs
      | some inflight =>
        cases htHandler : s.tracked handler with
        | none => simp [step?, h, htHandler] at hs
        | some tHandler =>
          simp only [step?, h, htHandler] at hs
          by_cases hid : inflight = handler
          · rw [if_pos_compat hid] at hs
            by_cases hcond : (decide (tHandler.status = .selecting) && tHandler.typeOk) = true
            · rw [if_pos_compat hcond] at hs
              have hEq := Option.some.inj hs
              subst s'
              simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
              have hselT : tHandler.status = .selecting := hcond.1
              by_cases hEqId : id = handler
              · have htH : (((s.retireTargeting addr).updateEndpoint addr
                    (Endpoint.actor accepts .poisoned localState [] none started)).setStatus
                      handler .panicConsumed).tracked handler = some t := by
                  rw [hEqId] at ht
                  exact ht
                have hmem : handler ∉ (s.clearPending addr).discardableTargeting addr := by
                  intro hmem
                  rcases mem_retireTargeting_ids.mp hmem with ⟨_, t1, ht1, _, hst1⟩
                  rw [htHandler] at ht1
                  injection ht1 with hEqT
                  rw [← hEqT, hselT] at hst1
                  rcases hst1 with hq | hq <;> cases hq
                have htret : (s.retireTargeting addr).tracked handler = some tHandler := by
                  unfold State.retireTargeting
                  rw [dropIds_tracked_of_not_mem hmem]
                  simpa using htHandler
                have hpoison : ((s.retireTargeting addr).updateEndpoint addr
                    (Endpoint.actor accepts .poisoned localState [] none started)).tracked
                      handler = some tHandler := by
                  simpa [State.updateEndpoint] using htret
                have hnt : tHandler.status.terminal = false := by
                  rw [hselT]; rfl
                have hset := State.setStatus_tracked_self_nonterminal
                  (s := (s.retireTargeting addr).updateEndpoint addr
                    (Endpoint.actor accepts .poisoned localState [] none started))
                  (id := handler) (st := .panicConsumed) (t := tHandler) hpoison hnt
                rw [hset] at htH
                injection htH with hEqT
                rw [← hEqT]
                rfl
              · have hpoison : ((s.retireTargeting addr).updateEndpoint addr
                    (Endpoint.actor accepts .poisoned localState [] none started)).tracked
                      id = some t := by
                  have hother := setStatus_other
                    (s := (s.retireTargeting addr).updateEndpoint addr
                      (Endpoint.actor accepts .poisoned localState [] none started))
                    (x := handler) (id := id) (st := .panicConsumed) (Ne.symm hEqId)
                  rw [hother] at ht
                  exact ht
                have ht' : (s.retireTargeting addr).tracked id = some t := by
                  simpa [State.updateEndpoint] using hpoison
                exact retireTargeting_terminal_at (id := id) wf
                  (fun ht0 htarget0 hst0 => hEqId (hsel ht0 htarget0 hst0))
                  ht' htarget
            · rw [if_neg_compat hcond] at hs
              cases hs
          · rw [if_neg_compat hid] at hs
            cases hs

end ActorCore
