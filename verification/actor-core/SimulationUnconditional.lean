import Simulation
import Final
import Hid
import SimSetupProof

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

namespace ActorCore

/-- For a fixed event, the `nextOcc` effect of a step depends only on the
    event, not on the pre-state. -/
theorem step_nextOcc_eq_of_same_event {s s' t u : State} {e : Event}
    (hs : step? s e = some s') (hu : step? t e = some u)
    (hnext : t.nextOcc = s.nextOcc) : u.nextOcc = s'.nextOcc := by
  cases e <;> simp only [step?] at hs hu
  all_goals
    repeat' (split at hs <;> try contradiction)
    repeat' (split at hu <;> try contradiction)
    all_goals
      have h1 := Option.some.inj hs
      have h2 := Option.some.inj hu
      subst s'; subst u
      simp [State.setNextOcc, State.setNextAddr, State.setTracked, State.updateEndpoint,
        State.removeEndpoint, State.addEndpoint, setStatus_nextOcc,
        setStatusIfNonterminal_nextOcc, dropIds_nextOcc, clearPending_nextOcc,
        retireTargeting_nextOcc, hnext]

theorem forgetTerminal_occIdAligned {s : State} (h : OccIdAligned s) :
    OccIdAligned (forgetTerminal s) := by
  intro id t ht
  rw [forgetTerminal_tracked] at ht
  cases hs : s.tracked id with
  | none => simp [hs] at ht
  | some t0 =>
    by_cases hterm : t0.status.terminal = true
    · simp [hs, forgetTracked, hterm] at ht
    · have hnt : t0.status.terminal = false := by simpa using hterm
      rw [hs, forgetTracked_some_nonterminal t0 hnt] at ht
      injection ht with htEq
      subst htEq
      exact h hs

theorem sortPending_occIdAligned {s : State} (h : OccIdAligned s) :
    OccIdAligned (sortPending s) := by
  intro id t ht
  exact h (by simpa [sortPending] using ht)

theorem ofState_nextOcc (b : Bounds) (s : State) :
    (ofState b s).nextOcc = s.nextOcc := by
  simp [ofState_eq_normalize_baseAbs, normalize_eq, canon, canonOcc,
    forgetTerminalState, baseAbs]

theorem repB_ofState_nextOcc {b : Bounds} {s : State}
    (h : repB b (ofState b s) = true) : s.nextOcc ≤ b.maxOccs := by
  have h' := h
  simp only [repB, Bool.and_eq_true] at h'
  have hnext : (ofState b s).nextOcc ≤ b.maxOccs := of_decide_eq_true h'.1.1.2
  rwa [ofState_nextOcc] at hnext

/-- Unconditional abstract simulation. -/
theorem absSimulation (b : Bounds) :
    ∀ (s : State) (e : Event) (s' : State),
      WellFormed s → LiveTargets s → OccIdAligned s →
      s.nextAddr ≤ b.maxAddrs → s.nextOcc ≤ b.maxOccs →
      step? s e = some s' →
      repB b (ofState b s') = true →
      ∃ e' : Event,
        stepAbs b (ofState b s) e' = some (ofState b s') := by
  intro s e s' wf live aligned hAddr hOcc hstep hrep
  have hsetup : SimSetup b s :=
    simSetup_exists b s wf live aligned hAddr hOcc
  rcases step_forgetTerminal wf hstep with ⟨t, ht_step, ht_forget⟩
  have hwfF : WellFormed (forgetTerminal s) := forgetTerminal_wf wf
  rcases step_sortPending hwfF ht_step with ⟨u, hu_step, hu_perm⟩
  have hp_next : (sortPending (forgetTerminal s)).nextOcc = s.nextOcc := by simp
  have hwfP : WellFormed (sortPending (forgetTerminal s)) := sortPending_wf hwfF
  have hfix : hsetup.ρ.f (sortPending (forgetTerminal s)).nextOcc =
      (sortPending (forgetTerminal s)).nextOcc := by
    rw [hp_next]
    exact hsetup.fix_ge s.nextOcc (Nat.le_refl s.nextOcc)
  have hinto : ∀ i, i < (sortPending (forgetTerminal s)).nextOcc →
      hsetup.ρ.f i < (sortPending (forgetTerminal s)).nextOcc := by
    intro i hi
    rw [hp_next] at hi ⊢
    exact hsetup.into i hi
  have hginto : ∀ i, i < (sortPending (forgetTerminal s)).nextOcc →
      hsetup.ρ.g i < (sortPending (forgetTerminal s)).nextOcc := by
    intro i hi
    rw [hp_next] at hi ⊢
    exact hsetup.ginto i hi
  have hren_step : step? (renameState hsetup.ρ (sortPending (forgetTerminal s)))
      (renameEvent hsetup.ρ e) = some (renameState hsetup.ρ u) :=
    step_rename hsetup.ρ hfix hinto hginto hu_step
  have hwfR : WellFormed (renameState hsetup.ρ (sortPending (forgetTerminal s))) :=
    renameState_wf hsetup.ρ hfix hinto hginto hwfP
  rcases step_sortPending hwfR hren_step with ⟨v, hv_step, hv_perm⟩
  have hufix : hsetup.ρ.f u.nextOcc = u.nextOcc := by
    rcases step_nextOcc hu_step with h | h
    · rw [h, hp_next]
      exact hsetup.fix_ge s.nextOcc (Nat.le_refl s.nextOcc)
    · rw [h, hp_next]
      exact hsetup.fix_ge (s.nextOcc + 1) (Nat.le_succ s.nextOcc)
  have huN : u.nextOcc = s.nextOcc ∨ u.nextOcc = s.nextOcc + 1 := by
    rcases step_nextOcc hu_step with h | h
    · left; rwa [hp_next] at h
    · right; rw [h, hp_next]
  have huinto : ∀ i, i < u.nextOcc → hsetup.ρ.f i < u.nextOcc := by
    intro i hi
    rcases huN with hN | hN
    · rw [hN] at hi ⊢
      exact hsetup.into i hi
    · rw [hN] at hi ⊢
      by_cases hiN : i < s.nextOcc
      · have := hsetup.into i hiN
        exact Nat.lt_succ_of_lt this
      · have hiEq : i = s.nextOcc :=
          Nat.le_antisymm (Nat.lt_succ_iff.mp hi) (Nat.le_of_not_lt hiN)
        rw [hiEq, hsetup.fix_ge s.nextOcc (Nat.le_refl s.nextOcc)]
        exact Nat.lt_succ_self _
  have huginto : ∀ i, i < u.nextOcc → hsetup.ρ.g i < u.nextOcc := by
    intro i hi
    rcases huN with hN | hN
    · rw [hN] at hi ⊢
      exact hsetup.ginto i hi
    · rw [hN] at hi ⊢
      by_cases hiN : i < s.nextOcc
      · have := hsetup.ginto i hiN
        exact Nat.lt_succ_of_lt this
      · have hiEq : i = s.nextOcc :=
          Nat.le_antisymm (Nat.lt_succ_iff.mp hi) (Nat.le_of_not_lt hiN)
        rw [hiEq, hsetup.gfix_ge s.nextOcc (Nat.le_refl s.nextOcc)]
        exact Nat.lt_succ_self _
  have halignF : OccIdAligned (forgetTerminal s) := forgetTerminal_occIdAligned aligned
  have halignP : OccIdAligned (sortPending (forgetTerminal s)) :=
    sortPending_occIdAligned halignF
  have halignU : OccIdAligned u := step_occIdAligned hu_step halignP
  have hwfU : WellFormed u := step_wf hu_step hwfP
  have hs'_next_le : s'.nextOcc ≤ b.maxOccs := repB_ofState_nextOcc hrep
  have hu_next_eq : u.nextOcc = s'.nextOcc :=
    step_nextOcc_eq_of_same_event hstep hu_step hp_next
  have hboundU : u.nextOcc ≤ b.maxOccs := by
    rw [hu_next_eq]
    exact hs'_next_le
  have hvabs : ofState b v = ofState b s' := by
    calc
      ofState b v = ofState b (sortPending (renameState hsetup.ρ u)) :=
        ofState_pendingPerm b hv_perm
      _ = ofState b (renameState hsetup.ρ u) := ofState_sortPending b _
      _ = ofState b u :=
        ofState_renameState' b hsetup.ρ u hwfU hboundU hufix huinto huginto (fun id t ht => halignU ht)
      _ = ofState b (sortPending t) := ofState_pendingPerm b hu_perm
      _ = ofState b t := ofState_sortPending b t
      _ = ofState b s' := by
        rw [← ofState_forgetTerminal b t, ht_forget, ofState_forgetTerminal b s']
  refine ⟨renameEvent hsetup.ρ e, ?_⟩
  unfold stepAbs
  have hc : toState b (ofState b s) =
      sortPending (renameState hsetup.ρ (sortPending (forgetTerminal s))) :=
    hsetup.canonEq
  rw [hc, hv_step]
  simp [hvabs, hrep]

end ActorCore
