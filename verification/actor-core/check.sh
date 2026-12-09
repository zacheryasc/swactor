#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export LEAN_PATH=.
lean --version
lean -o Basic.olean -i Basic.ilean Basic.lean
lean -o Spec.olean -i Spec.ilean Spec.lean
lean -o Properties.olean -i Properties.ilean Properties.lean
lean -o Invariants.olean -i Invariants.ilean Invariants.lean
lean -o Lemmas.olean -i Lemmas.ilean Lemmas.lean
lean -o WFHelpers.olean -i WFHelpers.ilean WFHelpers.lean
lean -o WF.olean -i WF.ilean WF.lean
lean -o ContractLemmas.olean -i ContractLemmas.ilean ContractLemmas.lean
lean -o ContractExtensions.olean -i ContractExtensions.ilean ContractExtensions.lean
lean -o Occurrences.olean -i Occurrences.ilean Occurrences.lean
lean -o Ingress.olean -i Ingress.ilean Ingress.lean
lean -o Driver.olean -i Driver.ilean Driver.lean
lean -o Scheduler.olean -i Scheduler.ilean Scheduler.lean
lean -o SchedulerLiveness.olean -i SchedulerLiveness.ilean SchedulerLiveness.lean
lean -o Death.olean -i Death.ilean Death.lean
lean -o Admin.olean -i Admin.ilean Admin.lean
lean -o Check.olean -i Check.ilean Check.lean
lean -o Discipline.olean -i Discipline.ilean Discipline.lean
lean -o Live.olean -i Live.ilean Live.lean
lean -o Effects.olean -i Effects.ilean Effects.lean
lean -o AdminProtocol.olean -i AdminProtocol.ilean AdminProtocol.lean
lean -o FullSpec.olean -i FullSpec.ilean FullSpec.lean
lean -o Abstract.olean -i Abstract.ilean Abstract.lean
lean -o Refinement.olean -i Refinement.ilean Refinement.lean
lean -o Limits.olean -i Limits.ilean Limits.lean
lean -o Represent.olean -i Represent.ilean Represent.lean
lean -o Rename.olean -i Rename.ilean Rename.lean
lean -o Sort.olean -i Sort.ilean Sort.lean
lean -o Forget.olean -i Forget.ilean Forget.lean
lean -o Canon.olean -i Canon.ilean Canon.lean
lean -o Simulation.olean -i Simulation.ilean Simulation.lean
lean -o SimulationFull.olean -i SimulationFull.ilean SimulationFull.lean
lean -o Final.olean -i Final.ilean Final.lean
lean -o Hid.olean -i Hid.ilean Hid.lean
lean -o SimSetupProof.olean -i SimSetupProof.ilean SimSetupProof.lean
lean -o SimulationUnconditional.olean -i SimulationUnconditional.ilean SimulationUnconditional.lean
lean -o SimulationReachable.olean -i SimulationReachable.ilean SimulationReachable.lean
lean --run CheckMain.lean
lean --run Replay.lean
