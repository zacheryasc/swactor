#!/usr/bin/env bash
# Finite abstraction closure check.
#
# Explores every reachable abstract state for the declared bounds and fails on
# non-closure, a state/time cap, an invariant failure, or a depth-checker state
# missing from the closure.
#
# Environment:
#   ACTOR_CORE_BFS_BOUNDS     A,O,T,V,L (default 2,2,2,1,1)
#   ACTOR_CORE_BFS_MAX_STATES hard state cap (default 5000000)
#   ACTOR_CORE_BFS_TIMEOUT    seconds (default 900)
#   ACTOR_CORE_BFS_DIFF_DEPTH depth-checker differential depth (default 4; 0 disables)
#   ACTOR_CORE_BFS_FULL_ALPHABET nonzero uses the complete declared alphabet
#                            instead of the state-local candidate subset
#
# All declared initial states must fit the bounds; the checker refuses to seed
# a partial initial set.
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
lean -o Check.olean -i Check.ilean Check.lean
lean -o Discipline.olean -i Discipline.ilean Discipline.lean
lean -o CheckMain.olean -i CheckMain.ilean CheckMain.lean
lean -o Abstract.olean -i Abstract.ilean Abstract.lean
lean -o CheckBFS.olean -i CheckBFS.ilean CheckBFS.lean
lean -o CheckBFSMain.olean -i CheckBFSMain.ilean CheckBFSMain.lean

export ACTOR_CORE_BFS_BOUNDS="${ACTOR_CORE_BFS_BOUNDS:-2,2,2,1,1}"
export ACTOR_CORE_BFS_MAX_STATES="${ACTOR_CORE_BFS_MAX_STATES:-5000000}"
export ACTOR_CORE_BFS_TIMEOUT="${ACTOR_CORE_BFS_TIMEOUT:-900}"
export ACTOR_CORE_BFS_DIFF_DEPTH="${ACTOR_CORE_BFS_DIFF_DEPTH:-4}"
lean --run CheckBFSMain.lean
