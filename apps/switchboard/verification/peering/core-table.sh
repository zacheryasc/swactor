#!/usr/bin/env bash
# Regenerate the total bounded transition table from the Lean abstraction.
#
# Unlike `bfs-corpus.sh`, every reachable state is crossed with every event, so
# denied transitions are rows too. `core-equivalence.sh` regenerates this table,
# rejects drift from the committed artifact, and replays every row through the
# pure Rust core.
#
# Environment:
#   PEERING_BFS_BOUNDS      P,C,B,K,S (default 2,2,1,1,1)
#   PEERING_BFS_MAX_STATES  hard state cap (default 2000000)
#   PEERING_BFS_TIMEOUT     seconds (default 600)
#   PEERING_CORE_TABLE      output path (default cases/core-table.tsv)
#   PEERING_BFS_SKIP_BUILD  reuse existing .olean files when 1 (default 0)
set -euo pipefail
cd "$(dirname "$0")"
export LEAN_PATH=.
lean --version
if [ "${PEERING_BFS_SKIP_BUILD:-0}" != "1" ]; then
    for file in Basic Acl Store Admission Authority Merge Bounds Session Copy Spec Invariants Abstract Check CheckBFS BfsCorpus CoreTable; do
        lean -DwarningAsError=true -o "$file.olean" -i "$file.ilean" "$file.lean"
    done
fi
export PEERING_BFS_BOUNDS="${PEERING_BFS_BOUNDS:-2,2,1,1,1}"
export PEERING_BFS_MAX_STATES="${PEERING_BFS_MAX_STATES:-2000000}"
export PEERING_BFS_TIMEOUT="${PEERING_BFS_TIMEOUT:-600}"
# `CheckBFS.run` writes metrics next to the corpus by default. Table generation
# is a proof input, not a coverage run, so keep that artifact untouched.
export PEERING_BFS_METRICS="${PEERING_BFS_METRICS:-/dev/null}"
export PEERING_CORE_TABLE="${PEERING_CORE_TABLE:-cases/core-table.tsv}"
lean --run CoreTableMain.lean
