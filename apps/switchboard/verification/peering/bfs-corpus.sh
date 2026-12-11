#!/usr/bin/env bash
# Export every admitted transition of the finite BFS closure.
#
# Environment:
#   PEERING_BFS_BOUNDS      P,C,B,K,S (default 2,4,1,2,1)
#   PEERING_BFS_MAX_STATES  hard state cap (default 2000000)
#   PEERING_BFS_TIMEOUT     seconds (default 600)
#   PEERING_BFS_CORPUS      output path (default cases/bfs-transitions.txt)
#   PEERING_BFS_SKIP_BUILD  reuse existing .olean files when 1 (default 0)
set -euo pipefail
cd "$(dirname "$0")"
export LEAN_PATH=.
lean --version
if [ "${PEERING_BFS_SKIP_BUILD:-0}" != "1" ]; then
    for file in Basic Acl Store Admission Authority Merge Bounds Session Copy Spec Invariants Abstract Check CheckBFS BfsCorpus; do
        lean -DwarningAsError=true -o "$file.olean" -i "$file.ilean" "$file.lean"
    done
fi
export PEERING_BFS_BOUNDS="${PEERING_BFS_BOUNDS:-2,4,1,2,1}"
export PEERING_BFS_MAX_STATES="${PEERING_BFS_MAX_STATES:-2000000}"
export PEERING_BFS_TIMEOUT="${PEERING_BFS_TIMEOUT:-600}"
export PEERING_BFS_CORPUS="${PEERING_BFS_CORPUS:-cases/bfs-transitions.txt}"
lean --run BfsCorpusMain.lean
