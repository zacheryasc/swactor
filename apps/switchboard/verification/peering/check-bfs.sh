#!/usr/bin/env bash
# Finite abstraction closure and differential check.
#
# Environment:
#   PEERING_BFS_BOUNDS      P,C,B,K,S (default 2,4,1,2,1)
#   PEERING_BFS_MAX_STATES  hard state cap (default 2000000)
#   PEERING_BFS_TIMEOUT     seconds (default 600)
#   PEERING_BFS_DIFF_DEPTH  depth-checker differential depth (default 4; 0 disables)
#   PEERING_BFS_SKIP_BUILD  reuse existing .olean files when 1 (default 0)
#   PEERING_BFS_EXPECT_INCOMPLETE
#                           require a capped/timeout run to refuse closure
#                           (exit non-zero and report closure=false; default 0)
set -euo pipefail
cd "$(dirname "$0")"
export LEAN_PATH=.
lean --version
if [ "${PEERING_BFS_SKIP_BUILD:-0}" != "1" ]; then
    for file in Basic Acl Store Admission Authority Merge Bounds Session Copy Spec Invariants Abstract Check CheckBFS; do
        lean -DwarningAsError=true -o "$file.olean" -i "$file.ilean" "$file.lean"
    done
fi
export PEERING_BFS_BOUNDS="${PEERING_BFS_BOUNDS:-2,4,1,2,1}"
export PEERING_BFS_MAX_STATES="${PEERING_BFS_MAX_STATES:-2000000}"
export PEERING_BFS_TIMEOUT="${PEERING_BFS_TIMEOUT:-600}"
export PEERING_BFS_DIFF_DEPTH="${PEERING_BFS_DIFF_DEPTH:-4}"
if [ "${PEERING_BFS_EXPECT_INCOMPLETE:-0}" = "1" ]; then
    set +e
    output=$(lean --run CheckBFSMain.lean 2>&1)
    status=$?
    set -e
    printf '%s\n' "$output"
    if [ "$status" -eq 0 ]; then
        echo "bfs: capped exploration reported closure" >&2
        exit 1
    fi
    if ! grep -q 'closure=false' <<<"$output"; then
        echo "bfs: capped exploration did not report closure=false" >&2
        exit 1
    fi
    echo "bfs: capped exploration refused closure (expected)"
else
    lean --run CheckBFSMain.lean
fi

# ACL-only quotient. PR runs the small bound and its depth differential;
# PEERING_ACL_FULL=1 adds the declared four-capability closure and a larger
# bound that must refuse closure. The capped general run above is a negative
# control and does not repeat these expensive ACL runs.
if [ "${PEERING_BFS_EXPECT_INCOMPLETE:-0}" != "1" ]; then
  if [ "${PEERING_ACL_FULL:-0}" = "1" ]; then
    # Nightly: the declared four-capability bound plus a larger attempt that
    # must refuse closure within its cap.
    ./acl-bfs.sh
    PEERING_ACL_BOUNDS=2,4,1,1,2 \
      PEERING_ACL_TIMEOUT=90 \
      PEERING_ACL_METRICS=cases/acl-bfs-larger.json \
      PEERING_ACL_EXPECT_INCOMPLETE=1 ./acl-bfs.sh
  else
    # PR: fast closure and differential at the small bound. Do not overwrite
    # the nightly four-capability artifact.
    PEERING_ACL_BOUNDS=2,2,1,1,1 \
      PEERING_ACL_DIFF_DEPTH=3 \
      PEERING_ACL_TIMEOUT=120 \
      PEERING_ACL_METRICS=coverage/acl-bfs-pr.json ./acl-bfs.sh
  fi
fi
