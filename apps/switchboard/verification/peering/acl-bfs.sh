#!/usr/bin/env bash
# ACL-only finite quotient closure and differential check.
#
# Environment:
#   PEERING_ACL_BOUNDS       peers,caps,blocked,seeds,conns (default 2,4,1,1,1)
#   PEERING_ACL_MAX_STATES   hard state cap (default 2000000)
#   PEERING_ACL_TIMEOUT      seconds (default 900 for the declared bound)
#   PEERING_ACL_DIFF_DEPTH   depth-checker differential depth (default 0)
#   PEERING_ACL_METRICS      metrics JSON path (default cases/acl-bfs.json)
#   PEERING_ACL_EXPECT_INCOMPLETE  require a capped/timeout run to refuse closure
set -euo pipefail
cd "$(dirname "$0")"

export LEAN_PATH=.
lean --version

for file in Basic AclQuotient CheckAclBFS; do
  lean -DwarningAsError=true -o "$file.olean" -i "$file.ilean" "$file.lean"
done

explicit_bounds="${PEERING_ACL_BOUNDS:-}"
export PEERING_ACL_BOUNDS="${PEERING_ACL_BOUNDS:-2,4,1,1,1}"
export PEERING_ACL_MAX_STATES="${PEERING_ACL_MAX_STATES:-2000000}"
export PEERING_ACL_TIMEOUT="${PEERING_ACL_TIMEOUT:-900}"
export PEERING_ACL_DIFF_DEPTH="${PEERING_ACL_DIFF_DEPTH:-0}"
export PEERING_ACL_METRICS="${PEERING_ACL_METRICS:-cases/acl-bfs.json}"

run() {
  if [ "${PEERING_ACL_EXPECT_INCOMPLETE:-0}" = "1" ]; then
    set +e
    output=$(lean --run CheckAclBFSMain.lean 2>&1)
    status=$?
    set -e
    printf '%s\n' "$output"
    if [ "$status" -eq 0 ]; then
      echo "acl-bfs: capped exploration reported closure" >&2
      exit 1
    fi
    if ! grep -q 'closure=false' <<<"$output"; then
      echo "acl-bfs: capped exploration did not report closure=false" >&2
      exit 1
    fi
    echo "acl-bfs: capped exploration refused closure (expected)"
  else
    lean --run CheckAclBFSMain.lean
  fi
}

if [ -z "$explicit_bounds" ] && [ "${PEERING_ACL_EXPECT_INCOMPLETE:-0}" != "1" ]; then
  # Fast state-by-state differential at the small bound before the full closure.
  PEERING_ACL_BOUNDS=2,2,1,1,1 \
  PEERING_ACL_DIFF_DEPTH=3 \
  PEERING_ACL_TIMEOUT=120 \
  PEERING_ACL_METRICS=cases/acl-bfs-small.json \
  LEAN_PATH=. lean --run CheckAclBFSMain.lean
fi

run
