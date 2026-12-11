#!/usr/bin/env bash
# Bounded core equivalence gate (Track E).
#
# 1. Regenerate the total Lean transition table and reject a stale committed
#    artifact.
# 2. Replay every row through the pure `peering-core` state machine.
# 3. Run a negative control that injects one wrong expected cell and requires
#    the comparator to fail.
#
# The finite domain is fully enumerated: every reachable abstract state crossed
# with every event in the declared alphabet. This is core equivalence over the
# declared bounded abstraction, not production refinement.
set -euo pipefail
cd "$(dirname "$0")"
root=$(cd ../../../.. && pwd)
table=cases/core-table.tsv
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT

echo "core: regenerating $table"
PEERING_BFS_BOUNDS=2,2,1,1,1 PEERING_CORE_TABLE="$tmp" ./core-table.sh
if ! cmp -s "$tmp" "$table"; then
    echo "core: $table is stale; regenerate it with ./core-table.sh" >&2
    diff -u "$table" "$tmp" | head -40 >&2 || true
    exit 1
fi

echo "core: replaying every row through peering-core"
(cd "$root" && cargo test --locked -p switchboard --test peering_core -- --nocapture)

# Negative control: a comparator that cannot fail is not a gate.
echo "core: running the injected-mismatch control"
set +e
output=$(cd "$root" && PEERING_CORE_EXPECT_MISMATCH=1 \
    cargo test --locked -p switchboard --test peering_core -- --nocapture 2>&1)
status=$?
set -e
if [ "$status" -eq 0 ]; then
    echo "core: injected mismatch was not detected" >&2
    exit 1
fi
if ! grep -q 'injected mismatch detected as expected' <<<"$output"; then
    printf '%s\n' "$output" >&2
    echo "core: negative control failed for an unexpected reason" >&2
    exit 1
fi

report="$root/apps/switchboard/verification/peering/coverage/core-report.json"
if [ ! -s "$report" ]; then
    echo "core: missing $report" >&2
    exit 1
fi
echo "core: ok $(cat "$report")"
