#!/usr/bin/env bash
# ACL gate end to end. Run this from a clean checkout:
#
#   apps/switchboard/verification/peering/acl-ci.sh
#   PEERING_ACL_FULL=1 apps/switchboard/verification/peering/acl-ci.sh
#
# It builds the Lean model, runs the ACL quotient closure, generates and
# replays the ACL fuzz corpus, replays the ACL oracle/conformance/trace tests,
# enforces the strict ACL coverage ratchet and uncovered-line classification,
# and runs the ACL critical-function mutation gate. The broader `ci.sh` gate
# runs the same evidence plus the non-ACL peering surfaces. `PEERING_ACL_FULL=1`
# selects the declared full bound plus the larger-bound refusal instead of the
# small PR bound.
set -euo pipefail
cd "$(dirname "$0")"
root=$(cd ../../../.. && pwd)

./check.sh
(cd "$root" && cargo test --locked -p switchboard --test peering_watcher)
(cd "$root" && cargo test --locked -p switchboard --lib access:: -- \
    --skip runtime_peer_and_blocked_bounds_are_enforced \
    --skip commit_crash_child)
(cd "$root" && cargo test --locked -p switchboard --test peering_oracle)
(cd "$root" && cargo test --locked -p switchboard --test peering_conformance)
(cd "$root" && cargo test --locked -p switchboard --test peering_trace)
if [ "${PEERING_ACL_FULL:-0}" = "1" ]; then
  ./acl-bfs.sh
  PEERING_ACL_BOUNDS=2,4,1,1,2 PEERING_ACL_TIMEOUT=90 \
    PEERING_ACL_METRICS=cases/acl-bfs-larger.json \
    PEERING_ACL_EXPECT_INCOMPLETE=1 ./acl-bfs.sh
else
  PEERING_ACL_BOUNDS=2,2,1,1,1 PEERING_ACL_DIFF_DEPTH=3 \
    PEERING_ACL_TIMEOUT=120 PEERING_ACL_METRICS=coverage/acl-bfs-pr.json ./acl-bfs.sh
fi
./acl-fuzz.sh
./coverage.sh --check --acl-only
MUTANTS_TARGET=acl ./mutants.sh
