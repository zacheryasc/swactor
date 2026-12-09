#!/usr/bin/env bash
# Minimal CI gate for the actor-core verification program.
#
# Runs the Lean model/replay checks, a multi-seed generated-corpus replay with
# the admin/telemetry audit, and the coverage report with its thresholds.
# Toolchain prerequisites are installed by the workflow that calls this script.
set -euo pipefail

cd "$(dirname "$0")/../.."

cargo fmt --check
verification/actor-core/check.sh
ACTOR_CORE_BFS_BOUNDS="${ACTOR_CORE_BFS_BOUNDS:-2,2,2,1,1}" ACTOR_CORE_BFS_VERIFY_STEPS=1 ACTOR_CORE_BFS_FULL_ALPHABET=1 verification/actor-core/check-bfs.sh
cargo test --locked -p swactor --test actor_core_trace
ACTOR_FUZZ_ROUNDS="${ACTOR_FUZZ_ROUNDS:-4}" verification/actor-core/fuzz.sh
verification/actor-core/minimize-selftest.sh
verification/actor-core/coverage.sh
