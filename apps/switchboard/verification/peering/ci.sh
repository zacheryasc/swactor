#!/usr/bin/env bash
# Full peering verification gate.
set -euo pipefail
cd "$(dirname "$0")"
root=$(cd ../../../.. && pwd)
# Fail if CI is not using the pinned toolchains. `rust-toolchain.toml` and
# `verification/lean-toolchain` are the source of truth.
rustup show active-toolchain | grep -Fq 'nightly-2026-02-07'
lean --version | grep -Fq 'version 4.33.1'
# Regenerate the Lean-derived Rust schema and model checks before compiling.
./check.sh
(cd "$root" && cargo fmt --check)
(cd "$root" && cargo clippy -p switchboard -p distribution -p peering-core --all-targets -- -D warnings)
(cd "$root" && cargo check --locked --manifest-path apps/switchboard/fuzz/Cargo.toml)
(cd "$root" && cargo xtask check-switchboard-session)
# PR lane keeps the ACL quotient at the small declared bound; the nightly gate
# runs the full 2,4,1,1,1 closure and the larger-bound refusal.
PEERING_BFS_BOUNDS="${PEERING_BFS_BOUNDS:-2,2,1,1,1}" \
    PEERING_BFS_DIFF_DEPTH="${PEERING_BFS_DIFF_DEPTH:-4}" \
    PEERING_ACL_BOUNDS="${PEERING_ACL_BOUNDS:-2,2,1,1,1}" \
    PEERING_ACL_DIFF_DEPTH=3 PEERING_ACL_TIMEOUT=120 \
    PEERING_ACL_METRICS=coverage/acl-bfs-pr.json ./check-bfs.sh
# Export every edge under the PR bound and replay each through the production
# ACL and shared gate predicates. The small corpus is the committed fallback.
PEERING_BFS_BOUNDS="${PEERING_BFS_BOUNDS:-2,2,1,1,1}" \
    PEERING_BFS_CORPUS=cases/bfs-transitions.txt ./bfs-corpus.sh
(cd "$root" && PEERING_BFS_CORPUS="$root/apps/switchboard/verification/peering/cases/bfs-transitions.txt" \
    cargo test --locked -p switchboard --test peering_bfs)
# Track E: regenerate the total bounded transition table and replay every row
# through the pure core, plus the injected-mismatch negative control.
./core-equivalence.sh
PEERING_FUZZ_ROUNDS="${PEERING_FUZZ_ROUNDS:-4}" ./fuzz.sh
# A capped exploration must refuse closure rather than claim it.
PEERING_BFS_MAX_STATES=8 PEERING_BFS_DIFF_DEPTH=0 PEERING_BFS_SKIP_BUILD=1 \
    PEERING_BFS_EXPECT_INCOMPLETE=1 ./check-bfs.sh
(cd "$root" && cargo test --locked -p switchboard --test peering_oracle)
(cd "$root" && cargo test --locked -p switchboard --test peering_conformance)
(cd "$root" && cargo test --locked -p switchboard --test peering_schema)
(cd "$root" && cargo test --locked -p switchboard --test peering_boundaries)
(cd "$root" && cargo test --locked -p switchboard --test peering_record_map)
(cd "$root" && cargo test --locked -p switchboard --test peering_trace)
./oracle-metrics.sh --check
(cd "$root" && SWITCHBOARD_FLEET_PROFILE=generated SWITCHBOARD_FLEET_STEPS=1 \
    SWITCHBOARD_FLEET_SECONDS=90 SWITCHBOARD_COMPONENT_FUZZ_CASES=1 \
    SWITCHBOARD_COPY_FUZZ_CASES=1 SWITCHBOARD_FILES_FUZZ_CASES=1 \
    SWITCHBOARD_FILES_FUZZ_EXCHANGE_CASES=1 \
    cargo nextest run --locked -p switchboard -p distribution)
./coverage.sh --check
