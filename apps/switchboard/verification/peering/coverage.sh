#!/usr/bin/env bash
# Peering conformance coverage by lane. Produces one llvm-cov JSON report per
# lane, the aggregate report, and COVERAGE.md.
#
# Lanes are the evidence classes we care about: the seeded fuzz languages, the
# binary's ordinary unit tests, the library unit tests, the Lean oracle replay,
# the generated-corpus replay, and the distribution crate. The aggregate merges
# all of them, but the lane matrix shows which evidence actually reaches a
# surface.
#
# Usage:
#   ./coverage.sh                  # reports; prints baseline deltas when present
#   ./coverage.sh --check          # fail if a modeled surface regressed > 0.5pp
#   ./coverage.sh --write-baseline   # refresh coverage-baseline.json
#   COVERAGE_TARGET_DIR=target/llvm-cov-mine ./coverage.sh  # private build dir
set -euo pipefail
cd "$(dirname "$0")/../../../.."
root=$(pwd)
peering=apps/switchboard/verification/peering
coverage_dir=$peering/coverage
baseline=$peering/coverage-baseline.json
if ! command -v cargo-llvm-cov >/dev/null 2>&1; then
    echo "coverage.sh: cargo-llvm-cov is required" >&2
    exit 1
fi
mkdir -p "$coverage_dir"
exec 9>"$coverage_dir/.lock"
if ! flock -n 9; then
    echo "coverage.sh: another coverage run holds $coverage_dir/.lock" >&2
    exit 1
fi
if [[ -n ${COVERAGE_TARGET_DIR:-} ]]; then
    export CARGO_TARGET_DIR=$COVERAGE_TARGET_DIR
fi
profile_dir=${CARGO_TARGET_DIR:-target/llvm-cov-target}
[[ $profile_dir = /* ]] || profile_dir=$root/$profile_dir
# Profiles from earlier runs would otherwise be merged into this report: the
# same test binary can lose branches when an old profile wins the merge.
find "$profile_dir" -name '*.profraw' -delete 2>/dev/null || true
find "$coverage_dir" -maxdepth 1 -name '*.profraw' -delete 2>/dev/null || true
unset LLVM_PROFILE_FILE

lane() {
    local name=$1
    shift
    echo "coverage.sh: lane $name" >&2
    cargo llvm-cov --locked --branch --json \
        --output-path "$coverage_dir/lane-$name.json" "$@" >/dev/null
}

# Fuzz languages and program replay from the binary test harness. The filter
# selects the top-level fuzz_ir tests by their module path.
lane languages -p switchboard --bin switchboard -- fuzz_ir:: \
    --skip concurrency_snapshots_stay_consistent_under_churn --test-threads=1
# Every ordinary unit test in the binary except the fuzz languages.
lane bin-unit -p switchboard --bin switchboard -- --skip fuzz_ir::
# Library unit tests.
lane lib -p switchboard --lib
# Lean oracle and generated-corpus adapters.
lane oracle -p switchboard --test peering_oracle
lane generated -p switchboard --features fuzz --test peering_generated
# Machine accept/gate harness: in-process, no supervised VM.
lane machine -p switchboard --features machine --lib -- machine::server
# Signed-record and actor-helper unit tests.
lane distribution -p distribution --lib

# Aggregate: accumulate profraws across the same test set, then export once.
cargo llvm-cov --locked -p distribution --lib --branch --no-report >/dev/null
cargo llvm-cov --locked -p switchboard --features fuzz --lib --bin switchboard \
    --test peering_oracle --test peering_generated --branch --no-report \
    -- --skip concurrency_snapshots_stay_consistent_under_churn --test-threads=1 >/dev/null
# The machine unit harness runs in-process; the supervised-VM integration test
# remains ignored.
cargo llvm-cov --locked -p switchboard --features machine --lib \
    --branch --no-report -- machine::server >/dev/null
cargo llvm-cov report --locked -p switchboard -p distribution --json \
    > "$coverage_dir/report.json"

python3 "$peering/coverage.py" \
    --report "$coverage_dir/report.json" \
    --lane "languages=$coverage_dir/lane-languages.json" \
    --lane "bin-unit=$coverage_dir/lane-bin-unit.json" \
    --lane "lib=$coverage_dir/lane-lib.json" \
    --lane "oracle=$coverage_dir/lane-oracle.json" \
    --lane "generated=$coverage_dir/lane-generated.json" \
    --lane "machine=$coverage_dir/lane-machine.json" \
    --lane "distribution=$coverage_dir/lane-distribution.json" \
    --baseline "$baseline" \
    --oracle-metrics "$coverage_dir/oracle-metrics.json" \
    --out "$peering/COVERAGE.md" \
    "$@"
