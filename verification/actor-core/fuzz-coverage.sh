#!/usr/bin/env bash
# Measure Rust region/line coverage for the retained coverage-guided corpus.
#
# This is the fuzz-to-Rust accounting companion to `coverage.sh`: the scenario
# suite measures per-action yield, while this script measures the corpus the
# fuzz loop actually retained.
set -euo pipefail
cd "$(dirname "$0")"
root=$(cd ../.. && pwd)
corpus=${ACTOR_CORE_FUZZ_CORPUS:-cases/retained.cases}
out=${ACTOR_FUZZ_COVERAGE_OUT:-coverage/fuzz.json}

if ! command -v cargo-llvm-cov >/dev/null 2>&1; then
    echo "fuzz-coverage.sh: cargo-llvm-cov is required" >&2
    exit 1
fi
if [ ! -s "$corpus" ]; then
    echo "fuzz-coverage.sh: missing corpus $corpus" >&2
    exit 1
fi

sysroot=$(rustc --print sysroot)
host=$(rustc -vV | sed -n 's/^host: //p')
llvm_bin="$sysroot/lib/rustlib/$host/bin"
export LLVM_PROFDATA=${LLVM_PROFDATA:-$llvm_bin/llvm-profdata}
export LLVM_COV=${LLVM_COV:-$llvm_bin/llvm-cov}

mkdir -p "$(dirname "$out")"
(
    cd "$root"
    cargo llvm-cov clean --workspace >/dev/null
    ACTOR_CORE_FUZZ_CORPUS="$root/verification/actor-core/$corpus" \
        cargo llvm-cov --locked -p swactor --test actor_core_generated --branch \
        --json --output-path "$root/verification/actor-core/$out" \
        -- --exact lean_generated_corpus_replays
)
python3 - "$root/verification/actor-core/$out" <<'PY'
import json, sys
path = sys.argv[1]
with open(path) as handle:
    data = json.load(handle)
totals = data.get("data", [{}])[0].get("totals", {})
lines = totals.get("lines", {})
regions = totals.get("regions", {})
print(
    "fuzz coverage: lines {:.2f}% ({}/{}), regions {:.2f}% ({}/{})".format(
        lines.get("percent", 0.0), lines.get("covered", 0), lines.get("count", 0),
        regions.get("percent", 0.0), regions.get("covered", 0), regions.get("count", 0),
    )
)
PY
