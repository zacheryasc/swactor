#!/usr/bin/env bash
# Reproduce the actor-core coverage report.
#
# Requires the pinned Rust nightly, cargo-llvm-cov, and the rustup
# llvm-tools-preview component. Run from anywhere; paths are rooted at the
# repository.
set -euo pipefail

cd "$(dirname "$0")/../.."
root=$(pwd)
out="$root/verification/actor-core/coverage"

cleanup_root_profraws() {
    find "$root" -maxdepth 1 -name '*.profraw' -delete
}
trap cleanup_root_profraws EXIT

if ! command -v cargo-llvm-cov >/dev/null 2>&1; then
    echo "coverage.sh: cargo-llvm-cov is required (cargo install cargo-llvm-cov --locked)" >&2
    exit 1
fi

sysroot=$(rustc --print sysroot)
host=$(rustc -vV | sed -n 's/^host: //p')
llvm_bin="$sysroot/lib/rustlib/$host/bin"
LLVM_PROFDATA=${LLVM_PROFDATA:-$llvm_bin/llvm-profdata}
LLVM_COV=${LLVM_COV:-$llvm_bin/llvm-cov}
export LLVM_PROFDATA LLVM_COV

for tool in "$LLVM_PROFDATA" "$LLVM_COV"; do
    if [ ! -x "$tool" ]; then
        echo "coverage.sh: missing $tool; run rustup component add llvm-tools-preview" >&2
        exit 1
    fi
done

rm -rf "$out"
mkdir -p "$out/scenarios"

cargo llvm-cov clean --workspace >/dev/null

# Build instrumented test binaries. The first run of each target also builds
# the library; subsequent runs are what generate the per-scenario profiles.
cargo llvm-cov --locked -p swactor --test actor_core_oracle --branch --no-report \
    -- --exact scenario_tests::inbox_typed
cargo llvm-cov --locked -p swactor-engine --test actor_core_engine --branch --no-report \
    -- --exact scenario_tests::engine_progress
cargo llvm-cov --locked -p swactor --test actor_core_generated --branch --no-report \
    -- --exact lean_generated_corpus_replays
cargo llvm-cov --locked -p swactor --test actor_core_trace --branch --no-report

# Keep the binaries, discard build-time profiles.
cargo llvm-cov clean --profraw-only >/dev/null

find_binary() {
    local name=$1
    local path
    path=$(find "$root/target/llvm-cov-target/debug/deps" -maxdepth 1 -type f \
        -name "$name-*" -executable -printf '%T@ %p\n' 2>/dev/null \
        | sort -n | tail -1 | cut -d' ' -f2-)
    if [ -z "$path" ] || [ ! -x "$path" ]; then
        echo "coverage.sh: no executable for $name" >&2
        exit 1
    fi
    printf '%s\n' "$path"
}

core_bin=$(find_binary actor_core_oracle)
engine_bin=$(find_binary actor_core_engine)
generated_bin=$(find_binary actor_core_generated)
trace_bin=$(find_binary actor_core_trace)

# Run the whole harness once so matrix/declaration tests fail loudly even
# though they do not contribute a scenario profile.
LLVM_PROFILE_FILE="$out/suite-core.profraw" "$core_bin" --test-threads=1 >/dev/null
LLVM_PROFILE_FILE="$out/suite-engine.profraw" "$engine_bin" --test-threads=1 >/dev/null
rm -f "$out/suite-core.profraw" "$out/suite-engine.profraw"

list_scenarios() {
    local binary=$1
    "$binary" --list 2>/dev/null \
        | sed -n 's/^scenario_tests::\(.*\): test$/\1/p'
}

mapfile -t core_scenarios < <(list_scenarios "$core_bin")
mapfile -t engine_scenarios < <(list_scenarios "$engine_bin")

if [ "${#core_scenarios[@]}" -eq 0 ] || [ "${#engine_scenarios[@]}" -eq 0 ]; then
    echo "coverage.sh: scenario test discovery failed" >&2
    exit 1
fi

run_profile() {
    local harness=$1
    local scenario=$2
    local binary
    if [ "$harness" = core ]; then
        binary=$core_bin
    else
        binary=$engine_bin
    fi
    LLVM_PROFILE_FILE="$out/scenarios/$harness.$scenario.profraw" \
        "$binary" --exact "scenario_tests::$scenario" --test-threads=1 >/dev/null
}

for scenario in "${core_scenarios[@]}"; do
    run_profile core "$scenario"
done
for scenario in "${engine_scenarios[@]}"; do
    run_profile engine "$scenario"
done
LLVM_PROFILE_FILE="$out/scenarios/core.lean_generated.profraw" \
    "$generated_bin" --exact lean_generated_corpus_replays --test-threads=1 >/dev/null
LLVM_PROFILE_FILE="$out/scenarios/core.trace.profraw" \
    "$trace_bin" --test-threads=1 >/dev/null

export_scenario() {
    local harness=$1
    local scenario=$2
    local object=$3
    local profraw="$out/scenarios/$harness.$scenario.profraw"
    local profdata="$out/scenarios/$harness.$scenario.profdata"
    "$LLVM_PROFDATA" merge -sparse "$profraw" -o "$profdata"
    "$LLVM_COV" export -instr-profile="$profdata" "$object" \
        > "$out/scenarios/$harness.$scenario.json"
    rm -f "$profdata"
}

for scenario in "${core_scenarios[@]}"; do
    export_scenario core "$scenario" "$core_bin"
done
for scenario in "${engine_scenarios[@]}"; do
    export_scenario engine "$scenario" "$engine_bin"
done
export_scenario core lean_generated "$generated_bin"
export_scenario core trace "$trace_bin"

# Merge all scenario profiles. One export covers both objects so shared
# `src/` lines are counted once.
mapfile -t profraws < <(find "$out" -name '*.profraw' -print | sort)
if [ "${#profraws[@]}" -eq 0 ]; then
    echo "coverage.sh: no profiles collected" >&2
    exit 1
fi
"$LLVM_PROFDATA" merge -sparse "${profraws[@]}" -o "$out/all.profdata"
"$LLVM_COV" export -instr-profile="$out/all.profdata" \
    --object="$core_bin" --object="$engine_bin" --object="$generated_bin" --object="$trace_bin" \
    > "$out/merged.json"
rm -f "$out/all.profdata"

{
    echo "Generated by \`verification/actor-core/coverage.sh\` with:"
    echo
    echo '```text'
    rustc --version
    cargo llvm-cov --version
    "$LLVM_COV" --version | sed -n '1,2p'
    "$LLVM_PROFDATA" --version | sed -n '1,2p'
    lean --version 2>/dev/null || echo 'lean: not on PATH'
    echo '```'
    echo
    echo "Scenario profiles: ${#core_scenarios[@]} core, ${#engine_scenarios[@]} engine."
} > "$out/toolchain.txt"

python3 "$root/verification/actor-core/coverage.py" \
    --root "$root" \
    --manifest "$root/verification/actor-core/coverage_manifest.json" \
    --merged "$out/merged.json" \
    --scenarios "$out/scenarios" \
    --report "$root/verification/actor-core/COVERAGE.md" \
    --metrics "$out/metrics.json" \
    --toolchain "$out/toolchain.txt"
