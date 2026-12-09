#!/usr/bin/env bash
# Deterministic, coverage-guided actor-core fuzz driver.
#
# Each round generates a fresh corpus from the Lean model:
#   * `cases/generated.cases` - runtime policy, replayed through public Rust APIs
#   * `cases/model.cases`     - local policy, replayed by the Lean oracle
# Retained cases are accumulated and replayed once after the last round.
#
# Environment:
#   ACTOR_FUZZ_SEED          first seed (default 0)
#   ACTOR_FUZZ_CASES         generated candidates per seed (default 64)
#   ACTOR_FUZZ_MUTATIONS     mutation candidates per seed (default 64)
#   ACTOR_FUZZ_ROUNDS        consecutive seeds (default 1; CI uses 4)
#   ACTOR_FUZZ_MODE          runtime | model | both (default both)
#   ACTOR_FUZZ_WORKERS       worker count used by the multi-worker template
#   ACTOR_FUZZ_MIN_STEPS     minimum generated commands (default 16)
#   ACTOR_FUZZ_MAX_STEPS     maximum generated commands (default 24)
#   ACTOR_FUZZ_LONG          nonzero enables the bounded long-run defaults
#   ACTOR_FUZZ_MAX_SECONDS   wall-clock cap for the long run (default 1800)
#
# Unsupported generated rows (no public-API observation without the optional
# core trace hook): `deliver`, `drop`, `begin`, `end`, `panic` in the `local`
# policy corpus. They are model-checked by Replay.lean and omitted from
# `cases/generated.cases`; nothing is faked in the Rust replayer.
set -euo pipefail
cd "$(dirname "$0")"

seed=${ACTOR_FUZZ_SEED:-0}
cases=${ACTOR_FUZZ_CASES:-64}
mutations=${ACTOR_FUZZ_MUTATIONS:-64}
rounds=${ACTOR_FUZZ_ROUNDS:-1}
mode=${ACTOR_FUZZ_MODE:-both}
long=${ACTOR_FUZZ_LONG:-0}
max_seconds=${ACTOR_FUZZ_MAX_SECONDS:-1800}

if [ "$long" != "0" ]; then
    cases=${ACTOR_FUZZ_CASES:-256}
    mutations=${ACTOR_FUZZ_MUTATIONS:-1024}
    rounds=${ACTOR_FUZZ_ROUNDS:-64}
fi

echo "fuzz.sh: model-only rows not replayed through Rust: deliver, drop, begin, end, panic"

if ! command -v lean >/dev/null 2>&1; then
    echo "fuzz.sh: lean is required" >&2
    exit 1
fi

if [ ! -f Admin.olean ] || [ ! -f Replay.olean ]; then
    ./check.sh >/dev/null
fi
if [ Replay.lean -nt Replay.olean ] || [ Admin.lean -nt Admin.olean ]; then
    LEAN_PATH=. lean -o Replay.olean -i Replay.ilean Replay.lean >/dev/null
fi

runtime_corpus=cases/retained.cases
model_corpus=cases/model-retained.cases
: >"$runtime_corpus"
: >"$model_corpus"

append_cases() {
    local source=$1
    local target=$2
    if [ -f "$source" ]; then
        cat "$source" >>"$target"
    fi
}

start=$SECONDS
completed=0
for ((round = 0; round < rounds; round++)); do
    if [ "$long" != "0" ] && [ $((SECONDS - start)) -ge "$max_seconds" ]; then
        echo "fuzz.sh: long-run cap reached after $((SECONDS - start))s"
        break
    fi
    current=$((seed + round))
    echo "fuzz.sh: seed=$current cases=$cases mutations=$mutations mode=$mode"
    ACTOR_FUZZ_SEED=$current ACTOR_FUZZ_CASES=$cases \
        ACTOR_FUZZ_MUTATIONS=$mutations ACTOR_FUZZ_MODE=$mode \
        LEAN_PATH=. lean --run Fuzz.lean
    if [ "$mode" != "model" ]; then
        append_cases cases/generated.cases "$runtime_corpus"
    fi
    if [ "$mode" != "runtime" ]; then
        append_cases cases/model.cases "$model_corpus"
    fi
    completed=$((completed + 1))
done

runtime_cases=$(grep -c '^case ' "$runtime_corpus" 2>/dev/null || true)
model_cases=$(grep -c '^case ' "$model_corpus" 2>/dev/null || true)

if [ "$mode" != "runtime" ] && [ "$model_cases" -eq 0 ]; then
    echo "fuzz.sh: no model cases were retained" >&2
    exit 1
fi
if [ "$mode" != "model" ] && [ "$runtime_cases" -eq 0 ]; then
    echo "fuzz.sh: no runtime cases were retained" >&2
    exit 1
fi

if [ "$mode" != "runtime" ] && [ "$model_cases" -gt 0 ]; then
    echo "fuzz.sh: replaying $model_cases model cases through the Lean oracle"
    ACTOR_CORE_CASES=$model_corpus LEAN_PATH=. lean --run Replay.lean
fi

if [ "$mode" != "model" ] && [ "$runtime_cases" -gt 0 ]; then
    echo "fuzz.sh: replaying $runtime_cases retained runtime cases through Rust"
    if ! (
        cd ../..
        ACTOR_CORE_FUZZ_CORPUS="verification/actor-core/$runtime_corpus" \
            cargo test --locked -p swactor --test actor_core_generated
    ); then
        echo "fuzz.sh: replay failed; minimizing retained corpus" >&2
        python3 minimize.py "$runtime_corpus" || true
        exit 1
    fi
fi

if [ "${ACTOR_FUZZ_COVERAGE:-0}" != "0" ] && [ "$mode" != "model" ]; then
    echo "fuzz.sh: measuring retained-corpus Rust region coverage"
    ./fuzz-coverage.sh
fi

echo "fuzz.sh: rounds=$completed runtime_cases=$runtime_cases model_cases=$model_cases elapsed=$((SECONDS - start))s"
