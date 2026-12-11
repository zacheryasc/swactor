#!/usr/bin/env bash
# ACL-focussed seeded corpus: generation, retention, replay, minimization.
#
# Environment:
#   PEERING_FUZZ_SEED         first seed (default 0)
#   PEERING_FUZZ_ACL_CASES    candidates per seed (default 24)
#   PEERING_FUZZ_ACL_STEPS    commands per candidate (default 24)
#   PEERING_FUZZ_ROUNDS       consecutive seeds (default 1; CI uses 4)
set -euo pipefail
cd "$(dirname "$0")"

seed=${PEERING_FUZZ_SEED:-0}
cases=${PEERING_FUZZ_ACL_CASES:-24}
steps=${PEERING_FUZZ_ACL_STEPS:-24}
rounds=${PEERING_FUZZ_ROUNDS:-1}
export LEAN_PATH=.

stale=$(find . -maxdepth 1 -name '*.lean' -newer Fuzz.olean -print -quit 2>/dev/null || true)
if [ ! -f Fuzz.olean ] || [ ! -f Replay.olean ] || [ ! -f Basic.olean ] || [ -n "$stale" ]; then
  # Rebuild every module when any model source is newer than the generated
  # olean, so the corpus cannot be emitted from a stale Fuzz.olean.
  ./check.sh >/dev/null
fi

discard_model=$(mktemp)
discard_runtime=$(mktemp)
trap 'rm -f "$discard_model" "$discard_runtime"' EXIT
model_corpus=cases/acl-model-retained.cases
runtime_corpus=cases/acl-runtime-retained.cases
: >"$model_corpus"
: >"$runtime_corpus"

for ((round = 0; round < rounds; round++)); do
  current=$((seed + round))
  PEERING_FUZZ_SEED=$current PEERING_FUZZ_CASES=1 PEERING_FUZZ_STEPS=1 \
  PEERING_FUZZ_ACL_CASES=$cases PEERING_FUZZ_ACL_STEPS=$steps \
  PEERING_FUZZ_MODEL="$discard_model" PEERING_FUZZ_RUNTIME="$discard_runtime" \
  PEERING_FUZZ_ACL_MODEL=cases/acl-model.cases \
  PEERING_FUZZ_ACL_RUNTIME=cases/acl-runtime.cases \
  PEERING_FUZZ_ACL_METRICS=cases/acl-fuzz.json \
  lean --run FuzzMain.lean
  cat cases/acl-model.cases >>"$model_corpus"
  cat cases/acl-runtime.cases >>"$runtime_corpus"
done

model_cases=$(grep -c '^case ' "$model_corpus" || true)
if [ "$model_cases" -eq 0 ]; then
  echo "acl-fuzz.sh: no model cases retained" >&2
  exit 1
fi

echo "acl-fuzz.sh: replaying $model_cases model cases"
PEERING_CASES=$model_corpus PEERING_TRACE=cases/acl-model-retained.trace \
  lean --run ReplayMain.lean

runtime_cases=$(grep -c '^case ' "$runtime_corpus" || true)
if [ "$runtime_cases" -gt 0 ]; then
  echo "acl-fuzz.sh: replaying $runtime_cases generated cases through Rust"
  PEERING_CASES=$runtime_corpus PEERING_TRACE=cases/acl-runtime-retained.trace \
    lean --run ReplayMain.lean
  root=$(cd ../../../.. && pwd)
  (cd "$root" &&
    SWITCHBOARD_PEERING_CORPUS="$root/apps/switchboard/verification/peering/$runtime_corpus" \
    SWITCHBOARD_PEERING_TRACE="$root/apps/switchboard/verification/peering/cases/acl-runtime-retained.trace" \
    cargo test --locked -p switchboard --features fuzz --test peering_generated)
fi
