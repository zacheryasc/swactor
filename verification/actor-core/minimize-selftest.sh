#!/usr/bin/env bash
# Deterministic regression for minimize.py.
#
# The probe corpus stops an actor with a queued delivery, which the public
# runtime replayer cannot observe as a `dropped` line: the corpus fails.  The
# minimizer must isolate that case, remove commands that do not carry the
# failure, and leave a strictly smaller still-failing case.  This exercises the
# same code path `fuzz.sh` uses when a retained runtime corpus regresses.
set -euo pipefail
cd "$(dirname "$0")"
export LEAN_PATH=.
unset ACTOR_CORE_GENERATE ACTOR_CORE_CASES 2>/dev/null || true

workspace=$(mktemp -d)
cleanup() {
    rm -rf "$workspace"
    rm -f cases/minimized.cases
}
trap cleanup EXIT

cat >"$workspace/failing.cases" <<'EOF'
case minimize_probe runtime
actor a 0
send a m0 0 1
stop a
cleanup a
EOF

set +e
python3 minimize.py "$workspace/failing.cases" >"$workspace/output" 2>&1
status=$?
set -e
# minimize.py exits 1 after writing a minimized failing case (a regression was
# found and shrunk); 0 means the probe passed unexpectedly.
if [ "$status" -ne 1 ]; then
    echo "minimize-selftest: minimizer exited $status" >&2
    cat "$workspace/output" >&2
    exit 1
fi
if [ ! -s cases/minimized.cases ]; then
    echo "minimize-selftest: no minimized case was written" >&2
    cat "$workspace/output" >&2
    exit 1
fi

python3 - cases/minimized.cases <<'PY'
import sys

path = sys.argv[1]
commands = []
in_expect = False
for raw in open(path):
    line = raw.strip()
    if not line or line.startswith("#"):
        continue
    if line.startswith("case "):
        continue
    if line == "expect":
        in_expect = True
    elif not in_expect:
        commands.append(line)

if len(commands) >= 4:
    raise SystemExit(f"minimize-selftest: case was not reduced: {commands!r}")
if not any(command.startswith("stop ") for command in commands):
    raise SystemExit(f"minimize-selftest: reduction dropped the failing stop: {commands!r}")
PY

echo "minimize-selftest: ok"
