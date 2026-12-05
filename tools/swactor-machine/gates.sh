#!/usr/bin/env bash
# Machine correctness lanes. Never starts a live-device qualification.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."

usage() {
    printf 'usage: bash tools/swactor-machine/gates.sh {portable|linux|transport|l08-components|p06-service|browser|durability|report}\n' >&2
    exit 2
}
[[ $# == 1 ]] || usage
lane=$1
case $lane in portable|linux|transport|l08-components|p06-service|browser|durability|report) ;; *) usage ;; esac
need() {
    command -v "$1" >/dev/null || { printf 'BLOCKED: missing %s\n' "$1" >&2; exit 2; }
}
need jq
need python3
manifest=tools/swactor-machine/coverage-v1.json
# Validation and row emission must consume the same bytes; a second open of the
# path could certify a replacement that was never checked. Snapshot it once.
source=$(mktemp "${TMPDIR:-/tmp}/swactor-coverage.XXXXXX")
trap 'rm -f -- "$source"' EXIT
if ! cat -- "$manifest" >"$source"; then
    printf 'FAIL: cannot read coverage manifest: %s\n' "$manifest" >&2
    exit 1
fi
# A JSON object with duplicate keys is ambiguous: jq keeps the last value, so a
# case could publish a status other than the one written first. Python's bare
# json also accepts the non-JSON constants NaN/Infinity; reject those too.
if ! python3 - "$source" <<'PY'
import json, sys
class Invalid(ValueError):
    pass
def unique(pairs):
    keys = [key for key, _ in pairs]
    seen = set()
    for key in keys:
        if key in seen:
            raise Invalid(f"duplicate object key {key!r}")
        seen.add(key)
    return dict(pairs)
def constant(name):
    raise Invalid(f"non-JSON constant {name}")
try:
    with open(sys.argv[1], encoding="utf-8") as stream:
        json.load(stream, object_pairs_hook=unique, parse_constant=constant)
except Exception as error:
    print(error, file=sys.stderr)
    sys.exit(1)
PY
then
    printf 'FAIL: invalid coverage manifest (duplicate key, non-JSON constant or malformed JSON): %s\n' "$manifest" >&2
    exit 1
fi
# Emit the validated document so report output and status never reopen the path.
if ! snapshot=$(jq -ce -s '
    def ids($family; $last): [range(1; $last + 1) | ($family + ("0" + tostring)[-2:])];
    def nonblank: type == "string" and test("\\S") and (test("[\\r\\n\\t]") | not);
    def references: type == "array" and length > 0 and all(.[]; nonblank);
    def valid: length == 1 and (.[0] | . as $manifest |
    [range(1; 11) | "I" + tostring] as $invariant_ids |
    .version == 1 and
    # A v1 case or sensitivity list is an array; a keyed object must not print rows.
    (.cases | type == "array") and
    (.sensitivity | type == "array") and
    (.fixtures | type == "object" and
        all(.[]; type == "object" and (.entry | nonblank) and (.combination | nonblank))) and
    [.cases[].id] == (ids("M";15) + ids("D";10) + ids("L";12) + ids("W";9) + ids("P";8) + ids("U";6)) and
    ([.sensitivity[].id] == ["sibling", "readiness", "late-ready", "release", "discard", "drain",
        "pinned-operator", "exec-sequence", "control-reserve"]) and
    all(.sensitivity[];
        (.status == "PASS" or .status == "FAIL" or .status == "BLOCKED" or .status == "NOT RUN") and
        (.evidence | nonblank)) and
    all(.cases[];
        (.status == "PASS" or .status == "FAIL" or .status == "BLOCKED" or .status == "NOT RUN") and
        ([.invariants, .production, .checks, .fixtures, .evidence] | all(references)) and
        all(.invariants[]; IN($invariant_ids[])) and
        (.required | nonblank) and
        (.observed | type == "string") and
        (if .status == "PASS" then .gap == "" and (.observed | nonblank)
         else .gap | nonblank end) and
        all(.fixtures[]; . as $fixture | $manifest.fixtures | has($fixture))));
    select(valid) | .[0]
' "$source"); then
    printf 'FAIL: invalid or incomplete coverage manifest: %s\n' "$manifest" >&2
    exit 1
fi

if [[ $lane == report ]]; then
    jq -r '.cases[] | [.id, .status, .observed, .gap] | @tsv' <<<"$snapshot"
    jq -r '.sensitivity[] | "Sensitivity \(.id): \(.status) — \(.evidence)"' <<<"$snapshot" >&2
    jq -e 'all(.cases[], .sensitivity[]; .status == "PASS")' <<<"$snapshot" >/dev/null
    exit
fi

export SWACTOR_MACHINE_EVIDENCE_DIR=${SWACTOR_MACHINE_EVIDENCE_DIR:-${XDG_STATE_HOME:-$HOME/.local/state}/swactor-machine/evidence}

# The machine and browser lanes predeclare multi-second native deadlines. Their
# raw disks need 832 MiB (plus 768 MiB for the second browser pool), and the
# default backing has missed those deadlines on slower storage. Pin the
# qualified tmpfs backing when it fits; otherwise say so instead of quietly
# changing a budget. No deadline is widened here.
pin_tmpfs_disks() {
    [[ -z ${SYSTEMD_VM_DISK_DIR:-} ]] || return 0
    local free_kib
    free_kib=$(df -Pk /dev/shm 2>/dev/null | awk 'NR == 2 { print $4 }')
    if [[ ${free_kib:-0} -ge $((2 * 1024 * 1024)) ]]; then
        export SYSTEMD_VM_DISK_DIR=/dev/shm
        printf 'Disks: /dev/shm (%s KiB free)\n' "$free_kib"
    else
        printf 'WARNING: /dev/shm has %s KiB free; using default disk backing, which may exceed the predeclared native deadlines\n' "${free_kib:-0}" >&2
    fi
}

l08_components() {
    need cargo
    need timeout
    timeout -k 5s 120s cargo nextest run --locked -p swactor-process --lib \
        -E 'test(randomized_pipe_bytes_exceed_bound_and_exit_only_after_drain)' --no-tests fail
    timeout -k 5s 120s cargo nextest run --locked -p swactor-machine --lib \
        -E 'test(staging_prioritizes_control_only_at_frame_boundaries)' --no-tests fail
}

# P07: an accepted Exec sequence has one start and one terminal. A replayed
# active command must be rejected without preempting the original terminal.
p07_active_replay() {
    need cargo
    need timeout
    timeout -k 5s 120s cargo nextest run --locked -p swactor-machine --lib \
        -E 'test(p07_active_replay_does_not_preempt_original_terminal)' --no-tests fail
}

printf 'Machine lane: %s (full-family qualification: gates.sh report)\n' "$lane"
case $lane in
    portable)
        need cargo
        need node
        need timeout
        timeout -k 5s 120s cargo nextest run --locked -p swactor-machine \
            --test model_contract --test protocol_contract --no-tests fail
        timeout -k 5s 120s cargo nextest run --locked -p switchboard --features machine \
            --lib -E 'test(machine::wire::tests)' --no-tests fail
        p07_active_replay
        # P02 lists this decoder against the portable fixture; keep the browser
        # framing/malformed-terminal checks in this entry point.
        node --test apps/switchboard/src/resources_exec.test.mjs
        # Run the full Linux SQLite/process and seeded conformance suite as a
        # non-root guest process. A sensitivity filter must not narrow this gate.
        env -u WORKSPACE_VM_STORE_FILTER WORKSPACE_VM_CONTRACT=store bash tools/swactor-machine/workspace-vm.sh
        ;;
    linux)
        l08_components
        WORKSPACE_VM_CONTRACT=all bash tools/swactor-machine/workspace-vm.sh
        SYSTEMD_VM_CONTRACT=member bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m04 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m05 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m08 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m08b bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m08c bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m08d bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m08f bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=w05 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m08e bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m09 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m09c bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m09d bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m09e bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m09f bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m09g bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m09h bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m09i bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d02 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d02c bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d02d bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d02e bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d03 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d03c bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d03d bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d03e bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d03f bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d03g bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d03h bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d03i bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d03j bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d05 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m12 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=m07 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=l11 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=l11-exec-gated bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=p07-split-ready bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d06 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=w07 bash tools/swactor-machine/systemd-vm.sh
        SYSTEMD_VM_CONTRACT=d10 bash tools/swactor-machine/systemd-vm.sh
        ;;
    transport)
        need node
        need cargo
        need timeout
        timeout -k 5s 120s cargo nextest run --locked -p dashboard --lib \
            -E 'test(header_deadline_closes_incomplete_request_and_shutdown_drains_accepted_response) | test(full_listener_refuses_new_http_connections_and_reclaims_a_slot)' --no-tests fail
        timeout -k 5s 120s cargo nextest run --locked -p switchboard --features machine --lib \
            -E 'test(browser_auth::tests::expired_session_rejects_machine_requests_over_loopback_http)' --no-tests fail
        l08_components
        p07_active_replay
        pin_tmpfs_disks
        node --test apps/switchboard/src/resources_exec.test.mjs
        WORKSPACE_VM_CONTRACT=launch bash tools/swactor-machine/workspace-vm.sh
        SYSTEMD_VM_CONTRACT=machine-transport bash tools/swactor-machine/systemd-vm.sh
        ;;
    l08-components)
        l08_components
        ;;
    p06-service)
        TMPDIR=${TMPDIR:-/dev/shm} WORKSPACE_VM_CONTRACT=p06 bash tools/swactor-machine/workspace-vm.sh
        ;;
    browser)
        pin_tmpfs_disks
        SYSTEMD_VM_CONTRACT=resources-browser bash tools/swactor-machine/systemd-vm.sh
        ;;
    durability)
        SYSTEMD_VM_CONTRACT=d09 bash tools/swactor-machine/systemd-vm.sh
        ;;
esac
