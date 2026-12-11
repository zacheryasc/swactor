#!/usr/bin/env bash
# Critical-function mutation gate. Reports the per-target and aggregate score,
# and fails if any mutant survives in an authority decision function.
#
# Environment:
#   MUTANTS_JOBS      parallel cargo jobs (default: 2)
#   MUTANTS_TARGET    run one target: records, access, authority, acl (access+authority)
#   MUTANTS_TIMEOUT   per-mutant cargo timeout, seconds (default: 180)
set -euo pipefail
cd "$(dirname "$0")"
root=$(cd ../../../.. && pwd)
cd "$root"
export TMPDIR="${TMPDIR:-/tmp}"
mkdir -p "$TMPDIR"

jobs=${MUTANTS_JOBS:-2}
timeout_secs=${MUTANTS_TIMEOUT:-180}
out_root=target/mutants
mkdir -p "$out_root"
summary="$out_root/summary.txt"
: >"$summary"
total_caught=0
total_missed=0
total_timeout=0

run_target() {
    local name=$1 package=$2 file=$3 filter=$4
    shift 4
    local out="$out_root/$name"
    local mutant_rc=0
    rm -rf "$out"
    echo "mutants: $name"
    PROPTEST_CASES="${PROPTEST_CASES:-1}" cargo mutants \
        -p "$package" \
        -f "$file" \
        -F "$filter" \
        -o "$out" \
        --no-times \
        --gitignore true \
        --copy-vcs true \
        --exclude-re 'replace > with (==|>=) in PeerRecord::verify' \
        --jobs "$jobs" \
        --timeout "$timeout_secs" \
        -- "$@" >"$out.log" 2>&1 || mutant_rc=$?
    if (( mutant_rc != 0 )); then
        echo "mutants: $name failed or was interrupted (cargo-mutants exit $mutant_rc; see $out.log)" >&2
        return 1
    fi
    local dir="$out/mutants.out"
    if [[ ! -d "$dir" ]]; then
        echo "mutants: $name produced no report (cargo-mutants failed; see $out.log)" >&2
        return 1
    fi
    local caught missed timed_out unviable
    caught=$(grep -c . "$dir/caught.txt" 2>/dev/null || true)
    missed=$(grep -c . "$dir/missed.txt" 2>/dev/null || true)
    timed_out=$(grep -c . "$dir/timeout.txt" 2>/dev/null || true)
    unviable=$(grep -c . "$dir/unviable.txt" 2>/dev/null || true)
    caught=${caught:-0}; missed=${missed:-0}; timed_out=${timed_out:-0}; unviable=${unviable:-0}
    total_caught=$((total_caught + caught))
    total_missed=$((total_missed + missed))
    total_timeout=$((total_timeout + timed_out))
    local total=$((caught + missed + timed_out))
    if (( total == 0 )); then
        echo "mutants: $name tested no mutants (see $out.log)" >&2
        return 1
    fi
    local score
    score=$(awk -v c="$caught" -v t="$total" 'BEGIN { if (t == 0) printf "0.00"; else printf "%.2f", 100 * c / t }')
    printf '%-12s caught=%-4s missed=%-4s timeout=%-4s unviable=%-4s score=%s%%\n' \
        "$name" "$caught" "$missed" "$timed_out" "$unviable" "$score" | tee -a "$summary"
    if (( missed + timed_out > 0 )); then
        echo "mutants: $name has surviving mutants" >&2
        if [[ -s "$dir/missed.txt" ]]; then
            sed 's/^/  MISSED  /' "$dir/missed.txt" >&2
        fi
        if [[ -s "$dir/timeout.txt" ]]; then
            sed 's/^/  TIMEOUT /' "$dir/timeout.txt" >&2
        fi
        return 1
    fi
}

status=0
only=${MUTANTS_TARGET:-all}

if [[ "$only" == "all" || "$only" == "records" ]]; then
    run_target records distribution \
        crates/distribution/src/peer_record.rs \
        'PeerRecord::verify|PeerRecord::wins_over|PeerRecordStore::merge|PeerRecordStore::insert_local' \
        --lib peer_record || status=1
fi

if [[ "$only" == "all" || "$only" == "access" || "$only" == "acl" ]]; then
    run_target access switchboard \
        apps/switchboard/src/access.rs \
        'State::allows|State::is_admitted|State::authorized_for|Access::allows|Access::authorize_connection|Access::is_admitted|Access::load|Access::state_from_document|Access::grant|Access::revoke|Access::drop_peer|validate_label|watch_revocation' \
        --lib access:: -- \
        --skip runtime_peer_and_blocked_bounds_are_enforced \
        --skip commit_crash_child || status=1
fi

if [[ "$only" == "all" || "$only" == "authority" || "$only" == "acl" ]]; then
    run_target authority switchboard \
        apps/switchboard/src/authority.rs \
        'connection_allowed|stream_allowed|session_allowed|effect_allowed|control_allowed|revocation_decision|Lifecycle::(open_connection|close_peer|connect|disconnect|acl_change|open_stream|start_stream|cancel_stream|begin_session|effect_session|control_session|cancel_session)' \
        --lib --test peering_oracle --test peering_trace -- \
        --skip runtime_peer_and_blocked_bounds_are_enforced \
        --skip commit_crash_child || status=1
fi

echo "mutants: summary"
cat "$summary"
report_dir="$root/apps/switchboard/verification/peering/coverage"
if (( status != 0 )); then
    rm -f "$report_dir/mutation-report.json"
    echo "mutants: critical-function survival is non-zero or a target did not complete" >&2
    exit 1
fi
mkdir -p "$report_dir"
mutation_total=$((total_caught + total_missed + total_timeout))
mutation_score=$(awk -v c="$total_caught" -v t="$mutation_total" 'BEGIN { if (t == 0) printf "0.00"; else printf "%.2f", 100 * c / t }')
printf '{"killed":%d,"survived":%d,"timeout":%d,"score":%s}\n' \
    "$total_caught" "$((total_missed + total_timeout))" "$total_timeout" "$mutation_score" \
    >"$report_dir/mutation-report.json"
echo "mutants: zero critical-function survival"
