#!/usr/bin/env bash
# Private Wine workload driver embedded by the shared replay runner.
# Never invoke directly: the owner supplies a pinned image and local relay.
set -Eeuo pipefail
set -m # Background clients must retain the normal SIGINT disposition.
umask 077
exec 9<&0
ulimit -f "$SWITCHBOARD_E2E_FILE_KIB"

: "${SWITCHBOARD_E2E_WORK:?}" "${SWITCHBOARD_E2E_RELAY:?}" "${SWITCHBOARD_E2E_IMAGE:?}"
: "${SWITCHBOARD_E2E_NETWORK:?}" "${SWITCHBOARD_E2E_NONCE:?}" "${SWITCHBOARD_E2E_ROOT:?}"
relay=$SWITCHBOARD_E2E_RELAY
root=$SWITCHBOARD_E2E_SOURCE_ROOT
for tool in docker jq timeout strace sha256sum stat mkfifo grep tr sleep find readlink awk curl python3; do
    command -v "$tool" >/dev/null || { printf 'Required host tool missing: %s\n' "$tool" >&2; exit 1; }
done
work=$SWITCHBOARD_E2E_WORK
export HOME="$work/home" XDG_DATA_HOME="$work/data" XDG_CONFIG_HOME="$work/config" XDG_RUNTIME_DIR="$work/runtime" TMPDIR="$work/tmp"
mkdir -p "$HOME" "$XDG_DATA_HOME" "$XDG_RUNTIME_DIR" "$TMPDIR"
nonce=$SWITCHBOARD_E2E_NONCE
label="swactor.e2e=$nonce"
member="swactor-e2e-${SWITCHBOARD_E2E_FIXTURE}-member"
volume="$member-state"
network=$SWITCHBOARD_E2E_NETWORK
member_name="wine-$nonce"
image=$SWITCHBOARD_E2E_IMAGE
binary="$work/bin/switchboard"
master_pid=0
session=0
serial=0
last_pid=0
last_cli=0
last_fd=0
member_created=0
finished=0
stage=preflight
declare -a writers=() client_traces=()
declare -A owned=()

fail() { printf 'FAIL [%s]: %s\nDiagnostics: %s\n' "$stage" "$*" "$work" >&2; exit 1; }
owned_resource() {
    # The independent owner consumes these fsync'd records even after SIGKILL.
    run python3 - "$SWITCHBOARD_E2E_ROOT/private/docker-ownership.jsonl" "$1" "$2" "$nonce" <<'PY'
import json, os, sys
with open(sys.argv[1], "a", encoding="utf-8") as f:
    f.write(json.dumps(dict(kind=sys.argv[2], id=sys.argv[3], label_key="swactor.e2e", nonce=sys.argv[4])) + "\n")
    f.flush()
    os.fsync(f.fileno())
PY
}
event() {
    printf '{"event":"%s","case":%s,"step":%s,"operator":"%s","session":%s}\n' "$1" "$case_id" "$step_id" "${operator_id:-}" "$session"
    IFS= read -r acknowledgement <&9 || fail 'independent evidence recorder closed'
    [[ $acknowledgement == committed ]] || fail 'evidence record was not committed'
}
cursor='[0,0]'
snapshot() {
    local url
    url=$(awk '/^Dashboard: http:/ {gsub(/\r/, ""); print $2; exit}' "$work/master-$master_launch.out")
    [[ $url == http://127.0.0.1:* || $url == http://localhost:* ]] || return 1
    run curl --noproxy '*' --fail --silent --max-time 2 "${url%/}/api/view/telemetry/live" > "$work/telemetry.json"
}
capture_cursor() {
    if (( master_pid )) && alive "$master_pid" && snapshot; then
        cursor=$(jq -c --arg id "$operator_id" '[.frames[] | select(.decoded_payload.node_id == $id)] | max_by([.stream.life,.position]) | [.stream.life // 0,.position // 0]' "$work/telemetry.json")
    fi
}
await_membership() {
    local wanted=$1 deadline=$((SECONDS + 45))
    while :; do
        if snapshot && jq -e --arg id "$operator_id" --arg peer "$member_id" --argjson before "$cursor" --argjson alive "$wanted" '
            [.frames[] | select(.decoded_payload.node_id == $id)] | max_by([.stream.life,.position]) |
            select([.stream.life,.position] > $before) |
            .decoded_payload.peers | any(.node_id == $peer and
                (if $alive then .membership == "alive" and .connected == true else .membership != "alive" end))
        ' "$work/telemetry.json" >/dev/null; then
            cp "$work/telemetry.json" "$work/telemetry-$case_id-$step_id-$SECONDS.json"
            capture_cursor
            return
        fi
        (( SECONDS < deadline )) || fail "fresh autonomous membership did not become $wanted"
        alive "$master_pid" || fail 'operator exited while observing membership'
        run sleep 0.05
    done
}
close_writers() {
    exec 9<&-
    local fd
    for fd in "${writers[@]}"; do eval "exec ${fd}>&-"; done
}
# Every external child closes every active FIFO writer, including Docker, probes,
# diagnostics, and the second/later clients. Only the parent owns these writers.
run() ( close_writers; exec "$@"; )
dock() { run timeout --foreground 120 docker "$@"; }
owned_volume() {
    local actual
    if actual=$(dock volume inspect -f '{{ index .Labels "swactor.e2e" }}' "$volume" 2>/dev/null); then
        [[ $actual == "$nonce" ]] || fail 'refusing unrelated existing volume'
    else
        owned_resource volume "$volume"
        dock volume create --label "$label" "$volume"
    fi
}
proc_stamp() {
    local line rest
    [[ -r /proc/$1/stat ]] || return 1
    IFS= read -r line < "/proc/$1/stat" || return 1
    rest=${line##*) }
    local -a fields
    read -r -a fields <<< "$rest"
    [[ ${fields[0]} != Z ]] || return 1
    printf '%s' "${fields[19]}"
}
remember() {
    local stamp
    stamp=$(proc_stamp "$1") || fail "child $1 disappeared before ownership was recorded"
    owned[$1]=$stamp
}
alive() {
    local stamp
    [[ ${owned[$1]+present} ]] || return 1
    stamp=$(proc_stamp "$1") && [[ $stamp == "${owned[$1]}" ]]
}
signal_owned() { alive "$2" && kill -s "$1" "$2"; }
close_input() {
    local fd=$1 item
    eval "exec ${fd}>&-"
    local -a remaining=()
    for item in "${writers[@]}"; do [[ $item == "$fd" ]] || remaining+=("$item"); done
    writers=("${remaining[@]}")
}
cleanup_docker() {
    local remaining=$((cleanup_deadline - SECONDS))
    (( remaining > 0 )) || return 124
    run timeout "$remaining" docker "$@"
}
cleanup() {
    local status=$? pid actual resource resources container_ids='' volume_ids='' pending cleanup_ok=true
    local cleanup_deadline=$((SECONDS + SWITCHBOARD_E2E_TEARDOWN_SECONDS))
    trap - EXIT ERR INT TERM HUP
    set +e
    close_writers
    writers=()
    for pid in "${!owned[@]}"; do signal_owned TERM "$pid"; done
    # A removal request can time out after Docker accepted it. Only successful
    # inspection proving absence settles cleanup, within one saved-plan budget.
    if resources=$(cleanup_docker ps -aq --no-trunc --filter "label=$label"); then
        container_ids=$resources
        for resource in $resources; do
            actual=$(cleanup_docker inspect -f '{{.Id}} {{ index .Config.Labels "swactor.e2e" }}' "$resource" 2>/dev/null)
            if [[ $actual == "$resource $nonce" ]]; then
                cleanup_docker logs "$resource" > "$work/member-$resource-final.log" 2>&1
                cleanup_docker inspect "$resource" > "$work/member-$resource-final.json" 2>&1
                # Let the node and wineserver finish before removing their mounts.
                # All teardown commands share the saved operation deadline.
                cleanup_docker stop --time 10 "$resource" >> "$work/cleanup.log" 2>&1
                cleanup_docker rm -f "$resource" >> "$work/cleanup.log" 2>&1
            else cleanup_ok=false; fi
        done
    else cleanup_ok=false; fi
    for pid in "${!owned[@]}"; do signal_owned KILL "$pid"; done
    # Do not let a fresh group reuse the network until all owned members are
    # absent. Failed listings are unknown, never an empty resource set.
    while :; do
        if ! resources=$(cleanup_docker ps -aq --no-trunc); then
            cleanup_ok=false; break
        fi
        pending=false
        for resource in $container_ids; do
            if [[ $'\n'$resources$'\n' == *$'\n'"$resource"$'\n'* ]]; then pending=true; fi
        done
        [[ $pending == true ]] || break
        if (( SECONDS >= cleanup_deadline )); then cleanup_ok=false; break; fi
        run sleep 0.1
    done
    if [[ $cleanup_ok == true ]]; then
        if resources=$(cleanup_docker volume ls -q --filter "label=$label"); then
            volume_ids=$resources
            for resource in $resources; do
                actual=$(cleanup_docker volume inspect -f '{{.Name}} {{ index .Labels "swactor.e2e" }}' "$resource" 2>/dev/null)
                if [[ $actual == "$resource $nonce" ]]; then
                    cleanup_docker volume rm "$resource" >> "$work/cleanup.log" 2>&1
                else cleanup_ok=false; fi
            done
        else cleanup_ok=false; fi
        while :; do
            if ! resources=$(cleanup_docker volume ls -q); then
                cleanup_ok=false; break
            fi
            pending=false
            for resource in $volume_ids; do
                if [[ $'\n'$resources$'\n' == *$'\n'"$resource"$'\n'* ]]; then pending=true; fi
            done
            [[ $pending == true ]] || break
            if (( SECONDS >= cleanup_deadline )); then cleanup_ok=false; break; fi
            run sleep 0.1
        done
    fi
    # Keep the workload verdict independent of lifecycle reconciliation.
    if (( ! finished && status == 0 )); then status=1; fi
    printf '{"workload_status":%s,"cleanup_ok":%s}\n' "$status" "$cleanup_ok" > "$work/helper-outcome.json"
    if [[ $cleanup_ok != true ]]; then
        printf 'FAIL [cleanup]: owned Docker resources not proven absent within saved operation budget\n' >&2
        (( status != 0 )) || status=1
    fi
    printf 'E2E diagnostics retained: %s\n' "$work" >&2
    exit "$status"
}
trap cleanup EXIT
trap 'printf "FAIL [%s] at line %s (status %s)\n" "$stage" "$LINENO" "$?" >&2' ERR
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

wait_exit() {
    local pid=$1 expected=$2 deadline=$((SECONDS + 30)) code
    while alive "$pid"; do
        (( SECONDS < deadline )) || fail "process $pid did not exit within 30 seconds"
        run sleep 0.02
    done
    if wait "$pid"; then code=0; else code=$?; fi
    unset 'owned[$pid]'
    case $expected in
        nonzero) (( code != 0 )) || fail "process $pid unexpectedly succeeded" ;;
        any) ;;
        *) (( code == expected )) || fail "process $pid exited $code, expected $expected" ;;
    esac
}
line_present() { run grep -Fqx -- "$2" "$1"; }
wait_line() {
    local file=$1 marker=$2 pid=${3:-0} deadline=$((SECONDS + 30))
    while ! line_present "$file" "$marker"; do
        (( SECONDS < deadline )) || fail "30-second marker timeout: $marker ($file)"
        if (( pid )) && ! alive "$pid"; then fail "client exited before marker $marker"; fi
        run sleep 0.02
    done
}
# PowerShell writes CRLF. Normalize only line endings for assertions, retaining raw files.
wait_output() {
    local marker=$1 stream=${2:-out} deadline=$((SECONDS + 30))
    while :; do
        run tr -d '\r' < "$work/session-$session.$stream" > "$work/session-$session.$stream.lines"
        line_present "$work/session-$session.$stream.lines" "$marker" && return
        (( SECONDS < deadline )) || fail "30-second $stream marker timeout: $marker"
        alive "$last_pid" || fail "client exited before $stream marker: $marker"
        run sleep 0.02
    done
}
start_master() {
    master_launch=$((master_launch + 1))
    ( close_writers; cd "$work"; exec "$binary" --state "$work/operator" --name "${node_name[0]:-operator-$nonce}" --dashboard-port 0 </dev/null ) \
        > "$work/master-$master_launch.out" 2> "$work/master-$master_launch.err" &
    cursor='[0,0]'
    master_pid=$!
    remember "$master_pid"
    wait_line "$work/master-$master_launch.out" 'Role: operator (public enrollment)' "$master_pid"
}
stop_master() { signal_owned TERM "$master_pid" || fail 'master is not alive'; wait_exit "$master_pid" 0; }
assert_member_label() {
    [[ $(dock inspect -f '{{ index .Config.Labels "swactor.e2e" }}' "$member") == "${label#*=}" ]] || fail 'member ownership label changed'
}
start_member() {
    [[ $(dock volume inspect -f '{{ index .Labels "swactor.e2e" }}' "$volume") == "$nonce" ]] || fail 'member volume ownership changed'
    if (( ! member_created )); then
        owned_resource container "$member"
        member_created=1
        dock create --init --name "$member" --label "$label" --network "$network" \
            --mount "type=volume,src=$volume,dst=/wine" \
            --mount "type=bind,src=$work/bin/bootstrap.json,dst=/opt/switchboard/bootstrap.json,readonly" \
            --mount "type=bind,src=$work/bin/switchboard.exe,dst=/opt/switchboard/switchboard.exe,readonly" \
            "$image" /opt/wine-stable/bin/wine /opt/switchboard/switchboard.exe \
            --state 'C:\ProgramData\Switchboard' --name "$member_name" --dashboard-port 0 \
            --shell "$SWITCHBOARD_E2E_SHELL" > "$work/member-create.log"
        member=$(cat "$work/member-create.log")
        [[ $member =~ ^[0-9a-f]{64}$ ]] || fail 'Docker did not return exact container ID'
        owned_resource container "$member"
    fi
    assert_member_label
    dock start "$member" >> "$work/member-start.log"
    local deadline=$((SECONDS + 90))
    while :; do
        dock logs "$member" > "$work/member.log" 2>&1
        [[ $(dock inspect -f '{{.State.Running}}' "$member") == true ]] || fail 'member stopped during startup'
        if run grep -q '^Node: ' "$work/member.log"; then
            member_id=$(run awk '/^Node: / { gsub(/\r/, ""); print $2; exit }' "$work/member.log")
            [[ $member_id =~ ^[0-9a-f]{64}$ ]] || fail "unexpected member ID: $member_id"
            return
        fi
        (( SECONDS < deadline )) || fail 'member did not announce its ID within 30 seconds'
        run sleep 0.1
    done
}
stop_member() { capture_cursor; assert_member_label; dock stop --time 10 "$member" >> "$work/member-stop.log"; }
member_key_hash() { assert_member_label; dock exec "$member" sha256sum /wine/drive_c/ProgramData/Switchboard/identity.key; }
assert_nodes() {
    alive "$master_pid" || fail 'master died with a client session'
    [[ $(dock inspect -f '{{.State.Running}}' "$member") == true ]] || fail 'member died with a client session'
}
start_client() {
    local target=$1 trace_mode=${2:-normal} deadline=$((SECONDS + 30)) children pid stamp
    serial=$((serial + 1)); session=$serial
    run mkfifo "$work/session-$session.in"
    local calls=socket,bind,connect,openat
    [[ $trace_mode == opening ]] && calls+=,read,write,readv,writev,recvfrom,sendto,recvmsg,sendmsg
    ( close_writers; cd "$work"; exec strace -f -qq -xx -s 128 -e "trace=$calls" \
        -o "$work/session-$session.trace" "$binary" connect "$target" < "$work/session-$session.in" ) \
        > "$work/session-$session.out" 2> "$work/session-$session.err" &
    last_pid=$!
    remember "$last_pid"
    # Open after launching the client. O_RDWR avoids an unbounded open if exec fails;
    # this descriptor is never inherited, and closing it delivers real FIFO EOF.
    exec {last_fd}<>"$work/session-$session.in"
    writers+=("$last_fd")
    client_traces+=("$work/session-$session.trace")
    last_cli=0
    while (( ! last_cli )); do
        if [[ -r /proc/$last_pid/task/$last_pid/children ]]; then
            read -r children < "/proc/$last_pid/task/$last_pid/children" || true
            for pid in $children; do
                if [[ $(run readlink "/proc/$pid/exe" 2>/dev/null || true) == "$binary" ]] \
                    && stamp=$(proc_stamp "$pid"); then
                    owned[$pid]=$stamp
                    last_cli=$pid
                    break
                fi
            done
        fi
        (( SECONDS < deadline )) || fail 'strace did not launch the separate CLI process'
        # A discovery error can exit before /proc sampling. The caller still
        # collects its status/output; there is no surviving CLI to signal.
        alive "$last_pid" || return 0
        (( last_cli )) || run sleep 0.005
    done
}
send() { printf '%s\n' "$1" >&"$last_fd"; }
finish_client() {
    local expected=$1
    close_input "$last_fd"
    wait_exit "$last_pid" "$expected"
    unset 'owned[$last_cli]'
}
ready_session() {
    start_client "${1:-$member_name}"
    send "[Console]::Out.WriteLine('READY_${nonce}_${session}')"
    wait_output "READY_${nonce}_${session}"
}
short_session() {
    ready_session "${1:-$member_name}"
    send 'exit 0'
    finish_client 0
}
# Membership is observed before command traffic; startup banners are not readiness.
await_enrollment() {
    await_membership true
    # A command is issued only after autonomous fresh telemetry converges.
    start_client "$member_name"
    send "[Console]::Out.WriteLine('ENROLLED_$nonce'); exit 0"
    finish_client 0
    tr -d '\r' < "$work/session-$session.out" > "$work/session-$session.out.lines"
    line_present "$work/session-$session.out.lines" "ENROLLED_$nonce" || fail 'enrolled member did not execute command'
}
record_shell() {
    send "[Console]::Out.WriteLine(('IDENT_${nonce}_${session}|' + \$PID + '|' + (Get-Process -Id \$PID).StartTime.ToUniversalTime().Ticks))"
    local deadline=$((SECONDS + 30)) line
    while :; do
        line=$(run tr -d '\r' < "$work/session-$session.out" | run grep -E "^IDENT_${nonce}_${session}\\|[0-9]+\\|[0-9]+$" || true)
        if [[ -n $line ]]; then
            IFS='|' read -r _ shell_pid shell_start <<< "$line"
            return
        fi
        (( SECONDS < deadline )) || fail 'no Windows process identity received'
        alive "$last_pid" || fail 'client died before process identity'
        run sleep 0.02
    done
}
assert_shell_gone() {
    local old_pid=$1 old_start=$2
    ready_session
    send "\$watch = [Diagnostics.Stopwatch]::StartNew(); do { \$old = Get-Process -Id $old_pid -ErrorAction SilentlyContinue; \$gone = \$null -eq \$old -or \$old.StartTime.ToUniversalTime().Ticks -ne ${old_start}L; if (-not \$gone) { Start-Sleep -Milliseconds 20 } } while (-not \$gone -and \$watch.Elapsed.TotalSeconds -lt 25); if (\$gone) { [Console]::Out.WriteLine('GONE_${nonce}_${session}') } else { [Console]::Out.WriteLine('ORPHAN_${nonce}_${session}'); exit 91 }"
    wait_output "GONE_${nonce}_${session}"
    send 'exit 0'
    finish_client 0
    assert_nodes
}
# Inspect only the owned container, without launching an observer PowerShell.
# Linux PID plus /proc start ticks provides independent evidence for opening cleanup.
# CoreCLR renames the main Linux thread to "ConsoleHost mai"; comm is not an
# executable identity. Wine retains the Windows image path in argv[0].
shell_snapshot() {
    assert_member_label
    dock exec "$member" sh -c '
        for p in /proc/[0-9]*; do
            [ -r "$p/cmdline" ] || continue
            image=$(tr "\\000" "\\n" < "$p/cmdline" | head -n 1)
            case "$image" in *\\pwsh.exe|*\\pwsh.exe\ *|*/pwsh.exe|*/pwsh.exe\ *)
                IFS= read -r s < "$p/stat" || continue
                s=${s##*) }; set -- $s; shift 19
                printf "%s:%s\n" "${p##*/}" "$1"
            esac
        done'
}
assert_no_shells() {
    local deadline=$((SECONDS + 30)) empty_since=-1 snapshot
    while :; do
        snapshot=$(shell_snapshot)
        printf '%s\n' "$snapshot" >> "$work/shell-snapshots.log"
        if [[ -z $snapshot ]]; then
            (( empty_since >= 0 )) || empty_since=$SECONDS
            (( SECONDS - empty_since >= 1 )) && return
        else
            empty_since=-1
        fi
        (( SECONDS < deadline )) || fail "orphan PowerShell processes: $snapshot"
        run sleep 0.05
    done
}
original_key="$root/.config/switchboard/identity.key"
key_fingerprint() {
    if [[ -e $original_key ]]; then
        run sha256sum "$original_key"
        run stat -c '%a:%u:%g' "$original_key"
    else
        printf 'absent\n'
    fi
}
original_fingerprint=$(key_fingerprint)
run mkdir -p "$work/bin" "$XDG_DATA_HOME"
operator_id=$(run "$binary" identity --state "$work/operator")
[[ $operator_id =~ ^[0-9a-f]{64}$ ]] || fail 'identity command did not return a full public ID'
operator_fingerprint=$(run sha256sum "$work/operator/identity.key")
run jq -n --arg relay "$relay" --arg operator "$operator_id" \
    '{relay_url: $relay, operator_public_key: $operator}' > "$work/bin/bootstrap.json"
dock image inspect "$image" > "$work/image.json"
owned_resource volume "$volume"
owned_volume > "$work/volume-create.log"
owned_resource volume "$volume"
master_launch=0

fixed_scenarios() {
stage='1: member-first startup and public enrollment'
start_member
original_member_id=$member_id
original_member_hash=$(member_key_hash)
start_master
await_enrollment
[[ $(member_key_hash) == "$original_member_hash" ]] || fail 'member identity changed when operator appeared'

stage='1: operator-first startup'
stop_member
stop_master
start_master
start_member
await_enrollment
[[ $member_id == "$original_member_id" && $(member_key_hash) == "$original_member_hash" ]] || fail 'member identity changed across startup orders'

stage='2: persistent variable, directory and process'
ready_session
[[ -n $(shell_snapshot) ]] || fail 'container process inspection cannot see the known live PowerShell'
send "\$global:swactorProof = 'VALUE_$nonce'; \$proofDir = Join-Path \$env:TEMP 'swactor-$nonce'; New-Item -ItemType Directory -Path \$proofDir -Force | Out-Null; Set-Location \$proofDir; [Console]::Out.WriteLine(('STATE1_$nonce|' + \$global:swactorProof + '|' + (Get-Location).Path + '|' + \$PID))"
deadline=$((SECONDS + 30))
state_line=
while [[ -z $state_line ]]; do
    state_line=$(run tr -d '\r' < "$work/session-$session.out" | run grep -E "^STATE1_$nonce\\|VALUE_$nonce\\|.+\\|[0-9]+$" || true)
    (( SECONDS < deadline )) || fail 'first persistent state marker timed out'
    [[ -n $state_line ]] || run sleep 0.02
done
IFS='|' read -r _ proof_value proof_path proof_pid <<< "$state_line"
[[ $proof_path == *"\\swactor-$nonce" ]] || fail "unexpected proof directory: $proof_path"
send "[Console]::Out.WriteLine(('STATE2_$nonce|' + \$global:swactorProof + '|' + (Get-Location).Path + '|' + \$PID))"
wait_output "STATE2_$nonce|$proof_value|$proof_path|$proof_pid"

stage='3: genuine Windows PowerShell facts and multiline input'
send "[Console]::Out.WriteLine(('FACTS_$nonce|' + \$IsWindows + '|' + \$PSVersionTable.PSVersion.ToString() + '|' + [System.Runtime.InteropServices.RuntimeInformation]::FrameworkDescription + '|' + [System.Diagnostics.Process]::GetCurrentProcess().MainModule.FileName))"
deadline=$((SECONDS + 30))
while :; do
    run tr -d '\r' < "$work/session-$session.out" > "$work/facts.lines"
    run grep -Eq "^FACTS_$nonce\\|True\\|7\\.6\\.6\\|\\.NET 10[^|]*\\|.*\\\\pwsh\\.exe$" "$work/facts.lines" && break
    (( SECONDS < deadline )) || fail 'Windows/7.6.6/.NET 10/pwsh.exe facts did not match'
    run sleep 0.02
done
send "if (\$true) {"
send "  Write-Output 'MULTILINE_$nonce'"
send '}'
send ''
wait_output "MULTILINE_$nonce"

stage='4: separate streams and actual PowerShell pipeline'
send "[Console]::Out.WriteLine('OUT_$nonce'); [Console]::Error.WriteLine('ERR_$nonce')"
wait_output "OUT_$nonce"
wait_output "ERR_$nonce" err
send 'Write-Output $global:swactorProof'
wait_output "VALUE_$nonce"
send "Write-Error 'NONTERMINATING_$nonce'"
send "Write-Output 'AFTER_ERROR_$nonce'"
wait_output "AFTER_ERROR_$nonce"
run grep -Fq "NONTERMINATING_$nonce" "$work/session-$session.err" || fail 'Write-Error was not delivered on stderr'
run grep -Fq "ERR_$nonce" "$work/session-$session.out" && fail 'stderr leaked into stdout'
run grep -Fq "OUT_$nonce" "$work/session-$session.err" && fail 'stdout leaked into stderr'

stage='5: exit 23, fresh session, full public ID'
send 'exit 23'
finish_client 23
assert_nodes
for target in "$member_name" "$original_member_id"; do
    ready_session "$target"
    send "if (\$null -eq (Get-Variable swactorProof -Scope Global -ErrorAction SilentlyContinue)) { Write-Output 'FRESH_${nonce}_${session}' } else { exit 92 }"
    wait_output "FRESH_${nonce}_${session}"
    send 'exit 0'
    finish_client 0
done

stage='6: unterminated final command and empty EOF'
ready_session
printf "Write-Output 'EOF_$nonce'" >&"$last_fd"
finish_client 0
run tr -d '\r' < "$work/session-$session.out" > "$work/eof.lines"
line_present "$work/eof.lines" "EOF_$nonce" || fail 'unterminated final command was lost'
start_client "$member_name"
finish_client 0
short_session

stage='7: SIGINT and abrupt CLI death clean exact Windows process identities'
for death in INT KILL; do
    ready_session
    record_shell
    old_pid=$shell_pid old_start=$shell_start
    send "Write-Output 'SLEEP_${nonce}_${session}'; Start-Sleep -Seconds 120"
    wait_output "SLEEP_${nonce}_${session}"
    signal_owned "$death" "$last_cli" || fail "cannot signal CLI with $death"
    finish_client nonzero
    assert_shell_gone "$old_pid" "$old_start"
done

stage='8: disconnect during opening, before Ready'
assert_no_shells
start_client "$original_member_id" opening
# Observe the actual full Open target being written to IPC, not a timer or banner.
hex_id=
for ((i=0; i<${#original_member_id}; i++)); do
    printf -v byte '\\x%02x' "'${original_member_id:i:1}"
    hex_id+=$byte
done
deadline=$((SECONDS + 30))
while ! run grep -F "\"$hex_id\"" "$work/session-$session.trace" | run grep -Eq '(write|writev|sendto|sendmsg)\(.* = 64$'; do
    (( SECONDS < deadline )) || fail 'did not observe startup Open being written'
    alive "$last_cli" || fail 'startup CLI exited before Open'
    run sleep 0.005
done
signal_owned STOP "$last_cli" || fail 'cannot hold opening client'
if run grep -Eq '(read|readv|recvfrom|recvmsg)\([^"]*"\\x03' "$work/session-$session.trace"; then
    fail 'opening cancellation missed its window: Ready was already read'
fi
signal_owned KILL "$last_cli" || fail 'cannot cancel opening client'
finish_client nonzero
short_session
assert_no_shells

stage='8: blocked input cancellation and local Ping watchdog'
ready_session
record_shell
old_pid=$shell_pid old_start=$shell_start
send "Write-Output 'BLOCKED_${nonce}_${session}'; Start-Sleep -Seconds 120"
wait_output "BLOCKED_${nonce}_${session}"
[[ -n $(shell_snapshot) ]] || fail 'process snapshot cannot see the known live PowerShell'
( close_writers; exec timeout --foreground 30 bash -c '
    exec > "$1"
    printf -v chunk "%16380s" " "
    count=0
    while :; do
        printf "#%s\n" "$chunk"
        count=$((count + 1))
        printf "%s\n" "$count" > "$2"
    done
' bash "$work/session-$session.in" "$work/flood-progress" ) > "$work/flood.out" 2> "$work/flood.err" &
flood_pid=$!
remember "$flood_pid"
# timeout is the owner; its sole Bash child is the FIFO writer.
deadline=$((SECONDS + 30))
flood_child=0
while :; do
    read -r children < "/proc/$flood_pid/task/$flood_pid/children" || true
    for pid in $children; do
        [[ ${owned[$pid]+present} ]] || remember "$pid"
        if [[ -r /proc/$pid/wchan ]]; then
            read -r channel < "/proc/$pid/wchan" || true
            if [[ $channel == pipe_write || $channel == anon_pipe_write ]]; then flood_child=$pid; break; fi
        fi
    done
    (( flood_child )) && break
    (( SECONDS < deadline )) || fail 'input never became demonstrably backpressured'
    alive "$flood_pid" || fail 'input producer exited before backpressure'
    run sleep 0.02
done
remember "$flood_child"
# Observe the producer's progress counter and kernel wait state together. A full
# FIFO alone is not evidence that remote input stopped draining.
blocked_since=$SECONDS
last_progress=
while :; do
    progress=
    [[ ! -r $work/flood-progress ]] || read -r progress < "$work/flood-progress" || true
    read -r channel < "/proc/$flood_child/wchan" || true
    printf '%s pid=%s birth=%s progress=%s wchan=%s\n' "$SECONDS" "$flood_child" "${owned[$flood_child]}" "$progress" "$channel" >> "$work/backpressure.log"
    if [[ ( $channel != pipe_write && $channel != anon_pipe_write ) || $progress != "$last_progress" || -z $progress ]]; then
        blocked_since=$SECONDS
        last_progress=$progress
    elif (( SECONDS - blocked_since >= 2 )); then
        break
    fi
    (( SECONDS < deadline )) || fail 'input did not remain backpressured'
    alive "$flood_child" || fail 'input producer died before cancellation'
    run sleep 0.02
done
close_input "$last_fd"
signal_owned KILL "$last_cli" || fail 'cannot kill backpressured CLI'
wait_exit "$last_pid" nonzero
unset 'owned[$last_cli]'
wait_exit "$flood_pid" nonzero
unset 'owned[$flood_child]'
assert_shell_gone "$old_pid" "$old_start"
assert_no_shells

stage='9: fresh non-operator authorization rejection'
event authority
assert_nodes

stage='10: graceful master restart retains key and cleans remote child'
ready_session
record_shell
old_pid=$shell_pid old_start=$shell_start
send "Write-Output 'MASTER_STOP_$nonce'; Start-Sleep -Seconds 120"
wait_output "MASTER_STOP_$nonce"
stop_master
finish_client nonzero
start_master
await_enrollment
[[ $(run sha256sum "$work/operator/identity.key") == "$operator_fingerprint" ]] || fail 'test operator key changed on restart'
assert_shell_gone "$old_pid" "$old_start"

stage='10: member restart retains volume and public ID'
ready_session
send "Write-Output 'MEMBER_STOP_$nonce'; Start-Sleep -Seconds 120"
wait_output "MEMBER_STOP_$nonce"
stop_member
finish_client nonzero
start_member
await_enrollment
[[ $member_id == "$original_member_id" && $(member_key_hash) == "$original_member_hash" ]] || fail 'restarted member did not retain its original identity'
short_session "$original_member_id"
assert_no_shells

stage='11: fixture isolation and lightweight CLI syscall evidence'
dock inspect "$member" > "$work/member-isolation.json"
run jq -e --arg volume "$volume" --arg public "$work/bin/bootstrap.json" '
    .[0] | .HostConfig.NetworkMode == env.SWITCHBOARD_E2E_NETWORK
    and ((.HostConfig.PortBindings // {}) | length == 0)
    and ((.NetworkSettings.Ports // {}) | to_entries | all(.value == null or .value == []))
    and (.Config.Tty == false) and (.Config.OpenStdin == false)
    and (.Mounts | length == 3)
    and (.Mounts | any(.Type == "volume" and .Name == $volume and .Destination == "/wine"))
    and (.Mounts | any(.Type == "bind" and .Source == $public and .Destination == "/opt/switchboard/bootstrap.json" and .RW == false))
    and (.Mounts | any(.Type == "bind" and .Destination == "/opt/switchboard/switchboard.exe" and .RW == false))
' "$work/member-isolation.json" >/dev/null || fail 'Docker network/mount isolation assertion failed'
[[ $(key_fingerprint) == "$original_fingerprint" ]] || fail 'original operator key fingerprint or permissions changed'
[[ $(run sha256sum "$work/operator/identity.key") == "$operator_fingerprint" ]] || fail 'test operator identity changed'
[[ ! -e $XDG_DATA_HOME/switchboard/identity.key ]] || fail 'connect created a default node identity'
[[ $(run find "$work" -name identity.key -type f) == "$work/operator/identity.key" ]] || fail 'an unexpected host fixture identity was created'
for trace in "${client_traces[@]}"; do
    [[ -s $trace ]] || fail "missing CLI syscall evidence: $trace"
    if run grep -Eq 'socket\(AF_(INET|INET6)|bind\(' "$trace"; then fail "CLI bound an endpoint or created an IP socket: $trace"; fi
    # -xx renders path strings as hex. identity.key must never be opened by connect.
    if run grep -Fq '\x69\x64\x65\x6e\x74\x69\x74\x79\x2e\x6b\x65\x79' "$trace"; then fail "CLI accessed an identity key: $trace"; fi
    run grep -Fq 'socket(AF_UNIX' "$trace" || fail "CLI did not use private local IPC: $trace"
done
assert_nodes
}

# Logical IDs are stable replay IDs. OS process IDs never select a resource
# until remember/alive has established its birth identity.
declare -A node_member=() node_volume=() node_name=() node_public=() node_created=()
declare -A session_pid=() session_cli=() session_fd=() session_log=() session_node=() session_observed=()
current_node=1
save_node() {
    node_member[$current_node]=$member node_volume[$current_node]=$volume
    node_name[$current_node]=$member_name node_public[$current_node]=${member_id:-}
    node_created[$current_node]=$member_created
}
select_node() {
    save_node
    current_node=$1
    member=${node_member[$1]:-swactor-e2e-${SWITCHBOARD_E2E_FIXTURE}-member-$1}
    volume=${node_volume[$1]:-$member-state}
    member_name=${node_name[$1]:-node-$1}
    member_id=${node_public[$1]:-}
    member_created=${node_created[$1]:-0}
}
select_session() {
    local sid=$1
    [[ ${session_pid[$sid]+present} ]] || fail "unknown session $sid"
    last_pid=${session_pid[$sid]} last_cli=${session_cli[$sid]}
    last_fd=${session_fd[$sid]} session=${session_log[$sid]}
    select_node "${session_node[$sid]}"
}
close_session_input() {
    if [[ ${session_fd[$1]} != 0 ]]; then close_input "${session_fd[$1]}"; session_fd[$1]=0; fi
}
typed_action() {
    local action=$1 kind node sid target name code stream marker
    kind=$(jq -r .action.kind <<< "$action")
    node=$(jq -r '.action.node // 0' <<< "$action")
    sid=$(jq -r '.action.session // 0' <<< "$action")
    case "$kind" in
        start)
            capture_cursor
            if (( node == 0 )); then start_master; else
                select_node "$node"
                if (( ! member_created )); then
                    owned_resource volume "$volume"
                    owned_volume > "$work/volume-$node-create.log"
                fi
                start_member; save_node
            fi ;;
        stop)
            capture_cursor
            if (( node == 0 )); then
                if [[ $(jq -r .action.abrupt <<< "$action") == true ]]; then signal_owned KILL "$master_pid"; wait_exit "$master_pid" nonzero; else stop_master; fi
            else
                select_node "$node"; assert_member_label
                if [[ $(jq -r .action.abrupt <<< "$action") == true ]]; then dock kill "$member" > "$work/kill-$node.log"; else stop_member; fi
            fi ;;
        pause|resume)
            capture_cursor
            if (( node == 0 )); then
                if [[ $kind == pause ]]; then signal_owned STOP "$master_pid"; else signal_owned CONT "$master_pid"; fi
            else
                select_node "$node"; assert_member_label
                if [[ $kind == pause ]]; then dock pause "$member"; else dock unpause "$member"; fi > "$work/pause-$node.log"
            fi ;;
        membership)
            select_node "$node"; await_membership "$(jq -r .action.alive <<< "$action")" ;;
        open)
            select_node "$node"
            target=$(jq -r '.action.selector.value // empty' <<< "$action")
            [[ $(jq -r .action.selector.kind <<< "$action") != public-id ]] || target=$member_id
            start_client "$target"
            session_pid[$sid]=$last_pid session_cli[$sid]=$last_cli session_fd[$sid]=$last_fd
            session_log[$sid]=$session session_node[$sid]=$node ;;
        send)
            select_session "$sid"
            # Byte chunks are the saved program's exact boundaries, not a line
            # oriented printf that would append or normalize input.
            run python3 - "$work/recipe-$case_id-$step_id.ps1" "$(jq -r .action.chunk <<< "$action")" 1 >&"$last_fd" <<'PY'
import os, sys
data = open(sys.argv[1], 'rb').read()
fd, chunk = int(sys.argv[3]), int(sys.argv[2])
for position in range(0, len(data), chunk):
    view = memoryview(data)[position:position+chunk]
    while view:
        view = view[os.write(fd, view):]
PY
            ;;
        observe)
            select_session "$sid"
            stream=$(jq -r .action.stream <<< "$action")
            marker=$(jq -r .action.marker <<< "$action")
            if [[ $stream == stderr ]]; then wait_output "$marker" err; else wait_output "$marker"; fi
            session_observed[$sid]=1
            for peer in "${!session_observed[@]}"; do
                alive "${session_pid[$peer]}" || fail "observed overlapping session $peer exited early"
            done ;;
        eof) select_session "$sid"; close_session_input "$sid" ;;
        expect)
            select_session "$sid"; close_session_input "$sid"
            code=$(jq -r .action.code <<< "$action")
            wait_exit "$last_pid" "$code"; unset 'owned[$last_cli]'
            unset 'session_observed[$sid]'
            event expect ;;
        cancel)
            select_session "$sid"
            if [[ $(jq -r .action.abrupt <<< "$action") == true ]]; then signal_owned KILL "$last_cli"; else signal_owned INT "$last_cli"; fi
            close_session_input "$sid"; wait_exit "$last_pid" nonzero; unset 'owned[$last_cli]' 'session_observed[$sid]' ;;
        remote-gone)
            select_session "$sid"; assert_no_shells ;;
        forget)
            name=$(jq -r .action.name <<< "$action")
            run "$binary" forget-name "$name" > "$work/forget-$case_id-$step_id.out" 2> "$work/forget-$case_id-$step_id.err" ;;
        rename)
            name=$(jq -r .action.name <<< "$action")
            if (( node == 0 )); then node_name[0]=$name; else
                select_node "$node"
                if (( member_created )); then assert_member_label; dock rm "$member" > "$work/rename-$node.log"; fi
                member_created=0; member_name=$name
                member="swactor-e2e-${SWITCHBOARD_E2E_FIXTURE}-member-$node-$case_id-$step_id"
                save_node
            fi ;;
        replace-identity)
            select_node "$node"
            if (( member_created )); then assert_member_label; dock rm "$member" > "$work/replace-$node.log"; fi
            if actual=$(dock volume inspect -f '{{ index .Labels "swactor.e2e" }}' "$volume" 2>/dev/null); then
                [[ $actual == "$nonce" ]] || fail 'volume ownership changed'
                dock volume rm "$volume" >> "$work/replace-$node.log"
            fi
            owned_volume >> "$work/replace-$node.log"
            member_created=0; member_id=
            member="swactor-e2e-${SWITCHBOARD_E2E_FIXTURE}-member-$node-$case_id-$step_id"
            save_node ;;
        fixed)
            [[ $(jq -r .action.scenario <<< "$action") == power-shell ]] || fail 'unsupported fixed scenario in Wine driver'
            fixed_scenarios ;;
        *) fail "unsupported Wine action: $kind" ;;
    esac
}

while IFS= read -r case_program; do
    case_id=$(jq -r .id <<< "$case_program")
    while IFS=$'\t' read -r node name; do
        [[ ${node_name[$node]+present} ]] || node_name[$node]=$name
    done < <(jq -r '.nodes[] | [.id,.name] | @tsv' <<< "$case_program")
    # The first fixture volume was made before any workload. Its logical name
    # follows the plan, not an incidental Wine container name.
    member_name=${node_name[$current_node]:-$member_name}
    while IFS= read -r action; do
        step_id=$(jq -r .id <<< "$action")
        stage="case-$case_id-step-$step_id"
        event intent
        typed_action "$action"
        event complete
    done < <(jq -c '.steps[]' <<< "$case_program")
    save_node
    live_nodes=()
    if (( master_pid )) && alive "$master_pid"; then live_nodes+=(0); fi
    for node in "${!node_created[@]}"; do
        if [[ ${node_created[$node]} == 1 ]]; then
            select_node "$node"; assert_member_label
            if [[ $(dock inspect -f '{{.State.Running}}' "$member") == true ]]; then live_nodes+=("$node"); fi
        fi
    done
    actual_nodes=$(printf '%s\n' "${live_nodes[@]}" | jq -s 'sort')
    expected_nodes=$(jq -c '.baseline_nodes | sort' <<< "$case_program")
    [[ $(jq -c . <<< "$actual_nodes") == "$expected_nodes" ]] || fail "retained node baseline: $actual_nodes != $expected_nodes"
    live_sessions=()
    for sid in "${!session_pid[@]}"; do alive "${session_pid[$sid]}" && live_sessions+=("$sid"); done
    actual_sessions=$(printf '%s\n' "${live_sessions[@]}" | jq -s 'sort')
    expected_sessions=$(jq -c '.retained_sessions | sort' <<< "$case_program")
    [[ $(jq -c . <<< "$actual_sessions") == "$expected_sessions" ]] || fail "retained session baseline: $actual_sessions != $expected_sessions"
    event case-complete
done < <(jq -c '.cases[]' "$work/program.json")
finished=1
