#!/bin/bash
# Docker must keep Wine alive after the node exits so wineserver can save the
# persistent prefix registry. Killing PID 1 early loses boot-driver registration.
set -u

child=
interrupted=0
stop() {
    interrupted=1
    if [[ -n $child ]]; then
        kill -INT "$child" 2>/dev/null || true
    fi
}
trap stop INT TERM

# Explicit stdin inheritance prevents Bash from replacing background stdin.
"$@" <&0 &
child=$!
if (( interrupted )); then stop; fi
while :; do
    interrupted=0
    wait "$child"
    status=$?
    (( interrupted )) || break
done

# The node has finished. Shut down its private Wine runtime rather than waiting
# for background Windows services to become idle; wineserver saves the registry.
trap '' INT TERM
"$WINESERVER" -k
"$WINESERVER" -w || exit "$?"
exit "$status"
