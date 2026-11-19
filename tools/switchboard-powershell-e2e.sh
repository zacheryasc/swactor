#!/usr/bin/env bash
# Compatibility entrypoint; all workload/evidence/cleanup lives in the shared runner.
set -Eeuo pipefail
umask 077
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
runner=${SWITCHBOARD_E2E_RUNNER:-$root/target/debug/switchboard-e2e-fuzz}
binary=$root/target/debug/switchboard
windows_binary=$root/target/x86_64-pc-windows-gnu/debug/switchboard.exe
image=switchboard-terminal-wine:local
artifacts=
while (( $# )); do
    case $1 in
        --binary) binary=${2:?missing binary}; shift 2 ;;
        --windows-binary) windows_binary=${2:?missing Windows binary}; shift 2 ;;
        --image) image=${2:?missing image}; shift 2 ;;
        --artifacts) artifacts=${2:?missing artifact directory}; shift 2 ;;
        *) printf 'Usage: %s [--binary PATH] [--windows-binary PATH] [--image ID] [--artifacts NEW_DIRECTORY]\nNo external relay is used.\n' "$0" >&2; exit 2 ;;
    esac
done
[[ -x $runner ]] || { printf 'Build switchboard-e2e-fuzz before running this gate.\n' >&2; exit 2; }
if [[ -z $artifacts ]]; then
    parent=$(mktemp -d "${TMPDIR:-/tmp}/switchboard-powershell-e2e.XXXXXXXX")
    artifacts=$parent/artifacts
    plan=$parent/plan.json
else
    plan=${artifacts}.plan.json
fi
"$runner" plan --profile regression --lane wine --seed 123 --steps 1 --out "$plan"
exec "$runner" run --plan "$plan" --binary "$binary" --windows-binary "$windows_binary" --image "$image" --artifacts "$artifacts"
