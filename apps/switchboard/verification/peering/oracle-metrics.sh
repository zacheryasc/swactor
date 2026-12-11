#!/usr/bin/env bash
# Oracle-surface metrics. Target and ratchet rows are enforced; nightly rows
# are enforced with --nightly; pending rows are reported but not claimed.
set -euo pipefail
cd "$(dirname "$0")"
exec python3 oracle_metrics.py "$@"
