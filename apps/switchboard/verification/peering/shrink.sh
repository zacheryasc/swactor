#!/usr/bin/env bash
# Minimal failing-case shrinker. See shrink.py.
set -euo pipefail
cd "$(dirname "$0")"
exec python3 shrink.py "$@"
