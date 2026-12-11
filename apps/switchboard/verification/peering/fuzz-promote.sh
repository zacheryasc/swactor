#!/usr/bin/env bash
# Promote a libFuzzer artifact into the committed regression corpus and replay
# it once. Usage: fuzz-promote.sh <target> <artifact>
set -euo pipefail
cd "$(dirname "$0")/../../.."
if [ "$#" -ne 2 ]; then
    echo "usage: $0 <target> <artifact>" >&2
    exit 2
fi
target=$1
artifact=$2
dest="apps/switchboard/verification/peering/cases/libfuzzer/$target"
mkdir -p "$dest"
name=$(sha256sum "$artifact" | cut -c1-16)
cp "$artifact" "$dest/$name"
echo "fuzz-promote: $artifact -> $dest/$name"
cargo fuzz run --fuzz-dir apps/switchboard/fuzz "$target" "$dest/$name" -- -runs=1
