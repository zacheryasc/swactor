#!/usr/bin/env bash
set -euo pipefail
[[ $# == 2 ]] || { echo 'usage: bash package.sh BOOTSTRAP.json OUTPUT.zip' >&2; exit 2; }
bootstrap=$(realpath -e -- "$1")
output=$(realpath -m -- "$2")
cd "$(git -C "$(dirname -- "$0")" rev-parse --show-toplevel)"
[[ -z $(git status --porcelain) ]] || { echo 'Build from a clean release checkout' >&2; exit 1; }
revision=$(git rev-parse HEAD)
target=x86_64-pc-windows-gnu
cargo switchboard-dist --target "$target"
binary=${CARGO_TARGET_DIR:-target}/$target/switchboard-dist/switchboard.exe
stage=$(mktemp -d -- "$(dirname -- "$output")/.switchboard.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
git archive --format=tar.gz --prefix="swactor-$revision/" "$revision" > "$stage/switchboard-source.tar.gz"
python3 - "$bootstrap" "$binary" "$stage" "$output" <<'PY'
from pathlib import Path
import os
import sys
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile

bootstrap, binary, stage, output = map(Path, sys.argv[1:])
assets = Path('apps/switchboard/windows')
archive = stage / 'release.zip'
with ZipFile(archive, 'x', ZIP_DEFLATED, compresslevel=9) as bundle:
    bundle.write(binary, 'switchboard.exe')
    bundle.write(bootstrap, 'bootstrap.json')
    bundle.write('LICENSE', 'LICENSE.txt')
    bundle.write(stage / 'switchboard-source.tar.gz', 'switchboard-source.tar.gz', ZIP_STORED)
    for name in ('Install Switchboard.cmd', 'Uninstall Switchboard.cmd', 'READ ME.txt'):
        text = (assets / name).read_text(encoding='ascii')
        bundle.writestr(name, text.replace('\n', '\r\n').encode('ascii'))
os.replace(archive, output)
PY
sha256sum -- "$output"
