#!/usr/bin/env bash
# Universal proofs and shared case replay for the peering model.
set -euo pipefail
cd "$(dirname "$0")"
export LEAN_PATH=.
lean --version
# Dependencies precede dependents: `Boundary` imports `Labels`.
for file in Basic Acl Document Store Admission Authority Merge Bounds Session Copy Spec Invariants Reachability History Liveness Abstract Check CheckBFS AclQuotient CheckAclBFS Represent Revocation Replay Fuzz Conformance Schema Labels Boundary Audit; do
    lean -DwarningAsError=true -o "$file.olean" -i "$file.ilean" "$file.lean"
done
if grep -RIn --include='*.lean' -E '(^|[^A-Za-z])sorry([^A-Za-z]|$)|^[[:space:]]*(axiom|constant)[[:space:]]' .; then
    echo "check.sh: sorry or new axiom found in model" >&2
    exit 1
fi
lean --run CheckMain.lean
lean --run Audit.lean
# The trace covers both the committed cases and the constructor corpus. The
# Rust oracle loads it and compares full canonical state after every command.
before_trace=$(sha256sum cases/trace.tsv)
PEERING_CASES="cases/authority.cases:cases/streams.cases:cases/records.cases:cases/conformance.cases" \
    PEERING_TRACE=cases/trace.tsv \
    lean --run ReplayMain.lean
after_trace=$(sha256sum cases/trace.tsv)
[ "$before_trace" = "$after_trace" ] || {
    echo "check.sh: cases/trace.tsv drifted; regenerate and commit it" >&2
    exit 1
}
lean --run ConformanceMain.lean
# Generated schema and model-only boundary checks. The generator is the source
# of truth; compare its output with the checked-in artifacts without relying on
# git tracking (a new branch may not have committed the generated files yet).
# Normalize the existing Rust file first so the baseline is the formatter's
# output, not whatever whitespace happened to be on disk.
rustfmt --edition 2021 ../../src/peering_schema.rs
before_schema=$(sha256sum ../../src/peering_schema.rs cases/schema.json)
before_labels=$(sha256sum cases/labels.tsv)
lean -DwarningAsError=true Schema.lean
rustfmt --edition 2021 ../../src/peering_schema.rs
after_schema=$(sha256sum ../../src/peering_schema.rs cases/schema.json)
[ "$before_schema" = "$after_schema" ] || {
    echo "check.sh: generated schema drifted; regenerate and commit ../../src/peering_schema.rs and cases/schema.json" >&2
    exit 1
}
lean --run BoundaryMain.lean
# Regenerate the label differential corpus from the model predicate.
lean --run LabelMain.lean > cases/labels.tsv
after_labels=$(sha256sum cases/labels.tsv)
[ "$before_labels" = "$after_labels" ] || {
    echo "check.sh: cases/labels.tsv drifted; regenerate and commit it" >&2
    exit 1
}
