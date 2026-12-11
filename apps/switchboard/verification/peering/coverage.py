#!/usr/bin/env python3
"""Render per-lane peering conformance coverage and enforce a baseline.

The aggregate table is the union of every lane. The lane matrix is produced by
separate `cargo llvm-cov` runs, so it answers "which evidence reaches this
surface" without pretending that lane percentages add up. Coverage is
realization evidence, never a correctness proof.
"""

import argparse
import json
import sys
from pathlib import Path

# suffix -> (description, kind)
TARGETS = {
    "apps/switchboard/src/access.rs": ("ACL load, bounds, grant/revoke/drop", "modeled"),
    "apps/switchboard/src/admin.rs": ("local admin protocol", "modeled"),
    "apps/switchboard/src/bootstrap.rs": ("bootstrap validation and seeds", "modeled"),
    "apps/switchboard/src/remote_shell.rs": ("shell/copy dispatch gates", "modeled"),
    "apps/switchboard/src/file_copy.rs": ("copy admission and publication", "modeled"),
    "apps/switchboard/src/telemetry_access.rs": ("telemetry connection gate", "modeled"),
    "apps/switchboard/src/machine/server.rs": ("machine connection gate", "in-process"),
    "crates/distribution/src/peer_record.rs": ("record verify/merge/self insert", "modeled"),
    "crates/distribution/src/peer_record_actor.rs": ("snapshot/announce bounds", "modeled"),
    "apps/switchboard/src/peer_store.rs": ("cache load and deterministic excess drop", "modeled"),
}

LANE_ORDER = ["languages", "bin-unit", "lib", "oracle", "generated", "distribution"]
REGRESSION_PP = 0.5
ACL_REGRESSION_PP = 0.001

# The ACL gate is exactly this scope. Machine/shell containment and peer-record
# gaps are deliberately outside it; their coverage stays in the aggregate report
# but does not block the ACL gate.
ACL_SCOPE = {
    "apps/switchboard/src/access.rs": "ACL load, validation, commit, and watcher",
    "apps/switchboard/src/admin.rs": "local ACL admin protocol",
    "apps/switchboard/src/bootstrap.rs": "bootstrap seed validation",
}


def parse_lines(value):
    if isinstance(value, int):
        return value, value
    text = str(value)
    if "-" in text:
        start, end = text.split("-", 1)
        return int(start), int(end)
    line = int(text)
    return line, line


def load_classification(path):
    data = load_json(path)
    files = {}
    for suffix, rows in data.get("files", {}).items():
        parsed = []
        for row in rows:
            start, end = parse_lines(row["lines"])
            parsed.append(
                {
                    "start": start,
                    "end": end,
                    "class": row["class"],
                    "reason": row["reason"],
                }
            )
        files[suffix] = parsed
    return files


def classify_acl_uncovered(by_suffix, classification):
    """Map every uncovered ACL line to its declared class.

    Returns (classified rows, unclassified per file, stale rows). A classified
    row names the covered line range and the class; unclassified lines and
    stale rows that no longer match the report are gate failures.
    """
    rows = []
    unclassified = {}
    stale = []
    for suffix in ACL_SCOPE:
        entry = by_suffix.get(suffix)
        if entry is None:
            unclassified[suffix] = ["missing report"]
            continue
        declared = classification.get(suffix, [])
        uncovered = set()
        for start, end in uncovered_ranges(entry):
            uncovered.update(range(start, end + 1))
        missing = [
            line
            for line in sorted(uncovered)
            if not any(row["start"] <= line <= row["end"] for row in declared)
        ]
        if missing:
            unclassified[suffix] = [
                f"{a}-{b}" if a != b else str(a)
                for a, b in _collapse(missing)
            ]
        for row in declared:
            if any(row["start"] <= line <= row["end"] for line in uncovered):
                rows.append((suffix, row))
            else:
                stale.append((suffix, row))
    return rows, unclassified, stale


def _collapse(lines):
    ranges = []
    for line in sorted(lines):
        if ranges and line == ranges[-1][1] + 1:
            ranges[-1] = (ranges[-1][0], line)
        else:
            ranges.append((line, line))
    return ranges


def metrics(entry):
    summary = entry.get("summary", {})
    lines = summary.get("lines", {})
    branches = summary.get("branches", {})
    regions = summary.get("regions", {})
    functions = summary.get("functions", {})
    return {
        "line": lines.get("percent", 0.0),
        "line_covered": lines.get("covered", 0),
        "line_total": lines.get("count", 0),
        "region": regions.get("percent", 0.0),
        "branch": branches.get("percent", 0.0),
        "function": functions.get("percent", 0.0),
    }


def index_files(data):
    files = data.get("data", [{}])[0].get("files", [])
    by_suffix = {}
    for entry in files:
        name = entry.get("filename", "")
        for suffix in TARGETS:
            if name.endswith(suffix):
                by_suffix[suffix] = entry
    return by_suffix


def uncovered_ranges(file_entry):
    lines = set()
    for segment in file_entry.get("segments", []):
        try:
            line, _col, count, has_count = segment[:4]
        except Exception:
            continue
        if has_count and count == 0 and line > 0:
            lines.add(line)
    ranges = []
    for line in sorted(lines):
        if ranges and line == ranges[-1][1] + 1:
            ranges[-1] = (ranges[-1][0], line)
        else:
            ranges.append((line, line))
    return ranges


def load_json(path):
    with open(path) as handle:
        return json.load(handle)


def lane_reports(values):
    reports = {}
    for value in values:
        if "=" not in value:
            raise SystemExit(f"coverage.py: lane must be NAME=PATH, got {value!r}")
        name, path = value.split("=", 1)
        reports[name] = index_files(load_json(path))
    return reports


def current_baseline(by_suffix):
    baseline = {"schema": 1, "files": {}}
    for suffix, (_description, kind) in TARGETS.items():
        if kind != "modeled":
            continue
        entry = by_suffix.get(suffix)
        if not entry:
            continue
        value = metrics(entry)
        baseline["files"][suffix] = {
            "line": round(value["line"], 3),
            "branch": round(value["branch"], 3),
        }
    return baseline


def delta_cell(current, previous):
    if previous is None:
        return "—"
    change = current - previous
    return f"{change:+.1f}"


def display(value):
    if value is None:
        return "—"
    if isinstance(value, bool):
        return "yes" if value else "no"
    return str(value)


def oracle_section(path):
    lines = [
        "",
        "## Oracle surface (model-oracle conformance)",
        "",
        "This is model-oracle conformance over the declared corpus, not a",
        "mechanized Rust-to-Lean refinement proof. `oracle-metrics.sh --check`",
        "enforces every row marked `target` or `ratchet`; the nightly job",
        "enforces the `nightly` mutation row. `pending` rows are target work and",
        "are not claimed as met.",
        "",
    ]
    if not path or not Path(path).exists():
        lines += [
            "Oracle metrics were not generated; run `oracle-metrics.sh --write`.",
            "",
        ]
        return lines
    try:
        report = json.loads(Path(path).read_text())
    except json.JSONDecodeError:
        lines += ["Oracle metrics are not valid JSON.", ""]
        return lines
    status_label = {
        "met": "met",
        "ratchet": "ratchet",
        "pending": "not gated",
        "external": "external",
        "failed": "FAILED",
        "regressed": "REGRESSED",
        "unavailable": "unavailable",
        "unbaselined": "unbaselined",
        "nightly_gate": "nightly gate",
    }
    lines += [
        "| Metric | Current | Target | Gate | Status |",
        "|---|---:|---:|---|---|",
    ]
    for row in report.get("rows", []):
        status = row.get("status")
        if row.get("gate") == "nightly" and status == "pending":
            status = "nightly_gate"
        lines.append(
            f"| {row.get('label', row.get('id', '?'))} "
            f"| {display(row.get('current'))} "
            f"| {display(row.get('target'))} "
            f"| {row.get('gate', '?')} "
            f"| {status_label.get(status, status or '?')} |"
        )
    lines.append("")
    return lines


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--lane", action="append", default=[], metavar="NAME=PATH")
    parser.add_argument("--baseline")
    parser.add_argument("--oracle-metrics")
    parser.add_argument(
        "--acl-classification",
        default=str(Path(__file__).with_name("acl-uncovered.json")),
    )
    parser.add_argument("--check", action="store_true")
    parser.add_argument(
        "--acl-only",
        action="store_true",
        help="check only ACL scope; ignore machine/shell/peer-record gaps",
    )
    parser.add_argument("--write-baseline", action="store_true")
    args = parser.parse_args()

    by_suffix = index_files(load_json(args.report))
    lanes = lane_reports(args.lane)

    lines = [
        "# Peering Verification Coverage",
        "",
        "Generated by `apps/switchboard/verification/peering/coverage.sh` from",
        "`cargo llvm-cov`. The aggregate table merges every lane; the lane matrix",
        "shows each lane's own report. Coverage is realization evidence, never a",
        "correctness proof.",
        "",
        "The end-to-end ACL gate is `acl-ci.sh`; `coverage.sh --check` enforces",
        "the strict ACL line/branch ratchet and the ACL uncovered classification",
        "below.",
        "",
        "## Aggregate (all lanes)",
        "",
        "| Surface | Kind | Lines | Regions | Branches | Functions |",
        "|---|---|---|---|---|---|",
    ]
    for suffix, (description, kind) in TARGETS.items():
        entry = by_suffix.get(suffix)
        if not entry:
            lines.append(f"| `{suffix}` ({description}) | {kind} | missing | missing | missing | missing |")
            continue
        value = metrics(entry)
        lines.append(
            f"| `{suffix}` | {kind} | {value['line']:.1f}% "
            f"({value['line_covered']}/{value['line_total']}) | {value['region']:.1f}% | "
            f"{value['branch']:.1f}% | {value['function']:.1f}% |"
        )

    lines += ["", "## Per-lane coverage (line % / branch %)", ""]
    header = "| Surface | " + " | ".join(LANE_ORDER) + " |"
    rule = "|---|" + "---|" * len(LANE_ORDER)
    lines += [header, rule]
    for suffix in TARGETS:
        cells = []
        for lane in LANE_ORDER:
            entry = lanes.get(lane, {}).get(suffix)
            if not entry:
                cells.append("—")
                continue
            value = metrics(entry)
            cells.append(f"{value['line']:.1f}/{value['branch']:.1f}")
        lines.append(f"| `{suffix}` | " + " | ".join(cells) + " |")
    lines += [
        "",
        "Lane definitions:",
        "",
        "- `languages`: `cargo test --bin switchboard -- fuzz_ir::` — the seeded",
        "  peering/admin/store/component languages and their generated cases.",
        "- `bin-unit`: binary unit tests other than the fuzz languages.",
        "- `lib`: library unit tests (`access`, `session`, machine helpers).",
        "- `oracle`: `tests/peering_oracle.rs` — the shared Lean oracle cases.",
        "- `generated`: `tests/peering_generated.rs` — the generated corpus.",
        "- `distribution`: `distribution --lib` — record and actor helper tests.",
        "",
        "## Uncovered line ranges (aggregate)",
        "",
    ]
    for suffix in TARGETS:
        entry = by_suffix.get(suffix)
        if not entry:
            lines.append(f"- `{suffix}`: no profile (unclassified)")
            continue
        ranges = uncovered_ranges(entry)
        if not ranges:
            lines.append(f"- `{suffix}`: none")
            continue
        rendered = ", ".join(f"{a}-{b}" if a != b else str(a) for a, b in ranges)
        lines.append(f"- `{suffix}`: {rendered}")

    classification = {}
    classification_error = None
    try:
        classification = load_classification(args.acl_classification)
    except FileNotFoundError:
        classification_error = f"missing classification {args.acl_classification}"
    except (KeyError, ValueError, json.JSONDecodeError) as error:
        classification_error = f"invalid classification {args.acl_classification}: {error}"
    acl_rows, acl_unclassified, acl_stale = classify_acl_uncovered(
        by_suffix, classification
    )

    lines += [
        "",
        "## ACL uncovered classification",
        "",
        "Scope: `access.rs`, local ACL admin, and bootstrap seed validation.",
        "Machine/shell containment and peer-record gaps are outside the ACL gate.",
        "Every uncovered ACL line must be classified as `unreachable`,",
        "`test-only`, or `gap`; `coverage.py --check` fails on unclassified lines.",
        "",
        "| Surface | Lines | Class | Reason |",
        "|---|---|---|---|",
    ]
    for suffix, row in acl_rows:
        rendered = (
            str(row["start"])
            if row["start"] == row["end"]
            else f"{row['start']}-{row['end']}"
        )
        lines.append(
            f"| `{suffix}` | {rendered} | {row['class']} | {row['reason']} |"
        )
    if classification_error:
        lines.append(f"| — | — | unclassified | {classification_error} |")
    if acl_unclassified:
        lines += ["", "Unclassified ACL uncovered lines (gate failure):", ""]
        for suffix, ranges in acl_unclassified.items():
            lines.append(f"- `{suffix}`: {', '.join(ranges)}")
    else:
        lines += ["", "Unclassified ACL uncovered lines: none."]
    if acl_stale:
        lines += ["", "Stale classification rows (gate failure):", ""]
        for suffix, row in acl_stale:
            rendered = (
                str(row["start"])
                if row["start"] == row["end"]
                else f"{row['start']}-{row['end']}"
            )
            lines.append(f"- `{suffix}`: {rendered} ({row['class']})")

    baseline = None
    if args.baseline:
        try:
            baseline = load_json(args.baseline)
        except FileNotFoundError:
            baseline = None
        if baseline is not None:
            lines += ["", "## Baseline delta", "", "| Surface | Lines | Branches |", "|---|---|---|"]
            for suffix, (_description, kind) in TARGETS.items():
                if kind != "modeled":
                    continue
                entry = by_suffix.get(suffix)
                if not entry:
                    continue
                value = metrics(entry)
                previous = baseline.get("files", {}).get(suffix)
                line_delta = delta_cell(value["line"], None if previous is None else previous.get("line"))
                branch_delta = delta_cell(value["branch"], None if previous is None else previous.get("branch"))
                lines.append(f"| `{suffix}` | {line_delta} | {branch_delta} |")

    lines += oracle_section(args.oracle_metrics)

    lines += [
        "",
        "## Adapter and oracle matrix",
        "",
        "| Model action | Evidence |",
        "|---|---|",
        "| `grant` / `revoke` / `drop` | `peering_oracle` authority cases; ACL unit tests; `admin` language |",
        "| `connect` / `openStream` / `startStream` | `peering_oracle` stream cases; production `Authority` accept/stream leases; request, dispatch, and target gates |",
        "| `startSession` / `effectSession` / `cancelSession` | `peering_oracle` session cases; production shell session leases; shell-only session gate |",
        "| `gossip` / `snapshot` / `announce` / `resign` | record unit tests; record oracle cases; fuzz corpus |",
        "| `restart` / `aclChange` | ACL restart, cache reload, and revocation tests |",
        "| `nameRemember` / `nameForget` | names fuzz language; non-authority frame models |",
        "| real `Access` authority trace | `peering_trace`; `trace-report.json`; zero mismatches gated |",
        "| production lifecycle trace | `peering_trace` drives `Authority` transitions, replays through `ReplayMain.lean`; `lifecycle_mismatches` gated |",
        "| exact record map | `peering_record_map`; `MapDiffMain.lean`; zero mismatches gated |",
        "| bounded core equivalence | `peering_core`; `CoreTable.lean`; `core-report.json`; zero mismatches gated |",
        "",
        "## Classification",
        "",
        "- `modeled`: part of the peering authority contract and ratcheted.",
        "- `in-process`: machine accept/deny/error harness; the supervised-VM test remains ignored.",
        "- `test-only`: OS service, process containment, or platform branches unavailable to this test target.",
        "- `unreachable`: rejection paths guarded by an earlier validation in the same function.",
        "",
        "## Known gaps",
        "",
        "- `machine/server.rs` accept/dispatch loop is exercised by the",
        "  in-process machine-feature unit harness (accept, deny, malformed,",
        "  wrong-member); the supervised-VM test remains ignored (G4 bounded).",
        "- `remote_shell.rs` OS containment branches are test-only on this host;",
        "  `PLATFORM.md` states the Linux-only containment boundary (G10).",
        "- `peer_record_actor.rs` runtime paths are exercised by the live",
        "  `records_actor` campaign (snapshot, announce, flood, resign).",
        "",
    ]

    with open(args.out, "w") as handle:
        handle.write("\n".join(lines) + "\n")

    current = current_baseline(by_suffix)
    if args.write_baseline:
        assert args.baseline, "--write-baseline requires --baseline"
        with open(args.baseline, "w") as handle:
            json.dump(current, handle, indent=2, sort_keys=True)
            handle.write("\n")
        print(f"coverage.py: wrote baseline {args.baseline}")
    if args.check:
        if args.baseline is None:
            print("coverage.py: --check requires an existing baseline", file=sys.stderr)
            return 2
        if baseline is None:
            print(f"coverage.py: baseline {args.baseline} is missing", file=sys.stderr)
            return 2
        failures = []
        if not args.acl_only:
            for suffix, (_description, kind) in TARGETS.items():
                if kind != "modeled":
                    continue
                previous = baseline.get("files", {}).get(suffix)
                entry = by_suffix.get(suffix)
                if previous is None or entry is None:
                    continue
                value = metrics(entry)
                for metric in ("line", "branch"):
                    change = value[metric] - previous.get(metric, 0.0)
                    if change < -REGRESSION_PP:
                        failures.append(
                            f"{suffix} {metric} {value[metric]:.1f}% "
                            f"({change:+.1f}pp vs {previous.get(metric):.1f}%)"
                        )
        # ACL ratchets are strict: the regenerated baseline is the floor for
        # both line and branch coverage in every ACL-scope file.
        for suffix in ACL_SCOPE:
            previous = baseline.get("files", {}).get(suffix)
            entry = by_suffix.get(suffix)
            if previous is None:
                failures.append(f"{suffix} has no ACL baseline entry")
                continue
            if entry is None:
                failures.append(f"{suffix} is missing from the aggregate report")
                continue
            value = metrics(entry)
            for metric in ("line", "branch"):
                change = value[metric] - previous.get(metric, 0.0)
                if change < -ACL_REGRESSION_PP:
                    failures.append(
                        f"{suffix} ACL {metric} {value[metric]:.1f}% "
                        f"({change:+.1f}pp vs {previous.get(metric):.1f}%)"
                    )
        if classification_error:
            failures.append(classification_error)
        if acl_unclassified:
            for suffix, ranges in acl_unclassified.items():
                failures.append(
                    f"{suffix} has unclassified uncovered lines: {', '.join(ranges)}"
                )
        for suffix, row in acl_stale:
            rendered = (
                str(row["start"])
                if row["start"] == row["end"]
                else f"{row['start']}-{row['end']}"
            )
            failures.append(
                f"{suffix} has a stale classification row at {rendered}"
            )
        if failures:
            for failure in failures:
                print(f"coverage.py: gate: {failure}", file=sys.stderr)
            return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
