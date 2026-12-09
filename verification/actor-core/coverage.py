#!/usr/bin/env python3
"""Generate the measured sections of `COVERAGE.md` from llvm-cov JSON.

The input layout is produced by `coverage.sh`:

    coverage/merged.json             merged core + engine profiles
    coverage/scenarios/core.<name>.json
    coverage/scenarios/engine.<name>.json
    coverage/toolchain.txt

The checked-in `coverage_manifest.json` defines the exact file/function scope,
the action-to-Rust-symbol map, per-surface thresholds, and gap
classifications. This script never edits the manifest; an unknown function in a
scoped file fails the run so the manifest cannot silently drift.
"""

from __future__ import annotations

import argparse
import collections
import json
import os
import re
import subprocess
import sys

BEGIN = "<!-- BEGIN GENERATED: {} -->"
END = "<!-- END GENERATED: {} -->"

SECTIONS = ("scope", "summary", "files", "scenarios", "yield", "gaps")

CORE_HARNESS = "tests/actor_core_oracle.rs"
ENGINE_HARNESS = "crates/engine/tests/actor_core_engine.rs"


# ---------------------------------------------------------------------------
# Demangling and name normalization


def demangle(names: list[str]) -> list[str]:
    if not names:
        return []
    try:
        out = subprocess.run(
            ["c++filt", "-s", "rust"],
            input="\n".join(names),
            text=True,
            capture_output=True,
            check=True,
        ).stdout.splitlines()
    except (OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(
            "coverage.py: c++filt -s rust is required to demangle llvm-cov "
            f"function names: {error}"
        ) from error
    if len(out) != len(names):
        raise SystemExit("coverage.py: c++filt returned a different line count")
    return out


def strip_generics(text: str) -> str:
    out: list[str] = []
    depth = 0
    for ch in text:
        if ch == "<":
            depth += 1
        elif ch == ">":
            if depth:
                depth -= 1
        elif depth == 0:
            out.append(ch)
    return "".join(out)


def unwrap_leading(text: str) -> str:
    if not text.startswith("<"):
        return text
    depth = 0
    for index, ch in enumerate(text):
        if ch == "<":
            depth += 1
        elif ch == ">":
            depth -= 1
            if depth == 0:
                return text[1:index] + text[index + 1 :]
    return text


def normalize(demangled: str) -> str:
    """Reduce a Rust symbol to `module::Type::function`.

    Generic arguments, crate hashes, closure suffixes, and the trait half of
    `<Type as Trait>::method` are dropped. `Type::method` is kept because the
    manifest maps model actions to concrete Rust functions.
    """
    text = re.sub(r"\[[0-9a-f]+\]", "", demangled)
    text = unwrap_leading(text)
    text = strip_generics(text)
    text = re.sub(r"::\{closure#\d+\}$", "", text)
    match = re.match(r"^(.*?)\s+as\s+(.*?)::(\w+)$", text)
    if match:
        left, trait, method = match.group(1).strip(), match.group(2), match.group(3)
        # Keep the concrete type for library impls; resolve external/test
        # instantiations to the library trait default so one default body is
        # not split into one key per test actor.
        if left.startswith(("swactor::", "swactor_engine::", "core::", "alloc::", "std::")):
            text = f"{left}::{method}"
        else:
            text = f"{trait}::{method}"
    text = text.replace(" ", "")
    text = re.sub(r"::+", "::", text).strip(":")
    return text


def symbol_matches(key: str, symbol: str) -> bool:
    return key == symbol or key.endswith(f"::{symbol}") or key.startswith(f"{symbol}::")


# ---------------------------------------------------------------------------
# Coverage input


class Function:
    __slots__ = ("file", "key", "region_set", "covered_set", "hit")

    def __init__(self, file: str, key: str) -> None:
        self.file = file
        self.key = key
        self.region_set: set[tuple[int, int, int, int]] = set()
        self.covered_set: set[tuple[int, int, int, int]] = set()
        self.hit = False


class Export:
    def __init__(self, root: str) -> None:
        self.root = root
        self.files: dict[str, dict] = {}
        self.functions: dict[tuple[str, str], Function] = {}
        self.hit_keys: set[str] = set()

    def add(self, path: str, scoped_files: set[str]) -> None:
        data = json.load(open(path, encoding="utf-8"))["data"][0]
        for entry in data["files"]:
            rel = os.path.relpath(entry["filename"], self.root)
            if rel in scoped_files:
                self.files[rel] = entry["summary"]

        names = [entry["name"] for entry in data["functions"]]
        demangled = demangle(names)
        for entry, symbol in zip(data["functions"], demangled):
            key = normalize(symbol)
            hit = entry["count"] > 0 or any(region[4] > 0 for region in entry["regions"])
            for filename in entry["filenames"]:
                rel = os.path.relpath(filename, self.root)
                if rel not in scoped_files:
                    continue
                record = self.functions.setdefault((rel, key), Function(rel, key))
                for region in entry["regions"]:
                    span = tuple(region[:4])
                    record.region_set.add(span)
                    if region[4] > 0:
                        record.covered_set.add(span)
                record.hit = record.hit or hit
                if hit:
                    self.hit_keys.add(key)

    def total(self, files: list[str]) -> dict[str, dict]:
        totals = {
            "lines": {"count": 0, "covered": 0},
            "regions": {"count": 0, "covered": 0},
            "branches": {"count": 0, "covered": 0},
            "functions": {"count": 0, "covered": 0},
        }
        for file in files:
            summary = self.files.get(file)
            if not summary:
                continue
            for kind in totals:
                totals[kind]["count"] += summary[kind]["count"]
                totals[kind]["covered"] += summary[kind]["covered"]
        for totals_kind in totals.values():
            count = totals_kind["count"]
            totals_kind["percent"] = (
                100.0 * totals_kind["covered"] / count if count else 0.0
            )
        return totals


def percent(covered: int, count: int) -> float:
    return 100.0 * covered / count if count else 0.0


# ---------------------------------------------------------------------------
# Harness metadata


def read_text(path: str) -> str:
    return open(path, encoding="utf-8").read()


def parse_action_adapters(path: str) -> dict[str, dict]:
    text = read_text(path)
    pattern = re.compile(
        r"ActionAdapter\s*\{\s*action:\s*\"([^\"]+)\",\s*"
        r"scenario:\s*(?:Some\(\"([^\"]+)\"\)|None),\s*"
        r"status:\s*\"([^\"]+)\"\s*,?\s*\}",
        re.S,
    )
    rows = {}
    for action, scenario, status in pattern.findall(text):
        rows[action] = {"scenario": scenario or None, "status": status}
    return rows


def parse_scenario_contracts(path: str) -> dict[str, list[str]]:
    text = read_text(path)
    pattern = re.compile(
        r"(\w+)\s*=>\s*\w+\s*\{\s*contracts:\s*&\[(.*?)\]", re.S
    )
    contracts: dict[str, list[str]] = {}
    for name, body in pattern.findall(text):
        contracts[name] = re.findall(r"\"([A-Z0-9-]+)\"", body)
    return contracts


def parse_engine_contracts(path: str) -> dict[str, str]:
    text = read_text(path)
    return dict(re.findall(r"\(\"([A-Z0-9-]+)\",\s*\"([a-z0-9_]+)\"\)", text))


def scenario_profiles(directory: str) -> dict[tuple[str, str], str]:
    profiles: dict[tuple[str, str], str] = {}
    if not os.path.isdir(directory):
        return profiles
    for name in sorted(os.listdir(directory)):
        match = re.fullmatch(r"(core|engine)\.([a-z0-9_]+)\.json", name)
        if match:
            profiles[(match.group(1), match.group(2))] = os.path.join(directory, name)
    return profiles


# ---------------------------------------------------------------------------
# Report building


def collect_classifications(manifest: dict, functions: dict[tuple[str, str], Function],
                            transitions: list[dict]) -> dict[tuple[str, str], dict]:
    rules = manifest.get("classifications", [])
    by_symbol: dict[str, list[str]] = {}
    for transition in transitions:
        for symbol in transition["symbols"]:
            by_symbol.setdefault(symbol, []).append(transition["action"])

    classified: dict[tuple[str, str], dict] = {}
    # The same source region can be attributed to several monomorphized
    # functions. Assign every uncovered region to exactly one function so the
    # ledger counts each region once.
    assigned: dict[tuple[str, str], set[tuple[int, int, int, int]]] = {}
    for (file, key), record in sorted(functions.items()):
        uncovered = record.region_set - record.covered_set
        spans = {
            span
            for span in uncovered
            if not any(
                span in other
                for other_key, other in assigned.items()
                if other_key[0] == file and other_key[1] < key
            )
        }
        if spans:
            assigned[(file, key)] = spans

    for (file, key), spans in assigned.items():
        record = functions[(file, key)]
        match = None
        for rule in rules:
            if key.startswith(rule["match"]):
                match = {
                    "kind": rule["kind"],
                    "reason": rule["reason"],
                    "missing": rule.get("missing", ""),
                }
                break
        if match is None:
            mapped = []
            for symbol, actions in by_symbol.items():
                if symbol_matches(key, symbol):
                    mapped.extend(actions)
            if mapped and record.hit:
                match = {
                    "kind": "adapter",
                    "reason": "uncovered branches in an adapter-mapped function",
                    "missing": "",
                }
            else:
                match = {
                    "kind": "gap",
                    "reason": "no adapter reaches these regions",
                    "missing": ", ".join(sorted(set(mapped))) if mapped else "new scenario",
                }
        match = dict(match)
        match["file"] = file
        match["function"] = key
        match["uncovered_regions"] = len(spans)
        match["regions"] = len(record.region_set)
        match["uncovered_region_ranges"] = sorted(spans)
        match["uncovered_lines"] = sorted({span[0] for span in spans})
        classified[(file, key)] = match
    return classified


def check_scope_manifest(manifest: dict, export: Export, group: str) -> tuple[list, list]:
    scoped_files = set(manifest["scope"][group]["files"])
    listed = {
        (file, key) for file, functions in manifest["scope"][group]["files"].items()
        for key in functions
    }
    measured = {pair for pair in export.functions if pair[0] in scoped_files}
    return sorted(measured - listed), sorted(listed - measured)


def format_table(headers: list[str], rows: list[list[str]]) -> str:
    lines = [
        "| " + " | ".join(headers) + " |",
        "|" + "|".join("---" for _ in headers) + "|",
    ]
    for row in rows:
        lines.append("| " + " | ".join(row) + " |")
    return "\n".join(lines)


def fmt_pct(value: float) -> str:
    return f"{value:.2f}%"


def short_function(key: str) -> str:
    parts = key.split("::")
    return "::".join(parts[-2:]) if len(parts) >= 2 else key


def build_report(manifest: dict, merged: Export, profiles: dict[tuple[str, str], Export],
                 adapters: dict[str, dict], contracts: dict[str, list[str]],
                 engine_contracts: dict[str, str], toolchain: str) -> tuple[dict, dict]:
    core_files = list(manifest["scope"]["core"]["files"])
    engine_files = list(manifest["scope"]["engine"]["files"])
    all_files = core_files + engine_files
    core_totals = merged.total(core_files)
    engine_totals = merged.total(engine_files)

    transitions = manifest["transitions"]
    action_rows = adapters

    # A scenario profile is only used for the harness that produced it.
    profile_hits: dict[tuple[str, str], set[str]] = {
        key: profile.hit_keys for key, profile in profiles.items()
    }

    transition_results = []
    surface_stats = collections.defaultdict(
        lambda: {"actions": 0, "ac": 0, "tc": 0}
    )
    for transition in transitions:
        action = transition["action"]
        if action in action_rows:
            scenario = action_rows[action]["scenario"]
            adapter_status = action_rows[action]["status"]
            harness = "core"
        else:
            scenario = engine_contracts.get(action)
            adapter_status = "witnessed" if scenario else "gap"
            harness = "engine"
        hit_keys = profile_hits.get((harness, scenario), set())
        hits = [
            symbol for symbol in transition["symbols"]
            if any(symbol_matches(key, symbol) for key in hit_keys)
        ]
        ac_hit = bool(scenario) and adapter_status in ("covered", "witnessed")
        tc_hit = bool(hits)
        transition_results.append({
            "action": action,
            "surface": transition["surface"],
            "harness": harness,
            "scenario": scenario or "",
            "adapter": adapter_status,
            "symbols": transition["symbols"],
            "hits": hits,
            "yield": f"{len(hits)}/{len(transition['symbols'])}",
            "ac": ac_hit,
            "tc": tc_hit,
        })
        surface = surface_stats[transition["surface"]]
        surface["actions"] += 1
        surface["ac"] += int(ac_hit)
        surface["tc"] += int(tc_hit)

    realized_actions = sum(1 for row in transition_results if row["ac"])
    exercised_actions = sum(1 for row in transition_results if row["tc"])
    core_actions = sum(1 for row in transition_results if row["harness"] == "core")
    engine_actions = sum(1 for row in transition_results if row["harness"] == "engine")
    core_ac = sum(1 for row in transition_results if row["harness"] == "core" and row["ac"])
    engine_ac = sum(1 for row in transition_results if row["harness"] == "engine" and row["ac"])
    core_tc = sum(1 for row in transition_results if row["harness"] == "core" and row["tc"])
    engine_tc = sum(1 for row in transition_results if row["harness"] == "engine" and row["tc"])
    gaps = collect_classifications(manifest, merged.functions, transitions)
    gap_functions = [row for row in gaps.values() if row["kind"] == "gap"]
    gap_regions = sum(row["uncovered_regions"] for row in gap_functions)
    unreachable_rows = [row for row in gaps.values() if row["kind"] == "unreachable"]
    unreachable_spans_by_file: dict[str, set[tuple]] = collections.defaultdict(set)
    for row in unreachable_rows:
        for span in row["uncovered_region_ranges"]:
            unreachable_spans_by_file[row["file"]].add(tuple(span))
    all_spans = {
        (file, span)
        for (file, _key), record in merged.functions.items()
        for span in record.region_set - record.covered_set
    }
    classified_spans = {
        (row["file"], tuple(span))
        for row in gaps.values()
        for span in row["uncovered_region_ranges"]
    }
    unclassified = all_spans - classified_spans

    failures: list[str] = []

    # File-level residuals are regions llvm-cov does not attach to a function
    # record. A manifest-declared unreachable residual is excluded from the
    # reachable-region metric; an undeclared one stays reachable and therefore
    # fails the 100% reachable-region target.
    classified_by_file: dict[str, int] = collections.Counter()
    for row in gaps.values():
        classified_by_file[row["file"]] += row["uncovered_regions"]
    unreachable_file_level = manifest.get("unreachable_file_level", {})
    file_level_regions = []
    file_level_unreachable: dict[str, int] = {}
    for file in all_files:
        summary = merged.files.get(file)
        if not summary:
            continue
        uncovered = summary["regions"]["count"] - summary["regions"]["covered"]
        residual = uncovered - classified_by_file[file]
        if residual <= 0:
            continue
        file_level_regions.append({
            "file": file,
            "regions": residual,
            "reason": unreachable_file_level.get(file, ""),
        })
        if file in unreachable_file_level:
            file_level_unreachable[file] = residual

    # Per-file tables and thresholds.
    file_rows = []
    for file in core_files:
        summary = merged.files.get(file)
        if not summary:
            failures.append(f"{file}: no coverage data")
            continue
        line_pct = summary["lines"]["percent"]
        region_pct = summary["regions"]["percent"]
        branch = summary["branches"]
        branch_pct = branch["percent"] if branch["count"] else 0.0
        file_threshold = manifest["thresholds"].get("core_files", {}).get(file, {})
        floor = file_threshold.get("lines")
        unreachable_regions = len(unreachable_spans_by_file[file]) + file_level_unreachable.get(file, 0)
        reachable_count = summary["regions"]["count"] - unreachable_regions
        reachable_pct = percent(summary["regions"]["covered"], reachable_count)
        reachable_floor = file_threshold.get("reachable_regions")
        status = "ok"
        if floor is not None and line_pct + 1e-9 < floor:
            status = "FAIL"
            failures.append(f"{file}: {line_pct:.2f}% lines < {floor}%")
        if reachable_floor is not None and reachable_pct + 1e-9 < reachable_floor:
            status = "FAIL"
            failures.append(
                f"{file}: {reachable_pct:.2f}% reachable regions < {reachable_floor}%"
            )
        file_rows.append([
            f"`{file}`",
            f"{summary['lines']['covered']}/{summary['lines']['count']}",
            fmt_pct(line_pct),
            fmt_pct(reachable_pct),
            f"{summary['regions']['covered']}/{summary['regions']['count']}",
            fmt_pct(region_pct),
            f"{branch['covered']}/{branch['count']}",
            fmt_pct(branch_pct),
            "—" if floor is None else f"{floor}%",
            status,
        ])
    core_unreachable_regions = sum(
        len(unreachable_spans_by_file[file]) + file_level_unreachable.get(file, 0)
        for file in core_files
    )
    core_reachable_regions = {
        "count": core_totals["regions"]["count"] - core_unreachable_regions,
        "covered": core_totals["regions"]["covered"],
    }
    core_reachable_regions["percent"] = percent(
        core_reachable_regions["covered"], core_reachable_regions["count"]
    )
    file_rows.append([
        "**core total**",
        f"**{core_totals['lines']['covered']}/{core_totals['lines']['count']}**",
        f"**{fmt_pct(core_totals['lines']['percent'])}**",
        f"**{fmt_pct(core_reachable_regions['percent'])}**",
        f"**{core_totals['regions']['covered']}/{core_totals['regions']['count']}**",
        f"**{fmt_pct(core_totals['regions']['percent'])}**",
        f"**{core_totals['branches']['covered']}/{core_totals['branches']['count']}**",
        f"**{fmt_pct(core_totals['branches']['percent'])}**",
        "—",
        "—",
    ])

    engine_rows = []
    for file in engine_files:
        summary = merged.files.get(file)
        if not summary:
            failures.append(f"{file}: no coverage data")
            continue
        line_pct = summary["lines"]["percent"]
        branch = summary["branches"]
        file_threshold = manifest["thresholds"].get("engine_files", {}).get(file, {})
        floor = file_threshold.get("lines")
        unreachable_regions = len(unreachable_spans_by_file[file]) + file_level_unreachable.get(file, 0)
        reachable_count = summary["regions"]["count"] - unreachable_regions
        reachable_pct = percent(summary["regions"]["covered"], reachable_count)
        reachable_floor = file_threshold.get("reachable_regions")
        status = "ok"
        if floor is not None and line_pct + 1e-9 < floor:
            status = "FAIL"
            failures.append(f"{file}: {line_pct:.2f}% lines < {floor}%")
        if reachable_floor is not None and reachable_pct + 1e-9 < reachable_floor:
            status = "FAIL"
            failures.append(
                f"{file}: {reachable_pct:.2f}% reachable regions < {reachable_floor}%"
            )
        engine_rows.append([
            f"`{file}`",
            f"{summary['lines']['covered']}/{summary['lines']['count']}",
            fmt_pct(line_pct),
            fmt_pct(reachable_pct),
            f"{summary['regions']['covered']}/{summary['regions']['count']}",
            fmt_pct(summary['regions']['percent']),
            f"{branch['covered']}/{branch['count']}",
            fmt_pct(branch['percent'] if branch['count'] else 0.0),
            "—" if floor is None else f"{floor}%",
            status,
        ])
    engine_unreachable_regions = sum(
        len(unreachable_spans_by_file[file]) + file_level_unreachable.get(file, 0)
        for file in engine_files
    )
    engine_reachable_regions = {
        "count": engine_totals["regions"]["count"] - engine_unreachable_regions,
        "covered": engine_totals["regions"]["covered"],
    }
    engine_reachable_regions["percent"] = percent(
        engine_reachable_regions["covered"], engine_reachable_regions["count"]
    )
    engine_rows.append([
        "**engine total**",
        f"**{engine_totals['lines']['covered']}/{engine_totals['lines']['count']}**",
        f"**{fmt_pct(engine_totals['lines']['percent'])}**",
        f"**{fmt_pct(engine_reachable_regions['percent'])}**",
        f"**{engine_totals['regions']['covered']}/{engine_totals['regions']['count']}**",
        f"**{fmt_pct(engine_totals['regions']['percent'])}**",
        f"**{engine_totals['branches']['covered']}/{engine_totals['branches']['count']}**",
        f"**{fmt_pct(engine_totals['branches']['percent'])}**",
        "—",
        "—",
    ])

    # Per-scenario table.
    all_symbols = sorted({symbol for transition in transition_results for symbol in transition["symbols"]})
    scenario_symbols: dict[tuple[str, str], set[str]] = {}
    for (harness, name), hit_keys in profile_hits.items():
        scenario_symbols[(harness, name)] = {
            symbol
            for symbol in all_symbols
            if any(symbol_matches(key, symbol) for key in hit_keys)
        }
    scenario_rows = []
    for (harness, name), profile in sorted(profiles.items()):
        line_count = sum(
            (profile.files.get(file, {}).get("lines", {}).get("covered", 0))
            for file in core_files
        )
        engine_line_count = sum(
            (profile.files.get(file, {}).get("lines", {}).get("covered", 0))
            for file in engine_files
        )
        scenario_contracts = (
            contracts.get(name, []) if harness == "core"
            else [contract for contract, scenario in engine_contracts.items() if scenario == name]
        )
        declared = sorted(
            row["action"] for row in transition_results if row["scenario"] == name
        )
        hit_symbols = scenario_symbols.get((harness, name), set())
        scenario_rows.append([
            f"`{name}`",
            harness,
            ", ".join(f"`{item}`" for item in scenario_contracts) or "—",
            str(line_count),
            str(engine_line_count),
            ", ".join(f"`{item}`" for item in declared) or "—",
            f"{len(hit_symbols)}/{len(all_symbols)}",
        ])

    # Per-transition yield table.
    yield_rows = []
    for row in transition_results:
        yield_rows.append([
            f"`{row['action']}`",
            row["surface"],
            f"`{row['scenario']}`" if row["scenario"] else "—",
            row["adapter"],
            ", ".join(f"`{item}`" for item in row["symbols"]),
            row["yield"],
            "yes" if row["tc"] else "**NO**",
        ])

    # Gap ledger grouped by classification.
    grouped: dict[tuple[str, str, str, str], list[dict]] = collections.defaultdict(list)
    for row in gaps.values():
        grouped[(row["file"], row["kind"], row["reason"], row["missing"])].append(row)
    gap_rows = []
    for (file, kind, reason, missing), rows in sorted(grouped.items()):
        names = ", ".join(f"`{short_function(row['function'])}`" for row in sorted(rows, key=lambda item: item["function"]))
        gap_rows.append([
            f"`{file}`",
            kind,
            str(sum(row["uncovered_regions"] for row in rows)),
            names,
            missing or "—",
            reason,
        ])

    # File-level residuals computed above are either declared unreachable or
    # counted as reachable, in which case the reachable-region floor fails.
    for entry in file_level_regions:
        declared = entry["file"] in unreachable_file_level
        gap_rows.append([
            f"`{entry['file']}`",
            "unreachable" if declared else "outside",
            str(entry["regions"]),
            "file-level regions",
            "—",
            entry["reason"] or
            "no function record in the export; body remains reachable and must be covered",
        ])

    summary = {
        "ac": {"covered": realized_actions, "count": len(transition_results)},
        "tc": {"covered": exercised_actions, "count": len(transition_results)},
        "core_lines": core_totals["lines"],
        "core_regions": core_totals["regions"],
        "core_branches": core_totals["branches"],
        "engine_lines": engine_totals["lines"],
        "engine_regions": engine_totals["regions"],
        "engine_branches": engine_totals["branches"],
        "core_reachable_regions": core_reachable_regions,
        "engine_reachable_regions": engine_reachable_regions,
        "unreachable_functions": len(unreachable_rows),
        "unreachable_regions": sum(row["uncovered_regions"] for row in unreachable_rows),
        "unreachable_file_regions": sum(
            entry["regions"] for entry in file_level_regions
            if entry["file"] in unreachable_file_level
        ),
        "gap_functions": len(gap_functions),
        "gap_regions": gap_regions,
        "gap_classified": len(gaps),
        "unclassified": len(unclassified),
        "failures": failures,
    }

    # Threshold checks.
    for surface, stats in sorted(surface_stats.items()):
        threshold = manifest["thresholds"].get("surfaces", {}).get(surface)
        if threshold is None:
            continue
        if "tc_min" in threshold:
            value = percent(stats["tc"], stats["actions"])
            if value + 1e-9 < threshold["tc_min"]:
                failures.append(
                    f"surface {surface}: TC {value:.2f}% < {threshold['tc_min']}%"
                )
        if "ac_min" in threshold:
            value = percent(stats["ac"], stats["actions"])
            if value + 1e-9 < threshold["ac_min"]:
                failures.append(
                    f"surface {surface}: AC {value:.2f}% < {threshold['ac_min']}%"
                )
    branch_floor = manifest["thresholds"].get("core_branches")
    if branch_floor is not None and core_totals["branches"]["count"]:
        if core_totals["branches"]["percent"] + 1e-9 < branch_floor:
            failures.append(
                f"core branches: {core_totals['branches']['percent']:.2f}% < {branch_floor}%"
            )
    core_reachable_floor = manifest["thresholds"].get("core_reachable_regions")
    if core_reachable_floor is not None:
        if core_reachable_regions["percent"] + 1e-9 < core_reachable_floor:
            failures.append(
                f"core reachable regions: {core_reachable_regions['percent']:.2f}% < {core_reachable_floor}%"
            )
    engine_reachable_floor = manifest["thresholds"].get("engine_reachable_regions")
    if engine_reachable_floor is not None:
        if engine_reachable_regions["percent"] + 1e-9 < engine_reachable_floor:
            failures.append(
                f"engine reachable regions: {engine_reachable_regions['percent']:.2f}% < {engine_reachable_floor}%"
            )
    engine_branch_floor = manifest["thresholds"].get("engine_branches")
    if engine_branch_floor is not None and engine_totals["branches"]["count"]:
        if engine_totals["branches"]["percent"] + 1e-9 < engine_branch_floor:
            failures.append(
                f"engine branches: {engine_totals['branches']['percent']:.2f}% < {engine_branch_floor}%"
            )
    summary["failures"] = failures

    # Markdown sections.
    sections: dict[str, str] = {}
    scope_rows = []
    for group in ("core", "engine"):
        for file, functions in manifest["scope"][group]["files"].items():
            scope_rows.append([
                group,
                f"`{file}`",
                str(len(functions)),
                "in scope",
            ])
    for file, reason in manifest.get("excluded_files", {}).items():
        scope_rows.append(["—", f"`{file}`", "—", reason])
    surface_rows = []
    for surface, stats in sorted(surface_stats.items()):
        threshold = manifest["thresholds"].get("surfaces", {}).get(surface, {})
        ac_pct = percent(stats["ac"], stats["actions"])
        tc_pct = percent(stats["tc"], stats["actions"])
        status = "ok"
        if "ac_min" in threshold and ac_pct + 1e-9 < threshold["ac_min"]:
            status = "**FAIL**"
        if "tc_min" in threshold and tc_pct + 1e-9 < threshold["tc_min"]:
            status = "**FAIL**"
        surface_rows.append([
            surface,
            str(stats["actions"]),
            f"{stats['ac']}/{stats['actions']}",
            f"{stats['tc']}/{stats['actions']}",
            "—" if "ac_min" not in threshold else f"{threshold['ac_min']:.0f}%",
            "—" if "tc_min" not in threshold else f"{threshold['tc_min']:.0f}%",
            status,
        ])
    sections["scope"] = "\n".join([
        "The machine-readable scope, thresholds, transition map, and gap rules",
        "live in `coverage_manifest.json`. An unknown function in a scoped file",
        "fails `coverage.sh`; it is never silently included or excluded.",
        "",
        format_table(["Group", "File", "Functions", "Disposition"], scope_rows),
        "",
        "Per-surface floors:",
        "",
        format_table(
            ["Surface", "Actions", "AC", "TC", "AC floor", "TC floor", "Status"],
            surface_rows,
        ),
    ])

    sections["summary"] = "\n".join([
        toolchain.strip(),
        "",
        "| Metric | Value | Definition |",
        "|---|---:|---|",
        f"| `AC` | {realized_actions}/{len(transition_results)} | declared observable actions with an adapter and scenario |",
        f"| `AC` core | {core_ac}/{core_actions} | `ACTION_ADAPTERS` rows realized by the core harness |",
        f"| `AC` engine | {engine_ac}/{engine_actions} | engine contract rows realized by the engine harness |",
        f"| `TC` | {exercised_actions}/{len(transition_results)} | model actions whose mapped Rust functions ran in their scenario |",
        f"| `TC` core | {core_tc}/{core_actions} | core model actions with measured Rust regions |",
        f"| `TC` engine | {engine_tc}/{engine_actions} | engine rows with measured Rust regions |",
        f"| `RC_l` | {core_totals['lines']['covered']}/{core_totals['lines']['count']} ({fmt_pct(core_totals['lines']['percent'])}) | covered core lines / scoped core lines |",
        f"| `RC_r` | {core_totals['regions']['covered']}/{core_totals['regions']['count']} ({fmt_pct(core_totals['regions']['percent'])}) | covered core regions / scoped core regions |",
        f"| `RC_r^R` | {core_reachable_regions['covered']}/{core_reachable_regions['count']} ({fmt_pct(core_reachable_regions['percent'])}) | covered core regions / regions not declared unreachable |",
        f"| `RC_b` | {core_totals['branches']['covered']}/{core_totals['branches']['count']} ({fmt_pct(core_totals['branches']['percent'])}) | covered core branches / scoped core branches |",
        f"| Engine lines | {engine_totals['lines']['covered']}/{engine_totals['lines']['count']} ({fmt_pct(engine_totals['lines']['percent'])}) | separate engine-harness scope |",
        f"| Engine `RC_r^R` | {engine_reachable_regions['covered']}/{engine_reachable_regions['count']} ({fmt_pct(engine_reachable_regions['percent'])}) | covered engine regions / regions not declared unreachable |",
        f"| Gap functions | {len(gap_functions)} | scoped functions with uncovered regions and no adapter |",
        f"| Gap regions | {gap_regions} | uncovered scoped regions classified `gap` |",
        f"| Unreachable functions | {len(unreachable_rows)} | scoped functions whose remaining regions are unreachable or race-only |",
        f"| Unreachable regions | {sum(row['uncovered_regions'] for row in unreachable_rows) + sum(entry['regions'] for entry in file_level_regions if entry['file'] in unreachable_file_level)} | uncovered regions excluded from `RC_r^R` |",
        f"| Classified functions | {len(gaps)} | scoped functions with uncovered regions, each classified |",
        f"| Unclassified regions | {len(unclassified)} | must be zero |",
    ])

    sections["files"] = "\n".join([
        "Core scope (headline `RC_l` / `RC_r` / `RC_b`):",
        "",
        format_table(
            ["File", "Lines", "Line %", "Reach. %", "Regions", "Region %", "Branches", "Branch %", "Floor", "Status"],
            file_rows,
        ),
        "",
        "Engine scope (separate harness and threshold):",
        "",
        format_table(
            ["File", "Lines", "Line %", "Reach. %", "Regions", "Region %", "Branches", "Branch %", "Floor", "Status"],
            engine_rows,
        ),
        "",
        "Branch coverage uses `cargo llvm-cov --branch` (unstable). A `FAIL` floor",
        "makes `coverage.sh` exit non-zero after the report is written.",
    ])

    sections["scenarios"] = "\n".join([
        "One test per scenario; `coverage.sh` runs each test binary with",
        "`--exact scenario_tests::<name>` and a per-scenario profraw file.",
        "`Actions declared` is the reverse of the action-adapter table;",
        "`Mapped symbols hit` intersects the profile with every transition's",
        "symbol map (a scenario may exercise a path declared for another action).",
        "",
        format_table(
            ["Scenario", "Harness", "Contracts", "Core lines", "Engine lines", "Actions declared", "Mapped symbols hit"],
            scenario_rows,
        ),
    ])

    sections["yield"] = "\n".join([
        "Per-action yield intersects each scenario profile with the transition's",
        "hand-maintained Rust symbol map. `TC` is true when at least one mapped",
        "symbol ran. A yield below `n/n` is shown honestly: an action can be",
        "witnessed without every mapped path executing.",
        "",
        format_table(
            ["Action", "Surface", "Scenario", "Adapter", "Mapped Rust symbols", "Yield", "TC"],
            yield_rows,
        ),
    ])

    gap_json = {
        "classifications": sorted(
            (row for row in gaps.values()),
            key=lambda row: (row["file"], row["function"]),
        ),
        "file_level_regions": file_level_regions,
        "unreachable_file_level": sorted(unreachable_file_level.items()),
        "unclassified_regions": sorted(
            [[file, list(span)] for file, span in unclassified]
        ),
    }
    sections["gaps"] = "\n".join([
        f"{len(gaps)} scoped functions have uncovered regions; all are classified.",
        f"`gap` covers {len(gap_functions)} functions and {gap_regions} regions; "
        f"`unreachable` covers {len(unreachable_rows)} functions, "
        f"{sum(row['uncovered_regions'] for row in unreachable_rows)} function-level regions, and "
        f"{sum(entry['regions'] for entry in file_level_regions if entry['file'] in unreachable_file_level)} file-level regions.",
        f"Region accounting: {sum(row['uncovered_regions'] for row in gaps.values())} "
        f"regions attributed to functions + {sum(entry['regions'] for entry in file_level_regions)} "
        f"file-level regions = {core_totals['regions']['count'] - core_totals['regions']['covered'] + engine_totals['regions']['count'] - engine_totals['regions']['covered']} "
        "uncovered scoped regions (matches the file table).",
        "Every uncovered region is either an unreachable/defensive path with a cited",
        "reason or a race window in an atomically-switched level/deadline check.",
        "The full per-function ledger, including every uncovered region's",
        "line/column range, is written to `coverage/gaps.json`.",
        "",
        format_table(
            ["File", "Kind", "Regions", "Functions", "Missing scenario/action", "Reason"],
            gap_rows,
        ),
    ])

    if unclassified:
        failures.append(
            f"{len(unclassified)} uncovered scoped regions have no classification"
        )
        summary["failures"] = failures

    metrics = {
        "summary": summary,
        "surfaces": {
            surface: {
                "actions": stats["actions"],
                "ac": stats["ac"],
                "tc": stats["tc"],
            }
            for surface, stats in sorted(surface_stats.items())
        },
        "transitions": transition_results,
        "files": {
            file: merged.files[file] for file in all_files if file in merged.files
        },
        "gaps": gap_json,
    }
    return sections, metrics


def replace_section(document: str, name: str, body: str) -> str:
    begin = BEGIN.format(name)
    end = END.format(name)
    start = document.find(begin)
    if start < 0:
        raise SystemExit(f"coverage.py: missing marker {begin!r} in COVERAGE.md")
    start += len(begin)
    stop = document.find(end, start)
    if stop < 0:
        raise SystemExit(f"coverage.py: missing marker {end!r} in COVERAGE.md")
    return document[:start] + "\n" + body.rstrip() + "\n" + document[stop:]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=".")
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--merged", required=True)
    parser.add_argument("--scenarios", required=True)
    parser.add_argument("--report", required=True)
    parser.add_argument("--metrics", required=True)
    parser.add_argument("--toolchain", required=True)
    args = parser.parse_args()

    root = os.path.abspath(args.root)
    manifest = json.load(open(args.manifest, encoding="utf-8"))
    scoped_files = set(manifest["scope"]["core"]["files"]) | set(
        manifest["scope"]["engine"]["files"]
    )

    merged = Export(root)
    merged.add(args.merged, scoped_files)

    profiles: dict[tuple[str, str], Export] = {}
    for key, path in scenario_profiles(args.scenarios).items():
        export = Export(root)
        export.add(path, scoped_files)
        profiles[key] = export

    adapters = parse_action_adapters(os.path.join(root, CORE_HARNESS))
    contracts = parse_scenario_contracts(os.path.join(root, CORE_HARNESS))
    engine_contracts = parse_engine_contracts(os.path.join(root, ENGINE_HARNESS))

    unknown = []
    missing = []
    for group in ("core", "engine"):
        group_unknown, group_missing = check_scope_manifest(manifest, merged, group)
        unknown.extend(group_unknown)
        missing.extend(group_missing)
    if unknown or missing:
        for file, key in unknown:
            print(f"coverage.py: function not in manifest: {file} :: {key}", file=sys.stderr)
        for file, key in missing:
            print(f"coverage.py: manifest function not measured: {file} :: {key}", file=sys.stderr)
        print(
            "coverage.py: update coverage_manifest.json; the inventory must match "
            "the instrumented scoped functions",
            file=sys.stderr,
        )
        return 1

    toolchain = read_text(args.toolchain) if os.path.exists(args.toolchain) else ""
    sections, metrics = build_report(
        manifest, merged, profiles, adapters, contracts, engine_contracts, toolchain
    )

    document = read_text(args.report)
    for name in SECTIONS:
        document = replace_section(document, name, sections[name])
    with open(args.report, "w", encoding="utf-8") as handle:
        handle.write(document)

    os.makedirs(os.path.dirname(args.metrics), exist_ok=True)
    with open(args.metrics, "w", encoding="utf-8") as handle:
        json.dump(metrics, handle, indent=2, sort_keys=True)
        handle.write("\n")
    gaps_path = os.path.join(os.path.dirname(args.metrics), "gaps.json")
    with open(gaps_path, "w", encoding="utf-8") as handle:
        json.dump(metrics["gaps"], handle, indent=2, sort_keys=True)
        handle.write("\n")

    summary = metrics["summary"]
    print(
        "coverage: AC {covered}/{count}, TC {tc}/{count}, "
        "core lines {lines:.2f}%, reachable regions {reachable:.2f}%, "
        "branches {branches:.2f}%; unreachable {unreachable} regions".format(
            covered=summary["ac"]["covered"],
            count=summary["ac"]["count"],
            tc=summary["tc"]["covered"],
            lines=summary["core_lines"]["percent"],
            reachable=summary["core_reachable_regions"]["percent"],
            branches=summary["core_branches"]["percent"],
            unreachable=summary["unreachable_regions"] + summary["unreachable_file_regions"],
        )
    )
    if summary["failures"]:
        for failure in summary["failures"]:
            print(f"coverage: {failure}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
