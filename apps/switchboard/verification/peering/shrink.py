#!/usr/bin/env python3
"""Delta-debug a failing peering case into a minimal regression.

The failure oracle is `tests/peering_shrink.rs`: it replays one candidate case
against a freshly generated Lean trace. Every accepted candidate therefore keeps
a real Lean↔Rust mismatch, not just a shorter command list.

Usage:
  ./shrink.sh CASE_FILE [CASE_NAME]   # reduce a real failing case
  ./shrink.sh --self-test             # adapter-fault fixture; writes the report
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

PEERING = Path(__file__).resolve().parent
ROOT = PEERING.parents[3]
CASES = PEERING / "cases"
REGRESSIONS = CASES / "regressions"
REPORT = PEERING / "coverage" / "shrink-report.json"
TEST = "peering_shrink"


def units_from(path: Path) -> tuple[str, list[list[str]]]:
    name = None
    units: list[list[str]] = []
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("case "):
            name = line.split(maxsplit=1)[1]
            continue
        if name is None:
            raise SystemExit(f"shrink: {path}: command before case header")
        if line.startswith("expect "):
            units[-1].append(line)
        else:
            units.append([line])
    if name is None:
        raise SystemExit(f"shrink: {path}: no case")
    return name, units


def write_case(path: Path, name: str, units: list[list[str]]) -> None:
    lines = [f"case {name}"]
    for unit in units:
        lines.extend(unit)
    path.write_text("\n".join(lines) + "\n")


def lean_trace(case_path: Path, trace_path: Path) -> bool:
    result = subprocess.run(
        ["lean", "--run", "ReplayMain.lean"],
        cwd=PEERING,
        env={**os.environ, "LEAN_PATH": ".", "PEERING_CASES": str(case_path),
             "PEERING_TRACE": str(trace_path)},
        capture_output=True,
        text=True,
    )
    return result.returncode == 0


def reproduces(case_path: Path, trace_path: Path, fault: bool) -> bool:
    env = {
        **os.environ,
        "SWITCHBOARD_SHRINK_CASE": str(case_path),
        "SWITCHBOARD_SHRINK_TRACE": str(trace_path),
    }
    env.pop("SWITCHBOARD_PEERING_FAULT", None)
    if fault:
        env["SWITCHBOARD_PEERING_FAULT"] = "1"
    result = subprocess.run(
        ["cargo", "test", "--locked", "-q", "-p", "switchboard", "--test", TEST],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    return result.returncode != 0


def reduce(name: str, units: list[list[str]], work: Path, fault: bool) -> list[list[str]]:
    case_path = work / "candidate.cases"
    trace_path = work / "candidate.trace"
    write_case(case_path, name, units)
    if not lean_trace(case_path, trace_path):
        raise SystemExit("shrink: initial case does not replay through Lean")
    if not reproduces(case_path, trace_path, fault):
        raise SystemExit("shrink: initial case does not reproduce the failure")

    changed = True
    while changed and len(units) > 1:
        changed = False
        for index in range(len(units)):
            candidate = units[:index] + units[index + 1:]
            write_case(case_path, name, candidate)
            if not lean_trace(case_path, trace_path):
                continue
            if reproduces(case_path, trace_path, fault):
                units = candidate
                changed = True
                break
    return units


def main() -> int:
    self_test = "--self-test" in sys.argv
    if self_test:
        source = REGRESSIONS / "shrinker-fixture.cases"
        fault = True
    else:
        args = [arg for arg in sys.argv[1:] if arg != "--self-test"]
        if not args:
            print("usage: shrink.sh CASE_FILE | --self-test", file=sys.stderr)
            return 2
        source = Path(args[0])
        fault = False
        if len(args) > 1:
            os.environ.setdefault("SWITCHBOARD_SHRINK_NAME", args[1])

    name, units = units_from(source)
    initial = len(units)
    work = PEERING / "coverage" / "shrink"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)

    # Build the replay test once so every candidate only pays test-startup cost.
    subprocess.run(
        ["cargo", "test", "--locked", "-q", "-p", "switchboard", "--test", TEST,
         "--no-run"],
        cwd=ROOT,
        check=True,
    )
    minimal = reduce(name, units, work, fault)

    out_name = (
        "shrinker-minimal"
        if self_test
        else os.environ.get("SWITCHBOARD_SHRINK_NAME", name)
    )
    destination = REGRESSIONS / f"{out_name}.cases"
    write_case(destination, out_name, minimal)
    trace_path = destination.with_suffix(".trace")
    if not lean_trace(destination, trace_path):
        raise SystemExit("shrink: minimal case does not replay through Lean")
    if not reproduces(destination, trace_path, fault):
        raise SystemExit("shrink: minimal case no longer reproduces the failure")

    if self_test and len(minimal) != 1:
        raise SystemExit(f"shrink: self-test expected one unit, got {len(minimal)}")
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(
        json.dumps(
            {
                "self_test": self_test,
                "minimized": len(minimal) < initial,
                "initial_units": initial,
                "units": len(minimal),
                "case": str(destination.relative_to(ROOT)),
            },
            indent=2,
        )
        + "\n"
    )
    shutil.rmtree(work, ignore_errors=True)
    print(f"shrink: {initial} -> {len(minimal)} units: {destination}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
