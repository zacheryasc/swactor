#!/usr/bin/env python3
"""Shrink a failing generated corpus to a small replayable case.

The Rust replayer consumes a text corpus and exits non-zero on the first
observation mismatch. This helper:

1. isolates the first case whose replay fails,
2. delta-debugs its command list, asking the Lean model to recompute the
   expected observations after every deletion, and
3. writes the smallest still-failing case to ``cases/minimized.cases``.

It is deterministic and uses only the standard library. Invoked by
``fuzz.sh`` when a retained corpus fails.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CORPUS = HERE / "cases" / "retained.cases"
MINIMIZED = HERE / "cases" / "minimized.cases"


def parse_cases(text: str) -> list[dict[str, object]]:
    cases: list[dict[str, object]] = []
    current: dict[str, object] | None = None
    in_expected = False
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("case "):
            if current is not None:
                cases.append(current)
            parts = line.split()
            current = {
                "name": parts[1],
                "policy": parts[2] if len(parts) > 2 else "local",
                "commands": [],
                "expected": [],
            }
            in_expected = False
            continue
        if current is None:
            raise SystemExit(f"minimize.py: content before first case: {line!r}")
        if line == "expect":
            in_expected = True
        elif in_expected:
            current["expected"].append(line)  # type: ignore[index]
        else:
            current["commands"].append(line)  # type: ignore[index]
    if current is not None:
        cases.append(current)
    return cases


def render(case: dict[str, object]) -> str:
    commands = "\n".join(case["commands"])  # type: ignore[arg-type]
    expected = "\n".join(case["expected"])  # type: ignore[arg-type]
    return (
        f"case {case['name']} {case['policy']}\n"
        f"{commands}\nexpect\n{expected}\n"
    )


def run_rust(corpus: Path) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["ACTOR_CORE_FUZZ_CORPUS"] = str(corpus)
    return subprocess.run(
        [
            "cargo",
            "test",
            "--locked",
            "-p",
            "swactor",
            "--test",
            "actor_core_generated",
        ],
        cwd=ROOT,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )


def lean_generate(case: dict[str, object], workspace: Path) -> subprocess.CompletedProcess[str]:
    source = workspace / "input.cases"
    source.write_text(render(case))
    env = os.environ.copy()
    env["ACTOR_CORE_GENERATE"] = "1"
    env["ACTOR_CORE_CASES"] = str(source)
    env["LEAN_PATH"] = str(HERE)
    lean = shutil.which("lean") or str(Path.home() / ".elan" / "bin" / "lean")
    return subprocess.run(
        [lean, "--run", "Replay.lean"],
        cwd=HERE,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )


def failing(workspace: Path, name: str, policy: str, commands: list[str]) -> str | None:
    """Return the generated case text when the replay fails, else None."""
    if not commands:
        return None
    case = {
        "name": name,
        "policy": policy,
        "commands": commands,
        "expected": [],
    }
    generated = lean_generate(case, workspace)
    if generated.returncode != 0:
        return None
    text = generated.stdout
    if "case " not in text:
        return None
    corpus = workspace / "candidate.cases"
    corpus.write_text(text)
    result = run_rust(corpus)
    if result.returncode == 0:
        return None
    return text


def minimize_case(
    workspace: Path, name: str, policy: str, commands: list[str]
) -> list[str]:
    current = list(commands)
    chunks = max(1, len(current) // 2)
    while chunks >= 1:
        index = 0
        changed = False
        while index < len(current):
            candidate = current[:index] + current[index + chunks :]
            if failing(workspace, name, policy, candidate) is not None:
                current = candidate
                changed = True
            else:
                index += chunks
        if not changed:
            chunks //= 2
    if failing(workspace, name, policy, current) is None:
        return commands
    return current


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "corpus",
        nargs="?",
        default=str(CORPUS),
        help="failing corpus (default: cases/retained.cases)",
    )
    args = parser.parse_args()
    path = Path(args.corpus).resolve()
    if not path.exists():
        print(f"minimize.py: no corpus at {path}", file=sys.stderr)
        return 2
    cases = parse_cases(path.read_text())
    if not cases:
        print("minimize.py: corpus is empty", file=sys.stderr)
        return 2
    if run_rust(path).returncode == 0:
        print("minimize.py: corpus already passes", file=sys.stderr)
        return 0

    workspace = Path(tempfile.mkdtemp(prefix="actor-core-minimize-"))
    try:
        for case in cases:
            name = str(case["name"])
            policy = str(case["policy"])
            commands = list(case["commands"])  # type: ignore[arg-type]
            if failing(workspace, name, policy, commands) is None:
                continue
            minimized = minimize_case(workspace, name, policy, commands)
            text = failing(workspace, name, policy, minimized)
            if text is None:
                continue
            MINIMIZED.write_text(text)
            print(
                f"minimize.py: {len(commands)} -> {len(minimized)} commands; "
                f"wrote {MINIMIZED}"
            )
            print(text)
            return 1
    finally:
        shutil.rmtree(workspace, ignore_errors=True)
    print("minimize.py: could not isolate a failing case", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
