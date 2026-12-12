#!/usr/bin/env python3
"""Reject unregistered Python timeout and sleep call sites."""

from __future__ import annotations

import ast
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE_ROOTS = ("apps", "crates", "src", "tests", "tools", "xtask")
SKIPPED_PARTS = {".venv", "__pycache__", "target"}


@dataclass(frozen=True)
class Allowance:
    path: str
    caller: str
    callee: str
    calls: int
    purpose: str


# Isolated SSH qualification uses real clocks for process, network and PTY
# observations. Keep each path/caller/callee budget explicit, like production.
SSH_FIXTURE_ALLOWANCES = tuple(
    Allowance(f"apps/switchboard/verification/ssh/{file}", caller, callee, count, purpose)
    for file, purpose, sites in (
        ("D.py", "installation and bundled client/server lifecycle", (
            ("cmd", "lab.run", 1),
            ("cmd", "subprocess.run", 1),
            ("servers", "time.sleep", 1),
            ("shim_paths", "cmd", 2),
        )),
        ("F.py", "forwarding readiness, byte exchange and teardown", (
            ("dial", "s.settimeout", 1),
            ("dial", "time.sleep", 1),
            ("finish", "p.wait", 2),
            ("listener", "s.settimeout", 1),
            ("main", "d.settimeout", 3),
            ("main", "dns.settimeout", 3),
            ("main", "lab.relay.wait", 1),
            ("main", "p.wait", 4),
            ("main", "time.sleep", 1),
            ("pair", "d.settimeout", 1),
            ("release", "time.sleep", 1),
        )),
        ("L.py", "listener capacity, deadlines and idle-session observation", (
            ("<module>", "c.settimeout", 1),
            ("<module>", "p.wait", 2),
            ("<module>", "time.sleep", 9),
            ("Fixture.startnode", "time.sleep", 1),
            ("bridge", "p.communicate", 1),
            ("bridge", "p.wait", 2),
            ("bridge", "time.sleep", 4),
            ("bridge.excess", "p.communicate", 1),
            ("churn", "p.wait", 1),
            ("churn", "time.sleep", 1),
            ("dial", "p.wait", 1),
            ("dial.release", "c.settimeout", 1),
            ("dial.release", "s.settimeout", 1),
            ("dial.release", "time.sleep", 1),
            ("finish", "p.communicate", 1),
            ("forwards", "time.sleep", 1),
            ("idle", "time.sleep", 2),
            ("ready", "time.sleep", 1),
            ("stop", "p.communicate", 1),
        )),
        ("R.py", "network impairment pacing, churn and peer restart", (
            ("Session.finish", "self.p.communicate", 1),
            ("Session.finish", "self.p.wait", 3),
            ("Session.step", "self.s.settimeout", 2),
            ("Session.step", "socket.create_connection", 1),
            ("Session.step", "time.sleep", 2),
            ("churn", "time.sleep", 2),
            ("control", "subprocess.run", 1),
            ("old", "time.sleep", 1),
            ("ready", "lab.run", 1),
            ("ready", "time.sleep", 1),
            ("recovery", "lab.relay.wait", 1),
            ("recovery", "time.sleep", 5),
        )),
        ("S.py", "terminal readiness, signal propagation and child cleanup", (
            ("check", "lab.run", 1),
            ("done", "p.wait", 1),
            ("exercise", "p.wait", 4),
            ("exercise", "time.sleep", 5),
            ("pipes", "p.wait", 1),
            ("terminal", "p.wait", 1),
            ("waitfor", "time.sleep", 1),
        )),
        ("T.py", "transfer progress, interruption and endpoint teardown", (
            ("<module>", "server.wait", 1),
            ("<module>", "time.sleep", 1),
            ("execute", "lab.run", 1),
            ("interrupt", "p.communicate", 2),
            ("interrupt", "p.wait", 1),
            ("interrupt", "time.sleep", 1),
            ("overlap", "p.communicate", 2),
            ("overlap", "session.wait", 1),
            ("overlap", "time.sleep", 1),
        )),
        ("W.py", "application interoperability and control socket lifetime", (
            ("cmd", "lab.run", 1),
            ("controls", "daemon.wait", 1),
            ("controls", "master.wait", 4),
            ("controls", "time.sleep", 2),
            ("forward", "app.wait", 1),
            ("forward", "p.communicate", 1),
            ("forward", "time.sleep", 1),
        )),
        ("apps-extra.py", "Ansible and browser process/forward lifecycle", (
            ("ansible", "lab.run", 1),
            ("browser", "lab.run", 1),
            ("browser", "p.wait", 2),
            ("browser", "socket.create_connection", 1),
            ("browser", "time.sleep", 1),
        )),
        ("configuration.py", "OpenSSH oracle execution and loopback echo", (
            ("<module>", "srv.settimeout", 1),
            ("case", "lab.run", 1),
            ("echo", "c.settimeout", 1),
        )),
        ("distcase.py", "stripped binary stream/dashboard observation", (
            ("dashboard", "http.client.HTTPConnection", 1),
            ("dashboard", "time.sleep", 1),
            ("streaming", "p.communicate", 1),
            ("streaming", "p.wait", 1),
        )),
        ("enrollment.py", "admission, restart, revocation and listener teardown", (
            ("<module>", "p.communicate", 1),
            ("<module>", "sock.settimeout", 1),
            ("<module>", "srv.settimeout", 1),
            ("go", "lab.run", 1),
            ("ready", "time.sleep", 1),
        )),
        ("lab.py", "disposable daemon startup, IPC and cleanup", (
            ("Lab.close", "p.wait", 2),
            ("Lab.grant", "run", 1),
            ("Lab.stopnode", "p.wait", 1),
            ("Lab.wait_grant", "time.sleep", 1),
            ("run", "subprocess.run", 1),
        )),
        ("limits.py", "idle and saturation container lifetime", (
            ("run", "functools.partial", 1),
        )),
        ("net.py", "namespace setup, path observation and relay recovery", (
            ("NS.__init__", "self.p.wait", 1),
            ("NS.close", "self.p.wait", 1),
            ("Net.case", "time.sleep", 1),
            ("Net.exercise", "time.sleep", 1),
            ("Net.interrupt", "fut.result", 1),
            ("Net.interrupt", "time.sleep", 2),
            ("Net.launch", "time.sleep", 1),
            ("Net.sample", "time.sleep", 1),
            ("Net.setup", "socket.create_connection", 1),
            ("clean", "p.wait", 2),
            ("command", "subprocess.run", 1),
            ("worker.execute", "p.wait", 2),
            ("worker.execute", "socket.create_connection", 2),
            ("worker.execute", "subprocess.run", 1),
            ("worker.execute", "time.sleep", 1),
            ("worker.execute", "urllib.request.urlopen", 1),
        )),
        ("network.py", "bounded Docker impairment campaigns", (
            ("run", "schedule", 3),
            ("run.schedule.execute", "ctx.run", 1),
        )),
        ("open.py", "connection loss and reconnect measurement", (
            ("<module>", "p.wait", 1),
        )),
        ("perf.py", "private transport sampling and benchmark child cleanup", (
            ("cleanup", "server.wait", 1),
            ("done", "p.wait", 1),
            ("measure", "time.sleep", 1),
            ("small", "lab.run", 1),
            ("snapshot", "time.sleep", 1),
            ("snapshot", "urllib.request.urlopen", 1),
        )),
        ("routing.py", "daemon readiness and routing subprocess deadline", (
            ("<module>", "time.sleep", 2),
            ("case", "lab.run", 1),
        )),
        ("tls.py", "fixture TLS endpoint and startup", (
            ("<module>", "time.sleep", 1),
            ("loop", "c.settimeout", 1),
        )),
        ("versioncase.py", "prior client command and daemon IPC", (
            ("Mixed.grant", "lab.run", 1),
            ("command", "lab.run", 1),
        )),
    )
    for caller, callee, count in sites
)


ALLOWANCES = (
    *SSH_FIXTURE_ALLOWANCES,
    Allowance(
        "apps/myelin/node-image/tinygrad_worker.py",
        "fetch_whole",
        "urllib.request.urlopen",
        1,
        "model download request deadline",
    ),
    Allowance(
        "apps/myelin/node-image/tinygrad_worker.py",
        "CpuLineSampler._run",
        "self._stop.wait",
        1,
        "cpu sampler poll interval",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/ordered_acceptance.py", "probe",
        "subprocess.run", 1, "bounded external image metadata probe",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/scripted_provider.py", "Handler.parse_request",
        "self.state.create_release.wait", 1, "scripted withheld SSH banner",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/scripted_provider.py", "Handler.do_GET",
        "state.offer_release.wait", 1, "scripted withheld offer response",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/scripted_provider.py", "Handler.do_PUT",
        "state.create_release.wait", 2, "scripted withheld create acceptance and response",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/scripted_provider.py", "Handler.do_DELETE",
        "state.delete_release.wait", 1, "scripted withheld delete response",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/scripted_provider.py", "Handler.do_DELETE",
        "time.sleep", 1, "scripted slow external delete response",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/scripted_provider.py", "run_process",
        "process.wait", 3, "test process completion and owned terminate/kill/reap",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/scripted_provider.py", "retained_owner_loss",
        "time.sleep", 1, "bounded external cleanup ownership observation",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/scripted_provider.py", "retained_cleanup_gate.request",
        "urllib.request.urlopen", 1, "loopback fixture request deadline",
    ),
    Allowance(
        "tools/myelin-e2e-fuzz/scripted_provider.py", "retained_cleanup_gate",
        "provider.wait", 2, "owned fixture terminate/kill/reap",
    ),
    Allowance(
        "tools/swactor-machine/browser-control.py", "main",
        "peer.settimeout", 1, "disposable fixture control socket deadline",
    ),
    Allowance(
        "tools/swactor-machine/d09-power-cut.py", "Disks.reset",
        "subprocess.run", 1, "bounded filesystem formatting between VM trials",
    ),
    Allowance(
        "tools/swactor-machine/d09-power-cut.py", "observe_boot",
        "time.sleep", 1, "deadline-bound QEMU exit observation after pipe closure",
    ),
    Allowance(
        "tools/swactor-machine/d09-power-cut.py", "emergency_reap",
        "proc.wait", 1, "bounded reap of the owned VM on error",
    ),
    Allowance(
        "tools/swactor-machine/d09-power-cut.py", "boot",
        "monitor_sock.settimeout", 1, "bounded QEMU monitor socket operations",
    ),
    Allowance(
        "tools/swactor-machine/d09-power-cut.py", "boot",
        "proc.wait", 1, "bounded reap and exit-status check after the intended VM cut",
    ),
    Allowance(
        "tools/omp_guard.py", "wait_exit", "time.sleep", 1,
        "external terminal child exit observation",
    ),
    Allowance(
        "tools/omp_guard.py", "main", "time.sleep", 4,
        "external terminal startup and input pacing",
    ),
    Allowance(
        "tools/omp_guard.py", "main.maybe_fire", "time.sleep", 1,
        "external terminal input pacing",
    ),
)


class TimingVisitor(ast.NodeVisitor):
    def __init__(self, path: str) -> None:
        self.path = path
        self.aliases: dict[str, str] = {}
        self.scopes: list[str] = []
        self.occurrences: defaultdict[tuple[str, str], int] = defaultdict(int)
        self.violations: list[str] = []

    def visit_Import(self, node: ast.Import) -> None:
        for name in node.names:
            if name.asname:
                self.aliases[name.asname] = name.name
            else:
                root = name.name.split(".", 1)[0]
                self.aliases[root] = root

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        if node.module is not None:
            for name in node.names:
                self.aliases[name.asname or name.name] = f"{node.module}.{name.name}"

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self.scopes.append(node.name)
        self.generic_visit(node)
        self.scopes.pop()

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self.scopes.append(node.name)
        self.generic_visit(node)
        self.scopes.pop()

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self.scopes.append(node.name)
        self.generic_visit(node)
        self.scopes.pop()

    def visit_Call(self, node: ast.Call) -> None:
        callee = self._callee(node.func)
        if callee is not None and self._is_guarded(node, callee):
            caller = ".".join(self.scopes) or "<module>"
            key = (caller, callee)
            self.occurrences[key] += 1
            occurrence = self.occurrences[key]
            allowance = next(
                (
                    item
                    for item in ALLOWANCES
                    if item.path == self.path
                    and item.caller == caller
                    and item.callee == callee
                ),
                None,
            )
            if allowance is None:
                self.violations.append(
                    f"{self.path}:{node.lineno}: unapproved timing primitive "
                    f"`{callee}` in `{caller}`"
                )
            elif occurrence > allowance.calls:
                self.violations.append(
                    f"{self.path}:{node.lineno}: timing occurrence {occurrence} exceeds "
                    f"the {allowance.calls} audited call(s) in `{caller}` "
                    f"(`{allowance.purpose}`)"
                )
        self.generic_visit(node)

    def _callee(self, node: ast.expr) -> str | None:
        parts: list[str] = []
        while isinstance(node, ast.Attribute):
            parts.append(node.attr)
            node = node.value
        if not isinstance(node, ast.Name):
            return None
        root = self.aliases.get(node.id, node.id)
        return ".".join((root, *reversed(parts)))

    @staticmethod
    def _is_guarded(node: ast.Call, callee: str) -> bool:
        if any(keyword.arg == "timeout" for keyword in node.keywords):
            return True
        return callee in {"asyncio.sleep", "asyncio.wait_for", "time.sleep"} or callee.endswith(
            (".set_read_timeout", ".set_write_timeout", ".settimeout", ".wait")
        )


def python_sources() -> list[Path]:
    sources: list[Path] = []
    for source_root in SOURCE_ROOTS:
        for path in (ROOT / source_root).rglob("*.py"):
            if not SKIPPED_PARTS.intersection(path.parts):
                sources.append(path)
    return sorted(sources)


def check_source(path: Path) -> list[str]:
    relative = path.relative_to(ROOT).as_posix()
    source = path.read_text(encoding="utf-8")
    syntax = ast.parse(source, filename=relative)
    visitor = TimingVisitor(relative)
    visitor.visit(syntax)
    return visitor.violations


def self_test() -> None:
    visitor = TimingVisitor("probe.py")
    visitor.visit(ast.parse("import time as clock\ndef work():\n    clock.sleep(1)\n"))
    assert visitor.violations == [
        "probe.py:3: unapproved timing primitive `time.sleep` in `work`"
    ]

    overage = TimingVisitor("apps/myelin/node-image/tinygrad_worker.py")
    overage.visit(
        ast.parse(
            "import urllib.request\n"
            "def fetch_whole():\n"
            "    urllib.request.urlopen('https://example.invalid', timeout=1)\n"
            "    urllib.request.urlopen('https://example.invalid', timeout=1)\n"
        )
    )
    assert overage.violations == [
        "apps/myelin/node-image/tinygrad_worker.py:4: timing occurrence 2 "
        "exceeds the 1 audited call(s) in "
        "`fetch_whole` "
        "(`model download request deadline`)"
    ]


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        return 0
    if sys.argv[1:]:
        print("usage: timeout-policy.py [--self-test]", file=sys.stderr)
        return 2

    self_test()

    violations = [violation for path in python_sources() for violation in check_source(path)]
    if violations:
        print("Python timeout policy violations:", file=sys.stderr)
        print("\n".join(violations), file=sys.stderr)
        return 1
    print("python-timeout-policy: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
