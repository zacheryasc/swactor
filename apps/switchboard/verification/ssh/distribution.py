"""Distribution matrix. The builder records D01 from the actual Cargo invocation."""

import json


def upgrade_part(ok, evidence):
    # D17 spans the package reinstall and both directions of the binary transition.
    print("UPGRADE", json.dumps(dict(ok=ok, evidence=evidence)))


def run(ctx):
    parts = {}

    def transition(label, script, *args, **kwargs):
        completed = ctx.run(label, script, *args, **kwargs)
        for line in completed.stdout.splitlines():
            if line.startswith("UPGRADE "):
                parts[label] = json.loads(line.removeprefix("UPGRADE "))

    ctx.suite(
        [
            lambda: ctx.run("distcase", "distcase.py", binary="dist"),
            lambda: transition("D", "D.py", bundle=True),
            lambda: ctx.run("older-client", "versioncase.py", "client"),
            lambda: transition("upgrade-alice", "versioncase.py", "alice", prior=True),
            lambda: transition("upgrade-bob", "versioncase.py", "bob", prior=True),
        ]
    )
    status = "PASS"
    evidence = []
    for label in ("D", "upgrade-alice", "upgrade-bob"):
        if label not in parts:
            if status != "FAIL":
                status = "BLOCKED"
            evidence.append(f"{label}: missing upgrade observation; see job log")
        else:
            if not parts[label]["ok"]:
                status = "FAIL"
            evidence.append(parts[label]["evidence"])
    ctx.record("D17", status, "; ".join(evidence))
    ctx.record(
        "D20",
        "BLOCKED",
        "Linux Docker lab only; macOS and Windows runtimes unavailable.",
    )
