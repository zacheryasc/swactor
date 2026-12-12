"""Exercise the stripped build, including live streams and capability changes."""

import hashlib
from http.client import HTTPConnection
from pathlib import Path
import random
import re
import select
import subprocess as sp
import time

from lab import Lab, SSH, SCP, SFTP, popen, result, run

TIERS = [("native", ["-F", "/home/alice/empty"]), ("bridged", ["-A"])]


def dashboard(tier):
    log = Path("/tmp/bob.log").read_text()
    port = re.search(r"Dashboard: http://127\.0\.0\.1:(\d+)/", log)
    if not port:
        print("No loopback dashboard address in daemon log")
        return
    marker = b"shell/" if tier == "native" else b"ssh-bridge"
    deadline = time.monotonic() + 6
    while True:
        conn = HTTPConnection("127.0.0.1", int(port[1]), timeout=3)
        try:
            conn.request("GET", "/api/view/switchboard/observability")
            response = conn.getresponse()
            seen = marker in response.read()
        finally:
            conn.close()
        if seen or time.monotonic() >= deadline:
            print("dashboard", tier, response.status, marker, seen)
            return
        time.sleep(0.3)


def streaming(tier, flags):
    args = [*flags, "laptop", "cat"]
    explain = run([SSH, "--explain", *args])
    print("stream", tier, explain.returncode, explain.stdout, explain.stderr)
    with popen([SSH, *args], stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE) as p:
        p.stdin.write(b"hello\n")
        p.stdin.flush()
        echo = b""
        deadline = time.monotonic() + 18
        while (
            len(echo) < 6
            and select.select([p.stdout], [], [], max(0, deadline - time.monotonic()))[
                0
            ]
        ):
            chunk = p.stdout.read1(6 - len(echo))
            if not chunk:
                break
            echo += chunk
        if echo == b"hello\n":
            dashboard(tier)
        try:
            tail, err = p.communicate(timeout=15)
        except sp.TimeoutExpired:
            p.kill()
            p.wait()
            return False
        print("live echo", tier, echo, tail, p.returncode, err[:300])
        return (
            not explain.returncode
            and f"tier: {tier}".encode() in explain.stdout
            and (echo, tail, err, p.returncode) == (b"hello\n", b"", b"", 0)
        )


def exercise(nodes):
    run(["touch", "empty"], check=True)
    blob = random.Random(2026).randbytes(65539)
    checks = {}
    for tier, flags in TIERS:
        checks[tier + " stream"] = streaming(tier, flags)
    for mode in ("shell", "shell,telemetry"):
        if mode != "shell":
            for user, peer in [("alice", "bob"), ("bob", "alice")]:
                grant = nodes.grant(user, peer, mode)
                print("grant", user, mode, grant.returncode, grant.stderr[:240])
                checks[user + " grant"] = not grant.returncode
        for tier, flags in TIERS:
            args = [SSH, *flags, "laptop", "cat; printf diagnostic >&2; exit 37"]
            r = run(args, data=blob)
            print(mode, args, r.returncode, r.stdout == blob, r.stderr[:240])
            checks[f"{mode} {tier}"] = (r.returncode, r.stdout, r.stderr) == (
                37,
                blob,
                b"diagnostic",
            )
    run(["sh", "-c", "cat >fixture.bin"], data=blob, check=True)
    for args, data, user, path in [
        ([SCP, "fixture.bin", "laptop:scped.bin"], b"", "bob", "scped.bin"),
        (
            [SFTP, "-b", "-", "laptop"],
            b"get scped.bin returned.bin\n",
            "alice",
            "returned.bin",
        ),
    ]:
        r = run(args, data=data)
        contents = run(["cat", path], user)
        print(
            args,
            r.returncode,
            r.stderr,
            user,
            path,
            hashlib.sha256(contents.stdout).hexdigest(),
        )
        checks[path] = (
            not r.returncode and not contents.returncode and contents.stdout == blob
        )
    result(
        "D02",
        all(checks.values()),
        f"Live cat and exact stdout, stderr, exit 37; {len(blob)} bytes sha256={hashlib.sha256(blob).hexdigest()}; {checks}",
    )


if __name__ == "__main__":
    lab = Lab().start()
    try:
        exercise(lab)
    finally:
        lab.close()
