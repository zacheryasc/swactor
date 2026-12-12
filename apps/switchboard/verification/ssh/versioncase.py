"""Real prior OpenSSH client and mixed Switchboard client/daemon builds."""

import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess as sp
import sys

from distribution import upgrade_part
from lab import BIN, SB, SSH, Lab, popen, result, run


def command(*args, extra=None):
    r = run(list(args), extra=extra, timeout=45)
    print(args, r.returncode, r.stdout[:420], r.stderr[:300])
    return r


def client():
    older = Path("/opt/sb/oldssh")
    if not older.exists():
        print(
            'RESULT {"id":"D13","status":"BLOCKED","evidence":"No older OpenSSH client supplied."}'
        )
        return
    previous = command(older, "-V")
    current = command("/usr/bin/ssh", "-V")

    def version(r):
        return tuple(
            map(int, re.search(rb"OpenSSH_(\d+)\.(\d+)p(\d+)", r.stderr).groups())
        )

    nodes = Lab().start()
    try:
        env = {"SWITCHBOARD_SSH_OPENSSH": str(older)}
        banner = command(SSH, "-V", extra=env)
        command(SSH, "--explain", "-A", "laptop", "id -un", extra=env)
        session = command(SSH, "-A", "laptop", "id -un; exit 37", extra=env)
        ok = (
            not previous.returncode
            and not current.returncode
            and version(previous) < version(current)
            and (banner.returncode, banner.stderr) == (0, previous.stderr)
            and (session.returncode, session.stdout) == (37, b"bob\n")
        )
        result(
            "D13",
            ok,
            f"Older client override: {banner.stderr.strip()!r} vs stock {current.stderr.strip()!r}; bridge id -un rc={session.returncode}, stdout={session.stdout!r}",
        )
    finally:
        nodes.close()


def snapshot(user):
    files = [".ssh/config", ".ssh/known_hosts", "data/switchboard/names.json"]
    return [
        hashlib.sha256((Path("/home") / user / f).read_bytes()).digest() for f in files
    ]


class Mixed(Lab):
    def __init__(self, old_user, previous):
        super().__init__()
        self.old_user = old_user
        self.previous = previous

    def binary(self, user):
        return self.previous if user == self.old_user else SB

    def register(self, users):
        super().register(users)
        self.before = snapshot(self.old_user)

    def startnode(self, user, bridge=True):
        with open("/tmp/" + user + ".log", "ab") as log:
            self.procs[user] = popen(
                [self.binary(user), "--name", self.names[user]],
                user,
                stdout=log,
                stderr=log,
                stdin=sp.DEVNULL,
            )

    def grant(self, user, target, caps="shell,telemetry"):
        return run(
            [
                self.binary(user),
                "grant",
                self.ids[target],
                "--caps",
                caps,
                "--label",
                self.names[target],
            ],
            user,
            timeout=10,
        )


def sessions():
    results = []
    for flags in (["-F", "/home/alice/empty"], ["-A"]):
        args = [*flags, "laptop", "id -un; exit 37"]
        command(SSH, "--explain", *args)
        results.append(command(SSH, *args))
    return results


def local_mismatch(nodes, old, new):
    grant = Lab.grant(nodes, "alice", "bob", "shell,telemetry")
    print("grant with current client", grant.returncode, grant.stderr[:300])
    native, bridge = sessions()

    def rejected(r, code):
        return (
            r.returncode == code
            and old in r.stderr
            and new in r.stderr
            and b"restart" in r.stderr
        )

    # Both transports now use the local daemon. The pre-shim daemon cannot
    # open a bridge, and strict mode must not fall back to ordinary SSH.
    nodes.stopnode("alice")
    nodes.old_user = None
    nodes.startnode("alice")
    nodes.wait_grant("alice", "bob")
    recovered = sessions()
    ok = (
        old != new
        and rejected(grant, 1)
        and rejected(native, 255)
        and not native.stdout
        and bridge.returncode == 255
        and not bridge.stdout
        and b"strict mode" in bridge.stderr
        and all((r.returncode, r.stdout) == (37, b"bob\n") for r in recovered)
    )
    result(
        "D18",
        ok,
        f"Current client against prior local daemon: grant rc={grant.returncode}, native rc={native.returncode} {native.stderr[:300]!r}; strict bridge rc={bridge.returncode}; native and bridge after daemon upgrade={[(r.returncode, r.stdout) for r in recovered]}",
    )


def remote_mismatch(old):
    # Unlike the local build check, an older peer may not understand a newer
    # shell frame. Keep the actual outcome separate from option delegation.
    native, bridge = sessions()
    with open("/etc/hosts", "a") as hosts:
        print("127.0.0.1 laptop", file=hosts)
    checks = {}
    for flags, mask in [
        (["-o", "ConnectTimeout=3"], "0x2"),
        (["-o", "ServerAliveInterval=5"], "0x4"),
        (["-4"], "0x2"),
    ]:
        args = ["-F", "/home/alice/empty", *flags, "laptop", "id -un; exit 37"]
        env = {"SWITCHBOARD_SSH_NO_DIRECT": None}
        explain = command(SSH, "--explain", *args, extra=env)
        actual = command(SSH, *args, extra=env)
        warning = f"peer lacks required native features {mask}".encode()
        checks[flags[-1]] = (
            not explain.returncode
            and b"tier: direct" in explain.stdout
            and warning in explain.stdout
            and actual.returncode == 255
            and warning in actual.stderr
            and b"Connection refused" in actual.stderr
        )
    result(
        "P22",
        all(checks.values()),
        f"Peer {old.decode()}: delegation warning and real loopback refusal by option={checks}. Separate plain native rc={native.returncode} {native.stderr[:200]!r}; bridge rc={bridge.returncode} {bridge.stderr[:200]!r}",
    )


def mixed(user):
    prior = Path("/opt/sb/previous")
    prior.mkdir()
    exe = prior / "switchboard"
    os.link("/opt/sb/lanrelay", exe)
    shutil.copyfile(BIN + "bootstrap.json", prior / "bootstrap.json")
    old = command(exe, "--version").stdout.strip()
    new = command(SB, "--version").stdout.strip()
    identity = run([exe, "identity"], user, check=True).stdout
    nodes = Mixed(user, exe).start()
    try:
        run(["touch", "empty"], check=True)
        if user == "alice":
            local_mismatch(nodes, old, new)
        else:
            remote_mismatch(old)
    finally:
        nodes.close()
    same_id = (
        nodes.ids[user].encode() == identity.strip()
        and run([SB, "identity"], user, check=True).stdout == identity
    )
    unchanged = snapshot(user) == nodes.before
    upgrade_part(
        bool(old and new and old != new and same_id and unchanged),
        f"{user} prior {old.decode()} to current {new.decode()}: same identity={same_id}, SSH files and names unchanged={unchanged}",
    )


if __name__ == "__main__":
    if not Path("/.dockerenv").exists():
        raise SystemExit("Run inside the disposable Docker lab only")
    if sys.argv[1] == "client":
        client()
    else:
        mixed(sys.argv[1])
