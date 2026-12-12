import json
import socket
import subprocess as sp
import time
from pathlib import Path

if (
    Path(__file__).resolve().parent != Path("/opt/sb")
    or not Path("/.dockerenv").exists()
    or {name for _, name in socket.if_nameindex()} != {"lo"}
):
    raise RuntimeError("Run qualify.py, not a case outside its isolated Docker lab")

BIN = "/opt/sb/bin/"
SB = BIN + "switchboard"
SSH = BIN + "ssh"
SCP = BIN + "scp"
SFTP = BIN + "sftp"


def env(user="alice"):
    h = "/home/" + user
    return dict(
        HOME=h,
        USER=user,
        LOGNAME=user,
        XDG_DATA_HOME=h + "/data",
        XDG_RUNTIME_DIR=h + "/runtime",
        PATH="/usr/bin:/bin",
        SHELL="/bin/sh",
        SWITCHBOARD_SSH_NO_DIRECT="1",
        SWITCHBOARD_SSH_BRIDGE="1",
        LANG="C.UTF-8",
        TERM="xterm",
    )


def opts(user="alice", extra=None):
    e = env(user)
    e.update(extra or {})
    for k in list(e):
        if e[k] is None:
            del e[k]
    return dict(
        user=user, group=user, extra_groups=[], cwd="/home/" + user, env=e, umask=0o077
    )


def run(args, user="alice", data=b"", timeout=18, extra=None, check=False):
    return sp.run(
        args,
        **opts(user, extra),
        input=data,
        capture_output=True,
        timeout=timeout,
        check=check,
    )


def popen(args, user="alice", extra=None, **kw):
    return sp.Popen(args, **opts(user, extra), **kw)


class Lab:
    def __init__(self):
        self.procs = {}
        self.ids = {}
        self.names = {"alice": "origin", "bob": "laptop", "carol": "tablet"}

    def startrelay(self):
        self.relay = sp.Popen(
            ["/opt/sb/relay"],
            user="nobody",
            group="nogroup",
            extra_groups=[],
            stdout=sp.PIPE,
        )
        assert self.relay.stdout.readline().startswith(b"relay ")

    def startnode(self, u, bridge=True):
        e = {"SWITCHBOARD_SSH_BRIDGE": "1" if bridge else None}
        with open("/tmp/" + u + ".log", "ab") as log:
            self.procs[u] = popen(
                [SB, "--name", self.names[u]],
                u,
                e,
                stdout=log,
                stderr=log,
                stdin=sp.DEVNULL,
            )

    def stopnode(self, u):
        p = self.procs[u]
        p.terminate()
        p.wait(5)

    def register(self, users):
        for u in users:
            k = run([SB, "identity"], u, check=True).stdout.decode().strip()
            assert len(k) == 64
            self.ids[u] = k
        assert len(set(self.ids.values())) == len(users)
        for u in users:
            names = {self.names[t]: self.ids[t] for t in users if t != u}
            content = json.dumps(dict(version=1, node=self.ids[u], names=names)) + "\n"
            run(
                ["sh", "-ec", "cat >data/switchboard/names.json"],
                u,
                content.encode(),
                check=True,
            )
            cfg = "".join(
                f"Host {self.names[t]}\n    User {t}\n    BatchMode yes\n    StrictHostKeyChecking yes\n"
                for t in users
                if t != u
            )
            run(
                [
                    "sh",
                    "-ec",
                    'cat >.ssh/config; printf "# fixture\\n" >.ssh/known_hosts',
                ],
                u,
                cfg.encode(),
                check=True,
            )

    def grant(self, u, t, caps="shell"):
        return run(
            [SB, "grant", self.ids[t], "--caps", caps, "--label", self.names[t]],
            u,
            timeout=8,
        )

    def wait_grant(self, u, t):
        deadline = time.monotonic() + 45
        while True:
            r = self.grant(u, t)
            if not r.returncode:
                return
            if time.monotonic() > deadline or self.procs[u].poll() is not None:
                print(r.stderr, Path("/tmp/" + u + ".log").read_text()[-900:])
                r.check_returncode()
            time.sleep(0.08)

    def start(self, users=("alice", "bob"), bridge=True):
        self.startrelay()
        self.register(users)
        for u in users:
            self.startnode(u, bridge)
        for u in users:
            for t in users:
                if u == t:
                    continue
                self.wait_grant(u, t)
        return self

    def close(self):
        for p in [*self.procs.values(), self.relay]:
            if p.poll() is None:
                p.terminate()
        for p in [*self.procs.values(), self.relay]:
            try:
                p.wait(3)
            except sp.TimeoutExpired:
                p.kill()
                p.wait()


def result(case, ok, evidence):
    print(
        "RESULT",
        json.dumps(dict(id=case, status="PASS" if ok else "FAIL", evidence=evidence)),
        flush=True,
    )
