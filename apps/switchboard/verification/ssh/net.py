"""Live topology probes. Run only in a disposable, network-none Docker fixture."""

import concurrent.futures as cf
import hashlib
import json
import os
from pathlib import Path
import random
import re
import select
import shlex
import socket
import subprocess as sp
import sys
import threading
import time
import traceback
import urllib.request as web

from lab import BIN, SB, SFTP, SSH, Lab, opts, run


class Unverified(Exception):
    """The application succeeded but its transport could not be attributed."""


def selected(row):
    return next((p for p in row["paths"] if p["selected"]), None)


def report(status, evidence):
    print("METRIC", json.dumps(dict(status=status, evidence=evidence)), flush=True)


def command(*args):
    if len(args) == 1:
        args = shlex.split(args[0])
    r = sp.run(args, capture_output=True, timeout=10)
    if r.returncode:
        raise RuntimeError((args, r.returncode, r.stderr.decode()[:350]))
    return r.stdout.decode()


def exact(p, n, limit=15):
    result = bytearray()
    deadline = time.monotonic() + limit
    while len(result) < n:
        if not select.select([p.stdout], [], [], max(0, deadline - time.monotonic()))[
            0
        ]:
            raise TimeoutError((len(result), n))
        part = os.read(p.stdout.fileno(), n - len(result))
        if not part:
            raise RuntimeError(
                (
                    "eof",
                    p.poll(),
                    os.read(p.stderr.fileno(), 350)
                    if select.select([p.stderr], [], [], 1)[0]
                    else b"",
                )
            )
        result.extend(part)
    return bytes(result)


def transfer(p, n):
    data = random.Random(713 + n).randbytes(n)

    def send():
        p.stdin.write(data)
        p.stdin.flush()

    with cf.ThreadPoolExecutor(1) as pool:
        sending = pool.submit(send)
        try:
            out = exact(p, n)
        except (RuntimeError, TimeoutError):
            clean(p)
            raise
        sending.result()
    assert out == data, "echo differs from input"
    return hashlib.sha256(out).hexdigest()


def clean(p):
    if p and p.poll() is None:
        p.terminate()
        try:
            p.wait(3)
        except sp.TimeoutExpired:
            p.kill()
            p.wait()


def worker():
    children = {}

    def serve(s):
        while True:
            c, _ = s.accept()
            with c:
                while chunk := c.recv(16384):
                    c.sendall(chunk)

    def execute(op, *a):
        if op == "cmd":
            return command(*a)
        if op == "echo":
            s = socket.socket()
            s.bind(("127.0.0.1", 0))
            s.listen()
            threading.Thread(target=serve, args=(s,), daemon=True).start()
            return s.getsockname()[1]
        if op in ["start", "run"]:
            key, args = a
            args = [
                "setpriv",
                "--ambient-caps=-all",
                "--inh-caps=-all",
                "--no-new-privs",
            ] + args
            if op == "run":
                r = sp.run(
                    args, capture_output=True, timeout=50 if key == "test" else 18
                )
                return [r.returncode, r.stdout.decode()[:650], r.stderr.decode()[:550]]
            streams = dict(stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE)
            if key == "node":
                with open("node.log", "wb") as f:
                    children[key] = sp.Popen(
                        args,
                        stdin=sp.DEVNULL,
                        stdout=f,
                        stderr=f,
                        start_new_session=True,
                    )
                return children[key].pid
            children[key] = sp.Popen(args, **streams, start_new_session=True)
            return children[key].pid
        if op == "via":
            target, n = a
            with socket.create_connection(("127.0.0.1", target), timeout=5) as c:
                data = random.Random(713 + n).randbytes(n)
                c.sendall(data)
                out = bytearray()
                while len(out) < n:
                    chunk = c.recv(n - len(out))
                    if not chunk:
                        break
                    out += chunk
                assert out == data, (len(out), n)
                return hashlib.sha256(out).hexdigest()
        if op == "slow":
            port = a[0]
            data = random.Random(834).randbytes(1048576)
            with socket.create_connection(("127.0.0.1", port), timeout=19) as c:
                for i in range(0, len(data), 16384):
                    part = data[i : i + 16384]
                    c.sendall(part)
                    reply = bytearray()
                    while len(reply) < len(part):
                        piece = c.recv(len(part) - len(reply))
                        if not piece:
                            raise EOFError(i)
                        reply.extend(piece)
                    assert reply == part
                    Path("progress").write_text(str(i + len(part)))
                    time.sleep(0.03)
            return hashlib.sha256(data).hexdigest()
        if op == "finish":
            p = children["cli"]
            rc = p.wait(30)
            return [rc, p.stderr.read(400).decode(errors="replace")]
        if op == "send":
            return transfer(children["cli"], a[0])
        if op == "end":
            p = children["cli"]
            p.stdin.close()
            rc = p.wait(10)
            return [rc, p.stderr.read(350).decode(errors="replace")]
        if op == "stop":
            p = children.get(a[0])
            clean(p)
            return p.returncode if p else None
        if op == "get":
            f = Path("node.log").read_text()
            url = (
                re.findall(r"Dashboard: (http://\S+/)", f)[-1]
                + "api/view/switchboard/observability"
            )
            d = json.load(web.urlopen(url, timeout=3))
            return [
                x["observation"]
                for prod in d["producers"]
                for x in prod["wire"]["rows"]
                if not x["stale"]
                and x["observation"]["connected"]
                and (
                    "shell/" in x["observation"]["service_alpn"]
                    or "/bridge/" in x["observation"]["service_alpn"]
                    or "/forward/" in x["observation"]["service_alpn"]
                )
            ]
        if op == "alive":
            return children["node"].poll()
        if op == "log":
            return Path("node.log").read_text()[-540:]
        raise ValueError(op)

    with socket.socket(fileno=int(sys.argv[2])) as channel:
        fd = os.open("/proc/self/ns/net", os.O_RDONLY)
        socket.send_fds(channel, [b"1"], [fd])
        os.close(fd)
    print(json.dumps([True, os.getpid()]), flush=True)
    try:
        for line in sys.stdin:
            try:
                r = [True, execute(*json.loads(line))]
            except Exception as e:
                r = [False, repr(e)]
            print(json.dumps(r), flush=True)
    finally:
        for p in reversed(list(children.values())):
            clean(p)


class NS:
    def __init__(self, u=None, shared=False):
        options = opts(u) if u else {}
        if u:
            options["env"]["PATH"] = "/usr/sbin:/usr/bin:/sbin:/bin"
        args = [] if shared else ["unshare", "-Unc", "--keep-caps"]
        parent, child = socket.socketpair()
        self.p = sp.Popen(
            args + ["/usr/bin/python3", "-u", __file__, "worker", str(child.fileno())],
            **options,
            pass_fds=[child.fileno()],
            stdin=sp.PIPE,
            stdout=sp.PIPE,
            text=True,
        )
        child.close()
        with parent:
            fds = socket.recv_fds(parent, 1, 1)[1]
        if not fds:
            raise RuntimeError(f"private namespace creation failed: {self.p.wait(5)}")
        self.fd = fds[0]
        self.name = "q" + str(self.p.pid)
        Path("/run/netns").mkdir(exist_ok=True)
        os.symlink(f"/proc/self/fd/{self.fd}", f"/run/netns/{self.name}")
        self.pid = self.read()
        self.cmd("ip link set lo up") if not shared else None

    def read(self):
        if not select.select([self.p.stdout], [], [], 55)[0]:
            raise TimeoutError("namespace rpc")
        line = self.p.stdout.readline()
        if not line:
            raise RuntimeError(("namespace exit", self.p.poll()))
        ok, v = json.loads(line)
        if not ok:
            raise RuntimeError(v)
        return v

    def __call__(self, *args):
        print(json.dumps(args), file=self.p.stdin, flush=True)
        return self.read()

    def cmd(self, s):
        return self("cmd", s)

    def close(self):
        os.unlink("/run/netns/" + self.name)
        os.close(self.fd)
        self.p.stdin.close()
        try:
            self.p.wait(8)
        except sp.TimeoutExpired:
            clean(self.p)


class Net:
    def __init__(self, scenario):
        self.sc = scenario
        self.ns = []
        self.relay = None
        self.peers = {}
        self.l = Lab()
        self.ifaces = []

    def nsnew(self, *a):
        n = NS(*a)
        self.ns.append(n)
        return n

    def wire(self, left, right, a, b):
        i = len(self.ifaces)
        x, y = f"x{i}", f"y{i}"
        self.ifaces.append(x)
        command(f"ip link add name {x} type veth peer name {y}")
        for ns, j, nn in [(left, x, a), (right, y, b)]:
            if ns:
                sp.run(
                    ["ip", "link", "set", j, "netns", ns.name],
                    pass_fds=[ns.fd],
                    check=True,
                )
                ns.cmd(f"ip link set {j} name {nn}")
                ns.cmd(f"ip link set dev {nn} up")
            else:
                command(f"ip link set {j} master br0")
                command(f"ip link set {j} up")

    def edge(self, u, j, depth, overlap=False, cgn=False):
        endpoint = self.peers[u]
        prev = None
        for i in range(depth + 1):
            cur = endpoint if i == depth else self.nsnew("carol")
            self.wire(prev, cur, "down", "up")
            if i == 0:
                sub = "192.0.2"
                host = 10 + j
            else:
                sub = "100.64.1" if cgn and i == 1 else f"10.{1 if overlap else j}.{i}"
                host = 2
                prev.cmd(f"ip addr add {sub}.1/24 dev down")
            cur.cmd(f"ip addr add {sub}.{host}/24 dev up")
            cur.cmd(f"ip route add default via {sub}.1")
            if i != depth:
                if cur.cmd("sysctl -n net.ipv4.ip_forward").strip() != "1":
                    cur.cmd("sysctl -w net.ipv4.ip_forward=1")
                if self.sc == "symmetric":
                    cur.cmd(
                        "iptables -t nat -A POSTROUTING -o up -p udp -j MASQUERADE --random-fully"
                    )
                cur.cmd("iptables -t nat -A POSTROUTING -o up -j MASQUERADE")
                cur.cmd("iptables -P FORWARD DROP")
                cur.cmd("iptables -A FORWARD -i down -o up -j ACCEPT")
                cur.cmd(
                    "iptables -A FORWARD -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT"
                )
            prev = cur
        print(
            "LINK",
            self.sc,
            u,
            depth,
            endpoint.cmd("ip -br addr show up").strip().replace("\n", "; "),
        )

    def setup(self):
        s = self.sc
        local = s in ["loop", "blocked", "restart", "failure"]
        host = "127.0.0.1" if local else "192.0.2.1"
        if not local:
            command("ip link add name br0 type bridge")
            command("ip addr add 192.0.2.1/24 dev br0")
            command("ip link set br0 up")
        for u in ["alice", "bob"]:
            self.peers[u] = self.nsnew(u, local)
            run(["touch", "empty"], u, check=True)
        if not local:
            depths = {
                "nat": (1, 1),
                "double": (2, 1),
                "double2": (2, 2),
                "cgn": (2, 1),
                "overlap": (1, 1),
                "symmetric": (1, 1),
                "idle": (1, 0),
            }.get(s, (0, 0))
            for j, u in enumerate(self.peers, 1):
                self.edge(u, j, depths[j - 1], s == "overlap", s == "cgn")
            if s in ["dual", "v6", "mixed"]:
                command("ip -6 addr add fd42::1/64 dev br0 nodad")
                for j, u in enumerate(self.peers, 1):
                    if s == "mixed" and j == 1:
                        self.peers[u].cmd("sysctl -w net.ipv6.conf.all.disable_ipv6=1")
                        continue
                    ns = self.peers[u]
                    ns.cmd(f"ip -6 addr add fd42::{j + 1}/64 dev up nodad")
                    if s in ["v6", "mixed"]:
                        ns.cmd("ip -4 addr flush dev up")
                if s == "v6":
                    host = "[fd42::1]"
                if s == "mixed":
                    host = "192.0.2.1"
                    print(
                        "MIXED",
                        [
                            (u, n.cmd("ip -br addr show up"))
                            for u, n in self.peers.items()
                        ],
                    )
            if s == "v4":
                for ns in self.peers.values():
                    ns.cmd("sysctl -w net.ipv6.conf.all.disable_ipv6=1")
        if s == "blocked":
            command("iptables -I OUTPUT -p udp -j DROP")
            command("ip6tables -I OUTPUT -p udp -j DROP")
        if s == "denyudp":
            for ns in self.peers.values():
                ns.cmd("iptables -I OUTPUT -p udp -j DROP")
                ns.cmd("ip6tables -I OUTPUT -p udp -j DROP")
        self.url = "http://" + host + ":3340/"
        Path(BIN + "bootstrap.json").write_text(
            json.dumps(
                dict(
                    version=2,
                    peers=[],
                    relay_url=self.url,
                    dashboard={"bind": "127.0.0.1:0"},
                )
            )
        )
        bind = "[::]" if s == "mixed" else host
        self.relay = sp.Popen(
            ["/opt/sb/relay"],
            env={"FIXTURE_BIND": bind + ":3340"},
            user="nobody",
            group="nogroup",
            extra_groups=[],
            stdout=sp.PIPE,
        )
        assert self.relay.stdout.readline().startswith(b"relay "), "relay not ready"
        if s == "mixed":
            for addr in ["192.0.2.1", "fd42::1"]:
                with socket.create_connection((addr, 3340), timeout=3) as c:
                    print("RELAY TCP", c.getpeername())
            Path("/opt/sb/v6").mkdir(exist_ok=True)
            os.link(SB, "/opt/sb/v6/switchboard")
            Path("/opt/sb/v6/bootstrap.json").write_text(
                Path(BIN + "bootstrap.json")
                .read_text()
                .replace("192.0.2.1", "[fd42::1]")
            )
        self.l.register(self.peers)
        self.launch()

    def launch(self):
        for u, ns in self.peers.items():
            ns(
                "start",
                "node",
                [
                    "/opt/sb/v6/switchboard"
                    if self.sc == "mixed" and u == "bob"
                    else SB,
                    "--name",
                    self.l.names[u],
                ],
            )
        for u, t in [("alice", "bob"), ("bob", "alice")]:
            ns = self.peers[u]
            until = time.monotonic() + 12
            while True:
                r = ns(
                    "run",
                    "grant",
                    [
                        SB,
                        "grant",
                        self.l.ids[t],
                        "--caps",
                        "shell,telemetry",
                        "--label",
                        self.l.names[t],
                    ],
                )
                if not r[0]:
                    break
                if time.monotonic() > until or ns("alive") != None:
                    raise RuntimeError((r, ns("log")))
                time.sleep(0.1)

    def close(self):
        for n in reversed(self.ns):
            n.close()
        clean(self.relay)
        # The parent network namespace and its firewall are one-shot Docker fixtures.

    def sample(self, dest, source, mode, where, prior=None, exclude=()):
        token = {"native": "/shell/", "bridge": "/bridge/", "forward": "/forward/"}[
            mode
        ]
        until = time.monotonic() + 8
        while True:
            rows = [
                r
                for r in dest("get")
                if token in r["service_alpn"] and r["peer"] == self.l.ids[source]
            ]
            for r in sorted(rows, key=lambda r: r["generation"], reverse=True):
                if r["generation"] in exclude:
                    continue
                if prior and (
                    r["generation"] != prior["generation"]
                    or r["rx_bytes"] - prior["rx_bytes"] < 65536
                    or r["tx_bytes"] - prior["tx_bytes"] < 65536
                ):
                    continue
                # A bridged connection can be idle between authentication and the first
                # payload. Still exercise the echo when its selection is indeterminate.
                if (
                    r["path_kind"] == "unknown" or not selected(r)
                ) and time.monotonic() + 1 < until:
                    continue
                if (
                    not prior
                    and self.sc
                    not in [
                        "blocked",
                        "denyudp",
                        "failure",
                        "symmetric",
                        "double",
                        "double2",
                        "nat",
                        "cgn",
                        "overlap",
                        "mixed",
                    ]
                    and r["path_kind"] != "direct"
                    and time.monotonic() + 4 < until
                ):
                    continue
                out = {
                    k: r[k]
                    for k in [
                        "peer",
                        "service_alpn",
                        "generation",
                        "path_epoch",
                        "path_kind",
                        "rx_bytes",
                        "tx_bytes",
                        "paths",
                    ]
                }
                print("WIRE", self.sc, mode, where, json.dumps(out))
                return out
            if time.monotonic() > until:
                print("MISSING TRANSPORT", rows[:1])
                return None
            time.sleep(0.15)

    def case(self, mode="native", rev=False, cut=False, change=False):
        src, tgt = ("bob", "alice") if rev else ("alice", "bob")
        o = self.peers[src]
        d = self.peers[tgt]
        args = [SSH] + (
            ["-A", "-F", "/home/" + src + "/.ssh/config"]
            if mode == "bridge"
            else ["-F", "/home/" + src + "/empty"]
        )
        if mode == "forward":
            args += ["-N", "-L", "127.0.0.1:40037:127.0.0.1:" + str(d("echo"))]
        args += [self.l.names[tgt]] + ([] if mode == "forward" else ["cat"])
        print("CALL", self.sc, mode, src, args, self.l.ids[tgt])
        plan = o("run", "explain", [SSH, "--explain"] + args[1:])
        print("PLAN", plan)
        assert ("tier: bridged" if mode == "bridge" else "tier: native") in plan[1]
        # The opposite direction's pooled shell connection can still be in
        # the last published dashboard frame while the new one is opening.
        previous_connections = (
            {r["generation"] for r in d("get") if r["peer"] == self.l.ids[src]}
            if rev and mode == "native"
            else set()
        )
        o("start", "cli", args)
        try:
            if mode != "forward":
                o("send", 128)
            before = self.sample(d, src, mode, "before", exclude=previous_connections)
            if cut:
                assert self.relay.poll() is None, "relay exited before cut"
                clean(self.relay)
                print("RELAY EXIT", self.relay.returncode)
            if self.sc == "idle":
                router = self.ns[2]
                mappings = router.cmd("conntrack -L -p udp")
                print("MAPPING BEFORE", mappings)
                router.cmd("iptables -t raw -I PREROUTING -p udp -j DROP")
                try:
                    time.sleep(4)
                    remaining = router.cmd("conntrack -L -p udp")
                    print("MAPPING AFTER IDLE", remaining)
                finally:
                    router.cmd("iptables -t raw -D PREROUTING -p udp -j DROP")
            if change:
                o.cmd("ip addr del 192.0.2.11/24 dev up")
                o.cmd("ip addr add 192.0.2.21/24 dev up")
                print("ADDRESS", o.cmd("ip -br addr show up"))
            digest = o("via", 40037, 131072) if mode == "forward" else o("send", 131072)
            after = self.sample(d, src, mode, "after", before)
            if mode == "forward":
                code, err = o("stop", "cli"), "client terminated after verified echo"
            else:
                code, err = o("end")
            print("DATA", self.sc, mode, src, digest, code, err)
            assert code == 0 or mode == "forward" and code in [-15, 130], (code, err)
            if self.sc == "idle" and (
                "src=10.1.1.2 dst=192.0.2.12" not in mappings or remaining.strip()
            ):
                raise Unverified("echo matched but mapping expiration not observed")
            detail = self.attribute(before, after)
            if change:
                if (
                    not selected(before)["remote_addr"].startswith("ip:192.0.2.11:")
                    or not selected(after)["remote_addr"].startswith("ip:192.0.2.21:")
                    or before["path_epoch"] == after["path_epoch"]
                ):
                    raise Unverified(
                        f"echo matched after address removal, migration not attributed: {detail}"
                    )
            return detail
        finally:
            o("stop", "cli")

    def attribute(self, before, after):
        if not before or not after or not selected(after):
            raise Unverified("echo matched, no selected path with counter deltas")
        p = selected(after)
        old = next((v for v in before["paths"] if v["id"] == p["id"]), {})
        if any(p[k] - old.get(k, 0) < 65536 for k in ("rx", "tx")):
            raise Unverified("echo matched, insufficient selected-path traffic")
        kind = after["path_kind"]
        if kind not in ("direct", "relay"):
            raise Unverified("echo matched, path unknown")
        if self.sc in ("denyudp", "blocked", "mixed"):
            assert kind == "relay" and p["remote_addr"].startswith("relay:http://"), p
        if self.sc in ("cut", "cutbridge", "move", "movebridge", "idle"):
            if not selected(before) or before["path_kind"] != "direct":
                raise Unverified(f"echo matched via {kind}, no direct baseline")
        if (
            self.sc
            in (
                "loop",
                "lan",
                "back",
                "backbridge",
                "v4",
                "v6",
                "dual",
                "cut",
                "cutbridge",
            )
            and kind != "direct"
        ):
            raise Unverified(f"echo matched via {kind}, not direct")
        if self.sc == "v4":
            assert p["remote_addr"].startswith("ip:192.0.2."), p
        if self.sc == "v6":
            assert p["remote_addr"].startswith("ip:[fd42:"), p
        return f"{kind} {p['remote_addr']} gen={after['generation']}"

    def interrupt(self, mode):
        s = self.sc
        o, d = self.peers["alice"], self.peers["bob"]
        isforward = mode == "forward"
        payload = random.Random(834).randbytes(1048576)
        if isforward:
            args = [
                SSH,
                "-F",
                "/home/alice/empty",
                "-N",
                "-L",
                "127.0.0.1:40037:127.0.0.1:" + str(d("echo")),
                "laptop",
            ]
            path = Path("/home/alice/progress")
        else:
            run(["sh", "-c", "cat >source"], data=payload, check=True)
            run(["sh", "-c", "cat >batch"], data=b"put source target\n", check=True)
            args = [
                SFTP,
                "-F",
                "/home/alice/.ssh/config",
                "-b",
                "batch",
                "-l",
                "1536",
                "laptop",
            ]
            path = Path("/home/bob/target")
        print("RECOVERY ARGV", args)
        o("start", "cli", args)

        def offset():
            if not path.exists():
                return 0
            return int(path.read_text() or 0) if isforward else path.stat().st_size

        if isforward:
            before = self.sample(d, "alice", "forward", "before")
            pool = cf.ThreadPoolExecutor(1)
            fut = pool.submit(o, "slow", 40037)
            pool.shutdown(wait=False)
        until = time.monotonic() + 34
        while offset() < 65536:
            if time.monotonic() > until:
                raise RuntimeError("no progress")
            time.sleep(0.05)
        if not isforward:
            # Observe in flight, without consuming the transfer waiting for a selection.
            rows = [
                r
                for r in d("get")
                if "/bridge/" in r["service_alpn"] and r["peer"] == self.l.ids["alice"]
            ]
            print("WIRE IN FLIGHT", rows)
            before = max(rows, key=lambda r: r["generation"], default=None)
        marker = offset()
        assert 0 < marker < len(payload), f"missed in-flight interruption: {marker}"
        print("INTERRUPT OFFSET", marker)
        if s == "blocked":
            assert self.relay.poll() is None, "relay already exited"
            clean(self.relay)
            time.sleep(1)
            self.l.startrelay()
            self.relay = self.l.relay
            print("RESTART", self.relay.pid)
        else:
            d.cmd("ip addr del 192.0.2.12/24 dev up")
            d.cmd("ip addr add 192.0.2.22/24 dev up")
            print("ADDRESS CHANGE", d.cmd("ip -br addr show up"))
        if isforward:
            assert fut.result(timeout=30) == hashlib.sha256(payload).hexdigest(), (
                "forward checksum mismatch"
            )
            after = self.sample(d, "alice", "forward", "after", before)
            code = o("stop", "cli")
            assert code in (0, 130, -15), code
            detail = self.attribute(before, after)
            if s == "move" and (
                selected(after)["local_addr"] != "192.0.2.22"
                or after["path_epoch"] == before["path_epoch"]
            ):
                raise Unverified(f"1 MiB echoed, migration not attributed: {detail}")
        else:
            code, err = o("finish")
            received = path.read_bytes()
            print(
                "SFTP FINISH",
                code,
                err,
                len(received),
                hashlib.sha256(received).hexdigest(),
            )
            assert code == 0 and received == payload, (
                code,
                err,
                len(received),
                len(payload),
            )
            if s == "blocked" and (
                not before or before["path_kind"] != "relay" or not selected(before)
            ):
                raise Unverified("1 MiB uploaded without relay attribution")
            detail = "exit 0"
        print("VERIFIED", s, mode, len(payload), hashlib.sha256(payload).hexdigest())
        report("PASS", f"{mode} interrupted at {marker}; 1 MiB matched; {detail}")

    def exercise(self):
        s = self.sc
        if s == "restart":
            for n in self.peers.values():
                n("stop", "node")
            for u, n in self.peers.items():
                n("start", "node", [SB, "--name", self.l.names[u]])
            deadline = time.monotonic() + 12
            for n in self.peers.values():
                while n("run", "ready", [SB, "peers"])[0]:
                    if time.monotonic() > deadline:
                        raise TimeoutError("daemon restart")
                    time.sleep(0.1)
            print("RESTARTED BOTH without re-enrollment or grant")
        if s == "failure":
            assert self.relay.poll() is None
            clean(self.relay)
            for tool in ["iptables", "ip6tables"]:
                command(tool + " -I OUTPUT -p udp -j DROP")
            for mode, args in [
                ("native", ["-F", "/home/alice/empty"]),
                ("bridge", ["-A"]),
            ]:
                begin = time.monotonic()
                rc, out, err = self.peers["alice"](
                    "run", "test", [SSH, *args, "laptop", "true"]
                )
                elapsed = time.monotonic() - begin
                print("NO_PATH", mode, elapsed, rc, out, err)
                expected = (
                    rc == 255
                    and not out
                    and any(
                        word in err.lower()
                        for word in ("timed out", "refused", "unreachable", "no route")
                    )
                )
                report(
                    "PASS" if expected else "FAIL",
                    f"{mode} rc={rc} {elapsed:.2f}s {err.strip()}",
                )
            return
        if s == "idle":
            for name in ["nf_conntrack_udp_timeout", "nf_conntrack_udp_timeout_stream"]:
                print(self.ns[2].cmd(f"sysctl -w net.netfilter.{name}=2"))
        modes = ["native", "bridge"]
        if s in ["loop", "lan", "blocked", "denyudp", "nat", "restart"]:
            modes.append("forward")
        if s in ["cut", "move", "idle", "back"]:
            modes = ["native"]
        if s in ["cutbridge", "movebridge", "backbridge"]:
            modes = ["bridge"]
        calls = [(m, s.startswith("back")) for m in modes]
        if s in ["loop", "lan"]:
            calls.extend([("native", True), ("bridge", True)])
        for mode, reverse in calls:
            label = ("reverse " if reverse else "") + mode
            try:
                detail = self.case(
                    mode,
                    rev=reverse,
                    cut=s.startswith("cut"),
                    change=s.startswith("move"),
                )
                report("PASS", f"{label} 128 KiB {detail}")
            except Unverified as e:
                report("UNVERIFIED", f"{label}: {e}")
            except (RuntimeError, AssertionError, TimeoutError) as e:
                traceback.print_exc()
                report("FAIL", f"{label}: {str(e)[:300]}")


if __name__ == "__main__":
    if sys.argv[1] == "worker":
        worker()
        sys.exit()
    if not Path("/.dockerenv").exists() or {
        name for _, name in socket.if_nameindex()
    } != {"lo"}:
        raise RuntimeError("requires disposable Docker --network none")
    net = Net(sys.argv[1])
    try:
        net.setup()
        if len(sys.argv) > 2:
            net.interrupt(sys.argv[2])
        else:
            net.exercise()
    except Unverified as e:
        report("UNVERIFIED", str(e))
    finally:
        net.close()
