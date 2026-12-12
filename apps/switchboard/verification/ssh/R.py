"""Loopback impairments, outage recovery, and repeated SSH/SFTP churn."""

import concurrent.futures as cf
import json
import os
from pathlib import Path
import random
import re
import select
import signal
import socket
import socketserver
import subprocess as sp
import sys
import threading
import time

from lab import SSH, SFTP, Lab, popen, run

now = time.monotonic
if not Path("/.dockerenv").exists() or {name for _, name in socket.if_nameindex()} != {
    "lo"
}:
    raise RuntimeError("requires disposable Docker --network none")


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        while b := self.request.recv(32768):
            self.request.sendall(b)


server = socketserver.ThreadingTCPServer(("127.0.0.1", 12341), Echo)
threading.Thread(target=server.serve_forever, daemon=True).start()


def clean(b):
    return re.sub("[A-Za-z0-9+/]{35,}", "...", b.decode(errors="replace")).strip()[
        -240:
    ]


def control(cmd):
    r = sp.run(cmd.split(), capture_output=True, timeout=10)
    print(cmd, (r.stdout + r.stderr).decode(errors="replace").strip())
    r.check_returncode()
    return r.stdout.decode()


empty = ["-F", "/home/alice/empty"]


class Session:
    def __init__(self, k, h):
        self.k = k
        self.h = h
        self.port = 12342 + (h == "tablet")
        self.s = None
        self.n = 0
        self.path = Path("/home/" + ("bob" if h == "laptop" else "carol") + "/dest")
        self.cmd = [
            [SSH, *empty, "-tt", h],
            [SSH, "-A", h, "cat"],
            [SSH, *empty, "-L", f"127.0.0.1:{self.port}:127.0.0.1:12341", h, "cat"],
            [SFTP, h],
        ][k]
        self.p = popen(
            self.cmd,
            stdin=sp.PIPE,
            stdout=sp.PIPE,
            stderr=sp.PIPE,
            start_new_session=True,
            bufsize=0,
        )

    def step(self, t=15, size=16384):
        start = now()
        end = start + t
        self.n += 1
        p = self.p
        k = self.k
        try:
            if k == 2:
                while not self.s:
                    try:
                        self.s = socket.create_connection(
                            ("127.0.0.1", self.port), timeout=t
                        )
                    except ConnectionRefusedError:
                        if now() > end or p.poll() != None:
                            raise
                        time.sleep(0.03)
                self.s.settimeout(t)
                b = random.Random(self.n).randbytes(size)
                self.s.sendall(b)
                out = bytearray()
                while len(out) < size:
                    self.s.settimeout(max(0.01, end - now()))
                    d = self.s.recv(size - len(out))
                    if not d:
                        raise EOFError
                    out.extend(d)
                if out != b:
                    return "CORRUPT"
            elif k == 3:
                self.path.unlink(missing_ok=True)
                p.stdin.write(b"put payload dest\n")
                p.stdin.flush()
                while not self.path.exists() or self.path.stat().st_size < len(payload):
                    if p.poll() != None:
                        raise EOFError
                    if now() > end:
                        raise TimeoutError
                    time.sleep(0.04)
                if self.path.read_bytes() != payload:
                    return "CORRUPT"
            else:
                token = f"mark{self.n}ok".encode()
                cmd = (
                    b'printf "mark%sok\\n" ' + str(self.n).encode() + b"\n"
                    if k == 0
                    else token + b"\n"
                )
                p.stdin.write(cmd)
                p.stdin.flush()
                out = b""
                while token not in out:
                    if not select.select([p.stdout], [], [], max(0, end - now()))[0]:
                        raise TimeoutError
                    d = os.read(p.stdout.fileno(), 4096)
                    if not d:
                        raise EOFError
                    out += d
                if k == 1 and out != cmd:
                    return "CORRUPT"
            return "ok%.3f" % (now() - start)
        except (OSError, EOFError) as e:
            return type(e).__name__ + ":" + str(p.poll())

    def finish(self):
        if self.s:
            self.s.close()
        try:
            if self.k == 0 and self.p.poll() == None:
                self.p.stdin.write(b"exit 0\n")
                self.p.wait(10)
            out, err = self.p.communicate([b"", b"", b"", b"bye\n"][self.k], timeout=10)
            return (
                str(self.p.returncode)
                if self.p.returncode == 0
                else str(self.p.returncode) + " " + clean(err)
            )
        except sp.TimeoutExpired:
            os.killpg(self.p.pid, signal.SIGKILL)
            self.p.wait()
            return "timeout"
        except BrokenPipeError:
            return str(self.p.wait(5)) + " " + clean(self.p.stderr.read())


def many(ss, method, *args):
    with cf.ThreadPoolExecutor(8) as pool:
        return list(pool.map(lambda s: getattr(s, method)(*args), ss))


def exchange(ss, *args):
    replies = many(ss, "step", *args)
    print("responses", replies)
    assert all(v.startswith("ok") for v in replies), replies
    return replies


def finish(ss):
    results = many(ss, "finish")
    print("exit", results)
    assert all(v == "0" for v in results), results


def group(h="laptop"):
    ss = []
    for i in kinds:
        session = Session(i, h)
        ss.append(session)
        print("open", session.cmd)
        exchange([session], 36)
    return ss


class ImpairmentLab(Lab):
    def grant(self, u, t, caps="shell,telemetry"):
        return super().grant(u, t, "shell" if variant == "shell" else caps)


def resources():
    return [
        (
            len(list(Path(f"/proc/{p.pid}/fd").iterdir())),
            int(
                re.search(r"VmRSS:\s+(\d+)", Path(f"/proc/{p.pid}/status").read_text())[
                    1
                ]
            ),
        )
        for p in lab.procs.values()
    ]


def ready():
    deadline = now() + 55
    while True:
        try:
            r = run([SSH, *empty, "laptop", "id -un"], timeout=16)
            if r.returncode == 0:
                assert r.stdout.strip() == b"bob", r.stdout
                return
            print("waiting", r.returncode, clean(r.stderr))
        except sp.TimeoutExpired:
            print("waiting for daemon")
        if now() > deadline:
            raise TimeoutError("laptop not ready")
        time.sleep(0.3)


def net(condition):
    if condition.startswith("mtu"):
        control("ip link set lo " + condition)
    else:
        control("tc qdisc replace dev lo root netem " + condition)


def stats():
    return control("tc -s qdisc show dev lo")


def reset():
    output = stats()
    control("tc qdisc del dev lo root")
    return output


def drops(output):
    return int(re.search(r"dropped (\d+)", output)[1])


def trial(condition):
    ss = group()
    exchange(ss, 30)
    mtu = condition.startswith("mtu")
    net(condition)
    try:
        if mtu:
            control("ip link show lo")
            finish(ss)
            ss = group()
        rounds = 8 if "rate" in condition else 2
        if condition == "loss 1%":
            rounds = {0: 160, 1: 40}.get(kinds[0], 2)
        i = 0
        while True:
            exchange(ss, 25, 65536)
            i += 1
            print("active", i, resources())
            if i < rounds:
                continue
            # A few short successful exchanges may never have seen a dropped
            # packet. Check kernel counters and extend the sample if necessary.
            if condition.startswith("loss") and i < 200 and not drops(stats()):
                rounds = i + 8
                continue
            break
        finish(ss)
    finally:
        if mtu:
            control("ip link set lo mtu 65536")
        else:
            output = reset()
    detail = f"{condition}: {i} checked exchanges, exit 0"
    if condition.startswith("loss"):
        count = drops(output)
        detail += f", {count} qdisc drops"
        if not count:
            return "UNVERIFIED", detail
    return "PASS", detail


def old(ss, secs):
    deadline = now() + secs
    while any(s.p.poll() is None for s in ss) and now() < deadline:
        time.sleep(0.2)
    result = [s.p.poll() for s in ss]
    print("old poll", result)
    return result


def processes():
    output = run(
        ["ps", "-u", "bob", "-o", "pid=,ppid=,stat=,comm="], check=True
    ).stdout.decode()
    print("processes", output)
    return output.splitlines()


def recovery(i):
    ss = group()
    exchange(ss, 30)
    detail = []
    expected_failure = False
    if i == 14:
        other = group("tablet")
        exchange(other, 30)
    if i in (7, 8):
        net("loss 100%")
        try:
            with cf.ThreadPoolExecutor(1) as pool:
                job = pool.submit(many, ss, "step", 65)
                if i == 7:
                    time.sleep(3)
                    pending = not job.done()
                    output = reset()
                values = job.result()
                print("during", values)
                if i == 8:
                    old_status = old(ss, 5)
                    expected_failure = True
        finally:
            if i == 8:
                output = reset()
        count = drops(output)
        assert count > 0, "outage dropped no packets"
        detail.append(f"{count} drops, during={values}")
        if i == 7:
            assert pending and all(v.startswith("ok") for v in values), values
        else:
            assert not any(v.startswith("ok") or v == "CORRUPT" for v in values), values
    elif i == 9:
        assert lab.relay.poll() is None
        lab.relay.terminate()
        print("relay exit", lab.relay.wait(5))
        time.sleep(1)
        lab.startrelay()
        # Finish and reopen even if the old session did not survive.
        replies = many(ss, "step", 22)
        detail.append(f"post-restart={replies}")
    elif i == 13:
        net("rate 1mbit")
        try:
            with cf.ThreadPoolExecutor(1) as pool:
                job = pool.submit(many, ss, "step", 35, 65536)
                time.sleep(0.16)
                offset = (
                    ss[-1].path.stat().st_size
                    if ss[-1].k == 3 and ss[-1].path.exists()
                    else None
                )
                pending = not job.done()
                print("progress", offset, "pending", pending)
                net("delay 40ms 10ms")
                replies = job.result()
                detail.append(f"pending={pending} at change; responses={replies}")
                assert all(v.startswith("ok") for v in replies), replies
        finally:
            reset()
    elif i in (10, 11, 14):
        user = "alice" if i == 11 else "bob"
        try:
            lab.stopnode(user)
        except sp.TimeoutExpired:
            print("daemon TERM exceeded 5s; stopping fixture daemon")
            lab.procs[user].kill()
            lab.procs[user].wait()
        detail.append(f"{user} stopped rc={lab.procs[user].returncode}")
        if i == 14:
            for _ in range(4):
                exchange(other)
            finish(other)
            detail.append("tablet continued 4/4, exit 0")
        if i == 10 and ss[0].k == 3:
            # Interactive sftp can wait at its prompt after the transport
            # closes. A local 'bye' does not exercise the lost connection.
            reply = ss[0].step(10)
            detail.append(f"put with target stopped={reply}")
            assert not reply.startswith("ok") and not ss[0].path.exists(), detail
        old_status = old(ss, 32)
        detail.append(f"old poll={old_status}")
        if i == 11:
            time.sleep(3)
            processes()
        lab.startnode(user)
        expected_failure = i == 10
    results = many(ss, "finish")
    detail.append(f"old exit={results}")
    print("old", detail)
    ready()
    fresh = group()
    exchange(fresh, 30)
    finish(fresh)
    detail.append("fresh checked, exit 0")
    if i == 11:
        deadline = now() + 5
        while True:
            rows = processes()
            if len(rows) == 1 and int(rows[0].split()[0]) == lab.procs["bob"].pid:
                break
            if now() > deadline:
                raise RuntimeError("target session did not drain")
            time.sleep(0.25)
    if expected_failure:
        # SSH reports lost transport as 255. An established SFTP client can
        # instead return its transfer failure (1) when 'put' observes EOF.
        expected = (1, 255) if ss[0].k == 3 else (255,)
        assert old_status[0] in expected and results[0].split()[0] == str(
            old_status[0]
        ), detail
    elif i in (11, 14):
        assert results[0].split()[0] in ("0", "255"), detail
    elif i == 9:
        if not all(v.startswith("ok") for v in replies) or results != ["0"]:
            return "FAIL", "; ".join(detail)
    else:
        assert results == ["0"], detail
    return "PASS", "; ".join(detail)


def churn():
    successes = 0
    for i in range(21):
        sessions = []
        replies = []
        for kind in kinds:
            session = Session(kind, "laptop")
            sessions.append(session)
            replies.append(session.step(36))
        replies.extend(many(sessions, "step", 25))
        exits = many(sessions, "finish")
        print("round", i, replies, exits, resources())
        if all(v.startswith("ok") for v in replies) and all(v == "0" for v in exits):
            successes += 1
    time.sleep(3)
    settled = resources()
    print("settled", settled)
    time.sleep(32)
    drained = resources()
    print("drained", drained)
    fresh = group()
    exchange(fresh, 25)
    finish(fresh)
    return (
        "PASS" if successes == 21 else "FAIL"
    ), f"{successes}/21 clean rounds, reconnect OK; drained fd/RSS KiB {drained}"


case = int(sys.argv[1])
kinds = [int(k) for k in sys.argv[2]]
variant = sys.argv[3]
if variant == "pinned":
    os.sched_setaffinity(0, sorted(os.sched_getaffinity(0))[:2])
if variant == "forced":
    for tool in ["iptables", "ip6tables"]:
        control(tool + " -I OUTPUT -p udp -j DROP")
print("CASE", case, "workloads", kinds, variant)
lab = ImpairmentLab().start(
    ("alice", "bob", "carol") if case == 14 else ("alice", "bob")
)
payload = random.Random(0).randbytes(65536)
try:
    run(["touch", "empty"], check=True)
    run(["sh", "-c", "cat >payload"], data=payload, check=True)
    ready()
    if case <= 6:
        status, evidence = trial(variant)
    elif case == 15:
        status, evidence = churn()
    else:
        status, evidence = recovery(case)
    print("METRIC", json.dumps(dict(status=status, evidence=evidence)))
finally:
    for user in lab.procs:
        for line in Path("/tmp/" + user + ".log").read_bytes().splitlines()[-10:]:
            print(user, clean(line))
    lab.close()
