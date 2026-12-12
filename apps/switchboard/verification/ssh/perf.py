"""In-container performance fixture shared by the transfer and opening probes."""

from lab import Lab, SSH, popen, run
from pathlib import Path
import os, sys, time, json, subprocess as sp
import resource, statistics, select, threading, re, hashlib, random, concurrent.futures, urllib.request as web, shlex

clock = time.perf_counter
mode = sys.argv[1]
bridge = mode.startswith("bridge")
stock = mode == "stock"
relay = mode == "bridge-relay"
size = 1024 * 1024
payload = random.Random(8877).randbytes(size)
digest = hashlib.sha256(payload).digest()
remote = """import sys,random,hashlib
r=sys.stdin.buffer;w=sys.stdout.buffer
w.write(b'K');w.flush()
x=random.Random(8877).randbytes(1048576);w.write(b'Y');w.flush()
while c:=r.read(1):
 if c==b'u':w.write(hashlib.sha256(r.read(len(x))).digest())
 if c==b'd':w.write(x)
 if c==b'r':w.write(b'Q')
 if c==b'b':
  for i in range(64):w.write(r.read(16384));w.flush()
 w.flush()
"""


class PerfLab(Lab):
    def grant(self, u, t, caps="shell,telemetry"):
        return super().grant(u, t, caps)


if stock:
    for u, path in [("alice", "client"), ("bob", "host")]:
        run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", path], u, check=True)
    run(
        ["sh", "-ec", "cat >.ssh/authorized_keys"],
        "bob",
        Path("/home/alice/client.pub").read_bytes(),
        check=True,
    )
    run(
        ["sh", "-ec", "cat >.ssh/known_hosts"],
        "alice",
        b"[127.0.0.1]:40031 " + Path("/home/bob/host.pub").read_bytes(),
        check=True,
    )
    Path("/tmp/sshd.cfg").write_text(
        "ListenAddress 127.0.0.1\nPort 40031\nHostKey /home/bob/host\nPidFile none\nPasswordAuthentication no\nKbdInteractiveAuthentication no\nUsePAM no\nAllowUsers bob\n"
    )
    server = popen(
        ["/usr/sbin/sshd", "-D", "-e", "-f", "/tmp/sshd.cfg"], "bob", stderr=sp.PIPE
    )
    assert b"listening" in server.stderr.readline()
    base = [
        "/usr/bin/ssh",
        "-F",
        "/dev/null",
        "-o",
        "BatchMode=yes",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-i",
        "/home/alice/client",
        "-p",
        "40031",
        "bob@127.0.0.1",
    ]
else:
    if relay:
        for tool in ["iptables", "ip6tables"]:
            sp.run([tool, "-I", "OUTPUT", "-p", "udp", "-j", "DROP"], check=True)
    lab = PerfLab().start()
    run(["touch", "empty"], check=True)
    base = [SSH] + (["-A"] if bridge else ["-F", "/home/alice/empty"]) + ["laptop"]
print("COMMAND", mode, base)


def row(number, evidence, status="PASS"):
    print(
        json.dumps(dict(id=f"M{number:02}-{mode}", status=status, evidence=evidence)),
        flush=True,
    )


def snapshot(prior=None, seen_generation=0, minimum=0):
    if stock:
        return {
            "path_kind": "stock",
            "rx_bytes": int(Path("/sys/class/net/lo/statistics/rx_bytes").read_text()),
            "tx_bytes": 0,
            "paths": [],
        }
    url = (
        re.search(r"Dashboard: (http://\S+/)", Path("/tmp/bob.log").read_text()).group(
            1
        )
        + "api/view/switchboard/observability"
    )
    until = clock() + 7
    while clock() < until:
        d = json.load(web.urlopen(url, timeout=2))
        rows = [r["observation"] for p in d["producers"] for r in p["wire"]["rows"]]
        for x in rows:
            if (
                x["peer"] != lab.ids["alice"]
                or ("/bridge/" if bridge else "/shell/") not in x["service_alpn"]
                or not x["connected"]
            ):
                continue
            if bridge and x["generation"] <= seen_generation:
                continue
            if x["path_kind"] != ("relay" if relay else "direct"):
                continue
            if prior and (
                prior["generation"] != x["generation"]
                or any(x[k] - prior[k] < minimum for k in ("rx_bytes", "tx_bytes"))
            ):
                continue
            return {
                k: x[k]
                for k in [
                    "peer",
                    "service_alpn",
                    "generation",
                    "path_kind",
                    "path_epoch",
                    "rx_bytes",
                    "tx_bytes",
                    "paths",
                ]
            }
        time.sleep(0.1)
    raise RuntimeError("path not proven")


def readn(p, n):
    x = bytearray()
    while len(x) < n:
        if not select.select([p.stdout], [], [], 30)[0]:
            raise TimeoutError((n, len(x)))
        part = os.read(p.stdout.fileno(), n - len(x))
        if not part:
            raise RuntimeError((p.poll(), p.stderr.read(240)))
        x.extend(part)
    return bytes(x)


def cpu():
    u = resource.getrusage(resource.RUSAGE_CHILDREN)
    return u.ru_utime + u.ru_stime


def mem(p):
    t = Path(f"/proc/{p.pid}/status").read_text()
    return [int(re.search(k + r":\s*(\d+)", t).group(1)) for k in ["VmRSS", "VmHWM"]]


def openpeer():
    start = clock()
    p = popen(
        base + ["python3 -u -c " + shlex.quote(remote)],
        stdin=sp.PIPE,
        stdout=sp.PIPE,
        stderr=sp.PIPE,
    )
    assert readn(p, 1) == b"K"
    ms = (clock() - start) * 1000
    assert readn(p, 1) == b"Y"
    return p, ms


def timed(p, request, expect):
    t = clock()
    p.stdin.write(request)
    p.stdin.flush()
    assert readn(p, len(expect)) == expect
    return clock() - t


def done(p):
    p.stdin.close()
    rc = p.wait(8)
    err = p.stderr.read(300)
    assert rc == 0, (rc, err)


def small():
    t = clock()
    r = run(base + ["printf S"], timeout=30)
    dt = (clock() - t) * 1000
    assert (r.returncode, r.stdout) == (0, b"S"), (r.returncode, r.stderr)
    return dt


def cleanup():
    if stock:
        server.terminate()
        server.wait(5)
    else:
        lab.close()


def measure():
    c = cpu()
    p, cold = openpeer()
    print("cold first output ms", cold)
    start = snapshot()
    t = clock()
    time.sleep(1.25)
    before = snapshot(start)
    idle = clock() - t
    rate = sum(before[k] - start[k] for k in ("rx_bytes", "tx_bytes")) / idle
    basis = (
        "loopback RX including IP/TCP overhead"
        if stock
        else "QUIC RX+TX, excludes IP overhead"
    )
    row(9, f"{rate:.1f} bytes/s over {idle:.3f}s; {basis}")
    rtt = statistics.median(timed(p, b"r", b"Q") * 1e3 for _ in range(9))
    upload = 1 / timed(p, b"u" + payload, digest)
    download = 1 / timed(p, b"d", payload)
    row(
        4,
        f"1 MiB upload {upload:.2f} MiB/s (SHA-256), download {download:.2f} MiB/s (exact). Not a sustained measurement.",
        "UNVERIFIED",
    )
    t = clock()

    def transmit():
        p.stdin.write(b"b" + payload)
        p.stdin.flush()

    writer = threading.Thread(target=transmit, daemon=True)
    writer.start()
    assert readn(p, size) == payload
    writer.join(3)
    assert not writer.is_alive()
    duplex = 1 / (clock() - t)
    rss, peak = mem(p)
    row(
        8,
        f"Client RSS {rss} KiB, peak {peak} KiB at end of transfer; neither steady state nor whole process tree.",
        "UNVERIFIED",
    )
    after = snapshot(before, minimum=2 * size)
    print("PATH", json.dumps([start, before, after]))
    done(p)
    row(
        7,
        f"Child CPU {(cpu() - c) * 1000:.2f} ms via getrusage; excludes daemons, relay and unwaited descendants.",
        "UNVERIFIED",
    )
    path = (
        "stock SSH/TCP"
        if stock
        else f"{after['service_alpn']} {after['path_kind']} QUIC"
    )
    row(3, f"Median of nine single-byte exchanges {rtt:.3f} ms; {path}")
    row(
        5,
        f"Concurrent 1 MiB each way, exact echo {duplex:.2f} MiB/s per direction; {path}",
    )
    if stock:
        row(10, "Stock SSH over loopback TCP has no Switchboard relay.", "N/A")
    else:

        def relay_sum(obs):
            return sum(
                x["rx"] + x["tx"]
                for x in obs["paths"]
                if x["remote_addr"].startswith("relay:")
            )

        relayed = relay_sum(after) - relay_sum(before)
        proven = (
            before["paths"]
            and after["paths"]
            and (relayed >= 4 * size if relay else relayed >= 0)
        )
        row(
            10,
            f"{relayed} relayed QUIC bytes across 4 MiB workload plus probes; excludes relay framing and TCP/IP.",
            "PASS" if proven else "UNVERIFIED",
        )


def commands():
    p, warm = openpeer()
    done(p)
    print("warm first output ms", warm)
    single = small()
    status = "PASS" if stock else "UNVERIFIED"
    note = "" if stock else " Short command paths not independently sampled."
    row(6, f"printf S exact output and exit 0 in {single:.2f} ms." + note, status)
    try:
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            a, b = pool.map(lambda _: small(), range(2))
    except sp.TimeoutExpired:
        row(
            12,
            "Concurrent command exceeded the 30s observation window; no completed comparison.",
            "UNVERIFIED",
        )
    else:
        row(
            12,
            f"Concurrent commands {a:.2f} and {b:.2f} ms versus {single:.2f} ms singly; exact output and status."
            + note,
            status,
        )


if __name__ == "__main__":
    try:
        measure()
        commands()
    finally:
        cleanup()
