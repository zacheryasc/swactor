import json
from pathlib import Path
import socket
import subprocess as sp
import time
from lab import Lab, SB, SSH, run, popen, result
import re, hashlib, select, concurrent.futures as cf

L = Lab()
results = {}
leaks = []
users = ("alice", "bob", "carol")
a, b, c = users
D = lambda u: Path("/home", u, "data/switchboard")
M = D(a) / "ssh/known_hosts.managed"


def safe(x):
    s = x.decode(errors="replace") if isinstance(x, bytes) else x
    if re.search("PRIVATE KEY|b3BlbnNzaC1rZXk|MII[A-Za-z0-9+/]{40}", s):
        leaks.append(True)
        return "[redacted]"
    return re.sub("[A-Za-z0-9+/=]{45,}", "[id]", s).strip()[:400]


def rec(n, e, ok=True, expected=None, exit=0):
    results[n] = ok
    if not ok and expected:
        e += f"; expected {expected}, exit={exit}"
    result(f"A{n:02}", ok, e)


def go(args, u=a, data=b""):
    try:
        r = run(args, u, data, timeout=12)
    except sp.TimeoutExpired:
        r = sp.CompletedProcess(args, 124, b"", b"fixture timeout")
    print(
        u,
        safe(" ".join(args)),
        r.returncode,
        safe(r.stdout) if args[-1] != "peers" else "",
        safe(r.stderr),
    )
    return r


def state():
    def snap(p):
        t = p.stat()
        return (
            t.st_mode,
            t.st_uid,
            t.st_gid,
            t.st_mtime_ns,
            t.st_ctime_ns,
            hashlib.sha256(p.read_bytes()).digest()
            if p.name in ["config", "known_hosts"]
            else None,
        )

    return {str(p): snap(p) for u in users for p in Path("/home", u, ".ssh").rglob("*")}


def peers(u):
    return json.loads(run([SB, "peers"], u, check=True).stdout)


def listeners():
    return {
        tuple(s.split()[i] for i in [1, 9])
        for f in ["tcp", "tcp6"]
        for s in Path("/proc/net/" + f).read_text().splitlines()[1:]
        if s.split()[3] == "0A"
    }


def keys():
    return [list((D(u) / "ssh/session").glob("*")) for u in [a, b]]


def ready(f, secs=6):
    end = time.monotonic() + secs
    while not f():
        if time.monotonic() > end:
            return False
        time.sleep(0.1)
    return True


def active(cmd):
    p = popen(
        cmd + ["echo started; sleep 20" if revoking else "echo started; sleep 3"],
        stdin=sp.PIPE,
        stdout=sp.PIPE,
        stderr=sp.PIPE,
    )
    assert (
        select.select([p.stdout], [], [], 15)[0] and p.stdout.readline() == b"started\n"
    )
    return p


def name():
    return json.loads((D(a) / "names.json").read_text())["names"].get("laptop")


def denied(r):
    return r.returncode not in [0, 124] and not r.stdout and bool(r.stderr)


def diag(rs):
    return "; ".join(str(r.returncode) + " " + safe(r.stderr)[:170] for r in rs)


try:
    fresh = all(not (D(u) / "identity.key").exists() for u in users)
    L.start(users)
    ids = L.ids
    go(["touch", "empty"])
    before = state()
    N = [SSH, "-F", "/home/alice/empty"]
    B = [SSH, "-A"]
    t = "laptop"
    cmd = "id -un"
    for x in [N, B]:
        go(x + ["--explain", t, cmd])
    native = go(N + [t, cmd])
    revoking = False
    initial = not M.exists()
    sockets = listeners()
    with cf.ThreadPoolExecutor(2) as ex:
        rs = list(ex.map(lambda host: go(B + [host, cmd]), [t, "tablet"]))
    pinned = M.read_bytes()
    lines = pinned.splitlines()
    pub = lambda u: (D(u) / "ssh/host_ed25519.pub").read_bytes().split()[1]
    matches = [sum(pub(u) in x.split() for x in lines) for u in [b, c]]
    print("managed labels", [safe(x.split()[0]) for x in lines])
    ok = (
        initial
        and matches == [1, 1]
        and all(
            r.returncode == 0 and r.stdout == u.encode() + b"\n"
            for u, r in zip([b, c], rs)
        )
    )
    e = (
        f"Bridged concurrent first use, initially absent={initial}; actual bob/carol host public blob match counts={matches}; returned "
        + str([safe(r.stdout) for r in rs])
    )
    rec(2, e, ok)
    rec(
        5, e, ok, "Both pins preserved" if initial else None, [r.returncode for r in rs]
    )
    r = go(B + [t, cmd])
    rec(
        3,
        "Bridged repeat, bob; managed bytes unchanged=" + str(M.read_bytes() == pinned),
        not r.returncode and r.stdout == b"bob\n" and M.read_bytes() == pinned,
    )
    rec(
        1,
        "Fresh identities="
        + str(fresh)
        + "; 3 distinct public IDs, reciprocal shell grants; bridge bob/carol returned expected users="
        + str(ok),
        fresh and ok,
    )
    rec(
        6,
        "Bridge laptop→bob tablet→carol; names map matches public IDs",
        ok and name() == ids[b] and not r.returncode,
    )
    ps = [active(B + [t]) for _ in range(2)]
    new = listeners() - sockets
    rec(
        17,
        "Two simultaneous bridged commands: added TCP/IPv6 LISTEN socket count="
        + str(len(new)),
        not new,
    )
    ks = keys()
    auth = [p for p in ks[1] if p.suffix == ".authorized_keys"]
    isolated = (
        len(ks[0]) == len(auth) == 2
        and len({p.stat().st_ino for p in ks[0]}) == 2
        and all(p.stat().st_mode & 0o777 == 0o600 for p in ks[0])
        and len({p.read_bytes() for p in auth}) == 2
    )
    for p in ps:
        print("sleep", p.communicate(timeout=15)[0], p.returncode)
    clean = ready(lambda: not any(keys()))
    rec(
        18,
        f"Bridge: distinct 0600 client key files and differing per-session authorized keys={isolated}; file counts during={list(map(len, ks))}, all gone={clean}",
        isolated and clean,
    )
    M.write_bytes(pinned.replace(pub(b), pub(c)))
    r = go(B + [t, cmd])
    M.write_bytes(pinned)
    rec(
        4,
        "Bridge conflicting fixture pin: " + diag([r]),
        denied(r)
        and bool(re.search(b"conflict|mismatch|host key|changed", r.stderr, re.I)),
        "Hard rejection" if r.stdout or not r.returncode else None,
        r.returncode,
    )
    r = go(B + ["carol@laptop", cmd])
    rec(
        15,
        "Unsupported bridge account carol on bob: " + diag([r]),
        denied(r)
        and bool(
            re.search(
                b"user|account|permission|unsupported|strict mode", r.stderr, re.I
            )
        ),
        "No execution" if r.stdout or not r.returncode else None,
        r.returncode,
    )

    def restart(u, bridge=True):
        L.stopnode(u)
        L.startnode(u, bridge)
        assert ready(lambda: run([SB, "status"], u).returncode == 0)

    restart(b, False)
    same = run([SB, "identity"], b).stdout.decode().strip() == ids[b]
    rec(9, f"Bob daemon restart: public ID unchanged={same}", same)
    s = go(B + [t, cmd])
    rec(
        16,
        "Bridge disabled; -A " + diag([s]),
        denied(s) and (b"bridge" in s.stderr.lower() or b"strict mode" in s.stderr),
        "No bridge execution" if not s.returncode else None,
        s.returncode,
    )
    restart(b)
    L.names[c] = t
    restart(c)
    duplicate = ready(
        lambda: sum(x.get("label") == t for x in peers(a)["records"]) == 2, 12
    )
    r = go(B + [t, cmd])
    rec(
        8,
        f"Two advertised laptop labels={duplicate}; original pin unchanged={name() == ids[b]}; bridge "
        + safe(r.stdout),
        duplicate and name() == ids[b] and r.stdout == b"bob\n",
    )
    prior = peers(a)["peers"]
    f = go([SB, "forget-name", t])
    gone = not name()
    q = go([SB, "connect", t], data=b"id -un\n")
    k = go([SB, "connect", ids[b]], data=b"id -un\n")
    unchanged = prior == peers(a)["peers"]
    rec(
        10,
        f"Alias released={gone}; ACL unchanged={unchanged}; public ID "
        + safe(k.stdout),
        not f.returncode and gone and unchanged and k.stdout.strip() == b"bob",
    )
    L.names[c] = "tablet"
    restart(c)
    ready(lambda: any(x.get("label") == "tablet" for x in peers(a)["records"]), 12)
    rebound = go([SB, "connect", t], data=b"id -un\n")
    rec(
        7,
        "Duplicate labels: " + diag([q]) + "; rebound " + safe(rebound.stdout),
        duplicate
        and gone
        and denied(q)
        and b"multiple nodes" in q.stderr.lower()
        and name() == ids[b]
        and rebound.stdout.strip() == b"bob",
    )
    srv = socket.create_server(("127.0.0.1", 0))
    srv.settimeout(10)
    forward = N + ["-W", f"127.0.0.1:{srv.getsockname()[1]}", t]
    stream = popen(forward, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE)
    sock, _ = srv.accept()
    sock.settimeout(10)
    sock.sendall(b"forwarded\n")
    assert stream.stdout.readline() == b"forwarded\n"
    revoking = True
    ps = [active(x + [t]) for x in (N, B)] + [stream]
    rev = go([SB, "revoke", ids[a], "--caps", "shell"], b)
    ended = ready(lambda: all(p.poll() is not None for p in ps), 8)
    codes = [p.poll() for p in ps]
    eof = sock.recv(1) == b""
    sock.close()
    rec(
        14,
        f"Native, bridge and forward after revoke: exits={codes}; EOF={eof}",
        ended and eof and not rev.returncode and all(codes),
    )
    rs = [go(x + [t, cmd]) for x in [N, B]]
    rec(
        13,
        "After shell revoke native + bridge: " + diag(rs),
        not rev.returncode and all(map(denied, rs)),
        "Both refused" if any(r.stdout for r in rs) else None,
        [r.returncode for r in rs],
    )
    admitted = any(
        x["key"] == ids[a] and x["admitted"] and "shell" not in x["caps"]
        for x in peers(b)["peers"]
    )
    # Reuse the endpoint that just echoed a byte stream. Failure to connect to
    # an unrelated port (or a particular diagnostic) would not prove denial.
    rs += [go(forward), go(N + [t], data=b"id -un\n")]
    connected = bool(select.select([srv], [], [], 0)[0])
    srv.close()
    rec(
        12,
        f"Admitted without shell={admitted}; forward connected={connected}; native exec, bridge, -W and shell: "
        + diag(rs),
        admitted
        and not connected
        and all(r.returncode == 255 and denied(r) for r in rs),
        "All refused" if any(r.stdout for r in rs) else None,
        [r.returncode for r in rs],
    )
    drop = go([SB, "drop", ids[a]], b)
    rs = [go(x + [t, cmd]) for x in [N, B]]
    rec(
        11,
        "Bob dropped alice; native and bridge " + diag(rs),
        not drop.returncode and all(map(denied, rs)),
        "No execution" if any(r.stdout for r in rs) else None,
        [r.returncode for r in rs],
    )
    after = state()
    rec(
        19,
        f"Native + bridge: three .ssh trees config/known_hosts bytes, mode, UID/GID, mtime and ctime unchanged={before == after}",
        before == after,
        "User-managed state unchanged",
    )
finally:
    L.close()
    for u in users:
        if Path("/tmp/" + u + ".log").exists():
            safe(Path("/tmp/" + u + ".log").read_bytes())
    rec(
        20,
        "Captured native, bridge, denial diagnostics and daemon logs: private key marker detections="
        + str(len(leaks)),
        not leaks and len(results) == 19,
    )
