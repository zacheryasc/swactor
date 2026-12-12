import contextlib, json, os, pwd, re, select, socket, struct, subprocess as sp, sys, time, traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from lab import Lab, SSH, popen, run

h = "127.0.0.1"
dst = (h, 24000)
D = h + ":24000"
base = ["-F", "/home/alice/empty"]
T = time.monotonic
A = bytes(range(256)) * 17
B = A[::-1] + b"end"
proof = "4352/4355 exact bytes"


def safe(s):
    return re.sub(r"[A-Za-z0-9+/=_-]{32,}", "[redacted]", str(s))[:700]


def log(*a):
    text = safe(" ".join(map(str, a)))
    print(text)
    notes.append(text)


def ok(v, msg):
    if not v:
        raise AssertionError(msg)


def hold(x):
    return stack.enter_context(x)


def addr(a):
    return (h, a) if isinstance(a, int) else a


def listener(a=dst):
    a = addr(a)
    s = hold(
        socket.socket(
            socket.AF_UNIX
            if isinstance(a, str)
            else socket.AF_INET6
            if ":" in a[0]
            else socket.AF_INET
        )
    )
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(a)
    s.listen()
    s.settimeout(6)
    return s


def dial(a, wait=6):
    a = addr(a)
    end = T() + wait
    while True:
        try:
            if isinstance(a, str):
                s = socket.socket(socket.AF_UNIX)
                s.settimeout(6)
                s.connect(a)
                return hold(s)
            return hold(socket.create_connection(a, 6))
        except (ConnectionRefusedError, FileNotFoundError):
            if isinstance(a, str):
                s.close()
            if T() > end or (client and client.poll() != None):
                raise
            time.sleep(0.04)


def finish(p):
    if p.poll() == None:
        p.terminate()
    try:
        p.wait(2)
    except sp.TimeoutExpired:
        p.kill()
        p.wait()
    err = (
        p.stderr.read()
        if select.select([p.stderr], [], [], 0.1)[0] and not p.stderr.closed
        else b""
    )
    codes.append(p.returncode)
    log("end", p.returncode, err)


def launch(args, cmd=(), native=True, extra=None):
    global client
    argv = [SSH, *(base if native else []), *args, "laptop", *cmd]
    log(argv)
    r = run(argv[:1] + ["--explain"] + argv[1:], extra=extra)
    log("plan", r.returncode, r.stdout, r.stderr)
    client = popen(argv, extra=extra, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE)
    stack.callback(finish, client)
    return client


def once(args, cmd, extra=None, native=False, data=b""):
    argv = [SSH, *(base if native else []), *args, "laptop", cmd]
    log(argv)
    r = run(argv, extra=extra, data=data)
    codes.append(r.returncode)
    log("exit", r.returncode, r.stdout[:100], r.stderr[:350])
    return r


def get(s, n):
    b = bytearray()
    while len(b) < n:
        chunk = s.recv(n - len(b))
        ok(chunk, f"EOF at {len(b)}/{n}")
        b.extend(chunk)
    return bytes(b)


def check(c, d, a=A, b=B):
    c.sendall(a)
    ok(get(d, len(a)) == a, "request mismatch")
    d.sendall(b)
    ok(get(c, len(b)) == b, "reply mismatch")
    log("matched", len(a), len(b))


def pair(a, l):
    c = dial(a)
    d = hold(l.accept()[0])
    d.settimeout(6)
    return c, d


def rule(port, kind="L", target=D):
    return ["-" + kind, f"{h}:{port}:{target}"]


def eof(c):
    ok(c.recv(1) == b"", "missing EOF")


def closed(port):
    try:
        dial(port, 0)
    except ConnectionRefusedError:
        return
    raise AssertionError("still listening " + str(port))


def release(port, seconds=5):
    t = T()
    while True:
        try:
            closed(port)
            break
        except AssertionError:
            if T() - t > seconds:
                raise
            time.sleep(0.05)
    log("closed after", round(T() - t, 3))


def rejected(c):
    try:
        c.sendall(A)
        eof(c)
    except (ConnectionResetError, BrokenPipeError):
        pass
    log("rejected")


def main(i):
    n = 21000 + i
    args = rule(n, "R" if i in [2, 23, 24] else "L")
    only = ["-N", *args]
    l = listener() if i not in [6, 16, 27, 28] else None
    if i in [1, 2, 9]:
        launch(only)
        check(*pair(n, l))
        return "-N " + args[0] + " " + proof
    if i == 3:
        launch(["-N", "-D", h + ":21003"])
        c = dial(n)
        c.sendall(b"\x05\x01\x00")
        ok(get(c, 2) == b"\x05\x00", "SOCKS auth")
        c.sendall(b"\x05\x01\x00\x01" + socket.inet_aton(h) + struct.pack("!H", 24000))
        hdr = get(c, 4)
        ok(hdr[:3] == b"\x05\0\0", "SOCKS connect " + repr(hdr))
        get(c, {1: 6, 4: 18}[hdr[3]])
        d = hold(l.accept()[0])
        d.settimeout(6)
        check(c, d)
        return "SOCKS5 no-auth IPv4 CONNECT " + proof
    if i == 4:
        p = launch(["-W", D])
        p.stdin.write(A)
        p.stdin.flush()
        d = hold(l.accept()[0])
        d.settimeout(6)
        ok(get(d, len(A)) == A, "stdin mismatch")
        d.sendall(B)
        d.shutdown(socket.SHUT_WR)
        p.stdin.close()
        p.wait(6)
        b = p.stdout.read()
        log("stdin exact", len(A), "stdout", len(b), "exact", b == B)
        ok(b == B and p.returncode == 0, "stdout or exit")
        return "-W " + proof + " exit 0"
    if i in [5, 6]:
        path = "/tmp/Fsocket" + str(i)
        if i == 6:
            l = listener(path)
            os.chown(path, pwd.getpwnam("bob").pw_uid, -1)
        launch(["-N", "-L", path + ":" + D if i == 5 else h + ":21006:" + path])
        check(*pair(path if i == 5 else n, l))
        return "Unix " + ("listener" if i == 5 else "destination") + " " + proof
    if i in [7, 8, 22]:
        p = launch(
            args if i == 8 else ["-tt", *args],
            ['echo READY;read x; printf "reply:%s" "$x"'] if i == 8 else [],
        )
        if i != 8:
            p.stdin.write(b'echo REA""DY\n')
            p.stdin.flush()
        output = bytearray()
        while b"READY" not in output:
            ok(select.select([p.stdout], [], [], 6)[0], "shell not ready")
            line = os.read(p.stdout.fileno(), 2048)
            ok(line, "no shell output")
            output.extend(line)
        c, d = pair(n, l)
        check(c, d)
        c.close()
        d.close()
        p.stdin.write(b"hello\n" if i == 8 else b"echo $((711+421))\nexit\n")
        p.stdin.flush()
        p.wait(7)
        out = p.stdout.read()
        log(out)
        ok(
            (b"reply:hello" if i == 8 else b"1132") in out and p.returncode == 0,
            "session response",
        )
        closed(n)
        return (
            proof
            + " alongside "
            + ("read command" if i == 8 else "PTY shell")
            + "; command output correct, exit 0, listener refused"
        )
    if i == 10:
        launch(only + rule(22010, "R"))
        x = pair(n, l)
        y = pair(22010, l)
        check(*x)
        check(*y)
        return "concurrent -L and -R each " + proof
    if i == 11:
        launch(only)
        pairs = [pair(n, l) for _ in range(8)]
        for j, (c, d) in enumerate(pairs):
            c.sendall(A + bytes([j]))
        for j, (c, d) in enumerate(pairs):
            ok(get(d, len(A) + 1) == A + bytes([j]), "stream crossed")
            d.sendall(B + bytes([j]))
        for j, (c, d) in enumerate(pairs):
            ok(get(c, len(B) + 1) == B + bytes([j]), "reply crossed")
        return "8 simultaneous streams; unique exact 4353/4356 each"
    if i == 12:
        for spec in ["0:" + D, h + ":0:" + D]:
            r = run(["/usr/bin/ssh", "-G", *base, "-R", spec, "laptop"])
            log("ssh -G", spec, r.returncode, r.stderr)
        p = launch(["-N", "-R", "0:" + D])
        ok(select.select([p.stderr], [], [], 6)[0], "no port report")
        line = p.stderr.readline()
        log(line)
        m = re.search(rb"port (\d+)", line, re.I)
        ok(m, "no allocated port")
        check(*pair(int(m[1]), l))
        return "allocated " + m[1].decode() + " " + proof
    if i == 13:
        launch(only + ["-L", "[::1]:22013:" + D])
        check(*pair(n, l))
        check(*pair(("::1", 22013), l))
        return "IPv4 and IPv6 each " + proof
    if i == 14:
        dns = hold(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
        dns.bind((h, 53))
        dns.settimeout(6)
        Path("/etc/resolv.conf").write_text("nameserver 127.0.0.1\n")
        launch(
            [
                "-N",
                *rule(n, "R", "origin.test:24000"),
                *rule(22014, "L", "peer.test:24000"),
            ]
        )
        for port, user, label in [(n, "alice", b"origin"), (22014, "bob", b"peer")]:
            c = dial(port)
            dns.settimeout(6)
            while True:
                try:
                    q, src = dns.recvfrom(4096)
                except TimeoutError:
                    break
                if label not in q:
                    continue
                uid = [
                    line.split()[7]
                    for line in Path("/proc/net/udp").read_text().splitlines()[1:]
                    if line.split()[1].endswith(":%04X" % src[1])
                ]
                log(label, src, uid, user)
                ok(uid == [str(pwd.getpwnam(user).pw_uid)], "wrong resolver")
                k = q.index(b"\0", 12) + 5
                answer = (
                    b"\xc0\x0c\0\1\0\1\0\0\0\1\0\4\x7f\0\0\1"
                    if q[k - 4 : k - 2] == b"\0\1"
                    else b""
                )
                dns.sendto(
                    q[:2]
                    + b"\x81\x80\0\1\0"
                    + bytes([bool(answer)])
                    + bytes(4)
                    + q[12:k]
                    + answer,
                    src,
                )
                dns.settimeout(0.25)
            d = hold(l.accept()[0])
            d.settimeout(6)
            check(c, d)
        return "Private DNS request socket UID alice for -R, bob for -L; each " + proof
    if i in [15, 17]:
        listener(n)
        r = once(["-oExitOnForwardFailure=yes", *args], "echo RUN", native=True)
        ok(r.returncode != 0 and not r.stdout, "failed bind ran command")
        if i == 17:
            p = launch(["-N", "-oExitOnForwardFailure=no", *args, *rule(22017)])
            check(*pair(22017, l))
            return "yes aborted before command; no continued with sibling " + proof
        return "occupied bind prevented command with yes"
    if i == 16:
        p = launch(only)
        rejected(dial(n))
        ok(p.poll() == None, "listener exited")
        l = listener()
        check(*pair(n, l))
        return "missing destination rejected; same listener recovered " + proof
    if i == 18:
        p = launch(
            [*args, "-oClearAllForwardings=yes"],
            ["echo READY;read x;echo DONE"],
            native=False,
        )
        ok(
            select.select([p.stdout], [], [], 10)[0]
            and p.stdout.readline() == b"READY\n",
            "command not ready",
        )
        closed(n)
        p.stdin.write(b"go\n")
        p.stdin.flush()
        p.wait(6)
        ok(p.stdout.read() == b"DONE\n" and not p.returncode, "command not complete")
        return "READY/DONE exact, refused connection during live command"
    if i == 19:
        launch(only)
        for j in (0, 1):
            c, d = pair(n, l)[:: 1 - 2 * j]
            c.sendall(A)
            c.shutdown(socket.SHUT_WR)
            ok(get(d, len(A)) == A, "request")
            eof(d)
            d.sendall(B)
            d.shutdown(socket.SHUT_WR)
            ok(get(c, len(B)) == B, "response")
            eof(c)
        return (
            "each endpoint sent first FIN in turn; opposite direction survived, both EOFs and "
            + proof
        )
    if i == 20:
        launch(only)
        c, d = pair(n, l)
        a = A * 2048
        b = B * 2048
        with ThreadPoolExecutor(4) as ex:
            sends = [ex.submit(c.sendall, a), ex.submit(d.sendall, b)]
            reads = [ex.submit(get, d, len(a)), ex.submit(get, c, len(b))]
            ok(reads[0].result() == a and reads[1].result() == b, "duplex mismatch")
            [x.result() for x in sends]
        return f"concurrent exact {len(a)}/{len(b)} bytes"
    if i == 21:
        launch(only)
        x = pair(n, l)
        check(*x)
        l.close()
        rejected(dial(n))
        check(*x)
        return "existing stream " + proof + " before and after sibling failed dial"
    if i in [23, 24, 25]:
        p = launch(only)
        x = pair(n, l)
        check(*x)
        if i == 24:
            lab.relay.terminate()
            lab.relay.wait(5)
            log("private relay offline")
            for firewall in ("iptables", "ip6tables"):
                sp.run(
                    [firewall, "-A", "OUTPUT", "-p", "udp", "-j", "DROP"], check=True
                )
            log("private namespace IPv4 and IPv6 UDP cut")
            t = T()
            x[0].sendall(A)
            x[1].settimeout(2)
            try:
                ok(not x[1].recv(1), "network not cut")
            except (TimeoutError, ConnectionResetError):
                pass
            log("stream interrupted")
            while any(
                line.split()[1].endswith(":%04X" % n) and line.split()[3] == "0A"
                for line in Path("/proc/net/tcp").read_text().splitlines()[1:]
            ):
                ok(T() - t < 110, "still listening after 110s")
                time.sleep(0.25)
            closed(n)
            ok(lab.procs["bob"].poll() == None, "bob exited")
            return (
                "remote "
                + proof
                + " then refused %.2fs after private relay stopped and UDP cut; Bob still alive"
                % (T() - t)
            )
        p.kill()
        p.wait(5)
        if i == 23:
            release(n)
            return "remote " + proof + " then closed on SIGKILL"
        listener(n)
        return proof + " then immediate bind/listen after SIGKILL"
    if i == 26:
        mux = ["-S", "/home/alice/mux"]
        p = launch(["-M", *mux, *only], native=False)
        check(*pair(n, l))
        r = once([*mux, "-O", "check"], "")
        ok(not r.returncode and b"Master running" in r.stderr, "master check")
        r = once(mux, "printf MULTIPLEX")
        ok(not r.returncode and r.stdout == b"MULTIPLEX", "mux command")
        check(*pair(n, l))
        return "master running, MULTIPLEX exact, " + proof + " before and after"
    if i == 27:
        sock = "/home/alice/agent"
        agent = popen(
            ["ssh-agent", "-D", "-a", sock], stdout=sp.DEVNULL, stderr=sp.PIPE
        )
        stack.callback(finish, agent)
        e = {"SSH_AUTH_SOCK": sock}
        dial(sock)
        r = run(["ssh-add", "-l"], extra=e)
        ok(r.returncode == 1 and b"no identities" in r.stdout, "empty agent baseline")
        s = once(["-A"], "ssh-add -l", extra=e)
        ok(
            (s.returncode, s.stdout, s.stderr) == (r.returncode, r.stdout, r.stderr),
            "agent mismatch",
        )
        return "bridge -A empty disposable agent exact ssh-add response " + repr(
            r.stdout
        )
    if i == 28:
        xp = popen(
            ["Xvfb", ":43", "-screen", "0", "733x511x24", "-nolisten", "tcp"],
            stdout=sp.DEVNULL,
            stderr=sp.PIPE,
        )
        stack.callback(finish, xp)
        dial("/tmp/.X11-unix/X43")
        e = {"DISPLAY": ":43"}
        r = run(["xdpyinfo"], extra=e, check=True)
        s = once(["-Y"], "xdpyinfo", extra=e)
        ok(
            not s.returncode
            and b"733x511" in s.stdout
            and r.stdout.splitlines()[1:] == s.stdout.splitlines()[1:],
            "X response mismatch",
        )
        return (
            "bridge -Y Xvfb 733x511; xdpyinfo exact except DISPLAY "
            + str(len(s.stdout))
            + " stdout bytes"
        )


# F14 changes the resolver and F24 cuts UDP. Never run these on the host.
if not Path("/.dockerenv").exists() or socket.if_nameindex() != [(1, "lo")]:
    raise RuntimeError("Forwarding cases require Docker --network none")
lab = Lab().start()
run(["touch", "empty"], check=True)
try:
    for i in map(int, sys.argv[1:]):
        notes = []
        codes = []
        client = None
        case = f"F{i:02}"
        log(case)
        try:
            with contextlib.ExitStack() as stack:
                msg = main(i)
            tier = "Bridged" if i in (18, 26, 27, 28) else "Native"
            row = dict(id=case, status="PASS", evidence=f"{tier}: {msg}")
        except Exception as ex:
            traceback.print_exc()
            log(repr(ex), "exit", codes)
            row = dict(id=case, status="FAIL", evidence="; ".join(notes))
        print("RESULT", json.dumps(row))
finally:
    lab.close()
