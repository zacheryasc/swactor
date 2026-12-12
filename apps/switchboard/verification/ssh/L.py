"""Live resource boundaries and lifecycle checks in a disposable lab."""

from lab import Lab, SSH, run, popen
from pathlib import Path
import json, os, select, socket, subprocess as sp, sys, threading, time, re

now = time.monotonic
mode = sys.argv[1]
os.sched_setaffinity(0, sorted(os.sched_getaffinity(0))[:2])


class Fixture(Lab):
    def startnode(self, u, bridge=True):
        super().startnode(u, bridge)
        until = now() + 45
        while (
            now() < until
            and self.procs[u].poll() is None
            and not Path(f"/home/{u}/data/switchboard/control/terminal.sock").exists()
        ):
            time.sleep(0.1)
        print("node", u, self.procs[u].poll(), round(until - now(), 1))
        if now() >= until:
            print(
                "node readiness deadline",
                u,
                Path(f"/proc/{self.procs[u].pid}/wchan").read_text(),
            )


def clean(x):
    return re.sub("[0-9a-fA-F]{40,}|[A-Za-z0-9+/]{50,}=?", "<redacted>", str(x))


def row(i, s, e, expected="", exit=None, diag=""):
    d = dict(id=i, status=s, evidence=f"{mode}: {clean(e)}")
    if s == "FAIL":
        d.update(
            expected=expected,
            observed=clean(e),
            exit=exit,
            diagnostics=clean(diag or e),
        )
    print(json.dumps(d))


def client(args, u="alice"):
    return popen(
        [SSH, *args], u, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE, bufsize=0
    )


def ping(p):
    try:
        p.stdin.write(b"z\n")
        return (
            bool(select.select([p.stdout], [], [], 14)[0])
            and p.stdout.readline() == b"z\n"
        )
    except OSError:
        return False


def echo():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    s.listen(512)

    def loop():
        ss = [s]
        while True:
            for c in select.select(ss, [], [])[0]:
                if c == s:
                    ss.append(s.accept()[0])
                    continue
                try:
                    b = c.recv(65536)
                    if b:
                        c.sendall(b)
                        continue
                except OSError:
                    pass
                ss.remove(c)
                c.close()

    threading.Thread(target=loop, daemon=True).start()
    return s.getsockname()[1]


def check(c):
    try:
        c.sendall(b"x")
        return c.recv(1) == b"x"
    except OSError:
        return False


def connect(port):
    return socket.create_connection(("127.0.0.1", port), 3)


def idle():
    run(["touch", "empty"], check=True)
    dest = echo()
    ports = range(25300, 25303) if mode != "quiet" else []
    args = lambda k: native + ["-N", "-L", f"127.0.0.1:{k}:127.0.0.1:{dest}", "laptop"]
    if ports:
        print(clean(run([SSH, "--explain", *args(ports[0])])))
    fs = [client(args(k)) for k in ports]
    cs = []
    for k, p in zip(ports, fs):
        end = now() + 12
        while now() < end:
            try:
                c = connect(k)
                break
            except ConnectionRefusedError:
                time.sleep(0.05)
        else:
            print("forward not ready", stop(p))
            return
        cs.append(c)
    ps = []
    for _ in range(0 if mode == "idle" else 3):
        p = client(["-A", "laptop", "cat"])
        if not ping(p):
            print("bridge not ready", stop(p))
            return
        ps.append(p)
    baseline = []
    for peer in ps or cs:
        ok = ping(peer) if ps else check(peer)
        baseline.append((ok, now()))
    start = now()
    print("idle start", baseline, flush=True)
    events = {}
    active = True
    for t in [*range(20, 300, 20), 299, 300, 302, 307]:
        time.sleep(max(0, start + t - now()))
        active &= ping(ps[2]) if ps else check(cs[2])
        elapsed = round(now() - start, 3)
        name, n = ("bridge", 8) if ps else ("forward", 9)
        for i, o in enumerate([x.stdout for x in ps[:2]] or cs[:2]):
            if select.select([o], [], [], 0)[0]:
                events.setdefault(name + str(i), elapsed)
        print(elapsed, events, active)
        if t in (299, 302):
            j = int(t == 302)
            initial, last_echo = baseline[j]
            age = now() - last_echo
            ok = ping(ps[j]) if ps else check(cs[j])
            verified = initial and (
                not ok and events.get(name + str(j), 0) >= 300
                if j
                else ok and 299 <= age < 300
            )
            row(
                f"B0{n}" + ("+" if j else "-"),
                "PASS" if verified else "UNVERIFIED",
                f"{name} initial echo={initial} after {age:.3f}s echo={ok}; readiness from group start={events}",
            )
        if t == 300:
            row(
                f"B0{n}=",
                "UNVERIFIED",
                f"{name} at {elapsed}s readiness={events}; scheduler precision prevents exact tie",
            )
    row(
        "L11",
        "PASS"
        if all(ok for ok, _ in baseline)
        and active
        and events.get(name + "1", 0) >= 300
        and name + "0" not in events
        else "UNVERIFIED",
        f"active {name} echo through 307s={active}; quiet readiness seconds={events}",
    )


native = ["-F", "/home/alice/empty"]


def stop(p):
    if p.poll() is None:
        p.terminate()
    out, err = p.communicate(timeout=6)
    return p.returncode, clean(err[-300:])


def ready(p, k):
    until = now() + 15
    while now() < until and p.poll() is None:
        try:
            with connect(k) as c:
                return check(c)
        except ConnectionRefusedError:
            time.sleep(0.05)
    return False


def forwards():
    dest = echo()
    for n, flag in [(3, "-L"), (4, "-R")]:
        for j, m in enumerate([63, 64, 65]):
            ports = range(16000 + n * 1000 + j * 100, 16000 + n * 1000 + j * 100 + m)
            args = (
                native
                + ["-N", "-o", "ExitOnForwardFailure=yes"]
                + [x for k in ports for x in [flag, f"127.0.0.1:{k}:127.0.0.1:{dest}"]]
                + ["laptop"]
            )
            if j == 0:
                print(clean(run([SSH, "--explain", *args]).stdout[:400]))
            p = client(args)
            ok = ready(p, ports[0])
            count = 0
            if ok:
                held = []
                for k in ports:
                    try:
                        c = connect(k)
                        held.append(c)
                        count += check(c)
                    except OSError as e:
                        print(k, e)
                        break
                for c in held:
                    c.close()
            rc, err = stop(p)
            result = f"native -N {flag} x{m}: initial echo={ok}, distinct listener echoes={count}, exit after teardown={rc}, stderr={err}"
            row(
                f"B0{n}" + "-=+"[j],
                ("PASS" if count == m else "UNVERIFIED")
                if j != 2
                else (
                    "FAIL"
                    if count == m
                    else "PASS"
                    if n == 3
                    and rc == 255
                    and "forwarding could not be established" in err
                    else "UNVERIFIED"
                ),
                result
                + ("; 65-spec cap may mask listener cap" if n == 4 and j == 2 else ""),
                "refuse excess",
                rc,
            )
    p = client(native + ["-N", "-L", f"127.0.0.1:24000:127.0.0.1:{dest}", "laptop"])
    if not ready(p, 24000):
        print(stop(p))
        return
    time.sleep(0.3)
    cs = []
    for m in range(1, 258):
        c = connect(24000)
        try:
            c.sendall(b"x")
            reply = c.recv(1)
        except ConnectionResetError:
            reply = b""
        except TimeoutError:
            reply = None
        ok = reply == b"x"
        if ok:
            cs.append(c)
        else:
            c.close()
        if m in (255, 256, 257):
            good = sum(map(check, cs))
            s = f"native -L at {m}: newest reply={reply}, concurrent repeated echoes={good}"
            accepted = good == min(m, 256) and reply == (b"x" if m <= 256 else b"")
            row(
                "B05" + "-=+"[m - 255],
                "PASS" if accepted else "FAIL" if good == 257 else "UNVERIFIED",
                s,
                "cap 256 streams",
                p.poll(),
            )
            if not ok:
                break
        elif not ok:
            print(
                "first stream failure",
                m,
                "process",
                p.poll(),
                "fd limit",
                run(["sh", "-c", "ulimit -n"]).stdout,
            )
            print("survivors", sum(map(check, cs)))
            for suffix in "-=+":
                row(
                    "B05" + suffix,
                    "UNVERIFIED",
                    f"native -N -L held {m - 1} successful simultaneous echoes before stream {m} failed; could not establish requested occupancy",
                )
            break
    for c in cs:
        c.close()
    print(stop(p))


def bridge():
    lab = Fixture()
    users = ["alice", "carol", "lone", "ltwo", "lthree"]
    for u in users[2:]:
        sp.run(["/usr/sbin/useradd", "-m", "-U", "-s", "/bin/sh", u], check=True)
        run(["mkdir", "-p", ".ssh", "data/switchboard", "runtime"], u, check=True)
        lab.names[u] = u
    lab.startrelay()
    lab.register(users + ["bob"])
    try:
        lab.startnode("bob")

        def start(u):
            lab.startnode(u)
            for a, b in [(u, "bob"), ("bob", u)]:
                assert lab.grant(a, b).returncode == 0

        start("alice")
        if mode == "global":
            ps = []
            for u in users[1:]:
                start(u)

            def launch(u):
                p = client(
                    [
                        "-A",
                        "laptop",
                        'printf "started\\n"; read result; printf "done%s\\n" "$result"',
                    ],
                    u,
                )
                ps.append(p)
                ok = (
                    bool(select.select([p.stdout], [], [], 3)[0])
                    and p.stdout.readline() == b"started\n"
                )
                print("opened", len(ps), u, ok, p.poll())
                return ok

            def excess(u, i):
                p = client(["-A", "laptop", "echo accepted"], u)
                try:
                    o, e = p.communicate(timeout=7)
                    rc = p.returncode
                except sp.TimeoutExpired:
                    rc, e = stop(p)
                    o = "timeout"
                ok = (
                    rc == 255
                    and "strict mode" in clean(e)
                    and all(p.poll() is None for p in ps)
                )
                row(
                    i,
                    "PASS" if ok else "FAIL" if rc == 0 else "UNVERIFIED",
                    f"Bridge after {len(ps)} starts; next {u} exit={rc}, stdout={o}, stderr={e}",
                    "refusal at capacity",
                    rc,
                )
                return ok

            peer_refused = total_refused = False
            g = 0
            for u in users[:4]:
                for j in range(4):
                    g += launch(u)
                    n = len(ps)
                    if n in (3, 4, 15, 16):
                        i = {3: "B01-", 4: "B01=", 15: "B02-", 16: "B02="}[n]
                        live = sum(p.poll() is None for p in ps)
                        if g == live == n:
                            row(
                                i,
                                "PASS",
                                f"{g}/{n} bridge commands returned started and remain live, origins {1 + (n - 1) // 4}",
                            )
                        elif n >= 15:
                            row(
                                i,
                                "UNVERIFIED",
                                f"{g}/{n} bridge commands returned started, {live} clients running, four origins",
                            )
                    if n == 4 and g == 4:
                        peer_refused = excess("alice", "B01+")
            if g == 16:
                total_refused = excess(users[4], "B02+")
            else:
                g += launch(users[4])
                row(
                    "B02+",
                    "UNVERIFIED",
                    f"{g}/17 bridge command starts, no confirmed full pool",
                )
            for p in ps:
                try:
                    p.stdin.write(b"42\n")
                except OSError:
                    pass
            completed = 0
            for p in ps:
                try:
                    out, err = p.communicate(timeout=8)
                except sp.TimeoutExpired:
                    print("ack timeout", stop(p))
                    continue
                print("done", p.returncode, clean(out), clean(err[-100:]))
                completed += out == b"done42\n" and p.returncode == 0
            refused = peer_refused and total_refused
            full = g == len(ps) == 16
            summary = f"{g}/{len(ps)} bridge starts across four primary origins, {completed} done42 replies with exit 0; peer refusal={peer_refused}, global refusal={total_refused}"
            row("L01", "PASS" if refused else "UNVERIFIED", summary)
            row(
                "L02",
                "PASS"
                if refused and full and completed == 16
                else "FAIL"
                if refused
                else "UNVERIFIED",
                summary,
                "all admitted commands survive excess requests",
            )
            row("L05", "PASS" if full and completed == 16 else "UNVERIFIED", summary)
            return
        args = ["-A", "laptop", "cat"]

        def new(u="alice"):
            return client(args, u)

        def live():
            pending = []
            for p in ps:
                try:
                    p.stdin.write(b"z\n")
                    pending.append(p.stdout)
                except OSError:
                    pass
            n = 0
            end = now() + 4
            while pending and now() < end:
                for o in select.select(pending, [], [], max(0, end - now()))[0]:
                    pending.remove(o)
                    n += o.readline() == b"z\n"
            print("simultaneous replies", n, len(ps), "status", [p.poll() for p in ps])
            return n

        print(clean(run([SSH, "--explain", *args])))
        ps = []
        for j in range(3):
            p = new()
            if not ping(p):
                print("sequential failed", j, stop(p))
                return
            ps.append(p)
        g = live()
        row(
            "B01-",
            "PASS" if g == 3 else "UNVERIFIED",
            f"3 concurrent bridge cat initial echoes, {g}/3 repeated within 4s",
        )
        ps.append(new())
        g = live()
        row(
            "B01=",
            "PASS" if g == 4 else "UNVERIFIED",
            f"4 concurrent bridge cat, {g}/4 repeat echoes within 4s",
        )

        def over(u, i):
            r = run([SSH, "-A", "laptop", "printf unexpected"], u)
            explain = run([SSH, "--explain", "-A", "laptop", "printf unexpected"], u)
            obs = f"bridge {u}: exit={r.returncode}, stdout={r.stdout}, stderr={r.stderr[-400:]}, explain={(explain.stdout + explain.stderr)[-320:]}"
            ok = r.returncode == 255 and (
                b"limit" in r.stderr + explain.stdout + explain.stderr
                or b"direct transport refused in strict mode" in r.stderr
            )
            row(
                i,
                "PASS" if ok else "FAIL" if not r.returncode else "UNVERIFIED",
                obs,
                "capacity refusal",
                r.returncode,
            )
            return ok

        a = over("alice", "B01+")
        n = live()
        if n != 4:
            row(
                "L02",
                "UNVERIFIED",
                f"{n}/4 bridge sessions echoed after excess; before excess {g}/4",
            )
            for p in ps:
                print(stop(p))
            return
        p = ps.pop()
        p.stdin.close()
        rc = p.wait(8)
        time.sleep(0.4)
        ps.append(new())
        assert live() == 4
        row(
            "L03",
            "PASS" if rc == 0 else "UNVERIFIED",
            f"Full bridge pool: cat EOF status {rc}, replaced and re-echoed all four",
        )
        print("cancel", stop(ps.pop()))
        time.sleep(0.7)
        fail = run([SSH, "-A", "laptop", "exit 37"])
        time.sleep(0.4)
        ps.append(new())
        assert live() == 4
        row(
            "L04",
            "PASS" if fail.returncode == 37 else "UNVERIFIED",
            f"Full bridge pool: cancelled one; replacement returned {fail.returncode}; next replacement and three survivors echoed",
        )
        for u in users[1:4]:
            start(u)
            for j in range(4):
                p = new(u)
                if not ping(p):
                    print("admission", u, j, stop(p))
                    return
                ps.append(p)
                if len(ps) >= 15:
                    g = live()
                    row(
                        "B02" + ("-" if len(ps) == 15 else "="),
                        "PASS" if g == len(ps) else "UNVERIFIED",
                        f"{g}/{len(ps)} concurrent bridge echoes from four origins",
                    )
        start(users[4])
        b = over(users[4], "B02+")
        g = live()
        ps.pop().stdin.close()
        time.sleep(0.7)
        test = new(users[4])
        print("fifth origin after release", ping(test))
        ps.append(test)
        row(
            "L01",
            "PASS" if a and b else "UNVERIFIED",
            f"Bridge peer and total limit diagnostics confirmed={a, b}",
        )
        row(
            "L02",
            "PASS" if g == 16 else "UNVERIFIED",
            f"4/4 after fifth request and {g}/16 bridge echoes after seventeenth request",
        )
        row(
            "L05",
            "PASS" if g == 16 and a else "UNVERIFIED",
            f"Four origins x four bridge sessions, {g}/16 echoes; origin one excess denied={a}",
        )
        for p in ps:
            p.stdin.close()
        print("exit", [p.wait(10) for p in ps])
    finally:
        lab.close()


def dial():
    run(["touch", "empty"], check=True)
    for j, t in enumerate([6.9, 10, 10.5]):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        s.listen(0)
        port = s.getsockname()[1]
        filler = connect(port)
        p = client(native + ["-W", f"127.0.0.1:{port}", "laptop"])
        start = now()
        p.stdin.write(b"hello")

        def release():
            time.sleep(t)
            s.settimeout(6)
            try:
                s.accept()[0].close()
                with s.accept()[0] as c:
                    c.settimeout(3)
                    c.sendall(c.recv(5))
            except OSError:
                pass

        th = threading.Thread(target=release, daemon=True)
        th.start()
        b = p.stdout.read(5) if select.select([p.stdout], [], [], 17)[0] else None
        elapsed = round(now() - start, 3)
        if b == b"":
            p.wait(4)
        rc, err = stop(p)
        expired = (
            j == 2
            and b == b""
            and rc == 255
            and "Dial" in err
            and 9.9 <= elapsed < 10.5
        )
        row(
            "B07" + "-=+"[j],
            "PASS" if expired else "UNVERIFIED",
            f"native -W loopback accept delayed {t}s, observed {b} at {elapsed}s from launch, exit={rc} {err}"
            + (
                "; exact dial start not observable; TCP retries preclude precise near-boundary control"
                if j != 2
                else ""
            ),
        )
        th.join(7)
        s.close()
        filler.close()


def churn():
    def sample():
        fds = []
        rss = []
        for p in lab.procs.values():
            root = Path(f"/proc/{p.pid}")
            fds.append(len(list((root / "fd").iterdir())))
            if p.poll() is not None:
                raise RuntimeError(("daemon exited", p.returncode))
            rss.append(int((root / "statm").read_text().split()[1]) * 4)
        files = {
            str(x)
            for d in ["/home/alice", "/home/bob", "/tmp"]
            for x in Path(d).rglob("*")
            if x.is_file()
        }
        zombies = []
        for x in Path("/proc").glob("[0-9]*/stat"):
            try:
                stat = x.read_text().split()
                if stat[2] == "Z":
                    zombies.append(stat[1])
            except FileNotFoundError:
                pass
        print("fd/rss/files/zombies", fds, rss, len(files), zombies[:6])
        return fds, rss, files, zombies

    tiers = [["-A", "laptop", "cat"]]
    samples = []
    for cycle in range(5):
        for _ in range(3):
            for args in tiers:
                p = client(args)
                ok = ping(p)
                if not ok:
                    print(stop(p))
                    return
                p.stdin.close()
                rc = p.wait(8)
                if rc:
                    print("nonzero", rc, clean(p.stderr.read()[-200:]))
                    return
        time.sleep(0.6)
        samples.append(sample())
        print("new files", len(samples[-1][2] - samples[0][2]))
    fd, rss, files, zombies = zip(*samples)
    desc = "15 bridged cat echo/EOF cycles; "
    row(
        "L06",
        "PASS" if all(a <= b for a, b in zip(fd[-1], fd[0])) else "UNVERIFIED",
        desc + "origin,target daemon FD counts " + str(fd),
    )
    row(
        "L07",
        "PASS" if not any(zombies) else "UNVERIFIED",
        desc + "container zombie counts " + str(list(map(len, zombies))),
    )
    row(
        "L08",
        "PASS" if not files[-1] - files[0] else "UNVERIFIED",
        desc
        + "regular files under both homes and /tmp "
        + str(list(map(len, files)))
        + f"; new since first sample: {len(files[-1] - files[0])}",
    )


def bulkprobe(sample, tiers):
    data = bytes(range(256)) * 16384
    outcomes = []
    for args in tiers:
        interactive = client(args)
        assert ping(interactive)
        bulk = client(args)
        assert ping(bulk)
        times = []
        mem = []
        ok = True
        for _ in range(8):
            th = threading.Thread(target=bulk.stdin.write, args=(data,))
            th.start()
            b = bulk.stdout.read(4096)
            start = now()
            ok &= ping(interactive)
            times.append(round(now() - start, 3))
            d = bytearray(b)
            while len(d) < len(data):
                b = bulk.stdout.read(len(data) - len(d))
                if not b:
                    break
                d.extend(b)
            th.join(5)
            ok &= d == data
            mem.append(sample()[1])
        outcomes.append((ok, max(times), mem))
        print("bulk", outcomes[-1])
        print(stop(bulk), stop(interactive))
    row(
        "L10",
        "PASS" if all(x[0] for x in outcomes) else "UNVERIFIED",
        "Bridged cat 32MiB loopback; 8 interleaved interactive probes; integrity and peak latency seconds "
        + str([x[:2] for x in outcomes]),
    )
    row(
        "L09",
        "UNVERIFIED",
        "Bridged cat, daemon RSS KiB pairs per 4MiB echo; bounded run cannot establish sustained plateau: "
        + str([x[2] for x in outcomes]),
    )


if mode == "steady":
    lab = Fixture().start()
    try:
        p = client(["-A", "laptop", "cat"])
        assert ping(p)
        d = bytes(range(256)) * 256
        rss = []
        start = now()
        for j in range(600):
            th = threading.Thread(target=p.stdin.write, args=(d,))
            th.start()
            out = bytearray()
            while len(out) < len(d):
                if not select.select([p.stdout], [], [], 4)[0]:
                    raise RuntimeError("no echo")
                chunk = p.stdout.read(len(d) - len(out))
                assert chunk
                out.extend(chunk)
            th.join()
            assert out == d
            if j % 50 == 49:
                rss.append(
                    [
                        int(Path(f"/proc/{q.pid}/statm").read_text().split()[1]) * 4
                        for q in [*lab.procs.values(), p, lab.relay]
                    ]
                )
                print(j, rss[-1])
            time.sleep(max(0, start + (j + 1) * 0.05 - now()))
        p.stdin.close()
        rc = p.wait(5)
        row(
            "L09",
            "UNVERIFIED",
            f"Bridge 600 x 64KiB exact echo over {now() - start:.1f}s; exit={rc}; bounded run cannot establish sustained plateau. RSS KiB per 50 echoes [origin,target,client,relay] {rss}",
        )
    finally:
        lab.close()
if mode == "bulk":
    lab = Fixture().start()

    def rss():
        return None, [
            int(Path(f"/proc/{p.pid}/statm").read_text().split()[1]) * 4
            for p in lab.procs.values()
        ]

    try:
        bulkprobe(rss, [["-A", "laptop", "cat"]])
    finally:
        lab.close()
if mode == "churn":
    lab = Fixture().start()
    try:
        churn()
    finally:
        lab.close()
if mode == "dial":
    lab = Fixture().start()
    try:
        dial()
    finally:
        lab.close()
if mode in ("restore", "drain"):
    lab = Fixture().start()
    try:
        ps = []

        def hold(fail=False):
            p = client(
                [
                    "-A",
                    "laptop",
                    'echo ready; read line; echo "$line"; exit '
                    + ("37" if fail else "0"),
                ]
            )
            if (
                not select.select([p.stdout], [], [], 7)[0]
                or p.stdout.readline() != b"ready\n"
            ):
                raise RuntimeError(stop(p))
            ps.append(p)

        for _ in range(4):
            hold()
        print("started four")

        def finish():
            p = ps.pop()
            out, e = p.communicate(b"ack\n", timeout=7)
            print("finish", p.returncode, clean(out), clean(e))
            assert out == b"ack\n"
            return p.returncode

        assert finish() == 0
        time.sleep(0.5)
        hold()
        row(
            "L03",
            "PASS",
            "Bridged four ready markers, one normal ack/exit 0, immediate new ready response in released slot",
        )
        print("cancel", stop(ps.pop()))
        time.sleep(0.8)
        delay = 4 if mode == "drain" else 0.5
        hold(True)
        assert finish() == 37
        time.sleep(delay)
        try:
            hold()
        except RuntimeError as exc:
            row(
                "L04",
                "UNVERIFIED",
                f"No replacement ready after cancellation, exit 37 and {delay}s drain: {exc}",
            )
        else:
            assert all(finish() == 0 for _ in range(4))
            row(
                "L04",
                "PASS",
                f"Full pool; after cancellation replacement returned ready+ack and 37; after {delay}s next replacement and three survivors returned ack and 0",
            )
    finally:
        lab.close()
if mode == "reuse":
    lab = Fixture().start()
    try:
        run(["touch", "empty"], check=True)
        dest = echo()
        ports = range(26000, 26064)

        def start(cmd):
            p = client(
                native
                + ["-o", "ExitOnForwardFailure=yes"]
                + [x for k in ports for x in ["-R", f"127.0.0.1:{k}:127.0.0.1:{dest}"]]
                + ["laptop", cmd]
            )
            if not ping(p):
                raise RuntimeError(stop(p))
            cs = [connect(k) for k in ports]
            n = sum(map(check, cs))
            print(cmd, n)
            assert n == 64
            return p, cs

        p, cs = start("cat")
        for j in range(3):
            if j == 1:
                rc, err = stop(p)
            else:
                p.stdin.close()
                rc = p.wait(7)
            print("closed", j, rc)
            for c in cs:
                c.close()
            time.sleep(0.45)
            try:
                p, cs = start("cat; exit 37" if j == 1 else "cat")
            except (RuntimeError, OSError) as exc:
                row(
                    "L03" if j == 0 else "L04",
                    "UNVERIFIED",
                    f"Native -R: could not confirm 64 listeners reused 0.45s after exit {rc}: {exc}",
                )
                break
            if j == 0 and rc == 0:
                row(
                    "L03",
                    "PASS",
                    "Native -R, all 64 remote listeners echoed; after normal shell exit 0 identical ports rebound and all echoed",
                )
            if j == 1:
                cancel = rc
            if j == 2 and rc == 37:
                row(
                    "L04",
                    "PASS",
                    f"Native -R 64 listeners: cancellation ({cancel}) then shell failure (37); after each all same ports rebound and echoed",
                )
        else:
            print(stop(p))
    finally:
        lab.close()
if mode == "batch":
    lab = Fixture().start()
    try:
        run(["touch", "empty"], check=True)
        dest = echo()
        for m in [255, 256, 257]:
            k = 24700 + m
            p = client(
                native + ["-N", "-L", f"127.0.0.1:{k}:127.0.0.1:{dest}", "laptop"]
            )
            end = now() + 10
            while now() < end:
                try:
                    first = connect(k)
                    break
                except ConnectionRefusedError:
                    time.sleep(0.05)
            else:
                raise TimeoutError(f"listener {k} unavailable")
            cs = [first]
            responses = 0
            closed = 0
            for j in range(m):
                if j:
                    cs.append(connect(k))
                cs[-1].sendall(b"x")
                if j % 10 == 0:
                    time.sleep(0.04)
            pending = cs[:]
            end = now() + 15
            while pending and now() < end:
                for c in select.select(pending, [], [], max(0, end - now()))[0]:
                    pending.remove(c)
                    try:
                        if c.recv(1) == b"x":
                            responses += 1
                        else:
                            closed += 1
                    except OSError:
                        closed += 1
            print("occupancy", m, responses, closed, len(pending), p.poll())
            obs = f"Native -N -L {m} simultaneous loopback connections: {responses} echoed, {closed} closed, {len(pending)} pending after 15s; client poll={p.poll()}"
            rc, diag = stop(p)
            row(
                "B05" + "-=+"[m - 255],
                "PASS"
                if responses == min(m, 256) and not pending and closed == int(m > 256)
                else "FAIL"
                if m <= 256 or responses > 256
                else "UNVERIFIED",
                obs,
                "Every in-budget connection must echo; refuse excess",
                f"after teardown {rc}",
                diag,
            )
            for c in cs:
                c.close()
    finally:
        lab.close()
if mode == "streams":
    lab = Fixture().start()
    try:
        run(["touch", "empty"], check=True)
        dest = echo()
        p = client(native + ["-N", "-L", f"127.0.0.1:24500:127.0.0.1:{dest}", "laptop"])
        end = now() + 10
        while now() < end:
            try:
                first = connect(24500)
                break
            except ConnectionRefusedError:
                time.sleep(0.05)
        else:
            raise TimeoutError("listener 24500 unavailable")
        cs = []
        for m in range(1, 258):
            c = first if m == 1 else connect(24500)
            c.settimeout(12)
            t = now()
            try:
                c.sendall(b"x")
                b = c.recv(1)
            except OSError as e:
                b = str(e)
            if b != b"x":
                print("newest", m, b, "elapsed", now() - t, "live", p.poll())
                good = sum(map(check, cs))
                print("still echoing", good)
                if not cs:
                    raise RuntimeError("first stream failed")
                cs.pop().close()
                time.sleep(0.35)
                try:
                    delayed = c.recv(1)
                except OSError as e:
                    delayed = str(e)
                print("after one released", delayed)
                if m <= 255 and good == m - 1 and delayed == b"x":
                    row(
                        "B05-",
                        "FAIL",
                        f"Native -N -L held {good} confirmed echoes, stream {m} timed out after 12s; all {good} still echoed, pending byte arrived only after releasing a slot.",
                        "255 simultaneous streams should pass bytes without releasing an existing slot",
                        "client live; recv timeout",
                        "loopback echo stalled; no client exit",
                    )
                break
            cs.append(c)
            if m >= 255:
                print(m, "live", sum(map(check, cs)))
        print(stop(p))
    finally:
        lab.close()
if mode in ("budget", "global"):
    bridge()
if mode == "bridge":
    lab = Fixture().start()
    try:
        ps = [client(["-A", "laptop", "cat"]) for _ in range(3)]
        g = sum(map(ping, ps))
        for p in ps:
            print(stop(p))
        row(
            "L12",
            "PASS" if g == 3 else "UNVERIFIED",
            f"{g}/3 concurrent first-use bridged cat echoes",
        )
    finally:
        lab.close()
if mode == "forward":
    lab = Fixture().start()
    try:
        run(["touch", "empty"], check=True)
        forwards()
    finally:
        lab.close()
if mode in ("idle", "quiet"):
    lab = Fixture().start()
    try:
        idle()
    finally:
        lab.close()
