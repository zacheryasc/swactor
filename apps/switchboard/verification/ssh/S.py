import contextlib, fcntl, hashlib, json, os, pwd, re, select, shlex, shutil, signal, subprocess as sp, termios, time, traceback
from pathlib import Path
from lab import Lab, SSH, popen, run

now = time.monotonic
pipe = sp.PIPE


def log(*a):
    text = " ".join(map(str, a))
    text = re.sub("[0-9a-f]{64}", "<id>", text)
    print(case, tier, text)
    notes.append(text)


def require(ok, msg):
    if not ok:
        raise AssertionError(msg)


def ssh(cmd=None, *flags):
    return (
        [SSH]
        + (["-A"] if bridge else ["-F", "/home/alice/empty"])
        + list(flags)
        + ["laptop"]
        + ([cmd] if cmd else [])
    )


def brief(s):
    return (
        repr(s)
        if len(s) < 220
        else f"{len(s)}B sha256[:16]={hashlib.sha256(s).hexdigest()[:16]} tail={s[-64:]!r}"
    )


def check(cmd, data=b"", out=None, status=0, err=b"", flags=()):
    args = ssh(cmd, *flags)
    r = run(args, data=data, timeout=12)
    codes.append(r.returncode)
    log(args[1:], brief(r.stdout), brief(r.stderr), "rc", r.returncode)
    require(
        r.returncode == status
        and (err is None or err == r.stderr)
        and (out is None or r.stdout == out),
        f"expect rc={status}, stdout={brief(out) if out != None else 'any'}, stderr={brief(err) if err != None else 'any'}",
    )
    return r.stdout


def ctty():
    fcntl.ioctl(0, termios.TIOCSCTTY, 0)


@contextlib.contextmanager
def terminal(cmd=None, *flags):
    m, s = os.openpty()
    termios.tcsetwinsize(s, (26, 85))
    orig = termios.tcgetattr(s)
    p = popen(
        ssh(cmd, *flags),
        stdin=s,
        stdout=s,
        stderr=s,
        start_new_session=True,
        preexec_fn=ctty,
    )

    def expect(token, timeout=4):
        end = now() + timeout
        b = b""
        while token not in b:
            if not select.select([m], [], [], max(0, end - now()))[0]:
                log("PTY timeout", brief(b))
                raise AssertionError("expected terminal token " + repr(token))
            b += os.read(m, 65536)
        log("PTY", brief(b))
        return b

    try:
        yield p, lambda b: os.write(m, b), expect, s, orig
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
        codes.append(p.returncode)
        log("pty rc", p.returncode)
        os.close(m)
        os.close(s)


def exact(fd, n, timeout=4):
    b = bytearray()
    end = now() + timeout
    while len(b) < n:
        if not select.select([fd], [], [], max(0, end - now()))[0]:
            break
        part = os.read(fd.fileno(), min(n - len(b), 65536))
        if not part:
            break
        b.extend(part)
    require(len(b) == n, f"expected {n} bytes with stream open; got {len(b)}")
    return bytes(b)


@contextlib.contextmanager
def pipes(cmd):
    p = popen(ssh(cmd), stdin=pipe, stdout=pipe, stderr=pipe, bufsize=0)
    try:
        yield p
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
        codes.append(p.returncode)
        log("pipe rc", p.returncode, "err", brief(p.stderr.read()))


def py(code):
    return "exec python3 -c " + shlex.quote(code)


def done(p):
    require(p.wait(4) == 0, "expected clean client exit")


def waitfor(fn, t=3):
    end = now() + t
    while not fn():
        if now() > end:
            return False
        time.sleep(0.025)
    return True


block = bytes(range(256)) * 4096
big = block * 8


def exercise(k):
    if k == 1:
        run(["sh", "-ec", 'echo "export SB_LOGIN=yes" >>.profile'], "bob", check=True)
        with terminal() as (p, w, read, s, orig):
            w(b'printf "login=%s:%s:%s:%s\\n" "$0" "$SB_LOGIN" "$(id -un)" "$(tty)"\n')
            b = read(b":bob:/dev/pts/")
            w(b"exit 0\n")
            done(p)
            require(b":yes:bob:" in b, "interactive login shell reads .profile")
    if k == 2:
        r = check('printf "%s:%s" "$(id -un)" "${SSH_CONNECTION:+bridge}"')
        require(
            r == (b"bob:bridge" if bridge else b"bob:"),
            "bob and expected SSH_CONNECTION presence",
        )
    if k == 3:
        for flag in ["-t", "-tt", "-T"]:
            with terminal(
                "if test -t 0; then echo allocated; else echo plain; fi", flag
            ) as (p, w, read, s, orig):
                read(b"plain" if flag == "-T" else b"allocated")
                done(p)
        check("test -t 0 && echo forced", out=b"forced\r\n", flags=["-tt"], err=None)
    if k == 4:
        with terminal("stty size; read line; stty size", "-t") as (p, w, read, s, orig):
            read(b"26 85")
            termios.tcsetwinsize(s, (43, 121))
            time.sleep(0.25)
            w(b"\n")
            read(b"43 121")
            done(p)
    if k == 5:
        with terminal() as (p, w, read, s, orig):
            w(b"echo begin-$(id -un); sleep 30\n")
            read(b"begin-bob")
            time.sleep(0.12)
            w(b"\x03")
            time.sleep(0.1)
            w(b"echo interrupted-$?\n")
            read(b"interrupted-130")
            w(b"exit 0\n")
            done(p)
    if k == 6:
        check("cat; echo eof", b"abc", b"abceof\n")
        with terminal("echo start; cat; echo end", "-t") as (p, w, read, s, orig):
            read(b"start")
            w(b"\x04")
            read(b"end")
            done(p)
    if k == 7:
        with terminal("echo connected; read line; exit 37", "-t") as (
            p,
            w,
            read,
            s,
            orig,
        ):
            read(b"connected")
            raw = termios.tcgetattr(s) != orig
            w(b"\n")
            rc = p.wait(4)
            restored = termios.tcgetattr(s) == orig
            log("changed", raw, "restored", restored)
            require(
                raw and restored and rc == 37,
                "terminal changed during session then restored on disconnect, rc37",
            )
    if k == 8:
        check("printf data; printf warning >&2", out=b"data", err=b"warning")
    if k == 9:
        # Repeated short native sessions exercise the race between status and EOF.
        for _ in range(1 if bridge else 12):
            for status in (0, 1, 37, 127, 255):
                check("printf ran; exit " + str(status), out=b"ran", status=status)
    if k == 10:
        check(
            "printf ran; kill -TERM $$",
            out=b"ran",
            status=255 if bridge else 143,
            err=None,
        )
    if k == 11:
        x = "Grüße 日本語 한글 é\n".encode()
        check("cat", x, x)
    if k == 12:
        check("cat", block, block)
    if k in [13, 14]:
        size = 1 if k == 13 else 8193
        with pipes(
            py(
                f"import sys; r=sys.stdin.buffer; w=sys.stdout.buffer\nwhile True:\n b=r.read({size})\n if not b:break\n w.write(bytes(c^90 for c in b));w.flush()"
            )
        ) as p:
            for i in (0, 1, 255, 127, 64):
                x = bytes([i]) * size
                start = now()
                p.stdin.write(x)
                y = exact(p.stdout, size)
                require(
                    y == bytes([i ^ 90]) * size and p.poll() is None,
                    "transformed reply before EOF, client live",
                )
                log(
                    "open RTT",
                    size,
                    "B",
                    i,
                    "->",
                    y[0],
                    round(1000 * (now() - start), 2),
                    "ms",
                )
            p.stdin.close()
            done(p)
    if k == 15:
        check(
            py("import sys;sys.stdout.buffer.write(bytes(range(256))*32768)"), out=big
        )
    if k == 16:
        check(
            py(
                'import sys\nfor x in iter(lambda:sys.stdin.buffer.read(32768),b""):\n sys.stdout.buffer.write(x);sys.stderr.buffer.write(x[::-1])'
            ),
            big,
            big,
            err=big[::-1],
        )
    if k == 17:
        flag = Path("/home/bob/writer-done" + tier)
        with pipes(
            py(
                f'import sys;sys.stdout.buffer.write(bytes(range(256))*32768);sys.stdout.flush();open("writer-done{tier}","w").close()'
            )
        ) as p:
            first = exact(p.stdout, 1024)
            time.sleep(0.35)
            blocked = not flag.exists()
            log("8MiB writer incomplete after pause", blocked)
            h = hashlib.sha256(first)
            for _ in range(127):
                h.update(exact(p.stdout, 65536))
                time.sleep(0.003)
            h.update(exact(p.stdout, 65536 - 1024))
            done(p)
            log("digest", h.hexdigest()[:16])
            require(
                blocked
                and flag.exists()
                and h.digest() == hashlib.sha256(big).digest(),
                "blocked remote producer resumes and delivers exact 8MiB",
            )
    if k == 18:
        check(
            'x="a b"; printf "%s" "$x" | tr a-z A-Z >s18; printf "[%s]" "$(cat <s18)"',
            out=b"[A B]",
        )
    if k == 19:
        check(
            'printf "%s:%s:%s:%s" "$PWD" "$HOME" "$USER" "$SHELL"',
            out=(" /home/bob:/home/bob:bob:" + pwd.getpwnam("bob").pw_shell)
            .strip()
            .encode(),
        )
    if k == 20:
        apps = ["vim" if shutil.which("vim") else "vi", "top", "tmux"]
        for app in apps:
            if not shutil.which(app):
                raise FileNotFoundError(app)
            with terminal(app, "-t") as (p, w, read, s, orig):
                if app == "top":
                    read(b"Tasks:")
                    w(b"q")
                elif app == "tmux":
                    read(b"[0]")
                    w(b"echo app-$(id -un)\n")
                    read(b"app-bob")
                    w(b"exit\n")
                else:
                    read(b"\x1b[")
                    w(b"iSBinteractive\x1b")
                    read(b"SBinteractive")
                    w(b":q!\r")
                done(p)
    if k in (21, 22):
        duration = str(60 + k + int(bridge) * 10)
        with pipes("echo $$; exec sleep " + duration) as p:
            require(select.select([p.stdout], [], [], 4)[0], "remote pid")
            inner = int(p.stdout.readline())

            def locate():
                for f in Path("/proc").glob("[0-9]*/comm"):
                    try:
                        if (
                            f.read_text().strip() == "sleep"
                            and f.stat().st_uid == pwd.getpwnam("bob").pw_uid
                            and (f.parent / "cmdline").read_bytes()
                            == b"sleep\0" + duration.encode() + b"\0"
                        ):
                            return f.parent
                    except FileNotFoundError:
                        continue

            require(waitfor(locate), "fixture bob sleep process")
            proc = locate()
            pid = int(proc.name)
            log("namespace pid", inner, "lab pid", pid)
            start = now()
            if k == 21:
                p.kill()
                p.wait()
                gone = waitfor(lambda: not proc.exists(), 6)
                log(
                    "remote pid",
                    pid,
                    "gone",
                    gone,
                    "elapsed",
                    round(now() - start, 3),
                    "state",
                    None if gone else (proc / "stat").read_text().split()[2],
                )
                require(gone, "remote sleep reaped within 6s after client SIGKILL")
            else:
                os.kill(pid, signal.SIGTERM)
                rc = p.wait(3)
                log("remote SIGTERM to client exit seconds", round(now() - start, 3))
                require(
                    rc == (255 if bridge else 143),
                    "prompt signal status " + str(255 if bridge else 143),
                )
    if k == 23:
        marker = Path("/home/bob/bg" + tier)
        args = ssh("sleep 1; echo bob >" + str(marker), "-f")
        fd = sp.DEVNULL
        p = popen(args, stdin=fd, stdout=fd, stderr=fd)
        codes.append(p.wait(4))
        early = not marker.exists()
        ok = waitfor(marker.exists) and marker.read_text() == "bob\n"
        log(args[1:], "rc", p.returncode, "early exit", early, "completed later", ok)
        require(
            not p.returncode and early and ok,
            "successful detach before remote completion",
        )
    if k == 24:
        check("true", out=b"")
        check('printf "\\000abc"', out=b"\0abc")


lab = Lab().start()
run(["touch", "empty"], check=True)
try:
    for k in range(1, 25):
        case = f"S{k:02d}"
        for bridge in (False, True):
            tier = "bridge" if bridge else "native"
            notes = []
            codes = []
            if k == 23 and not bridge:
                continue  # -f is bridge-only.
            try:
                exercise(k)
                status = "PASS"
                if k == 9:
                    notes = [f"{len(codes)} exact stdout/stderr and exit codes {codes}"]
            except Exception as e:
                traceback.print_exc()
                log(type(e).__name__, str(e), "exit", codes)
                status = "BLOCKED" if isinstance(e, FileNotFoundError) else "FAIL"
            print(
                "RESULT",
                json.dumps(
                    dict(
                        id=case, status=status, evidence=tier + ": " + "; ".join(notes)
                    )
                ),
            )
finally:
    lab.close()
