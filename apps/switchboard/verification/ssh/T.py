import hashlib, json, os, re, select, shlex, shutil, signal, socket, subprocess as sp, sys, time, traceback
from pathlib import Path
from lab import Lab, SCP, SFTP, SSH, popen, run

A = Path("/home/alice")
B = Path("/home/bob")
lab = Lab().start()
for user in ("alice", "bob"):
    run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", "Tkey"], user, check=True)
run(["sh", "-ec", "cat >Tauth"], "bob", (A / "Tkey.pub").read_bytes(), check=True)
run(
    ["sh", "-ec", "cat >Thosts"],
    data=b"[127.0.0.1]:2222 " + (B / "Tkey.pub").read_bytes(),
    check=True,
)
run(
    ["sh", "-ec", "cat >Tconfig"],
    data=b"""Host stock
 HostName 127.0.0.1
 Port 2222
 User bob
 BatchMode yes
 StrictHostKeyChecking yes
 UserKnownHostsFile /home/alice/Thosts
 IdentityFile /home/alice/Tkey
""",
    check=True,
)
run(
    ["sh", "-ec", "cat >Talt; chmod 700 Talt"],
    data=b"""#!/bin/sh
echo alt >> /home/alice/Tused
exec /usr/bin/ssh "$@"
""",
    check=True,
)
run(
    ["sh", "-ec", "cat >Tserver"],
    "bob",
    b"""Port 2222
ListenAddress 127.0.0.1
HostKey /home/bob/Tkey
AuthorizedKeysFile /home/bob/Tauth
PidFile /home/bob/Tpid
PasswordAuthentication no
KbdInteractiveAuthentication no
AllowUsers bob
Subsystem sftp internal-sftp
""",
    check=True,
)
server = popen(
    ["/usr/sbin/sshd", "-D", "-e", "-f", "/home/bob/Tserver"], "bob", stderr=sp.PIPE
)
for i in range(50):
    try:
        socket.create_connection(("127.0.0.1", 2222), 0.2).close()
        break
    except OSError:
        time.sleep(0.02)
else:
    raise Exception(server.stderr.readline())
stock = ["-F", "/home/alice/Tconfig"]


def owned(p, u):
    shutil.chown(p, u, u)


def mk(p, u):
    p.mkdir(exist_ok=True)
    owned(p, u)


block = bytes(range(256)) * 4096


def file(p, n, u):
    with p.open("wb") as f:
        for _ in range(n // len(block)):
            f.write(block)
        f.write(memoryview(block)[: n % len(block)])
    owned(p, u)
    p.chmod(0o640)
    os.utime(p, (1680000123, 1680000123))


def digest(p):
    with p.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def manifest(p):
    return {
        str(c.relative_to(p)): digest(c) if c.is_file() else "dir"
        for c in [p, *sorted(p.rglob("*"))]
    }


def verify(*paths):
    tables = [manifest(p) for p in paths]
    print(tag, "sha256", *[str(p) for p in paths], tables)
    assert all(t == tables[0] for t in tables)


def show(cmd, data, rc, out, err):
    diagnostic = (out + err).decode(errors="replace")[:600].strip()
    print(tag, shlex.join(cmd), "stdin", repr(data), "rc", rc, repr(diagnostic))
    exits.append(rc)
    return rc, diagnostic


def execute(cmd, data=b"", ok=True):
    r = run(cmd, data=data, timeout=35)
    v = show(cmd, data, r.returncode, r.stdout, r.stderr)
    if ok:
        assert v[0] == 0, v
    return v


def spec(
    tool,
    x,
    y,
    down=False,
    ref=False,
    alt=False,
    preserve=False,
    recursive=False,
    legacy=False,
    slow=False,
):
    host = "stock" if ref or alt else "laptop"
    args = ["/usr/bin/" + Path(tool).name if ref else tool]
    if alt:
        args += ["-S", str(A / "Talt")]
    if host == "stock":
        args += stock
    if slow:
        args += ["-l", "2048"]
    if tool == SCP:
        if preserve:
            args += ["-p"]
        if legacy:
            args += ["-O"]
        if recursive:
            args += ["-r"]
        return args + (
            [host + ":" + str(x), str(y)] if down else [str(x), host + ":" + str(y)]
        ), b""
    return args + ["-b", "-", host], (
        ("get" if down else "put")
        + (" -p" if preserve else "")
        + (" -R" if recursive else "")
        + f' "{x}" "{y}"\n'
    ).encode()


def trip(tool, n=1025, name="data", **kw):
    loc = A / (tag + Path(tool).name + str(n))
    rem = B / loc.name
    for p, u in ((loc, "alice"), (rem, "bob"), (loc / "out", "alice")):
        mk(p, u)
    src = loc / name
    dst = rem / name
    ret = loc / "out" / name
    if kw.get("recursive"):
        mk(src, "alice")
        mk(src / "nested", "alice")
        mk(src / "empty", "alice")
        if tag == "T06":
            file(src / "nested" / "leaf", 3000, "alice")
            file(src / "root", 1, "alice")
    else:
        file(src, n, "alice")
    if tag == "T10":
        for p, u in ((dst, "bob"), (ret, "alice")):
            file(p, n + 7, u)
    cmds = [spec(tool, src, dst, **kw), spec(tool, dst, ret, True, **kw)]
    if tag == "T19":
        (A / "Tused").unlink(missing_ok=True)
    for cmd in cmds:
        execute(*cmd)
    verify(src, dst, ret)
    if tag == "T19":
        assert (A / "Tused").read_text().splitlines() == ["alt", "alt"]
    if tag == "T09":
        stats = [
            (oct(p.stat().st_mode & 0o777), p.stat().st_mtime_ns)
            for p in [src, dst, ret]
        ]
        print(tag, stats)
        assert len(set(stats)) == 1


def errors(tool, down):
    observations = []
    for ref in (True, False):
        src = (B if down else A) / (tag + "src")
        target = (A if down else B) / (tag + "out")
        if tag == "T12":
            target = Path("/tmp/Tlocked") / target.name
            target.parent.mkdir(exist_ok=True, mode=0o555)
        if tag == "T13":
            target = Path("/tiny") / target.name
            assert 0 < shutil.disk_usage("/tiny").total <= 262144
        if tag != "T11":
            file(src, 1048576, "bob" if down else "alice")
        if target.exists():
            target.unlink()
        rc, msg = execute(*spec(tool, src, target, down, ref), ok=False)
        size = target.stat().st_size if target.exists() else None
        print(tag, "partial", size, digest(target) if target.exists() else None)
        if tag == "T13":
            print(
                tag,
                "source",
                digest(src),
                "allocated bytes",
                target.stat().st_blocks * 512 if size is not None else None,
            )
        assert rc != 0 and (
            size is None or tag == "T13" and digest(target) != digest(src)
        )
        cause = {
            "T11": "no such file|not found",
            "T12": "permission denied",
            "T13": "failure|no space|write",
        }[tag]
        assert re.search(cause, msg, re.I), msg
        observations.append((rc, size, digest(target) if size is not None else None))
        if target.exists():
            target.unlink()
    assert observations[0] == observations[1], observations


def interrupt(tool, down):
    codes = []
    sizes = []
    src = (B if down else A) / (tag + "full")
    dst = (A if down else B) / (tag + "part")
    file(src, 2097152, "bob" if down else "alice")
    for ref in (True, False):
        dst.unlink(missing_ok=True)
        cmd, data = spec(tool, src, dst, down, ref, slow=True)
        p = popen(
            cmd, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE, start_new_session=True
        )
        p.stdin.write(data)
        p.stdin.close()
        p.stdin = None
        end = time.monotonic() + 10
        while (
            p.poll() is None
            and time.monotonic() < end
            and (not dst.exists() or dst.stat().st_size < 32768)
        ):
            time.sleep(0.01)
        if (
            p.poll() is not None
            or not dst.exists()
            or not 0 < dst.stat().st_size < src.stat().st_size
        ):
            if p.poll() is None:
                p.terminate()
            out, err = p.communicate(timeout=5)
            show(cmd, data, p.returncode, out, err)
            raise AssertionError("not started")
        print(
            tag,
            "SIGINT client" if tag == "T23" else "SIGINT process group",
            "after",
            dst.stat().st_size,
        )
        if tag == "T23":
            p.send_signal(signal.SIGINT)
        else:
            os.killpg(p.pid, signal.SIGINT)
        try:
            out, err = p.communicate(timeout=8)
        except sp.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.wait()
            raise
        rc, _ = show(cmd, data, p.returncode, out, err)
        size = dst.stat().st_size
        print(tag, size, digest(src), digest(dst))
        assert 0 < size < src.stat().st_size
        with src.open("rb") as full, dst.open("rb") as partial:
            for chunk in iter(lambda: partial.read(65536), b""):
                assert chunk == full.read(len(chunk)), (
                    "partial destination differs from source prefix"
                )
        sizes.append(size)
        codes.append(rc)
    direction = "download" if down else "upload"
    difference = " (different from stock)" if codes[0] != codes[1] else ""
    observations.append(
        f"{Path(tool).name} {direction} stock/shim exit {codes}, exact prefix bytes {sizes}{difference}"
    )


def sftpops():
    src = A / tag
    dst = B / (tag + "dest")
    ret = A / (tag + "out")
    file(src, 131073, "alice")
    if tag == "T16":
        execute(
            [SFTP, "-b", "-", "laptop"],
            f"put {src} {dst}\nget {dst} {ret}\nbye\n".encode(),
        )
        verify(src, dst, ret)
    else:
        file(dst, 10241, "bob")
        file(ret, 1003, "alice")
        batch = [SFTP, "-b", "-", "laptop"]
        rc, msg = execute(
            batch,
            f"mkdir Tfolder\nreput {src} {dst}\nrename {dst} Tfolder/moved\nls -l Tfolder\nreget Tfolder/moved {ret}\n".encode(),
        )
        assert re.search(r"131073.*moved", msg)
        verify(src, B / "Tfolder/moved", ret)
        execute(batch, b"rm Tfolder/moved\nrmdir Tfolder\n")
        assert not (B / "Tfolder").exists() and not dst.exists()


def overlap(interactive):
    if interactive:
        session = popen(
            [SSH, "-A", "-tt", "laptop"],
            stdin=sp.PIPE,
            stdout=sp.PIPE,
            stderr=sp.STDOUT,
        )

        def prompt(n):
            session.stdin.write(f"printf 'LIVE%d\\\\n' {n}\n".encode())
            session.stdin.flush()
            output = b""
            end = time.monotonic() + 18
            while (
                time.monotonic() < end
                and select.select(
                    [session.stdout], [], [], max(0, end - time.monotonic())
                )[0]
            ):
                chunk = os.read(session.stdout.fileno(), 4096)
                if not chunk:
                    break
                output += chunk
                if f"LIVE{n}".encode() in output:
                    break
            print(tag, "ssh -A -tt laptop", output[:300])
            assert f"LIVE{n}".encode() in output

        prompt(1)
    items = []
    for tool in (SCP, SFTP):
        src = A / (tag + Path(tool).name)
        dst = B / src.name
        ret = A / (src.name + "back")
        file(src, 2097152 if tool == SCP else 2097153, "alice")
        cmd, data = spec(tool, src, dst, slow=True)
        p = popen(cmd, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE)
        p.stdin.write(data)
        p.stdin.close()
        p.stdin = None
        items.append((tool, p, src, dst, ret, cmd, data))
    end = time.monotonic() + 35
    while time.monotonic() < end and not all(
        dst.exists() and dst.stat().st_size for _, _, _, dst, *_ in items
    ):
        time.sleep(0.02)
    for _, p, _, dst, _, cmd, data in items:
        if not dst.exists():
            if p.poll() is None:
                p.terminate()
            out, err = p.communicate(timeout=5)
            show(cmd, data, p.returncode, out, err)
    before = [dst.stat().st_size for _, _, _, dst, *_ in items]
    if interactive:
        prompt(2)
    after = [dst.stat().st_size for _, _, _, dst, *_ in items]
    print(tag, "simultaneous partial", before, after)
    observations.append(f"concurrent bytes {before} -> {after}")
    timely = all(
        0 < x <= y < item[2].stat().st_size for x, y, item in zip(before, after, items)
    )
    for tool, p, src, dst, ret, cmd, data in items:
        out, err = p.communicate(timeout=20)
        show(cmd, data, p.returncode, out, err)
        assert p.returncode == 0
        execute(*spec(tool, dst, ret, True))
        verify(src, dst, ret)
    if interactive:
        prompt(3)
        session.stdin.write(b"exit 0\n")
        session.stdin.flush()
        assert session.wait(10) == 0
    assert timely, "response outside transfer window"


def test(i):
    if i in (16, 17):
        return sftpops()
    if i in (21, 22):
        return overlap(i == 22)
    for tool in [SCP] if i in (18, 20) else [SCP, SFTP]:
        if i <= 5:
            for n in {
                1: [1025],
                2: [0],
                3: [1],
                4: [v + d for v in (4096, 32768, 65536, 131072) for d in (-1, 0, 1)],
                5: [16777217],
            }[i]:
                trip(tool, n)
        elif i in (6, 7):
            trip(tool, recursive=True)
        elif i == 8:
            trip(tool, name="odd !#% & café 雪.txt")
        elif i in (9, 10):
            trip(tool, preserve=i == 9)
        elif i <= 13:
            for down in (False, True):
                errors(tool, down)
        elif i in (14, 15):
            interrupt(tool, i == 15)
        elif i == 18:
            trip(tool, legacy=True)
        elif i == 19:
            trip(tool, alt=True)
        elif i == 20:
            src = A / tag
            file(src, 301, "alice")
            for app in ("/usr/bin/scp", tool):
                execute(
                    [
                        app,
                        str(src),
                        str(src)
                        + Path(app).parent.name
                        + ("ref" if app.startswith("/usr") else "shim"),
                    ]
                )
            verify(src, A / "T20binref", A / "T20binshim")
        elif i == 23:
            for down in (False, True):
                interrupt(tool, down)
    if i in (14, 15, 23):
        # Stock SFTP may return zero for a partial upload. Never accept that
        # status from Switchboard, including SIGINT sent to the client alone.
        assert all(rc != 0 for rc in exits[1::2]), exits
        if i == 15:
            assert exits[::2] == exits[1::2], exits


descs = [
    "1025 bytes",
    "empty file",
    "one byte",
    "4096, 32768, 65536, 131072 ±1 and exact",
    "16 MiB + 1",
    "nested tree with files and empty dir",
    "empty nested directories",
    "odd !#% & café 雪.txt",
    "0640 and mtime 1680000123",
    "truncated longer existing destinations",
    "missing source",
    "root-owned nonwritable destination",
    "256 KiB dedicated tmpfs exhausted by 1 MiB file",
    "SIGINT during upload",
    "SIGINT during download",
    "batch put/get",
    "mkdir, reput, rename, listing, reget, rm and rmdir",
    "legacy -O",
    "explicit -S wrapper recorded upload and download on isolated stock endpoint",
    "local copy vs /usr/bin/scp",
    "simultaneous partial uploads, both completed and downloaded",
    "interactive bridged PTY responses before/during/after simultaneous uploads",
    "SIGINT partial files in both directions, nonzero and exact source prefixes",
]
for i in map(int, sys.argv[1:]):
    tag = f"T{i:02}"
    exits = []
    observations = []
    tier = (
        "Bridged SCP + SFTP"
        if i not in (16, 17, 18, 19, 20)
        else {
            16: "Bridged SFTP",
            17: "Bridged SFTP",
            18: "Bridged SCP",
            19: "Delegated SCP + SFTP",
            20: "Local SCP",
        }[i]
    )
    detail = tier + ": " + descs[i - 1]
    try:
        test(i)
        if i in (11, 12, 13):
            observations.append("stock/shim status pairs " + str(exits))
        elif i not in (14, 15, 23):
            observations.append("SHA-256 matched, status 0")
        status = "PASS"
    except Exception as e:
        traceback.print_exc()
        observations.append(f"{e!r}; codes {exits}")
        status = "FAIL"
    print(
        "RESULT",
        json.dumps(
            dict(id=tag, status=status, evidence="; ".join([detail, *observations]))
        ),
    )
server.terminate()
server.wait(5)
lab.close()
