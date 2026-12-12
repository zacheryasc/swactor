from pathlib import Path
import socket
from lab import Lab, SSH, run, result
import re, shlex, hashlib, threading

lab = Lab().start()
base = Path("/home/alice/.ssh")
stock = "/usr/bin/ssh"


def put(name, s):
    run(["sh", "-ec", 'cat > "$1"', "-", str(base / name)], data=s.encode(), check=True)


extra = {"LC_CQUAL": "carried"}


def clean(s):
    return re.sub(
        r"[A-Za-z0-9+/=_-]{32,}", "[redacted]", s.decode(errors="replace")
    ).strip()


def snapshot():
    return {
        str(p.relative_to(base)): (
            p.stat().st_mode,
            p.stat().st_uid,
            p.stat().st_gid,
            p.stat().st_mtime_ns,
            p.stat().st_ctime_ns,
            hashlib.sha256(p.read_bytes()).digest() if p.is_file() else "",
        )
        for p in [base, *base.rglob("*")]
    }


cmd = "id -un"
normal = "Host laptop\n User bob\n"


def case(n, s=normal, args=("laptop",), command=cmd, forward=None):
    if s is not None:
        put("config", s)
    argv = [*args] + ([command] if command else [])
    before = snapshot()
    oracle = run([stock, "-G", *argv], extra=extra)
    dump = run([SSH, "-G", *argv], extra=extra)
    same = (oracle.returncode, oracle.stdout, oracle.stderr) == (
        dump.returncode,
        dump.stdout,
        dump.stderr,
    )
    plan = run([SSH, "--explain", *argv], extra=extra)
    actual = run([SSH, *argv], extra=extra, timeout=30)
    out = clean(actual.stdout)
    rc = actual.returncode
    expected = "bob"
    if n == 9:
        expected = (
            "laptop laptop 22 "
            + ("bob" if "User bob" in s else "alice")
            + " alice /home/alice %"
        )
    if n == 10:
        expected = "two words"
    if n == 13:
        expected = "C13-reply"
    if n == 14:
        expected = "tty"
    if n == 15:
        expected = "/" if "-vv" in args else "carried/configured"
    ok = same and before == snapshot()
    if n == 17 or (n == 6 and "Ccycle" in s):
        ok &= (
            rc == plan.returncode == oracle.returncode == 255
            and not out
            and bool(actual.stderr)
        )
    elif (n in (4, 18) and re.search(r"Port (2323|2222|23)\n", s)) or (
        n == 16 and "User bob" not in s and "IPQoS" not in s
    ):
        ok &= (
            oracle.returncode == 0
            and rc == plan.returncode == 255
            and not out
            and b"strict mode" in actual.stderr
        )
    else:
        ok &= rc == plan.returncode == oracle.returncode == 0 and out == expected
        if n == 16 and ("ForwardAgent" in s or "User bob" in s):
            ok &= b"tier: bridged" in plan.stdout
        if n == 15 and "-vv" in args:
            ok &= all(
                x in actual.stderr
                for x in [b'LC_CQUAL = "carried"', b'LC_CSECOND = "configured"']
            )
        if forward is not None:
            ok &= forward == [b"C13-data"]
    print(
        "args",
        shlex.join(argv),
        "config",
        repr(s),
        "plan",
        clean(plan.stdout + plan.stderr),
        "error",
        clean(actual.stderr)[-350:],
    )
    result(
        f"C{n:02}",
        ok,
        f"stock -G identical={same}, exit={rc}, stdout={out!r}, .ssh unchanged={before == snapshot()}",
    )


try:
    base.joinpath("config").rename("/home/alice/Cinitial")
    case(1, None, ["bob@laptop"])
    case(1, "", ["bob@laptop"])
    case(
        2,
        "Host lap*\n User bob\nHost laptop\n User alice\n Port 22\nHost *\n Port 2222\n",
    )
    case(
        3,
        "Host * !desk\n User alice\nHost de?k\n HostName laptop\n User bob\n",
        ["desk"],
    )
    case(4, "Host desk\n HostName laptop\n User bob\n Port 22\n", ["desk"])
    case(4, normal + " Port 2323\n")
    case(
        5,
        "Host desk\n HostName ignored\n User alice\n Port 2323\n",
        ["-o", "HostName=laptop", "-l", "bob", "-p", "22", "desk"],
    )
    put("C1.inc", "Include Cnested\n")
    put("C2.inc", "Host laptop\n User alice\n")
    put("Cnested", normal)
    case(6, "Include C*.inc\n")
    put("Ccycle", "Include Ccycle\n")
    case(6, "Include Ccycle\n" + normal)
    put("Calt", normal)
    case(7, "Host laptop\n User alice\n", ["-F", str(base / "Calt"), "laptop"])
    case(
        8,
        "CanonicalizeHostname yes\nCanonicalizeFallbackLocal yes\nHost desk\n HostName laptop\nMatch final host laptop\n User bob\n",
        ["desk"],
    )
    case(9, normal + " RemoteCommand echo %h %n %p %r %u %d %%\n", command=None)
    put("C spaced", normal)
    case(10, 'Include "C spaced"\n RemoteCommand echo "two words"\n', command=None)
    case(11)
    case(
        11,
        normal + " StrictHostKeyChecking yes\n UserKnownHostsFile ~/.ssh/known_hosts\n",
    )
    case(
        11,
        normal + " StrictHostKeyChecking yes\n UserKnownHostsFile ~/.ssh/known_hosts\n",
        ["-A", "laptop"],
    )
    for k in ["Ck1", "Ck2"]:
        run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(base / k)],
            check=True,
        )
    put("Ckh", "# extra\n")
    case(
        12,
        normal
        + " IdentityFile ~/.ssh/Ck1\n IdentityFile ~/.ssh/Ck2\n UserKnownHostsFile ~/.ssh/known_hosts ~/.ssh/Ckh\n",
    )
    with socket.socket() as srv:
        srv.bind(("127.0.0.1", 0))
        srv.listen()
        srv.settimeout(8)
        got = []

        def echo():
            try:
                c, _ = srv.accept()
                c.settimeout(4)
                with c:
                    got.append(c.recv(32))
                    c.sendall(b"C13-reply")
            except OSError as e:
                got.append(str(e))

        t = threading.Thread(target=echo, daemon=True)
        t.start()
        case(
            13,
            normal
            + f" LocalForward 127.0.0.1:43321 127.0.0.1:{srv.getsockname()[1]}\n",
            command='python3 -c \'import socket;s=socket.create_connection(("127.0.0.1",43321),3);s.sendall(b"C13-data");print(s.recv(32).decode())\'',
            forward=got,
        )
    case(
        14,
        normal + " RequestTTY force\n RemoteCommand test -t 0 && echo tty\n",
        command=None,
    )
    case(
        15,
        normal + " SendEnv LC_CQUAL\n SetEnv LC_CSECOND=configured\n",
        args=["-vv", "laptop"],
        command='echo "$LC_CQUAL/$LC_CSECOND"',
    )
    case(16, normal + " IPQoS lowdelay throughput\n")
    case(16, normal + " ForwardAgent yes\n")
    case(17, normal + " Port invalid\n")
    case(17, normal + " UnknownCOption yes\n")
    for port in [22, 2222, 22, 23, 22]:
        case(18, normal + f" Port {port}\n")
    case(19)
    case(19, args=["-A", "laptop"])
    case(1, "")
    case(19, "")
    case(9, "Host laptop\n RemoteCommand echo %h %n %p %r %u %d %%\n", command=None)
    case(
        14,
        "Host laptop\n RequestTTY force\n RemoteCommand test -t 0 && echo tty\n",
        command=None,
    )
    case(
        15,
        "Host laptop\n SendEnv LC_CQUAL\n SetEnv LC_CSECOND=configured\n",
        command='echo "$LC_CQUAL/$LC_CSECOND"',
    )
    case(16, "Host laptop\n IPQoS lowdelay throughput\n")
    case(16, "Host laptop\n ForwardAgent yes\n")
    case(16, "Host laptop\n MACs hmac-sha2-256\n")
    case(16, "Host laptop\n", ["-m", "hmac-sha2-256", "laptop"])
    case(16, "Host laptop\n EscapeChar ^Z\n")
    case(
        16,
        "Host laptop\n SetEnv C_OUTSIDE_ALLOWLIST=check\n",
        command='echo "${C_OUTSIDE_ALLOWLIST-unset}"',
    )
finally:
    lab.close()
