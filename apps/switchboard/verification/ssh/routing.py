import json
import os
from pathlib import Path
import socket
import subprocess as sp
import time
from lab import Lab, SSH, SCP, SFTP, run, result
import re, threading, shlex

os.sched_setaffinity(0, sorted(os.sched_getaffinity(0))[:2])
lab = Lab()
lab.startrelay()
with open("/etc/hosts", "a") as f:
    f.write("127.0.0.1 laptop tablet\n")
lab.register(("alice", "bob", "carol"))
for u in lab.ids:
    lab.startnode(u)
for u, t in [("alice", "bob"), ("bob", "alice"), ("alice", "carol")]:
    for i in range(120):
        g = lab.grant(u, t)
        if not g.returncode:
            break
        if lab.procs[u].poll() != None or i == 119:
            print(
                lab.procs[u].poll(),
                g.stderr,
                Path("/tmp/" + u + ".log").read_text()[-600:],
            )
            raise RuntimeError(u)
        time.sleep(0.2)
    else:
        raise RuntimeError(u)
run(
    [
        "sh",
        "-ec",
        "printf 'Host laptop tablet\\n BatchMode yes\\n' > .ssh/config; printf 'P08-test\\n' >sample",
    ],
    check=True,
)
Path("/opt/sb/probe").mkdir()
for role in ["ssh", "scp", "sftp"]:
    p = Path("/opt/sb/probe/" + role)
    p.write_text("""#!/bin/sh
case " $* " in
 *' -G '*|*' -V '*|*' -Q '*) kind=local;;
 *ProxyCommand=*proxy*--target*) kind=bridge;;
 *) kind=other;;
esac
echo "${0##*/}:$kind" >> /home/alice/trace
exec /usr/bin/${0##*/} "$@"
""")
    p.chmod(0o755)
trace = Path("/home/alice/trace")
run(["touch", "trace"], check=True)
oracle = []
res = {}


def safe(s):
    if isinstance(s, bytes):
        s = s.decode(errors="replace")
    return re.sub(r"[0-9a-fA-F]{40,}|SHA256:\S+", "<fixture>", s).strip()[:460]


def case(n, a, data=b"", exe=SSH, strict=True):
    e = {
        "SWITCHBOARD_SSH_OPENSSH": "/opt/sb/probe",
        "SWITCHBOARD_SSH_NO_DIRECT": "1" if strict else None,
    }
    x = run([exe, "--explain", *a], extra=e) if n != 20 else None
    trace.write_text("")
    cmd = [exe, *a]
    try:
        r = run(cmd, data=data, extra=e, timeout=14)
    except sp.TimeoutExpired as err:
        r = sp.CompletedProcess(cmd, 124, err.stdout or b"", err.stderr or b"")
    d = dict(
        cmd=safe(shlex.join(cmd)),
        strict=strict,
        plan=safe(x.stdout + x.stderr) if x else "-",
        exit=r.returncode,
        out=safe(r.stdout),
        err=safe(r.stderr),
        exec=trace.read_text().splitlines(),
    )
    print(n, json.dumps(d))
    res.setdefault(n, []).append(d)
    return r


try:
    case(1, ["laptop"], b"id -un\nexit\n")
    case(2, ["laptop", "id -un"])
    case(3, ["-i", "/home/alice/nonexistent", "laptop", "id -un"])
    for flag, spec in [
        ("-L", "127.0.0.1:41561:localhost:9"),
        ("-R", "127.0.0.1:41562:localhost:9"),
        ("-D", "127.0.0.1:41563"),
    ]:
        case(4, [flag, spec, "laptop", "id -un"])
    with socket.create_server(("127.0.0.1", 41564)) as sock:

        def greet():
            c, _ = sock.accept()
            c.sendall(b"P04-greeting\n")
            c.close()

        threading.Thread(target=greet, daemon=True).start()
        case(4, ["-W", "127.0.0.1:41564", "laptop"], b"hello")
    for n, flags in [
        (5, ["-A"]),
        (6, ["-X"]),
        (7, ["-M", "-S", "/home/alice/control"]),
        (21, ["-A", "-L", "127.0.0.1:41565:localhost:9"]),
    ]:
        case(n, [*flags, "bob@laptop", "id -un"])
    case(7, ["-S", "/home/alice/control", "-O", "check", "bob@laptop"])
    case(8, ["sample", "bob@laptop:received"], exe=SCP)
    case(8, ["-b", "-", "bob@laptop"], b"get received returned\n", SFTP)
    roundtrip = (
        Path("/home/alice/returned").is_file()
        and Path("/home/alice/returned").read_bytes() == b"P08-test\n"
    )
    case(9, ["-p", "41819", "127.0.0.1", "true"], strict=False)
    case(10, ["-o", "ProxyCommand=/usr/bin/false", "laptop", "true"], strict=False)
    case(11, ["-p", "41819", "laptop", "true"], strict=False)
    case(14, ["-p", "41819", "laptop", "true"])
    case(15, ["-p", "41819", lab.ids["bob"], "true"], strict=False)
    case(16, ["-A", "carol@laptop", "id -un"], strict=False)
    case(17, ["tablet", "id -un"], strict=False)
    case(17, ["-A", "carol@tablet", "id -un"], strict=False)
    for dest in ["laptop", "bob@laptop"]:
        case(18, [dest, "echo once; exit 42"], strict=False)
    lab.stopnode("bob")
    lab.startnode("bob", False)
    for i in range(80):
        if not lab.grant("bob", "alice").returncode:
            break
        time.sleep(0.05)
    case(12, ["-A", "bob@laptop", "true"], strict=False)
    case(15, ["-A", lab.ids["bob"], "true"], strict=False)
    lab.stopnode("alice")
    case(13, ["laptop", "true"], strict=False)
    case(14, ["laptop", "true"])
    case(15, [lab.ids["bob"], "true"], strict=False)
    for args in [["-V"], ["-G", "laptop"], ["-Q", "cipher"]]:
        s = case(20, args)
        o = run(["/usr/bin/ssh", *args])
        oracle.append(
            (s.returncode, s.stdout, s.stderr) == (o.returncode, o.stdout, o.stderr)
        )
finally:
    lab.close()


# Local version/config probes aren't transport invocations. Compare the plan
# against the actual delegated process, including refusals with fallback enabled.
def matches(d):
    transport = [s.split(":")[1] for s in d["exec"] if not s.endswith(":local")]
    if d["exit"] == 124:
        return False
    if "tier: native" in d["plan"]:
        return not transport
    if "tier: bridged" in d["plan"]:
        return transport == ["bridge"]
    if "tier: direct" in d["plan"]:
        return transport == ["other"]
    return d["exit"] == 255 and not transport


for n, rows in res.items():
    ok = all(map(matches, rows)) if n != 20 else all(oracle) and len(oracle) == 3
    if n in (1, 2, 3, 4, 5, 6, 7, 8, 21):
        tier = "native" if n <= 4 else "bridged"
        ok &= all("tier: " + tier in d["plan"] for d in rows)
        if n == 8:
            ok &= roundtrip and all(d["exit"] == 0 for d in rows)
        elif n == 7:
            ok &= (
                rows[0]["out"] == "bob"
                and rows[0]["exit"] == 0
                and rows[1]["exit"] == 255
            )
        else:
            ok &= all(
                d["exit"] == 0
                and d["out"] == ("P04-greeting" if "-W " in d["cmd"] else "bob")
                for d in rows
            )
    elif n in (9, 10, 11, 12, 13, 16):
        ok &= all(
            "tier: direct" in d["plan"]
            and ("warning:" in d["err"]) == (n not in (9, 10))
            for d in rows
        )
    elif n in (14, 15, 17):
        ok &= all(
            d["exit"] == 255
            and not d["out"]
            and all(s.endswith(":local") for s in d["exec"])
            for d in rows
        )
        if n == 17:
            ok &= all(
                re.search("denied|unauthorized", d["err"]) is not None for d in rows
            )
    elif n == 18:
        ok &= all(
            d["exit"] == 42 and d["out"] == "once" and "tier: direct" not in d["plan"]
            for d in rows
        )
    result(f"P{n:02}", ok, str([(d["cmd"], d["exit"], d["exec"]) for d in rows]))
plans = [d for n, rows in res.items() if n != 20 for d in rows]
result(
    "P19",
    all(map(matches, plans)),
    f"{sum(map(matches, plans))}/{len(plans)} planned executors matched",
)
