import hashlib, json, re, select, shlex, subprocess as sp, sys, time, traceback
from pathlib import Path
from lab import Lab, SSH, env, popen, run


def clean(b):
    if len(b) > 800:
        return f"{len(b)} bytes sha256={hashlib.sha256(b).hexdigest()}"
    return re.sub("[a-f0-9]{48,}", "[redacted]", b.decode(errors="replace"))


def cmd(args, user="alice", data=b"", extra=None, rc=0):
    global last
    print(case, user, shlex.join(args), extra or {}, flush=True)
    last = run(args, user, data, timeout=35, extra=extra)
    print(
        "exit",
        last.returncode,
        "out",
        repr(clean(last.stdout)),
        "err",
        repr(clean(last.stderr)),
    )
    assert last.returncode == rc, clean(last.stderr)
    return last.stdout


mode = sys.argv[1]
native = [SSH, "-F", "/home/alice/empty"]
bridge = [SSH, "-A"]
route = bridge if mode == "bridged" else native


def ssh(s, data=b""):
    return cmd(route + ["laptop", s], data=data)


def git(*args):
    return cmd(
        ["git", *args],
        extra={"GIT_SSH_COMMAND": shlex.join(route), "GIT_SSH_VARIANT": "ssh"},
    )


def bob(s):
    return cmd(["sh", "-ec", s], "bob")


ident = "git -c user.name=Lab -c user.email=lab@example.invalid commit -qm seed"


def clone():
    bob(
        'git init -q -b main seed; cd seed; printf "seed\\n" > item; git add item; '
        + ident
        + "; git clone --bare -q . ../repo.git"
    )
    git("clone", "laptop:/home/bob/repo.git", "copy")
    assert git("-C", "copy", "show", "HEAD:item") == b"seed\n"
    return "git clone from bob bare repo; HEAD:item exactly seed LF."


def git_protocol():
    expected = bob("git --git-dir=repo.git rev-parse HEAD").strip() + b"\tHEAD\n"
    for version in (2, 0):
        options = ["-o", "SendEnv=GIT_PROTOCOL"] if version == 2 else []
        plan = cmd(
            native
            + ["--explain", *options, "laptop", "git-upload-pack '/home/bob/repo.git'"]
        )
        assert b"tier: native" in plan.splitlines()
        output = cmd(
            [
                "git",
                "-c",
                f"protocol.version={version}",
                "ls-remote",
                "laptop:/home/bob/repo.git",
                "HEAD",
            ],
            extra={
                "GIT_SSH_COMMAND": shlex.join(native),
                "GIT_SSH_VARIANT": "ssh",
                "GIT_TRACE": "1",
            },
        )
        assert output == expected and (b"SendEnv=GIT_PROTOCOL" in last.stderr) == (
            version == 2
        )
    return "git ls-remote HEAD matched the bare repo with protocol.version=2 (SendEnv=GIT_PROTOCOL) and 0."


def sync():
    bob(
        "cd seed; printf update >item; git add item; "
        + ident
        + "; git push ../repo.git main"
    )
    git("-C", "copy", "fetch", "origin")
    assert git("-C", "copy", "show", "origin/main:item") == b"update"
    git("-C", "copy", "push", "origin", "HEAD:refs/heads/from-alice")
    assert bob("git --git-dir=repo.git show from-alice:item") == b"seed\n"
    return "fetched new origin/main blob update and pushed HEAD to from-alice; independent bob read seed LF."


payload = bytes(range(256)) * 1024 + b"\0end"


def rsync():
    cmd(
        ["sh", "-ec", 'mkdir src; cat >"src/a file"; ln -s "a file" src/link'],
        data=payload,
    )
    for a, b in [("src/", "laptop:received/"), ("laptop:received/", "back/")]:
        cmd(["rsync", "-ai", "-e", shlex.join(route), a, b])
    assert (
        cmd(["cat", "back/a file"]) == payload
        and cmd(["readlink", "back/link"]) == b"a file\n"
    )
    return "rsync -ai upload/download 262148 bytes exact, spaced filename and symlink target preserved."


def nested():
    inner = bridge if mode != "native" else [SSH, "-F", "/home/bob/empty"]
    prefix = shlex.join(
        ["env", "-i", *(f"{k}={v}" for k, v in env("bob").items()), *inner]
    )
    cmd(inner + ["--explain", "origin", "id -un"], "bob")
    cmd(
        ["sh", "-ec", "cat >nested.sh"],
        "bob",
        ("id -un; " + prefix + " origin id -un\n").encode(),
    )
    assert ssh("sh /home/bob/nested.sh") == b"bob\nalice\n"
    return "alice -> laptop -> origin printed bob then alice exactly."


def tmux():
    ssh('tmux -L w new-session -d -s demo "printf tmux-marker; exec sh"')
    assert b"tmux-marker" in ssh(
        'tmux -L w capture-pane -pt demo; tmux -L w send-keys -t demo "echo second-marker" Enter'
    )
    assert b"\nsecond-marker\n" in ssh(
        "tmux -L w capture-pane -pt demo; tmux -L w kill-session -t demo"
    )
    return "detached tmux survived disconnect, pane marker read and new command sent, result retrieved in third login."


def exact():
    assert (
        cmd(
            route
            + ["laptop", r"printf 'first\000last\n'; printf 'failure\n' >&2; exit 37"],
            rc=37,
        )
        == b"first\0last\n"
        and last.stderr == b"failure\n"
    )
    return "exact stdout first NUL last LF, stderr failure LF, status 37."


def backup():
    cmd(["sh", "-ec", "mkdir snapshot; cat >snapshot/file"], data=payload)
    blob = cmd(["tar", "czf", "-", "snapshot"])
    ssh("mkdir restore && tar xzf - -C restore", blob)
    back = ssh("tar czf - -C restore snapshot")
    assert cmd(["tar", "xOzf", "-", "snapshot/file"], data=back) == payload
    return "gzip tar streamed into remote restore, remote rearchive on stdout, local extracted 262148 bytes exact."


server = r"""
import socket,sqlite3,base64,hashlib,json
from http.server import BaseHTTPRequestHandler,HTTPServer
class App(BaseHTTPRequestHandler):
 def do_GET(self):
  self.protocol_version='HTTP/1.1'
  if self.path=='/web':
   self.send_response(200);self.send_header('Content-Length','10');self.end_headers();self.wfile.write(b'forward-ok');return
  if self.path=='/socket':
   key=self.headers['Sec-WebSocket-Key']+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
   self.send_response(101);self.send_header('Upgrade','websocket');self.send_header('Connection','Upgrade');self.send_header('Sec-WebSocket-Accept',base64.b64encode(hashlib.sha1(key.encode()).digest()).decode());self.end_headers()
   assert self.rfile.read(2)==b'\x81\x85';mask=self.rfile.read(4);data=self.rfile.read(5)
   msg=bytes(b^mask[i%4] for i,b in enumerate(data))
   self.wfile.write(b'\x81\x05'+msg.upper()+b'\x88\x02\x03\xe8');self.close_connection=True
 def do_POST(self):
  with sqlite3.connect('records.db') as db:
   db.execute('CREATE TABLE IF NOT EXISTS sales(amount INTEGER)')
   statements=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
   for sql,args in statements:
    assert sql in ('INSERT INTO sales VALUES (?)','SELECT count(*),sum(amount) FROM sales')
    row=db.execute(sql,args).fetchone()
  self.send_response(200);self.end_headers();self.wfile.write(str(row).encode())
http=HTTPServer(('127.0.0.1',18282),App);print('ready',flush=True);http.serve_forever()
"""
webclient = r"""
import socket,base64,os,hashlib
s=socket.create_connection(('127.0.0.1',18181),8);f=s.makefile('rb')
key=base64.b64encode(os.urandom(16))
s.sendall(b'GET /socket HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: '+key+b'\r\n\r\n')
assert f.readline().startswith(b'HTTP/1.1 101 ')
h=dict(x.strip().lower().split(b': ',1) if not x.startswith(b'Sec-WebSocket-Accept:') else (b'accept',x.strip().split(b': ')[1]) for x in iter(f.readline,b'\r\n'))
assert h[b'upgrade']==b'websocket' and h[b'accept']==base64.b64encode(hashlib.sha1(key+b'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest())
mask=os.urandom(4);s.sendall(b'\x81\x85'+mask+bytes(c^mask[i%4] for i,c in enumerate(b'hello')))
assert f.read(11)==b'\x81\x05HELLO\x88\x02\x03\xe8';mask=os.urandom(4);s.sendall(b'\x88\x82'+mask+bytes([3^mask[0],232^mask[1]]));print('HELLO')
"""


def forward(db):
    app = popen(["python3", "-c", server], "bob", stdout=sp.PIPE)
    try:
        assert app.stdout.readline() == b"ready\n"
        args = native + ["-N", "-L", "127.0.0.1:18181:127.0.0.1:18282", "laptop"]
        print(case, shlex.join(args))
        p = popen(args, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE)
        try:
            deadline = time.monotonic() + 30
            while p.poll() is None and time.monotonic() < deadline:
                if any(
                    line.split()[1] == "0100007F:4705" and line.split()[3] == "0A"
                    for line in Path("/proc/net/tcp").read_text().splitlines()[1:]
                ):
                    break
                time.sleep(0.05)
            curl = ["curl", "--max-time", "10", "-fsS", "http://127.0.0.1:18181/web"]
            if db:
                for x, expected in [(19, b"(1, 19)"), (23, b"(2, 42)")]:
                    query = json.dumps(
                        [
                            ["INSERT INTO sales VALUES (?)", [x]],
                            ["SELECT count(*),sum(amount) FROM sales", []],
                        ]
                    )
                    assert cmd(curl + ["-d", query]) == expected
                assert (
                    cmd(
                        [
                            "python3",
                            "-c",
                            "import sqlite3;print(sqlite3.connect('records.db').execute('select * from sales').fetchall())",
                        ],
                        "bob",
                    )
                    == b"[(19,), (23,)]\n"
                )
                return "Native -L: SQLite via fixture HTTP DB endpoint, inserts 19 and 23, aggregate (2,42); bob independently read both committed rows. No vendor wire driver."
            assert (
                cmd(curl) == b"forward-ok"
                and cmd(["python3", "-c", webclient]) == b"HELLO\n"
            )
            return "Native -L: curl HTTP response forward-ok, RFC6455 handshake accept verified, masked hello -> HELLO, close 1000."
        finally:
            if p.poll() is None:
                p.terminate()
            print("forward exit", p.communicate(timeout=6), p.returncode)
    finally:
        app.terminate()
        app.wait(5)


def controls():
    strict = [SSH, "-S", "/home/alice/mux", "-O", "check", "laptop"]
    r = run(strict)
    print(strict, r.returncode, clean(r.stderr))
    assert r.returncode != 0 and b"Master running" not in r.stderr
    cmd(["ssh-keygen", "-q", "-t", "ed25519", "-f", "wt", "-N", ""])
    bob('ssh-keygen -q -t ed25519 -f wh -N ""')
    run(
        ["sh", "-ec", "cat > authorized"],
        user="bob",
        data=Path("/home/alice/wt.pub").read_bytes(),
        check=True,
    )
    Path("/run/sshd").mkdir(exist_ok=True)
    cfg = "Port 19202\nListenAddress 127.0.0.1\nHostKey /home/bob/wh\nPidFile /tmp/w.pid\nAuthorizedKeysFile /home/bob/authorized\nPasswordAuthentication no\nKbdInteractiveAuthentication no\nUsePAM no\nAllowUsers bob\n"
    Path("/tmp/w.conf").write_text(cfg)
    daemon = popen(
        ["/usr/sbin/sshd", "-D", "-e", "-f", "/tmp/w.conf"], "bob", stderr=sp.PIPE
    )
    try:
        assert (
            select.select([daemon.stderr], [], [], 5)[0]
            and b"listening" in daemon.stderr.readline()
        )
        run(
            ["sh", "-ec", "cat > wknown"],
            data=b"[127.0.0.1]:19202 " + Path("/home/bob/wh.pub").read_bytes(),
            check=True,
        )
        base = [
            SSH,
            "-S",
            "/home/alice/mux",
            "-o",
            "HostName=127.0.0.1",
            "-p",
            "19202",
            "-o",
            "IdentitiesOnly=yes",
            "-i",
            "/home/alice/wt",
            "-o",
            "UserKnownHostsFile=/home/alice/wknown",
        ]
        extra = {"SWITCHBOARD_SSH_NO_DIRECT": None}
        cmd([SSH, "--explain", *base[1:], "-M", "-N", "laptop"], extra=extra)
        master = popen(base + ["-M", "-N", "laptop"], extra=extra, stderr=sp.PIPE)
        try:
            deadline = time.monotonic() + 8
            while (
                not Path("/home/alice/mux").exists()
                and master.poll() is None
                and time.monotonic() < deadline
            ):
                time.sleep(0.05)
            assert Path("/home/alice/mux").exists()
            cmd(base + ["-O", "check", "laptop"], extra=extra)
            assert b"Master running" in last.stderr
            for s in ["first", "second"]:
                assert (
                    cmd(base + ["-v", "laptop", "echo " + s], extra=extra)
                    == (s + "\n").encode()
                )
                assert b"mux_client_request_session" in last.stderr
                print("confirmed mux_client_request_session")
            cmd(base + ["-O", "exit", "laptop"], extra=extra)
            master.wait(5)
            assert not Path("/home/alice/mux").exists()
        finally:
            if master.poll() is None:
                master.terminate()
                master.wait(5)
            print("master", master.returncode, clean(master.stderr.read()))
    finally:
        daemon.terminate()
        daemon.wait(5)
        print("loopback sshd", clean(daemon.stderr.read()))
    base = [SSH, "-S", "/home/alice/bridge-mux"]
    cmd([SSH, "--explain", *base[1:], "-M", "-N", "laptop"])
    master = popen(base + ["-M", "-N", "laptop"], stderr=sp.PIPE)
    try:
        deadline = time.monotonic() + 15
        while (
            not Path("/home/alice/bridge-mux").exists()
            and master.poll() is None
            and time.monotonic() < deadline
        ):
            time.sleep(0.05)
        cmd(base + ["-O", "check", "laptop"])
        assert b"Master running" in last.stderr
        for s in ["first", "second"]:
            assert cmd(base + ["-v", "laptop", "echo " + s]) == (s + "\n").encode()
            assert b"mux_client_request_session" in last.stderr
            print("confirmed mux_client_request_session")
        cmd(base + ["-O", "exit", "laptop"])
        master.wait(6)
        assert not Path("/home/alice/bridge-mux").exists()
    finally:
        if master.poll() is None:
            master.terminate()
            master.wait(5)
        print("bridge master", master.returncode, clean(master.stderr.read()))
    return "Bridged enrolled laptop & separate delegated loopback: -O check, two distinct commands confirmed by mux_client_request_session, -O exit and socket removal."


def test(n, fn, *, observation=False):
    global case, last
    case = f"W{n:02}"
    last = None
    try:
        evidence = fn()
        status = "PASS"
    except Exception as e:
        if not observation:
            traceback.print_exc()
        status = "FAIL"
        evidence = f"{type(e).__name__}: {str(e)[:300]}"
    result = dict(id=case, status=status, evidence=f"{mode}: {evidence}")
    print("OBSERVATION" if observation else "RESULT", json.dumps(result))


case = "setup"
lab = Lab().start()
try:
    cmd(["touch", "empty"])
    bob("touch empty")
    plan = cmd(route + ["--explain", "laptop", "id -un"])
    assert (
        b"tier: bridged" if route == bridge else b"tier: native"
    ) in plan.splitlines()
    test(1, clone)
    if mode == "native":
        test(1, git_protocol)
    test(2, sync)
    test(3, rsync)
    # Preserve the native application sequence that originally broke tar. The
    # matrix requires native nesting and bridged tmux; log other variants too.
    test(10, nested, observation=mode != "native")
    if mode != "native":
        test(11, tmux, observation=mode == "sequence")
    test(12, exact)
    test(14, backup)
    if mode == "bridged":
        test(13, controls)
    if mode == "native":
        test(8, lambda: forward(True))
        test(9, lambda: forward(False))
finally:
    lab.close()
