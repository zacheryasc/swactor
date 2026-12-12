import http.server
import json
from pathlib import Path
import shutil
import socket
import subprocess as sp
import threading
import time
import traceback

from lab import Lab, SSH, popen, run


class AppLab(Lab):
    def grant(self, u, t, caps="shell,telemetry"):
        return super().grant(u, t, caps)


def result(case, status, evidence):
    print("RESULT", json.dumps(dict(id=case, status=status, evidence=evidence)))


def check(case, fn):
    try:
        evidence = fn()
    except FileNotFoundError as e:
        result(case, "BLOCKED", str(e))
    except Exception as e:
        traceback.print_exc()
        result(case, "FAIL", repr(e))
    else:
        result(case, "PASS", evidence)


def ansible():
    argv = [
        "ansible",
        "-i",
        "laptop,",
        "laptop",
        "-c",
        "ssh",
        "-u",
        "bob",
        "-m",
        "ansible.builtin.command",
        "-a",
        "id -un",
        "-e",
        "ansible_python_interpreter=/usr/bin/python3",
    ]
    config = {
        "ANSIBLE_SSH_EXECUTABLE": SSH,
        "ANSIBLE_PIPELINING": "True",
        "ANSIBLE_SSH_ARGS": "-o ControlMaster=no -o BatchMode=yes",
        "ANSIBLE_NOCOLOR": "True",
    }
    print("W05", argv, config)
    r = run(argv, extra=config, timeout=55)
    print(r.returncode, r.stdout[:900], r.stderr[:550])
    assert r.returncode == 0 and r.stdout.splitlines()[-1:] == [b"bob"], r.stdout[:400]
    return "Ansible SSH with pipelining, direct transport disabled: id -un on laptop returned bob."


def sshfs():
    missing = [name for name in ("sshfs", "fusermount3") if not shutil.which(name)]
    if not Path("/dev/fuse").exists():
        missing.append("/dev/fuse")
    if missing:
        raise FileNotFoundError("Unavailable in isolated image: " + ", ".join(missing))
    run(["mkdir", "mounted"], check=True)
    run(
        ["sshfs", "-o", "ssh_command=" + SSH, "laptop:/home/bob", "mounted"], check=True
    )
    try:
        run(["sh", "-ec", "printf mounted >mounted/item"], check=True)
        assert run(["cat", "item"], "bob", check=True).stdout == b"mounted"
        run(["sh", "-ec", "printf remote >reply"], "bob", check=True)
        assert run(["cat", "mounted/reply"], check=True).stdout == b"remote"
    finally:
        run(["fusermount3", "-u", "mounted"], check=True)
    return "SSHFS mounted bob home; cross-checked separate local and remote writes and unmounted."


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/probe":
            self.send_error(404)
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"<title>via-switchboard-socks-verified</title>")


def browser():
    run(["touch", "empty"], check=True)
    args = [
        SSH,
        "-F",
        "/home/alice/empty",
        "-o",
        "ExitOnForwardFailure=yes",
        "-N",
        "-D",
        "127.0.0.1:49212",
        "laptop",
    ]
    plan = run([SSH, "--explain", *args[1:]], check=True).stdout
    print("W07", args, plan)
    assert b"tier: native" in plan.splitlines()
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        p = popen(args, stdin=sp.DEVNULL, stdout=sp.PIPE, stderr=sp.PIPE)
        try:
            until = time.monotonic() + 10
            while True:
                try:
                    with socket.create_connection(("127.0.0.1", 49212), timeout=0.4):
                        break
                except OSError:
                    if p.poll() is not None or time.monotonic() > until:
                        raise
                    time.sleep(0.1)
            cmd = [
                "chromium-headless-shell",
                "--headless",
                "--disable-gpu",
                "--disable-dev-shm-usage",
                "--disable-background-networking",
                "--disable-sync",
                "--no-first-run",
                "--disable-extensions",
                "--proxy-server=socks5://127.0.0.1:49212",
                "--proxy-bypass-list=<-loopback>",
                "--dump-dom",
                f"http://127.0.0.1:{server.server_port}/probe",
            ]
            print(cmd)
            for active in (True, False):
                if not active:
                    p.terminate()
                    p.wait(6)
                r = run(cmd, timeout=30)
                print("W07", active, r.returncode, r.stdout[:250], r.stderr[:550])
                assert (b"via-switchboard-socks-verified" in r.stdout) == active
                if active:
                    assert r.returncode == 0
        finally:
            server.shutdown()
            if p.poll() is None:
                p.terminate()
                p.wait(5)
            print("proxy", p.returncode, p.stderr.read(250))
    return "Chromium rendered the local marker over native -D SOCKS5 only while the proxy was running."


editor = shutil.which("code") or shutil.which("code-insiders")
result(
    "W04",
    "BLOCKED",
    "No VS Code Remote SSH client in isolated image"
    if not editor
    else f"{editor}: no interactive Remote SSH desktop in isolated image",
)
lab = AppLab().start()
try:
    check("W05", ansible)
    check("W06", sshfs)
    check("W07", browser)
finally:
    lab.close()
