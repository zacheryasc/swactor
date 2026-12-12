"""Negative TLS control for the custom local relay."""

import json
from pathlib import Path
import socket
import ssl
import subprocess as sp
import threading
import time

from lab import BIN, Lab

sp.run(
    [
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=127.0.0.1",
        "-addext",
        "subjectAltName=IP:127.0.0.1",
        "-keyout",
        "/tmp/fixture.key",
        "-out",
        "/tmp/fixture.crt",
    ],
    check=True,
    capture_output=True,
)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain("/tmp/fixture.crt", "/tmp/fixture.key")
s = socket.socket()
s.bind(("127.0.0.1", 3340))
s.listen()
fail = []
accepted = []


def loop():
    while True:
        c, _ = s.accept()
        c.settimeout(2)
        try:
            with ctx.wrap_socket(c, server_side=True) as ss:
                accepted.append(True)
        except ssl.SSLError as e:
            fail.append(e.reason)
        except OSError:
            pass


threading.Thread(target=loop, daemon=True).start()
Path(BIN + "bootstrap.json").write_text(
    json.dumps(
        dict(
            version=2,
            peers=[],
            relay_url="https://127.0.0.1:3340/",
            dashboard={"bind": "127.0.0.1:0"},
        )
    )
)
l = Lab()
l.register(["alice", "bob"])
l.startnode("alice")
l.startnode("bob")
deadline = time.monotonic() + 9
while len(fail) < 2 and time.monotonic() < deadline:
    time.sleep(0.1)
print("TLS handshake results", fail, accepted)
assert (
    not accepted
    and len(fail) >= 2
    and all(
        x in ["TLSV1_ALERT_UNKNOWN_CA", "SSLV3_ALERT_CERTIFICATE_UNKNOWN"] for x in fail
    )
)
for u in l.procs:
    l.stopnode(u)
print(
    "METRIC",
    json.dumps(
        dict(
            status="PASS",
            evidence=f"self-signed endpoint: rejected {len(fail)}, accepted {len(accepted)}",
        )
    ),
)
