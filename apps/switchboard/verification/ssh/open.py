"""Open, terminate and reconnect clients inside the isolated lab."""

import os, signal, threading, time, json
from subprocess import PIPE
from perf import (
    base,
    bridge,
    cleanup,
    clock,
    done,
    mode,
    payload,
    popen,
    readn,
    row,
    snapshot,
)

seen_generation = 0


def connect(which, then=None):
    global seen_generation
    start = time.time_ns()
    begin = clock()
    cmd = "date +%s%N; exec cat"
    p = popen(
        base + [cmd], stdin=PIPE, stdout=PIPE, stderr=PIPE, start_new_session=True
    )
    first = readn(p, 1)
    output = (clock() - begin) * 1000
    stamp = int(first + readn(p, 19))
    ready = (stamp - start) / 1e6
    reconnect = (clock() - then) * 1000 if then else None
    print("READY", mode, which, ready, output, reconnect)

    def echo(n):
        x = payload[:n]
        t = threading.Thread(
            target=lambda: (p.stdin.write(x), p.stdin.flush()), daemon=True
        )
        t.start()
        assert readn(p, n) == x
        t.join(2)

    echo(16384)
    echo(131072)
    proven = False
    try:
        s = snapshot(seen_generation=seen_generation)
        echo(131072)
        y = snapshot(s, minimum=131072)
        print("PROOF", mode, which, json.dumps([s, y]))
        if bridge:
            seen_generation = s["generation"]
        proven = True
    except RuntimeError as e:
        print("NO_PATH_PROOF", which, str(e))
    return p, ready, output, proven, reconnect


try:
    p, cold, first, cold_path, _ = connect("cold")
    done(p)
    p, warm, second, warm_path, _ = connect("warm")
    status = "PASS" if cold_path and warm_path else "UNVERIFIED"
    proof = (
        f" Path verified during subsequent echo: cold={cold_path}, warm={warm_path}."
    )
    row(
        1,
        f"Remote timestamp: cold {cold:.2f} ms, warm {warm:.2f} ms; includes launch and command setup."
        + proof,
        status,
    )
    row(2, f"First output: cold {first:.2f} ms, warm {second:.2f} ms." + proof, status)
    t = clock()
    os.killpg(p.pid, signal.SIGKILL)
    assert p.wait(4) == -signal.SIGKILL
    p, _, _, proven, reconnect = connect("reconnect", t)
    done(p)
    row(
        11,
        f"Warm client group killed to new timestamp {reconnect:.2f} ms; echo matched, path proven={proven}.",
        "PASS" if proven else "UNVERIFIED",
    )
finally:
    cleanup()
