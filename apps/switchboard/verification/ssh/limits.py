"""Live lifecycle, capacity and measured transport cases."""

from functools import partial


def run(ctx):
    for suffix, seconds in zip("-=+", (9.9, 10, 10.1)):
        ctx.record(
            "B06" + suffix,
            "UNVERIFIED",
            f"The CLI cannot control accepted-stream to Ready at {seconds}s; delaying a remote command would test a different interval.",
        )

    jobs = [
        partial(
            ctx.run,
            "L-" + mode,
            "L.py",
            mode,
            timeout=420 if mode in ("idle", "quiet") else 360,
        )
        for mode in (
            "idle",
            "quiet",
            "steady",
            "dial",
            "batch",
            "streams",
            "bulk",
            "churn",
            "global",
            "budget",
            "bridge",
            "restore",
            "drain",
            "reuse",
            "forward",
        )
    ]
    for mode in ("bridge-relay", "bridge-direct", "native", "stock"):
        for script in ("open", "perf"):
            jobs.append(
                partial(
                    ctx.run,
                    f"M-{script}-{mode}",
                    script + ".py",
                    mode,
                    net=mode == "bridge-relay",
                )
            )
    ctx.suite(jobs)
