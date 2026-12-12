"""Schedule isolated topology and impairment probes, one ledger verdict per case."""

from collections import defaultdict
import json

# A physical or external requirement stays outstanding even if the local analogue works.
LIMITS = {
    "N02": ("UNVERIFIED", "Virtual Ethernet LAN only; no second physical device."),
    "N03": (
        "UNVERIFIED",
        "Independent private subnets, no independent WANs or proof of WAN hole punching.",
    ),
    "N07": ("BLOCKED", "100.64.1.0/24 nested NAT model only; no carrier network."),
    "N08": (
        "UNVERIFIED",
        "Randomized UDP masquerade only; endpoint-dependent mapping not established.",
    ),
    "N15": ("BLOCKED", "No mobile hotspot and residential network pair in Docker."),
    "N16": (
        "UNVERIFIED",
        "Private HTTP relay and untrusted TLS endpoint only; no trusted HTTPS relay.",
    ),
    "N17": ("BLOCKED", "Public relay connections excluded from the private fixture."),
    "R12": ("BLOCKED", "Device suspend/resume cannot be exercised inside Docker."),
}

TOPOLOGY = {
    "loop": ("N01",),
    "lan": ("N02", "N24"),
    "nat": ("N03", "N04"),
    "double": ("N05",),
    "double2": ("N06",),
    "cgn": ("N07",),
    "symmetric": ("N08",),
    "denyudp": ("N09",),
    "v4": ("N10",),
    "v6": ("N11",),
    "mixed": ("N12",),
    "dual": ("N13",),
    "overlap": ("N14",),
    "blocked": ("N16", "N19"),
    "cut": ("N18",),
    "cutbridge": ("N18",),
    "failure": ("N20",),
    "move": ("N21",),
    "movebridge": ("N21",),
    "idle": ("N22",),
    "restart": ("N23",),
    "back": ("N24",),
    "backbridge": ("N24",),
}

# One-way loopback delay is applied to both halves of a round trip.
PROFILES = {
    1: ["delay 25ms", "delay 75ms", "delay 250ms"],
    2: ["loss 1%", "loss 5%", "loss 10%"],
    3: ["delay 15ms reorder 25% 50%"],
    4: ["delay 45ms 20ms distribution normal"],
    5: ["rate 2mbit"],
    6: ["mtu 1280"],
    7: ["outage"],
    8: ["partition"],
    9: ["relay", "forced"],
    10: ["target"],
    11: ["origin"],
    13: ["change"],
    14: ["peer"],
    15: ["pinned", "unpinned"],
}
WORKLOADS = ("pty", "bridge", "forward", "sftp")


def observations(result):
    metrics = [
        json.loads(line.removeprefix("METRIC "))
        for line in result.stdout.splitlines()
        if line.startswith("METRIC ")
    ]
    if result.returncode or not metrics:
        tail = result.stdout.strip().splitlines()[-1:] or ["no output"]
        reason = tail[0][:350]
        unavailable = result.returncode in (125, 126, 127) or any(
            text in result.stdout
            for text in (
                "private namespace creation failed",
                "Operation not permitted",
                "Read-only file system",
                "Specified qdisc kind is unknown",
                "BLOCKED:",
            )
        )
        metrics.append(
            dict(
                status="BLOCKED" if unavailable else "FAIL",
                evidence=f"rc={result.returncode}: {reason}",
            )
        )
    return metrics


def run(ctx):
    jobs = []
    labels = defaultdict(list)
    results = {}

    def schedule(cases, label, script, *args, timeout=240):
        for case in cases:
            labels[case].append(label)

        def execute():
            result = ctx.run(
                label,
                script,
                *args,
                net=script != "tls.py",
                timeout=timeout,
            )
            results[label] = observations(result)

        jobs.append(execute)

    # Start the longest jobs early so they can drain while the short controls run.
    for n in (15, 8, 11, 10, 14, 7, 9, 13, 1, 2, 3, 4, 5, 6):
        case = f"R{n:02}"
        for j, variant in enumerate(PROFILES[n]):
            for kind, name in enumerate(WORKLOADS):
                schedule(
                    [case],
                    f"{case}-{name}-{j}",
                    "R.py",
                    str(n),
                    str(kind),
                    variant,
                    timeout=650 if n == 15 else 240,
                )
    schedule(["R15"], "R15-combined", "R.py", "15", "0213", "combined", timeout=650)
    schedule(["R15"], "R15-shell-only", "R.py", "15", "2", "shell", timeout=650)
    for scenario, cases in TOPOLOGY.items():
        schedule(cases, "N-" + scenario, "net.py", scenario)
    schedule(["N16"], "N-tls", "tls.py")
    for case, scenario in [("R09", "blocked"), ("R13", "move")]:
        for mode in ("forward", "sftp"):
            schedule(
                [case],
                f"{case}-{scenario}-{mode}",
                "net.py",
                scenario,
                mode,
            )
    ctx.suite(jobs)

    for case in sorted(labels.keys() | LIMITS.keys()):
        statuses = set()
        evidence = []
        for label in labels[case]:
            metrics = results[label]
            statuses.update(item["status"] for item in metrics)
            evidence.append(
                label + ": " + "; ".join(item["evidence"] for item in metrics)
            )
        if case in LIMITS:
            status, detail = LIMITS[case]
            statuses.add(status)
            evidence.append(detail)
        status = next(
            value
            for value in ("FAIL", "BLOCKED", "UNVERIFIED", "PASS")
            if value in statuses
        )
        ctx.record(case, status, " | ".join(evidence))
