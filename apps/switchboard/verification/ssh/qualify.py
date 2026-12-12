#!/usr/bin/env python3
"""Run the Switchboard SSH release matrix in disposable, offline Linux containers."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess as sp
import tarfile
import tempfile
import threading

import distribution
import limits
import network
import sessions

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
STATUS = ("N/A", "PASS", "BLOCKED", "UNVERIFIED", "FAIL")
CASES = {}
for row in (HERE / "matrix.tsv").read_text().splitlines():
    key, section, description = row.split("\t")
    if key in CASES:
        raise ValueError(f"duplicate case {key}")
    CASES[key] = dict(section=section, case=description)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def checked(*argv, **opts):
    return sp.run(argv, check=True, cwd=ROOT, **opts)


def build_bundle(image, work, binary):
    source = work / "openssh"
    source.mkdir()
    box = checked(
        "docker",
        "create",
        "--network",
        "none",
        image,
        "true",
        capture_output=True,
        text=True,
    ).stdout.strip()
    try:
        for path in (
            "/usr/bin/ssh",
            "/usr/bin/scp",
            "/usr/bin/sftp",
            "/usr/sbin/sshd",
            "/usr/lib/openssh/sftp-server",
            "/usr/lib/openssh/sshd-session",
            "/usr/lib/openssh/sshd-auth",
            "/usr/share/doc/openssh-client/copyright",
        ):
            dst = "LICENSE" if path.endswith("/copyright") else Path(path).name
            checked("docker", "cp", f"{box}:{path}", source / dst)
    finally:
        checked("docker", "rm", box)
    for name in ("Dfirst", "Dsecond"):
        checked(
            "target/debug/xtask",
            "switchboard-bundle",
            "--target",
            "x86_64-unknown-linux-gnu",
            "--binary",
            binary,
            "--with-openssh",
            source,
            "--out",
            work / name,
            env=dict(os.environ, SOURCE_DATE_EPOCH="1700000000"),
        )


class Matrix:
    def __init__(self, out, work, pool, image):
        self.out, self.work, self.pool, self.image = out, work, pool, image
        self.lock = threading.Lock()
        self.results = defaultdict(list)
        self.jobs = {}
        self.builds = {}

    def record(self, id, status, evidence):
        if id not in CASES or status not in STATUS or not evidence:
            raise ValueError((id, status, evidence))
        with self.lock:
            self.results[id].append(dict(status=status, evidence=evidence))
        if status == "FAIL":
            print(id, status, evidence, flush=True)

    def suite(self, jobs):
        tasks = [self.pool.submit(job) for job in jobs]
        for task in as_completed(tasks):
            task.result()

    def run(
        self,
        label,
        script,
        *args,
        timeout=240,
        net=False,
        prior=False,
        bundle=False,
        binary="main",
    ):
        # Each job has its own PID, network, IPC and mount namespaces. Bubblewrap
        # needs nested unprivileged user/PID namespaces, not host capabilities.
        opts = [
            "--network",
            "none",
            "--init",
            "--pids-limit",
            "768",
            "--cpus",
            "2",
            "--memory",
            "2g",
            "--cap-drop",
            "ALL",
        ]
        for cap in ["SETUID", "SETGID", "CHOWN", "DAC_OVERRIDE", "FOWNER", "KILL"] + (
            ["NET_ADMIN"] if net else []
        ):
            opts.extend(["--cap-add", cap])
        for security in (
            "no-new-privileges",
            "apparmor=unconfined",
            "systempaths=unconfined",
            "seccomp=unconfined",
        ):
            opts.extend(["--security-opt", security])
        for mount in (
            "/tiny:rw,size=256k,mode=1777",
            "/home:rw,exec,size=512m,mode=755",
            "/tmp:rw,exec,size=384m,mode=1777",
            "/opt/sb:rw,exec,size=768m,mode=755",
        ):
            opts.extend(["--tmpfs", mount])
        command = [
            "docker",
            "run",
            "--rm",
            "-i",
            *opts,
            self.image,
            "sh",
            "-ec",
            (HERE / "fixture.sh").read_text(),
            "sh",
            str(timeout),
            *map(str, args),
        ]
        log = self.out / (label + ".log")
        print("starting", label, flush=True)
        with (
            log.open("xb") as output,
            sp.Popen(command, stdin=sp.PIPE, stdout=output, stderr=sp.STDOUT) as child,
        ):
            try:
                with (
                    child.stdin,
                    tarfile.open(
                        fileobj=child.stdin, mode="w|", bufsize=1024 * 1024
                    ) as archive,
                ):
                    for path in sorted(HERE.glob("*.py")):
                        archive.add(path, path.name)
                    archive.add(HERE / script, "case.py")
                    archive.add(self.work / "relay", "relay")
                    archive.add(self.work / binary, "bin/switchboard")
                    if prior:
                        archive.add(self.work / "prior", "lanrelay")
                    if bundle:
                        for path in ("Dfirst", "Dsecond"):
                            archive.add(self.work / path, path)
            except BrokenPipeError:
                # An early Docker startup failure is reported by its status and log.
                pass
        text = log.read_text(errors="replace")
        ids = []
        for line in text.splitlines():
            candidate = line.removeprefix("RESULT ")
            if not candidate.startswith("{"):
                continue
            try:
                row = json.loads(candidate)
            except json.JSONDecodeError:
                if line.startswith("RESULT "):
                    raise
                continue
            if "id" in row and "status" in row:
                self.record(row["id"], row["status"], row["evidence"])
                ids.append(row["id"])
        with self.lock:
            self.jobs[label] = dict(
                script=script,
                args=args,
                binary=binary,
                net=net,
                prior=prior,
                bundle=bundle,
                exit=child.returncode,
                ids=ids,
            )
        print("finished", label, "exit", child.returncode, flush=True)
        return sp.CompletedProcess(command, child.returncode, text)

    def report(self):
        results = []
        for id, case in CASES.items():
            checks = self.results.get(id, [])
            status = max(
                (c["status"] for c in checks), key=STATUS.index, default="UNVERIFIED"
            )
            evidence = [c["evidence"] for c in checks] or [
                "No result emitted; inspect job exits and logs."
            ]
            results.append(dict(id=id, **case, status=status, evidence=evidence))
        counts = Counter(row["status"] for row in results)
        errors = [key for key, job in self.jobs.items() if job["exit"]]
        missing = sorted(CASES.keys() - self.results.keys())
        run = dict(
            image=self.image,
            builds=self.builds,
            counts=counts,
            job_errors=errors,
            missing=missing,
            jobs=self.jobs,
        )
        (self.out / "ledger.json").write_text(
            json.dumps(dict(run=run, results=results), indent=2) + "\n"
        )
        print(self.out, counts, "job errors:", errors, "missing:", missing, flush=True)
        return (
            2
            if errors or missing
            else int(any(counts[s] for s in ("FAIL", "UNVERIFIED", "BLOCKED")))
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out", required=True, type=Path, help="new artifact directory"
    )
    parser.add_argument(
        "--prior", required=True, type=Path, help="pre-shim Switchboard executable"
    )
    parser.add_argument("--jobs", type=int, default=5)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(mode=0o700, parents=True)
    with (
        tempfile.TemporaryDirectory(dir=out) as temp,
        ThreadPoolExecutor(args.jobs) as pool,
    ):
        work = Path(temp)
        shutil.copy2(args.prior, work / "prior")
        with (HERE / "Dockerfile").open("rb") as dockerfile:
            checked(
                "docker", "build", "--iidfile", work / "image", "-", stdin=dockerfile
            )
        image = (work / "image").read_text().strip()
        ctx = Matrix(out, work, pool, image)

        def dist():
            target = work / "dist-build"
            with (out / "dist-build.log").open("wb") as log:
                checked(
                    "cargo",
                    "switchboard-dist",
                    env=dict(
                        os.environ, CARGO_TARGET_DIR=str(target), CARGO_BUILD_JOBS="5"
                    ),
                    stdout=log,
                    stderr=sp.STDOUT,
                )
            shutil.copy2(target / "switchboard-dist/switchboard", work / "dist")
            ctx.record(
                "D01",
                "PASS",
                "Fresh cargo switchboard-dist build: " + digest(work / "dist"),
            )

        def regular():
            checked(
                "cargo",
                "build",
                "--locked",
                "-p",
                "switchboard",
                "--bin",
                "switchboard",
                "--example",
                "ssh_qualification_relay",
                "-p",
                "xtask",
                "--bin",
                "xtask",
            )
            shutil.copy2(ROOT / "target/debug/switchboard", work / "main")
            shutil.copy2(
                ROOT / "target/debug/examples/ssh_qualification_relay", work / "relay"
            )
            build_bundle(image, work, work / "main")

        with ThreadPoolExecutor(2) as builds:
            release = builds.submit(dist)
            regular()
            with ThreadPoolExecutor(5) as suites:
                pending = [
                    suites.submit(module.run, ctx)
                    for module in (limits, network, sessions)
                ]
                pending.append(
                    suites.submit(
                        ctx.suite,
                        [
                            lambda name=name: ctx.run(name, name + ".py")
                            for name in ("routing", "configuration", "enrollment")
                        ],
                    )
                )
                release.result()
                pending.append(suites.submit(distribution.run, ctx))
                for future in as_completed(pending):
                    future.result()
        for name in ("main", "dist", "prior", "relay"):
            path = work / name
            ctx.builds[name] = dict(sha256=digest(path))
            if name != "relay":
                ctx.builds[name]["version"] = checked(
                    path, "--version", capture_output=True, text=True
                ).stdout.strip()
        return ctx.report()


if __name__ == "__main__":
    raise SystemExit(main())
