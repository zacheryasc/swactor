"""Install and exercise the newly produced bundles inside the disposable lab."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess as sp
import time
from contextlib import contextmanager

import lab
from distribution import upgrade_part
from lab import BIN, SB, Lab, result, run

FULL = Path("/opt/sb/Dfirst")
HOME = Path("/home/alice")
USER = HOME / ".local/share/switchboard/client"
SYSTEM = Path("/usr/local/libexec/switchboard/client")
PORTABLE = HOME / "portable test bundle"
SYSTEM_BIN = Path("/usr/local/bin")
ROLES = ("ssh", "scp", "sftp")


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def manifest(root):
    # Preserve hardlink relationships, not host inode numbers.
    entries = []
    files = {}
    for path in (root, *sorted(root.rglob("*"))):
        name = str(path.relative_to(root))
        info = path.lstat()
        content = None
        if stat.S_ISLNK(info.st_mode):
            content = os.readlink(path)
        elif stat.S_ISREG(info.st_mode):
            inode = (info.st_dev, info.st_ino)
            if inode not in files:
                files[inode] = (name, digest(path))
            content = files[inode]
        entries.append((name, info.st_mode, info.st_mtime_ns, content))
    return hashlib.sha256(json.dumps(entries).encode()).hexdigest()


def cmd(*args, root=False, extra=None, timeout=30):
    args = list(map(str, args))
    r = (
        sp.run(args, capture_output=True, timeout=timeout)
        if root
        else run(args, extra=extra, timeout=timeout)
    )
    print(
        "root" if root else "alice",
        args,
        extra,
        r.returncode,
        (r.stdout + r.stderr)[:500],
    )
    return r


def snapshot():
    paths = (
        HOME / ".ssh/config",
        HOME / ".ssh/known_hosts",
        HOME / "data/switchboard/names.json",
        Path("/usr/bin/ssh"),
    )
    return [(p.stat().st_mode, p.stat().st_mtime_ns, digest(p)) for p in paths]


@contextmanager
def isolated(paths):
    moved = {}
    try:
        for p in paths:
            moved[p] = p.rename(p.with_name("stock-" + p.name))
        yield
    finally:
        for original, saved in moved.items():
            saved.rename(original)


def stock_version(r, stock):
    return r.returncode == 0 and r.stderr == stock.stderr


def dispatch(directories, stock):
    checks = {}
    for directory in directories:
        for role in ROLES:
            path = directory / role
            r = cmd(path, "-V")
            linked = (
                path.is_symlink()
                if directory == SYSTEM_BIN
                else not path.is_symlink() and path.samefile(directory / "switchboard")
            )
            correct = (
                stock_version(r, stock)
                if role == "ssh"
                else r.returncode == 1 and f"usage: {role} ".encode() in r.stderr
            )
            checks[str(path)] = linked and correct
    return checks


def shim_paths(cli, stock):
    # Test installed links and two independent copies, so inode-only detection
    # cannot mistake the second shim for a stock client.
    copies = [HOME / "one", HOME / "two"]
    for directory in copies:
        directory.mkdir()
        shutil.copy(SB, directory / "ssh")
    checks = []
    scenarios = [(cli, [USER / "bin", SYSTEM_BIN])]
    scenarios.extend((copies[0] / "ssh", d) for d in (copies[:1], copies[1:], copies))
    for exe, dirs in scenarios:
        path = os.pathsep.join([*map(str, dirs), "/usr/bin"])
        try:
            checks.append(
                stock_version(cmd(exe, "-V", extra={"PATH": path}, timeout=5), stock)
            )
        except sp.TimeoutExpired:
            print("shim lookup timed out", path)
            checks.append(False)
    try:
        override = cmd(
            cli, "-V", extra={"SWITCHBOARD_SSH_OPENSSH": str(cli)}, timeout=5
        ).returncode
    except sp.TimeoutExpired:
        override = "timed out"
    result(
        "D15",
        all(checks) and override == 255,
        f"Stock version via installed pair, either independent shim, both shims: {checks}; explicit self override rc={override}",
    )


def clients(stock):
    cli = USER / "bin/ssh"
    bundled = USER / "libexec/openssh/ssh"
    mode = bundled.stat().st_mode
    bundled.chmod(0o600)
    r = cmd(cli, "-V")
    bundled.chmod(mode)
    result(
        "D08",
        stock_version(r, stock),
        f"Bundled ssh non-executable: ssh -V rc={r.returncode}, stock banner={r.stderr == stock.stderr}",
    )
    r = cmd(cli, "-V", extra={"SWITCHBOARD_SSH_OPENSSH": "/missing/ssh"})
    result(
        "D14",
        r.returncode == 255 and b"not found" in r.stderr,
        f"Invalid override with both clients rc={r.returncode}: {r.stderr[:150]!r}",
    )
    shim_paths(cli, stock)
    with isolated(
        directory / x for directory in (SYSTEM_BIN, Path("/usr/bin")) for x in ROLES
    ):
        r = cmd(lab.SSH, "-V")
        result(
            "D12",
            r.returncode == 255 and b"not found" in r.stderr,
            f"No system or bundled clients rc={r.returncode}: {r.stderr[:150]!r}",
        )
        r = cmd(cli, "-V")
        result(
            "D09",
            stock_version(r, stock),
            f"Only bundled ssh available rc={r.returncode}, stock banner={r.stderr == stock.stderr}",
        )


def installs():
    Lab().register(["alice", "bob"])
    original = snapshot()
    identity = run([SB, "identity"], check=True).stdout
    stock = cmd("/usr/bin/ssh", "-V")
    stock.check_returncode()
    cmd("cp", "-R", "--preserve=links", FULL, PORTABLE).check_returncode()
    modes = [
        ("D04", "--user", SB, USER, USER / "bin", []),
        ("D05", "--system", FULL / "bin/switchboard", SYSTEM, SYSTEM_BIN, []),
        (
            "D06",
            "--portable",
            PORTABLE / "bin/switchboard",
            PORTABLE,
            PORTABLE / "bin",
            ["--prefix", PORTABLE],
        ),
    ]
    for case, mode, exe, base, links, args in modes:
        r = cmd(exe, "install", mode, *args, root=base == SYSTEM)
        linked = [
            (links / x).exists() and (links / x).samefile(base / "bin/switchboard")
            for x in ROLES
        ]
        good = all(linked) and stock_version(cmd(links / "ssh", "-V"), stock)
        result(
            case,
            not r.returncode and good,
            f"{mode} rc={r.returncode}; {links} ssh/scp/sftp targets={linked}, ssh -V matches stock={good}",
        )
        for p in (base / "unrelated", base / "bin/foreign"):
            p.write_text("untouched")

    r = cmd(FULL / "bin/switchboard", "install", "--user")
    added = (USER / "libexec/openssh/ssh").exists()
    unchanged = (
        snapshot() == original
        and run([USER / "bin/switchboard", "identity"]).stdout == identity
    )
    upgrade_part(
        not r.returncode and added and unchanged,
        f"Plain to OpenSSH-enabled reinstall rc={r.returncode}, added client={added}, identity and files preserved={unchanged}",
    )
    for case, dirs in [
        ("D07", [USER / "bin", SYSTEM_BIN]),
        ("D16", [PORTABLE / "bin"]),
    ]:
        checks = dispatch(dirs, stock)
        result(case, all(checks.values()), f"Link type and role dispatch: {checks}")
    clients(stock)
    checks = {}
    for _, mode, _, base, links, args in modes:
        r = cmd(base / "bin/switchboard", "uninstall", mode, *args, root=base == SYSTEM)
        removed = not (base / "bin/switchboard").exists() and all(
            not os.path.lexists(links / x) for x in ROLES
        )
        foreign = all(
            p.exists() and p.read_text() == "untouched"
            for p in (base / "unrelated", base / "bin/foreign")
        )
        checks[mode] = (
            not r.returncode
            and removed
            and foreign
            and snapshot() == original
            and run([SB, "identity"]).stdout == identity
        )
    result(
        "D19",
        all(checks.values()),
        f"Uninstall removes owned files, preserves unrelated files, identity, names, SSH configuration, known_hosts and system ssh: {checks}",
    )


def servers():
    shutil.copyfile(BIN + "bootstrap.json", FULL / "bin/bootstrap.json")
    lab.SB = str(FULL / "bin/switchboard")
    cli = FULL / "bin/ssh"
    server = FULL / "libexec/openssh"
    session = [cli, "-A", "laptop", "id -un"]
    helpers = [
        p
        for p in (
            Path("/usr/lib/openssh/sshd-session"),
            Path("/usr/lib/openssh/sshd-auth"),
        )
        if p.exists()
    ]
    packaged = [p.name for p in helpers if os.access(server / p.name, os.X_OK)]
    run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", "test_host"], check=True)
    config = [server / "sshd", "-t", "-h", HOME / "test_host", "-f", "/dev/null"]
    nodes = Lab()
    try:
        with isolated([Path("/usr/sbin/sshd")]):
            nodes.start()
            explain = cmd(cli, "-A", "--explain", "laptop", "id -un")
            before = cmd(*session)
            pre = cmd(*config)
            with isolated(helpers):
                missing = cmd(*config)
                during = cmd(*session)
            after = cmd(*session)
            post = cmd(*config)
            commands = [(r.returncode, r.stdout) for r in (before, during, after)]
            configs = [r.returncode for r in (pre, missing, post)]
            result(
                "D11",
                len(packaged) == len(helpers)
                and all(c == (0, b"bob\n") for c in commands)
                and not any(configs),
                f"Bundled split helpers={packaged}, system helpers isolated={[p.name for p in helpers]}; id -un before/without/after={commands}; sshd -t={configs}",
            )
        nodes.stopnode("bob")
        nodes.startnode("bob")
        time.sleep(1)
        control = cmd(*session)
        result(
            "D10",
            not explain.returncode
            and b"tier: bridged" in explain.stdout
            and commands[0] == (0, b"bob\n")
            and (control.returncode, control.stdout) == (0, b"bob\n"),
            f"System sshd isolated, no override, bridge id -un={commands[0]}; after restore and daemon restart={(control.returncode, control.stdout)}",
        )
    finally:
        nodes.close()


if __name__ == "__main__":
    if not Path("/.dockerenv").exists():
        raise SystemExit("Run inside the disposable Docker lab only")
    first = manifest(FULL)
    second = manifest(Path("/opt/sb/Dsecond"))
    result(
        "D03",
        first == second,
        f"Bundle SHA-256 over paths, modes, link targets, mtimes and file contents: Dfirst={first} Dsecond={second}",
    )
    installs()
    servers()
