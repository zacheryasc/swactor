#!/usr/bin/env python3
"""Run the systemd fixture's nine whole-VM power cuts, not host power cuts."""

import contextlib
import json
import os
from pathlib import Path
import re
import selectors
import signal
import socket
import stat
import subprocess
import sys
import time
import uuid


CASES = (
    "admission", "termination", "prepare-accepted", "prepare-mounted", "prepare-seal",
    "remove-tombstone", "remove-unlinked", "remove-seal", "release",
)
DISKS = {"state": 64 << 20, "pool": 768 << 20}
POOL_UUID = "12345678-1234-4abc-8def-1234567890ab"
CACHE = {"direct": True, "no-flush": False, "writeback": True}
BOOT_TIMEOUT = 280
BOOT_ARGS = (
    "console=ttyS0 rdinit=/init panic=-1 loglevel=3 swactor_systemd_fixture=stage19 "
    "systemd.log_target=console systemd.unit=swactor-systemd-fixture.target"
)
TUPLE_KEYS = ("id", "store", "epoch", "state", "ws_epoch", "boot", "allocation")
UUID = r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}"
BOOT_ID = re.compile(rf"(?:^|[ \t])({UUID})$")
UINT = r"(?:0|[1-9][0-9]*)"
LABEL = rf"(?:-|{UINT})"
CORE = rf"{LABEL}:{LABEL}:{UINT}:{UINT}(?:,{UINT})*"
CUT_TUPLE = re.compile(rf"[0-9a-f]{{32}} [0-9a-f]{{32}} [0-9]+ [0-9]+ [0-9]+ {UUID} {CORE}(?:;{CORE})*")
MARKER = re.compile(r"(?:^|[ \t])(SWACTOR_D09_CUT|SWACTOR_D09_REOPENED|SWACTOR_D09_RECOVERED|"
                    r"SWACTOR_SYSTEMD_VM_OK|SWACTOR_SYSTEMD_VM_FAILED)(?: (.*))?$")
interrupted = None


def interrupt(signum, _frame):
    global interrupted
    interrupted = signum


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def check_interrupted():
    check(interrupted is None, f"supervisor interrupted by signal {interrupted}")


def wait_time(deadline):
    check_interrupted()
    remaining = deadline - time.monotonic()
    check(remaining > 0, "deadline expired")
    return min(remaining, 0.25)


def trace(log, event, **fields):
    # An external witness for guest loss: write before kill, but do not fsync
    # (the log can be on the same host filesystem as the fixture disks).
    data = (json.dumps(dict(monotonic_ns=time.monotonic_ns(), event=event, **fields)) + "\n").encode()
    check(log.write(data) == len(data), f"short host trace write: {event}")


def hold_fd(stack, path, flags, *, dir_fd=None):
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dir_fd)
    stack.callback(os.close, fd)
    return fd


def private_dir(stack, name, prefix):
    path = Path(name)
    check(path.is_absolute() and path.resolve(strict=True) == path
          and re.fullmatch(rf"{prefix}\.[A-Za-z0-9]{{8}}", path.name),
          f"not a canonical systemd fixture directory: {path}")
    fd = hold_fd(stack, path, os.O_RDONLY | os.O_DIRECTORY)
    info = os.fstat(fd)
    check(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o700,
          f"fixture directory is not private: {path}")
    return path, fd


def identity(info):
    return info.st_dev, info.st_ino


def mount_id(fd):
    with open(f"/proc/self/fdinfo/{fd}", encoding="ascii") as details:
        return next(line.split()[1] for line in details if line.startswith("mnt_id:"))


def leaf_transport(path):
    # Only qualify transports that are visibly local. In particular, a
    # filesystem atop a loop, RAM, virtual or unknown remote device is not
    # sufficient evidence of persistent backing.
    for attr in (path / "device" / "transport", path.parent / "transport"):
        if attr.is_file():
            return f"nvme-{attr.read_text().strip()}"
    if "virtual" not in path.parts:
        for prefix in ("ata", "usb", "mmc"):
            if any(re.fullmatch(rf"{prefix}[0-9]+", part) for part in path.parts):
                return prefix
    return "unknown"


def block_stack(device, ancestors=()):
    path = Path("/sys/dev/block") / device
    if not path.exists():
        return {"device": device, "sysfs": "unavailable", "local_persistent": False}
    path = path.resolve(strict=True)
    if path in ancestors:
        return {"device": device, "sysfs": str(path), "local_persistent": False}
    partition = (path / "partition").is_file()
    queue = path.parent / "queue" if partition else path / "queue"
    settings = {}
    for key in ("write_cache", "fua", "logical_block_size", "physical_block_size"):
        if (queue / key).is_file():
            settings[key] = (queue / key).read_text().strip()
    lower = [p.resolve(strict=True) for p in sorted((path / "slaves").glob("*"))]
    if partition:
        lower.append(path.parent)
    children = [block_stack((p / "dev").read_text().strip(), (*ancestors, path)) for p in lower]
    transport = None if children else leaf_transport(path)
    persistent = (all(child["local_persistent"] for child in children) if children
                  else transport in ("nvme-pcie", "ata", "usb", "mmc"))
    return {"device": device, "sysfs": str(path), "queue": settings, "lower": children,
            "leaf_transport": transport, "local_persistent": persistent}


class Disks:
    def __init__(self, stack, path, directory_fd):
        self.path = path
        self.directory_fd = directory_fd
        self.mount = mount_id(directory_fd)
        self.pinned = {name: self.open(stack, name, os.O_RDONLY) for name in DISKS}
        check(len({identity(os.fstat(fd)) for fd in self.pinned.values()}) == len(DISKS),
              "fixture disks are not distinct files")

    def validate(self, name, info):
        check(stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o600
              and info.st_uid == os.geteuid() and info.st_nlink == 1
              and info.st_size == DISKS[name] and info.st_blocks * 512 >= info.st_size,
              f"not a fully allocated private fixture raw file: {self.path}/{name}.raw")

    def open(self, stack, name, flags, pinned=None):
        filename = f"{name}.raw"
        info = os.stat(filename, dir_fd=self.directory_fd, follow_symlinks=False)
        self.validate(name, info)
        fd = hold_fd(stack, filename, flags | os.O_NONBLOCK, dir_fd=self.directory_fd)
        opened = os.fstat(fd)
        self.validate(name, opened)
        check(identity(opened) == identity(info) and mount_id(fd) == self.mount
              and (pinned is None or identity(opened) == identity(os.fstat(pinned))),
              f"fixture disk replaced or on a different mount: {self.path}/{filename}")
        return fd

    def records(self):
        records = {}
        for name, fd in self.pinned.items():
            path = self.path / f"{name}.raw"
            info = path.lstat()
            self.validate(name, info)
            check(identity(info) == identity(os.fstat(fd)), f"fixture disk replaced: {path}")
            records[name] = dict(path=str(path), serial=f"systemd-{name}", size=info.st_size,
                                 allocated_bytes=info.st_blocks * 512, inode=info.st_ino,
                                 device=f"{os.major(info.st_dev)}:{os.minor(info.st_dev)}")
        return records

    def ext4_uuids(self):
        result = {}
        for name, fd in self.pinned.items():
            superblock = os.pread(fd, 120, 1024)
            check(superblock[56:58] == b"\x53\xef", f"{name}.raw has no ext4 superblock")
            result[name] = str(uuid.UUID(bytes=superblock[104:120]))
        check(result["pool"] == POOL_UUID, "unexpected fixture pool UUID")
        return result

    def reset(self, log, case):
        for name, pinned in self.pinned.items():
            check_interrupted()
            with contextlib.ExitStack() as stack:
                fd = self.open(stack, name, os.O_RDWR, pinned)
                command = ["mkfs.ext4", "-q", "-F", "-E", "nodiscard"]
                if name == "pool":
                    command += ["-U", POOL_UUID]
                command += [f"/proc/self/fd/{fd}"]
                trace(log, "between_pairs_reset", next_case=case, disk=name, command=command)
                # Drop old sectors as well as filesystem metadata, retaining the pinned inode.
                os.ftruncate(fd, 0)
                os.posix_fallocate(fd, 0, DISKS[name])
                subprocess.run(command, pass_fds=(fd,), stdin=subprocess.DEVNULL, check=True, timeout=30)
                os.fsync(fd)


def lines(pending, data):
    pending.extend(data)
    while (end := pending.find(b"\n")) >= 0:
        line = bytes(pending[:end]).rstrip(b"\r")
        del pending[:end + 1]
        yield line
    check(len(pending) <= 1 << 20, "oversized QMP or serial line")


class Monitor:
    def __init__(self, sock, log, case, phase):
        self.sock = sock
        self.context = dict(case=case, phase=phase)
        self.log = log
        self.pending = bytearray()
        self.shutdown = None

    def receive(self):
        chunk = self.sock.recv(65536)
        if not chunk:
            return None
        replies = []
        for line in lines(self.pending, chunk):
            msg = json.loads(line)
            event = msg.get("event")
            if event is None:
                replies.append(msg)
                continue
            trace(self.log, "qmp_event", message=msg, **self.context)
            check(event not in ("BLOCK_IO_ERROR", "GUEST_PANICKED"), f"QEMU reported {event}")
            if event == "SHUTDOWN":
                self.shutdown = msg.get("data", {})
                check(self.context["phase"] == "recover", "QEMU shut down instead of being cut")
        return replies

    def reply(self, deadline):
        with selectors.DefaultSelector() as selector:
            selector.register(self.sock, selectors.EVENT_READ)
            while True:
                if not selector.select(wait_time(deadline)):
                    continue
                replies = self.receive()
                check(replies is not None, "QMP closed during startup")
                if replies:
                    check(len(replies) == 1, "unexpected extra QMP startup response")
                    return replies[0]

    def command(self, name, deadline):
        self.sock.sendall(json.dumps(dict(execute=name, id=name)).encode() + b"\n")
        reply = self.reply(deadline)
        check(reply.get("id") == name and "return" in reply, f"QMP {name}: {reply}")
        return reply["return"]

    def start(self, deadline):
        greeting = self.reply(deadline)
        check("QMP" in greeting, f"invalid QMP greeting: {greeting}")
        self.command("qmp_capabilities", deadline)
        blocks = self.command("query-block", deadline)
        accel = self.command("query-kvm", deadline)
        trace(self.log, "qmp_storage", greeting=greeting, blocks=blocks, kvm=accel, **self.context)
        check(sorted(block["device"] for block in blocks) == sorted(DISKS),
              "QMP did not report exactly the two fixture disks")
        for block in blocks:
            inserted = block.get("inserted", {})
            check(inserted.get("drv") == "raw" and inserted.get("ro") is False
                  and not inserted.get("backing_file") and inserted.get("cache") == CACHE
                  and inserted.get("image", {}).get("virtual-size") == DISKS[block["device"]],
                  f"unexpected block format/backing/cache/size for {block['device']}")
        self.command("cont", deadline)


class Guest:
    def __init__(self, log, case, expected):
        self.log = log
        self.case = case
        self.expected = expected
        self.phase = "recover" if expected is not None else "cut"
        self.banner = False
        self.boot_id = None
        self.reopened = False
        self.recovered = False
        self.clean = False

    def observe(self, raw):
        line = raw.decode("utf-8", errors="replace").strip()
        marker = MARKER.search(line)
        if not marker:
            if line.endswith("=== systemd VM native evidence ==="):
                self.banner = True
            if self.banner and self.boot_id is None and (match := BOOT_ID.search(line)):
                self.boot_id = match[1]
                check(self.expected is None or self.boot_id != self.expected["boot"],
                      "recovery reused the cut boot ID")
                trace(self.log, "guest_boot_id", case=self.case, phase=self.phase, boot=self.boot_id)
            return None

        kind, payload = marker[1], marker[2]
        check(kind != "SWACTOR_SYSTEMD_VM_FAILED", f"guest controller failed: {line}")
        check(self.boot_id is not None, f"missing independent guest boot ID: {line}")
        if kind == "SWACTOR_D09_CUT":
            case, _, values = (payload or "").partition(" ")
            check(self.phase == "cut" and case == self.case and CUT_TUPLE.fullmatch(values),
                  f"unexpected cut marker: {line}")
            result = dict(zip(TUPLE_KEYS, values.split()))
            check(result["boot"] == self.boot_id, "cut boot ID did not match guest kernel boot ID")
            trace(self.log, "cut_receipt", case=self.case, expected=result, serial=line)
            return result
        check(self.phase == "recover", f"unexpected cut-boot marker: {line}")
        if kind == "SWACTOR_D09_REOPENED":
            check(not self.reopened and not self.recovered, f"unexpected reopened marker: {line}")
            check(payload == f'{self.case} {self.expected["allocation"]}',
                  f"reopened core allocation did not match cut receipt: {line}")
            self.reopened = True
            trace(self.log, "guest_reopened", case=self.case, boot=self.boot_id,
                  allocation=self.expected["allocation"], serial=line)
        elif kind == "SWACTOR_D09_RECOVERED":
            check(payload == self.case and self.reopened and not self.recovered,
                  f"unexpected recovery marker: {line}")
            self.recovered = True
            trace(self.log, "guest_recovered", case=self.case, boot=self.boot_id, serial=line)
        else:
            check(payload is None and self.recovered and not self.clean, f"unexpected teardown marker: {line}")
            self.clean = True
            trace(self.log, "guest_teardown_ok", case=self.case, boot=self.boot_id, serial=line)
        return None


def observe_boot(proc, serial, monitor, guest, deadline):
    pending = bytearray()
    with selectors.DefaultSelector() as selector:
        selector.register(proc.stdout, selectors.EVENT_READ, "serial")
        selector.register(monitor.sock, selectors.EVENT_READ, "qmp")
        while selector.get_map():
            for key, _ in selector.select(wait_time(deadline)):
                if key.data == "qmp":
                    messages = monitor.receive()
                    if messages is None:
                        selector.unregister(key.fileobj)
                    else:
                        check(not messages, f"unsolicited QMP replies: {messages}")
                    continue
                chunk = os.read(key.fd, 65536)
                if not chunk:
                    selector.unregister(key.fileobj)
                    continue
                check(serial.write(chunk) == len(chunk), "short serial log write")
                for line in lines(pending, chunk):
                    if (receipt := guest.observe(line)) is not None:
                        return receipt
    while proc.poll() is None:
        time.sleep(wait_time(deadline))
    check_interrupted()
    return None


def emergency_reap(proc, log, context):
    if proc.poll() is None:
        proc.kill()
        status = proc.wait(timeout=5)
        trace(log, "emergency_kill_and_reap", pid=proc.pid, returncode=status, **context)


def boot(run, evidence, kernel, disks, log, case, expected=None):
    guest = Guest(log, case, expected)
    label = f"{case}.{guest.phase}"
    context = dict(case=case, phase=guest.phase)
    cmdline = f"{BOOT_ARGS} swactor_d09_case={case} swactor_d09_phase={guest.phase}"
    if expected is not None:
        cmdline += "".join(f" swactor_d09_{key}={expected[key]}" for key in TUPLE_KEYS)
    command = ["qemu-system-x86_64", "-no-user-config", "-machine", "q35,accel=kvm:tcg",
               "-m", "768M", "-smp", "8,sockets=1,cores=8,threads=1", "-nodefaults", "-no-reboot",
               "-display", "none", "-serial", "stdio", "-monitor", "none", "-nic", "none", "-S",
               "-kernel", str(kernel), "-initrd", "initramfs.cpio.gz", "-append", cmdline]
    deadline = time.monotonic() + BOOT_TIMEOUT
    with contextlib.ExitStack() as files:
        serial = files.enter_context((evidence / f"{label}.serial.log").open("xb", buffering=0))
        stderr = files.enter_context((evidence / f"{label}.qemu.log").open("xb", buffering=0))
        monitor_sock, child_sock = socket.socketpair()
        files.enter_context(monitor_sock)
        files.enter_context(child_sock)
        monitor_sock.settimeout(1)
        with contextlib.ExitStack() as fds:
            passed = [child_sock.fileno()]
            command += ["-chardev", f"socket,id=d09-qmp,fd={passed[0]},server=off",
                        "-mon", "chardev=d09-qmp,mode=control"]
            # Give QEMU only validated writable FDs. The file driver's automatic
            # read-only probe would require a second, read-only FD in each set.
            for number, (name, pinned) in enumerate(disks.pinned.items(), start=1):
                fd = disks.open(fds, name, os.O_RDWR | os.O_DIRECT, pinned)
                passed.append(fd)
                command += ["-add-fd", f"fd={fd},set={number},opaque={name}.raw",
                            "-drive", f"if=none,id={name},file=/dev/fdset/{number},format=raw,"
                                      "auto-read-only=off,cache=none,aio=threads,discard=ignore,detect-zeroes=off",
                            "-device", f"virtio-blk-pci,drive={name},serial=systemd-{name}"]
            trace(log, "boot_start", command=command, disks=disks.records(), **context)
            check_interrupted()
            proc = subprocess.Popen(command, cwd=run, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=stderr, pass_fds=passed, start_new_session=True)
            files.enter_context(proc.stdout)
            files.callback(emergency_reap, proc, log, context)
        child_sock.close()
        trace(log, "qemu_spawned", pid=proc.pid, **context)
        monitor = Monitor(monitor_sock, log, case, guest.phase)
        monitor.start(min(deadline, time.monotonic() + 30))
        receipt = observe_boot(proc, serial, monitor, guest, deadline)
        if receipt is not None:
            check_interrupted()
            check(proc.poll() is None, "cut QEMU exited before SIGKILL")
            sent_ns = time.monotonic_ns()
            os.kill(proc.pid, signal.SIGKILL)
            status = proc.wait(timeout=5)
            trace(log, "cut_signal_exit", pid=proc.pid, sent_monotonic_ns=sent_ns,
                  signal="SIGKILL", returncode=status, **context)
            check(status == -signal.SIGKILL, f"cut QEMU was not killed by SIGKILL: {status}")
            return receipt
        status = proc.returncode
        trace(log, "qemu_exit", returncode=status, shutdown=monitor.shutdown, **context)
        check(expected is not None and guest.recovered and guest.clean and status == 0
              and monitor.shutdown == {"guest": True, "reason": "guest-shutdown"},
              "missing cut receipt or recovery/clean guest poweroff evidence")


def main(args):
    if args == ["--evidence-files"]:
        print("d09/host.jsonl")
        for case in CASES:
            for phase in ("cut", "recover"):
                print(f"d09/{case}.{phase}.serial.log")
                print(f"d09/{case}.{phase}.qemu.log")
        return 0
    check(len(args) == 3, "usage: d09-power-cut.py RUN_DIR DISK_DIR KERNEL")
    for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, interrupt)
    os.umask(0o077)
    with contextlib.ExitStack() as stack:
        run, _ = private_dir(stack, args[0], "swactor-systemd-vm")
        disk_path, disk_fd = private_dir(stack, args[1],
                                        "swactor-systemd-vm" if args[0] == args[1] else "swactor-systemd-disks")
        kernel = Path(args[2]).resolve(strict=True)
        check(kernel.is_file() and stat.S_ISREG((run / "initramfs.cpio.gz").lstat().st_mode),
              "kernel or staged initramfs is not a regular file")
        evidence = run / "d09"
        evidence.mkdir(mode=0o700)
        with (evidence / "host.jsonl").open("xb", buffering=0) as log:
            try:
                disks = Disks(stack, disk_path, disk_fd)
                with open("/proc/self/mountinfo", encoding="utf-8", errors="replace") as mounts:
                    mount = next(line.rstrip() for line in mounts if line.split(" ", 1)[0] == disks.mount)
                host_storage = block_stack(mount.split()[2])
                trace(log, "campaign_start", cases=CASES, host_kernel=list(os.uname()), mountinfo=mount,
                      host_block_stack=host_storage,
                      policy="raw virtio-blk, O_DIRECT, flushes honored by QEMU; host remains powered")
                check(host_storage["local_persistent"],
                      "fixture disks must be on a filesystem backed by identifiable persistent local block storage")
                for index, case in enumerate(CASES):
                    check_interrupted()
                    if index:
                        disks.reset(log, case)
                    trace(log, "case_start", case=case, ext4_uuids=disks.ext4_uuids(), disks=disks.records())
                    expected = boot(run, evidence, kernel, disks, log, case)
                    boot(run, evidence, kernel, disks, log, case, expected)
                    trace(log, "case_pass", case=case, disks=disks.records())
                    print(f"D09 PASS {case}", flush=True)
                check_interrupted()
                trace(log, "campaign_pass", count=len(CASES))
            except (RuntimeError, OSError, ValueError, StopIteration, subprocess.SubprocessError) as error:
                trace(log, "campaign_failure", error=str(error))
                raise RuntimeError(f"{error}; see {evidence}") from error
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except (RuntimeError, OSError) as error:
        print(f"systemd VM D09: {error}", file=sys.stderr)
        sys.exit(128 + interrupted if interrupted else 1)
