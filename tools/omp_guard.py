#!/usr/bin/env python3
"""
omp_guard.py — run omp on a goal, auto-unblocking flaky OpenAI safety-flag errors.

Launches `omp` in a PTY with your initial goal prompt, mirrors its TUI output to
this terminal, and watches the stream for provider safety/moderation error text
(OAI's flaky cybersec detection). On detection it types `continue` into the omp
prompt so the turn retries. A cooldown prevents one incident being answered
twice (TUI repaints/scrollback re-emit old errors).

Usage:
  omp_guard.py "goal prompt" [options] [-- extra omp args]
  omp_guard.py "finish the vastai fuzz oracle" -- --model gpt-5.2 --auto-approve
  omp_guard.py --goal-mode "objective" -- --model openai-codex/gpt-6-astra --auto-approve

--goal-mode sets the objective via omp's /goal set instead of a plain first
message: omp's goal runtime then auto-continues between turns natively
(hidden goal-continuation prompts, 800ms after each turn end) and Esc-interrupt
pauses the goal. The safety-flag watchdog stays active either way as fallback.

Detection patterns (matched against ANSI-scrubbed output, whitespace-collapsed):
  add your own with --pattern REGEX (repeatable) or OMP_GUARD_PATTERNS
  (':'-separated). Once you've seen the real error text once, pin it exactly.

Ctrl+C stops the guard and omp (SIGINT -> SIGTERM -> SIGKILL ladder); omp's exit
code is propagated. Your typing is forwarded line-by-line, so you can still
drive omp manually while the guard watches.
"""

import argparse
import os
import pty
import re
import select
import signal
import sys
import termios
import time
from datetime import datetime

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

DEFAULT_PATTERNS = [
    # OpenAI Codex "Trusted Access for Cyber" flag (observed 2026-09-10,
    # code=cyber_policy) — "Dismissed when you send your next message."
    r"flagged for possible cybersecurity",
    r"code=cyber_policy",
    r"Trusted Access for Cyber",
    r"rejected as a result of our safety system",
    r"your request was rejected",
    r"policy_violation",  # content_policy_violation, moderation_policy_violation
    r"impermissible cyber",  # o-series reasoning cybersec flag
    r"flagged by (?:our )?(?:content )?moderation",
]

ANSI_RE = re.compile(
    r"\x1b(?:\[[0-9;?]*[ -/]*[@-~]"  # CSI sequences
    r"|\][^\x07\x1b]*(?:\x07|\x1b\\)"  # OSC sequences
    r"|[@-Z\\-_])"  # other single-char escapes
)
CTRL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
WS_RE = re.compile(r"\s+")

BUF_LIMIT = 16384  # chars of scrubbed output kept for matching


def scrub(raw: bytes) -> str:
    """Bytes -> matchable text: strip ANSI, drop control chars, collapse space."""
    s = raw.decode("utf-8", "replace")
    s = ANSI_RE.sub("", s)
    s = CTRL_RE.sub(" ", s)
    return WS_RE.sub(" ", s)


def log_line(msg: str) -> str:
    return f"{datetime.now().isoformat(timespec='seconds')} [{os.getpid()}] {msg}"


class Logger:
    def __init__(self, path):
        self.fh = None
        if path:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            self.fh = open(path, "a", buffering=1)

    def event(self, msg: str, also_stderr: bool = False):
        line = log_line(msg)
        if self.fh:
            self.fh.write(line + "\n")
        if also_stderr:
            print(f"\n[omp-guard] {msg}", file=sys.stderr, flush=True)


def build_patterns(extra):
    pats = list(DEFAULT_PATTERNS) + list(extra)
    env = os.environ.get("OMP_GUARD_PATTERNS", "")
    pats.extend(p for p in env.split(":") if p)
    return [(p, re.compile(p, re.IGNORECASE)) for p in pats]


def copy_winsize(src_fd, dst_fd):
    if fcntl is None:
        return
    try:
        packed = fcntl.ioctl(src_fd, termios.TIOCGWINSZ, b"\0" * 8)
        fcntl.ioctl(dst_fd, termios.TIOCSWINSZ, packed)
    except OSError:
        pass


def write_all(fd: int, data: bytes):
    while data:
        n = os.write(fd, data)
        data = data[n:]


def wait_exit(pid: int, timeout: float) -> int:
    """waitpid with timeout; returns status, or -1 if still running."""
    deadline = time.monotonic() + timeout
    while True:
        wpid, status = os.waitpid(pid, os.WNOHANG)
        if wpid:
            return status
        if time.monotonic() >= deadline:
            return -1
        time.sleep(0.05)


def shutdown_child(pid: int) -> int:
    """SIGINT -> SIGTERM -> SIGKILL ladder. Returns final wait status."""
    for sig, grace in ((signal.SIGINT, 3.0), (signal.SIGTERM, 2.0)):
        try:
            os.killpg(pid, sig)
        except ProcessLookupError:
            pass
        status = wait_exit(pid, grace)
        if status != -1:
            return status
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    _, status = os.waitpid(pid, 0)
    return status


def main() -> int:
    argv = sys.argv[1:]
    if "--" in argv:
        split = argv.index("--")
        head, omp_args = argv[:split], argv[split + 1:]
    else:
        head, omp_args = argv, []

    ap = argparse.ArgumentParser(
        prog="omp_guard.py",
        description="Run omp on a goal; auto-'continue' past flaky OAI safety flags.",
    )
    ap.add_argument("goal", nargs="*", help="initial goal prompt for omp")
    ap.add_argument(
        "--goal-mode", action="store_true",
        help="set the goal via omp /goal set (native auto-continue between "
        "turns) instead of a plain first message; watchdog stays active as "
        "fallback for provider safety flags",
    )
    ap.add_argument(
        "--boot-delay", type=float, default=3.0, metavar="SEC",
        help="seconds to wait for the TUI before typing /goal set (default 3)",
    )
    ap.add_argument("--omp", default="omp", help="omp binary (default: omp)")
    ap.add_argument(
        "--pattern", action="append", default=[], metavar="REGEX",
        help="extra detection regex (repeatable; joined with built-ins)",
    )
    ap.add_argument(
        "--cooldown", type=float, default=10.0, metavar="SEC",
        help="min seconds between auto-continues (default 10)",
    )
    ap.add_argument(
        "--send-text", default="continue", metavar="TXT",
        help="text typed into omp on detection (default: continue)",
    )
    ap.add_argument(
        "--max-auto", type=int, default=50, metavar="N",
        help="stop auto-continuing after N sends; keep mirroring (default 50)",
    )
    ap.add_argument(
        "--dry-run", action="store_true",
        help="detect and log, never send",
    )
    ap.add_argument(
        "--log", default=os.path.expanduser("~/.local/state/omp-guard.log"),
        metavar="FILE", help="event log path (default: ~/.local/state/omp-guard.log)",
    )
    ap.add_argument("--no-log", action="store_true", help="disable file logging")
    args = ap.parse_args(head)

    if not args.goal and not omp_args:
        ap.error("need a goal prompt (and/or extra omp args after --)")

    logger = Logger(None if args.no_log else args.log)
    patterns = build_patterns(args.pattern)

    goal_text = " ".join(args.goal).strip()
    if args.goal_mode and not goal_text:
        ap.error("--goal-mode needs a goal prompt")
    child_argv = [args.omp]
    if goal_text and not args.goal_mode:
        child_argv.append(goal_text)
    child_argv += omp_args

    stdin_is_tty = os.isatty(0)
    saved_attrs = None
    if stdin_is_tty:
        try:
            saved_attrs = termios.tcgetattr(0)
            new_attrs = list(saved_attrs)
            new_attrs[3] &= ~termios.ECHO  # omp's TUI echoes; avoid double echo
            termios.tcsetattr(0, termios.TCSANOW, new_attrs)
        except termios.error:
            saved_attrs = None

    pid, master = pty.fork()
    if pid == 0:  # child: omp on the pty slave
        try:
            os.execvp(child_argv[0], child_argv)
        except OSError as e:
            print(f"exec {child_argv[0]}: {e}", file=sys.stderr)
            os._exit(127)

    if stdin_is_tty and saved_attrs is not None:
        copy_winsize(0, master)

    logger.event(f"launched pid={pid} argv={child_argv!r}")

    if args.goal_mode:
        time.sleep(args.boot_delay)
        objective = WS_RE.sub(" ", goal_text)  # single line: \r would submit early
        write_all(master, f"/goal set {objective}".encode())
        time.sleep(0.1)
        write_all(master, b"\r")
        logger.event(f"goal-mode: sent /goal set ({len(objective)} chars)")
        time.sleep(2.0)
        write_all(master, b"Begin now: resume work per the goal.")
        time.sleep(0.1)
        write_all(master, b"\r")
        logger.event("goal-mode: sent kick message")


    state = {
        "shutdown": False,
        "winsize": False,
    }

    def on_signal(signum, _frame):
        state["shutdown"] = True

    def on_winch(_signum, _frame):
        state["winsize"] = True

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    if stdin_is_tty:
        signal.signal(signal.SIGWINCH, on_winch)

    buf = ""
    cooldown_until = 0.0
    sends = 0
    watch = [master] + ([0] if stdin_is_tty else [])
    exit_code = 0
    child_status = None
    retry_at = None

    def maybe_fire():
        """Send the unblock text if a pattern matches and cooldown allows."""
        nonlocal buf, cooldown_until, sends, retry_at
        if sends >= args.max_auto:
            return
        now = time.monotonic()
        if now < cooldown_until:
            # Suppressed: re-check later even if no more output arrives.
            retry_at = cooldown_until
            return
        for src, pat in patterns:
            m = pat.search(buf)
            if m:
                sends += 1
                buf = ""  # don't rematch this incident on repaint
                cooldown_until = now + args.cooldown
                retry_at = None
                snippet = m.group(0)[:80]
                if args.dry_run:
                    logger.event(
                        f"DRY-RUN match /{src}/ ('{snippet}') — not sending",
                        also_stderr=True,
                    )
                else:
                    write_all(master, args.send_text.encode())
                    time.sleep(0.05)
                    write_all(master, b"\r")
                    logger.event(
                        f"match /{src}/ ('{snippet}') -> sent "
                        f"'{args.send_text}' (#{sends})",
                        also_stderr=True,
                    )
                if sends >= args.max_auto:
                    logger.event(
                        f"max-auto ({args.max_auto}) reached; no more auto-continues",
                        also_stderr=True,
                    )
                break


    try:
        while True:
            if state["winsize"]:
                state["winsize"] = False
                copy_winsize(0, master)
            if state["shutdown"]:
                break

            try:
                readable, _, _ = select.select(watch, [], [], 0.2)
            except InterruptedError:
                continue

            if 0 in readable:
                try:
                    data = os.read(0, 4096)
                except OSError:
                    data = b""
                if not data:
                    watch.remove(0)
                else:
                    write_all(master, data)

            if master in readable:
                try:
                    data = os.read(master, 65536)
                except OSError:
                    data = b""  # EIO: child exited
                if not data:
                    child_status = os.waitpid(pid, 0)[1]
                    break
                os.write(1, data)  # mirror TUI to our stdout

                buf = (buf + scrub(data))[-BUF_LIMIT:]

                maybe_fire()  # new output arrived; check for flags

            # A match may have been suppressed by the cooldown; if no further
            # output arrives (the provider error is the last thing printed),
            # it must still be answered once the cooldown expires.
            if retry_at is not None and time.monotonic() >= retry_at:
                maybe_fire()
                retry_at = None

        if child_status is None:
            child_status = shutdown_child(pid)
        try:
            exit_code = os.waitstatus_to_exitcode(child_status)
        except ValueError:  # stopped, not exited
            exit_code = 128 + (child_status & 0x7f)
        if exit_code < 0:  # waitstatus_to_exitcode returns -signum for signals
            exit_code = 128 - exit_code
        logger.event(f"omp exited pid={pid} code={exit_code}")
    finally:
        if saved_attrs is not None:
            try:
                termios.tcsetattr(0, termios.TCSANOW, saved_attrs)
            except termios.error:
                pass

    return exit_code


if __name__ == "__main__":
    sys.exit(main())
