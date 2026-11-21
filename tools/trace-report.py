#!/usr/bin/env python3
"""Turn SWITCHBOARD_TRACE JSONL files into a readable terminal/HTML report.

Schema 2 requires a successful reliable footer and validates referenced client
and operator metrics sidecars. Footer byte totals survive bounded-queue loss;
lossy timelines retain ID-matched write samples but not pause/rate conclusions.
Legacy event-only traces remain readable with explicitly unknown integrity.

For complete bulk traces a pause runs from the previous local write's end to
the next chunk's arrival, excluding local stdout cost from network/remote wait.
Metrics counters are interval deltas; gauges are endpoints and maxima are
lifetime values. Off and Basic never imply measured duration distributions.

Round trips are a separate, narrower measure: one input frame paired with the
next output chunk. They only make sense for request/response traces.

Usage:
    python3 tools/trace-report.py --out /tmp/trace.html trace1.jsonl trace2.jsonl
"""

from __future__ import annotations

import argparse
import html
import json
import math
import statistics
import sys
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path

PALETTE = ["#6ea8fe", "#7bd88f", "#ffb454", "#ff7ab2", "#c792ea", "#4dd0e1", "#f4d35e", "#a0e8af"]
MIB = 1024.0 * 1024.0


@dataclass
class Chunk:
    t_ms: float
    bytes: int
    kind: str
    t_written_ms: float | None = None

    @property
    def write_ms(self) -> float | None:
        if self.t_written_ms is None:
            return None
        return self.t_written_ms - self.t_ms


@dataclass
class Pair:
    index: int
    t_sent_ms: float
    t_recv_ms: float
    bytes_in: int
    kind: str
    wall_sent_ms: float | None = None
    residual_ms: float | None = None

    @property
    def rtt_ms(self) -> float:
        return self.t_recv_ms - self.t_sent_ms


@dataclass
class ProbeSample:
    seq: int
    sent_wall_ms: float
    rtt_ms: float | None
    missed: bool
    incomplete: bool = False


@dataclass
class Trace:
    path: Path
    name: str
    info: dict = field(default_factory=dict)
    direction: str = "down"
    role: str = "session"
    source: str = ""
    expected_out: int | None = None
    expected_in: int | None = None
    pre_sleep_ms: float = 0.0
    post_sleep_ms: float = 0.0
    control_trace: str | None = None
    control_rows: list[dict] = field(default_factory=list)
    control_error: str | None = None
    probe_samples: list[ProbeSample] = field(default_factory=list)
    bench: dict | None = None
    metrics: dict[str, dict] = field(default_factory=dict)
    footer: dict | None = None
    lossy: bool = False
    up_bytes: int = 0
    up_first_ms: float | None = None
    up_last_ms: float | None = None
    up_pauses: list[tuple[float, float, int]] = field(default_factory=list)
    probe_start_wall_ms: float | None = None
    probe_end_wall_ms: float | None = None
    wall_start_ns: int | None = None
    start_event_ms: float = 0.0
    end_ms: float = 0.0
    handshake_ms: float | None = None
    open_ms: float | None = None
    ready_ms: float | None = None
    first_recv_ms: float | None = None
    last_recv_ms: float | None = None
    last_written_ms: float | None = None
    exit_ms: float | None = None
    error_ms: float | None = None
    exit_status: int | None = None
    stdout_bytes: int = 0
    stderr_bytes: int = 0
    stdin_bytes: int = 0
    frames: int = 0
    chunks: list[Chunk] = field(default_factory=list)
    pairs: list[Pair] = field(default_factory=list)
    max_pending: int = 0
    pauses: list[tuple[float, float, int]] = field(default_factory=list)  # t, pause, received before
    chunk_sizes: list[int] = field(default_factory=list)
    write_total_ms: float = 0.0

    @property
    def stream_label(self) -> str:
        return "sent" if self.direction == "up" else "received"

    @property
    def payload_bytes(self) -> int:
        if self.direction == "up":
            return self.stdin_bytes
        return self.stdout_bytes + self.stderr_bytes

    @property
    def payload_ms(self) -> float | None:
        if self.lossy or self.first_recv_ms is None or self.last_recv_ms is None:
            return None
        return self.last_recv_ms - self.first_recv_ms

    @property
    def rate_mib_s(self) -> float | None:
        span = self.payload_ms
        if span is None or span <= 0:
            return None
        return self.payload_bytes / MIB / (span / 1000.0)

    @property
    def chunk_median(self) -> float | None:
        return statistics.median(self.chunk_sizes) if self.chunk_sizes else None

    @property
    def interactive(self) -> bool:
        return self.role != "workload" and bool(self.pairs) and self.max_pending <= 1


def percentile(values: list[float], q: float) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    position = min(len(ordered) - 1, max(0, int(round(q * (len(ordered) - 1)))))
    return ordered[position]


def stats(values: list[float]) -> dict:
    return {
        "n": len(values),
        "min": min(values) if values else float("nan"),
        "p50": percentile(values, 0.50),
        "p95": percentile(values, 0.95),
        "p99": percentile(values, 0.99),
        "max": max(values) if values else float("nan"),
        "mean": statistics.fmean(values) if values else float("nan"),
    }


def delta(later: float | None, earlier: float | None) -> float | None:
    if later is None or earlier is None:
        return None
    return later - earlier


def human_bytes(value: float) -> str:
    if value < 1024:
        return f"{value:.0f} B"
    if value < MIB:
        return f"{value / 1024:.1f} KiB"
    if value < MIB * 1024:
        return f"{value / MIB:.1f} MiB"
    return f"{value / (MIB * 1024):.2f} GiB"


def human_duration(ms: float | None) -> str:
    if ms is None or math.isnan(ms):
        return "-"
    if ms < 1000:
        return f"{ms:.1f} ms"
    if ms < 60_000:
        return f"{ms / 1000:.2f} s"
    return f"{ms / 60_000:.1f} min"


def fmt_ms(ms: float | None) -> str:
    if ms is None or math.isnan(ms):
        return "-"
    if ms < 1000:
        return f"{ms:.1f} ms"
    return f"{ms / 1000:.2f} s"


def fmt_rate(rate: float | None) -> str:
    if rate is None:
        return "-"
    bytes_per_second = rate * MIB
    if bytes_per_second < 1024:
        return f"{bytes_per_second:.0f} B/s"
    if bytes_per_second < MIB:
        return f"{bytes_per_second / 1024:.1f} KiB/s"
    return f"{rate:.1f} MiB/s"


def fmt_value(value: float | None, digits: int = 2) -> str:
    if value is None or math.isnan(value):
        return "-"
    return f"{value:.{digits}f}"


def exit_note(trace: Trace) -> str:
    if trace.error_ms is not None and trace.exit_status is None:
        return "error"
    return "?" if trace.exit_status is None else str(trace.exit_status)


def short_target(target: str) -> str:
    if len(target) == 64 and all(character in "0123456789abcdef" for character in target.lower()):
        return f"member {target[:8]}…"
    return target


def trace_identity(trace: Trace) -> tuple[str, str]:
    target = trace.info.get("target")
    mode = trace.info.get("mode")
    if target and mode:
        return short_target(str(target)), str(mode)
    stem = trace.name
    rest = stem[len("trace-"):] if stem.startswith("trace-") else stem
    parts = rest.split("-", 2)
    if len(parts) == 3 and "-" in parts[2]:
        target, mode = parts[2].rsplit("-", 1)
        return target, mode
    return stem, "?"


def default_trace(traces: list[Trace]) -> Trace:
    sweep_traces = [trace for trace in traces if trace.bench]
    if not sweep_traces:
        return traces[0]
    return max(
        sweep_traces,
        key=lambda trace: (
            int(trace.bench.get("mib") or 0),
            -int(trace.bench.get("repeat") or 1),
        ),
    )


def trace_label(trace: Trace) -> str:
    target, mode = trace_identity(trace)
    label = trace.info.get("label")
    if trace.bench:
        size = float(trace.bench.get("size_bytes") or useful_bytes(trace)) / MIB
        repeat = trace.bench.get("repeat", "?")
        return f"{size:g} MiB · repeat {repeat} · {label or trace.name} · {target} {mode}"
    if label:
        return f"{label} · {target} {mode}"
    rest = trace.name[len("trace-"):] if trace.name.startswith("trace-") else trace.name
    parts = rest.split("-", 2)
    stamp = parts[0][-4:] if parts and parts[0] else ""
    return f"{target} {mode} {stamp}" if stamp else f"{target} {mode}"


def wall_ms(trace: Trace, t_ms: float) -> float | None:
    if trace.wall_start_ns is None:
        return None
    return trace.wall_start_ns / 1e6 + (t_ms - trace.start_event_ms)


def load_probe(path: Path) -> list[ProbeSample]:
    raw = path.read_text()
    lines = raw.splitlines()
    events = []
    partial = False
    for line_number, line in enumerate(lines, 1):
        line = line.strip()
        if not line:
            continue
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError as error:
            if line_number == len(lines) and not raw.endswith("\n"):
                partial = True
                break
            raise SystemExit(f"{path}:{line_number}: invalid JSON: {error}") from error
    if not events:
        raise SystemExit(f"{path}: no events")
    footer = validate_trace(events, path, partial)
    lossy = bool(footer and footer["dropped_events"])
    origin = events[0]["t_ns"]
    wall_start_ns = None
    start_event_ms = 0.0
    sent: dict[int, float] = {}
    recv: dict[int, float] = {}
    missed: set[int] = set()
    for event in events:
        t_ms = (event["t_ns"] - origin) / 1e6
        if event.get("dir") == "meta" and event.get("phase") == "start":
            wall_start_ns = event.get("wall_ns")
            start_event_ms = t_ms
        elif event.get("dir") == "probe" and event.get("seq") is not None:
            seq = int(event["seq"])
            if event.get("phase") == "sent":
                sent[seq] = t_ms
            elif event.get("phase") == "recv":
                recv[seq] = t_ms
            elif event.get("phase") == "missed":
                missed.add(seq)
    if wall_start_ns is None:
        raise SystemExit(f"{path}: probe trace has no meta/start wall_ns")
    samples = []
    for seq, sent_ms in sorted(sent.items()):
        sent_wall = wall_start_ns / 1e6 + (sent_ms - start_event_ms)
        rtt = (recv[seq] - sent_ms) if seq in recv else None
        samples.append(
            ProbeSample(
                seq=seq,
                sent_wall_ms=sent_wall,
                rtt_ms=rtt,
                missed=seq in missed or (rtt is None and not lossy),
                incomplete=lossy,
            )
        )
    if lossy and not samples:
        raise SystemExit(f"{path}: probe event loss left no observable sent sequences")
    return samples


def control_rows(samples: list[ProbeSample], trace: Trace) -> list[dict]:
    if trace.probe_start_wall_ms is None or trace.probe_end_wall_ms is None:
        return []
    windows = {
        "before": [],
        "during": [],
        "after": [],
    }
    for sample in samples:
        if sample.sent_wall_ms < trace.probe_start_wall_ms:
            windows["before"].append(sample)
        elif sample.sent_wall_ms > trace.probe_end_wall_ms:
            windows["after"].append(sample)
        else:
            windows["during"].append(sample)
    rows = []
    for name, entries in windows.items():
        rtts = [entry.rtt_ms for entry in entries if entry.rtt_ms is not None]
        summary = stats(rtts)
        rows.append(
            {
                "window": name,
                "n": len(rtts),
                "p50": summary["p50"],
                "p99": summary["p99"],
                "max": summary["max"],
                "missed": sum(1 for entry in entries if entry.missed),
            }
        )
    return rows


def validate_trace(events: list[dict], path: Path, partial: bool = False) -> dict | None:
    header = events[0]
    version = header.get("schema_version")
    if version is None:
        return None
    try:
        if version != 2 or header.get("dir") != "meta" or header.get("phase") != "start":
            raise ValueError("unsupported trace header")
        footer = events[-1]
        if partial or len(events) < 3 or footer.get("phase") != "finish" or footer.get("dir") != "meta":
            raise ValueError("missing final trace footer")
        if footer["schema_version"] != 2 or footer["outcome"] not in {"success", "detached"} or footer["status"] != 0:
            raise ValueError("unsuccessful trace footer")
        for key in ("stdin_bytes", "stdout_bytes", "stderr_bytes", "attempted_events",
                    "written_events", "dropped_events", "queue_capacity", "queue_high_water", "elapsed_ns"):
            nonnegative(footer[key], key)
        if footer["attempted_events"] != footer["written_events"] + footer["dropped_events"]:
            raise ValueError("event accounting mismatch")
        if footer["written_events"] != len(events) - 2:
            raise ValueError("written event count mismatch")
        if not footer["queue_capacity"] or footer["queue_high_water"] > footer["queue_capacity"]:
            raise ValueError("invalid queue pressure")
        if footer["t_ns"] != footer["elapsed_ns"] or header["t_ns"] != 0:
            raise ValueError("invalid trace elapsed window")
        identities = set()
        chunks = set()
        for event in events[1:-1]:
            identity = nonnegative(event["event_id"], "event_id")
            if identity in identities:
                raise ValueError("duplicate event ID")
            identities.add(identity)
            timestamp = nonnegative(event["t_ns"], "t_ns")
            nonnegative(event["bytes"], "bytes")
            if timestamp > footer["elapsed_ns"] or event.get("phase") in {"start", "finish"}:
                raise ValueError("invalid event window or duplicate metadata")
            if event.get("dir") == "out" and event.get("phase") in {"recv", "written"}:
                chunk = nonnegative(event["chunk_id"], "chunk_id")
                key = (event.get("kind", "stdout"), event["phase"], chunk)
                if key in chunks:
                    raise ValueError("duplicate stream chunk ID")
                chunks.add(key)
        return footer
    except (ValueError, KeyError, TypeError) as error:
        raise SystemExit(f"{path}: invalid trace integrity: {error}") from error


def load_trace(path: Path) -> Trace:
    raw = path.read_text()
    lines = raw.splitlines()
    events = []
    partial = False
    for line_number, line in enumerate(lines, 1):
        line = line.strip()
        if not line:
            continue
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError as error:
            # A concurrent run may be appending its last line right now.
            if line_number == len(lines) and not raw.endswith("\n"):
                partial = True
                break
            raise SystemExit(f"{path}:{line_number}: invalid JSON: {error}") from error
    if not events:
        raise SystemExit(f"{path}: no events")

    origin = events[0]["t_ns"]
    trace = Trace(path=path, name=path.stem)
    trace.footer = validate_trace(events, path, partial)
    trace.lossy = bool(trace.footer and trace.footer["dropped_events"])
    header = events[0]
    if trace.footer:
        events = [header, *sorted(events[1:-1], key=lambda event: event["t_ns"]), events[-1]]
    references = [header.get(f"{role}_metrics") for role in ("client", "operator")]
    if any(references):
        if not trace.footer or not all(references) or not header.get("run_id"):
            raise SystemExit(f"{path}: incomplete metrics references")
        for role, reference in zip(("client", "operator"), references):
            relative = Path(reference)
            if relative.is_absolute() or ".." in relative.parts:
                raise SystemExit(f"{path}: metrics sidecar must be a relative bundle path")
            trace.metrics[role] = load_metrics(path.parent / relative, role, header)
        if trace.metrics["client"]["build"] != trace.metrics["operator"]["build"]:
            raise SystemExit(f"{path}: client/operator build identity mismatch")
    pending_sent: deque = deque()
    unwritten: dict[str, deque] = {"stdout": deque(), "stderr": deque()}
    chunks_by_id: dict[tuple[str, int], Chunk] = {}
    sent_chunks: list[Chunk] = []

    for event in events:
        t_ms = (event["t_ns"] - origin) / 1e6
        direction = event.get("dir")
        phase = event.get("phase")
        kind = event.get("kind", "stdout")
        size = event.get("bytes", 0)

        if direction == "meta" and phase == "start" and event.get("wall_ns") is not None:
            trace.wall_start_ns = int(event["wall_ns"])
            trace.start_event_ms = t_ms
            if event.get("info"):
                try:
                    trace.info = json.loads(event["info"])
                except json.JSONDecodeError:
                    trace.info = {}
                trace.direction = str(trace.info.get("direction", "down"))
                if trace.direction not in {"down", "up", "both"}:
                    trace.direction = "down"
                trace.role = str(trace.info.get("role", "session"))
                trace.source = str(trace.info.get("source", ""))
                trace.expected_out = trace.info.get("expected_out")
                trace.expected_in = trace.info.get("expected_in")
                trace.pre_sleep_ms = float(trace.info.get("pre_sleep_ms") or 0.0)
                trace.post_sleep_ms = float(trace.info.get("post_sleep_ms") or 0.0)
                control = trace.info.get("control_trace")
                trace.control_trace = str(control) if control else None
                sweep = trace.info.get("sweep")
                trace.bench = (
                    {key: sweep[key] for key in ("group", "mib", "size_bytes", "repeat", "repeats", "order")
                     if key in sweep} if isinstance(sweep, dict) else None
                )
        elif direction == "meta" and phase == "handshake":
            trace.handshake_ms = t_ms
        elif direction == "out" and phase == "open":
            trace.open_ms = t_ms
        elif direction == "in" and phase == "ready":
            trace.ready_ms = t_ms
        elif direction == "in" and phase == "sent" and size:
            sent_t = (event["t_ns"] - origin) / 1e6
            trace.stdin_bytes += size
            sent_chunks.append(Chunk(t_ms=sent_t, bytes=size, kind="stdin"))
            pending_sent.append((event, sent_t))
            trace.max_pending = max(trace.max_pending, len(pending_sent))
        elif direction == "out" and phase == "recv":
            chunk = Chunk(t_ms=t_ms, bytes=size, kind=kind)
            trace.chunks.append(chunk)
            if size:
                trace.frames += 1
                trace.chunk_sizes.append(size)
                if kind == "stderr":
                    trace.stderr_bytes += size
                else:
                    trace.stdout_bytes += size
                if trace.footer:
                    chunks_by_id[(kind, event["chunk_id"])] = chunk
                else:
                    unwritten.setdefault(kind, deque()).append(chunk)
                if pending_sent and not trace.lossy:
                    sent_event, sent_t_ms = pending_sent.popleft()
                    pair = Pair(
                        index=len(trace.pairs),
                        t_sent_ms=sent_t_ms,
                        t_recv_ms=t_ms,
                        bytes_in=sent_event.get("bytes", 0),
                        kind=kind,
                        wall_sent_ms=(
                            trace.wall_start_ns / 1e6
                            + (sent_t_ms - trace.start_event_ms)
                            if trace.wall_start_ns is not None
                            else None
                        ),
                    )
                    trace.pairs.append(pair)
        elif direction == "out" and phase == "written":
            if trace.footer:
                chunk = chunks_by_id.pop((kind, event["chunk_id"]), None)
            else:
                queue = unwritten.get(kind)
                chunk = queue.popleft() if queue else None
            if chunk is not None:
                if t_ms < chunk.t_ms or size != chunk.bytes:
                    raise SystemExit(f"{path}: invalid receive/write chunk pair")
                chunk.t_written_ms = t_ms
        elif direction == "out" and phase == "exit":
            trace.exit_ms = t_ms
            if event.get("status") is not None:
                trace.exit_status = int(event["status"])
        elif direction == "out" and phase == "error":
            trace.error_ms = t_ms

    trace.end_ms = (events[-1]["t_ns"] - origin) / 1e6
    down_chunks = [chunk for chunk in trace.chunks if chunk.bytes > 0]
    if down_chunks:
        trace.first_recv_ms = down_chunks[0].t_ms
        trace.last_recv_ms = down_chunks[-1].t_ms
    written_times = [chunk.t_written_ms for chunk in trace.chunks if chunk.t_written_ms is not None]
    if written_times:
        trace.last_written_ms = max(written_times)

    received = 0
    previous: Chunk | None = None
    for chunk in trace.chunks:
        if previous is not None:
            previous_end = (
                previous.t_written_ms if previous.t_written_ms is not None else previous.t_ms
            )
            pause = max(0.0, chunk.t_ms - previous_end)
            trace.pauses.append((chunk.t_ms, pause, received))
        received += chunk.bytes
        previous = chunk
    write_values = [chunk.write_ms for chunk in trace.chunks if chunk.write_ms is not None]
    if write_values:
        trace.write_total_ms = sum(write_values)

    trace.up_bytes = sum(chunk.bytes for chunk in sent_chunks)
    if sent_chunks:
        trace.up_first_ms = sent_chunks[0].t_ms
        trace.up_last_ms = sent_chunks[-1].t_ms
    sent_received = 0
    previous_sent: Chunk | None = None
    for chunk in sent_chunks:
        if previous_sent is not None:
            trace.up_pauses.append(
                (chunk.t_ms, max(0.0, chunk.t_ms - previous_sent.t_ms), sent_received)
            )
        sent_received += chunk.bytes
        previous_sent = chunk

    firsts = []
    lasts = []
    if (
        trace.direction in {"down", "both"}
        and trace.first_recv_ms is not None
        and trace.last_recv_ms is not None
    ):
        firsts.append(trace.first_recv_ms)
        lasts.append(trace.last_recv_ms)
    if trace.direction in {"up", "both"} and sent_chunks:
        firsts.append(sent_chunks[0].t_ms)
        lasts.append(sent_chunks[-1].t_ms)
    if firsts and lasts and trace.wall_start_ns is not None:
        trace.probe_start_wall_ms = trace.wall_start_ns / 1e6 + (
            min(firsts) - trace.start_event_ms
        )
        trace.probe_end_wall_ms = trace.wall_start_ns / 1e6 + (
            max(lasts) - trace.start_event_ms
        )

    if trace.direction == "up" and sent_chunks:
        trace.chunks = sent_chunks
        trace.frames = len(sent_chunks)
        trace.chunk_sizes = [chunk.bytes for chunk in sent_chunks]
        trace.pauses = trace.up_pauses
        trace.first_recv_ms = trace.up_first_ms
        trace.last_recv_ms = trace.up_last_ms
        trace.last_written_ms = None
        trace.write_total_ms = 0.0
    if trace.footer:
        for key in ("stdin_bytes", "stdout_bytes", "stderr_bytes"):
            observed = getattr(trace, key)
            exact = trace.footer[key]
            if observed > exact or (not trace.lossy and observed != exact):
                raise SystemExit(f"{path}: {key} footer disagrees with observed events")
            setattr(trace, key, exact)
        trace.up_bytes = trace.stdin_bytes
        trace.exit_status = trace.footer["status"]
    if trace.lossy:
        trace.pauses = []
        trace.up_pauses = []
        trace.pairs = []
        trace.probe_start_wall_ms = None
        trace.probe_end_wall_ms = None
    return trace


def pauses(trace: Trace, pause_ms: float) -> list[tuple[float, float, int]]:
    if trace.lossy:
        return []
    return sorted(
        (entry for entry in trace.pauses if entry[1] >= pause_ms),
        key=lambda entry: entry[1],
        reverse=True,
    )


def pause_total(trace: Trace, pause_ms: float) -> tuple[int, float]:
    selected = pauses(trace, pause_ms)
    return len(selected), sum(entry[1] for entry in selected)


def paused_fraction(trace: Trace, pause_ms: float) -> float | None:
    _, total = pause_total(trace, pause_ms)
    span = trace.payload_ms
    if span is None or span <= 0:
        return None
    return total / span


def longest_pause(trace: Trace, pause_ms: float) -> tuple[float | None, float | None]:
    selected = pauses(trace, pause_ms)
    if not selected:
        return None, None
    return selected[0][1], selected[0][0]


def flow_rate(trace: Trace, pause_ms: float) -> float | None:
    """Rate over time that is not removed as a pause at this threshold."""
    span = trace.payload_ms
    if span is None or span <= 0:
        return None
    _, paused = pause_total(trace, pause_ms)
    active = span - min(paused, span)
    if active <= 0:
        return None
    return trace.payload_bytes / MIB / (active / 1000.0)


def completion_points(trace: Trace, limit: int = 1200) -> list[list[float]]:
    """Cumulative MiB against seconds since the first payload frame."""
    if trace.first_recv_ms is None:
        return []
    first = trace.first_recv_ms
    received = 0
    points: list[list[float]] = []
    for chunk in trace.chunks:
        if chunk.bytes <= 0:
            continue
        received += chunk.bytes
        points.append([round((chunk.t_ms - first) / 1000.0, 4), round(received / MIB, 5)])
    if len(points) > limit:
        stride = math.ceil(len(points) / limit)
        sampled = points[::stride]
        if sampled[-1] != points[-1]:
            sampled.append(points[-1])
        points = sampled
    return points


def probe_points(trace: Trace) -> list[list[float]]:
    if trace.first_recv_ms is None or not trace.probe_samples:
        return []
    origin = wall_ms(trace, trace.first_recv_ms)
    if origin is None:
        return []
    return [
        [round((sample.sent_wall_ms - origin) / 1000.0, 3), round(sample.rtt_ms, 3)]
        for sample in trace.probe_samples
        if sample.rtt_ms is not None
    ]


def median(values: list[float]) -> float | None:
    usable = [value for value in values if value is not None and not math.isnan(value)]
    return statistics.median(usable) if usable else None


def nonnegative(value, label: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"{label} must be a nonnegative integer")
    return value


def metric_rows(before: dict, after: dict, prefix: str = "") -> list[tuple[str, str]]:
    """Subtract cumulative values, never gauges or lifetime maxima."""
    if not isinstance(before, dict) or not isinstance(after, dict) or before.keys() != after.keys():
        raise ValueError(f"{prefix}: snapshot fields changed")
    rows = []
    for key, end in after.items():
        start = before[key]
        name = f"{prefix}.{key}"
        if key in {"level", "generation", "generation_end", "capture_start_ns",
                   "capture_end_ns", "timing_available", "kind", "worker", "worker_id"}:
            if key in {"kind", "worker", "worker_id"} and start != end:
                raise ValueError(f"{name}: identity changed")
            continue
        if isinstance(end, dict) and "buckets" in end:
            first, last = start["buckets"], end["buckets"]
            if len(first) != 64 or len(last) != 64:
                raise ValueError(f"{name}: histogram requires 64 buckets")
            buckets = [nonnegative(b, name) - nonnegative(a, name) for a, b in zip(first, last)]
            count = nonnegative(end["count"], name) - nonnegative(start["count"], name)
            total = nonnegative(end["sum_ns"], name) - nonnegative(start["sum_ns"], name)
            if min([count, total, *buckets]) < 0:
                raise ValueError(f"{name}: histogram counter decreased")
            if not count:
                rows.append((name, "no samples (Detailed)"))
                continue
            bounds = []
            for quantile in (0.50, 0.95, 0.99):
                target = max(1, math.ceil(sum(buckets) * quantile))
                accumulated = 0
                bound = "unbounded"
                for index, value in enumerate(buckets):
                    accumulated += value
                    if accumulated >= target:
                        bound = "unbounded" if index == 63 else f"≤{1 << index} ns"
                        break
                bounds.append(f"p{round(quantile * 100)} {bound}")
            rows.append((name, f"{count} samples · sum {total} ns · " + " · ".join(bounds)))
        elif isinstance(end, dict):
            rows.extend(metric_rows(start, end, name))
        elif isinstance(end, list):
            if not isinstance(start, list) or len(start) != len(end):
                raise ValueError(f"{name}: snapshot membership changed")
            if all(isinstance(entry, dict) for entry in end):
                for index, (a, b) in enumerate(zip(start, end)):
                    identity = b.get("kind", b.get("worker_id", b.get("worker", index)))
                    rows.extend(metric_rows(a, b, f"{name}[{identity}]"))
            else:
                for a, b in zip(start, end):
                    if nonnegative(b, name) < nonnegative(a, name):
                        raise ValueError(f"{name}: counter decreased")
        elif type(end) is int:
            a, b = nonnegative(start, name), nonnegative(end, name)
            if key in {"active", "num_workers"}:
                rows.append((name, f"{a} → {b} (endpoint gauge)"))
            elif "max" in key or key.startswith("peak_"):
                if b < a:
                    raise ValueError(f"{name}: lifetime maximum decreased")
                rows.append((name, f"{a} → {b} (lifetime maximum, not window maximum)"))
            elif "mean" in key or "p95" in key:
                continue
            else:
                if b < a:
                    raise ValueError(f"{name}: counter decreased")
                rows.append((name, str(b - a)))
        elif start != end:
            raise ValueError(f"{name}: instrumentation changed")
    return rows


def load_metrics(path: Path, role: str, header: dict) -> dict:
    try:
        data = json.loads(path.read_text())
        if data["schema_version"] != 1 or data["role"] != role or data["run_id"] != header["run_id"]:
            raise ValueError("schema version, role or run ID mismatch")
        identity = data["process"]
        if nonnegative(identity["pid"], "pid") == 0 or not isinstance(identity["instance_id"], str) or not identity["instance_id"]:
            raise ValueError("invalid process identity")
        if not data["build"] or (header.get("build") is not None and data["build"] != header["build"]):
            raise ValueError("build identity mismatch")
        levels = data["metrics"]
        for key in ("requested", "previous", "effective"):
            if levels[key] not in {"off", "basic", "detailed"}:
                raise ValueError(f"invalid metrics {key}")
        level = levels["effective"]
        if levels["request_origin"] not in {"default", "explicit"} or level != levels["requested"]:
            raise ValueError("invalid requested/effective metrics level")
        if header[f"{role}_metrics_level"] != level:
            raise ValueError("header metrics level mismatch")
        before, after = data["before"], data["after"]
        for snapshot in (before, after):
            if not isinstance(snapshot["engine"], dict) or not isinstance(snapshot["runtime"], dict):
                raise ValueError("engine/runtime snapshot must be an object")
            start = nonnegative(snapshot["capture_start_ns"], "capture_start_ns")
            end = nonnegative(snapshot["capture_end_ns"], "capture_end_ns")
            nonnegative(snapshot["wall_ns"], "wall_ns")
            generation = nonnegative(snapshot["metrics_generation"], "metrics_generation")
            if start > end:
                raise ValueError("capture timestamps out of order")
            runtime = snapshot["runtime"]
            if runtime and (runtime.get("generation", generation) != generation
                            or runtime.get("generation_end", generation) != generation):
                raise ValueError("generation changed during capture")
        elapsed = after["capture_start_ns"] - before["capture_start_ns"]
        if elapsed <= 0 or before["capture_end_ns"] > after["capture_start_ns"]:
            raise ValueError("measurement interval is not monotonic")
        if before["metrics_generation"] != after["metrics_generation"]:
            raise ValueError("metrics generation changed across interval")
        capabilities = data["capabilities"]
        for key in ("process_cpu", "rss", "threads", "runqueue", "backend"):
            if type(capabilities[key]) is not bool:
                raise ValueError(f"invalid capability {key}")
        if not isinstance(capabilities["limitations"], list) or any(
            not isinstance(item, str) for item in capabilities["limitations"]
        ):
            raise ValueError("invalid capability limitations")
        rows = [("sample interval", f"{elapsed / 1e6:.3f} ms")]
        first, last = before["process"], after["process"]
        if capabilities["process_cpu"]:
            cpu = 0
            for key in ("cpu_user_ns", "cpu_system_ns"):
                change = nonnegative(last[key], key) - nonnegative(first[key], key)
                if change < 0:
                    raise ValueError(f"{key}: counter decreased")
                cpu += change
            rows.append(("process CPU", f"{100 * cpu / elapsed:.2f}% (all threads)"))
        for capability, key, label in (("rss", "rss_bytes", "RSS"), ("threads", "threads", "threads")):
            if capabilities[capability]:
                a, b = nonnegative(first[key], key), nonnegative(last[key], key)
                text = f"{human_bytes(a)} → {human_bytes(b)}" if key == "rss_bytes" else f"{a} → {b}"
                rows.append((label, text + " (endpoint gauges, not peaks)"))
        if capabilities["runqueue"]:
            change = nonnegative(last["runqueue_ns"], "runqueue_ns") - nonnegative(first["runqueue_ns"], "runqueue_ns")
            if change < 0:
                raise ValueError("runqueue counter decreased")
            rows.append(("runqueue", f"{1000 * change / elapsed:.2f} ms/s"))
        if level != "off":
            rows.extend(metric_rows(before["engine"], after["engine"], "engine"))
            rows.extend(metric_rows(before["runtime"], after["runtime"], "runtime"))
        if capabilities["backend"]:
            rows.append(("backend endpoint snapshot (independent instrumentation, not interval deltas)",
                         json.dumps(after["backend"], sort_keys=True)))
        data["rows"] = rows
        data["path"] = str(path)
        return data
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        raise SystemExit(f"{path}: invalid {role} metrics sidecar: {error}") from error


def useful_bytes(trace: Trace) -> int:
    """Dominant-direction bytes for bidirectional work: count an echo once."""
    output = trace.stdout_bytes + trace.stderr_bytes
    return (trace.stdin_bytes if trace.direction == "up" else
            max(trace.stdin_bytes, output) if trace.direction == "both" else output)


def resource_summary(trace: Trace, role: str) -> dict | None:
    data = trace.metrics.get(role)
    if data is None:
        return None
    before, after = data["before"], data["after"]
    elapsed = after["capture_start_ns"] - before["capture_start_ns"]
    first, last = before["process"], after["process"]
    capabilities = data["capabilities"]
    cpu = (sum(last[key] - first[key] for key in ("cpu_user_ns", "cpu_system_ns"))
           if capabilities["process_cpu"] else None)
    a = first["rss_bytes"] if capabilities["rss"] else None
    b = last["rss_bytes"] if capabilities["rss"] else None
    mib = useful_bytes(trace) / MIB
    return {
        "interval_ms": elapsed / 1e6,
        "cpu_ms": cpu / 1e6 if cpu is not None else None,
        "cpu_ms_per_mib": cpu / 1e6 / mib if cpu is not None and mib else None,
        "cpu_percent": 100 * cpu / elapsed if cpu is not None else None,
        "rss_before": a, "rss_after": b,
        "rss_delta": b - a if a is not None and b is not None else None,
    }


def histogram_delta(before: dict, after: dict) -> dict:
    result = {}
    for snapshot in (before, after):
        buckets = snapshot["buckets"]
        if len(buckets) != 64:
            raise ValueError("histogram requires 64 compatible buckets")
        if sum(nonnegative(value, "bucket") for value in buckets) != nonnegative(snapshot["count"], "count"):
            raise ValueError("histogram count disagrees with buckets")
    for key in ("count", "sum_ns"):
        result[key] = nonnegative(after[key], key) - nonnegative(before[key], key)
    result["buckets"] = [b - a for a, b in zip(before["buckets"], after["buckets"])]
    if min(result["count"], result["sum_ns"], *result["buckets"]) < 0:
        raise ValueError("histogram counter decreased")
    return result


def pool_histograms(histograms: list[dict]) -> dict | None:
    if not histograms:
        return None
    pooled = {"buckets": [0] * 64, "count": 0, "sum_ns": 0}
    empty = {"buckets": [0] * 64, "count": 0, "sum_ns": 0}
    for histogram in histograms:
        histogram_delta(empty, histogram)
        pooled["buckets"] = [a + b for a, b in zip(pooled["buckets"], histogram["buckets"])]
        pooled["count"] += histogram["count"]
        pooled["sum_ns"] += histogram["sum_ns"]
    return pooled


def histogram_percentiles(histogram: dict) -> dict:
    result = {}
    for percentile_value in (5, 25, 50, 75, 95, 99):
        bound = None
        if histogram["count"]:
            rank = max(1, (histogram["count"] * percentile_value + 99) // 100)
            cumulative = 0
            for index, count in enumerate(histogram["buckets"]):
                cumulative += count
                if cumulative >= rank:
                    bound = {"low_ns": 0 if index == 0 else (1 << (index - 1)) + 1,
                             "high_ns": None if index == 63 else 1 << index}
                    break
        result[f"p{percentile_value}"] = bound
    return result


def aggregate_values(values: list, denominators: list | None = None) -> dict:
    if denominators is not None:
        values = [value / denominator if value is not None and denominator else None
                  for value, denominator in zip(values, denominators)]
    usable = [value for value in values if value is not None and math.isfinite(value)]
    return {"median": median(usable), "min": min(usable) if usable else None,
            "max": max(usable) if usable else None, "n": len(usable)}


def loss_summary(trace: Trace) -> dict | None:
    if trace.footer is None:
        return None
    footer = trace.footer
    attempted = footer["attempted_events"]
    return {"attempted": attempted, "dropped": footer["dropped_events"],
            "percent": 100 * footer["dropped_events"] / attempted if attempted else None,
            "high_water": footer["queue_high_water"], "capacity": footer["queue_capacity"]}


def work_metrics(trace: Trace, role: str) -> dict:
    data = trace.metrics.get(role)
    result = {"level": data["metrics"]["effective"] if data else "unavailable",
              "activity": {}, "execution": {}, "delays": {}, "pending": {}, "diagnostics": {}}
    if data is None or result["level"] == "off":
        return result
    before, after = data["before"], data["after"]
    detailed = (result["level"] == "detailed" and
                all(snapshot["engine"].get("timing_available", True) for snapshot in (before, after)))

    def change(a, b, key):
        return b[key] - a[key] if key in a and key in b else None

    def counter(a, b, key, label, family="activity"):
        value = change(a, b, key)
        if value is not None:
            result[family][label] = value

    def timing(a, b, key, label, family="delays"):
        if detailed and key in a and key in b:
            result[family][label] = histogram_delta(a[key], b[key])

    engines = before["engine"], after["engine"]
    first_tasks = {row["kind"]: row for row in engines[0].get("tasks", [])}
    for task in engines[1].get("tasks", []):
        kind = task["kind"]
        first = first_tasks.get(kind, {})
        for key, label in (("spawned", "created"), ("completed", "completed")):
            counter(first, task, key, f"Tasks / {kind} / {label}")
        for key in ("cancelled", "polls"):
            counter(first, task, key, f"Tasks / {kind} / {key}", "diagnostics")
        if detailed:
            value = change(first, task, "run_ns")
            if value is not None:
                result["execution"][kind] = value / 1e6
        timing(first, task, "wait_histogram", f"Task first-poll / {kind}")
        timing(first, task, "pending_histogram", kind, "pending")
    for section, family, keys in (("blocking", "Blocking", ("submitted", "completed")),
                                  ("timer", "Timers", ("armed", "fired", "cancelled"))):
        a, b = engines[0].get(section, {}), engines[1].get(section, {})
        for key in keys:
            counter(a, b, key, f"{family} / {key}")
    a, b = engines[0].get("blocking", {}), engines[1].get("blocking", {})
    timing(a, b, "queue_histogram", "Blocking queue")
    value = change(a, b, "run_ns")
    if detailed and value is not None:
        result["execution"]["Blocking run"] = value / 1e6
    timing(engines[0].get("timer", {}), engines[1].get("timer", {}),
           "lateness_histogram", "Timer lateness")

    def summed(section_a, section_b, key):
        if not section_a or len(section_a) != len(section_b):
            return None
        changes = [change(a, b, key) for a, b in zip(section_a, section_b)]
        return sum(changes) if all(value is not None for value in changes) else None

    for key, label in (("busy_polls", "busy polls"), ("idle_polls", "idle polls")):
        value = summed(engines[0].get("core", []), engines[1].get("core", []), key)
        if value is not None:
            result["activity"][f"Runtime / {label}"] = value
    workers_a, workers_b = before["runtime"].get("workers", []), after["runtime"].get("workers", [])
    value = summed(workers_a, workers_b, "messages_processed")
    if value is not None:
        result["activity"]["Runtime / messages processed"] = value
    value = summed(workers_a, workers_b, "tick_ns_sum")
    if (result["level"] == "detailed" and before["runtime"].get("timing_available", True)
            and after["runtime"].get("timing_available", True) and value is not None):
        result["execution"]["Runtime tick"] = value / 1e6
    for key in ("local_sends", "inbox_sends", "ticks", "busy_ticks", "panics", "stops"):
        value = summed(workers_a, workers_b, key)
        if value is not None:
            result["diagnostics"][f"Runtime / {key.replace('_', ' ')}"] = value
    return result


def phase_segments(trace: Trace) -> list[dict]:
    segments = []

    def add(label, start, end, lane="session"):
        if start is not None and end is not None and end >= start:
            segments.append({"label": label, "start_ms": start, "end_ms": end, "lane": lane})

    if not trace.lossy:
        add("Connect + handshake", 0, trace.handshake_ms)
        add("Request", trace.handshake_ms, trace.open_ms)
        add("Readiness", trace.open_ms, trace.ready_ms)
        add("First send" if trace.direction == "up" else "First byte",
            0 if trace.direction == "up" else trace.ready_ms, trace.first_recv_ms)
        add("Send window" if trace.direction == "up" else "Payload",
            trace.first_recv_ms, trace.last_recv_ms)
        tail = trace.last_written_ms if trace.last_written_ms is not None else trace.last_recv_ms
        add("Exit", tail, trace.exit_ms)
    for chunk in trace.chunks:
        add("Local write", chunk.t_ms, chunk.t_written_ms, "writes")
    return segments


DENOMINATOR_NOTE = ("Per MiB uses measured useful bytes: download stdout + stderr; upload stdin; "
                    "bidirectional max(stdin, stdout + stderr), counting an echo once, not both directions.")
RESOURCE_NOTE = ("100% CPU = one occupied core; utilization may exceed 100%. Each process uses its own "
                 "snapshot interval, including setup, not just payload. RSS is before → after (change), "
                 "not peak or allocations. Process CPU includes diagnostic OS threads; engine aggregates "
                 "exclude diagnostic workers. Operator cost includes unrelated concurrent activity and "
                 "probe traffic; probe child resources are not captured. Averages can hide a saturated "
                 "thread and do not establish saturation or causality.")


def quality_lines(trace: Trace) -> list[str]:
    probe_quality = (
        ["Control probe event loss: only sequence-matched RTT samples and explicitly observed misses; "
         "missing receive records are not counted as network misses."]
        if any(sample.incomplete for sample in trace.probe_samples) else []
    )
    if trace.footer is None:
        return probe_quality + ["Legacy integrity unknown; event-derived totals.",
                "Tracing incurs clock/CPU overhead; no claim of unperturbed measurement."]
    footer = trace.footer
    return probe_quality + [
        f"Trace integrity: {footer['written_events']} written / {footer['attempted_events']} attempted; "
        f"{footer['dropped_events']} dropped; queue high-water {footer['queue_high_water']}/{footer['queue_capacity']}.",
        "Exact byte totals are independent of event admission. "
        + ("Observed-event charts incomplete; pause, throughput and residual conclusions suppressed."
           if trace.lossy else "Complete event timeline."),
        "Tracing incurs clock/queue/CPU overhead even with zero loss.",
    ]


def metrics_lines(trace: Trace) -> list[str]:
    lines = []
    for role in ("client", "operator"):
        resource = resource_summary(trace, role)
        if resource is not None:
            rss = ("unavailable" if resource["rss_before"] is None else
                   f'{human_bytes(resource["rss_before"])} → {human_bytes(resource["rss_after"])} '
                   f'({resource["rss_delta"] / MIB:+.2f} MiB)')
            lines.append(f'{role}: CPU {fmt_value(resource["cpu_ms"])} ms · '
                         f'{fmt_value(resource["cpu_ms_per_mib"])} ms/MiB · '
                         f'{fmt_value(resource["cpu_percent"])}% · RSS {rss}')
    return lines or ["Process resources unavailable (no referenced sidecars)."]


def resource_table(traces: list[Trace]) -> str:
    rows = []
    for trace in traces:
        for role in ("client", "operator"):
            resource = resource_summary(trace, role)
            if resource is None:
                continue
            rss = ("unavailable" if resource["rss_before"] is None else
                   f'{human_bytes(resource["rss_before"])} → {human_bytes(resource["rss_after"])} '
                   f'({resource["rss_delta"] / MIB:+.2f} MiB)')
            rows.append(f'<tr><td>{html.escape(trace_label(trace))}</td><td>{role}</td>'
                        f'<td>{fmt_value(resource["interval_ms"])}</td>'
                        f'<td>{fmt_value(resource["cpu_ms"])}</td>'
                        f'<td>{fmt_value(resource["cpu_ms_per_mib"])}</td>'
                        f'<td>{fmt_value(resource["cpu_percent"])}</td><td>{html.escape(rss)}</td></tr>')
    return ('<h2>Process resource cost</h2><p class="small">' + html.escape(DENOMINATOR_NOTE) +
            '</p><div class="panel scroll"><table><thead><tr><th>Run / repeat</th><th>Process</th>'
            '<th>Interval ms</th><th>CPU ms</th><th>CPU ms/MiB</th><th>CPU %</th>'
            '<th>RSS endpoints (change)</th></tr></thead><tbody>' + "".join(rows) +
            '</tbody></table>' + ('' if rows else '<p>Process resources unavailable.</p>') +
            '</div><p class="small">' + html.escape(RESOURCE_NOTE) + '</p>')


def metadata_html(traces: list[Trace]) -> str:
    rows, loss_rows, diagnostics = [], [], []
    for trace in traces:
        label = html.escape(trace_label(trace))
        for role in ("client", "operator"):
            data = trace.metrics.get(role)
            if data is None:
                rows.append(f"<tr><td>{label}</td><td>{role}</td><td>Unavailable</td><td>No sidecar</td></tr>")
                continue
            levels, capabilities = data["metrics"], data["capabilities"]
            available = ", ".join(key.replace("_", " ") for key in ("process_cpu", "rss", "backend")
                                  if capabilities[key]) or "none"
            unavailable = ", ".join(key.replace("_", " ") for key in ("process_cpu", "rss", "runqueue", "backend")
                                    if not capabilities[key]) or "none"
            rows.append(f"<tr><td>{label}</td><td>{role}</td>"
                        f"<td>{html.escape(levels['effective'])} ({html.escape(levels['request_origin'])}); "
                        f"previous {html.escape(levels['previous'])}</td>"
                        f"<td>Available: {available}; unavailable: {unavailable}</td></tr>")
            if capabilities["limitations"]:
                diagnostics.append(f"<p>{label} / {role}: " +
                                   html.escape("; ".join(capabilities["limitations"])) + "</p>")
        loss = loss_summary(trace)
        if loss is None:
            loss_rows.append(f"<tr><td>{label}</td><td colspan='3'>Legacy integrity unknown</td></tr>")
        else:
            loss_rows.append(f"<tr class='{'bad' if loss['dropped'] else ''}'><td>{label}</td>"
                             f"<td>{loss['dropped']:,} / {loss['attempted']:,}</td>"
                             f"<td>{fmt_value(loss['percent'])}%</td>"
                             f"<td>{'Incomplete timeline' if trace.lossy else 'Complete timeline'}</td></tr>")
            diagnostics.append(f"<p>{label}: event queue high-water {loss['high_water']} / {loss['capacity']}.</p>")
    return (
        '<h2>Trace event loss — each run</h2>' +
        ('<p class="bad">Missing events prevent pause, throughput-shape and residual conclusions for damaged runs. '
         'Observed-event charts are incomplete; only safe matched samples remain. Exact footer bytes and '
         'independent process snapshots remain valid.</p>' if any(trace.lossy for trace in traces) else '') +
        '<div class="panel scroll"><table><thead><tr><th>Run / repeat</th><th>Dropped / attempted</th>'
        '<th>Dropped %</th><th>Timing integrity</th></tr></thead><tbody>' + "".join(loss_rows) +
        '</tbody></table></div><p class="small">Loss percentage uses attempted events, not written events. '
        'Zero loss does not mean zero tracing perturbation: clocks, queues and writer CPU have cost.</p>'
        '<details><summary>Recording metadata and capabilities</summary><div class="panel scroll"><table>'
        '<thead><tr><th>Run / repeat</th><th>Process</th><th>Recording</th><th>Capabilities</th></tr></thead>'
        '<tbody>' + "".join(rows) + '</tbody></table></div><p>Basic has counters without timing distributions; '
        'Off has no engine/runtime interval metrics. No Detailed samples differs from Detailed unavailable.</p>'
        '</details><details><summary>Capture and queue diagnostics</summary>' + "".join(diagnostics) + '</details>')


def phase_timeline(trace: Trace, maximum: float | None = None) -> str:
    segments = phase_segments(trace)
    maximum = max([maximum or trace.end_ms, 1, *(row["end_ms"] for row in segments)])
    left, usable = 165, 775
    body = []
    labels = ["Connect + handshake", "Request", "Readiness", "First send" if trace.direction == "up" else "First byte",
              "Send window" if trace.direction == "up" else "Payload", "Exit", "Local write"]
    for index, label in enumerate(labels):
        body.append(f'<text x="0" y="{39 + index * 24}">{label}</text>')
    for index in range(6):
        x = left + usable * index / 5
        body.append(f'<line x1="{x}" x2="{x}" y1="20" y2="196" class="gridline"/>'
                    f'<text x="{x}" y="216" text-anchor="end">{maximum * index / 5000:.2f}</text>')
    for row in segments:
        index = labels.index(row["label"])
        y = 27 + index * 24
        x = left + usable * row["start_ms"] / maximum
        span = usable * (row["end_ms"] - row["start_ms"]) / maximum
        title = (f'{row["label"]}: {row["start_ms"]:.3f}–{row["end_ms"]:.3f} ms; '
                 f'{row["end_ms"] - row["start_ms"]:.3f} ms' +
                 (' (observed matched sample)' if trace.lossy else ''))
        body.append(f'<rect x="{x:.3f}" y="{y}" width="{max(span, .8):.3f}" height="16" '
                    f'fill="{PALETTE[index]}"><title>{html.escape(title)}</title></rect>')
        if row["lane"] != "writes":
            body.append(f'<text x="{left}" y="{y + 12}" class="duration">'
                        f'{row["end_ms"] - row["start_ms"]:.2f} ms</text>')
    return (f'<div class="panel"><p>{html.escape(trace_label(trace))}</p>'
            '<svg class="timeline" viewBox="0 0 960 240" role="img" aria-label="Chronological phase timeline">'
            + "".join(body) + '<text x="520" y="237">Seconds since client trace start</text></svg>' +
            ('<p class="bad">Incomplete timeline: only matched local writes shown.</p>' if trace.lossy else '') +
            f'<p class="small">Local writes overlap payload; never add their sum as a sequential phase. '
            f'Probe pre-roll {fmt_ms(trace.pre_sleep_ms)} / post-roll {fmt_ms(trace.post_sleep_ms)} '
            'remain in their original phases, outside the payload window. Missing phases are not zero.</p></div>')


def work_groups(traces: list[Trace]) -> list[list[Trace]]:
    groups = {}
    for trace in traces:
        key = (*trace_identity(trace), trace.role, trace.direction, trace.source,
               str((trace.bench or {}).get("group", "")))
        groups.setdefault(key, []).append(trace)
    return list(groups.values())


def work_sizes(traces: list[Trace]) -> list[tuple[float, list[Trace]]]:
    sizes = {}
    for trace in traces:
        size = float((trace.bench or {}).get("size_bytes") or useful_bytes(trace)) / MIB
        sizes.setdefault(size, []).append(trace)
    return sorted(sizes.items())


def activity_keys(works: list[dict], family: str = "activity") -> list[str]:
    return sorted(key for key in {key for work in works for key in work[family]}
                  if not all(work[family].get(key) == 0 for work in works))


def availability(work: dict, family: str) -> str:
    level = work["level"]
    if level == "off":
        return "Unavailable (Off)"
    if level == "unavailable":
        return "Unavailable (no sidecar)"
    if level == "basic" and family not in {"activity", "diagnostics"}:
        return "Unavailable (Basic counters only)"
    return "Unavailable instrumentation"


def activity_table(sizes: list, work: dict, normalized: bool, family: str = "activity") -> str:
    panels = []
    for role in ("client", "operator"):
        keys = activity_keys([work[id(run), role] for _, runs in sizes for run in runs], family)
        rows = []
        for key in keys:
            cells = []
            for _, runs in sizes:
                values = [work[id(run), role][family].get(key) for run in runs]
                denominators = [useful_bytes(run) / MIB for run in runs] if normalized else None
                aggregate = aggregate_values(values, denominators)
                repeats = []
                for index, run in enumerate(runs):
                    value = values[index]
                    if normalized:
                        value = value / denominators[index] if value is not None and denominators[index] else None
                    display = fmt_value(value) if value is not None else availability(work[id(run), role], family)
                    repeats.append(f'<li>{html.escape(trace_label(run))}: {html.escape(display)}</li>')
                cells.append(f'<td><details><summary>{fmt_value(aggregate["median"])} '
                             f'<small>({aggregate["n"]}/{len(runs)})</small></summary><ul>' +
                             "".join(repeats) + '</ul></details></td>')
            rows.append(f'<tr><td>{html.escape(key)}</td>' + "".join(cells) + '</tr>')
        headers = "".join(f'<th>{size:g} MiB</th>' for size, _ in sizes)
        panels.append(f'<h3>{role.capitalize()}</h3><div class="panel scroll"><table><thead>'
                      f'<tr><th>{"Count/MiB" if normalized else "Count"} · median (available runs)</th>{headers}</tr>'
                      '</thead><tbody>' + "".join(rows) + '</tbody></table>' +
                      ('' if rows else '<p>No active measured counters. See recording availability below.</p>') + '</div>')
    return "".join(panels)


def execution_charts(sizes: list, work: dict, normalized: bool) -> str:
    keys = sorted({key for _, runs in sizes for run in runs for role in ("client", "operator")
                   for key, value in work[id(run), role]["execution"].items() if value > 0})
    charts = []
    for key in keys:
        points = {}
        for role in ("client", "operator"):
            points[role] = []
            for size, runs in sizes:
                values = [work[id(run), role]["execution"].get(key) for run in runs]
                value = aggregate_values(values, [useful_bytes(run) / MIB for run in runs] if normalized else None)
                points[role].append((size, value))
        ymax = max((value["max"] for points_for_role in points.values() for _, value in points_for_role
                    if value["max"] is not None), default=1) or 1
        xmin, xmax = sizes[0][0], sizes[-1][0]
        x = lambda size: 60 + 330 * (size - xmin) / (xmax - xmin or 1)
        y = lambda value: 190 - 145 * value / ymax
        body = []
        for index in range(5):
            value = ymax * index / 4
            body.append(f'<line x1="60" x2="405" y1="{y(value)}" y2="{y(value)}" class="gridline"/>'
                        f'<text x="2" y="{y(value) + 4}">{value:.2g}</text>')
        for size, _ in sizes:
            body.append(f'<text x="{x(size)}" y="211" text-anchor="middle">{size:g}</text>')
        for index, (role, points_for_role) in enumerate(points.items()):
            previous = None
            for size, value in points_for_role:
                if value["median"] is None:
                    previous = None
                    continue
                px, py = x(size), y(value["median"])
                color = PALETTE[index]
                if previous is not None:
                    body.append(f'<line x1="{previous[0]}" y1="{previous[1]}" x2="{px}" y2="{py}" stroke="{color}"/>')
                previous = px, py
                title = f'{role}, {size:g} MiB: median {value["median"]:.4g}, range {value["min"]:.4g}–{value["max"]:.4g}; {value["n"]} runs'
                body.append(f'<g stroke="{color}" fill="{color}"><title>{html.escape(title)}</title>'
                            f'<line x1="{px}" x2="{px}" y1="{y(value["min"])}" y2="{y(value["max"])}"/>'
                            f'<line x1="{px-4}" x2="{px+4}" y1="{y(value["min"])}" y2="{y(value["min"])}"/>'
                            f'<line x1="{px-4}" x2="{px+4}" y1="{y(value["max"])}" y2="{y(value["max"])}"/>'
                            f'<circle cx="{px}" cy="{py}" r="3"/></g>')
        unit = "ms/MiB" if normalized else "ms"
        charts.append(f'<div class="panel"><h3>{html.escape(key)}</h3><svg viewBox="0 0 430 245" role="img" '
                      f'aria-label="{html.escape(key)} execution time">'
                      f'<text x="60" y="18">Accumulated execution {unit}</text>' + "".join(body) +
                      '<text x="165" y="238">Payload size (MiB)</text></svg></div>')
    return ('<div class="multiples">' + "".join(charts) + '</div>' if charts else
            '<p>No nonzero Detailed execution samples. Basic/Off or missing timing is unavailable, not zero.</p>')


def delay_chart(rows: list[dict]) -> str:
    finite = [bound["high_ns"] / 1e6 for row in rows if row["histogram"] is not None
              for bound in histogram_percentiles(row["histogram"]).values()
              if bound is not None and bound["high_ns"] is not None]
    maximum = max(finite, default=1) or 1e-6
    left, span = 190, 530
    x = lambda ns: left + span * min(ns / 1e6 / maximum, 1)
    body = []
    for index, row in enumerate(rows):
        y = 24 + 31 * index
        body.append(f'<text x="0" y="{y + 4}">{html.escape(row["label"])}</text>')
        histogram = row["histogram"]
        if histogram is None or not histogram["count"]:
            status = row["status"] if histogram is None else "No Detailed samples (n=0)"
            body.append(f'<text x="{left}" y="{y + 4}">{html.escape(status)}</text>')
            continue
        quantiles = histogram_percentiles(histogram)
        color = PALETTE[0 if row["role"] == "client" else 1]
        coords = {key: (x(bound["high_ns"]) if bound["high_ns"] is not None else left + span)
                  for key, bound in quantiles.items()}
        tooltip = "; ".join(f'{key}: [{bound["low_ns"]}, {bound["high_ns"] if bound["high_ns"] is not None else "unbounded"}] ns'
                            for key, bound in quantiles.items())
        body.append(f'<g stroke="{color}"><title>Bucket-bounded estimates; {html.escape(tooltip)}; '
                    f'n={histogram["count"]}</title>'
                    f'<line x1="{coords["p5"]}" x2="{coords["p95"]}" y1="{y}" y2="{y}"/>'
                    f'<line x1="{coords["p5"]}" x2="{coords["p5"]}" y1="{y-6}" y2="{y+6}"/>'
                    f'<line x1="{coords["p95"]}" x2="{coords["p95"]}" y1="{y-6}" y2="{y+6}"/>'
                    f'<rect x="{coords["p25"]}" y="{y-8}" width="{max(.8,coords["p75"]-coords["p25"])}" '
                    f'height="16" fill="{color}" fill-opacity=".3"/>'
                    f'<line x1="{coords["p50"]}" x2="{coords["p50"]}" y1="{y-10}" y2="{y+10}" stroke-width="2"/>'
                    f'<circle cx="{coords["p99"]}" cy="{y}" r="3" fill="{color}"/></g>')
        unbounded = any(bound["high_ns"] is None for bound in quantiles.values())
        body.append(f'<text x="735" y="{y+4}">n={histogram["count"]:,}'
                    f'{" (small sample)" if histogram["count"] < 20 else ""}'
                    f'{"; unbounded →" if unbounded else ""}</text>')
    bottom = 31 * len(rows) + 20
    for index in range(6):
        px = left + span * index / 5
        body.append(f'<line x1="{px}" x2="{px}" y1="{bottom-4}" y2="{bottom}" class="gridline"/>'
                    f'<text x="{px}" y="{bottom+15}" text-anchor="middle">{maximum * index / 5:.3g}</text>')
    return (f'<svg class="candles" viewBox="0 0 1000 {bottom+42}" role="img" aria-label="Delay percentile ranges">'
            + "".join(body) + f'<text x="380" y="{bottom+37}">Delay (ms; bucket upper bounds)</text></svg>')


def delay_rows(sizes: list, work: dict, key: str, family: str = "delays", repeat: str = "pooled") -> list[dict]:
    rows = []
    for size, runs in sizes:
        selected = [run for index, run in enumerate(runs)
                    if repeat == "pooled" or str((run.bench or {}).get("repeat", index + 1)) == str(repeat)]
        for role in ("client", "operator"):
            histograms = [work[id(run), role][family][key] for run in selected
                          if key in work[id(run), role][family]]
            missing = [availability(work[id(run), role], family) for run in selected
                       if key not in work[id(run), role][family]]
            rows.append({"label": f"{size:g} MiB / {role}", "role": role,
                         "histogram": pool_histograms(histograms),
                         "status": "; ".join(sorted(set(missing))) or "Repeat absent"})
            if missing and histograms:
                rows[-1]["label"] += f" ({len(histograms)}/{len(selected)} available)"
    return rows


def delay_panels(sizes: list, work: dict, family: str = "delays") -> str:
    keys = sorted({key for _, runs in sizes for run in runs for role in ("client", "operator")
                   for key in work[id(run), role][family]})
    if not keys:
        return '<p>Detailed distributions unavailable. Basic records counters only; Off records no interval metrics.</p>'
    repeat_ids = sorted({str((run.bench or {}).get("repeat", index + 1))
                         for _, runs in sizes for index, run in enumerate(runs)})
    panels = []
    for key in keys:
        options = '<option value="pooled">Pooled repeats</option>' + "".join(
            f'<option value="{html.escape(repeat, quote=True)}">Repeat {html.escape(repeat)}</option>' for repeat in repeat_ids)
        panes = []
        for repeat in ["pooled", *repeat_ids]:
            rows = delay_rows(sizes, work, key, family, repeat)
            panes.append(f'<div data-pane="{html.escape(repeat, quote=True)}"'
                         f'{" hidden" if repeat != "pooled" else ""}>{delay_chart(rows)}</div>')
        panels.append(f'<div class="panel view-switch"><h3>{html.escape(key)}</h3>'
                      f'<label>Distribution <select data-switch>{options}</select></label>' + "".join(panes) + '</div>')
    return "".join(panels)


def work_section(traces: list[Trace]) -> str:
    sizes = work_sizes(traces)
    work = {(id(trace), role): work_metrics(trace, role) for trace in traces for role in ("client", "operator")}
    states = sorted({f'{role}: {work[id(trace), role]["level"]}' for trace in traces for role in ("client", "operator")})
    panes = []
    for normalized in (False, True):
        panes.append(f'<div data-pane="{"per-mib" if normalized else "total"}"'
                     f'{" hidden" if normalized else ""}><h2>What activity increased?</h2>' +
                     activity_table(sizes, work, normalized) +
                     '<h2>Where was execution time spent?</h2>' + execution_charts(sizes, work, normalized) +
                     '<details><summary>Additional work counters</summary>' +
                     activity_table(sizes, work, normalized, "diagnostics") + '</details></div>')
    target, mode = trace_identity(traces[0])
    heading = f'{target} / {mode} / {traces[0].direction} / {traces[0].source or traces[0].role}'
    return (f'<section class="work"><h2>Work comparison · {html.escape(heading)}</h2>'
            '<p class="small">' + html.escape(DENOMINATOR_NOTE) + '</p>'
            '<p>Blue: client · green: operator. Counters and execution use median run totals; '
            'execution whiskers show repeat min–max. Expand a counter cell for individual repeats. '
            'All-zero rows are omitted; unavailable values are not zero. Polls are not useful-work counts.</p>'
            '<p class="small">' + html.escape("; ".join(states)) + '</p>'
            '<div class="view-switch"><label>Work units <select data-switch><option value="total">Total</option>'
            '<option value="per-mib">Per MiB</option></select></label>' + "".join(panes) + '</div>'
            '<p class="small">Execution spans are not CPU attribution. Task poll-run, blocking-run and runtime-tick '
            'are separate, overlapping families; never sum them. Missing Detailed timing is unavailable, not zero.</p>'
            '<h2>Where was work delayed?</h2><p>Default: pooled event samples across compatible repeats, by bucket counts, '
            'not averaged percentiles. Box p25–p75, median p50, whiskers p5–p95, separate dot p99. '
            'Positions are bucket-upper-bound estimates; hover for inclusive nanosecond bounds. '
            'The final bucket is unbounded, never an exact latency. Small samples have coarse rank resolution.</p>' +
            delay_panels(sizes, work) +
            '<details><summary>Waiting, not necessarily contention</summary><p>Task pending time may be normal '
            'network/input waiting, not scheduler delay.</p>' + delay_panels(sizes, work, "pending") + '</details></section>')


def collect_sweeps(traces: list[Trace], pause_ms: float) -> list[dict]:
    sweeps = []
    for runs_in_group in work_groups([trace for trace in traces if trace.bench]):
        first = runs_in_group[0]
        group = str(first.bench.get("group") or "sweep")
        direction, source = first.direction, first.source
        sizes: dict[tuple[int, int], list[Trace]] = {}
        for trace in runs_in_group:
            bench = trace.bench or {}
            key = (int(bench.get("mib") or 0), int(bench.get("size_bytes") or trace.payload_bytes))
            sizes.setdefault(key, []).append(trace)
        rows = []
        for (mib, size_bytes), runs in sorted(sizes.items()):
            completion = [run.payload_ms for run in runs if run.payload_ms is not None]
            rows.append({
                "mib": mib,
                "bytes": size_bytes,
                "runs": len(runs),
                "completion_p50": median(completion),
                "completion_min": min(completion) if completion else None,
                "completion_max": max(completion) if completion else None,
                "wall_rate": median([run.rate_mib_s for run in runs]),
                "flow_rate": median([flow_rate(run, pause_ms) for run in runs]),
                "paused": median([paused_fraction(run, pause_ms) for run in runs]),
            })
        sweeps.append({
            "group": group, "direction": direction, "source": source, "rows": rows,
            "run_paths": [str(run.path) for run in runs_in_group],
            "sizes": [{"mib": row["mib"], "bytes": row["bytes"], "label": f"{row['mib']} MiB"}
                      for row in rows],
        })
    return sweeps


def sensitivity_rows(trace: Trace, pause_ms: float) -> list[tuple[float, int, float]]:
    rows = []
    for threshold in sorted({pause_ms, 100.0, 500.0, 1000.0}):
        if threshold < pause_ms:
            continue
        count, total = pause_total(trace, threshold)
        if count or threshold == pause_ms:
            rows.append((threshold, count, total))
    return rows


def bucket_rates(trace: Trace, bucket_s: float) -> list[tuple[float, float]]:
    if trace.lossy:
        return []
    if not trace.chunks or trace.first_recv_ms is None or trace.last_recv_ms is None:
        return []
    if bucket_s <= 0:
        return []
    first = trace.first_recv_ms
    span_s = (trace.last_recv_ms - first) / 1000.0
    if span_s <= 0:
        return []
    count = max(1, math.ceil(span_s / bucket_s))
    sums = [0] * count
    for chunk in trace.chunks:
        index = int(((chunk.t_ms - first) / 1000.0) // bucket_s)
        if index >= len(sums):
            index = len(sums) - 1
        if index >= 0:
            sums[index] += chunk.bytes
    rates = []
    for index, value in enumerate(sums):
        start = index * bucket_s
        duration = min(bucket_s, span_s - start)
        if duration <= 0:
            duration = bucket_s
        rates.append((start, value / duration / MIB))
    return rates


def choose_bucket_s(traces: list[Trace]) -> float:
    longest = max((trace.payload_ms or 0.0 for trace in traces), default=0.0) / 1000.0
    if longest < 0.5:
        return 0.01
    if longest < 2.0:
        return 0.05
    if longest < 10.0:
        return 0.25
    return 1.0


def half_rates(trace: Trace) -> tuple[float, float] | None:
    span = trace.payload_ms
    if span is None or span < 4000 or trace.first_recv_ms is None or trace.last_recv_ms is None:
        return None
    start = trace.first_recv_ms
    end = trace.last_recv_ms
    middle = (start + end) / 2.0
    early_bytes = sum(chunk.bytes for chunk in trace.chunks if chunk.t_ms <= middle)
    late_bytes = sum(chunk.bytes for chunk in trace.chunks if chunk.t_ms > middle)
    early = early_bytes / MIB / ((middle - start) / 1000.0)
    late = late_bytes / MIB / ((end - middle) / 1000.0)
    if early <= 0 or late <= 0:
        return None
    return early, late


def zero_seconds(trace: Trace) -> int:
    span = trace.payload_ms
    if span is None or span < 5000 or trace.first_recv_ms is None:
        return 0
    buckets = [0] * int(span / 1000.0)
    for chunk in trace.chunks:
        index = int((chunk.t_ms - trace.first_recv_ms) / 1000.0)
        if 0 <= index < len(buckets):
            buckets[index] += chunk.bytes
    return sum(1 for value in buckets if value == 0)


def verdict_lines(trace: Trace, pause_ms: float) -> list[str]:
    if trace.lossy:
        return ["Incomplete observed-event timeline; pause, throughput and residual conclusions suppressed."]
    if trace.interactive:
        probe = stats([pair.rtt_ms for pair in trace.pairs])
        word = "round trip" if probe["n"] == 1 else "round trips"
        return [
            f"{probe['n']} {word} · p50 {fmt_value(probe['p50'])} ms · "
            f"p99 {fmt_value(probe['p99'])} ms"
        ]
    if trace.stdin_bytes and (trace.payload_ms is None or trace.payload_ms <= 0):
        line = f"{human_bytes(trace.stdin_bytes)} in · first output after {fmt_ms(trace.first_recv_ms)}"
        notes = []
        if trace.max_pending > 1:
            notes.append(f"pipelined: up to {trace.max_pending} input frames outstanding")
        return [line] + ([" · ".join(notes)] if notes else [])
    if trace.rate_mib_s is not None:
        count, total = pause_total(trace, pause_ms)
        share = paused_fraction(trace, pause_ms)
        line = fmt_rate(trace.rate_mib_s)
        if share is not None:
            line += f" · {share * 100:.0f}% paused ≥{pause_ms:g} ms"
        longest, _ = longest_pause(trace, pause_ms)
        if longest is not None:
            line += f" · longest {fmt_ms(longest)}"
        notes = []
        rates = half_rates(trace)
        if rates is not None and max(rates) >= 2 * min(rates):
            notes.append(f"first half {rates[0]:.2f} MiB/s, second half {rates[1]:.2f} MiB/s")
        empty = zero_seconds(trace)
        if empty:
            notes.append(f"{empty} full seconds with no data")
        if trace.max_pending > 1:
            notes.append(f"pipelined: up to {trace.max_pending} input frames outstanding")
        return [line] + ([" · ".join(notes)] if notes else [])
    if trace.chunks:
        return [
            f"{trace.frames} output chunk{'s' if trace.frames != 1 else ''} · no payload window",
            f"first output at {fmt_ms(trace.first_recv_ms)}",
        ]
    return ["no output chunks"]


def phases(trace: Trace) -> list[tuple[str, float | None, str]]:
    if trace.lossy:
        return [("observed matched client writes", trace.write_total_ms,
                 "incomplete sample; local, overlaps")]
    up = trace.direction == "up"
    tail_anchor = trace.last_written_ms if trace.last_written_ms is not None else trace.last_recv_ms
    rows = [
        ("client connect + handshake", trace.handshake_ms, ""),
        ("request sent", delta(trace.open_ms, trace.handshake_ms), ""),
        ("remote process ready", delta(trace.ready_ms, trace.open_ms), ""),
        (
            "first send" if up else "first output byte",
            trace.first_recv_ms if up else delta(trace.first_recv_ms, trace.ready_ms),
            "includes probe pre-roll" if trace.pre_sleep_ms else "",
        ),
        (
            "send window" if up else "payload window",
            trace.payload_ms if trace.payload_ms and trace.payload_ms > 0 else None,
            fmt_rate(trace.rate_mib_s),
        ),
    ]
    if not up:
        rows.append(
            ("client writes", trace.write_total_ms if trace.chunks else None, "local, overlaps")
        )
    rows.append(
        (
            "exit after last byte",
            delta(trace.exit_ms, tail_anchor),
            "includes probe post-roll" if trace.post_sleep_ms else "",
        )
    )
    return rows


def time_parts(trace: Trace, pause_ms: float) -> dict | None:
    if trace.interactive or trace.first_recv_ms is None or trace.last_recv_ms is None:
        return None
    payload = trace.payload_ms
    if payload is None or payload <= 0:
        return None
    _, paused = pause_total(trace, pause_ms)
    paused = min(paused, payload)
    setup = trace.first_recv_ms
    tail = max(0.0, trace.end_ms - trace.last_recv_ms)
    total = setup + payload + tail
    return {
        "setup": setup,
        "moving": max(0.0, payload - paused),
        "paused": paused,
        "tail": tail,
        "total": total,
    }


def apply_residuals(trace: Trace, baseline: Trace, window_ms: float) -> None:
    if trace.lossy or baseline.lossy:
        return
    baseline_pairs = [pair for pair in baseline.pairs if pair.wall_sent_ms is not None]
    for pair in trace.pairs:
        if pair.wall_sent_ms is None or not baseline_pairs:
            continue
        control = min(
            baseline_pairs,
            key=lambda candidate: abs(candidate.wall_sent_ms - pair.wall_sent_ms),
        )
        if abs(control.wall_sent_ms - pair.wall_sent_ms) > window_ms:
            continue
        pair.residual_ms = pair.rtt_ms - control.rtt_ms


def residual_values(trace: Trace, skip: int) -> list[float]:
    return [
        pair.residual_ms
        for pair in trace.pairs
        if pair.index >= max(0, skip) and pair.residual_ms is not None
    ]


def probe_stats(trace: Trace, skip: int) -> dict:
    values = [pair.rtt_ms for pair in trace.pairs[max(0, skip):]]
    return stats(values)


def stream_summary(bytes_count: int, first: float | None, last: float | None,
                   entries: list[tuple[float, float, int]], pause_ms: float) -> dict:
    span = (last - first) if first is not None and last is not None else None
    selected = [entry for entry in entries if entry[1] >= pause_ms]
    paused = sum(entry[1] for entry in selected)
    share = paused / span if span and span > 0 else None
    longest = max((entry[1] for entry in selected), default=None)
    rate = bytes_count / MIB / (span / 1000.0) if span and span > 0 else None
    return {
        "bytes": bytes_count,
        "span": span,
        "rate": rate,
        "paused": share,
        "longest": longest,
        "pauses": len(selected),
    }


def direction_rows(trace: Trace, pause_ms: float) -> list[dict]:
    if trace.direction != "both" or trace.lossy:
        return []
    rows = []
    if trace.first_recv_ms is not None and trace.last_recv_ms is not None:
        rows.append(
            {
                "direction": "down",
                **stream_summary(
                    trace.stdout_bytes + trace.stderr_bytes,
                    trace.first_recv_ms,
                    trace.last_recv_ms,
                    trace.pauses,
                    pause_ms,
                ),
            }
        )
    if trace.up_first_ms is not None and trace.up_last_ms is not None:
        rows.append(
            {
                "direction": "up",
                **stream_summary(
                    trace.up_bytes,
                    trace.up_first_ms,
                    trace.up_last_ms,
                    trace.up_pauses,
                    pause_ms,
                ),
            }
        )
    return rows


def expected_lines(trace: Trace, expected: int | None) -> list[str]:
    out_expected = trace.expected_out
    if out_expected is None and expected is not None and trace.direction in {"down", "both"}:
        out_expected = expected
    lines = []
    if out_expected is not None:
        verdict = "OK" if trace.stdout_bytes == out_expected else "MISMATCH"
        lines.append(f"out {human_bytes(out_expected)} · {verdict}")
    if trace.expected_in is not None:
        verdict = "OK" if trace.stdin_bytes == trace.expected_in else "MISMATCH"
        lines.append(f"in {human_bytes(trace.expected_in)} · {verdict}")
    return lines


def control_text(trace: Trace) -> list[str]:
    if trace.control_error:
        return [f"unavailable ({trace.control_error})"]
    lines = []
    for row in trace.control_rows:
        if row["n"]:
            word = "probe" if row["n"] == 1 else "probes"
            detail = (
                f"{row['n']} {word} · p50 {fmt_value(row['p50'])} ms · "
                f"p99 {fmt_value(row['p99'])} ms · max {fmt_value(row['max'])} ms"
            )
        else:
            detail = "no completed probes"
        if row["missed"]:
            detail += f" · missed {row['missed']}"
        lines.append(f"{row['window']:<7} {detail}")
    return lines


def render_trace_text(trace: Trace, pause_ms: float, skip: int, expected: int | None) -> str:
    loss = loss_summary(trace)
    quality = (f'loss {loss["dropped"]}/{loss["attempted"]} ({fmt_value(loss["percent"])}%)'
               if loss else "legacy integrity unknown")
    lines = [f'{trace_label(trace)} · {human_bytes(trace.payload_bytes)} {trace.stream_label} · '
             f'{human_duration(trace.end_ms)} · {fmt_rate(trace.rate_mib_s)} · exit {exit_note(trace)} · {quality}']
    if trace.lossy:
        lines.append("  Incomplete timeline: pause, throughput-shape and residual conclusions unavailable.")
    lines.extend(f"  {line}" for line in metrics_lines(trace))
    lines.extend(f"  {line}" for line in expected_lines(trace, expected))
    if trace.control_error:
        lines.append(f"  Control probe: {trace.control_error}")
    return "\n".join(lines)


def render_comparison(traces: list[Trace], pause_ms: float, skip: int) -> str:
    header = (
        f"{'trace':<32} {'total':>9} {'payload':>10} {'rate':>11} "
        f"{'paused':>8} {'longest':>9} {'rt p99':>9}"
    )
    lines = [header, "-" * len(header)]
    for trace in traces:
        probe = probe_stats(trace, skip)
        if trace.interactive:
            paused = "-"
            longest = "-"
        else:
            share = paused_fraction(trace, pause_ms)
            paused = f"{share * 100:.0f}%" if share is not None else "-"
            duration, _ = longest_pause(trace, pause_ms)
            longest = fmt_ms(duration)
        lines.append(
            f"{trace_label(trace)[:32]:<32} {human_duration(trace.end_ms):>9} "
            f"{human_bytes(trace.payload_bytes):>10} {fmt_rate(trace.rate_mib_s):>11} "
            f"{paused:>8} {longest:>9} "
            f"{(fmt_value(probe['p99']) + ' ms') if trace.pairs and trace.max_pending <= 1 else '-':>9}"
        )
    return "\n".join(lines)


def render_residual(traces: list[Trace], baseline: Trace, skip: int) -> str:
    rows = []
    for trace in traces:
        if trace is baseline:
            continue
        values = residual_values(trace, skip)
        if values:
            summary = stats(values)
            rows.append((trace, summary))
    if not rows:
        return ""
    header = (
        f"{'trace':<32} {'n':>5} {'p50':>9} {'p95':>9} {'p99':>9} {'min':>9} {'max':>9}"
    )
    lines = [
        "Paired control: " + baseline.name,
        "Residual = trace RTT - nearest control RTT by wall clock.",
        "",
        header,
        "-" * len(header),
    ]
    for trace, summary in rows:
        lines.append(
            f"{trace.name[:32]:<32} {summary['n']:>5} {fmt_value(summary['p50']):>9} "
            f"{fmt_value(summary['p95']):>9} {fmt_value(summary['p99']):>9} "
            f"{fmt_value(summary['min'], 1):>9} {fmt_value(summary['max'], 1):>9}"
        )
    return "\n".join(lines)


def render_sweeps(sweeps: list[dict]) -> str:
    blocks = []
    for sweep in sweeps:
        header = (
            f"{'size':>9} {'runs':>5} {'complete':>12} {'min–max':>23} "
            f"{'wall':>11} {'flow':>11} {'paused':>7}"
        )
        lines = [f"sweep {sweep['group']} · {sweep['direction']} · {sweep['source']}",
                 "", header, "-" * len(header)]
        for row in sweep["rows"]:
            completion = human_duration(row["completion_p50"])
            spread = "-"
            if row["completion_p50"] is not None and row["runs"] > 1:
                spread = (f"{human_duration(row['completion_min'])} – "
                          f"{human_duration(row['completion_max'])}")
            paused = "-" if row["paused"] is None else f"{row['paused'] * 100:.0f}%"
            lines.append(
                f"{row['mib']:>7} MiB {row['runs']:>5} {completion:>12} "
                f"{spread:>23} {fmt_rate(row['wall_rate']):>11} "
                f"{fmt_rate(row['flow_rate']):>11} {paused:>7}"
            )
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks)

def render_text(
    traces: list[Trace],
    pause_ms: float,
    skip: int,
    expected: int | None,
    baseline: Trace | None,
) -> str:
    blocks = []
    sweeps = collect_sweeps(traces, pause_ms)
    if sweeps:
        blocks.append(render_sweeps(sweeps))
    if len(traces) > 1 and not sweeps:
        blocks.append(render_comparison(traces, pause_ms, skip))
    blocks.extend(render_trace_text(trace, pause_ms, skip, expected) for trace in traces)
    residual = render_residual(traces, baseline, skip) if baseline else ""
    if residual:
        blocks.append(residual)
    blocks.append(DENOMINATOR_NOTE)
    return "\n\n".join(blocks) + "\n"


CSS = """
:root { color-scheme: dark; --bg:#0f1115; --panel:#171a21; --line:#2a2f3a;
  --fg:#e8ebf2; --muted:#9aa3b2; --accent:#6ea8fe; --warn:#ffb454; --bad:#ff6b6b;
  --good:#7bd88f; }
* { box-sizing: border-box; }
body { margin:0; background:var(--bg); color:var(--fg);
  font:14px/1.45 ui-sans-serif, system-ui, -apple-system, Segoe UI, sans-serif; }
main { max-width:1180px; margin:0 auto; padding:28px 20px 60px; }
h1 { font-size:21px; margin:0 0 4px; }
h2 { font-size:15px; margin:30px 0 10px; }
h3 { font-size:16px; margin:0 0 2px; }
p { margin:6px 0; color:var(--muted); }
code { color:var(--fg); }
.panel { background:var(--panel); border:1px solid var(--line); border-radius:10px; padding:16px; }
.verdict { font-size:15px; color:var(--fg); margin:8px 0 0; }
.verdict .note { display:block; font-size:12px; color:var(--muted); margin-top:2px; }
.cards { display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:10px; margin:12px 0 10px; }
.card { background:#11151c; border:1px solid var(--line); border-radius:8px; padding:10px 12px; }
.card span { display:block; color:var(--muted); font-size:12px; text-transform:uppercase;
  letter-spacing:.04em; }
.card b { font-size:17px; font-weight:600; font-variant-numeric:tabular-nums; }
.run { margin-bottom:28px; }
.detail { font-size:12px; color:var(--muted); margin:0 0 12px; }
table { width:100%; border-collapse:collapse; font-variant-numeric:tabular-nums; }
th,td { text-align:right; padding:6px 9px; border-bottom:1px solid var(--line); }
th:first-child,td:first-child { text-align:left; }
th { color:var(--muted); font-weight:600; font-size:12px; text-transform:uppercase;
  letter-spacing:.04em; }
.controls { display:flex; flex-wrap:wrap; gap:18px; align-items:center; margin:12px 0; color:var(--muted); }
.controls label { display:flex; gap:6px; align-items:center; }
select,input[type=number] { background:#10131a; color:var(--fg); border:1px solid var(--line);
  border-radius:6px; padding:3px 6px; }
canvas { width:100%; height:300px; display:block; }
.chart { margin-top:10px; }
.legend { display:flex; flex-wrap:wrap; gap:12px; margin:8px 0 0; }
.legend span { display:inline-flex; align-items:center; gap:6px; color:var(--muted); font-size:12px; }
.dot { width:9px; height:9px; border-radius:50%; display:inline-block; }
.bad { color:var(--bad); } .warn { color:var(--warn); } .good { color:var(--good); }
button { background:#1d2430; color:var(--fg); border:1px solid var(--line); border-radius:6px;
  padding:5px 10px; cursor:pointer; } button:hover { border-color:var(--accent); }
.footer { margin-top:26px; border-top:1px solid var(--line); padding-top:14px; }
.csv { display:flex; gap:10px; flex-wrap:wrap; margin-top:8px; }
.small { font-size:12px; color:var(--muted); }
.sweep { margin-top:18px; }
.sweep h2 { margin-top:10px; }
details.runs { margin-top:20px; }
details.runs summary { cursor:pointer; color:var(--muted); margin:12px 0; }
.scroll { overflow-x:auto; }
.multiples { display:grid; grid-template-columns:repeat(auto-fit,minmax(320px,1fr)); gap:12px; }
svg { display:block; width:100%; font:12px ui-sans-serif,sans-serif; fill:var(--muted); }
.gridline { stroke:var(--line); }
.duration { fill:var(--fg); paint-order:stroke; stroke:var(--panel); stroke-width:3px; }
summary { cursor:pointer; }
details { margin:10px 0; }
td details { margin:0; }
td ul { text-align:left; min-width:180px; padding-left:18px; }
.view-switch > label { display:block; margin:12px 0; color:var(--muted); }
.work .panel { margin:10px 0; }
[hidden] { display:none !important; }
"""

JS = r"""
const DATA = __DATA__;
const RUNS = DATA.runs;
const COLORS = __COLORS__;
const PAUSE_MS = DATA.pause_ms;
const MIB = 1048576;
const state = { selected: DATA.default_selected || "all", skip: __SKIP__ };

function selectedRuns() {
  return state.selected === "all" ? RUNS : RUNS.filter(r => r.name === state.selected);
}
function colorFor(name) {
  const i = RUNS.findIndex(r => r.name === name);
  return COLORS[(i < 0 ? 0 : i) % COLORS.length];
}
function fmt(v, d=2) { return Number.isFinite(v) ? v.toFixed(d) : "-"; }
function fmtMs(v) {
  if (!Number.isFinite(v)) return "-";
  return v < 1000 ? `${fmt(v,1)} ms` : `${fmt(v/1000,2)} s`;
}
function fmtBytes(v) {
  if (!Number.isFinite(v)) return "-";
  if (v < 1024) return `${fmt(v,0)} B`;
  if (v < 1048576) return `${fmt(v/1024,1)} KiB`;
  if (v < 1073741824) return `${fmt(v/1048576,1)} MiB`;
  return `${fmt(v/1073741824,2)} GiB`;
}
function setup(id) {
  const canvas = document.getElementById(id);
  if (!canvas) return null;
  const dpr = window.devicePixelRatio || 1;
  const w = canvas.clientWidth, h = canvas.clientHeight;
  if (!w || !h) return null;
  canvas.width = w * dpr; canvas.height = h * dpr;
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr,0,0,dpr,0,0); ctx.clearRect(0,0,w,h);
  const pad = {l:62,r:14,t:28,b:36};
  ctx.strokeStyle = "#2a2f3a"; ctx.fillStyle = "#9aa3b2"; ctx.font = "11px sans-serif";
  return {canvas, ctx, w, h, pad};
}
function axes(ctx, w, h, pad, x0, x1, y0, y1, xLabel, yLabel, logY=false, yDigits=null) {
  const xScale = v => pad.l + (v-x0)/(x1-x0 || 1) * (w-pad.l-pad.r);
  const yScale = v => {
    if (logY) {
      const a = Math.log10(Math.max(y0, 0.01)), b = Math.log10(Math.max(y1, y0*1.01));
      return h-pad.b - (Math.log10(Math.max(v,0.01))-a)/(b-a || 1) * (h-pad.t-pad.b);
    }
    return h-pad.b - (v-y0)/(y1-y0 || 1) * (h-pad.t-pad.b);
  };
  for (let i=0;i<=4;i++) {
    const y = pad.t + i*(h-pad.t-pad.b)/4;
    ctx.beginPath(); ctx.moveTo(pad.l,y); ctx.lineTo(w-pad.r,y); ctx.stroke();
    const value = logY
      ? Math.pow(10, Math.log10(Math.max(y1,0.01)) - i*(Math.log10(Math.max(y1,0.01))-Math.log10(Math.max(y0,0.01)))/4)
      : y1 - i*(y1-y0)/4;
    const label = logY
      ? (value < 1 ? value.toFixed(2) : value < 10 ? value.toFixed(1) : value.toFixed(0))
      : fmt(value, yDigits ?? (value < 10 ? 1 : 0));
    ctx.fillText(label, 6, y+4);
  }
  ctx.textAlign = "center";
  for (let i=0;i<=4;i++) {
    const x = pad.l + i*(w-pad.l-pad.r)/4;
    const value = x0 + i*(x1-x0)/4;
    const digits = x1 < 0.2 ? 3 : x1 < 2 ? 2 : 1;
    ctx.fillText(value.toFixed(digits), x, h-pad.b+16);
  }
  ctx.textAlign = "left";
  ctx.fillText(xLabel, 6, h-5);
  ctx.fillText(yLabel, 6, 12);
  return {xScale, yScale};
}

function drawThroughput() {
  const c = setup("throughput"); if (!c) return;
  const runs = selectedRuns().filter(r => r.rates.length);
  if (!runs.length) return;
  const {ctx, w, h, pad} = c;
  const x1 = Math.max(...runs.map(r => r.end));
  const y1 = Math.max(...runs.flatMap(r => r.rates.map(p => p[1])), 1) * 1.1;
  const stream = runs.length === 1 ? runs[0].stream_label : "payload";
  const {xScale, yScale} = axes(ctx, w, h, pad, 0, x1, 0, y1,
    "seconds since first payload", `MiB/s ${stream}`);
  for (const run of runs) {
    const color = colorFor(run.name);
    const end = xScale(run.end);
    ctx.beginPath(); ctx.moveTo(xScale(0), yScale(0));
    let previous = 0;
    for (const [t, rate] of run.rates) {
      ctx.lineTo(xScale(t), yScale(previous));
      ctx.lineTo(xScale(t), yScale(rate));
      previous = rate;
    }
    ctx.lineTo(end, yScale(previous));
    ctx.lineTo(end, yScale(0));
    ctx.closePath();
    ctx.fillStyle = color; ctx.globalAlpha = 0.12; ctx.fill(); ctx.globalAlpha = 1;
    ctx.beginPath(); ctx.moveTo(xScale(0), yScale(0));
    previous = 0;
    for (const [t, rate] of run.rates) {
      ctx.lineTo(xScale(t), yScale(previous));
      ctx.lineTo(xScale(t), yScale(rate));
      previous = rate;
    }
    ctx.lineTo(end, yScale(previous));
    ctx.strokeStyle = color; ctx.lineWidth = 1.6; ctx.stroke();
  }
  if (runs.length === 1 && Number.isFinite(runs[0].wall_rate)) {
    const y = yScale(runs[0].wall_rate);
    ctx.strokeStyle = "#ffffff55"; ctx.setLineDash([4,4]);
    ctx.beginPath(); ctx.moveTo(pad.l,y); ctx.lineTo(w-pad.r,y); ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle = "#9aa3b2"; ctx.textAlign = "right";
    ctx.fillText(`avg ${fmt(runs[0].wall_rate,2)} MiB/s`, w-pad.r-4, y-4);
    ctx.textAlign = "left";
  }
}

function percentile(values, q) {
  if (!values.length) return null;
  const ordered = [...values].sort((a,b) => a-b);
  const index = Math.min(ordered.length-1, Math.max(0, Math.round(q*(ordered.length-1))));
  return ordered[index];
}

function gapValues(run) {
  return run.pauses.map(p => p[1]).filter(v => v >= 0.01).sort((a,b) => a-b);
}

function drawCumulative() {
  const c = setup("cumulative"); if (!c) return;
  const runs = selectedRuns().filter(r => r.completion.length);
  if (!runs.length) return;
  const {ctx, w, h, pad} = c;
  const x1 = Math.max(...runs.map(r => r.end), 0.001);
  const y1 = Math.max(...runs.map(r => r.payload_bytes / MIB), 1) * 1.05;
  const {xScale, yScale} = axes(ctx, w, h, pad, 0, x1, 0, y1,
    "seconds since first payload", "cumulative MiB");
  if (runs.length === 1) {
    const run = runs[0];
    const band = new Path2D(), tick = new Path2D();
    for (const p of run.pauses) {
      if (p[1] < PAUSE_MS || run.first == null) continue;
      const start = xScale((p[0] - p[1] - run.first) / 1000);
      const end = xScale((p[0] - run.first) / 1000);
      const width = Math.max(1, end - start);
      if (p[1] >= 100) band.rect(start, pad.t, width, h - pad.t - pad.b);
      else tick.rect(start, h - pad.b - 4, width, 4);
    }
    ctx.fillStyle = "#ff6b6b20"; ctx.fill(band);
    ctx.fillStyle = "#ff6b6b88"; ctx.fill(tick);
  }
  for (const run of runs) {
    ctx.strokeStyle = colorFor(run.name); ctx.lineWidth = 1.8;
    ctx.beginPath(); ctx.moveTo(xScale(0), yScale(0));
    for (const [t, mib] of run.completion) ctx.lineTo(xScale(t), yScale(mib));
    ctx.stroke();
  }
}

function drawGapEcdf() {
  const c = setup("gapEcdf"); if (!c) return;
  const runs = selectedRuns().filter(r => r.pauses.length);
  if (!runs.length) return;
  const all = runs.flatMap(gapValues);
  if (!all.length) return;
  const {ctx, w, h, pad} = c;
  let xMin = Math.max(0.01, Math.min(...all));
  let xMax = Math.max(...all);
  if (xMax / xMin < 1.2) { xMin = Math.max(0.001, xMin / 2); xMax *= 2; }
  const xScale = v => pad.l + (Math.log10(Math.max(v, xMin)) - Math.log10(xMin)) /
    (Math.log10(xMax) - Math.log10(xMin) || 1) * (w - pad.l - pad.r);
  const yScale = v => h - pad.b - v * (h - pad.t - pad.b);
  for (let i=0;i<=4;i++) {
    const y = pad.t + i*(h-pad.t-pad.b)/4;
    ctx.beginPath(); ctx.moveTo(pad.l,y); ctx.lineTo(w-pad.r,y); ctx.stroke();
    ctx.fillText(`${100-i*25}%`, 6, y+4);
  }
  for (let e=Math.ceil(Math.log10(xMin)); e<=Math.floor(Math.log10(xMax)); e++) {
    const x = xScale(10**e);
    ctx.beginPath(); ctx.moveTo(x, pad.t); ctx.lineTo(x, h-pad.b); ctx.stroke();
    ctx.textAlign = "center";
    ctx.fillText(10**e < 1 ? (10**e).toFixed(1) : String(10**e), x, h-pad.b+16);
  }
  ctx.textAlign = "left";
  for (const run of runs) {
    const values = gapValues(run);
    if (!values.length) continue;
    ctx.strokeStyle = colorFor(run.name); ctx.lineWidth = 1.6; ctx.beginPath();
    ctx.moveTo(xScale(xMin), yScale(0));
    values.forEach((v,i) => {
      ctx.lineTo(xScale(v), yScale(i/values.length));
      ctx.lineTo(xScale(v), yScale((i+1)/values.length));
    });
    ctx.stroke();
  }
  ctx.textAlign = "center"; ctx.fillText("inter-frame gap ms (log scale)", (pad.l+w-pad.r)/2, h-5);
  ctx.textAlign = "left";
}

function drawProbeTimeline() {
  const section = document.getElementById("probeTimelineSection");
  if (!section) return;
  const runs = selectedRuns().filter(r => r.probe_points.length);
  if (!runs.length) { section.style.display = "none"; return; }
  section.style.display = "";
  const c = setup("probeTimeline");
  if (!c) return;
  const {ctx, w, h, pad} = c;
  const points = runs.flatMap(r => r.probe_points.map(p => ({t:p[0], rtt:p[1], name:r.name})));
  const x0 = Math.min(0, ...points.map(p => p.t));
  const x1 = Math.max(...runs.map(r => r.end), ...points.map(p => p.t), 0.001);
  const y0 = Math.max(0.1, Math.min(...points.map(p => p.rtt)) / 1.5);
  const y1 = Math.max(...points.map(p => p.rtt)) * 1.2;
  const {xScale, yScale} = axes(ctx, w, h, pad, x0, x1, y0, y1,
    "seconds since first payload", "control RTT ms (log)", true);
  const zero = xScale(0);
  if (zero >= pad.l && zero <= w-pad.r) {
    ctx.strokeStyle = "#ffffff33"; ctx.setLineDash([3,4]);
    ctx.beginPath(); ctx.moveTo(zero, pad.t); ctx.lineTo(zero, h-pad.b); ctx.stroke();
    ctx.setLineDash([]);
  }
  for (const p of points) {
    ctx.fillStyle = colorFor(p.name);
    ctx.beginPath(); ctx.arc(xScale(p.t), yScale(p.rtt), 2.2, 0, Math.PI*2); ctx.fill();
  }
}

function drawSweeps() {
  (DATA.sweeps || []).forEach((sweep, index) => {
    const c = setup(`sweepChart${index}`); if (!c) return;
    const runs = RUNS.filter(r => sweep.run_paths.includes(r.path) && r.completion.length);
    if (!runs.length) return;
    const {ctx, w, h, pad} = c;
    const x1 = Math.max(...runs.map(r => r.end), 0.001);
    const y1 = Math.max(...runs.map(r => r.payload_bytes / MIB), 1) * 1.05;
    const {xScale, yScale} = axes(ctx, w, h, pad, 0, x1, 0, y1,
      "seconds since first payload", "cumulative MiB");
    const sizeIndex = new Map(sweep.sizes.map((s, i) => [String(s.mib), i]));
    const colorForRun = run => COLORS[(sizeIndex.get(String(run.bench.mib)) ?? 0) % COLORS.length];
    const drawRun = (run, alpha, width) => {
      ctx.strokeStyle = colorForRun(run);
      ctx.globalAlpha = alpha;
      ctx.lineWidth = width;
      ctx.beginPath(); ctx.moveTo(xScale(0), yScale(0));
      for (const [t, mib] of run.completion) ctx.lineTo(xScale(t), yScale(mib));
      ctx.stroke();
    };
    for (const run of runs) drawRun(run, 0.65, 1.5);
    ctx.globalAlpha = 1;
  });
}

function renderFlowTable() {
  const body = document.getElementById("flowBody");
  if (!body) return;
  body.innerHTML = "";
  const runs = selectedRuns().filter(r => r.payload_ms && r.payload_ms > 0);
  for (const run of runs) {
    const gaps = gapValues(run);
    const cells = [
      run.label,
      Number.isFinite(run.wall_rate) ? fmt(run.wall_rate,2) : "-",
      Number.isFinite(run.flow_rate) ? fmt(run.flow_rate,2) : "-",
      gaps.length ? fmt(percentile(gaps,0.50),1) : "-",
      gaps.length ? fmt(percentile(gaps,0.95),1) : "-",
      gaps.length ? fmt(percentile(gaps,0.99),1) : "-",
      gaps.length ? fmt(gaps[gaps.length-1],1) : "-",
      run.paused_share == null ? "-" : `${fmt(run.paused_share*100,0)}%`,
    ];
    const tr = document.createElement("tr");
    for (const value of cells) {
      const td = document.createElement("td"); td.textContent = value; tr.appendChild(td);
    }
    body.appendChild(tr);
  }
}

function pauseBins(runs) {
  const values = runs.filter(r => !r.interactive)
    .flatMap(r => r.pauses.map(p => ({t:p[0], ms:p[1], name:r.name})))
    .filter(p => p.ms >= PAUSE_MS);
  if (!values.length) return [];
  const max = Math.max(...values.map(p => p.ms));
  const edges = [PAUSE_MS];
  while (edges[edges.length-1] < max && edges.length < 14) {
    edges.push(edges[edges.length-1] * 2);
  }
  const bins = [];
  for (let i=0;i<edges.length-1;i++) {
    bins.push({lo:edges[i], hi:edges[i+1], count:0, seconds:0});
  }
  for (const p of values) {
    let index = Math.min(bins.length-1, Math.floor(Math.log2(p.ms / PAUSE_MS)));
    if (index < 0) index = 0;
    bins[index].count += 1;
    bins[index].seconds += p.ms / 1000;
  }
  return bins;
}

function drawPauseHist() {
  const c = setup("pauseHist"); if (!c) return;
  const bins = pauseBins(selectedRuns());
  if (!bins.length) return;
  const {ctx, w, h, pad} = c;
  const y1 = Math.max(...bins.map(b => b.seconds), 0.001) * 1.2;
  const plotW = w - pad.l - pad.r, plotH = h - pad.t - pad.b;
  ctx.strokeStyle = "#2a2f3a"; ctx.fillStyle = "#9aa3b2"; ctx.font = "11px sans-serif";
  const yUnit = y1 < 1 ? 1000 : 1;
  for (let i=0;i<=4;i++) {
    const y = pad.t + i*plotH/4;
    ctx.beginPath(); ctx.moveTo(pad.l,y); ctx.lineTo(w-pad.r,y); ctx.stroke();
    ctx.fillText(fmt((y1 - i*y1/4) * yUnit, yUnit === 1 && y1 < 10 ? 1 : 0), 6, y+4);
  }
  const slot = plotW / bins.length;
  for (let i=0;i<bins.length;i++) {
    const bin = bins[i];
    const x = pad.l + i*slot + slot*0.15;
    const barW = slot*0.7;
    const barH = bin.seconds / y1 * plotH;
    ctx.fillStyle = "#ff6b6b";
    ctx.fillRect(x, h-pad.b-barH, barW, barH);
    ctx.fillStyle = "#e8ebf2"; ctx.textAlign = "center"; ctx.font = "11px sans-serif";
    ctx.fillText(String(bin.count), x + barW/2, h-pad.b-barH-4);
    const label = bin.hi < 1000
      ? `${bin.lo.toFixed(0)}-${bin.hi.toFixed(0)}ms`
      : `${(bin.lo/1000).toFixed(bin.lo<10000?1:0)}-${(bin.hi/1000).toFixed(bin.hi<10000?1:0)}s`;
    ctx.fillText(label, x + barW/2, h-pad.b+16);
  }
  ctx.textAlign = "left"; ctx.font = "11px sans-serif";
  ctx.fillText(yUnit === 1 ? "seconds paused" : "ms paused", 6, 12);
  ctx.fillText("pause size", 6, h-5);
}

function pauseSensitivity(runs) {
  const active = runs.filter(r => !r.interactive);
  const thresholds = [...new Set([PAUSE_MS,100,500,1000])]
    .filter(v => v >= PAUSE_MS).sort((a,b)=>a-b);
  const parts = [];
  for (const threshold of thresholds) {
    let count = 0, seconds = 0;
    for (const run of active) for (const p of run.pauses) {
      if (p[1] >= threshold && p[1] >= PAUSE_MS) { count += 1; seconds += p[1]/1000; }
    }
    if (count || threshold === PAUSE_MS) parts.push(`≥${threshold}ms ${count} · ${fmt(seconds,2)}s`);
  }
  return parts.join(" · ");
}

function renderPauseDetails() {
  const runs = selectedRuns().filter(r => !r.interactive);
  const sensitivity = document.getElementById("sensitivity");
  if (sensitivity) sensitivity.textContent = runs.length ? `Sensitivity: ${pauseSensitivity(runs)}` : "";
  const body = document.getElementById("topPauses");
  if (!body) return;
  body.innerHTML = "";
  const entries = runs.flatMap(r => r.pauses
    .filter(p => p[1] >= PAUSE_MS)
    .map(p => ({name:r.name, t:p[0], ms:p[1], received:p[2], payload:r.payload_ms})));
  const total = entries.reduce((sum, e) => sum + e.ms, 0);
  entries.sort((a,b) => b.ms-a.ms);
  const multi = RUNS.length > 1;
  for (const e of entries.slice(0,5)) {
    const tr = document.createElement("tr");
    const cells = [];
    if (multi) cells.push(e.name);
    cells.push(`${fmt(e.t/1000,3)} s`, `${fmt(e.ms)} ms`, fmtBytes(e.received),
      `${fmt(100*e.ms/total,1)}%`, e.payload > 0 ? `${fmt(100*e.ms/e.payload,1)}%` : "-");
    for (const value of cells) {
      const td = document.createElement("td"); td.textContent = value; tr.appendChild(td);
    }
    body.appendChild(tr);
  }
}

function drawEcdf() {
  const c = setup("ecdf"); if (!c) return;
  const runs = selectedRuns().filter(r => r.pairs.length);
  const all = runs.flatMap(r => r.pairs.filter(p => p.i >= state.skip).map(p => p.rtt)).sort((a,b)=>a-b);
  if (!all.length) return;
  const {ctx, w, h, pad} = c;
  let xMin = Math.max(0.05, all[0]), xMax = Math.max(all[all.length-1], xMin*1.01);
  if (xMax / xMin < 1.2) { xMin = Math.max(0.01, xMin / 1.5); xMax = xMax * 1.5; }
  const xScale = v => pad.l + (Math.log10(Math.max(v,xMin))-Math.log10(xMin)) /
    (Math.log10(xMax)-Math.log10(xMin)) * (w-pad.l-pad.r);
  const yScale = v => h-pad.b - v*(h-pad.t-pad.b);
  for (let i=0;i<=4;i++) {
    const y = pad.t + i*(h-pad.t-pad.b)/4;
    ctx.beginPath(); ctx.moveTo(pad.l,y); ctx.lineTo(w-pad.r,y); ctx.stroke();
    ctx.fillText(`${100-i*25}%`, 6, y+4);
  }
  for (const run of runs) {
    const vals = run.pairs.filter(p => p.i >= state.skip).map(p => p.rtt).sort((a,b)=>a-b);
    if (!vals.length) continue;
    ctx.strokeStyle = colorFor(run.name); ctx.lineWidth = 1.6; ctx.beginPath();
    vals.forEach((v,i) => {
      const x = xScale(v), y = yScale((i+1)/vals.length);
      if (i===0) ctx.moveTo(x,y); else ctx.lineTo(x,y);
    });
    ctx.stroke();
    if (vals.length <= 100) {
      ctx.fillStyle = colorFor(run.name);
      vals.forEach((v,i) => {
        ctx.beginPath();
        ctx.arc(xScale(v), yScale((i+1)/vals.length), 2, 0, Math.PI*2);
        ctx.fill();
      });
    }
  }
  ctx.textAlign = "center"; ctx.fillText("round trip ms (log scale)", (pad.l+w-pad.r)/2, h-5);
  ctx.textAlign = "left";
}

function drawResidual() {
  const section = document.getElementById("residualSection");
  if (!section) return;
  const c = setup("residual"); if (!c) return;
  const points = selectedRuns().flatMap(r => r.pairs
    .filter(p => p.i >= state.skip && p.res !== null)
    .map(p => ({...p, name:r.name})));
  if (!points.length) { section.style.display = "none"; return; }
  section.style.display = "block";
  const {ctx, w, h, pad} = c;
  const haveWall = points.every(p => Number.isFinite(p.wall));
  const origin = haveWall ? Math.min(...points.map(p => p.wall)) : 0;
  const xs = points.map(p => (haveWall ? (p.wall-origin) : p.t_sent)/1000);
  const ys = points.map(p => p.res);
  const x0 = Math.min(...xs), x1 = Math.max(...xs, x0+0.001);
  const y0 = Math.min(0, ...ys), y1 = Math.max(0, ...ys);
  const padY = Math.max(0.5, (y1-y0)*0.1);
  const {xScale, yScale} = axes(ctx, w, h, pad, x0, x1, y0-padY, y1+padY,
    haveWall ? "seconds since control start" : "probe time (s)", "residual ms");
  ctx.strokeStyle = "#9aa3b266"; ctx.setLineDash([3,3]);
  ctx.beginPath(); ctx.moveTo(pad.l, yScale(0)); ctx.lineTo(w-pad.r, yScale(0)); ctx.stroke();
  ctx.setLineDash([]);
  for (const p of points) {
    ctx.fillStyle = colorFor(p.name);
    ctx.beginPath(); ctx.arc(xScale((haveWall ? (p.wall-origin) : p.t_sent)/1000), yScale(p.res), 2, 0, Math.PI*2); ctx.fill();
  }
}

function renderWorstProbes() {
  const body = document.getElementById("worstProbes");
  if (!body) return;
  body.innerHTML = "";
  const points = selectedRuns().flatMap(r => r.pairs
    .filter(p => p.i >= state.skip)
    .map(p => ({...p, name:r.name})));
  points.sort((a,b) => b.rtt-a.rtt);
  const multi = RUNS.length > 1;
  for (const p of points.slice(0,5)) {
    const tr = document.createElement("tr");
    const cells = [];
    if (multi) cells.push(p.name);
    cells.push(p.i, `${fmt(p.t_sent/1000,3)} s`, `${fmt(p.rtt)} ms`,
      p.res == null ? "-" : `${fmt(p.res,2)} ms`, p.bytes, p.kind);
    for (const value of cells) {
      const td = document.createElement("td"); td.textContent = value; tr.appendChild(td);
    }
    body.appendChild(tr);
  }
}

function downloadCsv(rows, filename) {
  const csv = rows.map(r => r.map(v => `"${String(v).replaceAll('"','""')}"`).join(",")).join("\n");
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([csv], {type:"text/csv"}));
  a.download = filename; a.click();
}

function downloadChunks() {
  const rows = [["trace","time_ms","bytes","write_ms","pause_ms"]];
  for (const run of selectedRuns()) {
    let previousEnd = null;
    for (const [ms, bytes, write] of run.chunks) {
      const pause = previousEnd == null ? "" : ms - previousEnd;
      rows.push([run.name, ms, bytes, write ?? "", pause]);
      previousEnd = ms + (write ?? 0);
    }
  }
  downloadCsv(rows, "trace-chunks.csv");
}

function downloadProbes() {
  const rows = [["trace","index","t_sent_ms","wall_ms","rtt_ms","residual_ms","bytes","kind"]];
  for (const run of selectedRuns()) for (const p of run.pairs)
    rows.push([run.name,p.i,p.t_sent,p.wall ?? "",p.rtt,p.res ?? "",p.bytes,p.kind]);
  downloadCsv(rows, "trace-probes.csv");
}

function renderAll() {
  const runs = selectedRuns();
  const throughputSection = document.getElementById("throughputSection");
  if (throughputSection) throughputSection.style.display =
    runs.some(r => r.rates.length && r.payload_bytes >= 65536) ? "" : "none";
  const pausesSection = document.getElementById("pausesSection");
  if (pausesSection) pausesSection.style.display =
    runs.some(r => !r.interactive && r.pauses.some(p => p[1] >= PAUSE_MS)) ? "" : "none";
  const probeSection = document.getElementById("probeSection");
  if (probeSection) probeSection.style.display =
    runs.some(r => r.pairs.length) ? "" : "none";
  const flowSection = document.getElementById("flowSection");
  if (flowSection) flowSection.style.display =
    runs.some(r => r.pauses.some(p => p[1] >= PAUSE_MS)) ? "" : "none";
  const cumulativeSection = document.getElementById("cumulativeSection");
  if (cumulativeSection) cumulativeSection.style.display =
    runs.some(r => r.completion.length) ? "" : "none";
  const throughputLegend = document.getElementById("throughputLegend");
  if (throughputLegend) throughputLegend.style.display =
    state.selected === "all" ? "" : "none";
  drawThroughput(); drawCumulative(); drawGapEcdf(); drawProbeTimeline();
  drawSweeps(); drawPauseHist(); drawEcdf(); drawResidual();
  renderFlowTable(); renderPauseDetails(); renderWorstProbes();
}

const skipInput = document.getElementById("skipInput");
if (skipInput) skipInput.addEventListener("input", e => {
  state.skip = Math.max(0, Number(e.target.value) || 0); drawEcdf(); renderWorstProbes();
});
const chunksButton = document.getElementById("chunksButton");
if (chunksButton) chunksButton.addEventListener("click", downloadChunks);
const probesButton = document.getElementById("probesButton");
if (probesButton) probesButton.addEventListener("click", downloadProbes);
document.querySelectorAll("select[data-switch]").forEach(select => {
  select.addEventListener("change", () => {
    const container = select.closest(".view-switch");
    for (const pane of container.querySelectorAll(":scope > [data-pane]"))
      pane.hidden = pane.dataset.pane !== select.value;
  });
});
document.querySelectorAll(".event-diagnostics").forEach(details => {
  details.addEventListener("toggle", () => { if (details.open) renderAll(); });
});
window.addEventListener("resize", renderAll);
renderAll();
"""




def run_section(
    trace: Trace,
    pause_ms: float,
    expected: int | None,
    show_identity: bool = True,
) -> str:
    target, mode = trace_identity(trace)
    payload_label = "sent" if trace.direction == "up" else "payload"
    verdict = verdict_lines(trace, pause_ms)
    verdict_html = f'<p class="verdict">{html.escape(verdict[0])}'
    for note in verdict[1:]:
        verdict_html += f'<span class="note">{html.escape(note)}</span>'
    verdict_html += "</p>"

    if trace.interactive:
        probe = stats([pair.rtt_ms for pair in trace.pairs])
        cards = [
            ("total", human_duration(trace.end_ms)),
            (payload_label, human_bytes(trace.payload_bytes)),
            ("round trips", f"{probe['n']}"),
            ("p50", f"{fmt_value(probe['p50'])} ms"),
            ("p99", f"{fmt_value(probe['p99'])} ms"),
            ("exit", exit_note(trace)),
        ]
    elif trace.stdin_bytes and (trace.payload_ms is None or trace.payload_ms <= 0):
        cards = [
            ("total", human_duration(trace.end_ms)),
            ("out", human_bytes(trace.stdout_bytes)),
            ("in", human_bytes(trace.stdin_bytes)),
            ("first output", fmt_ms(trace.first_recv_ms)),
            ("outstanding", f"{trace.max_pending}"),
            ("exit", exit_note(trace)),
        ]
    elif trace.rate_mib_s is not None:
        count, total = pause_total(trace, pause_ms)
        share = paused_fraction(trace, pause_ms)
        longest, _ = longest_pause(trace, pause_ms)
        cards = [
            ("total", human_duration(trace.end_ms)),
            (payload_label, human_bytes(trace.payload_bytes)),
            ("rate", fmt_rate(trace.rate_mib_s)),
        ]
        if count:
            cards.append((f"pauses ≥{pause_ms:g}ms", f"{count} · {fmt_ms(total)}"))
            cards.append(
                ("paused", f"{share * 100:.0f}% · {fmt_ms(longest)}" if share is not None else "-")
            )
        cards.append(("exit", exit_note(trace)))
    else:
        cards = [
            ("total", human_duration(trace.end_ms)),
            (payload_label, human_bytes(trace.payload_bytes)),
            ("frames", f"{trace.frames:,}"),
            ("exit", exit_note(trace)),
        ]

    card_html = "".join(
        f'<div class="card"><span>{html.escape(label)}</span><b>{html.escape(value)}</b></div>'
        for label, value in cards
    )
    detail = []
    if trace.chunks and trace.chunk_median is not None:
        detail.append(f"{trace.frames:,} frames · {human_bytes(trace.chunk_median)} median")
    detail.extend(expected_lines(trace, expected))
    detail_html = f'<p class="detail">{" · ".join(html.escape(part) for part in detail)}</p>' if detail else ""

    direction_html = ""
    rows = direction_rows(trace, pause_ms)
    if rows:
        body = "".join(
            f"<tr><td>{html.escape(row['direction'])}</td>"
            f"<td>{html.escape(human_bytes(row['bytes']))}</td>"
            f"<td>{html.escape(human_duration(row['span']))}</td>"
            f"<td>{html.escape(fmt_rate(row['rate']))}</td>"
            f"<td>{('-' if row['paused'] is None else f'{row["paused"] * 100:.0f}%')}</td>"
            f"<td>{html.escape(fmt_ms(row['longest']))}</td></tr>"
            for row in rows
        )
        direction_html = f"""
<div class="panel"><table>
<thead><tr><th>direction</th><th>bytes</th><th>window</th><th>rate</th><th>paused</th><th>longest</th></tr></thead>
<tbody>{body}</tbody></table></div>"""

    control_html = ""
    controls = control_text(trace)
    if controls:
        rows_html = "".join(
            f"<tr><td>{html.escape(row['window'])}</td><td>{row['n']}</td>"
            f"<td>{html.escape(fmt_value(row['p50']))}</td>"
            f"<td>{html.escape(fmt_value(row['p99']))}</td>"
            f"<td>{html.escape(fmt_value(row['max']))}</td>"
            f"<td>{row['missed']}</td></tr>"
            for row in trace.control_rows
        )
        body = (
            f"<table><thead><tr><th>window</th><th>n</th><th>p50</th><th>p99</th>"
            f"<th>max</th><th>missed</th></tr></thead><tbody>{rows_html}</tbody></table>"
            if trace.control_rows
            else f"<p class='small'>{html.escape(controls[0])}</p>"
        )
        control_html = f"""
<h4>Control probe</h4>
<p class="small">Separate connection to the same target; RTT includes the echo process and daemon.
A 1 s daemon heartbeat paces probes, so short transfers may have no during samples;
upload and bidirectional runs start sending immediately, so their before window is short.
Probe pre-roll {html.escape(fmt_ms(trace.pre_sleep_ms))} and post-roll
{html.escape(fmt_ms(trace.post_sleep_ms))} are included in wall time, not in the payload window.</p>
<div class="panel">{body}</div>"""

    identity_html = ""
    if show_identity:
        identity_html = (
            f"<h3>{html.escape(target)} · {html.escape(mode)}</h3>"
            f'<p class="small">{html.escape(trace.name)}'
            f"{f' · {html.escape(str(trace.info.get('label')))}' if trace.info.get('label') else ''}"
            f"{f' · source {html.escape(trace.source)}' if trace.source else ''}</p>"
        )
    return f"""
<section class="run">
  {identity_html}
  {verdict_html}
  <p class="small">{html.escape(" ".join(quality_lines(trace)))}</p>
  <div class="cards">{card_html}</div>
  {detail_html}
  {direction_html}
  {control_html}
</section>"""


def sweep_section(sweep: dict, index: int) -> str:

    def rows_html(rows: list[dict]) -> str:
        body = []
        for row in rows:
            completion = row["completion_p50"]
            spread = "-"
            if completion is not None and row["runs"] > 1:
                low = human_duration(row["completion_min"])
                high = human_duration(row["completion_max"])
                spread = f"{low} – {high}"
            paused = "-" if row["paused"] is None else f"{row['paused'] * 100:.0f}%"
            body.append(
                f"<tr><td>{row['mib']} MiB</td><td>{row['runs']}</td>"
                f"<td>{html.escape(human_duration(completion))}</td>"
                f"<td>{html.escape(spread)}</td>"
                f"<td>{html.escape(fmt_rate(row['wall_rate']))}</td>"
                f"<td>{html.escape(fmt_rate(row['flow_rate']))}</td>"
                f"<td>{html.escape(paused)}</td></tr>"
            )
        return f"""
<div class="panel"><table>
<thead><tr><th>size</th><th>runs</th><th>completion p50</th><th>min–max</th>
<th>wall rate</th><th>flow rate</th><th>paused</th></tr></thead>
<tbody>{''.join(body)}</tbody></table></div>"""

    tables = rows_html(sweep["rows"])
    description = (
        f"{len(sweep['sizes'])} sizes · {html.escape(sweep['direction'])}"
        f"{f' · {html.escape(sweep['source'])}' if sweep.get('source') else ''}. "
        "Each line is one repeat; color is payload size. Values are medians "
        "across complete repeats; the range is the payload-window min–max."
    )
    legend_items = [(size["label"], i) for i, size in enumerate(sweep["sizes"])]
    legend = "".join(
        f'<span><i class="dot" style="background:{PALETTE[i % len(PALETTE)]}"></i>'
        f"{html.escape(label)}</span>"
        for label, i in legend_items
    )
    return f"""
<div class="sweep">
<h2>Transfer sweep</h2>
<p>{description}</p>
<div class="panel chart"><canvas id="sweepChart{index}"></canvas></div>
<div class="legend">{legend}</div>
{tables}
</div>"""

def build_html(
    traces: list[Trace],
    pause_ms: float,
    skip: int,
    expected: int | None,
    baseline: Trace | None,
    bucket_s: float,
) -> str:
    sweeps = collect_sweeps(traces, pause_ms)
    detail_trace = default_trace(traces)
    detail_label = trace_label(detail_trace)
    default_selected = detail_trace.name if len(traces) > 1 else "all"
    has_pauses = pause_total(detail_trace, pause_ms)[0] > 0
    runs = []
    for trace in traces:
        runs.append(
            {
                "name": trace.name,
                "path": str(trace.path),
                "label": trace_label(trace),
                "direction": trace.direction,
                "source": trace.source,
                "incomplete": trace.lossy,
                "interactive": trace.interactive,
                "end": ((delta(trace.last_recv_ms, trace.first_recv_ms) or 0.0)
                        if trace.lossy else (trace.payload_ms or 0.0)) / 1000.0,
                "first": trace.first_recv_ms,
                "payload_ms": trace.payload_ms,
                "payload_bytes": trace.payload_bytes,
                "stream_label": trace.stream_label,
                "wall_rate": trace.rate_mib_s,
                "flow_rate": flow_rate(trace, pause_ms),
                "paused_share": paused_fraction(trace, pause_ms),
                "bench": trace.bench,
                "completion": completion_points(trace),
                "probe_points": probe_points(trace),
                "rates": bucket_rates(trace, bucket_s),
                "chunks": [
                    [chunk.t_ms, chunk.bytes, chunk.write_ms] for chunk in trace.chunks
                ],
                "pauses": [[t, pause, received] for t, pause, received in trace.pauses],
                "pairs": [
                    {
                        "i": pair.index,
                        "t_sent": pair.t_sent_ms,
                        "wall": pair.wall_sent_ms,
                        "rtt": pair.rtt_ms,
                        "res": pair.residual_ms,
                        "bytes": pair.bytes_in,
                        "kind": pair.kind,
                    }
                    for pair in (trace.pairs if trace.max_pending <= 1 else [])
                ],
            }
        )
    data = {
        "pause_ms": pause_ms,
        "runs": runs,
        "sweeps": [
            {
                "group": sweep["group"],
                "sizes": sweep["sizes"],
                "direction": sweep["direction"],
                "source": sweep["source"],
                "run_paths": sweep["run_paths"],
            }
            for sweep in sweeps
        ],
        "default_selected": default_selected,
    }
    payload = json.dumps(data, separators=(",", ":")).replace("</", "<\\/")
    any_pairs = any(trace.pairs and trace.max_pending <= 1 for trace in traces)
    if sweeps:
        runs_html = "".join(run_section(trace, pause_ms, expected) for trace in traces)
        runs_html = (
            f'<details class="runs"><summary>Individual runs ({len(traces)})</summary>'
            f"{runs_html}</details>"
        )
    else:
        runs_html = "".join(run_section(trace, pause_ms, expected) for trace in traces)
    sweep_html = "".join(sweep_section(sweep, index) for index, sweep in enumerate(sweeps))
    work_html = "".join(work_section(group) for group in work_groups(traces))
    timeline_html = '<h2>Where did elapsed time go?</h2><p>Shared time axis across repeats separates fixed startup from payload-dependent cost.</p>'
    for group in work_groups(traces):
        maximum = max((trace.end_ms for trace in group), default=1)
        timeline_html += "".join(phase_timeline(trace, maximum) for trace in group)
    artifact_rows = []
    for trace in traces:
        paths = [("Trace", str(trace.path))]
        paths.extend((f"{role} snapshots", data["path"]) for role, data in trace.metrics.items() if data.get("path"))
        artifact_rows.extend(f'<li>{html.escape(label)}: <code>{html.escape(path)}</code></li>' for label, path in paths)
    artifacts_html = '<details><summary>Raw trace and snapshot artifacts</summary><ul>' + "".join(artifact_rows) + '</ul></details>'
    legend = "".join(
        f'<span><i class="dot" style="background:{PALETTE[i % len(PALETTE)]}"></i>'
        f"{html.escape(trace.name)}</span>"
        for i, trace in enumerate(traces)
    )
    probe_section = ""
    if any_pairs:
        probe_section = f"""
<div id="probeSection">
<h2>Round trips</h2>
<p>One input frame paired with the next output chunk. This is client-observed
round trip time, not TCP RTT. Only request/response traces contribute.</p>
<div class="controls"><label>Skip first <input id="skipInput" type="number" min="0" value="{skip}" style="width:56px"> round trips</label></div>
<div class="panel chart"><canvas id="ecdf"></canvas></div>
<h2>Longest round trips</h2>
<div class="panel"><table>
<thead><tr>{'<th>trace</th>' if len(traces) > 1 else ''}<th>#</th><th>time</th><th>rtt</th><th>residual</th><th>bytes</th><th>kind</th></tr></thead>
<tbody id="worstProbes"></tbody></table></div>
</div>"""
    residual_section = ""
    if baseline is not None and any(
        residual_values(trace, skip) for trace in traces if trace is not baseline
    ):
        residual_section = f"""
<h2>Paired control</h2>
<p>Control: {html.escape(baseline.name)}. Residual = trace RTT minus the nearest
control RTT by wall clock.</p>
<div id="residualSection" class="panel chart"><canvas id="residual"></canvas></div>"""
    script = (
        JS.replace("__DATA__", payload)
        .replace("__COLORS__", json.dumps(PALETTE))
        .replace("__SKIP__", str(skip))
    )
    bucket_label = f"{bucket_s:g} s" if bucket_s >= 1.0 else f"{bucket_s * 1000:g} ms"
    if any(trace.lossy for trace in traces):
        intro = (
            "Observed-event charts incomplete for lossy runs. Exact byte totals remain valid; "
            "pause, throughput and residual conclusions are suppressed. Flat segments in an "
            "incomplete cumulative curve may be lost events, not stalls. Trace clock/queue/CPU "
            "overhead exists even with zero event loss."
        )
    elif has_pauses:
        intro = (
            "Client frame boundaries from <code>SWITCHBOARD_TRACE</code>. Phases split "
            "startup, readiness, first byte, payload, and exit. A <b>pause</b> is a gap "
            f"in the measured direction of ≥{pause_ms:g} ms after the previous write. "
            "Flow rate removes those gaps; wall rate keeps them. Round trips pair one "
            "input frame with the next output chunk and only apply to request/response "
            "sessions."
        )
    else:
        intro = (
            "Client frame boundaries from <code>SWITCHBOARD_TRACE</code>. Phases split "
            "startup, readiness, first byte, payload, and exit. The detailed trace has "
            f"no pauses ≥{pause_ms:g} ms, so its rate needs no pause adjustment. "
            "Round trips pair one input frame with the next output chunk and only "
            "apply to request/response sessions."
        )
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Switchboard trace report</title><style>{CSS}</style></head>
<body><main>
<h1>Switchboard trace report</h1>
<p>{intro}</p>
<p class="small">Detailed trace: {html.escape(detail_label)}</p>
{sweep_html}
{resource_table(traces)}
{metadata_html(traces)}
{timeline_html}
{work_html}
<details class="event-diagnostics"><summary>Transfer shape, pauses and probe diagnostics</summary>
<div id="cumulativeSection">
<h2>Cumulative bytes and stalls</h2>
<p>Observed cumulative payload against time since the first observed payload
frame. Each step is an observed frame in the measured direction. Only complete
timelines support stall interpretation: a flat segment then means no bytes.
For incomplete timelines it may instead mean lost events. Shaded bands are
pauses ≥100 ms and ticks are shorter pauses ≥{pause_ms:g} ms, only for complete timelines.</p>
<div class="panel chart"><canvas id="cumulative"></canvas></div>
</div>
<div id="flowSection">
<h2>Wall rate vs flowing rate</h2>
<p>Wall rate divides by the whole payload window; flowing rate removes pauses
at the current threshold. The expression of the same data as a table avoids a
second bar chart. The ECDF below includes every inter-frame gap, including
those below the pause threshold.</p>
<div class="panel"><table>
<thead><tr><th>trace</th><th>wall MiB/s</th><th>flow MiB/s</th>
<th>gap p50</th><th>p95</th><th>p99</th><th>max</th><th>paused</th></tr></thead>
<tbody id="flowBody"></tbody></table></div>
<div class="panel chart"><canvas id="gapEcdf"></canvas></div>
</div>
<div id="throughputSection">
<h2>Throughput</h2>
<p>Payload bytes in {bucket_label} buckets for the detailed trace, starting at
the first payload. The stream is received for a download and sent for an
upload. The dashed line is the overall average. Probe pre/post roll is
excluded. Use this for bucket shape; use the cumulative curve for elapsed-time
cost.</p>
<div class="panel chart"><canvas id="throughput"></canvas></div>
<div class="legend" id="throughputLegend">{legend}</div>
</div>
<div id="pausesSection">
<h2>Pauses ≥{pause_ms:g} ms</h2>
<p>Bar height is total time spent in pauses of that size; the number above
each bar is the count. Pauses are disjoint gaps in the measured direction, so
the bars sum to the paused time. The threshold is a choice; the sensitivity
line shows other cuts.</p>
<div class="panel chart"><canvas id="pauseHist"></canvas></div>
<p id="sensitivity" class="small"></p>
<h2>Longest pauses</h2>
<div class="panel"><table>
<thead><tr>{'<th>trace</th>' if len(traces) > 1 else ''}<th>at</th><th>pause</th><th>received before</th><th>share of pauses</th><th>share of payload</th></tr></thead>
<tbody id="topPauses"></tbody></table></div>
</div>
<div id="probeTimelineSection">
<h2>Control probe over time</h2>
<p>Control RTT against payload time; zero is the first payload byte. This is a
separate connection to the same target, paced by the daemon's 1 s heartbeat,
so it samples the shared path rather than the data stream. Missed probes are
omitted from the scatter.</p>
<div class="panel chart"><canvas id="probeTimeline"></canvas></div>
</div>
{probe_section}
{residual_section}
</details>
{runs_html}
<div class="footer">
<p class="small">Event timelines are client-observed; process intervals use independent clocks. Rate = bytes in the measured
direction / its window. Pauses exclude local write time. Round trips are not
meaningful for pipelined bulk uploads and are suppressed. The control probe is
a separate connection to the same target; its RTT is not pure network RTT.</p>
{artifacts_html}
<div class="csv">
<button id="chunksButton">Download chunk CSV</button>
{'<button id="probesButton">Download round-trip CSV</button>' if any_pairs else ''}
</div>
</div>
</main><script>{script}</script></body></html>"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("traces", nargs="+", type=Path)
    parser.add_argument("--out", type=Path, default=Path("trace-report.html"))
    parser.add_argument("--skip", type=int, default=0, help="ignore the first N round trips")
    parser.add_argument(
        "--pause-ms", "--stall-ms", dest="pause_ms", type=float, default=20.0,
        help="count gaps at or above this many ms as pauses",
    )
    parser.add_argument(
        "--baseline",
        help="trace name to use as the paired control; residual = trace RTT - baseline RTT",
    )
    parser.add_argument(
        "--pair-window-ms", type=float, default=50.0,
        help="maximum wall-clock distance for pairing a probe with the control",
    )
    parser.add_argument(
        "--expect-bytes", type=int, help="expected stdout byte count (workload verification)"
    )
    args = parser.parse_args()
    if args.pause_ms <= 0:
        raise SystemExit("--pause-ms must be positive")

    traces = [load_trace(path) for path in args.traces]
    for trace in traces:
        if not trace.control_trace:
            continue
        control_path = Path(trace.control_trace)
        if not control_path.is_absolute():
            control_path = trace.path.parent / control_path
        if not control_path.exists():
            trace.control_error = f"missing {control_path}"
            continue
        try:
            samples = load_probe(control_path)
            trace.probe_samples = samples
            trace.control_rows = control_rows(samples, trace)
        except (OSError, SystemExit) as error:
            trace.control_error = str(error)
    baseline = None
    if args.baseline:
        baseline = next((trace for trace in traces if trace.name == args.baseline), None)
        if baseline is None:
            raise SystemExit(f"baseline {args.baseline!r} is not one of the input traces")
        if baseline.wall_start_ns is None:
            raise SystemExit(
                f"baseline {args.baseline!r} has no meta/start wall_ns; "
                "rerun with the current trace client"
            )
        for trace in traces:
            if trace is not baseline:
                apply_residuals(trace, baseline, args.pair_window_ms)

    bucket_s = choose_bucket_s(traces)
    args.out.write_text(
        build_html(traces, args.pause_ms, args.skip, args.expect_bytes, baseline, bucket_s)
    )
    print(render_text(traces, args.pause_ms, args.skip, args.expect_bytes, baseline))
    print(f"HTML report: {args.out}")
    for trace in traces:
        print(f"Raw trace: {trace.path}")
        for role, data in trace.metrics.items():
            if data.get("path"):
                print(f"  {role} snapshots: {data['path']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
