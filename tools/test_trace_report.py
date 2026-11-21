#!/usr/bin/env python3
"""Numeric sanity tests for tools/trace-report.py.

Run with:
    python3 -m unittest discover -s tools -p 'test_trace_report.py'
"""

from __future__ import annotations

import importlib.util
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

REPORT = Path(__file__).with_name("trace-report.py")
SPEC = importlib.util.spec_from_file_location("trace_report_under_test", REPORT)
assert SPEC is not None and SPEC.loader is not None
TR = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = TR
SPEC.loader.exec_module(TR)

MIB = 1024 * 1024


def make_trace(name: str = "trace", **fields) -> TR.Trace:
    return TR.Trace(path=Path(f"{name}.jsonl"), name=name, **fields)


def down_events(info: dict | None = None) -> list[dict]:
    metadata = {
        "v": 1,
        "role": "workload",
        "target": "node-a",
        "mode": "workload",
        "direction": "down",
        "source": "zero",
        "expected_out": 8192,
        "expected_in": None,
        "pre_sleep_ms": 0,
        "post_sleep_ms": 0,
        "label": "unit",
        "control_trace": "/tmp/probe.jsonl",
    }
    if info:
        metadata.update(info)
    return [
        {
            "t_ns": 0,
            "dir": "meta",
            "phase": "start",
            "bytes": 0,
            "kind": "control",
            "wall_ns": 1_000_000_000,
            "info": json.dumps(metadata),
        },
        {"t_ns": 1_000_000, "dir": "meta", "phase": "handshake", "bytes": 0, "kind": "control"},
        {"t_ns": 2_000_000, "dir": "out", "phase": "open", "bytes": 0, "kind": "control"},
        {"t_ns": 3_000_000, "dir": "in", "phase": "ready", "bytes": 0, "kind": "control"},
        {"t_ns": 10_000_000, "dir": "out", "phase": "recv", "bytes": 4096, "kind": "stdout"},
        {
            "t_ns": 15_000_000,
            "dir": "out",
            "phase": "written",
            "bytes": 4096,
            "kind": "stdout",
        },
        {"t_ns": 20_000_000, "dir": "out", "phase": "recv", "bytes": 4096, "kind": "stderr"},
        {
            "t_ns": 25_000_000,
            "dir": "out",
            "phase": "written",
            "bytes": 4096,
            "kind": "stderr",
        },
        {
            "t_ns": 30_000_000,
            "dir": "out",
            "phase": "exit",
            "bytes": 0,
            "kind": "control",
            "status": 0,
        },
    ]


class TraceFileTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(tempfile.mkdtemp(prefix="trace-report-test-"))
        self.addCleanup(shutil.rmtree, self.directory)

    def write(self, events: list[dict], suffix: str = ".jsonl") -> Path:
        path = self.directory / f"trace-{suffix.lstrip('.')}"
        path.write_text("\n".join(json.dumps(event) for event in events))
        return path

    def test_down_trace_parses_payload_writes_and_pauses(self) -> None:
        trace = TR.load_trace(self.write(down_events()))

        self.assertEqual(trace.direction, "down")
        self.assertEqual(trace.info["label"], "unit")
        self.assertEqual(trace.expected_out, 8192)
        self.assertEqual((trace.handshake_ms, trace.open_ms, trace.ready_ms), (1.0, 2.0, 3.0))
        self.assertEqual((trace.first_recv_ms, trace.last_recv_ms), (10.0, 20.0))
        self.assertEqual((trace.stdout_bytes, trace.stderr_bytes), (4096, 4096))
        self.assertEqual(trace.payload_bytes, 8192)
        self.assertAlmostEqual(trace.rate_mib_s, 8192 / MIB / 0.01)
        self.assertEqual((trace.frames, trace.chunk_sizes), (2, [4096, 4096]))
        self.assertEqual(trace.pauses, [(20.0, 5.0, 4096)])
        self.assertAlmostEqual(trace.write_total_ms, 10.0)
        self.assertEqual((trace.exit_ms, trace.exit_status, trace.end_ms), (30.0, 0, 30.0))
        self.assertEqual(trace.probe_start_wall_ms, 1010.0)
        self.assertEqual(trace.probe_end_wall_ms, 1020.0)
        self.assertEqual(TR.trace_identity(trace), ("node-a", "workload"))
        self.assertEqual(TR.trace_label(trace), "unit · node-a workload")

    def test_up_trace_uses_sent_stream_and_pairs(self) -> None:
        info = {"direction": "up", "expected_out": None, "expected_in": 8192, "source": "local"}
        events = [
            {
                "t_ns": 0,
                "dir": "meta",
                "phase": "start",
                "bytes": 0,
                "kind": "control",
                "wall_ns": 2_000_000_000,
                "info": json.dumps(
                    {
                        "v": 1,
                        "role": "workload",
                        "target": "node-a",
                        "mode": "workload",
                        **info,
                    }
                ),
            },
            {"t_ns": 10_000_000, "dir": "in", "phase": "sent", "bytes": 4096, "kind": "stdin"},
            {"t_ns": 30_000_000, "dir": "out", "phase": "recv", "bytes": 4096, "kind": "stdout"},
            {"t_ns": 40_000_000, "dir": "in", "phase": "sent", "bytes": 4096, "kind": "stdin"},
            {"t_ns": 60_000_000, "dir": "out", "phase": "recv", "bytes": 4096, "kind": "stdout"},
            {
                "t_ns": 70_000_000,
                "dir": "out",
                "phase": "exit",
                "bytes": 0,
                "kind": "control",
                "status": 0,
            },
        ]
        trace = TR.load_trace(self.write(events))

        self.assertEqual(trace.direction, "up")
        self.assertEqual(trace.stdin_bytes, 8192)
        self.assertEqual(len(trace.pairs), 2)
        self.assertEqual([pair.rtt_ms for pair in trace.pairs], [20.0, 20.0])
        self.assertEqual(trace.max_pending, 1)
        self.assertEqual(trace.stream_label, "sent")
        self.assertEqual(trace.payload_bytes, 8192)
        self.assertEqual((trace.first_recv_ms, trace.last_recv_ms), (10.0, 40.0))
        self.assertAlmostEqual(trace.rate_mib_s, 8192 / MIB / 0.03)
        self.assertEqual(trace.pauses, [(40.0, 30.0, 4096)])
        self.assertEqual(trace.chunk_sizes, [4096, 4096])
        self.assertEqual(trace.write_total_ms, 0.0)
        self.assertIsNone(trace.last_written_ms)

    def test_partial_trailing_event_is_ignored(self) -> None:
        path = self.write(down_events()[:-1])
        with path.open("a") as file:
            file.write('\n{"t_ns": 31')
        trace = TR.load_trace(path)
        self.assertEqual(trace.frames, 2)
        self.assertIsNone(trace.exit_status)

    def test_trace_without_metadata_keeps_old_defaults(self) -> None:
        events = [
            {"t_ns": 0, "dir": "meta", "phase": "start", "bytes": 0, "kind": "control"},
            {"t_ns": 10_000_000, "dir": "out", "phase": "recv", "bytes": 4096},
        ]
        trace = TR.load_trace(self.write(events))
        self.assertEqual(trace.info, {})
        self.assertEqual(trace.direction, "down")
        self.assertEqual(trace.payload_bytes, 4096)
        self.assertEqual(trace.frames, 1)

    def test_probe_file_aligns_wall_time_and_missed_sequences(self) -> None:
        events = [
            {
                "t_ns": 0,
                "dir": "meta",
                "phase": "start",
                "bytes": 0,
                "kind": "control",
                "wall_ns": 1_000_000_000,
            },
            {"t_ns": 1_000_000, "dir": "probe", "phase": "sent", "bytes": 8, "seq": 0},
            {"t_ns": 5_000_000, "dir": "probe", "phase": "recv", "bytes": 7, "seq": 0},
            {"t_ns": 2_000_000, "dir": "probe", "phase": "sent", "bytes": 8, "seq": 1},
            {"t_ns": 2_000_000, "dir": "probe", "phase": "missed", "bytes": 0, "seq": 1},
        ]
        samples = TR.load_probe(self.write(events))
        self.assertEqual(len(samples), 2)
        self.assertAlmostEqual(samples[0].sent_wall_ms, 1001.0)
        self.assertAlmostEqual(samples[0].rtt_ms, 4.0)
        self.assertFalse(samples[0].missed)
        self.assertTrue(samples[1].missed)
        self.assertIsNone(samples[1].rtt_ms)


class RateTests(unittest.TestCase):
    def test_bucket_rates_use_a_partial_last_bucket(self) -> None:
        trace = make_trace(
            chunks=[TR.Chunk(0, MIB // 2, "stdout"), TR.Chunk(1100, MIB // 2, "stdout")],
            first_recv_ms=0,
            last_recv_ms=1100,
        )
        rates = TR.bucket_rates(trace, 0.5)
        self.assertEqual([point[0] for point in rates], [0.0, 0.5, 1.0])
        self.assertAlmostEqual(rates[0][1], 1.0)
        self.assertAlmostEqual(rates[1][1], 0.0)
        self.assertAlmostEqual(rates[2][1], 5.0)

    def test_bucket_rates_keep_boundary_frame_in_last_bucket(self) -> None:
        trace = make_trace(
            chunks=[
                TR.Chunk(0, MIB // 2, "stdout"),
                TR.Chunk(1000, MIB // 2, "stdout"),
                TR.Chunk(1500, MIB // 2, "stdout"),
            ],
            first_recv_ms=0,
            last_recv_ms=1500,
        )
        rates = TR.bucket_rates(trace, 0.5)
        self.assertEqual(len(rates), 3)
        self.assertAlmostEqual(rates[0][1], 1.0)
        self.assertAlmostEqual(rates[1][1], 0.0)
        self.assertAlmostEqual(rates[2][1], 2.0)

    def test_bucket_rates_reject_empty_or_nonpositive_windows(self) -> None:
        self.assertEqual(TR.bucket_rates(make_trace(), 0.5), [])
        self.assertEqual(
            TR.bucket_rates(
                make_trace(chunks=[TR.Chunk(0, 1, "stdout")], first_recv_ms=1, last_recv_ms=1),
                0.5,
            ),
            [],
        )
        self.assertEqual(
            TR.bucket_rates(
                make_trace(chunks=[TR.Chunk(0, 1, "stdout")], first_recv_ms=0, last_recv_ms=1),
                0,
            ),
            [],
        )

    def test_flow_rate_removes_pauses_from_the_window(self) -> None:
        trace = make_trace(
            stdout_bytes=MIB,
            first_recv_ms=0,
            last_recv_ms=1000,
            pauses=[(500.0, 400.0, 0), (1000.0, 100.0, 512 * 1024)],
        )
        self.assertEqual(TR.pause_total(trace, 20), (2, 500.0))
        self.assertEqual(TR.paused_fraction(trace, 20), 0.5)
        self.assertEqual(TR.longest_pause(trace, 20), (400.0, 500.0))
        self.assertAlmostEqual(TR.flow_rate(trace, 20), 2.0)
        self.assertAlmostEqual(trace.rate_mib_s, 1.0)

    def test_completion_points_are_cumulative_and_relative(self) -> None:
        trace = make_trace(
            chunks=[TR.Chunk(100, 512 * 1024, "stdout"), TR.Chunk(1600, 512 * 1024, "stdout")],
            first_recv_ms=100,
            last_recv_ms=1600,
        )
        self.assertEqual(TR.completion_points(trace), [[0.0, 0.5], [1.5, 1.0]])

    def test_choose_bucket_s_tracks_payload_length(self) -> None:
        def bucket(last_ms: float) -> float:
            trace = make_trace(first_recv_ms=0, last_recv_ms=last_ms)
            return TR.choose_bucket_s([trace])

        self.assertEqual(bucket(499), 0.01)
        self.assertEqual(bucket(500), 0.05)
        self.assertEqual(bucket(2000), 0.25)
        self.assertEqual(bucket(10_000), 1.0)


class TimeAllocationTests(unittest.TestCase):
    def test_time_parts_sum_to_the_session_and_exclude_local_writes(self) -> None:
        trace = make_trace(
            stdout_bytes=MIB,
            first_recv_ms=100,
            last_recv_ms=1100,
            end_ms=1200,
            pauses=[(500.0, 400.0, 0)],
        )
        parts = TR.time_parts(trace, 20)
        self.assertEqual(parts["setup"], 100)
        self.assertEqual(parts["tail"], 100)
        self.assertEqual(parts["total"], 1200)
        self.assertEqual(parts["paused"], 400)
        self.assertEqual(parts["moving"], 600)

    def test_expected_lines_report_ok_and_mismatch(self) -> None:
        trace = make_trace(stdout_bytes=8192, stdin_bytes=8192)
        trace.expected_out = 8192
        trace.expected_in = 8192
        self.assertEqual(
            TR.expected_lines(trace, None),
            ["out 8.0 KiB · OK", "in 8.0 KiB · OK"],
        )
        trace.stdout_bytes = 4096
        self.assertEqual(TR.expected_lines(trace, None)[0], "out 8.0 KiB · MISMATCH")


class ProbeTests(unittest.TestCase):
    def test_control_windows_count_only_completed_rtts(self) -> None:
        trace = make_trace(probe_start_wall_ms=1000.0, probe_end_wall_ms=2000.0)
        samples = [
            TR.ProbeSample(0, 900.0, 5.0, False),
            TR.ProbeSample(1, 1100.0, 50.0, False),
            TR.ProbeSample(2, 1500.0, None, True),
            TR.ProbeSample(3, 2100.0, 7.0, False),
        ]
        rows = TR.control_rows(samples, trace)
        self.assertEqual([row["window"] for row in rows], ["before", "during", "after"])
        self.assertEqual([row["n"] for row in rows], [1, 1, 1])
        self.assertEqual([row["p50"] for row in rows], [5.0, 50.0, 7.0])
        self.assertEqual([row["missed"] for row in rows], [0, 1, 0])

    def test_probe_points_are_shifted_to_first_payload(self) -> None:
        trace = make_trace(
            wall_start_ns=1_000_000_000,
            start_event_ms=0,
            first_recv_ms=100,
            last_recv_ms=1100,
            probe_samples=[
                TR.ProbeSample(0, 1200.0, 5.0, False),
                TR.ProbeSample(1, 1300.0, None, True),
            ],
        )
        self.assertEqual(TR.probe_points(trace), [[0.1, 5.0]])


class SweepTests(unittest.TestCase):
    def sweep_trace(self, mib: int, repeat: int, complete_ms: float, paused_ms: float):
        trace = make_trace(
            name=f"s{mib}-{repeat}",
            stdout_bytes=mib * MIB,
            first_recv_ms=0,
            last_recv_ms=complete_ms,
            chunks=[TR.Chunk(0, mib * MIB, "stdout")],
            pauses=[(complete_ms, paused_ms, 0)],
            end_ms=complete_ms,
            exit_status=0,
        )
        trace.info = {"target": "node-a", "mode": "workload", "label": f"{mib} MiB r{repeat}"}
        trace.bench = {
            "group": "g",
            "mib": mib,
            "size_bytes": mib * MIB,
            "repeat": repeat,
            "repeats": 2,
            "order": repeat,
        }
        return trace

    def test_sweep_rows_use_medians_and_ranges(self) -> None:
        traces = [
            self.sweep_trace(1, 1, 1000, 500),
            self.sweep_trace(1, 2, 2000, 1500),
            self.sweep_trace(2, 1, 4000, 1000),
        ]
        sweeps = TR.collect_sweeps(traces, 20)
        self.assertEqual(len(sweeps), 1)
        rows = sweeps[0]["rows"]
        self.assertEqual([row["mib"] for row in rows], [1, 2])
        one = rows[0]
        self.assertEqual((one["runs"], one["completion_p50"]), (2, 1500))
        self.assertEqual((one["completion_min"], one["completion_max"]), (1000, 2000))
        self.assertAlmostEqual(one["wall_rate"], 0.75)
        self.assertAlmostEqual(one["flow_rate"], 2.0)
        self.assertAlmostEqual(one["paused"], 0.625)
        two = rows[1]
        self.assertEqual(two["runs"], 1)
        self.assertEqual(two["completion_p50"], 4000)
        self.assertAlmostEqual(two["flow_rate"], 2.0 / 3.0)

    def test_largest_run_is_selected_by_default(self) -> None:
        traces = [
            self.sweep_trace(1, 1, 1000, 500),
            self.sweep_trace(2, 1, 4000, 1000),
        ]
        self.assertIs(TR.default_trace(traces), traces[1])


def version_two(events: list[dict] | None = None, dropped: int = 0) -> list[dict]:
    events = down_events() if events is None else events
    events[0]["schema_version"] = 2
    for index, event in enumerate(events[1:]):
        event["event_id"] = index
        if event.get("phase") in {"recv", "written"} and event.get("dir") == "out":
            event.setdefault("chunk_id", 0)
    events.append({
        "schema_version": 2, "dir": "meta", "phase": "finish", "kind": "control",
        "bytes": 0, "t_ns": 40_000_000, "elapsed_ns": 40_000_000,
        "outcome": "success", "status": 0, "stdin_bytes": 0,
        "stdout_bytes": 4096, "stderr_bytes": 4096,
        "attempted_events": len(events) - 1 + dropped,
        "written_events": len(events) - 1, "dropped_events": dropped,
        "queue_capacity": 65536, "queue_high_water": 8,
    })
    return events


def histogram_fixture(counts: dict[int, int], sum_ns: int = 0) -> dict:
    buckets = [counts.get(index, 0) for index in range(64)]
    return {"buckets": buckets, "count": sum(buckets), "sum_ns": sum_ns}


class HistogramTests(unittest.TestCase):
    def test_percentile_ranks_respect_bucket_edges_and_open_tail(self) -> None:
        histogram = histogram_fixture({0: 5, 1: 20, 3: 25, 4: 25, 5: 20, 63: 5})
        bounds = TR.histogram_percentiles(histogram)
        self.assertEqual(bounds, {
            "p5": {"low_ns": 0, "high_ns": 1},
            "p25": {"low_ns": 2, "high_ns": 2},
            "p50": {"low_ns": 5, "high_ns": 8},
            "p75": {"low_ns": 9, "high_ns": 16},
            "p95": {"low_ns": 17, "high_ns": 32},
            "p99": {"low_ns": (1 << 62) + 1, "high_ns": None},
        })

    def test_empty_and_single_sample_distributions_are_honest(self) -> None:
        empty = TR.histogram_percentiles(histogram_fixture({}))
        self.assertEqual(set(empty), {"p5", "p25", "p50", "p75", "p95", "p99"})
        self.assertTrue(all(value is None for value in empty.values()))
        single = TR.histogram_percentiles(histogram_fixture({3: 1}, 7))
        self.assertTrue(all(value == {"low_ns": 5, "high_ns": 8}
                            for value in single.values()))

    def test_histograms_subtract_snapshots_before_pooling_event_counts(self) -> None:
        first = TR.histogram_delta(
            histogram_fixture({0: 10, 3: 20}, 150),
            histogram_fixture({0: 11, 3: 20}, 151),
        )
        second = TR.histogram_delta(
            histogram_fixture({3: 100}, 700),
            histogram_fixture({3: 109}, 763),
        )
        self.assertEqual(first, histogram_fixture({0: 1}, 1))
        self.assertEqual(second, histogram_fixture({3: 9}, 63))
        pooled = TR.pool_histograms([first, second])
        self.assertEqual(pooled, histogram_fixture({0: 1, 3: 9}, 64))
        # Nine slow samples outweigh one fast repeat; percentiles are not averaged.
        self.assertEqual(TR.histogram_percentiles(pooled)["p50"],
                         {"low_ns": 5, "high_ns": 8})
        self.assertIsNone(TR.pool_histograms([]))

    def test_large_cumulative_counts_do_not_round_percentile_rank_down(self) -> None:
        histogram = histogram_fixture({0: 1 << 53, 1: (1 << 53) + 1})
        self.assertEqual(TR.histogram_percentiles(histogram)["p50"],
                         {"low_ns": 2, "high_ns": 2})

    def test_pooling_rejects_incompatible_bucket_shapes_and_count_totals(self) -> None:
        valid = histogram_fixture({3: 1}, 8)
        for invalid in (
            {**valid, "buckets": [1]},
            {**valid, "count": 2},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                TR.pool_histograms([valid, invalid])

    def test_invalid_histogram_counts_or_cumulative_resets_are_rejected(self) -> None:
        invalid = [
            {**histogram_fixture({3: 1}, 8), "count": 2},
            {**histogram_fixture({3: 1}, 8), "buckets": [1]},
            histogram_fixture({3: -1}, 0),
        ]
        for after in invalid:
            with self.subTest(after=after), self.assertRaises(ValueError):
                TR.histogram_delta(histogram_fixture({}), after)
        for before, after in (
            (histogram_fixture({3: 1}, 8), histogram_fixture({})),
            (histogram_fixture({3: 1}, 8), histogram_fixture({4: 1}, 16)),
            (histogram_fixture({3: 1}, 8), histogram_fixture({3: 1}, 7)),
        ):
            with self.subTest(before=before, after=after), self.assertRaises(ValueError):
                TR.histogram_delta(before, after)


def metrics_fixture(role: str, level: str = "detailed", elapsed: int = 1_000_000_000) -> dict:
    snapshots = []
    for index in range(2):
        histogram = {"count": index, "sum_ns": index * 8,
                     "buckets": [index if bucket == 3 else 0 for bucket in range(64)]}
        engine = {"tasks": [{"kind": "shell-session", "spawned": 3 + index,
                             "completed": 1 + index, "active": 2 - index, "peak_active": 5}]}
        if level == "detailed":
            engine["tasks"][0]["run_histogram"] = histogram
            engine["tasks"][0]["run_ns"] = histogram["sum_ns"]
        snapshots.append({
            "capture_start_ns": 100 + index * elapsed,
            "capture_end_ns": 110 + index * elapsed, "wall_ns": 200 + index * elapsed,
            "metrics_generation": 7, "engine": {} if level == "off" else engine,
            "runtime": {},
            "process": {"cpu_user_ns": index * 2_000_000_000, "cpu_system_ns": 0,
                        "rss_bytes": 4096 - index * 1024, "threads": 4 - index},
        })
    return {
        "schema_version": 1, "run_id": "run-123", "role": role, "build": "build-1",
        "process": {"pid": 123 if role == "client" else 456, "instance_id": role + "-instance"},
        "metrics": {"requested": level, "request_origin": "explicit", "previous": "basic",
                    "effective": level},
        "capabilities": {"process_cpu": True, "rss": True, "threads": True,
                         "runqueue": False, "backend": False,
                         "limitations": ["Runqueue interval unavailable because threads may disappear."]},
        "before": snapshots[0], "after": snapshots[1],
    }


def synthetic_work_trace(mib: int, repeat: int, level: str = "detailed") -> TR.Trace:
    """Explicitly synthetic report fixture, also usable for isolated browser checks."""
    duration_ms = 4000 + mib * 100 + repeat * 200
    trace = make_trace(
        name=f"synthetic-{mib}MiB-r{repeat}", role="workload", source="zero",
        info={"target": "synthetic-fixture", "mode": "workload",
              "label": f"SYNTHETIC {mib} MiB repeat {repeat}"},
        bench={"group": "SYNTHETIC fixture", "mib": mib, "size_bytes": mib * MIB,
               "repeat": repeat, "repeats": 2, "order": repeat},
        stdout_bytes=mib * MIB, expected_out=mib * MIB,
        handshake_ms=20, open_ms=25, ready_ms=40, first_recv_ms=100,
        last_recv_ms=100 + duration_ms, last_written_ms=110 + duration_ms,
        exit_ms=120 + duration_ms, end_ms=120 + duration_ms, exit_status=0,
        chunks=[TR.Chunk(100, mib * MIB // 2, "stdout", t_written_ms=110),
                TR.Chunk(100 + duration_ms, mib * MIB // 2, "stdout",
                         t_written_ms=110 + duration_ms)],
        frames=2, chunk_sizes=[mib * MIB // 2] * 2, write_total_ms=20,
        footer={"attempted_events": 8, "written_events": 8, "dropped_events": 0,
                "queue_high_water": 2, "queue_capacity": 65536},
    )
    for role, factor in (("client", 1), ("operator", 2)):
        step = mib * repeat * factor
        metrics = metrics_fixture(role, level, int((duration_ms + factor * 100) * 1e6))
        for index, snapshot in enumerate((metrics["before"], metrics["after"])):
            units = 1000 + index * step
            task = {"kind": "shell-session", "spawned": units, "completed": units,
                    "active": 0, "peak_active": 4}
            blocking = {"submitted": units, "completed": units}
            timer = {"armed": units, "fired": units, "cancelled": 0}
            worker = {"worker_id": 0, "messages_processed": units * 3}
            if level == "detailed":
                task.update(
                    run_ns=units * 1_000_000,
                    run_histogram=histogram_fixture({20: units}, units * 1_000_000),
                    wait_histogram=histogram_fixture({10: units, 14: units},
                                                     units * 17_000),
                    pending_histogram=histogram_fixture({22: units}, units * 4_000_000),
                )
                blocking.update(
                    run_ns=units * 500_000,
                    run_histogram=histogram_fixture({19: units}, units * 500_000),
                    queue_histogram=histogram_fixture({12: units}, units * 4000),
                )
                timer["lateness_histogram"] = histogram_fixture({13: units}, units * 8000)
                worker.update(tick_ns_sum=units * 250_000,
                              tick=histogram_fixture({18: units}, units * 250_000))
            snapshot["engine"] = {} if level == "off" else {
                "tasks": [task], "blocking": blocking, "timer": timer,
                "core": [{"worker": 0, "busy_polls": units * 5, "idle_polls": units * 2}],
            }
            snapshot["runtime"] = {} if level == "off" else {"workers": [worker]}
            snapshot["process"].update(
                cpu_user_ns=1_000_000_000 + index * step * 10_000_000,
                rss_bytes=16 * MIB + index * step * 1024,
            )
        trace.metrics[role] = metrics
    return trace


class WorkAggregationTests(unittest.TestCase):
    def test_repeat_normalization_precedes_median_and_range(self) -> None:
        self.assertEqual(TR.aggregate_values([10, 40, 90]),
                         {"median": 40, "min": 10, "max": 90, "n": 3})
        self.assertEqual(TR.aggregate_values([10, 40, 90], [1, 10, 3]),
                         {"median": 10, "min": 4, "max": 30, "n": 3})
        self.assertEqual(TR.aggregate_values([0, None, 10], [2, 4, 0]),
                         {"median": 0, "min": 0, "max": 0, "n": 1})
        self.assertEqual(TR.aggregate_values([None]),
                         {"median": None, "min": None, "max": None, "n": 0})

    def test_useful_byte_denominator_does_not_double_count_echoes(self) -> None:
        for direction, expected in (("up", 2 * MIB), ("down", 3 * MIB), ("both", 3 * MIB)):
            with self.subTest(direction=direction):
                trace = make_trace(direction=direction, stdin_bytes=2 * MIB,
                                   stdout_bytes=2 * MIB, stderr_bytes=MIB)
                self.assertEqual(TR.useful_bytes(trace), expected)
        trace = make_trace(direction="both", stdin_bytes=4 * MIB, stdout_bytes=2 * MIB)
        self.assertEqual(TR.useful_bytes(trace), 4 * MIB)

    def test_work_uses_interval_deltas_and_keeps_process_and_timing_families_separate(self) -> None:
        trace = synthetic_work_trace(16, 1)
        for role, scale in (("client", 16), ("operator", 32)):
            with self.subTest(role=role):
                work = TR.work_metrics(trace, role)
                self.assertEqual(work["activity"]["Tasks / shell-session / created"], scale)
                self.assertEqual(work["activity"]["Runtime / messages processed"], scale * 3)
                self.assertEqual(work["activity"]["Runtime / busy polls"], scale * 5)
                self.assertEqual(work["activity"]["Runtime / idle polls"], scale * 2)
                self.assertEqual(work["activity"]["Blocking / submitted"], scale)
                self.assertEqual(work["activity"]["Timers / armed"], scale)
                self.assertEqual(work["execution"], {
                    "shell-session": scale, "Blocking run": scale / 2,
                    "Runtime tick": scale / 4,
                })
                self.assertEqual(work["delays"]["Task first-poll / shell-session"]["count"],
                                 scale * 2)
                self.assertEqual(work["delays"]["Blocking queue"]["count"], scale)
                self.assertEqual(work["delays"]["Timer lateness"]["count"], scale)
                self.assertEqual(work["pending"]["shell-session"]["count"], scale)

    def test_compatible_pooling_keeps_workloads_sizes_and_process_roles_separate(self) -> None:
        base = [synthetic_work_trace(16, 1), synthetic_work_trace(16, 2),
                synthetic_work_trace(32, 1)]
        unlike = []
        for field, value in (("direction", "up"), ("source", "file"),
                             ("target", "another-target"), ("mode", "exec"),
                             ("role", "session"), ("group", "another-sweep")):
            trace = synthetic_work_trace(16, 1)
            trace.name = field
            if field in {"target", "mode"}:
                trace.info[field] = value
            elif field == "group":
                trace.bench[field] = value
            else:
                setattr(trace, field, value)
            unlike.append(trace)
        groups = TR.work_groups(base + unlike)
        self.assertEqual(len(groups), 7)
        compatible = next(group for group in groups if len(group) == 3)
        self.assertEqual({trace.name for trace in compatible}, {trace.name for trace in base})
        sizes = TR.work_sizes(compatible)
        self.assertEqual([(mib, len(runs)) for mib, runs in sizes], [(16, 2), (32, 1)])
        counts = {}
        for mib, runs in sizes:
            for role in ("client", "operator"):
                histograms = [TR.work_metrics(run, role)["delays"][
                    "Task first-poll / shell-session"] for run in runs]
                pooled = TR.pool_histograms(histograms)
                counts[mib, role] = pooled["count"]
                self.assertEqual(pooled["buckets"][10], pooled["count"] // 2)
                self.assertEqual(pooled["buckets"][14], pooled["count"] // 2)
        self.assertEqual(counts, {
            (16, "client"): 96, (16, "operator"): 192,
            (32, "client"): 64, (32, "operator"): 128,
        })

    def test_activity_omits_only_known_all_zero_rows(self) -> None:
        measured = [TR.work_metrics(synthetic_work_trace(16, repeat, "basic"), "client")
                    for repeat in (1, 2)]
        self.assertNotIn("Timers / cancelled", TR.activity_keys(measured))
        self.assertIn("Timers / armed", TR.activity_keys(measured))
        unavailable = TR.work_metrics(synthetic_work_trace(16, 1, "off"), "client")
        self.assertIn("Timers / cancelled", TR.activity_keys([measured[0], unavailable]))
        self.assertEqual(TR.activity_keys([unavailable]), [])
        missing = TR.work_metrics(make_trace(), "client")
        self.assertEqual(missing["level"], "unavailable")
        self.assertEqual(TR.activity_keys([missing]), [])

    def test_runtime_timing_capability_does_not_zero_fill_or_hide_other_costs(self) -> None:
        trace = synthetic_work_trace(16, 1)
        for snapshot in ("before", "after"):
            trace.metrics["client"][snapshot]["runtime"]["timing_available"] = False
        work = TR.work_metrics(trace, "client")
        self.assertNotIn("Runtime tick", work["execution"])
        self.assertEqual(work["execution"]["shell-session"], 16)
        self.assertEqual(work["activity"]["Runtime / messages processed"], 48)

    def test_zero_process_cost_is_measured_but_empty_byte_normalization_is_absent(self) -> None:
        trace = synthetic_work_trace(16, 1)
        metrics = trace.metrics["client"]
        metrics["after"]["process"] = metrics["before"]["process"].copy()
        summary = TR.resource_summary(trace, "client")
        for key in ("cpu_ms", "cpu_percent", "cpu_ms_per_mib", "rss_delta"):
            self.assertEqual(summary[key], 0)
        trace.stdout_bytes = 0
        self.assertIsNone(TR.resource_summary(trace, "client")["cpu_ms_per_mib"])

    def test_lossy_repeat_keeps_exact_bytes_and_loss_outside_valid_timing_medians(self) -> None:
        complete = synthetic_work_trace(16, 1)
        damaged = synthetic_work_trace(16, 2)
        damaged.lossy = True
        damaged.footer.update(attempted_events=12, dropped_events=4)
        rows = TR.collect_sweeps([complete, damaged], 20)[0]["rows"]
        self.assertEqual(rows[0]["runs"], 2)
        self.assertEqual(rows[0]["completion_p50"], complete.payload_ms)
        self.assertEqual(rows[0]["completion_min"], complete.payload_ms)
        self.assertEqual(rows[0]["completion_max"], complete.payload_ms)
        self.assertEqual(rows[0]["wall_rate"], complete.rate_mib_s)
        runs = TR.work_groups([complete, damaged])[0]
        self.assertEqual([TR.loss_summary(run)["dropped"] for run in runs], [0, 4])
        self.assertAlmostEqual(TR.loss_summary(damaged)["percent"], 100 / 3)
        self.assertEqual(TR.useful_bytes(damaged), 16 * MIB)
        # Independently captured process counters remain usable despite event loss.
        self.assertEqual(TR.resource_summary(damaged, "client")["cpu_ms"], 320)

    def test_delay_rows_pool_events_and_select_each_repeat_without_crossing_roles(self) -> None:
        traces = [synthetic_work_trace(16, repeat) for repeat in (1, 2)]
        sizes = TR.work_sizes(traces)
        work = {(id(trace), role): TR.work_metrics(trace, role)
                for trace in traces for role in ("client", "operator")}
        key = "Task first-poll / shell-session"
        for repeat, expected in (("pooled", {"client": 96, "operator": 192}),
                                 ("1", {"client": 32, "operator": 64}),
                                 ("2", {"client": 64, "operator": 128})):
            with self.subTest(repeat=repeat):
                rows = TR.delay_rows(sizes, work, key, repeat=repeat)
                self.assertEqual(len(rows), 2)
                self.assertEqual({row["role"]: row["histogram"]["count"] for row in rows},
                                 expected)
                for row in rows:
                    histogram = row["histogram"]
                    self.assertEqual(sum(histogram["buckets"]), histogram["count"])
                    self.assertEqual(TR.histogram_percentiles(histogram)["p50"],
                                     {"low_ns": 513, "high_ns": 1024})

    def test_delay_rows_keep_empty_detailed_samples_distinct_from_missing_timing(self) -> None:
        detailed = synthetic_work_trace(16, 1)
        basic = synthetic_work_trace(16, 2, "basic")
        for snapshot in ("before", "after"):
            detailed.metrics["client"][snapshot]["engine"]["tasks"][0][
                "wait_histogram"] = histogram_fixture({})
        traces = [detailed, basic]
        sizes = TR.work_sizes(traces)
        work = {(id(trace), role): TR.work_metrics(trace, role)
                for trace in traces for role in ("client", "operator")}
        key = "Task first-poll / shell-session"
        selected = {}
        for repeat in ("pooled", "1", "2"):
            rows = TR.delay_rows(sizes, work, key, repeat=repeat)
            selected[repeat] = next(row for row in rows if row["role"] == "client")
        self.assertEqual(selected["pooled"]["histogram"]["count"], 0)
        self.assertEqual(selected["1"]["histogram"]["count"], 0)
        self.assertIsNone(selected["2"]["histogram"])
        self.assertNotEqual(selected["1"]["status"], selected["2"]["status"])


class IntegrityAndMetricsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(tempfile.mkdtemp(prefix="trace-metrics-test-"))
        self.addCleanup(shutil.rmtree, self.directory)
        self.path = self.directory / "run.jsonl"

    def write_events(self, events: list[dict]) -> Path:
        self.path.write_text("\n".join(json.dumps(event) for event in events) + "\n")
        return self.path

    def bundle(self, level: str = "detailed", mutate=None) -> Path:
        events = version_two()
        events[0].update({"run_id": "run-123", "build": "build-1"})
        for role in ("client", "operator"):
            filename = f"run.{role}.metrics.json"
            events[0][f"{role}_metrics"] = filename
            events[0][f"{role}_metrics_level"] = level
            data = metrics_fixture(role, level, 1_000_000_000 if role == "client" else 2_000_000_000)
            if mutate is not None and role == "client":
                mutate(data)
            (self.directory / filename).write_text(json.dumps(data))
        return self.write_events(events)

    def test_complete_footer_preserves_payload_math_and_probe_alignment(self) -> None:
        trace = TR.load_trace(self.write_events(version_two()))
        self.assertEqual(trace.payload_ms, 10)
        self.assertEqual(trace.write_total_ms, 10)
        self.assertEqual(trace.probe_start_wall_ms, 1010)
        self.assertEqual(trace.probe_end_wall_ms, 1020)
        self.assertEqual(trace.end_ms, 40)
        self.assertAlmostEqual(trace.rate_mib_s, 8192 / MIB / 0.01)
        self.assertEqual(trace.footer["dropped_events"], 0)
        self.assertEqual(trace.footer["attempted_events"], trace.footer["written_events"])

    def test_loss_uses_exact_totals_and_never_fifo_pairs_missing_chunks(self) -> None:
        events = down_events()
        # A surviving receive precedes the write belonging to a dropped receive.
        events.pop(4)
        events[4]["t_ns"] = 25_000_000
        events[5]["kind"] = "stdout"
        events[5]["chunk_id"] = 1
        events[6]["kind"] = "stdout"
        events[6]["chunk_id"] = 1
        events[6]["t_ns"] = 30_000_000
        events = version_two(events, dropped=1)
        events[-1].update(stdout_bytes=8192, stderr_bytes=0)
        trace = TR.load_trace(self.write_events(events))
        self.assertEqual(trace.stdout_bytes, 8192)
        self.assertEqual(len(trace.chunks), 1)
        self.assertEqual(trace.chunks[0].write_ms, 10)
        self.assertEqual(TR.expected_lines(trace, None), ["out 8.0 KiB · OK"])
        self.assertIsNone(trace.payload_ms)
        self.assertIsNone(trace.rate_mib_s)
        self.assertIsNone(TR.flow_rate(trace, 20))
        self.assertIsNone(TR.time_parts(trace, 20))
        self.assertEqual(TR.bucket_rates(trace, 0.01), [])
        self.assertEqual(TR.pauses(trace, 20), [])
        self.assertEqual(TR.direction_rows(trace, 20), [])
        trace.pairs = [TR.Pair(0, 0, 10, 1, "stdout", wall_sent_ms=1000)]
        baseline = make_trace(pairs=[TR.Pair(0, 0, 5, 1, "stdout", wall_sent_ms=1000)])
        TR.apply_residuals(trace, baseline, 50)
        self.assertIsNone(trace.pairs[0].residual_ms)

    def test_missing_footer_truncation_and_bad_counts_are_errors(self) -> None:
        for mutation in (
            lambda events: events.pop(),
            lambda events: events[-1].update(written_events=999),
            lambda events: events[-1].update(attempted_events=999),
            lambda events: events[-1].update(stdout_bytes=123),
            lambda events: events[-1].update(outcome="failed"),
            lambda events: events[2].update(event_id=events[1]["event_id"]),
        ):
            with self.subTest(mutation=mutation):
                events = version_two()
                mutation(events)
                with self.assertRaises(SystemExit):
                    TR.load_trace(self.write_events(events))
        self.write_events(version_two())
        with self.path.open("a") as output:
            output.write('{"t_ns":')
        with self.assertRaisesRegex(SystemExit, "footer"):
            TR.load_trace(self.path)

    def test_client_operator_cost_uses_own_intervals_and_endpoint_gauges(self) -> None:
        trace = TR.load_trace(self.bundle())
        for role, interval_ms, percent in (("client", 1000, 200), ("operator", 2000, 100)):
            with self.subTest(role=role):
                cost = TR.resource_summary(trace, role)
                self.assertEqual(cost["interval_ms"], interval_ms)
                self.assertEqual(cost["cpu_ms"], 2000)
                self.assertEqual(cost["cpu_percent"], percent)
                self.assertEqual(cost["cpu_ms_per_mib"], 2000 / (8192 / MIB))
                self.assertEqual((cost["rss_before"], cost["rss_after"], cost["rss_delta"]),
                                 (4096, 3072, -1024))

    def test_off_basic_and_capability_omissions_are_not_measured_zeros(self) -> None:
        for level in ("off", "basic"):
            trace = TR.load_trace(self.bundle(level))
            work = TR.work_metrics(trace, "client")
            self.assertEqual(work["level"], level)
            self.assertEqual(work["execution"], {})
            self.assertEqual(work["delays"], {})
            self.assertEqual(work["pending"], {})
            if level == "off":
                self.assertEqual(work["activity"], {})
            else:
                self.assertEqual(work["activity"]["Tasks / shell-session / created"], 1)

        def unsupported(data):
            data["capabilities"].update(process_cpu=False, rss=False, threads=False)
            data["before"]["process"] = {}
            data["after"]["process"] = {}

        trace = TR.load_trace(self.bundle("off", unsupported))
        cost = TR.resource_summary(trace, "client")
        for key in ("cpu_ms", "cpu_ms_per_mib", "cpu_percent",
                    "rss_before", "rss_after", "rss_delta"):
            self.assertIsNone(cost[key])
        self.assertIsNone(TR.resource_summary(make_trace(), "client"))

    def test_empty_detailed_histograms_are_distinct_from_basic_omission(self) -> None:
        def empty(data):
            for snapshot in (data["before"], data["after"]):
                snapshot["engine"]["tasks"][0]["wait_histogram"] = histogram_fixture({})
            data["after"]["engine"] = data["before"]["engine"]

        trace = TR.load_trace(self.bundle(mutate=empty))
        work = TR.work_metrics(trace, "client")
        self.assertEqual(work["level"], "detailed")
        self.assertEqual(work["execution"]["shell-session"], 0)
        self.assertEqual(work["activity"]["Tasks / shell-session / created"], 0)
        histogram = work["delays"]["Task first-poll / shell-session"]
        self.assertEqual(histogram["count"], 0)
        self.assertTrue(all(bound is None
                            for bound in TR.histogram_percentiles(histogram).values()))
        basic = TR.work_metrics(TR.load_trace(self.bundle("basic")), "client")
        self.assertNotIn("Task first-poll / shell-session", basic["delays"])

    def test_phase_timeline_keeps_local_writes_on_an_overlapping_lane(self) -> None:
        trace = TR.load_trace(self.bundle())
        segments = TR.phase_segments(trace)
        session = [(part["start_ms"], part["end_ms"])
                   for part in segments if part["lane"] == "session"]
        writes = [(part["start_ms"], part["end_ms"])
                  for part in segments if part["lane"] == "writes"]
        self.assertEqual(session, [(0, 1), (1, 2), (2, 3), (3, 10), (10, 20), (25, 30)])
        self.assertEqual(writes, [(10, 15), (20, 25)])
        self.assertEqual(sum(end - start for start, end in writes), 10)
        self.assertLess(writes[0][0], session[4][1])
        self.assertGreater(writes[0][1], session[4][0])

    def test_loss_summary_keeps_attempted_denominator_and_safe_write_samples(self) -> None:
        trace = TR.load_trace(self.write_events(version_two(dropped=2)))
        loss = TR.loss_summary(trace)
        self.assertEqual(loss["attempted"], 10)
        self.assertEqual(loss["dropped"], 2)
        self.assertEqual(loss["percent"], 20)
        self.assertEqual((loss["high_water"], loss["capacity"]), (8, 65536))
        self.assertEqual(TR.phase_segments(trace), [
            part for part in TR.phase_segments(trace) if part["lane"] == "writes"
        ])
        self.assertEqual([(part["start_ms"], part["end_ms"])
                          for part in TR.phase_segments(trace)], [(10, 15), (20, 25)])
        self.assertEqual(TR.useful_bytes(trace), 8192)
        trace.footer.update(attempted_events=0, written_events=0, dropped_events=0)
        self.assertIsNone(TR.loss_summary(trace)["percent"])
        self.assertIsNone(TR.loss_summary(make_trace()))

    def test_invalid_sidecars_fail_instead_of_showing_zero_cost(self) -> None:
        mutations = (
            lambda data: data.update(schema_version=9),
            lambda data: data.update(run_id="another-run"),
            lambda data: data.update(role="member"),
            lambda data: data.update(build="other-build"),
            lambda data: data["process"].update(instance_id=""),
            lambda data: data["after"].update(capture_start_ns=0),
            lambda data: data["after"].update(metrics_generation=8),
            lambda data: data["after"]["engine"]["tasks"][0].update(spawned=0),
            lambda data: data["after"]["process"].update(cpu_user_ns=-1),
        )
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                with self.assertRaises(SystemExit):
                    TR.load_trace(self.bundle(mutate=mutation))
        path = self.bundle()
        (self.directory / "run.operator.metrics.json").unlink()
        with self.assertRaisesRegex(SystemExit, "operator metrics sidecar"):
            TR.load_trace(path)
        path = self.bundle()
        (self.directory / "run.client.metrics.json").write_text("{broken")
        with self.assertRaisesRegex(SystemExit, "client metrics sidecar"):
            TR.load_trace(path)

    def test_lossy_probe_keeps_sequence_alignment_without_inventing_misses(self) -> None:
        events = version_two([
            down_events()[0],
            {"t_ns": 1_000_000, "dir": "probe", "phase": "sent", "bytes": 8, "seq": 0},
            {"t_ns": 2_000_000, "dir": "probe", "phase": "sent", "bytes": 8, "seq": 1},
            {"t_ns": 8_000_000, "dir": "probe", "phase": "recv", "bytes": 8, "seq": 1},
        ], dropped=1)
        samples = TR.load_probe(self.write_events(events))
        self.assertIsNone(samples[0].rtt_ms)
        self.assertFalse(samples[0].missed)
        self.assertEqual(samples[1].rtt_ms, 6)
        self.assertEqual(samples[1].sent_wall_ms, 1002)
        trace = make_trace(probe_samples=samples)
        self.assertIn("Control probe event loss", " ".join(TR.quality_lines(trace)))

    def test_sweeps_keep_direction_and_source_separate(self) -> None:
        traces = [
            make_trace(direction=direction, source=source,
                       bench={"group": "same", "mib": 1, "size_bytes": MIB})
            for direction, source in (("up", "local"), ("down", "zero"), ("down", "file"))
        ]
        sweeps = TR.collect_sweeps(traces, 20)
        self.assertEqual(len(sweeps), 3)
        self.assertEqual({(s["direction"], s["source"]) for s in sweeps},
                         {("up", "local"), ("down", "zero"), ("down", "file")})


if __name__ == "__main__":
    unittest.main()
