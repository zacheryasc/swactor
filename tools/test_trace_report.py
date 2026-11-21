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
        donut = TR.time_donut(trace, 20)
        self.assertIn("donut", donut)
        self.assertIn("conic-gradient", donut)
        self.assertIn("moving", donut)
        self.assertIn("paused", donut)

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

    def test_sweep_html_and_text_include_the_matrix(self) -> None:
        traces = [
            self.sweep_trace(1, 1, 1000, 500),
            self.sweep_trace(1, 2, 2000, 1500),
            self.sweep_trace(2, 1, 4000, 1000),
        ]
        sweeps = TR.collect_sweeps(traces, 20)
        html = TR.sweep_section(sweeps[0], 0)
        self.assertIn("<h2>Transfer sweep</h2>", html)
        self.assertIn("sweepChart0", html)
        self.assertIn("1 MiB", html)
        self.assertIn("1.50 s", html)
        self.assertIn("1.00 s – 2.00 s", html)
        text = TR.render_sweeps(sweeps)
        self.assertIn("sweep g", text)
        self.assertIn("1 MiB", text)
        self.assertIn("2 MiB", text)

    def test_knob_sweep_groups_values_and_medians_cpu(self) -> None:
        traces = []
        for value, cpu, runq in [(1, 90.0, 120.0), (2, 140.0, 480.0)]:
            trace = self.sweep_trace(1, 1, 1000, 0)
            trace.name = f"threads-{value}"
            trace.bench["knob"] = "threads"
            trace.bench["knob_value"] = value
            trace.cell = {"cpu_pct": cpu, "runqueue_ms_per_s": runq, "rss_bytes": 1024}
            traces.append(trace)
        traces.append(self.sweep_trace(1, 1, 1200, 0))
        sweeps = TR.collect_sweeps(traces, 20)
        self.assertEqual(len(sweeps), 1)
        rows = sweeps[0]["rows"]
        self.assertEqual([row["knob_value"] for row in rows], [1, 2, None])
        self.assertEqual(rows[0]["cpu_pct"], 90.0)
        self.assertEqual(rows[1]["runqueue_ms_per_s"], 480.0)
        html = TR.sweep_section(sweeps[0], 0)
        self.assertIn("threads=1", html)
        self.assertIn("threads=2", html)
        self.assertIn("Member daemon cost", html)
        text = TR.render_sweeps(sweeps)
        self.assertIn("threads={1, 2}", text)
        self.assertIn("Member daemon cost", text)

    def test_full_html_has_all_views_and_defaults_to_largest_run(self) -> None:
        traces = [
            self.sweep_trace(1, 1, 1000, 500),
            self.sweep_trace(2, 1, 4000, 1000),
        ]
        html = TR.build_html(traces, pause_ms=20, skip=0, expected=None, baseline=None, bucket_s=0.25)
        for marker in [
            'id="sweepChart0"',
            'id="cumulative"',
            'id="gapEcdf"',
            'id="probeTimeline"',
            'id="flowBody"',
            "Individual runs (2)",
            '"default_selected":"s2-1"',
        ]:
            self.assertIn(marker, html)


if __name__ == "__main__":
    unittest.main()
