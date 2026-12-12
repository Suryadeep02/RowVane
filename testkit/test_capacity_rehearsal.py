import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
sys.path.insert(0, str(EXAMPLES))

from capacity_rehearsal import WriterRun, admission_summary, expected_rows, next_changes, pace_arrivals, pressure_delta, run_rehearsal, run_writer
from capacity_rehearsal import request as native_request


class CapacityModelTest(unittest.TestCase):
    def test_model_keeps_null_and_signed_values_and_removes_empty_groups(self):
        rows = expected_rows({0: (7, None), 1: (7, None), 3: (9, -12), 8: (9, 4)})
        self.assertEqual(rows, [
            {"values": [{"type": "int64", "value": "7"}, {"type": "int128", "value": None},
                        {"type": "int128", "value": "2"}], "multiplicity": "1"},
            {"values": [{"type": "int64", "value": "9"}, {"type": "int128", "value": "-8"},
                        {"type": "int128", "value": "2"}], "multiplicity": "1"},
        ])
        self.assertEqual(expected_rows({}), [])

    def test_writer_keys_do_not_overlap_and_changes_include_deletes_and_reinserts(self):
        first = dict(next_changes(writer=0, sequence=1, batch_size=8))
        second = dict(next_changes(writer=1, sequence=1, batch_size=8))
        later = dict(next_changes(writer=0, sequence=2, batch_size=8))
        self.assertFalse(first.keys() & second.keys())
        deleted = {key for key, row in first.items() if row is None}
        self.assertTrue(deleted)
        self.assertTrue(all(later[key] is not None for key in deleted))

    def test_schedules_report_unattempted_and_refused_batches_separately(self):
        metrics = admission_summary([1_000_000, 9_000_000, 3_000_000], [
            {"http_status": 503, "code": "QUEUE_FULL"},
        ], scheduled=6)
        self.assertEqual(metrics, {
            "scheduled": 6, "offered": 4, "accepted": 3, "refused": 1,
            "unattempted": 2, "refusals": [{"http_status": 503, "code": "QUEUE_FULL"}],
            "accepted_latency_ms": {"p50": 3.0, "p95": 9.0, "p99": 9.0},
        })
        self.assertIsNone(admission_summary([], [], scheduled=1)["accepted_latency_ms"])

    def test_indeterminate_reply_never_increments_definite_refusals(self):
        writer = WriterRun([], None, None, None)
        with patch("capacity_rehearsal.request", return_value=(503, {"error": {"code": "OUTCOME_UNKNOWN"}})) as send:
            with self.assertRaisesRegex(RuntimeError, "indeterminate"):
                run_writer({}, "writer", 0, "table", range(1, 4), 8, writer)
            send.assert_called_once()
        self.assertIsNone(writer.refusal)
        self.assertIsNone(writer.latest_receipt)


class PacedArrivalTest(unittest.TestCase):
    def run_schedule(self, delays, *, slots=5, writer=0, writers=1, rate=10, refusal=None, initial_ms=0):
        clock_ns = initial_ms * 1_000_000
        offered = []

        def wait(seconds):
            nonlocal clock_ns
            clock_ns += round(seconds * 1_000_000_000)

        def offer(sequence):
            offered.append((sequence, clock_ns // 1_000_000))
            wait(delays.get(sequence, 0) / 1000)
            return sequence != refusal

        counts = pace_arrivals(writer, writers, slots, 0, rate, offer, clock=lambda: clock_ns, wait=wait)
        return counts, offered

    def test_stall_counts_missed_windows_without_advancing_the_producer_sequence(self):
        counts, offered = self.run_schedule({1: 250})
        self.assertEqual(offered, [(1, 0), (2, 250), (3, 300), (4, 400)])
        self.assertEqual((counts.offered, counts.missed, counts.unattempted_after_refusal), (4, 1, 0))
        self.assertEqual(counts.max_lateness_ns, 50_000_000)

    def test_writer_slots_are_staggered_at_the_aggregate_rate(self):
        counts, offered = self.run_schedule({}, writer=1, writers=4, rate=20, slots=3)
        self.assertEqual(offered, [(1, 50), (2, 250), (3, 450)])
        self.assertEqual((counts.offered, counts.missed, counts.max_lateness_ns), (3, 0, 0))

    def test_refusal_marks_remaining_windows_with_a_distinct_reason(self):
        counts, offered = self.run_schedule({1: 250}, refusal=2)
        self.assertEqual(offered, [(1, 0), (2, 250)])
        self.assertEqual((counts.offered, counts.missed, counts.unattempted_after_refusal), (2, 1, 2))

    def test_windows_expired_before_receiving_a_refusal_are_still_missed(self):
        for delay, missed, skipped in [(199, 0, 4), (200, 1, 3), (250, 1, 3), (550, 4, 0)]:
            with self.subTest(delay=delay):
                counts, offered = self.run_schedule({1: delay}, refusal=1)
                self.assertEqual(offered, [(1, 0)])
                self.assertEqual((counts.missed, counts.unattempted_after_refusal), (missed, skipped))

    def test_already_elapsed_schedule_does_not_burst_traffic(self):
        counts, offered = self.run_schedule({}, initial_ms=501)
        self.assertEqual(offered, [])
        self.assertEqual((counts.offered, counts.missed, counts.unattempted_after_refusal), (0, 5, 0))
        self.assertIsNone(counts.max_lateness_ns)

    def test_interval_requires_one_run_and_exact_weighted_sync_widths(self):
        bounds = [100, 250, 500, 1000, 2000, 5000, 10_000, 50_000, 100_000, 500_000, 2_000_000, None]

        def pressure(commit, admissions, refusals, single, grouped):
            return {
                "instance_id": "one", "run_id": "original", "published_commit": str(commit),
                "direct_queue": {
                    "waiting": "0", "admitted": str(admissions), "refused_full": str(refusals),
                    "waits": [{"upper_micros": bound, "count": str(admissions if index == 3 else 0)}
                              for index, bound in enumerate(bounds)],
                },
                "wal_data_syncs_by_width": [str(single), str(grouped), *("0",) * 14],
            }

        start = pressure(20, 10, 0, 10, 0)
        end = pressure(23, 14, 1, 11, 1)
        traffic = {"offered": 5, "accepted": 3}
        interval = pressure_delta(start, end, traffic)
        self.assertEqual((interval["admitted"], interval["refused_full"]), (4, 1))
        self.assertEqual(interval["wal_data_syncs_by_width"][:2], [1, 1])
        with self.assertRaisesRegex(RuntimeError, "changed runs"):
            pressure_delta(start, {**end, "run_id": "retired"}, traffic)
        with self.assertRaisesRegex(RuntimeError, "durable writes"):
            pressure_delta(start, pressure(23, 14, 1, 11, 2), traffic)

    def test_reader_refresh_keeps_using_the_original_handle_on_long_schedules(self):
        from capacity_rehearsal import keep_pinned

        pinned = {"handle": "original"}
        expected = ["fixture"]
        with (patch("capacity_rehearsal.verify_pinned_export") as export,
              patch("threading.Event.wait", side_effect=[False, False, False, True]) as wait):
            from threading import Event
            keep_pinned({}, pinned, expected, Event())
        self.assertEqual(wait.call_count, 4)
        self.assertTrue(all(call.args == (10,) for call in wait.call_args_list))
        self.assertEqual(export.call_count, 3)
        self.assertTrue(all(call.args == ({}, pinned, expected) for call in export.call_args_list))


class NativeCapacityTest(unittest.TestCase):
    def test_paced_end_is_checked_before_the_probe_can_replace_an_incorrect_row(self):
        daemon = os.environ.get("ROWVANE_DAEMON")
        if not daemon:
            self.skipTest("set ROWVANE_DAEMON to run against a native daemon")
        options = SimpleNamespace(rows=270, writers=1, batches=4, batch_size=1, group_commit=False,
                                  include_checkpoint_profile=False, arrivals_per_second=5)
        injected = []

        def send(session, method, path, payload=None, **kwargs):
            if path == "/transactions" and payload and payload["sequence"] == "4":
                mutation = payload["mutations"][0]
                if mutation["op"] == "delete":
                    payload["mutations"][0] = {"op": "upsert", "table_id": mutation["table_id"], "row": [
                        {"type": "int64", "value": "0"}, {"type": "int64", "value": "7"}, {"type": "int64", "value": "500"},
                    ]}
                    injected.append(True)
            return native_request(session, method, path, payload, **kwargs)

        with tempfile.TemporaryDirectory() as scratch, patch("capacity_rehearsal.request", side_effect=send):
            with self.assertRaisesRegex(RuntimeError, "report differs from the independent workload model"):
                run_rehearsal(Path(daemon), Path(scratch) / "workspace", options)
        self.assertTrue(injected)

    def test_paced_report_reconciles_arrivals_and_writer_pressure_separately_from_the_probe(self):
        daemon = os.environ.get("ROWVANE_DAEMON")
        if not daemon:
            self.skipTest("set ROWVANE_DAEMON to run against a native daemon")
        process = subprocess.run([
            sys.executable, "-B", str(EXAMPLES / "capacity_rehearsal.py"), "--daemon", daemon,
            "--rows", "270", "--writers", "2", "--batches", "6", "--batch-size", "4", "--arrivals-per-second", "40",
        ], capture_output=True, text=True, timeout=50)
        self.assertEqual(process.returncode, 0, process.stderr)
        report = json.loads(process.stdout)
        self.assertEqual(report["format"], "rowvane-capacity-rehearsal-v3")
        self.assertEqual(report["profile"]["arrivals_per_second"], 40)
        traffic, pacing = report["traffic"], report["pacing"]
        self.assertEqual(traffic["scheduled"], 12)
        self.assertEqual(traffic["scheduled"], traffic["offered"] + pacing["missed_windows"] + pacing["unattempted_after_refusal"])
        self.assertEqual(traffic["accepted"], traffic["offered"])
        self.assertGreater(traffic["accepted"], 0)
        pressure = pacing["writer_pressure"]
        self.assertEqual(sum(width * count for width, count in enumerate(pressure["wal_data_syncs_by_width"], 1)), traffic["accepted"])
        self.assertEqual(sum(bucket["count"] for bucket in pressure["waits"]), pressure["admitted"])
        self.assertEqual(pressure["admitted"], traffic["accepted"])
        self.assertEqual(int(report["cuts"]["final"]) - int(report["cuts"]["pinned"]), traffic["accepted"] + 1)
        self.assertEqual(report["verified"]["recovery_probe_replayed"], True)
        self.assertEqual(report["cuts"]["final"], report["cuts"]["recovered"])

    def test_opt_in_report_keeps_the_exact_manual_checkpoint_and_legacy_shape(self):
        daemon = os.environ.get("ROWVANE_DAEMON")
        if not daemon:
            self.skipTest("set ROWVANE_DAEMON to run against a native daemon")
        process = subprocess.run([
            sys.executable, "-B", str(EXAMPLES / "capacity_rehearsal.py"), "--daemon", daemon,
            "--rows", "270", "--writers", "2", "--batches", "5", "--include-checkpoint-profile",
        ], capture_output=True, text=True, timeout=50)
        self.assertEqual(process.returncode, 0, process.stderr)
        report = json.loads(process.stdout)
        self.assertEqual(report["format"], "rowvane-capacity-rehearsal-v2")
        profile = report["checkpoint_profile"]
        self.assertEqual(profile["cut"], report["cuts"]["checkpoint"])
        self.assertEqual(profile["trigger"], "manual")
        self.assertEqual(profile["phases"]["candidate"]["verification"], "digest")
        self.assertLessEqual(int(profile["elapsed_nanos"]) / 1e6, report["milliseconds"]["checkpoint"])
        self.assertEqual(report["traffic"]["accepted"], 10)
        self.assertEqual(report["verified"]["recovered_receipts"], 2)

    def test_real_daemon_preserves_pinned_results_and_recovers_writer_receipts(self):
        daemon = os.environ.get("ROWVANE_DAEMON")
        if not daemon:
            self.skipTest("set ROWVANE_DAEMON to run against a native daemon")
        for group_commit in ([], ["--group-commit"]):
            with self.subTest(group_commit=bool(group_commit)):
                process = subprocess.run([
                    sys.executable, "-B", str(EXAMPLES / "capacity_rehearsal.py"), "--daemon", daemon,
                    "--rows", "270", "--writers", "3", "--batches", "5", "--batch-size", "4", *group_commit,
                ], capture_output=True, text=True, timeout=50)
                self.assertEqual(process.returncode, 0, process.stderr + process.stdout)
                report = json.loads(process.stdout)
                self.assertEqual(report["format"], "rowvane-capacity-rehearsal-v1")
                self.assertNotIn("checkpoint_profile", report)
                self.assertEqual(report["profile"], {"rows": 270, "writers": 3, "batches_per_writer": 5,
                                                   "changes_per_batch": 4, "group_commit": bool(group_commit)})
                self.assertEqual(report["traffic"]["accepted"], 15)
                self.assertEqual(report["traffic"]["refused"], 0)
                self.assertEqual(report["verified"]["seed_groups"], 137)
                self.assertEqual(report["verified"]["recovered_receipts"], 3)
                self.assertGreaterEqual(report["verified"]["post_checkpoint_commits"], 3)
                self.assertEqual(report["verified"]["replayed_frames"], report["verified"]["post_checkpoint_commits"])
                self.assertTrue(report["verified"]["old_lease_retired"])
                self.assertLess(int(report["cuts"]["pinned"]), int(report["cuts"]["final"]))
                self.assertEqual(report["cuts"]["final"], report["cuts"]["recovered"])
                self.assertGreater(report["native_child_peak_rss_bytes"], 0)
                self.assertGreater(report["storage"]["engine_bytes"], 0)


if __name__ == "__main__":
    unittest.main()
