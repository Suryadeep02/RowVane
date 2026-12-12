import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
sys.path.insert(0, str(EXAMPLES))

from capacity_rehearsal import WriterRun, admission_summary, expected_rows, next_changes, run_writer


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


class NativeCapacityTest(unittest.TestCase):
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
