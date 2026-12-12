from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from examples import rehearse_event_time as event_time


ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "examples" / "rehearse_event_time.py"
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()
SCHEMA = {
    "format": "rowvane-report-schema-v1",
    "tables": [{"name": "events", "primary_key": "id", "columns": [
        {"name": "id", "type": "int64", "nullable": False},
        {"name": "seen_at", "type": "timestamp_utc", "nullable": False},
    ]}],
}
SQL = "SELECT id FROM events WHERE ROLLING_LAST(seen_at, 10000000, 5000000)"


def row(key):
    return {"values": [key], "multiplicity": "1"}


def scenario():
    def delivery(name, partition, key, time):
        return {"name": name, "kind": "delivery", "partition": partition,
                "events": [{"revision": "1", "op": "upsert", "values": [key, time]}],
                "expect": {"readiness": "waiting", "rows": [row("1")]}}

    def watermark(name, partition, time):
        return {"name": name, "kind": "watermark", "partition": partition, "time": time,
                "expect": {"readiness": "waiting", "rows": [row("1")]}}

    return {
        "format": "rowvane-event-time-rehearsal-v1", "source_table": "events", "initial_clock": "20000000",
        "requirements": {"offsets": ["1", "1"], "watermark": "25000000", "rolling_time": "26000000"},
        "steps": [
            delivery("Current row", 0, "1", "11000000"), delivery("Buffered row", 1, "2", "24000000"),
            watermark("First partition reaches target", 0, "26000000"),
            watermark("Second partition remains behind", 1, "18000000"),
            watermark("Both partition watermarks are ready", 1, "25000000"),
            {"name": "Advance evaluation clock", "kind": "clock", "time": "26000000",
             "retry_after_restart": True, "expect": {"readiness": "ready", "rows": [row("2")]}},
        ],
    }


class EventTimeRehearsalTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema = self.root / "schema.json"
        self.schema.write_text(json.dumps(SCHEMA), encoding="utf-8")
        self.sql = self.root / "report.sql"
        self.sql.write_text(SQL, encoding="utf-8")
        self.history = self.root / "scenario.json"
        self.history.write_text(json.dumps(scenario()), encoding="utf-8")

    def run_helper(self, *args):
        return subprocess.run(
            [sys.executable, "-B", HELPER, "run", "--daemon", DAEMON, "--schema", self.schema,
             "--sql", self.sql, "--scenario", self.history, *args],
            text=True, capture_output=True, timeout=45,
        )

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_both_watermarks_can_be_ready_before_the_clock_and_exact_membership_exchange(self):
        result = self.run_helper()
        self.assertEqual(result.returncode, 0, result.stderr)
        evidence = json.loads(result.stdout)
        self.assertEqual(evidence["format"], "rowvane-event-time-rehearsal-result-v1")
        self.assertEqual(evidence["outcome"], "matched")
        first, _, fast, slow, both, advanced = evidence["steps"]
        self.assertEqual(first["positions"], [{"partition": 0, "offset": "1", "status": "ready"},
                                             {"partition": 1, "offset": "0", "status": "waiting"}])
        self.assertEqual(fast["watermark"], {"observed": None, "status": "waiting"})
        self.assertEqual(slow["watermark"], {"observed": "18000000", "status": "waiting"})
        self.assertEqual(both["watermark"], {"observed": "25000000", "status": "ready"})
        self.assertEqual(both["rolling_clock"], {"observed": "20000000", "status": "waiting"})
        self.assertEqual(both["delta"], {"added": [], "removed": []})
        self.assertEqual(advanced["readiness"], "ready")
        self.assertEqual(advanced["delta"], {"added": [row("2")], "removed": [row("1")]})
        self.assertEqual(advanced["retry_after_restart"], "receipt_and_result_matched")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_early_readiness_assumption_is_a_counterexample_with_a_portable_prefix(self):
        wrong = scenario()
        wrong["steps"][4]["expect"]["readiness"] = "ready"
        self.history.write_text(json.dumps(wrong), encoding="utf-8")
        witness = self.root / "prefix.json"
        result = self.run_helper("--counterexample-output", witness)
        self.assertEqual(result.returncode, 2, result.stderr)
        evidence = json.loads(result.stdout)
        self.assertEqual(evidence["outcome"], "counterexample")
        self.assertEqual(len(evidence["steps"]), 5)
        self.assertEqual(evidence["steps"][-1]["readiness"], "waiting")
        self.assertEqual(evidence["steps"][-1]["expected_readiness"], "ready")
        self.assertEqual(witness.stat().st_mode & 0o777, 0o600)
        self.history.write_text(witness.read_text(encoding="utf-8"), encoding="utf-8")
        self.assertEqual(self.run_helper().returncode, 2)

    def test_readiness_rejects_an_overall_decision_inconsistent_with_its_requirements(self):
        at = {"instance_id": "workspace", "run_id": "run", "published_commit": "9"}
        expected = scenario()
        wanted = event_time.prerequisites(expected, "source", at["instance_id"])
        clock = {"time": event_time.utc("20000000"), "sequence": "1"}
        report = {
            **at, "requirements_version": "3", "lineage": {"kind": "original"}, "status": "ready",
            "positions": [{**item, "table_id": "table", "state": "reached", "high_water": "1", "partition_ended": False}
                          for item in wanted["positions"]],
            "watermarks": [{**wanted["watermarks"][0], "table_id": "table", "state": "reached",
                            "observed_watermark": event_time.utc("25000000"), "source_complete": False}],
            "rolling_clocks": [{**wanted["rolling_clocks"][0], "table_id": "table", "state": "waiting",
                                "observed_clock": clock}],
        }
        with (patch.object(event_time.report, "call", return_value={**at, "report": report}),
              self.assertRaisesRegex(event_time.report.DraftError, "readiness states")):
            event_time.readiness({}, wanted, at, "table", [1, 1], ["26000000", "25000000"], clock)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_rolling_window_edges_keep_exact_clock_and_buffer_membership(self):
        example = scenario()
        example["requirements"] = {"offsets": ["1"], "watermark": "25000000", "rolling_time": "25000000"}
        example["steps"] = [
            {"name": "An expired event refuses the whole batch", "kind": "delivery", "partition": 0, "events": [
                {"revision": "1", "op": "upsert", "values": ["2", "20000000"]},
                {"revision": "1", "op": "upsert", "values": ["1", "10000000"]},
            ], "expected_rejection": "WINDOW_EXPIRED", "expect": {"readiness": "waiting", "rows": []}},
            {"name": "One microsecond beyond the future buffer", "kind": "delivery", "partition": 0, "events": [
                {"revision": "1", "op": "upsert", "values": ["4", "25000001"]},
            ], "expected_rejection": "WINDOW_FUTURE_LIMIT", "expect": {"readiness": "waiting", "rows": []}},
            {"name": "Exact clock and inclusive buffer edge", "kind": "delivery", "partition": 0, "events": [
                {"revision": "1", "op": "upsert", "values": ["2", "20000000"]},
                {"revision": "1", "op": "upsert", "values": ["3", "25000000"]},
            ], "expect": {"readiness": "waiting", "rows": [row("2")]}},
            {"name": "Clock reaches the buffered event", "kind": "clock", "time": "25000000",
             "retry_after_restart": True, "expect": {"readiness": "waiting", "rows": [row("2"), row("3")]}},
        ]
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result = self.run_helper()
        self.assertEqual(result.returncode, 0, result.stderr)
        expired, future, initial, advanced = json.loads(result.stdout)["steps"]
        self.assertEqual(expired["rejection"], "WINDOW_EXPIRED")
        self.assertEqual(future["rejection"], "WINDOW_FUTURE_LIMIT")
        self.assertEqual(expired["commit"], future["commit"])
        self.assertEqual(future["positions"][0]["offset"], "0")
        self.assertEqual(initial["positions"][0]["offset"], "1")
        self.assertEqual(initial["delta"], {"added": [row("2")], "removed": []})
        self.assertEqual(advanced["delta"], {"added": [row("3")], "removed": []})
        self.assertEqual(advanced["readiness"], "waiting")

    def test_refused_preflight_cannot_change_a_key_marker_while_leaving_the_report_and_offset_fixed(self):
        from collections import Counter

        at = {"instance_id": "workspace", "run_id": "run", "published_commit": "7"}
        snapshot = event_time.report.Snapshot(at, "1", [], Counter())
        partition = {"high_water": "0", "latest_receipt": None, "latest_request_sha256": None}
        marker = {"state": "unseen", "revision": None}

        def rejected_check(*_arguments):
            marker.update(state="live", revision="1")
            raise event_time.source.SourceCheckError(409, "WINDOW_EXPIRED")

        with (patch.object(event_time.source, "partition_status", return_value=partition),
              patch.object(event_time.source, "preflight", side_effect=rejected_check),
              patch.object(event_time.source, "inspect_keys", side_effect=lambda *_arguments: [marker.copy()]),
              patch.object(event_time.report, "request", return_value=(409, {"error": {"code": "WINDOW_EXPIRED"}})),
              patch.object(event_time.report, "snapshot", return_value=snapshot),
              self.assertRaisesRegex(event_time.report.DraftError, "revision markers")):
            event_time.deliver({}, "view", "table", 0, snapshot, {"offset": "1"}, "WINDOW_EXPIRED")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_built_in_walkthrough_matches_the_fresh_native_fixture(self):
        sample = ROOT / "examples" / "event_time_rehearsal"
        actual = subprocess.run(
            [sys.executable, "-B", HELPER, "run", "--daemon", DAEMON, "--schema", sample / "schema.json",
             "--sql", sample / "report.sql", "--scenario", sample / "scenario.json", "--reviewed"],
            text=True, capture_output=True, timeout=45,
        )
        self.assertEqual(actual.returncode, 0, actual.stderr)
        recorded = (ROOT / "console" / "src" / "event-time-example.json").read_text(encoding="utf-8")
        self.assertEqual(json.loads(actual.stdout), json.loads(recorded))

    def draft_args(self):
        rule = self.root / "rule.txt"
        rule.write_text("Only publish after both partitions and the rolling clock reach the thresholds.\n", encoding="utf-8")
        self.sql.write_text(SQL + " /* local marker 91582135 */", encoding="utf-8")
        return ["draft", "--daemon", str(DAEMON), "--schema", str(self.schema), "--sql", str(self.sql),
                "--source-table", "events", "--initial-clock", "20000000", "--partitions", "2",
                "--rule-file", str(rule), "--model", "example-model"]

    def invoke(self, args):
        output, error = io.StringIO(), io.StringIO()
        with redirect_stdout(output), redirect_stderr(error):
            code = event_time.main(args)
        return code, output.getvalue(), error.getvalue()

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_ai_preview_shares_bound_window_geometry_only(self):
        with patch.object(event_time.report, "call_openai") as provider:
            status, output, error = self.invoke(self.draft_args() + ["--show-request"])
        provider.assert_not_called()
        self.assertEqual((status, error), (0, ""))
        self.assertNotIn("91582135", output)
        request = json.loads(output)
        self.assertIs(request["store"], False)
        self.assertNotIn("tools", request)
        context = json.loads(request["input"])
        self.assertEqual(set(context), {"schema", "rule", "source_table", "initial_clock", "partitions",
                                        "report_columns", "rolling_window"})
        self.assertEqual(context["rolling_window"], {
            "column": "seen_at", "horizon_microseconds": "10000000", "future_buffer_microseconds": "5000000",
        })

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_ai_draft_executes_the_proposed_hypothesis_and_keeps_a_private_counterexample_scenario(self):
        output = self.root / "proposal.json"
        wrong = scenario()
        wrong["steps"][4]["expect"]["readiness"] = "ready"
        proposal = {key: wrong[key] for key in ("requirements", "steps")}
        response = {"status": "completed", "output": [{
            "type": "message", "status": "completed", "role": "assistant",
            "content": [{"type": "output_text", "text": json.dumps(proposal)}],
        }]}
        with (patch.object(event_time.report, "call_openai", return_value=response) as provider,
              patch.dict(os.environ, {"OPENAI_API_KEY": "synthetic-test-key"})):
            code, stdout, stderr = self.invoke(self.draft_args() + ["--send", "--output", str(output)])
        provider.assert_called_once()
        self.assertEqual((code, stderr), (2, ""))
        self.assertEqual(json.loads(stdout)["outcome"], "counterexample")
        self.assertEqual(json.loads(stdout)["expectations"], "unreviewed")
        self.assertEqual(json.loads(output.read_text(encoding="utf-8")), wrong)
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)
