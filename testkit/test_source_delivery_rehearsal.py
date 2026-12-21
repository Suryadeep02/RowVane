from collections import Counter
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

from examples import rehearse_source_delivery


ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "examples" / "rehearse_source_delivery.py"
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()
SCHEMA = {
    "format": "rowvane-report-schema-v1",
    "tables": [{
        "name": "deliveries", "primary_key": "id", "columns": [
            {"name": "id", "type": "int64", "nullable": False},
            {"name": "warehouse", "type": "text", "nullable": False},
            {"name": "amount", "type": "int64", "nullable": False},
        ],
    }],
}
SQL = "SELECT warehouse, SUM(amount) AS total FROM deliveries GROUP BY warehouse"


def amount(total):
    return [{"values": ["north", total], "multiplicity": "1"}]


def upsert(revision, value):
    return {"revision": revision, "op": "upsert", "values": ["7", "north", value]}


def step(name, event, outcome, result, *, retry=False, partition=0):
    return {"name": name, "partition": partition, "events": [event], "expected_outcomes": [outcome],
            "expected": result, "retry_after_restart": retry}


def history():
    return {
        "format": "rowvane-source-delivery-rehearsal-v1", "source_table": "deliveries", "partitions": 1,
        "steps": [
            step("New revision arrives first", upsert("2", "120"), "applied", amount("120")),
            step("Older revision arrives later", upsert("1", "80"), "stale", amount("120"), retry=True),
            step("Newer delete", {"revision": "3", "op": "delete", "values": ["7"]}, "applied", []),
            step("Older upsert arrives after deletion", upsert("2", "120"), "stale", []),
            step("Later business revision restores the row", upsert("4", "151"), "applied", amount("151")),
            step("Same business revision at a new offset", upsert("4", "151"), "duplicate", amount("151")),
        ],
    }


class SourceReceiptProofTest(unittest.TestCase):
    def test_marker_proof_refuses_rolled_back_or_missing_markers(self):
        event = {"revision": "2", "change": {"op": "upsert", "row": [{"type": "int64", "value": "7"}]}}
        batch = {"events": [event]}
        observed = [{"state": "live", "revision": "2"}]
        expected = {}
        rehearsal = rehearse_source_delivery
        rehearsal.verify_key_states(expected, batch, 0, ["applied"], observed)
        stale = {"events": [{**event, "revision": "1"}]}
        for wrong in ([{"state": "live", "revision": "1"}], [{"state": "unseen", "revision": None}]):
            with self.assertRaises(rehearsal.rehearsal.DraftError):
                rehearsal.verify_key_states(expected, stale, 0, ["stale"], wrong)
        self.assertEqual(expected, {"7": observed[0]})

    def test_exact_retry_requires_the_echoed_source_partition_and_committed_outcome(self):
        source = rehearse_source_delivery
        at = {"instance_id": "store", "run_id": "before", "published_commit": "8"}
        restarted = {**at, "run_id": "after"}
        old = source.rehearsal.Snapshot(at, "1", [], Counter())
        current = source.rehearsal.Snapshot(restarted, "1", [], Counter())
        batch = {"source_id": "source", "partition": 0}
        receipt = {"commit": "8", "outcomes": ["stale"], "changed_key_count": "0"}
        preflight = {**receipt, "request_sha256": "a" * 64}
        reply = {**restarted, **batch, "receipt": receipt, "outcome": "committed", "replayed_receipt": True}
        for mismatch in ({"source_id": "other"}, {"partition": 1}, {"outcome": "unknown"}):
            with (patch.object(source.rehearsal, "snapshot", return_value=current),
                  patch.object(source, "preflight", return_value=preflight),
                  patch.object(source.rehearsal, "call", return_value={**reply, **mismatch}),
                  patch.object(source, "verify_retention") as retention,
                  self.assertRaisesRegex(source.rehearsal.DraftError, "did not preserve")):
                source.verify_replay({}, "view", old, batch, receipt, "a" * 64)
            retention.assert_not_called()


class SourceDeliveryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema = self.root / "schema.json"
        self.schema.write_text(json.dumps(SCHEMA), encoding="utf-8")
        self.sql = self.root / "report.sql"
        self.sql.write_text(SQL, encoding="utf-8")
        self.history = self.root / "history.json"
        self.history.write_text(json.dumps(history()), encoding="utf-8")

    def run_helper(self, daemon, *args):
        return subprocess.run(
            [sys.executable, "-B", HELPER, "run", "--daemon", daemon, "--schema", self.schema,
             "--sql", self.sql, "--history", self.history, *args],
            text=True, capture_output=True, timeout=45,
        )

    def run_orders(self, daemon, *args):
        output = self.root / "orders.json"
        result = subprocess.run(
            [sys.executable, "-B", HELPER, "alternate-orders", "--daemon", daemon, "--schema", self.schema,
             "--sql", self.sql, "--history", self.history, "--output", output, *args],
            text=True, capture_output=True, timeout=60,
        )
        return result, output

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_alternate_older_upsert_and_newer_delete_have_equal_final_state(self):
        example = history()
        example["partitions"] = 2
        example["steps"] = [
            step("Older upsert", upsert("2", "120"), "applied", amount("120")),
            step("Newer delete", {"revision": "3", "op": "delete", "values": ["7"]},
                 "applied", [], partition=1, retry=True),
        ]
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result, output = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(report["format"], "rowvane-source-delivery-orders-v1")
        self.assertEqual(report["outcome"], "converged")
        self.assertEqual(report["comparison"], {
            "report_equal": True, "retained_keys_equal": True, "confirmed_offsets_equal": True,
            "intermediate_reports_differ": True, "outcomes_differ": True, "revision_conflicts": 0, "numeric_overflows": 0,
        })
        self.assertEqual(report["history_sha256"], rehearse_source_delivery.rehearsal.digest(example))
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)
        self.assertEqual([trial["order"] for trial in report["schedules"]], [[1, 2], [2, 1]])
        for trial in report["schedules"]:
            self.assertEqual(trial["final"]["rows"], [])
            self.assertEqual(trial["final"]["retained_keys"], [{
                "key": {"type": "int64", "value": "7"}, "state": "deleted", "revision": "3",
            }])
            self.assertEqual(trial["final"]["confirmed_offsets"], ["1", "1"])
        alternate = report["schedules"][1]["steps"]
        self.assertEqual([item["outcomes"] for item in alternate], [["applied"], ["stale"]])
        self.assertEqual(alternate[0]["retry_after_restart"], "receipt_and_result_matched")
        denied, _ = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(denied.returncode, 1, denied.stderr)
        self.assertEqual(json.loads(output.read_text(encoding="utf-8")), report)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_equal_revision_conflicts_and_divergent_bags_are_distinct(self):
        example = history()
        example["partitions"] = 2
        refused = step("Different body", upsert("2", "80"), "stale", amount("120"), partition=1)
        refused.update(expected_outcomes=[], expected_rejection="SOURCE_REVISION_CONFLICT")
        example["steps"] = [example["steps"][0], refused]
        example["steps"][0]["retry_after_restart"] = True
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result, output = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(report["outcome"], "divergent")
        self.assertFalse(report["comparison"]["report_equal"])
        self.assertTrue(report["comparison"]["retained_keys_equal"])
        self.assertFalse(report["comparison"]["confirmed_offsets_equal"])
        self.assertEqual(report["comparison"]["revision_conflicts"], 2)
        self.assertEqual([trial["final"]["rows"] for trial in report["schedules"]], [amount("120"), amount("80")])
        self.assertEqual([trial["final"]["confirmed_offsets"] for trial in report["schedules"]], [["1", "0"], ["0", "1"]])
        self.assertEqual(report["schedules"][1]["steps"][1]["retry_after_restart"], "not_applicable_refused")
        for trial in report["schedules"]:
            self.assertEqual(trial["steps"][1]["rejection"], "SOURCE_REVISION_CONFLICT")
            self.assertEqual(trial["steps"][1]["high_water"], "0")

    def decimal_report(self):
        schema = json.loads(self.schema.read_text(encoding="utf-8"))
        schema["tables"][0]["columns"][-1]["type"] = "decimal(1,0)"
        self.schema.write_text(json.dumps(schema), encoding="utf-8")
        self.sql.write_text("SELECT amount + amount AS total FROM deliveries", encoding="utf-8")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_alternate_overflow_is_confirmed_without_consuming_an_offset(self):
        self.decimal_report()
        rows = [{"values": ["4"], "multiplicity": "1"}]
        example = history()
        example.update(partitions=2, steps=[
            step("Newer amount", upsert("2", "2"), "applied", rows),
            step("Older amount", upsert("1", "8"), "stale", rows, partition=1, retry=True),
        ])
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result, output = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(report["outcome"], "divergent")
        self.assertEqual(report["comparison"], {
            "report_equal": True, "retained_keys_equal": True, "confirmed_offsets_equal": False,
            "intermediate_reports_differ": True, "outcomes_differ": True, "revision_conflicts": 0, "numeric_overflows": 1,
        })
        original, alternate = report["schedules"]
        self.assertEqual(original["final"]["confirmed_offsets"], ["1", "1"])
        self.assertEqual(alternate["final"]["confirmed_offsets"], ["1", "0"])
        self.assertEqual(alternate["final"]["rows"], rows)
        refused = alternate["steps"][0]
        self.assertEqual(refused["rejection"], "NUMERIC_OVERFLOW")
        self.assertEqual(refused["retry_after_restart"], "not_applicable_refused")
        self.assertEqual((refused["high_water"], refused["outcomes"], refused["changed_key_count"]), ("0", [], "0"))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_equal_final_rows_with_multiplicity_still_report_both_kinds_of_refusal(self):
        self.decimal_report()
        rows = [{"values": ["4"], "multiplicity": "2"}]
        first = step("Newer amounts", upsert("2", "2"), "applied", rows)
        first["events"].append({**upsert("2", "2"), "values": ["8", "north", "2"]})
        first["expected_outcomes"].append("applied")
        refused = step("Earlier amount and conflicting amount", upsert("1", "8"), "stale", rows, partition=1)
        refused["events"].append({**upsert("2", "1"), "values": ["8", "north", "1"]})
        refused.update(expected_outcomes=[], expected_rejection="SOURCE_REVISION_CONFLICT")
        self.history.write_text(json.dumps({**history(), "partitions": 2, "steps": [first, refused]}), encoding="utf-8")
        result, output = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(report["outcome"], "refused")
        self.assertEqual(report["comparison"]["revision_conflicts"], 1)
        self.assertEqual(report["comparison"]["numeric_overflows"], 1)
        original, alternate = report["schedules"]
        self.assertEqual(original["final"], alternate["final"])
        self.assertEqual(original["final"]["rows"], rows)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_alternate_orders_abort_on_unconfirmed_refusals_and_check_failures(self):
        example = history()
        example["partitions"] = 2
        example["steps"] = example["steps"][:2]
        example["steps"][1].update(partition=1, retry_after_restart=False)
        request = rehearse_source_delivery.rehearsal.request

        def check(session, method, route, body, **kwargs):
            if (route == "/source-batches/check" and body["request"]["partition"] == 1
                    and body["expected"]["published_commit"] == "3"):
                return status, {"error": {"code": code}}
            return request(session, method, route, body, **kwargs)

        for status, code in [(400, "NUMERIC_OVERFLOW"), (413, "SOURCE_BATCH_CHECK_LIMIT"), (503, "SOURCE_BATCH_CHECK_BUSY"),
                             (503, "NUMERIC_OVERFLOW")]:
            expected = "did not reproduce" if status == 400 else code
            with (self.subTest(code=code), patch.object(rehearse_source_delivery.rehearsal, "request", side_effect=check),
                  self.assertRaisesRegex(rehearse_source_delivery.rehearsal.DraftError, expected)):
                rehearse_source_delivery.alternate_orders(DAEMON, SCHEMA, SQL, example)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_identical_revision_duplicates_keep_offsets_and_report_equal(self):
        example = history()
        example["partitions"] = 2
        example["steps"] = [example["steps"][0],
                            step("Identical body", upsert("2", "120"), "duplicate", amount("120"), partition=1)]
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result, output = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(report["outcome"], "converged")
        self.assertTrue(report["comparison"]["outcomes_differ"])
        self.assertFalse(report["comparison"]["intermediate_reports_differ"])
        self.assertEqual(report["comparison"]["revision_conflicts"], 0)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_equal_final_state_does_not_hide_native_revision_conflicts(self):
        example = history()
        example["partitions"] = 2
        denied = step("Conflicting content", upsert("2", "80"), "duplicate", amount("120"))
        denied.update(expected_outcomes=[], expected_rejection="SOURCE_REVISION_CONFLICT")
        other = step("Independent key", {"revision": "1", "op": "upsert", "values": ["8", "north", "5"]},
                     "applied", amount("125"), partition=1)
        example["steps"] = [example["steps"][0], denied, other]
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result, output = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(report["outcome"], "conflict")
        self.assertTrue(report["comparison"]["report_equal"])
        self.assertTrue(report["comparison"]["retained_keys_equal"])
        self.assertTrue(report["comparison"]["confirmed_offsets_equal"])
        self.assertEqual(report["comparison"]["revision_conflicts"], len(report["schedules"]))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_single_partition_returns_one_schedule_without_claiming_convergence(self):
        result, output = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(report["outcome"], "single_order")
        trial, = report["schedules"]
        self.assertEqual(trial["order"], [1, 2, 3, 4, 5, 6])
        self.assertEqual(trial["final"]["confirmed_offsets"], ["6"])

    def test_order_check_requires_review_and_rejects_invalid_histories_before_starting(self):
        result, output = self.run_orders(self.root / "unused-daemon")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("reviewed", result.stderr)
        self.assertFalse(output.exists())
        result, _ = self.run_orders(self.root / "unused-daemon", "--rev")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Invalid options", result.stderr)
        self.assertFalse(output.exists())
        example = history()
        example["steps"][0]["rolling_clock"] = "1"
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result, _ = self.run_orders(self.root / "unused-daemon", "--reviewed")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Invalid fields", result.stderr)
        self.assertFalse(output.exists())
        example = history()
        example["steps"] *= 2
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result, _ = self.run_orders(self.root / "unused-daemon", "--reviewed")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Source delivery steps", result.stderr)
        self.assertFalse(output.exists())
        self.history.write_text(" " * (rehearse_source_delivery.rehearsal.SUITE_LIMIT + 1), encoding="utf-8")
        result, _ = self.run_orders(self.root / "unused-daemon", "--reviewed")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertFalse(output.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_alternate_evidence_size_limit_precedes_private_publication(self):
        output = self.root / "orders.json"
        with patch.object(rehearse_source_delivery.rehearsal, "RESULT_LIMIT", 100):
            code, stdout, error = self.invoke([
                "alternate-orders", "--daemon", str(DAEMON), "--schema", str(self.schema),
                "--sql", str(self.sql), "--history", str(self.history), "--output", str(output), "--reviewed",
            ])
        self.assertEqual((code, stdout), (1, ""))
        self.assertIn("evidence exceeds", error)
        self.assertFalse(output.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_alternate_orders_require_original_expectations_to_match_and_bound_schedules(self):
        example = history()
        example["steps"][0]["expected"] = amount("5")
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result, output = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("reviewed", result.stderr)
        self.assertFalse(output.exists())
        example = history()
        example["partitions"] = 3
        example["steps"][1]["partition"] = 1
        example["steps"][3]["partition"] = 2
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result, _ = self.run_orders(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(output.read_text(encoding="utf-8"))
        orders = [trial["order"] for trial in report["schedules"]]
        self.assertEqual(len(orders), 4)
        self.assertEqual(len({tuple(order) for order in orders}), 4)
        for order in orders:
            self.assertEqual(sorted(order), list(range(1, 7)))
            for partition in range(3):
                members = [index for index in order if example["steps"][index - 1]["partition"] == partition]
                self.assertEqual(members, sorted(members))

    def test_input_is_validated_before_starting_the_daemon(self):
        case = history()
        case["steps"][0]["events"][0]["revision"] = "01"
        self.history.write_text(json.dumps(case), encoding="utf-8")
        result = self.run_helper(self.root / "unused-daemon")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("revision", result.stderr)
        self.assertFalse(result.stdout)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_stale_business_events_and_transport_retry_have_distinct_effects(self):
        result = self.run_helper(DAEMON)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["format"], "rowvane-source-delivery-rehearsal-result-v1")
        self.assertEqual(report["outcome"], "matched")
        evidence = report["steps"]
        self.assertEqual([item["offset"] for item in evidence], ["1", "2", "3", "4", "5", "6"])
        self.assertEqual([item["outcomes"][0] for item in evidence],
                         ["applied", "stale", "applied", "stale", "applied", "duplicate"])
        self.assertEqual([item["changed_key_count"] for item in evidence], ["1", "0", "1", "0", "1", "0"])
        self.assertEqual(evidence[1]["delta"], {"added": [], "removed": []})
        self.assertEqual(evidence[1]["key_states"], [{"state": "live", "revision": "2"}])
        self.assertEqual(int(evidence[1]["commit"]), int(evidence[0]["commit"]) + 1)
        self.assertEqual(evidence[1]["retry_after_restart"], "receipt_and_result_matched")
        self.assertEqual(evidence[2]["delta"], {"added": [], "removed": amount("120")})
        self.assertEqual(evidence[2]["key_states"], [{"state": "deleted", "revision": "3"}])
        self.assertEqual(evidence[3]["key_states"], evidence[2]["key_states"])
        self.assertEqual(evidence[4]["delta"], {"added": amount("151"), "removed": []})
        self.assertEqual(evidence[4]["key_states"], [{"state": "live", "revision": "4"}])
        self.assertEqual(evidence[5]["delta"], {"added": [], "removed": []})

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_wrong_stale_expectation_stops_at_the_first_counterexample(self):
        proposed = history()
        proposed["steps"][1]["expected_outcomes"] = ["applied"]
        proposed["steps"][1]["expected"] = amount("80")
        self.history.write_text(json.dumps(proposed), encoding="utf-8")
        witness = self.root / "source-witness.json"
        result = self.run_helper(DAEMON, "--counterexample-output", witness)
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["outcome"], "counterexample")
        _, failure = report["steps"]
        self.assertEqual(failure["outcomes"], ["stale"])
        self.assertEqual(failure["expected_outcomes"], ["applied"])
        self.assertEqual(failure["missing"], amount("80"))
        self.assertEqual(failure["unexpected"], amount("120"))
        self.assertEqual(witness.stat().st_mode & 0o777, 0o600)
        saved = json.loads(witness.read_text(encoding="utf-8"))
        self.assertEqual(saved["steps"], proposed["steps"][:2])
        self.history.write_text(json.dumps(saved), encoding="utf-8")
        self.assertEqual(self.run_helper(DAEMON).returncode, 2)
        denied = self.run_helper(DAEMON, "--counterexample-output", witness)
        self.assertEqual(denied.returncode, 1, denied.stderr)
        self.assertEqual(json.loads(witness.read_text(encoding="utf-8")), saved)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_conflicting_same_revision_is_refused_without_consuming_its_offset(self):
        example = history()
        refusal = step("Same revision with different amount", upsert("2", "4"), "stale", amount("120"))
        refusal["expected_outcomes"] = []
        refusal["expected_rejection"] = "SOURCE_REVISION_CONFLICT"
        example["steps"] = [example["steps"][0], refusal, *example["steps"][1:3]]
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result = self.run_helper(DAEMON)
        self.assertEqual(result.returncode, 0, result.stderr)
        initial, denied, stale, delete = json.loads(result.stdout)["steps"]
        self.assertEqual(denied["commit"], initial["commit"])
        self.assertEqual(denied["high_water"], "1")
        self.assertEqual(denied["rejection"], "SOURCE_REVISION_CONFLICT")
        self.assertEqual(denied["key_states"], initial["key_states"])
        self.assertEqual(denied["delta"], {"added": [], "removed": []})
        self.assertEqual(denied["offset"], stale["offset"])
        self.assertEqual(stale["high_water"], "2")
        self.assertEqual(delete["high_water"], "3")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_an_unexpectedly_approved_conflict_case_remains_unsubmitted(self):
        example = history()
        step = example["steps"][0]
        step.update(expected_outcomes=[], expected=[], expected_rejection="SOURCE_REVISION_CONFLICT")
        example["steps"] = [step]
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result = self.run_helper(DAEMON)
        self.assertEqual(result.returncode, 2, result.stderr)
        observation, = json.loads(result.stdout)["steps"]
        self.assertIsNone(observation["rejection"])
        self.assertEqual(observation["high_water"], "0")
        self.assertEqual(observation["key_states"], [{"state": "unseen", "revision": None}])
        self.assertEqual(observation["delta"], {"added": [], "removed": []})

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_unexpected_revision_conflict_is_a_replayable_counterexample(self):
        example = history()
        conflict = step("Different body at the earlier revision", upsert("2", "4"), "duplicate", amount("120"), retry=True)
        example["steps"] = [example["steps"][0], conflict, example["steps"][1]]
        self.history.write_text(json.dumps(example), encoding="utf-8")
        witness = self.root / "conflict-witness.json"
        result = self.run_helper(DAEMON, "--counterexample-output", witness)
        self.assertEqual(result.returncode, 2, result.stderr)
        initial, refused = json.loads(result.stdout)["steps"]
        self.assertEqual(refused["commit"], initial["commit"])
        self.assertEqual(refused["offset"], "2")
        self.assertEqual(refused["high_water"], "1")
        self.assertEqual(refused["rejection"], "SOURCE_REVISION_CONFLICT")
        self.assertEqual(refused["expected_outcomes"], ["duplicate"])
        self.assertEqual(refused["outcomes"], [])
        self.assertEqual(refused["key_states"], initial["key_states"])
        self.assertEqual(refused["retry_after_restart"], "not_requested")
        self.assertEqual(len(json.loads(witness.read_text(encoding="utf-8"))["steps"]), 2)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_partitions_advance_independently_while_revisions_follow_the_key(self):
        example = history()
        example["partitions"] = 2
        first, stale, delete = example["steps"][:3]
        stale["partition"] = 1
        example["steps"] = [first, stale, delete]
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result = self.run_helper(DAEMON)
        self.assertEqual(result.returncode, 0, result.stderr)
        steps = json.loads(result.stdout)["steps"]
        self.assertEqual([(step["partition"], step["offset"], step["outcomes"]) for step in steps],
                         [(0, "1", ["applied"]), (1, "1", ["stale"]), (0, "2", ["applied"])])

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_several_events_for_one_key_record_the_final_marker_at_the_batch_cut(self):
        example = history()
        batch = step("Upsert then delete one key", upsert("2", "120"), "applied", [])
        batch["events"].append({"revision": "3", "op": "delete", "values": ["7"]})
        batch["expected_outcomes"].append("applied")
        example["steps"] = [batch]
        self.history.write_text(json.dumps(example), encoding="utf-8")
        result = self.run_helper(DAEMON)
        self.assertEqual(result.returncode, 0, result.stderr)
        observed, = json.loads(result.stdout)["steps"]
        self.assertEqual(observed["delta"], {"added": [], "removed": []})
        self.assertEqual(observed["changed_key_count"], "0")
        self.assertEqual(observed["key_states"], [{"state": "deleted", "revision": "3"}] * 2)

    def draft_args(self):
        rule = self.root / "rule.txt"
        rule.write_text("A report uses the newest delivery value per key.\n", encoding="utf-8")
        self.sql.write_text(SQL + " /* local note 173249 */\n", encoding="utf-8")
        return ["draft", "--daemon", str(DAEMON), "--schema", str(self.schema), "--sql", str(self.sql),
                "--source-table", "deliveries", "--rule-file", str(rule), "--model", "example-model"]

    def invoke(self, args):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = rehearse_source_delivery.main(args)
        return code, out.getvalue(), err.getvalue()

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_request_preview_shows_only_chosen_schema_and_the_rule(self):
        with patch.object(rehearse_source_delivery.rehearsal, "call_openai") as provider:
            code, output, error = self.invoke(self.draft_args() + ["--show-request"])
        self.assertEqual((code, error), (0, ""))
        provider.assert_not_called()
        request = json.loads(output)
        self.assertNotIn("173249", output)
        self.assertNotIn("tools", request)
        self.assertIs(request["store"], False)
        self.assertEqual(json.loads(request["input"]), {
            "schema": SCHEMA, "rule": "A report uses the newest delivery value per key.",
            "report_columns": [{"name": "warehouse", "type": "text", "nullable": False},
                               {"name": "total", "type": "int128", "nullable": True}],
            "source_table": "deliveries", "partitions": 1,
        })

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_send_refuses_malformed_ai_events_and_saves_valid_synthetic_cases_privately(self):
        draft = self.root / "proposal.json"
        args = self.draft_args() + ["--send", "--output", str(draft)]

        def message(steps):
            return {"status": "completed", "output": [{
                "type": "message", "role": "assistant", "status": "completed",
                "content": [{"type": "output_text", "text": json.dumps({"steps": steps})}],
            }]}

        with (patch.object(rehearse_source_delivery.rehearsal, "call_openai") as provider,
              patch.dict(os.environ, {"OPENAI_API_KEY": "synthetic-test-key"})):
            invalid = history()["steps"]
            invalid[0]["events"][0]["revision"] = "garbage"
            provider.return_value = message(invalid)
            self.assertEqual(self.invoke(args)[0], 1)
            self.assertFalse(draft.exists())
            provider.return_value = message(history()["steps"])
            code, _, error = self.invoke(args)
            self.assertEqual((code, error), (0, ""))
            self.assertEqual(json.loads(draft.read_text(encoding="utf-8")), history())
            self.assertEqual(draft.stat().st_mode & 0o777, 0o600)
            self.assertEqual(self.invoke(args)[0], 1)
            self.assertEqual(provider.call_count, 2)


if __name__ == "__main__":
    unittest.main()
