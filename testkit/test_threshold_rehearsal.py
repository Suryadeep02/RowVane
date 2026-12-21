import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from examples import rehearse_report as rehearsal

ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "examples/rehearse_threshold.py"
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()
SCHEMA = {"format": "rowvane-report-schema-v1", "tables": [{
    "name": "shipments", "primary_key": "shipment_id", "columns": [
        {"name": "shipment_id", "type": "int64", "nullable": False},
        {"name": "private_region", "type": "text", "nullable": False},
        {"name": "quantity", "type": "int64", "nullable": True},
    ],
}]}
OPTIONS = {"format": "rowvane-threshold-options-v1", "table": "shipments", "column": "quantity",
           "pivot": "10", "row": ["1", "local-private-row", "0"]}
SQL = "SELECT COUNT(*) AS item_count FROM shipments WHERE quantity >= 10"


class ThresholdTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema = self.root / "private-schema.json"
        self.sql = self.root / "private-sql.txt"
        self.options = self.root / "private-options.json"
        self.proposal = self.root / "proposal.json"
        self.witness = self.root / "witness.json"
        self.rule = self.root / "synthetic-rule.txt"
        self.write(self.schema, SCHEMA)
        self.sql.write_text(SQL, encoding="utf-8")
        self.write(self.options, OPTIONS)
        self.rule.write_text("At least a synthetic threshold", encoding="utf-8")

    def write(self, path, document):
        path.write_bytes(rehearsal.canonical(document))

    def common(self):
        return ["--schema", str(self.schema), "--sql", str(self.sql), "--options", str(self.options)]

    def command(self, command, *args):
        return subprocess.run([sys.executable, HELPER, command, *self.common(), *map(str, args)],
                              text=True, capture_output=True, timeout=100)

    def select(self, operator=">="):
        return self.command("select", "--operator", operator, "--output", self.proposal)

    def check(self, reviewed=True):
        args = ["--daemon", DAEMON, "--proposal", self.proposal, "--counterexample-output", self.witness]
        return self.command("check", *args, *(["--reviewed"] if reviewed else []))

    def test_local_choice_generates_exact_boundary_null_and_retraction(self):
        for operator, expected in ((">=", ["1", "1", "0", "1", "0"]),
                                   (">", ["1", "0", "0", "1", "0"]),
                                   ("<=", ["1", "1", "0", "1", "0"]),
                                   ("<", ["1", "0", "0", "1", "0"])):
            with self.subTest(operator=operator):
                result = self.select(operator)
                self.assertEqual(result.returncode, 0, result.stderr)
                record = json.loads(self.proposal.read_bytes())
                self.assertEqual(record["operator"], operator)
                boundary, null = record["suite"]["cases"]
                steps = [boundary, *boundary["steps"]]
                self.assertEqual([step["expected"][0]["values"][0] for step in steps], expected)
                self.assertEqual(boundary["steps"][-1]["mutations"], [
                    {"op": "delete", "table": "shipments", "values": ["1"]}])
                self.assertEqual([step["expected"][0]["values"][0] for step in [null, *null["steps"]]],
                                 ["0", "1", "0", "1", "0"])
                self.assertEqual(null["seed"][0]["values"][-1], None)
                self.assertEqual(self.proposal.stat().st_mode & 0o777, 0o600)
                self.proposal.unlink()

    def test_preview_and_mock_send_share_only_rule_and_operator(self):
        from examples import rehearse_threshold as threshold
        preview = self.command("draft", "--model", "test-model", "--rule-file", self.rule, "--show-request")
        self.assertEqual(preview.returncode, 0, preview.stderr)
        request = json.loads(preview.stdout)
        self.assertEqual(json.loads(request["input"]), {"synthetic_rule": self.rule.read_text()})
        raw = preview.stdout
        for private in ("shipments", "private_region", "quantity", "local-private-row", self.sql.name, str(self.root), SQL):
            self.assertNotIn(private, raw)
        args = ["draft", *self.common(), "--model", "test-model", "--rule-file", str(self.rule), "--send", "--output", str(self.proposal)]
        for operator in (">=", "unclear", "unsafe"):
            response = {"status": "completed", "output": [{"type": "message", "role": "assistant",
                        "status": "completed", "content": [{"type": "output_text", "text": json.dumps({"operator": operator})}]}]}
            with patch.dict(os.environ, OPENAI_API_KEY="synthetic-test-key"), patch.object(threshold, "call_openai", return_value=response) as provider, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(threshold.main(args), 0 if operator == ">=" else 1)
                provider.assert_called_once_with(request, "synthetic-test-key")
                self.assertEqual(self.proposal.exists(), operator == ">=")
                if self.proposal.exists():
                    self.proposal.unlink()
        for source in (self.schema, self.sql, self.options):
            alias = self.root / ("alias-" + source.name)
            os.link(source, alias)
            with patch.dict(os.environ, OPENAI_API_KEY="synthetic-test-key"), patch.object(threshold, "call_openai") as provider, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(threshold.main([*args[:-5], "--rule-file", str(alias), "--send", "--output", str(self.proposal)]), 1)
                provider.assert_not_called()
        self.assertFalse(self.proposal.exists())

    def test_local_validation_and_review_binding(self):
        for options in ({**OPTIONS, "pivot": str(-(1 << 63))}, {**OPTIONS, "pivot": str((1 << 63) - 1)},
                        {**OPTIONS, "pivot": "01"}, {**OPTIONS, "column": "shipment_id"},
                        {**OPTIONS, "column": "private_region"}, {**OPTIONS, "row": ["1", "text", 1]},
                        {**OPTIONS, "extra": "field"}):
            self.write(self.options, options)
            self.assertEqual(self.select().returncode, 1)
            self.assertFalse(self.proposal.exists())
        self.write(self.options, OPTIONS)
        self.assertEqual(self.select().returncode, 0)
        self.assertEqual(self.check(reviewed=False).returncode, 1)
        self.sql.write_text(SQL + " ", encoding="utf-8")
        self.assertEqual(self.check().returncode, 1)
        self.sql.write_text(SQL, encoding="utf-8")
        record = json.loads(self.proposal.read_bytes())
        record["suite"]["cases"][0]["expected"][0]["values"] = ["0"]
        record.pop("binding_sha256")
        record["binding_sha256"] = rehearsal.digest(record)
        self.write(self.proposal, record)
        self.assertEqual(self.check().returncode, 1)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_native_all_comparators_and_first_counterexample(self):
        for operator in (">=", ">", "<=", "<"):
            with self.subTest(operator=operator):
                self.sql.write_text(f"SELECT COUNT(*) AS item_count FROM shipments WHERE quantity {operator} 10", encoding="utf-8")
                self.assertEqual(self.select(operator).returncode, 0)
                completed = self.check()
                self.assertEqual(completed.returncode, 0, completed.stderr + completed.stdout)
                result = json.loads(completed.stdout)
                self.assertEqual(result["outcome"], "matched")
                self.assertEqual(result["native_operator"], operator)
                self.assertEqual([len(case["checks"]) for case in result["rehearsal"]["cases"]], [5, 5])
                self.assertFalse(self.witness.exists())
                self.proposal.unlink()
        self.sql.write_text(SQL, encoding="utf-8")
        self.assertEqual(self.select(">").returncode, 0)
        completed = self.check()
        self.assertEqual(completed.returncode, 2, completed.stderr + completed.stdout)
        result = json.loads(completed.stdout)
        self.assertEqual(result["outcome"], "different")
        self.assertEqual(result["native_operator"], ">=")
        cases = result["rehearsal"]["cases"]
        self.assertEqual(len(cases), 1)
        self.assertEqual(len(cases[0]["checks"]), 2)
        self.assertEqual(cases[0]["checks"][-1]["name"], "At threshold")
        self.assertEqual(cases[0]["checks"][-1]["missing"], [{"values": ["0"], "multiplicity": "1"}])
        self.assertEqual(cases[0]["checks"][-1]["unexpected"], [{"values": ["1"], "multiplicity": "1"}])
        witness = json.loads(self.witness.read_bytes())
        self.assertEqual(len(witness["cases"]), 1)
        self.assertEqual(len(witness["cases"][0]["steps"]), 1)
        self.assertEqual(rehearsal.digest(witness), result["witness_sha256"])
        repeated = rehearsal.run(DAEMON, SCHEMA, SQL, witness, True)
        self.assertEqual(repeated["outcome"], "counterexample")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_unbound_native_shapes_are_incomplete(self):
        for sql in ("SELECT COUNT(quantity) AS item_count FROM shipments WHERE quantity >= 10",
                    "SELECT COUNT(*) AS item_count FROM shipments WHERE quantity > 11",
                    "SELECT COUNT(*) AS item_count FROM shipments WHERE shipment_id >= 10",
                    "SELECT COUNT(*) AS item_count FROM shipments WHERE quantity >= 10 AND shipment_id = 1",
                    "SELECT COUNT(*) AS item_count FROM shipments", "SELECT quantity, COUNT(*) AS item_count FROM shipments GROUP BY quantity"):
            self.sql.write_text(sql, encoding="utf-8")
            self.assertEqual(self.select().returncode, 0)
            checked = self.check()
            self.assertEqual(checked.returncode, 3, checked.stderr + checked.stdout)
            result = json.loads(checked.stdout)
            self.assertEqual(result["outcome"], "incomplete")
            self.assertEqual(result["reason"], "incompatible_report", sql)
            self.assertIsNone(result["rehearsal"])
            self.assertFalse(self.witness.exists())
            self.proposal.unlink()

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_native_reversed_negative_threshold_and_nonnullable(self):
        schema = json.loads(json.dumps(SCHEMA))
        schema["tables"][0]["columns"][-1]["nullable"] = False
        self.write(self.schema, schema)
        self.write(self.options, {**OPTIONS, "pivot": "-7"})
        self.sql.write_text("SELECT COUNT(*) AS item_count FROM shipments AS s WHERE -7 <= s.quantity", encoding="utf-8")
        self.assertEqual(self.select(">=").returncode, 0)
        completed = self.check()
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
        result = json.loads(completed.stdout)
        self.assertEqual(result["native_operator"], ">=")
        self.assertEqual(len(result["rehearsal"]["cases"]), 1)
        self.assertFalse(result["nullable"])

    def test_refusal_and_inconsistent_native_evidence_do_not_claim_success(self):
        from examples import rehearse_threshold as threshold
        self.assertEqual(self.select().returncode, 0)
        args = ["check", *self.common(), "--proposal", str(self.proposal), "--daemon", str(DAEMON), "--reviewed",
                "--counterexample-output", str(self.witness)]
        for exception, reason in ((rehearsal.TrialRefusal("refused"), "native_refusal"),
                                  (ValueError("invalid"), "native_validation_failed")):
            output = io.StringIO()
            with patch.object(threshold, "evaluate", side_effect=exception), contextlib.redirect_stdout(output):
                self.assertEqual(threshold.main(args), 3)
            result = json.loads(output.getvalue())
            self.assertEqual((result["outcome"], result["reason"]), ("incomplete", reason))
            self.assertIsNone(result["rehearsal"])
            self.assertFalse(self.witness.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_inconsistent_native_receipt_cannot_publish_threshold_witness(self):
        from examples import rehearse_threshold as threshold
        self.assertEqual(self.select(">").returncode, 0)
        args = ["check", *self.common(), "--proposal", str(self.proposal), "--daemon", str(DAEMON), "--reviewed",
                "--counterexample-output", str(self.witness)]
        native_call = rehearsal.call
        altered = False

        def call(session, method, route, payload=None):
            nonlocal altered
            reply = native_call(session, method, route, payload)
            if route == "/transactions" and payload["sequence"] == "2":
                altered = True
                return {**reply, "outcome": "refused"}
            return reply

        output = io.StringIO()
        with patch.object(rehearsal, "call", side_effect=call), contextlib.redirect_stdout(output):
            self.assertEqual(threshold.main(args), 3)
        self.assertTrue(altered)
        result = json.loads(output.getvalue())
        self.assertEqual((result["outcome"], result["reason"]), ("incomplete", "native_validation_failed"))
        self.assertIsNone(result["rehearsal"])
        self.assertIsNone(result["witness_sha256"])
        self.assertFalse(self.witness.exists())

    def test_native_case_validation_rejects_impossible_delta_and_missing_count(self):
        from examples import rehearse_threshold as threshold
        self.assertEqual(self.select().returncode, 0)
        case = json.loads(self.proposal.read_bytes())["suite"]["cases"][0]
        native = {"name": case["name"], "outcome": "counterexample",
                  "columns": [{"name": "total", "type": "int128", "nullable": False}],
                  "checks": [{"name": "Seed", "commit": "4", "fresh_calculation": "matched", "missing": [], "unexpected": []},
                             {"name": "At threshold", "commit": "5", "fresh_calculation": "matched",
                              "missing": [{"values": ["1"], "multiplicity": "1"}],
                              "unexpected": [{"values": ["0"], "multiplicity": "1"}],
                              "delta": {"added": [], "removed": []}, "retry_after_restart": "not_requested"}]}
        with self.assertRaises(rehearsal.DraftError):
            threshold.validate_case(case, native, 1)
        native["checks"][-1]["delta"] = {"added": native["checks"][-1]["unexpected"], "removed": native["checks"][-1]["missing"]}
        threshold.validate_case(case, native, 1)
        native["checks"][-1]["missing"] = []
        with self.assertRaises(rehearsal.DraftError):
            threshold.validate_case(case, native, 1)
