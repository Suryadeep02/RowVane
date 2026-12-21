from collections import Counter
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

from examples import review_report_change as comparison


ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "examples/reconcile_metric_totals.py"
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()
SCHEMA = {"format": "rowvane-report-schema-v1", "tables": [
    {"name": "sales", "primary_key": "id", "columns": [
        {"name": "id", "type": "int64", "nullable": False},
        {"name": "region", "type": "text", "nullable": True},
        {"name": "amount", "type": "decimal(28,2)", "nullable": True},
    ]},
    {"name": "regions", "primary_key": "id", "columns": [
        {"name": "id", "type": "int64", "nullable": False},
        {"name": "region", "type": "text", "nullable": False},
        {"name": "label", "type": "text", "nullable": False},
    ]},
]}
SCALAR = "SELECT SUM(amount) AS total FROM sales"
GROUPED = "SELECT region, SUM(amount) AS subtotal FROM sales GROUP BY region"
JOINED = ("SELECT r.label, SUM(s.amount) AS subtotal FROM sales s LEFT JOIN regions r "
          "ON s.region = r.region GROUP BY r.label")
OPTIONS = {"format": "rowvane-metric-reconciliation-options-v1", "pairings": [
    {"label": "Synthetic revenue by region", "scalar_sql": SCALAR, "grouped_sql": GROUPED, "measure_column": "subtotal"},
    {"label": "Synthetic revenue by label", "scalar_sql": SCALAR, "grouped_sql": JOINED, "measure_column": "subtotal"},
]}


def upsert(table, *values):
    return {"op": "upsert", "table": table, "values": list(values)}


def history(seed=None, *steps):
    return {"format": comparison.HISTORY_FORMAT, "cases": [{
        "name": "Synthetic revenue", "seed": [] if seed is None else seed,
        "steps": list(steps),
    }]}


def step(name, mutations, restart=False):
    return {"name": name, "mutations": mutations, "retry_after_restart": restart}


class MetricReconciliationTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema, self.suite, self.options = (self.root / name for name in ("schema.json", "history.json", "options.json"))
        self.proposal = self.root / "proposal.json"
        self.witness = self.root / "witness.json"
        self.write(self.schema, SCHEMA)
        self.write(self.suite, history([upsert("sales", "1", "fixture-secret", "12345678901234567890.34")]))
        self.write(self.options, OPTIONS)

    @staticmethod
    def write(path, document):
        path.write_text(json.dumps(document), encoding="utf-8")

    def common(self):
        return ["--schema", self.schema, "--suite", self.suite, "--options", self.options]

    def command(self, *args):
        return subprocess.run([sys.executable, "-B", HELPER, *map(str, args)], capture_output=True,
                              text=True, timeout=60, env={**os.environ, "OPENAI_API_KEY": "test-synthetic-key"})

    def select(self, choice="1"):
        result = self.command("select", *self.common(), "--choice", choice, "--output", self.proposal)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.proposal.stat().st_mode & 0o777, 0o600)

    def check(self, reviewed=True):
        return self.command("check", *self.common(), "--proposal", self.proposal, "--daemon", DAEMON,
                            "--counterexample-output", self.witness, *(["--reviewed"] if reviewed else []))

    def test_preview_only_shares_approved_metadata_and_explicit_rule(self):
        rule = self.root / "rule.txt"
        rule.write_text("  Synthetic regional totals should reconcile.\n", encoding="utf-8")
        result = self.command("draft", *self.common(), "--model", "test-model", "--rule-file", rule, "--show-request")
        self.assertEqual(result.returncode, 0, result.stderr)
        request = json.loads(result.stdout)
        self.assertFalse(request["store"])
        self.assertEqual(json.loads(request["input"]), {"pairings": [
            {"choice": "1", "label": "Synthetic revenue by region"},
            {"choice": "2", "label": "Synthetic revenue by label"},
        ], "synthetic_rule": rule.read_text(encoding="utf-8")})
        for secret in (SCALAR, GROUPED, JOINED, "fixture-secret", "12345678901234567890.34",
                       "subtotal", str(self.root), "test-synthetic-key"):
            self.assertNotIn(secret, result.stdout)

    def test_alias_or_unauthorized_response_cannot_publish_a_proposal(self):
        from examples import reconcile_metric_totals as reconcile
        for source in (self.schema, self.suite, self.options):
            alias = self.root / "alias"
            os.link(source, alias)
            result = self.command("draft", *self.common(), "--model", "test-model", "--rule-file", alias, "--show-request")
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(result.stdout, "")
            args = ["draft", *map(str, self.common()), "--model", "test-model",
                    "--rule-file", str(alias), "--send", "--output", str(self.proposal)]
            with patch.dict(os.environ, OPENAI_API_KEY="test-synthetic-key"), patch.object(reconcile, "call_openai") as provider, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(reconcile.main(args), 1)
                provider.assert_not_called()
            self.assertFalse(self.proposal.exists())
            alias.unlink()
        args = ["draft", *map(str, self.common()), "--model", "test-model", "--send", "--output", str(self.proposal)]
        for answer in ('{"choice":"3","expectation":"equal"}', '{"choice":"1","expectation":"equal","sql":"replace"}',
                       '{"choice":"1","expectation":"different"}'):
            response = {"status": "completed", "output": [{"type": "message", "role": "assistant",
                        "status": "completed", "content": [{"type": "output_text", "text": answer}]}]}
            with patch.dict(os.environ, OPENAI_API_KEY="test-synthetic-key"), patch.object(reconcile, "call_openai", return_value=response), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(reconcile.main(args), 1)
            self.assertFalse(self.proposal.exists())

    def test_unreviewed_or_changed_input_refused(self):
        self.select()
        self.assertEqual(self.check(False).returncode, 1)
        original = self.proposal.read_bytes()
        self.assertEqual(self.command("select", *self.common(), "--choice", "2", "--output", self.proposal).returncode, 1)
        self.assertEqual(self.proposal.read_bytes(), original)
        changed = json.loads(self.options.read_text())
        changed["pairings"][0]["grouped_sql"] += " "
        self.write(self.options, changed)
        self.assertEqual(self.check().returncode, 1)
        self.assertFalse(self.witness.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_exact_decimal_totals_at_seed_corrections_deletes_and_restart(self):
        self.write(self.suite, history(
            [upsert("sales", "1", "east", "12345678901234567890.34"),
             upsert("sales", "2", None, "-12345678901234567890.33")],
            step("Correction", [upsert("sales", "2", None, "-12345678901234567890.30")], True),
            step("Clear amount", [upsert("sales", "1", "east", None), upsert("sales", "2", None, None)]),
            step("Delete all groups", [{"op": "delete", "table": "sales", "values": ["1"]},
                                       {"op": "delete", "table": "sales", "values": ["2"]}]),
        ))
        self.select()
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        evidence = json.loads(result.stdout)
        self.assertEqual(evidence["outcome"], "equal")
        checks = evidence["cases"][0]["checks"]
        self.assertEqual([check["scalar_total"] for check in checks], ["0.01", "0.04", None, None])
        self.assertEqual([check["grouped_total"] for check in checks], ["0.01", "0.04", None, None])
        self.assertEqual([check["commit"] for check in checks], ["6", "7", "8", "9"])
        self.assertEqual(checks[1]["retry_after_restart"], "receipt_and_both_results_matched")
        self.assertEqual(checks[3]["grouped_rows"], [])
        self.assertFalse(self.witness.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_join_inflation_creates_first_replayable_disagreement(self):
        self.write(self.suite, history(
            [upsert("sales", "1", "east", "10.25"), upsert("regions", "1", "east", "A")],
            step("Duplicate dimension match", [upsert("regions", "2", "east", "B")], True),
            step("Remove duplicate", [{"op": "delete", "table": "regions", "values": ["2"]}]),
        ))
        self.select("2")
        result = self.check()
        self.assertEqual(result.returncode, 2, result.stderr)
        evidence = json.loads(result.stdout)
        checks = evidence["cases"][0]["checks"]
        self.assertEqual([check["scalar_total"] for check in checks], ["10.25", "10.25"])
        self.assertEqual([check["grouped_total"] for check in checks], ["10.25", "20.50"])
        self.assertEqual(evidence["binding_sha256"], comparison.rehearsal.digest({
            key: value for key, value in evidence.items() if key != "binding_sha256"}))
        self.assertEqual(self.witness.stat().st_mode & 0o777, 0o600)
        witness = json.loads(self.witness.read_text())
        self.assertEqual(len(witness["cases"][0]["steps"]), 1)
        self.suite.write_bytes(self.witness.read_bytes())
        self.proposal.unlink()
        self.witness.unlink()
        self.select("2")
        replay = self.check()
        self.assertEqual(replay.returncode, 2, replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["cases"][0]["checks"], evidence["cases"][0]["checks"])

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_empty_seed_and_missing_left_group(self):
        self.write(self.suite, history([], step("Unassigned sale", [upsert("sales", "1", "west", "10.25")])))
        self.select("2")
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        checks = json.loads(result.stdout)["cases"][0]["checks"]
        self.assertEqual([check["scalar_total"] for check in checks], [None, "10.25"])
        self.assertEqual(checks[1]["grouped_rows"], [{"values": [None, "10.25"], "multiplicity": "1"}])
        self.assertEqual([check["commit"] for check in checks], ["5", "6"])

        self.proposal.unlink()
        self.write(self.options, {"format": OPTIONS["format"], "pairings": [
            {**OPTIONS["pairings"][1], "grouped_sql": JOINED.replace("LEFT JOIN", "JOIN")},
        ]})
        self.select()
        mismatch = self.check()
        self.assertEqual(mismatch.returncode, 2, mismatch.stderr)
        self.assertEqual(json.loads(mismatch.stdout)["cases"][0]["checks"][-1]["grouped_total"], None)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_integer_sum_reconciles_native_int128_above_int64_range(self):
        schema = json.loads(json.dumps(SCHEMA))
        schema["tables"][0]["columns"][2]["type"] = "int64"
        self.write(self.schema, schema)
        amount = "9223372036854775807"
        self.write(self.suite, history([upsert("sales", "1", "east", amount), upsert("sales", "2", "west", amount)]))
        self.select()
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        case = json.loads(result.stdout)["cases"][0]
        self.assertEqual(case["scalar_columns"][0]["type"], "int128")
        self.assertEqual(case["checks"][0]["scalar_total"], "18446744073709551614")
        self.assertEqual(case["checks"][0]["grouped_total"], "18446744073709551614")

    def test_grouped_total_above_scalar_decimal_range_is_not_truncated(self):
        from examples import reconcile_metric_totals as reconcile
        amount = "9" * 38
        column = {"name": "subtotal", "type": "decimal(38,0)", "nullable": True}
        at = {"published_commit": "6"}
        scalar = comparison.rehearsal.Snapshot(at, "1", [column], Counter({(amount,): 1}))
        grouped = comparison.rehearsal.Snapshot(at, "1", [{"name": "region", "type": "text", "nullable": True}, column],
                                                Counter({("east", amount): 1, ("west", amount): 1}))
        check = reconcile.reconcile_pair([scalar, grouped], "Seed", "subtotal")
        self.assertEqual(check["outcome"], "different")
        self.assertEqual(check["scalar_total"], amount)
        self.assertEqual(check["grouped_total"], "1" + "9" * 37 + "8")
        column = {**column, "type": "int128"}
        amount = str((1 << 127) - 1)
        scalar = comparison.rehearsal.Snapshot(at, "1", [column], Counter({(amount,): 1}))
        grouped = comparison.rehearsal.Snapshot(at, "1", [{"name": "region", "type": "text", "nullable": True}, column],
                                                Counter({("east", amount): 1, ("west", amount): 1}))
        self.assertEqual(reconcile.reconcile_pair([scalar, grouped], "Seed", "subtotal")["grouped_total"], str((1 << 128) - 2))
        grouped.bag = Counter({("east", amount): 2})
        with self.assertRaises(reconcile.IncompatibleReports):
            reconcile.reconcile_pair([scalar, grouped], "Seed", "subtotal")
        grouped.bag = Counter({("east", amount): 1, ("east", "1"): 1})
        with self.assertRaises(reconcile.IncompatibleReports):
            reconcile.reconcile_pair([scalar, grouped], "Seed", "subtotal")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_ambiguous_projection_incompatible_type_or_invalid_sql_cannot_claim_equal(self):
        self.write(self.suite, history([
            upsert("sales", "1", "east", "10.25"),
            upsert("regions", "1", "east", "A"), upsert("regions", "2", "east", "A"),
        ]))
        for sql in (JOINED.replace("GROUP BY r.label", "GROUP BY r.id, r.label"),
                    GROUPED.replace("SUM(amount)", "COUNT(amount)"),
                    "SELECT SUM(amount) AS subtotal FROM sales",
                    "SELECT unsupported_function(amount) AS subtotal FROM sales"):
            with self.subTest(sql=sql):
                self.write(self.options, {"format": OPTIONS["format"], "pairings": [{**OPTIONS["pairings"][0], "grouped_sql": sql}]})
                self.select()
                result = self.check()
                self.assertEqual(result.returncode, 3, result.stderr)
                self.assertEqual(json.loads(result.stdout)["outcome"], "incomplete")
                self.assertFalse(self.witness.exists())
                self.proposal.unlink()

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_native_plans_reject_plausible_totals_that_are_not_scalar_and_grouped_sums(self):
        self.write(self.suite, history([upsert("sales", "1", "east", "10.25")]))
        for scalar, grouped in (
            (SCALAR + " GROUP BY region", GROUPED),
            (SCALAR, GROUPED + ", id"),
            ("SELECT COUNT(*) AS total FROM sales", "SELECT region, COUNT(*) AS subtotal FROM sales GROUP BY region"),
            (SCALAR, "SELECT COUNT(*) AS region, SUM(amount) AS subtotal FROM sales GROUP BY region"),
        ):
            with self.subTest(scalar=scalar, grouped=grouped):
                self.write(self.options, {"format": OPTIONS["format"], "pairings": [
                    {**OPTIONS["pairings"][0], "scalar_sql": scalar, "grouped_sql": grouped},
                ]})
                self.select()
                result = self.check()
                self.proposal.unlink()
                self.assertEqual(result.returncode, 3, result.stderr)
                evidence = json.loads(result.stdout)
                self.assertEqual(evidence["reason"], "incompatible_reports")
                self.assertEqual(evidence["cases"], [])
                self.assertFalse(self.witness.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_malformed_export_header_or_wrong_plan_cut_yields_incomplete_evidence(self):
        from examples import reconcile_metric_totals as reconcile
        self.select()
        args = ["check", *map(str, self.common()), "--proposal", str(self.proposal), "--daemon", str(DAEMON),
                "--reviewed", "--counterexample-output", str(self.witness)]
        malformed = io.BytesIO(b"[]\n")
        malformed.status = 200
        native_call = comparison.rehearsal.call

        def wrong_cut(session, method, path, payload=None):
            document = native_call(session, method, path, payload)
            if path.endswith("/plan"):
                return {**document, "published_commit": str(int(document["published_commit"]) + 1)}
            return document

        for replacement in (
            patch.object(comparison.rehearsal, "open_response", return_value=contextlib.nullcontext(malformed)),
            patch.object(comparison.rehearsal, "call", side_effect=wrong_cut),
        ):
            with replacement, contextlib.redirect_stdout(io.StringIO()) as stdout:
                self.assertEqual(reconcile.main(args), 3)
            evidence = json.loads(stdout.getvalue())
            self.assertEqual(evidence["outcome"], "incomplete")
            self.assertEqual(evidence["cases"], [])
            self.assertFalse(self.witness.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_unchanged_mutation_still_checks_the_receipt_at_restart(self):
        row = upsert("sales", "1", "east", "10.25")
        self.write(self.suite, history([row], step("Unchanged delivery", [row], True)))
        self.select()
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        checks = json.loads(result.stdout)["cases"][0]["checks"]
        self.assertEqual([check["scalar_total"] for check in checks], ["10.25", "10.25"])
        self.assertEqual([check["commit"] for check in checks], ["6", "7"])
        self.assertEqual(checks[1]["retry_after_restart"], "receipt_and_both_results_matched")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_native_export_refusal_and_inconsistent_retry_never_claim_equality(self):
        from examples import reconcile_metric_totals as reconcile
        row = upsert("sales", "1", "east", "10.25")
        self.write(self.suite, history([row], step("Unchanged delivery", [row], True)))
        self.select()
        args = ["check", *map(str, self.common()), "--proposal", str(self.proposal), "--daemon", str(DAEMON),
                "--reviewed", "--counterexample-output", str(self.witness)]
        with patch.object(comparison, "EXPORT_BYTES", 16), contextlib.redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(reconcile.main(args), 3)
        self.assertEqual(json.loads(stdout.getvalue())["reason"], "native_refusal")
        native_call = comparison.rehearsal.call
        transactions = 0

        def changed_receipt(session, method, path, payload=None):
            nonlocal transactions
            result = native_call(session, method, path, payload)
            if method == "POST" and path == "/transactions":
                transactions += 1
                if transactions == 3:
                    return {**result, "replayed_receipt": False}
            return result

        with patch.object(comparison.rehearsal, "call", side_effect=changed_receipt), contextlib.redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(reconcile.main(args), 3)
        self.assertEqual(transactions, 3)
        evidence = json.loads(stdout.getvalue())
        self.assertEqual(evidence["outcome"], "incomplete")
        self.assertEqual(evidence["cases"], [])
        self.assertFalse(self.witness.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_exact_limit_history_can_be_saved_and_reopened_as_witness(self):
        # Keep the first discrepancy in the final batch. Long synthetic labels in
        # unmatched dimensions bring the original history exactly to the byte cap.
        seed = [upsert("sales", "1", "east", "10.25"), upsert("regions", "1", "east", "A")]
        changes = []
        remaining = []
        for batch in range(4):
            mutations = []
            for number in range(16):
                if batch == 3 and number == 15:
                    mutations.append(upsert("regions", "100", "east", "B"))
                else:
                    row = upsert("regions", str(batch * 16 + number + 2), "unmatched", "")
                    remaining.append(row)
                    mutations.append(row)
            changes.append(step(str(batch), mutations))
        document = history(seed, *changes)
        encode = comparison.rehearsal.canonical
        needed = comparison.rehearsal.SUITE_LIMIT - len(encode(document))
        for row in remaining:
            length = min(needed, 1024)
            row["values"][-1] = "x" * length
            needed -= length
        self.assertEqual(needed, 0)
        self.assertEqual(len(encode(document)), comparison.rehearsal.SUITE_LIMIT)
        self.suite.write_bytes(encode(document))
        self.select("2")
        result = self.check()
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(self.witness.stat().st_size, comparison.rehearsal.SUITE_LIMIT)
        self.assertEqual(json.loads(self.witness.read_bytes()), document)
        self.suite.write_bytes(self.witness.read_bytes())
        self.proposal.unlink()
        self.select("2")
