from collections import Counter
from contextlib import nullcontext, redirect_stdout, redirect_stderr
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from examples import review_report_change as review


ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "examples" / "review_report_change.py"
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()
SCHEMA = {
    "format": "rowvane-report-schema-v1",
    "tables": [{"name": "shipments", "primary_key": "id", "columns": [
        {"name": "id", "type": "int64", "nullable": False},
        {"name": "warehouse", "type": "text", "nullable": False},
        {"name": "quantity", "type": "int64", "nullable": True},
    ]}],
}
BASELINE = "SELECT warehouse, COUNT(*) AS shipments FROM shipments GROUP BY warehouse"
MUTANT = BASELINE.replace("COUNT(*)", "COUNT(quantity)")


def upsert(key, quantity):
    return {"op": "upsert", "table": "shipments", "values": [key, "east", quantity]}


def output(count):
    return [{"values": ["east", count], "multiplicity": "1"}]


def suite():
    return {
        "format": "rowvane-report-rehearsal-v1",
        "cases": [{
            "name": "A late correction clears the quantity",
            "seed": [upsert("1", "10"), upsert("2", "20")],
            "expected": output("2"),
            "steps": [
                {"name": "Quantity becomes unknown", "mutations": [upsert("2", None)],
                 "expected": output("2"), "retry_after_restart": True},
                {"name": "Quantity arrives", "mutations": [upsert("2", "30")],
                 "expected": output("2"), "retry_after_restart": False},
            ],
        }],
    }


class PairedTransportTest(unittest.TestCase):
    def test_new_transaction_evidence_rejects_a_stale_durable_receipt_or_changed_run(self):
        target = {"view_id": "view", "generation": "1"}
        at = {"instance_id": "store", "run_id": "run", "published_commit": "5"}
        next_cut = {**at, "published_commit": "6"}
        before = review.rehearsal.Snapshot(at, "1", [], Counter())
        receipt = {"commit": "6", "operation_count": "1", "changed_key_count": "1"}
        report_impact = {**target, "added_multiplicity": "0", "removed_multiplicity": "0", "changed_distinct_rows": "0"}
        identity = {"producer_id": "producer", "sequence": "1"}
        check = {**receipt, **identity, "report_impact": report_impact}
        valid = {**next_cut, **identity, "outcome": "committed", "commit_id": "6", "replayed_receipt": False, "receipt": receipt}
        review.rehearsal.verify_step(target, before, review.rehearsal.Snapshot(next_cut, "1", [], Counter()), valid, check)
        for changed_cut, stable in [(next_cut, {**receipt, "commit": "5"}),
                                    ({**next_cut, "run_id": "next-run"}, receipt),
                                    ({**next_cut, "instance_id": "other-store"}, receipt)]:
            after = review.rehearsal.Snapshot(changed_cut, "1", [], Counter())
            reply = {**valid, **changed_cut, "receipt": stable}
            with self.subTest(after=changed_cut, stable=stable), self.assertRaisesRegex(
                    review.rehearsal.DraftError, "did not match the staged change"):
                review.rehearsal.verify_step(target, before, after, reply, check)

    def test_a_later_cut_never_counts_as_the_requested_cut_and_releases_both_handles(self):
        at = {"instance_id": "store", "run_id": "run", "published_commit": "5"}
        later = {**at, "published_commit": "6"}
        pair = {**later, "snapshots": [{**later, "handle": "first"}, {**later, "handle": "second"}]}
        with (patch.object(review.rehearsal, "call", side_effect=[pair, {}, {}]) as route,
              self.assertRaisesRegex(review.rehearsal.DraftError, "exact requested commit")):
            review.paired_at({}, [{"view_id": "left"}, {"view_id": "right"}], at)
        self.assertEqual([invocation.args[2] for invocation in route.call_args_list],
                         ["/report-snapshots", "/snapshot-handles/second", "/snapshot-handles/first"])

    def test_paired_export_reads_only_bounded_complete_data_with_a_matching_digest(self):
        identity = {"instance_id": "store", "run_id": "run", "published_commit": "5",
                    "view_id": "report", "generation": "1"}
        columns = [{"name": "id", "data_type": "int64", "nullable": False}]
        rows = [{"values": [{"type": "int64", "value": str(number)}], "multiplicity": "1"}
                for number in (1, 2, 3)]
        totals = {"total_rows": "3", "total_multiplicity": "3"}
        start = {**identity, **totals, "columns": columns, "page_size": "1", "handle": "test",
                 "offset": "0", "rows": rows[:1], "next_cursor": "more"}

        def line(record):
            return (json.dumps(record) + "\n").encode("utf-8")

        header = {"kind": "header", "format": "rowvane-results-v1", **identity, **totals, "columns": columns}
        contents = line(header) + b"".join(line({"kind": "row", **row}) for row in rows)
        terminal = {"kind": "complete", **identity, **totals,
                    "bytes": str(len(contents)), "sha256": sha256(contents).hexdigest()}

        def response(footer):
            stream = io.BytesIO(contents + line(footer))
            stream.status = 200
            return nullcontext(stream)

        selector = {"view_id": "report", "generation": "1"}
        with patch.object(review.rehearsal, "open_response", return_value=response(terminal)):
            result = review.read_pinned({}, start, selector)
        self.assertEqual(result.bag, {("1",): 1, ("2",): 1, ("3",): 1})
        with (patch.object(review.rehearsal, "open_response", return_value=response({**terminal, "sha256": "0" * 64})),
              self.assertRaisesRegex(RuntimeError, "does not match")):
            review.read_pinned({}, start, selector)
        with (patch.object(review, "EXPORT_BYTES", len(contents) - 1),
              patch.object(review.rehearsal, "open_response", return_value=response(terminal)),
              self.assertRaisesRegex(review.rehearsal.DraftError, "export limit")):
            review.read_pinned({}, start, selector)

    def test_reduction_budget_keeps_the_original_when_no_trial_preserves_the_witness(self):
        original = suite()["cases"][0]
        original["seed"] = [upsert(str(index), "1") for index in range(16)]
        original["steps"] = original["steps"][:1]
        tables = {table["name"]: table for table in SCHEMA["tables"]}
        witness = {
            "name": original["steps"][0]["name"], "outcome": "different",
            "baseline_only": output("2"), "candidate_only": output("1"),
        }
        # The difference appears earlier even though its tuple counts are identical.
        with patch.object(review, "evaluate_case", return_value={"checks": [witness]}) as replay:
            reduced, evidence = review.minimize_witness(DAEMON, tables, BASELINE, MUTANT, original, witness)
        self.assertEqual(reduced, original)
        self.assertEqual(evidence, {"attempts": 12, "accepted": 0, "refused": 0, "completed": False})
        self.assertEqual(replay.call_count, 12)


@unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
class ReportChangeReviewTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema = self.root / "schema.json"
        self.schema.write_text(json.dumps(SCHEMA), encoding="utf-8")
        self.baseline = self.root / "baseline.sql"
        self.baseline.write_text(BASELINE, encoding="utf-8")
        self.candidate = self.root / "candidate.sql"
        self.suite = self.root / "suite.json"
        self.suite.write_text(json.dumps(suite()), encoding="utf-8")

    def run_review(self, sql, *args):
        self.candidate.write_text(sql, encoding="utf-8")
        return subprocess.run(
            [sys.executable, "-B", HELPER, "--daemon", DAEMON, "--schema", self.schema,
             "--baseline-sql", self.baseline, "--candidate-sql", self.candidate,
             "--suite", self.suite, *args],
            text=True, capture_output=True, timeout=45,
        )

    def seed_only(self, seed):
        self.suite.write_text(json.dumps({"format": review.HISTORY_FORMAT, "cases": [
            {"name": "Synthetic seed", "seed": seed, "steps": []},
        ]}), encoding="utf-8")

    def test_search_finds_a_nullable_correction_and_saves_a_replayable_witness(self):
        self.seed_only([upsert("1", "10"), upsert("2", "20")])
        source = json.loads(self.suite.read_text(encoding="utf-8"))
        witness = self.root / "witness.json"
        initial = self.run_review(MUTANT)
        self.assertEqual(initial.returncode, 0, initial.stderr)
        searched = self.run_review(MUTANT, "--search", "--counterexample-output", witness, "--minimize")
        self.assertEqual(searched.returncode, 2, searched.stderr)
        report = json.loads(searched.stdout)
        self.assertEqual(report["search"]["status"], "witness")
        self.assertEqual(report["search"]["seed_suite_sha256"], review.rehearsal.digest(source))
        self.assertEqual(report["search"]["checked"], 1)
        self.assertEqual(report["search"]["refused"], 0)
        seed, correction = report["cases"][0]["checks"]
        self.assertEqual(seed["outcome"], "matched")
        self.assertEqual(correction["baseline_only"], output("2"))
        self.assertEqual(correction["candidate_only"], output("1"))
        self.assertEqual(witness.stat().st_mode & 0o777, 0o600)
        self.assertEqual(json.loads(witness.read_text(encoding="utf-8"))["cases"][0]["steps"][0]["mutations"],
                         [upsert("1", None)])
        self.suite.write_bytes(witness.read_bytes())
        replay = self.run_review(MUTANT)
        self.assertEqual(replay.returncode, 2, replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["cases"][0]["checks"], report["cases"][0]["checks"])

    def test_search_reports_bounded_exhaustion_without_publishing_a_witness(self):
        self.seed_only([upsert(str(i), "10") for i in range(1, 6)])
        witness = self.root / "witness.json"
        result = self.run_review(BASELINE, "--search", "--counterexample-output", witness)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["outcome"], "matched")
        self.assertEqual(report["search"]["status"], "exhausted")
        self.assertEqual(report["search"]["checked"], 8)
        self.assertEqual(report["search"]["attempts"], 8)
        self.assertEqual(report["search"]["refused"], 0)
        self.assertFalse(witness.exists())

    def test_search_clones_a_quoted_text_key_without_colliding_with_seed(self):
        schema = {"format": SCHEMA["format"], "tables": [{"name": "Sales report", "primary_key": "order key", "columns": [
            {"name": "note", "type": "text", "nullable": False},
            {"name": "order key", "type": "text", "nullable": False},
        ]}]}
        self.schema.write_text(json.dumps(schema), encoding="utf-8")
        original = [{"op": "upsert", "table": "Sales report", "values": ["O'Brian \"order\"", "rowvane-synthetic-0"]}]
        self.seed_only(original)
        self.baseline.write_text('SELECT COUNT(*) AS shipments FROM "Sales report"', encoding="utf-8")
        witness = self.root / "witness.json"
        result = self.run_review('SELECT COUNT(DISTINCT note) AS shipments FROM "Sales report"',
                                 "--search", "--counterexample-output", witness)
        self.assertEqual(result.returncode, 2, result.stderr)
        case = json.loads(witness.read_text(encoding="utf-8"))["cases"][0]
        self.assertEqual(case["seed"], original)
        changed, = case["steps"][0]["mutations"]
        self.assertEqual(changed["op"], "upsert")
        self.assertEqual(changed["table"], "Sales report")
        self.assertEqual(changed["values"][0], original[0]["values"][0])
        self.assertNotEqual(changed["values"][1], original[0]["values"][1])
        self.assertEqual(json.loads(result.stdout)["search"]["checked"], 2)

    def test_search_can_distinguish_join_rules_when_a_customer_is_deleted(self):
        schema = {"format": SCHEMA["format"], "tables": [
            {"name": "orders", "primary_key": "id", "columns": [
                {"name": "id", "type": "int64", "nullable": False},
                {"name": "customer", "type": "text", "nullable": False},
            ]},
            {"name": "customers", "primary_key": "id", "columns": [
                {"name": "id", "type": "text", "nullable": False},
            ]},
        ]}
        self.schema.write_text(json.dumps(schema), encoding="utf-8")
        key = "C-'\"1"
        # Seed input intentionally lists the later schema table first.
        self.seed_only([{"op": "upsert", "table": "customers", "values": [key]},
                        {"op": "upsert", "table": "orders", "values": ["1", key]}])
        left = "SELECT COUNT(*) AS n FROM orders o LEFT JOIN customers c ON o.customer = c.id"
        self.baseline.write_text(left, encoding="utf-8")
        witness = self.root / "witness.json"
        result = self.run_review(left.replace("LEFT JOIN", "JOIN"), "--search", "--counterexample-output", witness)
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["search"]["checked"], 3)
        comparison = report["cases"][0]["checks"][-1]
        self.assertEqual(comparison["baseline_only"], [{"values": ["1"], "multiplicity": "1"}])
        self.assertEqual(comparison["candidate_only"], [{"values": ["0"], "multiplicity": "1"}])
        step, = json.loads(witness.read_text(encoding="utf-8"))["cases"][0]["steps"]
        self.assertEqual(step["mutations"], [{"op": "delete", "table": "customers", "values": [key]}])

    def test_search_distinguishes_schema_only_changes_and_refuses_existing_outputs(self):
        self.seed_only([upsert("1", "10")])
        witness = self.root / "witness.json"
        witness.write_bytes(b"existing\n")
        result = self.run_review(MUTANT, "--search", "--counterexample-output", witness)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(witness.read_bytes(), b"existing\n")
        witness.unlink()
        result = self.run_review(BASELINE.replace("AS shipments", "AS item_count"),
                                 "--search", "--counterexample-output", witness)
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["search"]["status"], "schema_difference")
        self.assertEqual(report["search"]["attempts"], 0)
        self.assertEqual(report["cases"][0]["checks"][0]["outcome"], "matched")
        self.assertEqual(json.loads(witness.read_text(encoding="utf-8"))["cases"][0]["steps"], [])

    def test_search_rejects_preexisting_steps_and_duplicate_seed_keys(self):
        result = self.run_review(MUTANT, "--search")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("one seed-only case", result.stderr)
        self.seed_only([upsert("1", "10"), upsert("1", "20")])
        result = self.run_review(MUTANT, "--search")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("distinct seed primary keys", result.stderr)

    def test_search_counts_native_result_limit_refusals_as_incomplete(self):
        # Exercise the ordinary paired export row limit with a smaller native
        # fixture. Two rows fit, while cloning a row exceeds the test ceiling.
        sql = "SELECT id FROM shipments"
        self.baseline.write_text(sql, encoding="utf-8")
        self.candidate.write_text(sql, encoding="utf-8")
        self.seed_only([upsert("1", "10"), upsert("2", "20")])
        witness = self.root / "witness.json"
        with (patch.object(review.rehearsal, "MAX_ROWS", 2), redirect_stdout(io.StringIO()) as stdout,
              redirect_stderr(io.StringIO()) as stderr):
            code = review.main(["--daemon", str(DAEMON), "--schema", str(self.schema),
                                "--baseline-sql", str(self.baseline), "--candidate-sql", str(self.candidate),
                                "--suite", str(self.suite), "--search", "--counterexample-output", str(witness)])
        self.assertEqual(code, 1, stderr.getvalue())
        self.assertTrue(stdout.getvalue(), stderr.getvalue())
        report = json.loads(stdout.getvalue())
        evidence = report["search"]
        self.assertEqual(report["outcome"], "matched")
        self.assertEqual(evidence["status"], "incomplete")
        self.assertEqual(evidence["attempts"], 6)
        self.assertEqual(evidence["checked"], 4)
        self.assertEqual(evidence["refused"], 2)
        self.assertEqual(evidence["checked"] + evidence["refused"], evidence["attempts"])
        self.assertFalse(witness.exists())

    def test_search_counts_numeric_overflow_as_a_refused_clone(self):
        key = {"name": "id", "type": "int64", "nullable": False}
        amount = {"name": "amount", "type": "decimal(1,0)", "nullable": False}
        schema = {"format": SCHEMA["format"], "tables": [
            {"name": "orders", "primary_key": "id", "columns": [key, amount, {**key, "name": "fee_id"}]},
            {"name": "fees", "primary_key": "id", "columns": [key, amount]},
        ]}
        self.schema.write_text(json.dumps(schema), encoding="utf-8")
        sql = "SELECT o.amount + f.amount AS total FROM orders o JOIN fees f ON o.fee_id = f.id"
        self.baseline.write_text(sql, encoding="utf-8")
        # Only the cloned fee has key 0 and makes the decimal addition overflow.
        self.seed_only([{"op": "upsert", "table": "orders", "values": ["1", "8", "0"]},
                        {"op": "upsert", "table": "fees", "values": ["1", "5"]}])
        result = self.run_review(sql, "--search")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertTrue(result.stdout, result.stderr)
        evidence = json.loads(result.stdout)["search"]
        self.assertEqual((evidence["status"], evidence["checked"], evidence["refused"]), ("incomplete", 3, 1))

    def test_search_aborts_on_inconsistent_native_evidence_before_saving_a_witness(self):
        self.seed_only([upsert("1", "10")])
        self.candidate.write_text(MUTANT, encoding="utf-8")
        witness = self.root / "witness.json"
        original = review.rehearsal.request

        def request(session, method, route, body, **options):
            status, result = original(session, method, route, body, **options)
            if route == "/transactions/check" and body["request"]["sequence"] == "2":
                if defect == "stale generation":
                    return 409, {"error": {"code": "VIEW_GENERATION_STALE"}}
                if defect == "impact":
                    result["report_impact"]["added_multiplicity"] = "123"
            if route == "/transactions" and body["sequence"] == "2" and defect == "receipt":
                result["receipt"]["commit"] = "0"
            return status, result

        for defect, message in (("stale generation", "VIEW_GENERATION_STALE"), ("impact", "predicted impact"),
                                ("receipt", "did not match the staged change")):
            with (self.subTest(defect=defect), patch.object(review.rehearsal, "request", side_effect=request),
                  redirect_stdout(io.StringIO()) as stdout, redirect_stderr(io.StringIO()) as stderr):
                code = review.main(["--daemon", str(DAEMON), "--schema", str(self.schema),
                                    "--baseline-sql", str(self.baseline), "--candidate-sql", str(self.candidate),
                                    "--suite", str(self.suite), "--search", "--counterexample-output", str(witness)])
                self.assertEqual(code, 1)
                self.assertIn(message, stderr.getvalue())
                self.assertEqual(stdout.getvalue(), "")
                self.assertFalse(witness.exists())

    def test_search_binds_reduced_witness_separately_from_checked_trial(self):
        self.seed_only([upsert("1", "10"), {"op": "upsert", "table": "shipments", "values": ["2", "west", "5"]}])
        original = self.root / "original.json"
        witness = self.root / "reduced.json"
        for output, options in ((original, []), (witness, ["--minimize"])):
            result = self.run_review(MUTANT, "--search", "--counterexample-output", output, *options)
            self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["minimization"]["accepted"], 1)
        self.assertNotEqual(original.read_bytes(), witness.read_bytes())
        self.assertEqual(report["suite_sha256"], sha256(original.read_bytes().rstrip(b"\n")).hexdigest())
        self.assertEqual(report["minimization"]["witness_sha256"], sha256(witness.read_bytes().rstrip(b"\n")).hexdigest())

    def test_distinguishes_count_queries_at_the_same_cut_and_saves_the_prefix(self):
        witness = self.root / "witness.json"
        result = self.run_review(MUTANT, "--counterexample-output", witness)
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["format"], "rowvane-report-change-review-v1")
        self.assertEqual(report["outcome"], "different")
        self.assertNotEqual(report["baseline_sql_sha256"], report["candidate_sql_sha256"])
        case, = report["cases"]
        self.assertEqual(case["schema_changes"], [])
        seed, correction = case["checks"]
        self.assertEqual(seed["outcome"], "matched")
        self.assertEqual(correction["outcome"], "different")
        self.assertEqual(correction["name"], "Quantity becomes unknown")
        self.assertEqual(int(correction["commit"]), int(seed["commit"]) + 1)
        self.assertEqual(correction["baseline_only"], output("2"))
        self.assertEqual(correction["candidate_only"], output("1"))
        self.assertEqual(correction["retry_after_restart"], "receipt_and_both_results_matched")
        self.assertEqual(witness.stat().st_mode & 0o777, 0o600)
        prefix = json.loads(witness.read_text(encoding="utf-8"))
        step, = prefix["cases"][0]["steps"]
        self.assertEqual(step["name"], "Quantity becomes unknown")
        self.suite.write_text(json.dumps(prefix), encoding="utf-8")
        replay = self.run_review(MUTANT)
        self.assertEqual(replay.returncode, 2, replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["cases"][0]["checks"], case["checks"])

    def test_alias_changes_are_visible_while_result_bags_still_match(self):
        candidate = BASELINE.replace("AS shipments", "AS item_count")
        result = self.run_review(candidate)
        self.assertEqual(result.returncode, 2, result.stderr)
        case, = json.loads(result.stdout)["cases"]
        self.assertEqual(case["schema_changes"], [
            {"position": 2, "baseline": {"name": "shipments", "type": "int128", "nullable": False},
             "candidate": {"name": "item_count", "type": "int128", "nullable": False}},
        ])
        self.assertEqual(len(case["checks"]), 3)
        self.assertTrue(all(check["outcome"] == "matched" for check in case["checks"]))

    def test_incompatible_output_is_visible_even_when_the_fixture_is_empty(self):
        current = suite()
        current["cases"][0].update(seed=[], expected=[], steps=[])
        self.suite.write_text(json.dumps(current), encoding="utf-8")
        result = self.run_review("SELECT id FROM shipments")
        self.assertEqual(result.returncode, 2, result.stderr)
        case, = json.loads(result.stdout)["cases"]
        check, = case["checks"]
        self.assertEqual(check["outcome"], "incompatible")
        self.assertEqual(check["baseline_only"], [])
        self.assertEqual(check["candidate_only"], [])
        self.assertEqual(len(case["schema_changes"]), 2)

    def test_matching_sql_reports_all_checked_steps_and_no_witness(self):
        witness = self.root / "witness.json"
        result = self.run_review(BASELINE, "--counterexample-output", witness)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["outcome"], "matched")
        case, = report["cases"]
        self.assertEqual(len(case["checks"]), 3)
        self.assertFalse(witness.exists())

    def test_paired_restart_rejects_a_contradictory_native_replay_receipt(self):
        native_call = review.rehearsal.call
        tables = {table["name"]: table for table in SCHEMA["tables"]}
        case = suite()["cases"][0]
        for field, value in (("outcome", "refused"), ("sequence", "99"), ("commit_id", "321"), ("replayed_receipt", 1)):
            with self.subTest(field=field):
                altered = False

                def call(session, method, route, payload=None):
                    nonlocal altered
                    reply = native_call(session, method, route, payload)
                    if route == "/transactions" and reply["replayed_receipt"] is True:
                        altered = True
                        return {**reply, field: value}
                    return reply

                with patch.object(review.rehearsal, "call", side_effect=call), self.assertRaisesRegex(
                        review.rehearsal.DraftError, "Retry did not preserve"):
                    review.evaluate_case(DAEMON, tables, BASELINE, BASELINE, case)
                self.assertTrue(altered)

    def test_existing_witness_is_preserved_and_minimize_requires_an_output(self):
        witness = self.root / "witness.json"
        witness.write_bytes(b"existing fixture\n")
        result = self.run_review(MUTANT, "--counterexample-output", witness)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("new output", result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(witness.read_bytes(), b"existing fixture\n")
        result = self.run_review(MUTANT, "--minimize")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("requires --counterexample-output", result.stderr)

    def test_replay_history_rejects_expectations_and_other_unknown_fields(self):
        self.suite.write_text(json.dumps({
            "format": "rowvane-report-change-history-v1",
            "cases": [{"name": "Fixture", "seed": [], "steps": [], "expected": []}],
        }), encoding="utf-8")
        result = self.run_review(MUTANT)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Invalid fields in report change case", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_quoted_table_names_can_match_a_default_temporary_report_name(self):
        for name in ("Rehearsed report", "Candidate report"):
            with self.subTest(name=name):
                schema = {**SCHEMA, "tables": [{**SCHEMA["tables"][0], "name": name}]}
                self.schema.write_text(json.dumps(schema), encoding="utf-8")
                current = suite()
                current["cases"][0].update(seed=[], expected=[], steps=[])
                self.suite.write_text(json.dumps(current), encoding="utf-8")
                sql = f'SELECT id FROM "{name}"'
                self.baseline.write_text(sql, encoding="utf-8")
                result = self.run_review(sql)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(json.loads(result.stdout)["outcome"], "matched")

    def test_minimization_removes_irrelevant_history_and_rechecks_the_same_difference(self):
        current = suite()
        case = current["cases"][0]
        case["seed"].append({"op": "upsert", "table": "shipments", "values": ["3", "west", "5"]})
        case["steps"].insert(0, {
            "name": "Independent west shipment arrives",
            "mutations": [{"op": "upsert", "table": "shipments", "values": ["4", "west", "12"]}],
            "expected": output("2"), "retry_after_restart": False,
        })
        self.suite.write_text(json.dumps(current), encoding="utf-8")
        witness = self.root / "reduced.json"
        result = self.run_review(MUTANT, "--counterexample-output", witness, "--minimize")
        self.assertEqual(result.returncode, 2, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(len(observed["cases"][0]["checks"]), 3)
        report = observed["minimization"]
        self.assertEqual(report["accepted"], 2)
        self.assertTrue(report["completed"])
        self.assertLessEqual(report["attempts"], 12)
        reduced = json.loads(witness.read_text(encoding="utf-8"))
        self.assertEqual(reduced["format"], "rowvane-report-change-history-v1")
        case, = reduced["cases"]
        self.assertEqual(case["seed"], [upsert("1", "10"), upsert("2", "20")])
        self.assertNotIn("expected", case)
        step, = case["steps"]
        self.assertEqual(step["name"], "Quantity becomes unknown")
        self.assertNotIn("expected", step)
        self.suite.write_text(json.dumps(reduced), encoding="utf-8")
        replay = self.run_review(MUTANT)
        self.assertEqual(replay.returncode, 2, replay.stderr)
        failure = json.loads(replay.stdout)["cases"][0]["checks"][-1]
        self.assertEqual(failure["baseline_only"], output("2"))
        self.assertEqual(failure["candidate_only"], output("1"))


if __name__ == "__main__":
    unittest.main()
