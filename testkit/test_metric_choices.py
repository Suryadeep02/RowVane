from contextlib import ExitStack, redirect_stderr, redirect_stdout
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
HELPER = ROOT / "examples" / "compare_metric_choices.py"
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()
SCHEMA = {
    "format": "rowvane-report-schema-v1",
    "tables": [{
        "name": "shipments", "primary_key": "id", "columns": [
            {"name": "id", "type": "int64", "nullable": False},
            {"name": "warehouse", "type": "text", "nullable": False},
            {"name": "quantity", "type": "int64", "nullable": True},
        ],
    }],
}
QUESTION = "How many shipments should count when the quantity is unknown?"
BASELINE = "SELECT warehouse, COUNT(*) AS shipments FROM shipments GROUP BY warehouse"
CANDIDATE = BASELINE.replace("COUNT(*)", "COUNT(quantity)")
FAKE_KEY = "private-test-credential-73"


def row(count):
    return [{"values": ["east", count], "multiplicity": "1"}]


def upsert(key, quantity):
    return {"op": "upsert", "table": "shipments", "values": [key, "east", quantity]}


def provider_proposal():
    return {
        "choices": {
            "first": {"label": "Every shipment", "rule": "Count all rows, including unknown quantities.", "sql": BASELINE},
            "second": {"label": "Measured shipments", "rule": "Count only rows with a known quantity.", "sql": CANDIDATE},
        },
        "cases": [{
            "name": "Quantity becomes unknown",
            "seed": [upsert("1", "10"), upsert("2", "20")],
            "steps": [
                {"name": "Remove quantity", "mutations": [upsert("2", None)], "retry_after_restart": True},
                {"name": "Restore quantity", "mutations": [upsert("2", "30")], "retry_after_restart": False},
            ],
        }],
    }


def proposal():
    draft = provider_proposal()
    return {"format": "rowvane-metric-choices-v1", "schema_sha256": rehearsal.digest(SCHEMA),
            "choices": draft["choices"],
            "history": {"format": "rowvane-report-change-history-v1", "cases": draft["cases"]}}


def response(body):
    return {"status": "completed", "output": [{
        "type": "message", "role": "assistant", "status": "completed",
        "content": [{"type": "output_text", "text": json.dumps(body)}],
    }]}


class MetricChoicesTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema = self.root / "schema.json"
        self.schema.write_text(json.dumps(SCHEMA), encoding="utf-8")
        self.question = self.root / "question.txt"
        self.question.write_text(QUESTION, encoding="utf-8")
        self.proposal = self.root / "proposal.json"
        self.proposal.write_text(json.dumps(proposal()), encoding="utf-8")

    def command(self, *args):
        return subprocess.run(
            [sys.executable, "-B", str(HELPER), *(str(arg) for arg in args)], text=True,
            capture_output=True, env={**os.environ, "OPENAI_API_KEY": FAKE_KEY}, timeout=60,
        )

    def draft_args(self):
        return ["draft", "--schema", str(self.schema), "--question-file", str(self.question),
                "--model", "test-model", "--reasoning-effort", "high"]

    def compare_args(self):
        return ["compare", "--schema", str(self.schema), "--daemon", str(DAEMON), "--proposal", str(self.proposal)]

    def choose_args(self, output):
        return ["choose", "--schema", str(self.schema), "--daemon", str(DAEMON),
                "--proposal", str(self.proposal), "--choice", "second", "--output", str(output)]

    def decision_args(self, output):
        return ["decision", "--schema", str(self.schema), "--daemon", str(DAEMON),
                "--proposal", str(self.proposal), "--output", str(output)]

    def save_regression(self, decision, output, choice):
        return self.command("save-regression", "--daemon", DAEMON, "--decision", decision,
                            "--choice", choice, "--output", output)

    def regress(self, artifact, sql):
        candidate = self.root / "candidate.sql"
        candidate.write_text(sql, encoding="utf-8")
        return self.command("regress", "--daemon", DAEMON, "--regression", artifact,
                            "--candidate-sql", candidate)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_regression_freezes_selected_decision_and_checks_candidate_offline(self):
        decision_path = ROOT / "console/src/metric-decision-example.json"
        decision = json.loads(decision_path.read_text(encoding="utf-8"))
        for choice, selected, other in (("first", BASELINE, CANDIDATE), ("second", CANDIDATE, BASELINE)):
            with self.subTest(choice=choice):
                artifact = self.root / f"{choice}.json"
                result = self.save_regression(decision_path, artifact, choice)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(artifact.stat().st_mode & 0o777, 0o600)
                original = artifact.read_bytes()
                document = json.loads(original)
                self.assertEqual(document["format"], "rowvane-metric-regression-v1")
                self.assertEqual(document["decision"], decision)
                self.assertEqual(document["choice"], choice)
                self.assertEqual(document["expected"]["rows"], decision["observation"][choice])
                self.assertEqual(document["expected"]["columns"], decision["review"]["cases"][0]["baseline_columns"])
                self.assertEqual(document["binding_sha256"], rehearsal.digest({
                    key: value for key, value in document.items() if key != "binding_sha256"}))
                for sql, status, outcome in ((selected, 0, "matched"), (other, 2, "different"),
                                             (selected.replace("AS shipments", "AS items"), 2, "different")):
                    checked = self.regress(artifact, sql)
                    self.assertEqual(checked.returncode, status, checked.stderr)
                    self.assertEqual(json.loads(checked.stdout)["outcome"], outcome)
                self.assertEqual(self.save_regression(decision_path, artifact, choice).returncode, 1)
                self.assertEqual(artifact.read_bytes(), original)
        rejected = self.root / "rejected.json"
        self.assertEqual(self.save_regression(decision_path, rejected, "reject").returncode, 1)
        self.assertFalse(rejected.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_regression_refuses_altered_evidence_even_with_recomputed_outer_binding(self):
        decision_path = ROOT / "console/src/metric-decision-example.json"
        artifact = self.root / "selected.json"
        saved = self.save_regression(decision_path, artifact, "second")
        self.assertEqual(saved.returncode, 0, saved.stderr)
        original = artifact.read_bytes()

        def rebind(document):
            document.pop("binding_sha256")
            document["binding_sha256"] = rehearsal.digest(document)

        for alteration in ("choice", "expected", "witness", "decision", "forged-native"):
            with self.subTest(alteration=alteration):
                document = json.loads(original)
                if alteration == "choice":
                    document["choice"] = "reject"
                elif alteration == "expected":
                    document["expected"]["rows"][0]["multiplicity"] = "3"
                elif alteration == "witness":
                    document["witness_sha256"] = "0" * 64
                elif alteration == "decision":
                    document["decision"]["binding_sha256"] = "0" * 64
                else:
                    # Keep the two bags' difference unchanged while inventing a common row.
                    fictitious = {"values": ["west", "4"], "multiplicity": "2"}
                    for choice in ("first", "second"):
                        document["decision"]["observation"][choice].append(fictitious)
                    document["expected"]["rows"].append(fictitious)
                    rebind(document["decision"])
                rebind(document)
                artifact.write_text(json.dumps(document), encoding="utf-8")
                result = self.regress(artifact, CANDIDATE)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertEqual(result.stdout, "")

    def test_regression_refuses_unbounded_or_ambiguous_json(self):
        fixture = self.root / "bad-regression.json"
        for text in (" " * (1024 * 1024 + 1), '{"format":"one","format":"two"}',
                     '{"case_index":-0}', '{"step_count":1e0}', '{"step_count":1.0}'):
            with self.subTest(text=text[:60]):
                fixture.write_text(text, encoding="utf-8")
                result = self.regress(fixture, BASELINE)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertRegex(result.stderr, "1.*bytes|repeats a field|exact unsigned integer")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_regression_never_invokes_provider(self):
        from examples import compare_metric_choices as metric

        decision = ROOT / "console/src/metric-decision-example.json"
        artifact = self.root / "offline-regression.json"
        candidate = self.root / "candidate.sql"
        candidate.write_text(CANDIDATE, encoding="utf-8")
        with patch.object(metric, "call_openai", side_effect=AssertionError("Unexpected provider call")) as provider, \
                patch.dict(os.environ, {"OPENAI_API_KEY": FAKE_KEY}), redirect_stdout(io.StringIO()):
            self.assertEqual(metric.main(["save-regression", "--daemon", str(DAEMON), "--decision", str(decision),
                                          "--choice", "second", "--output", str(artifact)]), 0)
            self.assertEqual(metric.main(["regress", "--daemon", str(DAEMON), "--regression", str(artifact),
                                          "--candidate-sql", str(candidate)]), 0)
            provider.assert_not_called()

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_regression_checks_duplicate_weight_and_column_nullability(self):
        for first, second, variant, seed in (
            ("SELECT warehouse FROM shipments", "SELECT warehouse FROM shipments WHERE quantity IS NOT NULL",
             "SELECT DISTINCT warehouse FROM shipments", [upsert("1", "10"), upsert("2", None)]),
            ("SELECT quantity AS value FROM shipments WHERE quantity IS NOT NULL",
             "SELECT quantity AS value FROM shipments WHERE quantity > 1",
             "SELECT id AS value FROM shipments", [upsert("1", "1")]),
        ):
            with self.subTest(first=first):
                doc = proposal()
                doc["choices"]["first"]["sql"] = first
                doc["choices"]["second"]["sql"] = second
                doc["history"]["cases"][0].update(seed=seed, steps=[])
                self.proposal.write_text(json.dumps(doc), encoding="utf-8")
                decision_path = self.root / "decision-regression.json"
                artifact = self.root / "fixture-regression.json"
                result = self.command(*self.decision_args(decision_path))
                self.assertEqual(result.returncode, 0, result.stderr)
                result = self.save_regression(decision_path, artifact, "first")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.regress(artifact, first).returncode, 0)
                failed = self.regress(artifact, variant)
                self.assertEqual(failed.returncode, 2, failed.stderr)
                self.assertEqual(json.loads(failed.stdout)["outcome"], "different")
                decision_path.unlink()
                artifact.unlink()

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_decision_binds_both_complete_native_bags_to_the_first_distinguishing_change(self):
        output = self.root / "decision.json"
        result = self.command(*self.decision_args(output))
        self.assertEqual(result.returncode, 0, result.stderr)
        decision = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(decision["format"], "rowvane-metric-decision-v1")
        self.assertEqual(decision["schema"], SCHEMA)
        self.assertEqual(decision["proposal"], proposal())
        self.assertEqual(decision["proposal_sha256"], rehearsal.digest(proposal()))
        observed = decision["observation"]
        self.assertEqual(observed["case_index"], 0)
        self.assertEqual(observed["step_count"], 1)
        check = decision["review"]["cases"][0]["checks"][1]
        self.assertEqual(observed["commit"], check["commit"])
        self.assertEqual(observed["first"], row("2"))
        self.assertEqual(observed["second"], row("1"))
        recorded = ROOT / "console/src/metric-decision-example.json"
        self.assertEqual(decision, json.loads(recorded.read_text(encoding="utf-8")))
        binding = decision.pop("binding_sha256")
        self.assertEqual(binding, rehearsal.digest(decision))
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)
        original = output.read_bytes()
        again = self.command(*self.decision_args(output))
        self.assertEqual(again.returncode, 1)
        self.assertEqual(output.read_bytes(), original)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_decision_includes_unchanged_groups_even_when_the_seed_distinguishes_the_rules(self):
        doc = proposal()
        case = doc["history"]["cases"][0]
        case["seed"] = [upsert("1", "10"), upsert("2", None),
                        {"op": "upsert", "table": "shipments", "values": ["3", "west", "10"]}]
        case["steps"] = []
        self.proposal.write_text(json.dumps(doc), encoding="utf-8")
        output = self.root / "decision.json"
        result = self.command(*self.decision_args(output))
        self.assertEqual(result.returncode, 0, result.stderr)
        decision = json.loads(output.read_text(encoding="utf-8"))
        common = {"values": ["west", "1"], "multiplicity": "1"}
        observed = decision["observation"]
        self.assertEqual(observed["step_count"], 0)
        self.assertEqual(observed["first"], row("2") + [common])
        self.assertEqual(observed["second"], row("1") + [common])
        self.assertEqual(decision["review"]["cases"][0]["checks"][0]["baseline_only"], row("2"))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_decision_refuses_a_matching_history_or_changed_output_schema(self):
        for sql, message in ((BASELINE.replace("COUNT(*)", "COUNT(id)"), "No distinguishing"),
                             (CANDIDATE.replace("AS shipments", "AS items"), "output schema")):
            with self.subTest(sql=sql):
                doc = proposal()
                doc["choices"]["second"]["sql"] = sql
                self.proposal.write_text(json.dumps(doc), encoding="utf-8")
                output = self.root / "decision.json"
                result = self.command(*self.decision_args(output))
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn(message, result.stderr)
                self.assertFalse(output.exists())

    def test_preview_only_sends_schema_and_question_and_asks_for_two_choices(self):
        result = self.command(*self.draft_args(), "--show-request")
        self.assertEqual(result.returncode, 0, result.stderr)
        body = json.loads(result.stdout)
        self.assertEqual(json.loads(body["input"]), {"schema": SCHEMA, "question": QUESTION})
        self.assertEqual(body["model"], "test-model")
        self.assertFalse(body["store"])
        self.assertEqual(body["reasoning"], {"effort": "high"})
        self.assertNotIn("tools", body)
        self.assertNotIn(FAKE_KEY, result.stdout)
        self.assertNotIn(str(self.root), result.stdout)
        schema = body["text"]["format"]["schema"]
        self.assertTrue(body["text"]["format"]["strict"])
        self.assertEqual(set(schema["properties"]["choices"]["properties"]), {"first", "second"})
        case = schema["properties"]["cases"]["items"]["properties"]
        self.assertEqual(set(case), {"name", "seed", "steps"})
        self.assertNotIn('"expected"', json.dumps(schema))

    def test_preview_refuses_key_in_question_without_leaking_it(self):
        self.question.write_text("This is " + FAKE_KEY, encoding="utf-8")
        result = self.command(*self.draft_args(), "--show-request")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertNotIn(FAKE_KEY, result.stderr)

    def test_sending_and_review_require_explicit_flags(self):
        from examples import compare_metric_choices as metric

        for args in (
            [*self.draft_args(), "--se"],
            ["rehearse", "--schema", str(self.schema), "--daemon", str(DAEMON),
             "--selection", str(self.proposal), "--r"],
        ):
            with self.subTest(flag=args[-1]), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                metric.main(args)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_compare_distinguishes_interpretations_with_actual_result_rows_and_private_witness(self):
        witness = self.root / "witness.json"
        result = self.command(*self.compare_args(), "--counterexample-output", witness)
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["format"], "rowvane-report-change-review-v1")
        self.assertEqual(report["outcome"], "different")
        case, = report["cases"]
        seed, difference = case["checks"]
        self.assertEqual(seed["outcome"], "matched")
        self.assertEqual(difference["baseline_only"], row("2"))
        self.assertEqual(difference["candidate_only"], row("1"))
        self.assertEqual(difference["retry_after_restart"], "receipt_and_both_results_matched")
        self.assertEqual(int(difference["commit"]), int(seed["commit"]) + 1)
        self.assertEqual(witness.stat().st_mode & 0o777, 0o600)
        history = json.loads(witness.read_text(encoding="utf-8"))
        self.assertEqual(history["format"], "rowvane-report-change-history-v1")
        self.assertEqual(history["cases"][0]["steps"], provider_proposal()["cases"][0]["steps"][:1])
        self.assertNotIn("expected", history["cases"][0])

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_matching_history_produces_no_witness(self):
        doc = proposal()
        doc["choices"]["second"] = {"label": "Count identifiers", "rule": "Count known identifiers.",
                                   "sql": BASELINE.replace("COUNT(*)", "COUNT(id)")}
        self.proposal.write_text(json.dumps(doc), encoding="utf-8")
        witness = self.root / "witness.json"
        result = self.command(*self.compare_args(), "--counterexample-output", witness)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["outcome"], "matched")
        self.assertEqual([check["outcome"] for check in report["cases"][0]["checks"]], ["matched"] * 3)
        self.assertFalse(witness.exists())

    def test_compare_rejects_other_schema_and_model_expected_bags_before_starting_daemon(self):
        for invalid in (
            {**proposal(), "schema_sha256": "a" * 64},
            {**proposal(), "history": {"format": rehearsal.SUITE_FORMAT, "cases": []}},
            {**proposal(), "history": {"format": "rowvane-report-change-history-v1", "cases": [
                {**provider_proposal()["cases"][0], "expected": row("2")},
            ]}},
        ):
            with self.subTest(invalid=invalid):
                self.proposal.write_text(json.dumps(invalid), encoding="utf-8")
                result = self.command("compare", "--schema", self.schema, "--daemon", self.root / "absent",
                                      "--proposal", self.proposal)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertRegex(result.stderr, "schema|history|fields")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_choose_records_exact_expectations_for_one_interpretation_and_replays_offline(self):
        selected = self.root / "selection.json"
        result = self.command(*self.choose_args(selected))
        self.assertEqual(result.returncode, 0, result.stderr)
        choice = json.loads(selected.read_text(encoding="utf-8"))
        self.assertEqual(choice["format"], "rowvane-metric-selection-v1")
        self.assertEqual(choice["choice"], "second")
        self.assertEqual(choice["interpretation"]["sql"], CANDIDATE)
        self.assertEqual(choice["schema_sha256"], rehearsal.digest(SCHEMA))
        self.assertEqual(choice["suite"]["format"], rehearsal.SUITE_FORMAT)
        case, = choice["suite"]["cases"]
        self.assertEqual(case["expected"], row("2"))
        self.assertEqual(case["steps"][0]["expected"], row("1"))
        self.assertEqual(case["steps"][1]["expected"], row("2"))
        self.assertEqual(selected.stat().st_mode & 0o777, 0o600)
        replay = self.command("rehearse", "--schema", self.schema, "--daemon", DAEMON, "--selection", selected)
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["expectations"], "unreviewed")
        reviewed = self.command("rehearse", "--schema", self.schema, "--daemon", DAEMON,
                               "--selection", selected, "--reviewed")
        self.assertEqual(reviewed.returncode, 0, reviewed.stderr)
        self.assertEqual(json.loads(reviewed.stdout)["expectations"], "reviewed")
        choice["suite"]["cases"][0]["steps"][0]["expected"] = row("2")
        selected.write_text(json.dumps(choice), encoding="utf-8")
        changed = self.command("rehearse", "--schema", self.schema, "--daemon", DAEMON, "--selection", selected)
        self.assertEqual(changed.returncode, 2, changed.stderr)
        actual = json.loads(changed.stdout)
        self.assertEqual(actual["outcome"], "counterexample")
        self.assertEqual(actual["expectations"], "unreviewed")

    def test_existing_artifacts_are_preserved(self):
        existing = self.root / "existing.json"
        existing.write_bytes(b"existing")
        self.assertEqual(self.command(*self.compare_args(), "--counterexample-output", existing).returncode, 1)
        self.assertEqual(self.command(*self.choose_args(existing)).returncode, 1)
        self.assertEqual(existing.read_bytes(), b"existing")

    def test_send_requires_new_output_and_valid_local_daemon_before_contact(self):
        from examples import compare_metric_choices as metric

        output = self.root / "proposal.json"
        new_output = self.root / "fresh.json"
        args = [*self.draft_args(), "--send", "--daemon", str(self.root / "missing-daemon")]
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, {"OPENAI_API_KEY": FAKE_KEY}))
            provider = stack.enter_context(patch.object(metric, "call_openai"))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(io.StringIO()))
            self.assertEqual(metric.main([*args, "--output", str(output)]), 1)
            self.assertEqual(metric.main([*args, "--output", str(new_output)]), 1)
        provider.assert_not_called()
        self.assertEqual(json.loads(output.read_text(encoding="utf-8")), proposal())
        self.assertFalse(new_output.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_send_checks_both_candidates_and_saves_only_validated_private_proposals(self):
        from examples import compare_metric_choices as metric

        output = self.root / "validated.json"
        args = [*self.draft_args(), "--send", "--daemon", str(DAEMON), "--output", str(output)]
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, {"OPENAI_API_KEY": FAKE_KEY}))
            provider = stack.enter_context(patch.object(metric, "call_openai", return_value=response(provider_proposal())))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(io.StringIO()))
            self.assertEqual(metric.main(args), 0)
        provider.assert_called_once()
        request, key = provider.call_args.args
        self.assertEqual(json.loads(request["input"]), {"schema": SCHEMA, "question": QUESTION})
        self.assertEqual(key, FAKE_KEY)
        self.assertEqual(json.loads(output.read_text(encoding="utf-8")), proposal())
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_send_rejects_credentials_unvalidated_sql_and_invalid_synthetic_values(self):
        from examples import compare_metric_choices as metric

        for field, value in (("label", FAKE_KEY), ("sql", "DELETE FROM shipments")):
            with self.subTest(field=field):
                draft = provider_proposal()
                draft["choices"]["second"][field] = value
                self.assert_rejected_draft(metric, response(draft))
        draft = provider_proposal()
        draft["cases"][0]["seed"][0]["values"][0] = 101
        self.assert_rejected_draft(metric, response(draft))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_send_rejects_duplicate_sql_in_provider_text(self):
        from examples import compare_metric_choices as metric

        reply = response(provider_proposal())
        content = reply["output"][0]["content"][0]
        content["text"] = content["text"].replace('"sql":', '"sql":"discarded", "sql":', 1)
        self.assertIn("repeats a field", self.assert_rejected_draft(metric, reply))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_send_rejects_proposal_when_selection_would_exceed_size_limit(self):
        from examples import compare_metric_choices as metric

        # The first suite fits in 64 KiB, but its SQL and interpretation push the selection over.
        draft = provider_proposal()
        draft["cases"] = [{"name": "Wide shipment", "seed": [
            {"op": "upsert", "table": "shipments", "values": ["1", "x" * 1024, "2"]},
        ], "steps": []}]
        sql = "SELECT " + ", ".join(f"warehouse AS w{i}" for i in range(62)) + " FROM shipments"
        draft["choices"]["first"]["sql"] = sql
        draft["choices"]["second"]["sql"] = sql + " WHERE quantity IS NULL"
        self.assertIn("size limit", self.assert_rejected_draft(metric, response(draft)))

    def assert_rejected_draft(self, metric, reply):
        output = self.root / "rejected.json"
        args = [*self.draft_args(), "--send", "--daemon", str(DAEMON), "--output", str(output)]
        stdout, stderr = io.StringIO(), io.StringIO()
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, {"OPENAI_API_KEY": FAKE_KEY}))
            provider = stack.enter_context(patch.object(metric, "call_openai", return_value=reply))
            stack.enter_context(redirect_stdout(stdout))
            stack.enter_context(redirect_stderr(stderr))
            self.assertEqual(metric.main(args), 1)
        provider.assert_called_once()
        self.assertFalse(output.exists())
        self.assertEqual(stdout.getvalue(), "")
        self.assertNotIn(FAKE_KEY, stderr.getvalue())
        return stderr.getvalue()


if __name__ == "__main__":
    unittest.main()
