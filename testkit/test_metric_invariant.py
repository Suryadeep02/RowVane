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
HELPER = ROOT / "examples/rehearse_metric_invariant.py"
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()
SCHEMA = {"format": "rowvane-report-schema-v1", "tables": [{
    "name": "shipments", "primary_key": "id", "columns": [
        {"name": "id", "type": "int64", "nullable": False},
        {"name": "zone", "type": "text", "nullable": False},
        {"name": "label", "type": "text", "nullable": False},
        {"name": "quantity", "type": "int64", "nullable": True},
    ],
}]}
SQL = "SELECT zone, SUM(quantity) AS total FROM shipments GROUP BY zone"
SEED = [
    {"op": "upsert", "table": "shipments", "values": ["1", "east", "private-fixture-label", "10"]},
    {"op": "upsert", "table": "shipments", "values": ["2", "east", "synthetic-label-two", "20"]},
]
OPTIONS = {"format": "rowvane-metric-invariant-options-v1", "case_index": "0", "mutations": [
    {"seed_index": "0", "column": "label", "value": "private-replacement-label"},
    {"seed_index": "1", "column": "quantity", "value": "44"},
]}


def suite(expected="30", seed=None):
    return {"format": rehearsal.SUITE_FORMAT, "cases": [{
        "name": "Reviewed synthetic revenue", "seed": SEED if seed is None else seed,
        "expected": [{"values": ["east", expected], "multiplicity": "1"}], "steps": [],
    }]}


class MetricInvariantTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema = self.root / "schema.json"
        self.sql = self.root / "private-query.sql"
        self.cases = self.root / "private-suite.json"
        self.options = self.root / "private-options.json"
        self.proposal = self.root / "proposal.json"
        self.witness = self.root / "witness.json"
        self.write(self.schema, SCHEMA)
        self.sql.write_text(SQL, encoding="utf-8")
        self.write(self.cases, suite())
        self.write(self.options, OPTIONS)

    @staticmethod
    def write(path, document):
        path.write_text(json.dumps(document), encoding="utf-8")

    def common(self):
        return ["--schema", self.schema, "--sql", self.sql, "--suite", self.cases,
                "--options", self.options]

    def command(self, *args):
        return subprocess.run([sys.executable, "-B", HELPER, *map(str, args)], capture_output=True,
                              text=True, timeout=60, env={**os.environ, "OPENAI_API_KEY": "synthetic-test-key"})

    def select(self, choice="1"):
        return self.command("select", *self.common(), "--choice", choice, "--output", self.proposal)

    def check(self, reviewed=True):
        return self.command("check", *self.common(), "--proposal", self.proposal, "--daemon", DAEMON,
                            "--counterexample-output", self.witness, *(["--reviewed"] if reviewed else []))

    def assert_bound_result(self, result):
        self.assertEqual(result["table_count"], len(SCHEMA["tables"]))
        self.assertEqual(result["binding_sha256"], rehearsal.digest({
            key: value for key, value in result.items() if key != "binding_sha256"}))

    def test_local_selection_saves_private_bound_proposal_and_refuses_overwrite(self):
        result = self.select()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.proposal.stat().st_mode & 0o777, 0o600)
        original = self.proposal.read_bytes()
        document = json.loads(original)
        self.assertEqual(document["choice"], "1")
        self.assertEqual(document["mutation"]["value"], "private-replacement-label")
        self.assertEqual(document["expectation"], "equal")
        self.assertEqual(document["binding_sha256"], rehearsal.digest({
            key: value for key, value in document.items() if key != "binding_sha256"}))
        self.assertEqual(self.select("2").returncode, 1)
        self.assertEqual(self.proposal.read_bytes(), original)

    def test_preview_excludes_private_values_sql_paths_and_key(self):
        rule = self.root / "synthetic-rule.txt"
        rule.write_text("  Editing a display label should preserve synthetic revenue.\n", encoding="utf-8")
        result = self.command("draft", *self.common(), "--model", "test-model", "--show-request", "--rule-file", rule)
        self.assertEqual(result.returncode, 0, result.stderr)
        for secret in (SQL, "private-fixture-label", "private-replacement-label", "synthetic-label-two",
                       str(self.root), "synthetic-test-key", "\"44\"", "\"20\""):
            self.assertNotIn(secret, result.stdout)
        request = json.loads(result.stdout)
        self.assertFalse(request["store"])
        metadata = json.loads(request["input"])
        self.assertEqual([item["choice"] for item in metadata["options"]], ["1", "2"])
        self.assertEqual([item["column"] for item in metadata["options"]], ["label", "quantity"])
        self.assertEqual(metadata["synthetic_rule"], rule.read_text(encoding="utf-8"))
        self.assertFalse(self.proposal.exists())

    def test_rule_file_cannot_alias_any_private_input_or_output(self):
        from examples import rehearse_metric_invariant as invariant
        response = {"status": "completed", "output": [{"type": "message", "role": "assistant",
                    "status": "completed", "content": [{"type": "output_text", "text": '{"choice":"1","expectation":"equal"}'}]}]}
        for i, source in enumerate((self.schema, self.sql, self.cases, self.options)):
            symbolic, hard = self.root / f"symlink-{i}", self.root / f"hardlink-{i}"
            symbolic.symlink_to(source)
            os.link(source, hard)
            for alias in (source, symbolic, hard):
                with self.subTest(source=source.name, alias=alias.name):
                    preview = self.command("draft", *self.common(), "--model", "test-model", "--show-request", "--rule-file", alias)
                    self.assertEqual(preview.returncode, 1, preview.stderr)
                    self.assertEqual(preview.stdout, "")
                    args = ["draft", *map(str, self.common()), "--model", "test-model", "--send", "--output", str(self.proposal),
                            "--rule-file", str(alias)]
                    with patch.dict(os.environ, OPENAI_API_KEY="synthetic-test-key"), patch.object(invariant, "call_openai", return_value=response) as provider, \
                         contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
                        self.assertEqual(invariant.main(args), 1)
                        provider.assert_not_called()
                        self.assertFalse(self.proposal.exists())
        rule = self.root / "synthetic-rule.txt"
        rule.write_text("A synthetic rule", encoding="utf-8")
        args = ["draft", *map(str, self.common()), "--model", "test-model", "--send", "--output", str(rule), "--rule-file", str(rule)]
        with patch.dict(os.environ, OPENAI_API_KEY="synthetic-test-key"), patch.object(invariant, "call_openai", return_value=response) as provider, \
             contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(invariant.main(args), 1)
            provider.assert_not_called()
            self.assertEqual(rule.read_text(encoding="utf-8"), "A synthetic rule")

    def test_rule_alias_is_checked_against_the_file_read_even_if_input_path_changes(self):
        from examples import rehearse_metric_invariant as invariant
        old_sql = self.root / "retained-private-sql"
        os.link(self.sql, old_sql)
        original_read = invariant.read_inputs

        def move_input(options):
            result = original_read(options)
            self.sql.unlink()
            self.sql.write_text("different file", encoding="utf-8")
            return result

        args = ["draft", *map(str, self.common()), "--model", "test-model", "--send", "--output", str(self.proposal),
                "--rule-file", str(old_sql)]
        response = {"status": "completed", "output": [{"type": "message", "role": "assistant",
                    "status": "completed", "content": [{"type": "output_text", "text": '{"choice":"1","expectation":"equal"}'}]}]}
        with patch.dict(os.environ, OPENAI_API_KEY="synthetic-test-key"), patch.object(invariant, "read_inputs", side_effect=move_input), \
             patch.object(invariant, "call_openai", return_value=response) as provider, \
             contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(invariant.main(args), 1)
            provider.assert_not_called()
            self.assertFalse(self.proposal.exists())

    def test_rejects_unknown_key_malformed_noop_and_duplicate_seed(self):
        for mutation in (
            {"seed_index": "0", "column": "id", "value": "3"},
            {"seed_index": "0", "column": "missing", "value": "3"},
            {"seed_index": "0", "column": "label", "value": "private-fixture-label"},
            {"seed_index": "0", "column": "quantity", "value": 3},
            {"seed_index": "0", "column": "label", "value": None},
            {"seed_index": "01", "column": "label", "value": "another"},
            {"seed_index": "9", "column": "label", "value": "another"},
            {"seed_index": "1", "column": "label", "value": "another", "op": "delete"},
        ):
            with self.subTest(mutation=mutation):
                self.write(self.options, {**OPTIONS, "mutations": [mutation]})
                self.assertEqual(self.select().returncode, 1)
                self.assertFalse(self.proposal.exists())
        self.write(self.options, OPTIONS)
        self.write(self.cases, suite(seed=[SEED[0], SEED[0]]))
        self.assertEqual(self.select().returncode, 1)
        self.assertFalse(self.proposal.exists())

    def test_check_requires_review_and_unchanged_inputs(self):
        self.assertEqual(self.select().returncode, 0)
        self.assertEqual(self.check(reviewed=False).returncode, 1)
        self.sql.write_text(SQL + " ", encoding="utf-8")
        self.assertEqual(self.check().returncode, 1)
        self.sql.write_text(SQL, encoding="utf-8")
        document = json.loads(self.proposal.read_bytes())
        document["mutation"]["value"] = "tampered-value"
        document.pop("binding_sha256")
        document["binding_sha256"] = rehearsal.digest(document)
        self.write(self.proposal, document)
        self.assertEqual(self.check().returncode, 1)
        self.assertFalse(self.witness.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_native_equality_and_difference_with_replayable_witness(self):
        self.assertEqual(self.select().returncode, 0)
        equal = self.check()
        self.assertEqual(equal.returncode, 0, equal.stderr)
        result = json.loads(equal.stdout)
        self.assertEqual(result["outcome"], "equal")
        self.assert_bound_result(result)
        self.assertEqual(result["rehearsal"]["cases"][0]["checks"][0]["commit"], "4")
        self.assertEqual(result["rehearsal"]["cases"][0]["outcome"], "matched")
        self.assertFalse(self.witness.exists())
        self.proposal.unlink()
        self.assertEqual(self.select("2").returncode, 0)
        different = self.check()
        self.assertEqual(different.returncode, 2, different.stderr)
        result = json.loads(different.stdout)
        self.assertEqual(result["outcome"], "different")
        self.assert_bound_result(result)
        checks = result["rehearsal"]["cases"][0]["checks"]
        self.assertEqual(checks[0]["missing"], [])
        self.assertEqual(checks[1]["missing"], [{"values": ["east", "30"], "multiplicity": "1"}])
        self.assertEqual(checks[1]["unexpected"], [{"values": ["east", "54"], "multiplicity": "1"}])
        self.assertEqual(self.witness.stat().st_mode & 0o777, 0o600)
        saved = json.loads(self.witness.read_bytes())
        self.assertEqual(result["rehearsal"]["suite_sha256"], rehearsal.digest(saved))
        replay = rehearsal.run(DAEMON, SCHEMA, SQL, saved, True)
        self.assertEqual(replay["outcome"], "counterexample")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_native_weighted_bag_detects_changed_multiplicity_with_equal_row_count(self):
        self.sql.write_text("SELECT quantity FROM shipments", encoding="utf-8")
        case = suite(seed=[SEED[0], {**SEED[1], "values": ["2", "east", "synthetic-label-two", "10"]}])
        case["cases"][0]["expected"] = [{"values": ["10"], "multiplicity": "2"}]
        self.write(self.cases, case)
        self.assertEqual(self.select("2").returncode, 0)
        checked = self.check()
        self.assertEqual(checked.returncode, 2, checked.stderr)
        variant = json.loads(checked.stdout)["rehearsal"]["cases"][0]["checks"][1]
        self.assertEqual(variant["missing"], [{"values": ["10"], "multiplicity": "1"}])
        self.assertEqual(variant["unexpected"], [{"values": ["44"], "multiplicity": "1"}])

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_bad_reviewed_baseline_is_incomplete_and_never_a_mutation_witness(self):
        self.write(self.cases, suite(expected="99"))
        self.assertEqual(self.select().returncode, 0)
        result = self.check()
        self.assertEqual(result.returncode, 3, result.stderr)
        evidence = json.loads(result.stdout)
        self.assertEqual(evidence["outcome"], "incomplete")
        self.assert_bound_result(evidence)
        self.assertEqual(evidence["reason"], "baseline_mismatch")
        self.assertEqual(len(evidence["rehearsal"]["cases"][0]["checks"]), 1)
        self.assertFalse(self.witness.exists())

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon first")
    def test_native_unsupported_query_is_incomplete_without_a_witness(self):
        self.sql.write_text("SELECT missing_column FROM shipments", encoding="utf-8")
        self.assertEqual(self.select().returncode, 0)
        result = self.check()
        self.assertEqual(result.returncode, 3, result.stderr)
        evidence = json.loads(result.stdout)
        self.assertEqual((evidence["outcome"], evidence["reason"], evidence["rehearsal"]),
                         ("incomplete", "native_validation_failed", None))
        self.assert_bound_result(evidence)
        self.assertFalse(self.witness.exists())

    def test_impossible_native_seed_commit_and_evidence_limit_are_bound_incomplete(self):
        from examples import rehearse_metric_invariant as invariant
        self.assertEqual(self.select().returncode, 0)
        args = ["check", *map(str, self.common()), "--proposal", str(self.proposal), "--daemon", str(DAEMON),
                "--reviewed", "--counterexample-output", str(self.witness)]
        for commit, variant in (("0", "1"), ("18446744073709551614", "18446744073709551615"), ("4", "6")):
            fake = {"cases": [{"checks": [{"commit": commit}, {"commit": variant}]}], "outcome": "matched"}
            with self.subTest(commit=commit, variant=variant), patch.object(rehearsal, "run", return_value=fake), \
                 contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(invariant.main(args), 3)
                evidence = json.loads(output.getvalue())
                self.assertEqual((evidence["outcome"], evidence["reason"], evidence["rehearsal"]),
                                 ("incomplete", "native_validation_failed", None))
                self.assert_bound_result(evidence)
        fake = {"cases": [{"checks": [{"commit": "4"}, {"commit": "5"}]}], "outcome": "counterexample",
                "large_evidence": "x" * 3000}
        with patch.object(rehearsal, "run", return_value=fake), patch.object(rehearsal, "RESULT_LIMIT", 1000), \
             contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(invariant.main(args), 3)
            evidence = json.loads(output.getvalue())
            self.assertEqual((evidence["outcome"], evidence["reason"], evidence["rehearsal"]),
                             ("incomplete", "evidence_limit", None))
            self.assert_bound_result(evidence)
        self.assertFalse(self.witness.exists())

    def test_mock_provider_must_choose_exact_option_and_equality(self):
        from examples import rehearse_metric_invariant as invariant
        def reply(body):
            return {"status": "completed", "output": [{"type": "message", "role": "assistant",
                    "status": "completed", "content": [{"type": "output_text", "text": json.dumps(body)}]}]}
        args = ["draft", *map(str, self.common()), "--model", "test-model", "--send", "--output", str(self.proposal)]
        for body in ({"choice": "99", "expectation": "equal"}, {"choice": "1", "expectation": "different"},
                     {"choice": "1", "expectation": "equal", "sql": SQL}):
            with patch.dict(os.environ, OPENAI_API_KEY="synthetic-test-key"), patch.object(invariant, "call_openai", return_value=reply(body)), \
                 contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(invariant.main(args), 1)
                self.assertFalse(self.proposal.exists())
        captured = []
        def provider(payload, key):
            captured.append(payload)
            return reply({"choice": "2", "expectation": "equal"})
        with patch.dict(os.environ, OPENAI_API_KEY="synthetic-test-key"), patch.object(invariant, "call_openai", side_effect=provider), \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(invariant.main(args), 0)
        self.assertEqual(json.loads(self.proposal.read_bytes())["choice"], "2")
        self.assertNotIn(SQL, json.dumps(captured))
        self.assertNotIn("private-fixture-label", json.dumps(captured))


if __name__ == "__main__":
    unittest.main()
