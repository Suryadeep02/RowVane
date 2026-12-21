import copy
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from examples import rehearse_report


ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "examples" / "rehearse_report.py"
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()
SCHEMA = {
    "format": "rowvane-report-schema-v1",
    "tables": [
        {"name": "orders", "primary_key": "id", "columns": [
            {"name": "id", "type": "int64", "nullable": False},
            {"name": "customer", "type": "int64", "nullable": False},
        ]},
        {"name": "customers", "primary_key": "id", "columns": [
            {"name": "id", "type": "int64", "nullable": False},
            {"name": "segment", "type": "text", "nullable": True},
        ]},
    ],
}
SQL = "SELECT o.customer, c.segment FROM orders o LEFT JOIN customers c ON o.customer = c.id"
LARGE_KEY = "9007199254740993"


def expected(segment, count="2"):
    return [{"values": [LARGE_KEY, segment], "multiplicity": count}]


def upsert(table, *values):
    return {"op": "upsert", "table": table, "values": list(values)}


def fixture():
    return {
        "format": "rowvane-report-rehearsal-v1",
        "cases": [
            {
                "name": "Late customer, duplicate delivery and deletion",
                "seed": [upsert("orders", "1", LARGE_KEY), upsert("orders", "2", LARGE_KEY)],
                "expected": expected(None),
                "steps": [
                    {"name": "Customer arrives", "mutations": [upsert("customers", LARGE_KEY, "east")],
                     "expected": expected("east"), "retry_after_restart": True},
                    {"name": "Customer is removed",
                     "mutations": [{"op": "delete", "table": "customers", "values": [LARGE_KEY]}],
                     "expected": expected(None), "retry_after_restart": False},
                ],
            },
        ],
    }


class RehearsalCliTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema = self.root / "schema.json"
        self.schema.write_text(json.dumps(SCHEMA), encoding="utf-8")
        self.sql = self.root / "report.sql"
        self.sql.write_text(SQL + "\n", encoding="utf-8")
        self.suite = self.root / "suite.json"
        self.suite.write_text(json.dumps(fixture()), encoding="utf-8")

    def command(self, executable, *args):
        return subprocess.run(
            [sys.executable, "-B", HELPER, "run", "--daemon", executable, "--schema", self.schema,
             "--sql", self.sql, "--suite", self.suite, *args],
            capture_output=True, text=True, timeout=45,
        )

    def draft_args(self):
        rule = self.root / "rule.txt"
        rule.write_text("Keep orders even when the customer has not arrived.\n", encoding="utf-8")
        self.sql.write_text(SQL + " /* local marker 741817 */\n", encoding="utf-8")
        return ["draft", "--daemon", str(DAEMON), "--schema", str(self.schema), "--sql", str(self.sql),
                "--rule-file", str(rule), "--model", "example-model", "--reasoning-effort", "high"]

    def invoke(self, args):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = rehearse_report.main(args)
        return code, out.getvalue(), err.getvalue()

    def test_proposal_schema_constrains_multiplicities_in_seed_and_step_bags(self):
        maximum = str((1 << 127) - 1)
        for model in ("example-model", "ft:example-model:example::id"):
            request = rehearse_report.build_request(model, SCHEMA, [], "An example rule", None)
            case = request["text"]["format"]["schema"]["properties"]["cases"]["items"]["properties"]
            step = case["steps"]["items"]["properties"]
            for label, bag in (("seed", case["expected"]), ("step", step["expected"])):
                with self.subTest(model=model, bag=label):
                    count = bag["items"]["properties"]["multiplicity"]
                    self.assertEqual(count["type"], "string")
                    self.assertIn(maximum, count["description"])
                    if model.startswith("ft:"):
                        self.assertNotIn("pattern", count)
                        continue
                    for valid in ("1", "2", maximum):
                        self.assertIsNotNone(re.search(count["pattern"], valid))
                    for invalid in ("0", "01", "+2", "2.0", " 2", "٢", "1" * 40):
                        self.assertIsNone(re.search(count["pattern"], invalid))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_preview_sends_no_requests_and_shows_only_selected_context(self):
        args = self.draft_args()
        with patch.object(rehearse_report, "call_openai", create=True) as provider:
            code, out, err = self.invoke(args + ["--show-request"])
        self.assertEqual((code, err), (0, ""))
        provider.assert_not_called()
        request = json.loads(out)
        self.assertNotIn("741817", out)
        self.assertNotIn("tools", request)
        self.assertIs(request["store"], False)
        self.assertEqual(request["reasoning"], {"effort": "high"})
        self.assertEqual(json.loads(request["input"]), {
            "schema": SCHEMA, "rule": "Keep orders even when the customer has not arrived.",
            "report_columns": [{"name": "customer", "type": "int64", "nullable": False},
                               {"name": "segment", "type": "text", "nullable": True}],
        })

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_explicit_send_saves_only_validated_bounded_proposals_to_a_new_private_file(self):
        proposal = self.root / "proposal.json"
        args = self.draft_args() + ["--send", "--output", str(proposal)]
        cases = fixture()["cases"]

        def reply(body):
            return {"status": "completed", "output": [
                {"type": "message", "role": "assistant", "status": "completed",
                 "content": [{"type": "output_text", "text": json.dumps(body)}]},
            ]}

        with (patch.object(rehearse_report, "call_openai", create=True) as provider,
              patch.dict(os.environ, {"OPENAI_API_KEY": "private-test-token"})):
            provider.return_value = reply({"cases": [], "sql": "unsafe extra field"})
            self.assertEqual(self.invoke(args)[0], 1)
            self.assertFalse(proposal.exists())
            provider.return_value = reply({"cases": []})
            self.assertEqual(self.invoke(args)[0], 1)
            self.assertFalse(proposal.exists())
            cases[0]["expected"][0]["values"][1] = "private-test-token"
            provider.return_value = reply({"cases": cases})
            code, out, err = self.invoke(args)
            self.assertEqual(code, 1)
            self.assertNotIn("private-test-token", out + err)
            self.assertFalse(proposal.exists())
            cases[0]["expected"][0]["values"][1] = None
            provider.return_value = reply({"cases": cases})
            code, _, err = self.invoke(args)
            self.assertEqual((code, err), (0, ""))
            self.assertEqual(json.loads(proposal.read_text(encoding="utf-8")), fixture())
            self.assertEqual(proposal.stat().st_mode & 0o777, 0o600)
            self.assertEqual(provider.call_args.args[1], "private-test-token")
            self.assertEqual(self.invoke(args)[0], 1)
            self.assertEqual(provider.call_count, 4)

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_invalid_proposal_multiplicity_identifies_the_field_without_saving(self):
        proposal = self.root / "proposal.json"
        args = self.draft_args() + ["--send", "--output", str(proposal)]
        limit = (1 << 127) - 1
        with (patch.object(rehearse_report, "call_openai") as provider,
              patch.dict(os.environ, {"OPENAI_API_KEY": "private-test-token"})):
            for field, weight, reason in (
                ("seed", "02", "leading zeros"),
                ("seed", "0", "positive"),
                ("step", "2\n", "ASCII digits"),
                ("step", 2, "decimal string"),
                ("step", str(limit + 1), f"no greater than {limit}"),
                ("step", "private-test-token", "decimal string"),
            ):
                with self.subTest(field=field, weight=weight):
                    case = fixture()["cases"][0]
                    case["name"] = "private-case-name"
                    bag = case if field == "seed" else case["steps"][1]
                    bag["expected"][0]["multiplicity"] = weight
                    provider.return_value = {"status": "completed", "output": [
                        {"type": "message", "role": "assistant", "status": "completed",
                         "content": [{"type": "output_text", "text": json.dumps({"cases": [case]})}]},
                    ]}
                    code, out, err = self.invoke(args)
                    self.assertEqual((code, out), (1, ""))
                    path = "cases[0]" if field == "seed" else "cases[0].steps[1]"
                    self.assertIn(f"{path}.expected[0].multiplicity", err)
                    self.assertIn(reason, err)
                    self.assertNotIn("private-test-token", err)
                    self.assertNotIn("private-case-name", err)
                    self.assertFalse(proposal.exists())
        self.assertEqual(rehearse_report.multiplicity(str(limit)), limit)

    def test_shape_and_limits_are_checked_before_starting_a_daemon(self):
        suite = fixture()
        suite["cases"][0]["steps"][0]["mutations"][0]["table"] = "private-invalid-table"
        self.suite.write_text(json.dumps(suite), encoding="utf-8")
        result = self.command(self.root / "unused-daemon")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("unknown table", result.stderr)
        self.assertNotIn("private-invalid-table", result.stderr)
        self.assertEqual(result.stdout, "")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_exact_typed_bag_retractions_and_durable_retry(self):
        result = self.command(DAEMON, "--reviewed")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["format"], "rowvane-report-rehearsal-result-v1")
        self.assertEqual(report["outcome"], "matched")
        self.assertEqual(report["expectations"], "reviewed")
        self.assertEqual(len(report["sql_sha256"]), 64)
        case, = report["cases"]
        self.assertEqual(case["outcome"], "matched")
        baseline, arrival, deletion = case["checks"]
        self.assertEqual(baseline["fresh_calculation"], "matched")
        self.assertEqual(arrival["delta"], {"added": expected("east"), "removed": expected(None)})
        self.assertEqual(deletion["delta"], {"added": expected(None), "removed": expected("east")})
        self.assertEqual(arrival["retry_after_restart"], "receipt_and_result_matched")
        self.assertEqual(deletion["retry_after_restart"], "not_requested")
        self.assertLess(int(baseline["commit"]), int(arrival["commit"]))
        self.assertLess(int(arrival["commit"]), int(deletion["commit"]))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_rehearsal_rejects_contradictory_native_receipt_identity(self):
        native_call = rehearse_report.call
        alterations = [
            ("/transactions/check", "receipt_commit", "100", False),
            ("/transactions", "outcome", "refused", False),
            ("/transactions", "producer_id", "22222222-2222-4222-8222-222222222222", False),
            ("/transactions", "sequence", "99", False),
            ("/transactions", "commit_id", "321", False),
            ("/transactions", "replayed_receipt", 0, False),
            ("producer status", "producer_id", "22222222-2222-4222-8222-222222222222", False),
            ("/transactions", "outcome", "refused", True),
            ("/transactions", "producer_id", "22222222-2222-4222-8222-222222222222", True),
            ("/transactions", "sequence", "99", True),
            ("/transactions", "commit_id", "321", True),
            ("/transactions", "replayed_receipt", 1, True),
        ]
        for route, field, value, during_replay in alterations:
            with self.subTest(route=route, field=field, replay=during_replay):
                altered = False

                def call(session, method, path, payload=None):
                    nonlocal altered
                    result = native_call(session, method, path, payload)
                    selected = path == route or (route == "producer status" and path.startswith("/producers/") and path.endswith("/status"))
                    if selected and (path != "/transactions" or result["replayed_receipt"] is during_replay) and not altered:
                        altered = True
                        result = {**result, field: value}
                    return result

                with patch.object(rehearse_report, "call", side_effect=call):
                    code, stdout, stderr = self.invoke(["run", "--daemon", str(DAEMON), "--schema", str(self.schema),
                                                        "--sql", str(self.sql), "--suite", str(self.suite), "--reviewed"])
                self.assertTrue(altered)
                self.assertEqual(code, 1, stderr + stdout)
                self.assertEqual(stdout, "")

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_inner_join_regression_produces_first_reproducible_counterexample(self):
        schema = copy.deepcopy(SCHEMA)
        schema["tables"][1]["columns"][1]["nullable"] = False
        self.schema.write_text(json.dumps(schema), encoding="utf-8")
        correct = self.command(DAEMON)
        self.assertEqual(correct.returncode, 0, correct.stderr)
        self.sql.write_text(SQL.replace("LEFT JOIN", "INNER JOIN"), encoding="utf-8")
        result = self.command(DAEMON)
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["outcome"], "counterexample")
        self.assertEqual(report["expectations"], "unreviewed")
        case, = report["cases"]
        self.assertIs(case["columns"][1]["nullable"], False)
        first, = case["checks"]
        self.assertEqual(first["name"], "Seed")
        self.assertEqual(first["fresh_calculation"], "matched")
        self.assertEqual(first["missing"], expected(None))
        self.assertEqual(first["unexpected"], [])

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_wrong_multiplicity_is_visible_when_result_rows_are_unchanged(self):
        suite = copy.deepcopy(fixture())
        suite["cases"][0]["steps"][0]["expected"] = expected("east", "1")
        self.suite.write_text(json.dumps(suite), encoding="utf-8")
        result = self.command(DAEMON)
        self.assertEqual(result.returncode, 2, result.stderr)
        case, = json.loads(result.stdout)["cases"]
        _, failure = case["checks"]
        self.assertEqual(failure["name"], "Customer arrives")
        self.assertEqual(failure["missing"], [])
        self.assertEqual(failure["unexpected"], expected("east", "1"))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_first_failing_prefix_can_be_replayed_and_saved_without_overwriting(self):
        self.sql.write_text(SQL.replace("LEFT JOIN", "INNER JOIN"), encoding="utf-8")
        output = self.root / "counterexample.json"
        saved = self.command(DAEMON, "--counterexample-output", output)
        self.assertEqual(saved.returncode, 2, saved.stderr)
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)
        prefix = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(prefix["cases"][0]["steps"], [])
        self.suite.write_text(json.dumps(prefix), encoding="utf-8")
        self.assertEqual(self.command(DAEMON).returncode, 2)
        refused = self.command(DAEMON, "--counterexample-output", output)
        self.assertEqual(refused.returncode, 1, refused.stderr)
        self.assertEqual(json.loads(output.read_text(encoding="utf-8")), prefix)
        self.sql.write_text(SQL, encoding="utf-8")
        unused = self.root / "unused.json"
        self.assertEqual(self.command(DAEMON, "--counterexample-output", unused).returncode, 0)
        self.assertFalse(unused.exists())

    def test_private_suite_publication_uses_the_open_staging_directory(self):
        expected = fixture()
        output = self.root / "private-output.json"
        fsync = os.fsync

        def move_stage(descriptor):
            fsync(descriptor)
            stage, = self.root.glob(".rowvane-rehearsal-*")
            stage.rename(self.root / "original-stage")
            stage.mkdir()
            (stage / "proposal.json").write_text("replacement content", encoding="utf-8")

        with patch.object(rehearse_report.os, "fsync", side_effect=move_stage):
            rehearse_report.save_suite(output, expected)
        self.assertEqual(json.loads(output.read_text(encoding="utf-8")), expected)
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)

    def test_observed_bag_refuses_wrong_types_duplicates_and_page_totals(self):
        row = {"values": [{"type": "int64", "value": "42"}], "multiplicity": "2"}
        columns = [{"name": "customer", "type": "int64", "nullable": False}]
        for rows in ([row, row], [{**row, "values": [{"type": "text", "value": "42"}]}],
                     [{**row, "multiplicity": "0"}]):
            with self.assertRaises(rehearse_report.DraftError):
                rehearse_report.actual_bag(rows, columns)
        page = {
            "handle": "handle", "view_id": "view", "published_commit": "7", "generation": "1",
            "instance_id": "instance", "run_id": "run", "next_cursor": None, "total_rows": "1",
            "total_multiplicity": "3", "rows": [row],
            "columns": [{"name": "customer", "data_type": "int64", "nullable": False}],
        }
        with (patch.object(rehearse_report, "call", side_effect=[page, {}]) as reader,
              patch.object(rehearse_report, "open_response") as export,
              self.assertRaisesRegex(rehearse_report.DraftError, "multiplicity")):
            rehearse_report.snapshot({}, "view")
        export.assert_not_called()
        self.assertEqual(reader.call_args.args, ({}, "DELETE", "/snapshot-handles/handle"))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_term_cleans_up_a_starting_daemon_and_its_private_workspace(self):
        pid_path = self.root / "child.pid"
        temp_root = self.root / "temp"
        temp_root.mkdir()
        executable = self.root / "delayed-daemon"
        executable.write_text(
            "#!/bin/sh\n"
            'if [ "$1" = serve ]; then\n'
            f'  printf "%s\\n" "$$" > {shlex.quote(str(pid_path))}\n'
            "  exec /bin/sleep 15\n"
            "fi\n"
            f'exec {shlex.quote(str(DAEMON))} "$@"\n',
            encoding="utf-8",
        )
        executable.chmod(0o700)
        with subprocess.Popen(
            [sys.executable, "-B", HELPER, "run", "--daemon", executable, "--schema", self.schema,
             "--sql", self.sql, "--suite", self.suite],
            env={**os.environ, "TMPDIR": str(temp_root)}, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True,
        ) as process:
            started_by = time.monotonic() + 5
            while time.monotonic() < started_by and not pid_path.exists() and process.poll() is None:
                time.sleep(0.01)
            self.assertTrue(pid_path.exists(), "the delayed daemon did not start")
            child = int(pid_path.read_text(encoding="utf-8"))
            try:
                process.send_signal(signal.SIGTERM)
                _, stderr = process.communicate(timeout=5)
                self.assertEqual(process.returncode, 1, stderr)
                self.assertIn("interrupted", stderr)
                with self.assertRaises(ProcessLookupError):
                    os.kill(child, 0)
                self.assertEqual(list(temp_root.iterdir()), [])
            finally:
                if process.poll() is None:
                    process.kill()
                try:
                    os.kill(child, signal.SIGKILL)
                except ProcessLookupError:
                    pass


if __name__ == "__main__":
    unittest.main()
