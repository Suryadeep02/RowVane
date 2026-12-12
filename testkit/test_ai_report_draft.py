import io
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
import sys
from unittest.mock import patch

from examples import draft_report
from examples.revenue_integration import daemon_command, request, wait_for_session


CONTEXT = {
    "format": "rowvane-report-schema-v1",
    "tables": [{
        "name": "Inventory items",
        "primary_key": "sku",
        "columns": [
            {"name": "sku", "type": "text", "nullable": False},
            {"name": "quantity", "type": "int64", "nullable": True},
        ],
    }],
}
SQL = 'SELECT SUM(quantity) AS total FROM "Inventory items"'


def completed(sql=SQL):
    return {"status": "completed", "output": [
        {"type": "reasoning"},
        {"type": "message", "role": "assistant", "status": "completed", "content": [
            {"type": "output_text", "text": json.dumps({"sql": sql})},
        ]},
    ]}


class DraftReportTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema = self.root / "schema.json"
        self.schema.write_text(json.dumps(CONTEXT), encoding="utf-8")
        self.question = self.root / "question.txt"
        self.question.write_text("How much stock do we have?\n", encoding="utf-8")
        self.draft = self.root / "report.sql"
        self.args = ["--schema", str(self.schema), "--question-file", str(self.question), "--model", "example-model"]
        self.send = ["--send", "--daemon", "test-daemon", "--runtime-dir", str(self.root), "--output", str(self.draft)]

    def run_main(self, args):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = draft_report.main(self.args + args)
        return code, out.getvalue(), err.getvalue()

    def test_offline_request_shows_exact_schema_and_question_without_key(self):
        with patch.object(draft_report, "call_openai") as provider, patch.dict(os.environ, {"OPENAI_API_KEY": "test-secret"}):
            code, out, err = self.run_main(["--show-request"])
        self.assertEqual((code, err), (0, ""))
        provider.assert_not_called()
        self.assertNotIn("test-secret", out)
        request = json.loads(out)
        self.assertIs(request["store"], False)
        self.assertNotIn("tools", request)
        self.assertEqual(json.loads(request["input"]), {"question": "How much stock do we have?", "schema": CONTEXT})
        self.assertIs(request["text"]["format"]["strict"], True)

    def test_schema_with_rows_and_large_questions_are_rejected_before_sending(self):
        with patch.object(draft_report, "call_openai") as provider:
            self.schema.write_text(json.dumps({**CONTEXT, "rows": [["private row"]]}), encoding="utf-8")
            code, out, err = self.run_main(self.send)
            self.assertEqual((code, out), (1, ""))
            self.assertIn("schema", err)
            self.assertNotIn("private row", err)
            self.schema.write_text(json.dumps(CONTEXT), encoding="utf-8")
            self.question.write_text("é" * 2_049, encoding="utf-8")
            code, out, err = self.run_main(self.send)
            self.assertEqual((code, out), (1, ""))
            self.assertIn("4096", err)
        provider.assert_not_called()
        self.assertFalse(self.draft.exists())

    def test_send_validates_first_and_writes_private_draft_without_overwriting(self):
        with (
            patch.dict(os.environ, {"OPENAI_API_KEY": "test-secret"}),
            patch.object(draft_report, "call_openai", return_value=completed()) as provider,
            patch.object(draft_report.subprocess, "run") as native,
        ):
            def validate(argv, **kwargs):
                self.assertNotIn("OPENAI_API_KEY", kwargs["env"])
                if argv[1] == "status":
                    self.assertEqual(argv, ["test-daemon", "status", "--runtime-dir", str(self.root)])
                    return draft_report.subprocess.CompletedProcess(argv, 0)
                self.assertEqual(argv[:5], ["test-daemon", "validate-query", "--runtime-dir", str(self.root), "--input"])
                self.assertTrue(argv[5].startswith("/dev/fd/"))
                self.assertEqual(kwargs["pass_fds"], (int(Path(argv[5]).name),))
                self.assertEqual(Path(argv[5]).read_text(), SQL + "\n")
                self.assertFalse(self.draft.exists())
                return draft_report.subprocess.CompletedProcess(argv, 0)

            native.side_effect = validate
            self.assertEqual(self.run_main(self.send)[0], 0)
            self.assertEqual(self.draft.read_text(), SQL + "\n")
            self.assertEqual(self.draft.stat().st_mode & 0o777, 0o600)
            self.assertEqual(provider.call_args.args[1], "test-secret")
            code, out, err = self.run_main(self.send)
            self.assertEqual((code, out), (1, ""))
            self.assertIn("new output", err)
            provider.assert_called_once()
            self.assertEqual(native.call_count, 2)

    def test_unreachable_local_workspace_prevents_provider_call(self):
        with (
            patch.dict(os.environ, {"OPENAI_API_KEY": "test-secret"}),
            patch.object(draft_report, "call_openai") as provider,
            patch.object(draft_report.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)),
        ):
            code, out, err = self.run_main(self.send)
            self.assertEqual((code, out), (1, ""))
            self.assertIn("running local RowVane workspace", err)
            provider.assert_not_called()
            self.assertFalse(self.draft.exists())

    def test_refused_incomplete_and_invalid_drafts_leave_no_output(self):
        with patch.dict(os.environ, {"OPENAI_API_KEY": "test-secret"}):
            responses = [
                {**completed(), "status": "incomplete"},
                {"status": "completed", "output": [{"type": "message", "role": "assistant", "status": "completed",
                  "content": [{"type": "refusal", "refusal": "private body"}]}]},
                completed("x" * 32_769),
                completed("DROP TABLE \"Inventory items\""),
            ]
            for response in responses:
                with (
                    self.subTest(response_type=response["status"]),
                    patch.object(draft_report, "call_openai", return_value=response),
                    patch.object(draft_report.subprocess, "run", side_effect=lambda argv, **_: (
                        subprocess.CompletedProcess(argv, 0 if argv[1] == "status" else 1)
                    )),
                ):
                    code, out, err = self.run_main(self.send)
                    self.assertEqual((code, out), (1, ""))
                    self.assertNotIn("private body", err)
                    self.assertFalse(self.draft.exists())
                    self.assertEqual(set(self.root.iterdir()), {self.schema, self.question})

    def test_provider_transport_uses_only_the_fixed_endpoint_and_discards_error_bodies(self):
        request_body = draft_report.build_request("example-model", CONTEXT, "How much stock?")
        with patch.object(draft_report.http.client, "HTTPSConnection") as connect:
            exchange = connect.return_value
            response = exchange.getresponse.return_value
            response.status = 302
            with self.assertRaisesRegex(draft_report.DraftError, "HTTP 302"):
                draft_report.call_openai(request_body, "test-secret")
            self.assertEqual(connect.call_args.args, ("api.openai.com",))
            self.assertEqual(connect.call_args.kwargs["timeout"], 30)
            self.assertTrue(connect.call_args.kwargs["context"].check_hostname)
            method, route, body, headers = exchange.request.call_args.args
            self.assertEqual((method, route), ("POST", "/v1/responses"))
            self.assertEqual(headers["Authorization"], "Bearer test-secret")
            self.assertNotIn(b"test-secret", body)
            response.read.assert_not_called()
            exchange.close.assert_called_once()
            response.status = 200
            response.read.return_value = b"x" * (draft_report.REPLY_LIMIT + 1)
            with self.assertRaisesRegex(draft_report.DraftError, "reply size limit"):
                draft_report.call_openai(request_body, "test-secret")
            response.read.assert_called_once_with(draft_report.REPLY_LIMIT + 1)

    def test_secret_in_question_cannot_be_printed_or_sent(self):
        self.question.write_text("What is test-secret?", encoding="utf-8")
        with (
            patch.dict(os.environ, {"OPENAI_API_KEY": "test-secret"}),
            patch.object(draft_report.http.client, "HTTPSConnection") as connect,
        ):
            for arguments in (["--show-request"], self.send):
                code, out, err = self.run_main(arguments)
                self.assertEqual((code, out), (1, ""))
                self.assertIn("Remove the API key", err)
                self.assertNotIn("test-secret", err)
            connect.assert_not_called()

    @unittest.skipUnless(sys.platform == "darwin", "requires native Darwin ACLs")
    def test_inherited_acl_refuses_draft_before_sql_reaches_local_validator(self):
        output_dir = self.root / "shared"
        output_dir.mkdir(mode=0o700)
        subprocess.run(["/bin/chmod", "+a", "everyone allow list,search,readattr,file_inherit,directory_inherit",
                        output_dir], check=True)
        output = output_dir / "draft.sql"
        with patch.object(draft_report, "check_local") as local:
            with self.assertRaisesRegex(draft_report.DraftError, "extended ACL"):
                draft_report.validate_and_save(SQL, "test-daemon", self.root, output)
            local.assert_not_called()
        self.assertEqual(list(output_dir.iterdir()), [])

    def test_native_validator_checks_real_sample_and_preserves_its_cut(self):
        if not os.environ.get("ROWVANE_DAEMON"):
            self.skipTest("set ROWVANE_DAEMON to run against a native daemon")
        daemon = Path(os.environ["ROWVANE_DAEMON"]).resolve()
        workspace = self.root / "sample"
        daemon_command(daemon, "init-workspace", "--workspace-dir", workspace, "--sample", "revenue")
        process = subprocess.Popen([daemon, "serve", "--service-config", workspace / "config.json"],
                                   stdout=subprocess.DEVNULL)

        def stop():
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)

        self.addCleanup(stop)
        runtime = workspace / "runtime"
        session = wait_for_session(runtime, process)
        code, before = request(session, "GET", "/status")
        self.assertEqual(code, 200)
        schema = {"format": CONTEXT["format"], "tables": [{
            "name": "orders", "primary_key": "id", "columns": [
                {"name": "id", "type": "int64", "nullable": False},
                {"name": "amount_minor", "type": "int64", "nullable": True},
            ],
        }]}
        self.schema.write_text(json.dumps(schema), encoding="utf-8")
        self.question.write_text("Total sales", encoding="utf-8")
        args = ["--send", "--daemon", str(daemon), "--runtime-dir", str(runtime), "--output", str(self.draft)]
        sql = "SELECT SUM(amount_minor) AS total FROM orders"
        with patch.dict(os.environ, {"OPENAI_API_KEY": "test-secret"}):
            for invalid in ("DROP TABLE orders", "SELECT nonexistent FROM orders", "SELECT id FROM orders; SELECT id FROM orders"):
                with patch.object(draft_report, "call_openai", return_value=completed(invalid)):
                    code, out, err = self.run_main(args)
                    self.assertEqual((code, out), (1, ""))
                    self.assertIn("local RowVane validator rejected", err)
                    self.assertFalse(self.draft.exists())
            with patch.object(draft_report, "call_openai", return_value=completed(sql)):
                self.assertEqual(self.run_main(args)[0], 0)
        self.assertEqual(self.draft.read_text(), sql + "\n")
        code, after = request(session, "GET", "/status")
        self.assertEqual(code, 200)
        self.assertEqual(before["published_commit"], after["published_commit"])
if __name__ == "__main__":
    unittest.main()
