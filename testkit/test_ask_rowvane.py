from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from examples import ask_rowvane


def completion(topic):
    return {"status": "completed", "output": [{
        "type": "message", "role": "assistant", "status": "completed",
        "content": [{"type": "output_text", "text": json.dumps({"topic_id": topic})}],
    }]}


class AskRowVaneTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.question = Path(temp.name) / "question.txt"
        self.question.write_text("Which partition is keeping the report from being ready?\n", encoding="utf-8")
        self.args = ["--question-file", str(self.question), "--model", "example-model"]

    def run_main(self, *args):
        output, error = io.StringIO(), io.StringIO()
        with redirect_stdout(output), redirect_stderr(error):
            code = ask_rowvane.main(self.args + list(args))
        return code, output.getvalue(), error.getvalue()

    def test_preview_sends_no_request_and_exposes_only_the_question_and_public_topic_list(self):
        with patch.object(ask_rowvane, "call_openai") as provider:
            code, text, stderr = self.run_main("--show-request")
        provider.assert_not_called()
        self.assertEqual((code, stderr), (0, ""))
        request = json.loads(text)
        self.assertIs(request["store"], False)
        self.assertNotIn("tools", request)
        item = json.loads(request["input"])
        self.assertEqual(set(item), {"question", "topics"})
        self.assertTrue(all(set(topic) == {"id", "question", "terms"} for topic in item["topics"]))

    def test_send_can_only_choose_a_canonical_topic_or_abstain(self):
        with (patch.object(ask_rowvane, "call_openai") as provider,
              patch.dict(os.environ, {"OPENAI_API_KEY": "demo-test-credential"})):
            for response, expected in (("readiness", "readiness"), (None, None)):
                provider.return_value = completion(response)
                code, stdout, stderr = self.run_main("--send")
                self.assertEqual((code, stderr), (0, ""))
                self.assertEqual(json.loads(stdout), {"format": "rowvane-help-match-v1", "topic_id": expected})
            provider.return_value = completion("invented-article-private-text")
            code, output, error = self.run_main("--send")
            self.assertEqual((code, output), (1, ""))
            self.assertNotIn("invented-article-private-text", error)

    def test_request_rejects_a_question_containing_the_current_key(self):
        self.question.write_text("Question includes demo-test-credential.", encoding="utf-8")
        with (patch.object(ask_rowvane, "call_openai") as provider,
              patch.dict(os.environ, {"OPENAI_API_KEY": "demo-test-credential"})):
            code, output, error = self.run_main("--show-request")
        self.assertEqual((code, output), (1, ""))
        self.assertNotIn("demo-test-credential", error)
        provider.assert_not_called()


if __name__ == "__main__":
    unittest.main()
