import contextlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
sys.path.insert(0, str(EXAMPLES))

import guide_capacity
from draft_report import DraftError


WORKLOAD = {"rows": 10_000, "writers": 4, "batches_per_writer": 32, "changes_per_batch": 16}
RUN = {
    "group_commit": False, "accepted": 128, "refused": 0, "unattempted": 0,
    "accepted_p99_ms": 150, "checkpoint_command_ms": 162, "writer_checkpoint_ms": 140,
    "candidate_write_ms": 60, "restart_ready_ms": 110, "replayed_frames": 118,
}
REPORT = {"format": "rowvane-capacity-guidance-v1", "workload": WORKLOAD, "runs": [RUN]}
PACED_RUN = {**RUN, "accepted": 90, "unattempted": 38, "replayed_frames": 40,
             "missed_windows": 38, "mailbox_admitted": 90, "mailbox_refusals": 0,
             "p95_wait_upper_micros": 5000, "producer_syncs": 90}
PACED = {"format": "rowvane-capacity-guidance-v2", "workload": {**WORKLOAD, "arrivals_per_second": 400},
         "runs": [PACED_RUN]}


def response(first, second):
    return {"status": "completed", "output": [
        {"type": "reasoning"},
        {"type": "message", "status": "completed", "role": "assistant", "content": [
            {"type": "output_text", "text": json.dumps({"first": first, "second": second})},
        ]},
    ]}


class CapacityGuidanceTest(unittest.TestCase):
    def invoke(self, document, *arguments):
        with tempfile.TemporaryDirectory() as directory:
            filename = Path(directory) / "fixture.json"
            filename.write_text(json.dumps(document), encoding="utf-8")
            stdout, stderr = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                code = guide_capacity.main(["--summary", str(filename), *arguments])
        return code, stdout.getvalue(), stderr.getvalue()

    def test_offline_ranking_and_preview_make_no_requests(self):
        with patch.object(guide_capacity, "call_openai") as send:
            code, guidance, stderr = self.invoke(REPORT, "--focus", "recovery")
            self.assertEqual((code, stderr), (0, ""))
            self.assertIn("Vary the number of replayed WAL frames", guidance)
            self.assertIn("Restart to ready: 110 ms", guidance)
            code, preview, stderr = self.invoke(REPORT, "--show-request", "--model", "example-model", "--reasoning-effort", "high")
            self.assertEqual((code, stderr), (0, ""))
            body = json.loads(preview)
            self.assertEqual(body["reasoning"], {"effort": "high"})
            self.assertEqual(body["model"], "example-model")
            self.assertFalse(body["store"])
            self.assertNotIn("tools", body)
            self.assertNotIn("fixture.json", preview)
            self.assertEqual(json.loads(body["input"])["evidence"], REPORT)
            send.assert_not_called()

    def test_invalid_or_private_fields_are_refused_before_preview_or_network(self):
        problems = [
            {**REPORT, "filename": "private fixture"},
            {**REPORT, "runs": [{**RUN, "label": "private fixture"}]},
            {**REPORT, "runs": [{**RUN, "accepted": 127}]},
            {**REPORT, "runs": [{**RUN, "writer_checkpoint_ms": 165}]},
            {**REPORT, "runs": [{**RUN, "accepted_p99_ms": True}]},
            {**REPORT, "runs": [{**RUN, "accepted_p99_ms": None}]},
            {**REPORT, "runs": [{**RUN, "replayed_frames": 140}]},
            {**REPORT, "runs": [RUN, RUN]},
            {**REPORT, "workload": {**WORKLOAD, "rows": 8}},
        ]
        with patch.object(guide_capacity, "call_openai") as send:
            for document in problems:
                with self.subTest(document=document):
                    code, stdout, stderr = self.invoke(document, "--show-request", "--model", "example-model")
                    self.assertEqual((code, stdout), (1, ""))
                    self.assertIn("capacity guidance summary", stderr)
                    self.assertNotIn("private fixture", stderr)
            send.assert_not_called()

    def test_closed_loop_single_writer_is_ineligible_for_compare_modes(self):
        solo = {**REPORT, "workload": {**WORKLOAD, "writers": 1, "rows": 16},
                "runs": [{**RUN, "accepted": 32, "replayed_frames": 29}]}
        code, preview, stderr = self.invoke(solo, "--show-request", "--model", "example-model")
        self.assertEqual((code, stderr), (0, ""))
        self.assertNotIn("compare_modes", json.loads(json.loads(preview)["input"])["experiments"])

    def test_paced_guidance_prioritizes_arrival_rate_and_keeps_numeric_pressure(self):
        with patch.object(guide_capacity, "call_openai") as send:
            code, text, stderr = self.invoke(PACED, "--focus", "admission")
            self.assertEqual((code, stderr), (0, ""))
            self.assertIn("1. Vary the target arrival rate", text)
            self.assertIn("38 missed windows", text)
            code, preview, stderr = self.invoke(PACED, "--show-request", "--model", "example-model")
            self.assertEqual((code, stderr), (0, ""))
            self.assertEqual(json.loads(json.loads(preview)["input"])["evidence"], PACED)
            self.assertNotIn("filename", preview)
            send.assert_not_called()

    def test_paced_summary_rejects_mismatched_arrivals_and_pressure(self):
        for changes in [
            {"missed_windows": 39}, {"missed_windows": 37}, {"mailbox_admitted": 89},
            {"mailbox_refusals": 1}, {"producer_syncs": 80}, {"p95_wait_upper_micros": 404},
            {"writer_checkpoint_ms": None, "candidate_write_ms": None},
        ]:
            code, stdout, stderr = self.invoke({**PACED, "runs": [{**PACED_RUN, **changes}]})
            self.assertEqual((code, stdout), (1, ""))
            self.assertIn("capacity guidance summary", stderr)

    def test_model_chooses_only_eligible_experiments_and_cannot_supply_measurements(self):
        with patch.dict(os.environ, {"OPENAI_API_KEY": "mock-key-for-test"}):
            with patch.object(guide_capacity, "call_openai", return_value=response("vary_rows", "repeat")) as send:
                code, text, stderr = self.invoke(REPORT, "--send", "--model", "example-model")
                self.assertEqual((code, stderr), (0, ""))
                self.assertIn("Vary the seeded row count", text)
                self.assertIn("Accepted p99: 150 ms", text)
                self.assertNotIn("mock-key-for-test", text)
                send.assert_called_once()
            for reply in [response("repeat", "repeat"), response("inspect_refusals", "repeat"), response("invented", "repeat"),
                          {"status": "incomplete", "output": []}]:
                with patch.object(guide_capacity, "call_openai", return_value=reply):
                    code, stdout, stderr = self.invoke(REPORT, "--send", "--model", "example-model")
                    self.assertEqual((code, stdout), (1, ""))
                    self.assertIn("OpenAI", stderr)

    def test_missing_key_and_send_without_a_model_cannot_contact_the_provider(self):
        with patch.dict(os.environ, {"OPENAI_API_KEY": ""}), patch.object(guide_capacity, "call_openai") as send:
            self.assertEqual(self.invoke(REPORT, "--send", "--model", "example-model")[0], 1)
            self.assertEqual(self.invoke(REPORT, "--send")[0], 1)
            code, stdout, stderr = self.invoke(REPORT, "--show-request", "--model", "sk-fixture-key")
            self.assertEqual((code, stdout), (1, ""))
            self.assertNotIn("sk-fixture-key", stderr)
            send.assert_not_called()

    def test_a_refused_run_preserves_admission_context(self):
        refused = {**RUN, "accepted": 122, "refused": 1, "unattempted": 5, "replayed_frames": 117}
        code, text, _ = self.invoke({**REPORT, "runs": [refused]}, "--focus", "write-latency")
        self.assertEqual(code, 0)
        self.assertIn("Inspect the recorded refusal", text)
        self.assertIn("122 of 128 accepted", text)
        with patch.dict(os.environ, {"OPENAI_API_KEY": "mock-key-for-test"}):
            with patch.object(guide_capacity, "call_openai", return_value=response("vary_rows", "repeat")):
                code, text, stderr = self.invoke({**REPORT, "runs": [refused]}, "--send", "--model", "example-model")
                self.assertEqual((code, text), (1, ""))
                self.assertIn("OpenAI returned invalid experiment choices", stderr)


if __name__ == "__main__":
    unittest.main()
