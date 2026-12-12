import contextlib
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from time import monotonic, sleep
import unittest
from unittest.mock import patch

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
sys.path.insert(0, str(EXAMPLES))

import run_capacity_trials as runner


class CapacityTrialRunnerTest(unittest.TestCase):
    def test_plan_is_predeclared_in_alternating_order(self):
        plan = runner.make_plan(3)
        self.assertEqual([(trial["pair"], trial["mode"]) for trial in plan], [
            (1, "single"), (1, "grouped"), (2, "grouped"), (2, "single"), (3, "single"), (3, "grouped"),
        ])
        self.assertTrue(all(trial["status"] == "planned" and trial["report"] is None for trial in plan))

    def test_apply_trial_never_drops_a_refusal_or_corrupt_report(self):
        workload = {"rows": 270, "writers": 2, "batches_per_writer": 4, "changes_per_batch": 4, "arrivals_per_second": None}
        trial = runner.make_plan(2)[0]
        report = {
            "format": "rowvane-capacity-rehearsal-v2", "profile": {key: value for key, value in workload.items() if value is not None},
            "traffic": {"scheduled": 8, "offered": 7, "accepted": 6, "refused": 1, "unattempted": 1},
            "cuts": {"pinned": "7", "checkpoint": "9", "final": "13", "recovered": "13"},
            "verified": {"old_lease_retired": True, "post_checkpoint_commits": 4, "replayed_frames": 4},
            "checkpoint_profile": {"cut": "9", "trigger": "manual"},
        }
        report["profile"]["group_commit"] = False
        with tempfile.TemporaryDirectory() as scratch:
            destination = Path(scratch)
            valid_raw = json.dumps(report).encode()
            runner.record_trial(destination, trial, workload, 1, valid_raw)
            self.assertEqual(trial["status"], "refused")
            self.assertEqual(trial["report"]["sha256"], sha256(valid_raw).hexdigest())
            self.assertEqual((destination / trial["report"]["file"]).read_bytes(), valid_raw)

            invalid = runner.make_plan(2)[1]
            runner.record_trial(destination, invalid, workload, 0, valid_raw)
            self.assertEqual((invalid["status"], invalid["failure"], invalid["report"]), ("failed", "report_mismatch", None))
            unverified = runner.make_plan(2)[0]
            changed = {**report, "cuts": {**report["cuts"], "recovered": "12"}}
            runner.record_trial(destination, unverified, workload, 1, json.dumps(changed).encode())
            self.assertEqual((unverified["status"], unverified["failure"], unverified["report"]), ("failed", "invalid_report", None))
            missing = runner.make_plan(2)[2]
            runner.record_trial(destination, missing, workload, 1, b"")
            self.assertEqual((missing["status"], missing["failure"]), ("failed", "no_report"))
            self.assertEqual(len(list(destination.iterdir())), 1)

    def test_existing_output_and_interruption_preserve_a_visible_plan(self):
        with tempfile.TemporaryDirectory() as directory:
            scratch = Path(directory)
            binary = scratch / "daemon"
            binary.write_bytes(b"local binary illustration")
            binary.chmod(0o700)
            output = scratch / "series"
            with patch.object(runner, "run_trial", side_effect=KeyboardInterrupt), contextlib.redirect_stderr(io.StringIO()):
                code = runner.main(["--daemon", str(binary), "--output-dir", str(output), "--pairs", "2"])
            self.assertEqual(code, 130)
            manifest_path = output / "series.json"
            manifest = json.loads(manifest_path.read_text())
            self.assertEqual([trial["status"] for trial in manifest["trials"]], ["failed", "planned", "planned", "planned"])
            self.assertEqual(manifest["trials"][0]["failure"], "interrupted")
            self.assertEqual(manifest["daemon_sha256"], sha256(binary.read_bytes()).hexdigest())
            original = manifest_path.read_bytes()
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(runner.main(["--daemon", str(binary), "--output-dir", str(output), "--pairs", "2"]), 1)
            self.assertEqual(manifest_path.read_bytes(), original)

    def test_failed_report_sync_leaves_no_public_file_or_staging_file(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            with patch.object(runner.os, "fsync", side_effect=OSError("injected sync failure")):
                with self.assertRaises(OSError):
                    runner.publish_file(output, "trial-01-single.json", b"incomplete report")
            self.assertEqual(list(output.iterdir()), [])
            runner.publish_file(output, "trial-01-single.json", b"original report")
            with self.assertRaises(FileExistsError):
                runner.publish_file(output, "trial-01-single.json", b"another report")
            self.assertEqual([path.name for path in output.iterdir()], ["trial-01-single.json"])
            self.assertEqual((output / "trial-01-single.json").read_bytes(), b"original report")

    def test_owned_child_timeout_and_excess_output_become_bounded_failures(self):
        workload = {"rows": 270, "writers": 2, "batches_per_writer": 4, "changes_per_batch": 4, "arrivals_per_second": None}
        with tempfile.TemporaryDirectory() as scratch:
            child = Path(scratch) / "child.py"
            for program, limit, reason in [
                ("import time; time.sleep(30)", 0.05, "timeout"),
                ("import time; print('x' * 70000, flush=True); time.sleep(30)", 5, "report_too_large"),
            ]:
                child.write_text(program, encoding="utf-8")
                with (patch.object(runner, "REHEARSAL", child), patch.object(runner, "TRIAL_TIMEOUT", limit),
                      self.assertRaisesRegex(runner.TrialFailure, reason)):
                    runner.run_trial(child, workload, "single")

    def test_timeout_and_killed_rehearsal_reap_a_descendant_that_ignores_term(self):
        workload = {"rows": 270, "writers": 2, "batches_per_writer": 4, "changes_per_batch": 4, "arrivals_per_second": None}
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            heartbeat, pid_file = root / "heartbeat", root / "pid"
            worker = (
                "import os, signal, sys, time\n"
                "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                "open(sys.argv[2], 'w').write(str(os.getpid()))\n"
                "while True:\n"
                "    with open(sys.argv[1], 'a') as output: output.write('x')\n"
                "    time.sleep(0.03)\n"
            )
            child = root / "child.py"
            endings = {
                "timeout": "time.sleep(30)\n",
                "no_report": f"while not os.path.exists({str(heartbeat)!r}): time.sleep(0.01)\nos.kill(os.getpid(), signal.SIGKILL)\n",
            }
            for reason, ending in endings.items():
                with self.subTest(reason=reason):
                    child.write_text(
                        "import os, signal, subprocess, sys, time\n"
                        f"subprocess.Popen([sys.executable, '-c', {worker!r}, {str(heartbeat)!r}, {str(pid_file)!r}], stdout=subprocess.DEVNULL)\n"
                        + ending, encoding="utf-8",
                    )
                    try:
                        with (patch.object(runner, "REHEARSAL", child), patch.object(runner, "TRIAL_TIMEOUT", 0.5),
                              patch.object(runner, "SHUTDOWN_GRACE", 0.15), self.assertRaisesRegex(runner.TrialFailure, reason)):
                            runner.run_trial(child, workload, "single")
                        self.assertTrue(pid_file.is_file())
                        before = heartbeat.stat().st_size
                        sleep(0.2)
                        self.assertEqual(heartbeat.stat().st_size, before)
                        self.assertEqual(list(root.glob("trial-*")), [])
                    finally:
                        if pid_file.is_file():
                            with contextlib.suppress(ProcessLookupError):
                                os.kill(int(pid_file.read_text()), signal.SIGKILL)
                        pid_file.unlink(missing_ok=True)
                        heartbeat.unlink(missing_ok=True)


class NativeTrialRunnerTest(unittest.TestCase):
    def test_term_records_the_active_trial_and_cleans_its_native_workspace(self):
        daemon = os.environ.get("ROWVANE_DAEMON")
        if not daemon:
            self.skipTest("set ROWVANE_DAEMON to run against a native daemon")
        with tempfile.TemporaryDirectory() as directory:
            parent = Path(directory)
            temp_root = parent / "tmp"
            temp_root.mkdir()
            output = parent / "series"
            command = [sys.executable, "-B", str(EXAMPLES / "run_capacity_trials.py"), "--daemon", daemon,
                       "--rows", "270", "--writers", "1", "--batches", "8", "--arrivals-per-second", "1",
                       "--pairs", "2", "--output-dir", str(output)]
            with subprocess.Popen(command, env={**os.environ, "TMPDIR": str(temp_root)}, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True) as process:
                deadline = monotonic() + 5
                pattern = "rowvane-trials-*/trial-*/rowvane-capacity-*/workspace/runtime/session.json"
                while process.poll() is None and not list(temp_root.glob(pattern)) and monotonic() < deadline:
                    sleep(0.02)
                started = bool(list(temp_root.glob(pattern)))
                process.terminate()
                _, error = process.communicate(timeout=12)
                self.assertTrue(started, error)
                self.assertEqual(process.returncode, 130, error)
            manifest = json.loads((output / "series.json").read_text())
            self.assertEqual([entry["status"] for entry in manifest["trials"]], ["failed", "planned", "planned", "planned"])
            self.assertEqual(manifest["trials"][0]["failure"], "interrupted")
            self.assertEqual(list(temp_root.iterdir()), [])

    def test_two_pairs_preserve_four_exact_reports_from_one_daemon(self):
        daemon = os.environ.get("ROWVANE_DAEMON")
        if not daemon:
            self.skipTest("set ROWVANE_DAEMON to run against a native daemon")
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "trials"
            run = subprocess.run([
                sys.executable, "-B", str(EXAMPLES / "run_capacity_trials.py"), "--daemon", daemon,
                "--rows", "270", "--writers", "2", "--batches", "4", "--batch-size", "4", "--arrivals-per-second", "40",
                "--pairs", "2", "--output-dir", str(output),
            ], capture_output=True, text=True, timeout=55)
            self.assertEqual(run.returncode, 0, run.stderr)
            manifest = json.loads((output / "series.json").read_text())
            self.assertEqual(manifest["format"], "rowvane-capacity-trial-series-v1")
            self.assertEqual(manifest["daemon_sha256"], sha256(Path(daemon).read_bytes()).hexdigest())
            self.assertEqual([(trial["pair"], trial["mode"], trial["status"]) for trial in manifest["trials"]], [
                (1, "single", "completed"), (1, "grouped", "completed"), (2, "grouped", "completed"), (2, "single", "completed"),
            ])
            for trial in manifest["trials"]:
                raw = (output / trial["report"]["file"]).read_bytes()
                self.assertEqual(trial["report"]["sha256"], sha256(raw).hexdigest())
                report = json.loads(raw)
                self.assertEqual(report["format"], "rowvane-capacity-rehearsal-v3")
                self.assertEqual(report["cuts"]["final"], report["cuts"]["recovered"])


if __name__ == "__main__":
    unittest.main()
