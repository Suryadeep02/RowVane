import contextlib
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
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
import live_dashboard as dashboard
from revenue_integration import daemon_command, request, verify_export, wait_for_session


class OutputTests(unittest.TestCase):
    def test_terminal_escapes_quoted_column_names(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            dashboard.render({"view_id": "view", "published_commit": "1", "generation": "1",
                              "columns": [{"name": "line\n\x1b[2J"}], "rows": []})
        self.assertIn(r"line\n\x1b[2J", output.getvalue())
        self.assertNotIn("\x1b", output.getvalue())

    def test_export_header_must_match_page_columns(self):
        header = (json.dumps({"kind": "header", "format": "rowvane-results-v1", "columns": [],
                              "total_rows": "0", "total_multiplicity": "0"}) + "\n").encode()
        complete = (json.dumps({"kind": "complete", "sha256": sha256(header).hexdigest(),
                                "bytes": str(len(header)), "total_rows": "0", "total_multiplicity": "0"})
                    + "\n").encode()
        with self.assertRaisesRegex(RuntimeError, "header"):
            verify_export([header, complete], {}, expected_columns=[{"name": "total"}])


class LiveDashboardTests(unittest.TestCase):
    def setUp(self):
        binary = os.environ.get("ROWVANE_DAEMON")
        if not binary:
            self.skipTest("set ROWVANE_DAEMON to run against a native daemon")
        self.daemon = Path(binary).resolve()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.runtime = Path(directory.name) / "runtime"
        self.runtime.mkdir(mode=0o700)
        self.data = Path(directory.name) / "data"
        daemon_command(self.daemon, "init", "--data-dir", self.data)
        self.start()

        self.table, self.view, self.producer, key, amount = (str(uuid4()) for _ in range(5))
        columns = [{"column_id": column, "name": name, "type": "int64", "nullable": False}
                   for column, name in ((key, "id"), (amount, "amount"))]
        self.send("/catalog/tables", {"table_id": self.table, "definition": {
            "name": "orders", "primary_key_column_id": key, "columns": columns,
        }})
        self.send("/catalog/views", {"view_id": self.view, "name": "orders_with_amounts",
                                    "sql": "SELECT id, amount FROM orders"})
        self.send("/producers", {"producer_id": self.producer, "definition": {"label": "dashboard test"}})
        self.commit(1, [(1, 10), (2, 20)])

    def start(self):
        self.process = subprocess.Popen([self.daemon, "serve", "--data-dir", self.data,
                                         "--runtime-dir", self.runtime, "--bind", "127.0.0.1:0"],
                                        stdout=subprocess.DEVNULL)
        self.addCleanup(self.stop, self.process)
        self.session = wait_for_session(self.runtime, self.process)

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)

    def send(self, route, body):
        status, result = request(self.session, "POST", route, body)
        self.assertEqual(status, 200, result)
        return result

    def commit(self, sequence, rows):
        mutations = [{"op": "upsert", "table_id": self.table, "row": [
            {"type": "int64", "value": str(key)}, {"type": "int64", "value": str(amount)},
        ]} for key, amount in rows]
        return self.send("/transactions", {"producer_id": self.producer, "sequence": str(sequence),
                                           "expected_commit": None, "mutations": mutations})

    def stream(self):
        return contextlib.closing(dashboard.watch(self.runtime / "session.json", self.view, 1))

    def assert_amounts(self, frame, amounts):
        self.assertEqual([row["values"][1]["value"] for row in frame["rows"]], amounts)
        self.assertEqual([row["multiplicity"] for row in frame["rows"]], ["1", "1"])

    def test_pages_stay_pinned_through_new_commit_and_stream_refreshes(self):
        original = dashboard.json_response
        changed = False

        def intervene(session, method, route, payload=None):
            nonlocal changed
            reply = original(session, method, route, payload)
            if method == "POST" and route.endswith("/snapshot-handles") and not changed:
                changed = True
                self.commit(2, [(1, 15), (2, 25)])
            return reply

        with patch.object(dashboard, "json_response", intervene), self.stream() as frames:
            before, after = next(frames), next(frames)
        self.assert_amounts(before, ["10", "20"])
        self.assert_amounts(after, ["15", "25"])
        self.assertEqual(int(after["published_commit"]), int(before["published_commit"]) + 1)

    def test_discard_expired_pages_and_truncated_export_then_read_complete_cut(self):
        json_response, open_response = dashboard.json_response, dashboard.open_response
        expired = truncated = False

        def expire(session, method, route, payload=None):
            nonlocal expired
            if "/pages/" in route and not expired:
                expired = True
                json_response(session, "DELETE", route.split("/pages/", 1)[0])
            return json_response(session, method, route, payload)

        @contextlib.contextmanager
        def truncate(session, method, route, *args, **kwargs):
            nonlocal truncated
            with open_response(session, method, route, *args, **kwargs) as reply:
                if route.endswith("/export") and not truncated:
                    truncated = True
                    incomplete = io.BytesIO(b"".join(reply.readlines()[:-1]))
                    incomplete.status = 200
                    yield incomplete
                else:
                    yield reply

        with (patch.object(dashboard, "json_response", expire),
              patch.object(dashboard, "open_response", truncate), self.stream() as frames):
            frame = next(frames)
        self.assertTrue(expired and truncated)
        self.assert_amounts(frame, ["10", "20"])

    def test_export_limit_stops_instead_of_reopening_the_same_cut(self):
        open_response = dashboard.open_response
        attempted = False

        @contextlib.contextmanager
        def limit(session, method, route, *args, **kwargs):
            nonlocal attempted
            with open_response(session, method, route, *args, **kwargs) as reply:
                if route.endswith("/export") and not attempted:
                    attempted = True
                    incomplete = io.BytesIO(reply.readline() + b'{"kind":"incomplete","code":"EXPORT_LIMIT"}\n')
                    incomplete.status = 200
                    yield incomplete
                else:
                    yield reply

        with (patch.object(dashboard, "open_response", limit), self.stream() as frames,
              self.assertRaisesRegex(RuntimeError, "export limit")):
            next(frames)

    def test_reconnect_after_cursor_conflict_and_daemon_restart(self):
        open_response = dashboard.open_response
        rejected = False

        @contextlib.contextmanager
        def stale_cursor(session, method, route, *args, **kwargs):
            nonlocal rejected
            if route.startswith("/events?") and not rejected:
                # Commit 1025 events after the cursor to exceed the daemon's 1024-event ring.
                self.commit(2, [(1, 11)])
                for sequence in range(3, 1027):
                    self.commit(sequence, [])
                with open_response(session, method, route, *args, **kwargs) as reply:
                    self.assertEqual(reply.status, 409)
                    rejected = True
                    yield reply
                return
            with open_response(session, method, route, *args, **kwargs) as reply:
                yield reply

        with patch.object(dashboard, "open_response", stale_cursor), self.stream() as frames:
            before, recovered = next(frames), next(frames)
            self.stop(self.process)
            self.start()
            self.commit(1027, [(2, 22)])
            restarted = next(frames)
        self.assertTrue(rejected)
        self.assert_amounts(before, ["10", "20"])
        self.assert_amounts(recovered, ["11", "20"])
        self.assert_amounts(restarted, ["11", "22"])
        self.assertEqual(restarted["instance_id"], before["instance_id"])
        self.assertNotEqual(restarted["run_id"], before["run_id"])


if __name__ == "__main__":
    unittest.main()
