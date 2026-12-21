import contextlib
import errno
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
import live_dashboard as dashboard
from revenue_integration import daemon_command, open_response, request, verify_export, wait_for_session


class LoopbackEndpointTests(unittest.TestCase):
    def test_session_connects_to_numeric_loopback(self):
        for endpoint, host, port in (
            ("127.0.0.1:80", "127.0.0.1", 80),
            ("127.8.0.4:65535", "127.8.0.4", 65535),
            ("[::1]:8080", "::1", 8080),
            ("[0:0:0:0:0:0:0:1]:1", "::1", 1),
        ):
            with self.subTest(endpoint=endpoint), patch("revenue_integration.http.client.HTTPConnection") as connect:
                session = {"address": endpoint, "api_major": 1, "bearer_token": "test-token"}
                with open_response(session, "GET", "/status"):
                    pass
                connect.assert_called_once_with(host, port, timeout=5)
                headers = connect.return_value.request.call_args.args[3]
                self.assertEqual(headers["Authorization"], "Bearer test-token")

    def test_rejects_bad_endpoints_before_reading_the_bearer_or_connecting(self):
        class Session(dict):
            def __getitem__(self, key):
                if key == "bearer_token":
                    raise AssertionError("invalid endpoint reached the bearer token")
                return super().__getitem__(key)

            def get(self, key, default=None):
                if key == "bearer_token":
                    raise AssertionError("invalid endpoint reached the bearer token")
                return super().get(key, default)

        endpoints = (
            None, 8080, "localhost:8080", "127.1:8080", "192.0.2.1:8080",
            "0.0.0.0:8080", "[::]:8080", "[::ffff:127.0.0.1]:8080",
            "::1:8080", "[127.0.0.1]:8080", "[::1%1]:8080", "[::1:8080",
            "http://127.0.0.1:8080", " 127.0.0.1:8080", "127.0.0.1",
            "127.0.0.1:", "127.0.0.1:0", "127.0.0.1:65536",
            "127.0.0.1:+8080", "127.0.0.1: 8080", "127.0.0.1:８０８０",
        )
        for endpoint in endpoints:
            with self.subTest(endpoint=endpoint), patch("revenue_integration.http.client.HTTPConnection") as connect:
                with self.assertRaisesRegex(RuntimeError, "numeric loopback"):
                    with open_response(Session(address=endpoint, api_major=1), "GET", "/status"):
                        self.fail("invalid endpoint produced a response")
                connect.assert_not_called()


class OutputTests(unittest.TestCase):
    def test_ambiguous_http_lineage_cannot_be_interpreted_as_original(self):
        session = {"address": "127.0.0.1:80", "api_major": 1, "bearer_token": "test-token"}
        for body in (
            b'{"write_lineage":{"kind":"guarded","kind":"original"}}',
            b'{"write_lineage":null,"write_lineage":{"kind":"original"}}',
        ):
            with patch("revenue_integration.http.client.HTTPConnection") as connect:
                response = io.BytesIO(body)
                response.status = 200
                connect.return_value.getresponse.return_value = response
                with self.assertRaisesRegex(RuntimeError, "WATCH_PROTOCOL"):
                    dashboard.json_response(session, "GET", "/status")

    def test_interrupted_first_snapshot_cannot_switch_workspaces_before_emitting_a_token(self):
        view, instance, replacement, run = (str(uuid4()) for _ in range(4))
        first = {"instance_id": instance, "capabilities": [], "published_commit": "4",
                 "write_lineage": {"kind": "original"}, "event_cursor": {"run_id": run, "sequence": "4"}}
        second = {**first, "instance_id": replacement}
        frame = {"instance_id": replacement, "view_id": view, "run_id": run, "generation": "1",
                 "published_commit": "4", "columns": [], "rows": []}
        with (patch.object(Path, "read_text", return_value="{}"),
              patch.object(dashboard, "json_response", side_effect=[first, second]),
              patch.object(dashboard, "read_snapshot", side_effect=[dashboard.RefreshNeeded, frame]),
              patch.object(dashboard.time, "sleep"),
              contextlib.closing(dashboard.watch(Path("session.json"), view, 1, include_resume_token=True)) as frames,
              self.assertRaisesRegex(RuntimeError, "WATCH_INSTANCE_CHANGED")):
            next(frames)

    def test_checkpoint_skip_requires_a_well_formed_snapshot_cut_from_the_status_run(self):
        view, instance, run = (str(uuid4()) for _ in range(3))
        status = {"instance_id": instance, "run_id": run, "published_commit": "4",
                  "event_cursor": {"run_id": run, "sequence": "4"}}
        snapshot = {"handle": str(uuid4()), "instance_id": instance, "view_id": view, "run_id": run,
                    "generation": "1", "published_commit": "4"}
        with patch.object(dashboard, "json_response", side_effect=[snapshot, {}]):
            cut = dashboard.read_snapshot({"run_id": run}, view, 1, status, expected_generation="1", after_commit=4)
            self.assertEqual(cut["generation"], "1")
        for observed, pinned in (
            (status, {**snapshot, "published_commit": "04"}),
            (status, {**snapshot, "published_commit": 4.5}),
            (status, {**snapshot, "generation": "5"}),
            ({**status, "run_id": str(uuid4())}, snapshot),
        ):
            with (self.subTest(status=observed, snapshot=pinned),
                  patch.object(dashboard, "json_response", side_effect=[pinned, {}]),
                  self.assertRaisesRegex(RuntimeError, "WATCH_PROTOCOL")):
                dashboard.read_snapshot({"run_id": run}, view, 1, observed, after_commit=4)

    def test_following_with_tokens_never_skips_a_generation_change_at_the_same_cut(self):
        view, instance, run = (str(uuid4()) for _ in range(3))
        status = {"instance_id": instance, "capabilities": [], "published_commit": "4",
                  "write_lineage": {"kind": "original"}, "event_cursor": {"run_id": run, "sequence": "4"}}
        frame = {"instance_id": instance, "view_id": view, "run_id": run, "generation": "2",
                 "published_commit": "4", "columns": [], "rows": []}
        for commit, generation in (("4", "3"), ("5", "1")):
            changed = {**frame, "generation": generation, "published_commit": commit}
            with (self.subTest(commit=commit, generation=generation),
                  patch.object(Path, "read_text", return_value="{}"),
                  patch.object(dashboard, "json_response", return_value=status),
                  patch.object(dashboard, "read_snapshot", side_effect=[dict(frame), changed]),
                  patch.object(dashboard, "wait_for_change", side_effect=[None, AssertionError("skipped")]),
                  contextlib.closing(dashboard.watch(Path("session.json"), view, 1, include_resume_token=True)) as frames):
                self.assertEqual(next(frames)["resume_token"]["generation"], "2")
                with self.assertRaisesRegex(RuntimeError, "WATCH_CUT_REGRESSION"):
                    next(frames)

    def test_resume_token_requires_bounded_strict_typed_evidence(self):
        token = {"format": "rowvane-view-resume-v1", "instance_id": str(uuid4()),
                 "write_lineage": {"kind": "original"}, "view_id": str(uuid4()),
                 "generation": "1", "published_commit": "4"}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "resume.json"
            for valid in ({"kind": "original"}, {"kind": "guarded", "backup_index_sha256": "a" * 64},
                          {"kind": "released", "authority_epoch": str(uuid4())}):
                expected = {**token, "write_lineage": valid}
                path.write_text(json.dumps(expected), encoding="utf-8")
                self.assertEqual(dashboard.read_resume_token(path), expected)
            for invalid in (
                {**token, "format": "v2"}, {**token, "generation": "0"},
                {**token, "generation": "5"}, {**token, "published_commit": "04"},
                {**token, "view_id": token["view_id"].upper()}, {**token, "write_lineage": None},
                {**token, "write_lineage": {"kind": "guarded", "backup_index_sha256": "A" * 64}},
                {**token, "write_lineage": {"kind": "original", "authority_epoch": str(uuid4())}},
            ):
                path.write_text(json.dumps(invalid), encoding="utf-8")
                with self.assertRaisesRegex(RuntimeError, "WATCH_RESUME_TOKEN"):
                    dashboard.read_resume_token(path)
            for invalid in ('{"format":"wrong",' + json.dumps(token)[1:], json.dumps(token) + " " * 4096):
                path.write_text(invalid, encoding="utf-8")
                with self.assertRaisesRegex(RuntimeError, "WATCH_RESUME_TOKEN"):
                    dashboard.read_resume_token(path)

    def test_changed_lineage_is_refused_before_skipping_or_emitting(self):
        instance, view, run = (str(uuid4()) for _ in range(3))
        epoch = str(uuid4())
        lineages = ({"kind": "original"}, {"kind": "guarded", "backup_index_sha256": "a" * 64})
        token = {"format": "rowvane-view-resume-v1", "instance_id": instance, "write_lineage": lineages[0],
                 "view_id": view, "generation": "1", "published_commit": "4"}
        current = {"instance_id": instance, "view_id": view, "run_id": run, "generation": "1",
                   "published_commit": "4", "columns": [], "rows": []}
        for start, changed in ((lineages[0], lineages[1]), (lineages[1], {"kind": "released", "authority_epoch": epoch}),
                               (lineages[0], None)):
            for commit in ("4", "5"):
                with self.subTest(start=start, changed=changed, commit=commit):
                    first = {"write_lineage": start, "capabilities": [], "instance_id": instance,
                             "published_commit": "4", "event_cursor": {"run_id": run, "sequence": "4"}}
                    later = {**first, "published_commit": commit}
                    if changed is None:
                        later.pop("write_lineage")
                    else:
                        later["write_lineage"] = changed
                    with (patch.object(Path, "read_text", return_value="{}"),
                          patch.object(dashboard, "json_response", side_effect=[first, later]),
                          patch.object(dashboard, "read_snapshot", return_value=current) as read,
                          patch.object(dashboard, "wait_for_change"),
                          contextlib.closing(dashboard.watch(Path("session.json"), view, 1)) as frames):
                        self.assertEqual(next(frames), current)
                        with self.assertRaisesRegex(RuntimeError, "WATCH_LINEAGE_CHANGED"):
                            next(frames)
                        self.assertEqual(read.call_count, 1)
                    with (patch.object(Path, "read_text", return_value="{}"),
                          patch.object(dashboard, "json_response", return_value=later),
                          patch.object(dashboard, "read_snapshot") as read,
                          contextlib.closing(dashboard.watch(Path("session.json"), view, 1,
                              resume_token={**token, "write_lineage": start})) as frames):
                        with self.assertRaisesRegex(RuntimeError, "WATCH_LINEAGE_(CHANGED|REQUIRED)"):
                            next(frames)
                        read.assert_not_called()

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

    def test_event_reads_are_bounded_and_malformed_cursors_request_a_refresh(self):
        class EventReply(io.BytesIO):
            status = 200

            def __init__(self, content):
                super().__init__(content)
                self.sizes = []

            def readline(self, size=-1):
                self.sizes.append(size)
                return super().readline(size)

        frame = {"instance_id": str(uuid4()), "run_id": str(uuid4()), "published_commit": "7"}
        cursor = {"run_id": frame["run_id"], "sequence": "6"}
        event = {"instance_id": frame["instance_id"], "run_id": frame["run_id"], "event_sequence": "7"}
        for malformed in [
            b"x" * 8192 + b"\n",
            b"[]\n",
            (json.dumps(event) + "\n").encode(),
            (json.dumps({**event, "commit_id": "01"}) + "\n").encode(),
            (json.dumps({**event, "commit_id": "18446744073709551616"}) + "\n").encode(),
        ]:
            with self.subTest(start=malformed[:24]):
                reply = EventReply(malformed)
                with patch.object(dashboard, "open_response", return_value=contextlib.nullcontext(reply)):
                    dashboard.wait_for_change({}, cursor, frame)
                self.assertEqual(reply.sizes, [4097])

        same_cut = {**event, "commit_id": "7"}
        newer_cut = {**event, "event_sequence": "8", "commit_id": "8"}
        reply = EventReply(b"".join((json.dumps(record) + "\n").encode() for record in [same_cut, newer_cut]))
        with patch.object(dashboard, "open_response", return_value=contextlib.nullcontext(reply)):
            dashboard.wait_for_change({}, cursor, frame)
        self.assertEqual(reply.sizes, [4097, 4097])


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

    def start(self, bind="127.0.0.1:0"):
        self.process = subprocess.Popen([self.daemon, "serve", "--data-dir", self.data,
                                         "--runtime-dir", self.runtime, "--bind", bind],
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

    def stream(self, **options):
        return contextlib.closing(dashboard.watch(self.runtime / "session.json", self.view, 1, **options))

    def assert_amounts(self, frame, amounts):
        self.assertEqual([row["values"][1]["value"] for row in frame["rows"]], amounts)
        self.assertEqual([row["multiplicity"] for row in frame["rows"]], ["1", "1"])

    def test_native_daemon_authenticates_on_ipv6_loopback(self):
        try:
            with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as probe:
                probe.bind(("::1", 0))
        except OSError as error:
            if error.errno not in (errno.EAFNOSUPPORT, errno.EADDRNOTAVAIL, errno.EPROTONOSUPPORT):
                raise
            self.skipTest("the host does not provide IPv6 loopback")
        self.stop(self.process)
        self.start("[::1]:0")
        self.assertTrue(self.session["address"].startswith("[::1]:"))
        status, result = request(self.session, "GET", "/status")
        self.assertEqual(status, 200, result)
        self.assertEqual(result["lifecycle"], "ready")
        unauthorized = dict(self.session, bearer_token="x" * 64)
        self.assertEqual(request(unauthorized, "GET", "/status")[0], 401)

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

    def test_page_cannot_grow_past_the_pinned_row_count_before_verification(self):
        original = dashboard.json_response
        status = original(self.session, "GET", "/status")
        seen = []

        def incompatible_metadata(session, method, route, payload=None):
            seen.append((method, route))
            result = original(session, method, route, payload)
            if method == "POST" and route.endswith("/snapshot-handles"):
                self.assertEqual(len(result["rows"]), 1)
                result["total_rows"] = "0"
            return result

        with (patch.object(dashboard, "json_response", incompatible_metadata),
              self.assertRaises(dashboard.RefreshNeeded)):
            dashboard.read_snapshot(self.session, self.view, 1, status)
        self.assertEqual([method for method, _ in seen], ["POST", "DELETE"])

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

    def test_fixed_generation_refuses_a_replacement_before_requesting_its_remaining_rows(self):
        original_json, original_response = dashboard.json_response, dashboard.open_response
        with self.stream(expected_generation=1) as frames:
            first = next(frames)
            self.assert_amounts(first, ["10", "20"])
            self.send("/catalog/view-replacements", {
                "operation_id": str(uuid4()), "view_id": self.view, "expected_generation": "1",
                "expected_commit": None, "sql": "SELECT id, amount AS revised FROM orders",
            })
            requests = []

            def record_json(session, method, route, payload=None):
                requests.append((method, route))
                return original_json(session, method, route, payload)

            @contextlib.contextmanager
            def record_response(session, method, route, *args, **kwargs):
                requests.append((method, route))
                with original_response(session, method, route, *args, **kwargs) as response:
                    yield response

            with (patch.object(dashboard, "json_response", record_json),
                  patch.object(dashboard, "open_response", record_response),
                  self.assertRaisesRegex(RuntimeError, "VIEW_GENERATION_CHANGED")):
                next(frames)
            self.assertTrue(any(method == "DELETE" and route.startswith("/snapshot-handles/")
                                for method, route in requests))
            self.assertTrue(any(method == "POST" and route.endswith("/snapshot-handles")
                                for method, route in requests))
            self.assertFalse(any("/pages/" in route or route.endswith("/export") for _, route in requests))
        with self.stream() as frames:
            current = next(frames)
        self.assertEqual(current["generation"], "2")
        self.assert_amounts(current, ["10", "20"])
        self.assertEqual(current["columns"][1]["name"], "revised")

    def test_checkpoint_skips_same_cut_after_restart_and_rejects_ahead_checkpoint(self):
        with self.stream() as frames:
            before = next(frames)
        checkpoint = int(before["published_commit"])
        inspected_cuts = []

        def advance_after_restart(session, cursor, frame):
            inspected_cuts.append((frame["run_id"], int(frame["published_commit"])))
            self.assertNotIn("columns", frame)
            self.assertNotIn("rows", frame)
            if len(inspected_cuts) == 1:
                self.stop(self.process)
                self.start()
            elif len(inspected_cuts) == 2:
                self.commit(2, [(1, 11)])
            else:
                self.fail("watcher did not emit the first newer cut")

        with (patch.object(dashboard, "wait_for_change", advance_after_restart),
              self.stream(expected_generation=1, after_commit=checkpoint) as frames):
            resumed = next(frames)
        self.assertEqual(len(inspected_cuts), 2)
        self.assertEqual([position for _, position in inspected_cuts], [checkpoint, checkpoint])
        self.assertNotEqual(inspected_cuts[0][0], inspected_cuts[1][0])
        self.assertEqual(int(resumed["published_commit"]), checkpoint + 1)
        self.assert_amounts(resumed, ["11", "20"])
        with self.stream(after_commit=checkpoint + 2) as frames:
            with self.assertRaisesRegex(RuntimeError, "WATCH_CHECKPOINT_AHEAD"):
                next(frames)
        command = [sys.executable, "-B", dashboard.__file__, "--runtime-dir", self.runtime,
                   "--view", self.view, "--json"]
        for option, value, message in [
            ("--expect-instance", str(uuid4()), b"WATCH_INSTANCE_CHANGED"),
            ("--after-commit", "18446744073709551615", b"WATCH_CHECKPOINT_AHEAD"),
            ("--after-commit", "18446744073709551616", b"canonical unsigned 64-bit"),
            ("--after-commit", "01", b"canonical unsigned 64-bit"),
            ("--expect-generation", "0", b"requires a positive integer"),
        ]:
            with self.subTest(option=option, value=value):
                refused = subprocess.run([*command, option, value], capture_output=True, timeout=5)
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(refused.stdout, b"")
                self.assertIn(message, refused.stderr)

    def test_resume_token_survives_unchanged_lineage_restart_and_emits_next_checkpoint(self):
        with self.stream(include_resume_token=True) as frames:
            before = next(frames)
        token = before["resume_token"]
        self.assertEqual(token, {"format": "rowvane-view-resume-v1", "instance_id": before["instance_id"],
                                 "write_lineage": {"kind": "original"}, "view_id": self.view,
                                 "generation": before["generation"], "published_commit": before["published_commit"]})
        self.stop(self.process)
        self.start()
        self.commit(2, [(1, 11)])
        with self.stream(resume_token=token, expected_generation=token["generation"]) as frames:
            next_frame = next(frames)
        self.assert_amounts(next_frame, ["11", "20"])
        self.assertEqual(next_frame["resume_token"], {**token, "published_commit": next_frame["published_commit"]})
        self.assertNotEqual(next_frame["run_id"], before["run_id"])


if __name__ == "__main__":
    unittest.main()
