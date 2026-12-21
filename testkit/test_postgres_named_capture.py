"""Exercise isolated named feeds backed by live PostgreSQL and RowVane."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, redirect_stdout
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import select
from shlex import quote
import subprocess
import sys
import tempfile
from threading import Thread
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

from testkit.test_postgres_mapped_capture import MAPPING, MappedPostgresFixture
from testkit.test_postgres_outbox import PSQL, ROOT, sql
import postgres_outbox
from postgres_outbox import drain
from revenue_integration import daemon_command, open_response, request


class PinnedAuditStreamTest(unittest.TestCase):
    def setUp(self):
        self.table = str(uuid4())
        self.source = str(uuid4())
        self.expected = {"instance_id": str(uuid4()), "run_id": str(uuid4()), "published_commit": "3"}
        self.definition = {"name": "Inventory", "primary_key_column_id": str(uuid4()), "columns": []}
        self.definition["columns"] = [
            {"column_id": self.definition["primary_key_column_id"], "name": "id", "type": "int64", "nullable": False},
            {"column_id": str(uuid4()), "name": "available", "type": "bool", "nullable": False},
        ]
        self.catalog = {"operations": [{"operation": "create_table", "catalog_id": self.table,
                                        "definition": self.definition}]}
        self.header = {"kind": "header", "format": "rowvane-table-rows-v1", "header": {
            "cut": {**self.expected, "published_commit": "4"}, "table_id": self.table,
            "definition": self.definition, "schema_version": "1", "total_rows": "3",
        }}

    @staticmethod
    def row(key, available=True):
        return [{"type": "int64", "value": key}, {"type": "bool", "value": available}]

    def as_stream(self, header, rows, footer=None):
        def line(record):
            return (json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n").encode()

        payload = line(header) + b"".join(line({"kind": "row", "values": row}) for row in rows)
        return payload + line({"kind": "complete", "sha256": sha256(payload).hexdigest(),
                               "bytes": str(len(payload)), "total_rows": "3", **(footer or {})})

    def read(self, stream, *, status=200, content_type="application/x-ndjson", maximum=3, after=None, through=None,
             postgres_rows=None, column_counts=None):
        class Reply(BytesIO):
            def getheader(self, name):
                return content_type if name.lower() == "content-type" else None

        @contextmanager
        def open_rows(route, payload):
            self.assertEqual(route, f"/tables/{self.table}/export-rows")
            expected = {"minimum": self.expected, "max_rows": str(maximum), "source": {
                "source_id": self.source, "epoch": "1", "offset": "8", "schema_version": "1",
            }}
            if after is not None or through is not None:
                expected["range"] = {"after": after, "through": through}
            self.assertEqual(payload, expected)
            with Reply(stream) as response:
                response.status = status
                yield response

        return postgres_outbox.audit_pinned_rows(
            open_rows, self.catalog, self.table, self.expected,
            {"feed_id": self.source, "rowvane_offset": "8"},
            [self.row("-9"), self.row("1"), self.row("5")] if postgres_rows is None else postgres_rows,
            maximum, after, through, column_counts=column_counts,
        )

    def test_verified_stream_reports_only_counts_and_the_actual_pin(self):
        total, counts, cut = self.read(self.as_stream(self.header, [self.row("-9"), self.row("1", False), self.row("6")]))
        self.assertEqual(total, 3)
        self.assertEqual(counts, {"equal": 1, "changed": 1, "postgres_only": 1, "rowvane_only": 1})
        self.assertEqual(cut, {**self.expected, "published_commit": "4"})

    def test_inconsistent_stream_refuses_result_even_if_the_first_rows_are_valid(self):
        rows = [self.row("-9"), self.row("1"), self.row("6")]
        good = self.as_stream(self.header, rows)
        original_payload = good[:good.rfind(b"\n", 0, -1) + 1]
        ambiguous = original_payload.replace(b'"value":true', b'"value":false,"value":true', 1)
        duplicate_with_matching_digest = ambiguous + (json.dumps({
            "kind": "complete", "sha256": sha256(ambiguous).hexdigest(),
            "bytes": str(len(ambiguous)), "total_rows": "3",
        }) + "\n").encode("utf-8")
        cases = {
            "stale cut": self.as_stream({**self.header, "header": {
                **self.header["header"], "cut": {**self.expected, "published_commit": "2"},
            }}, rows),
            "different table": self.as_stream({**self.header, "header": {
                **self.header["header"], "table_id": str(uuid4()),
            }}, rows),
            "duplicate key": self.as_stream(self.header, [rows[0], rows[1], rows[1]]),
            "malformed typed key": self.as_stream(self.header, [rows[0], self.row("01"), rows[2]]),
            "missing completion": original_payload,
            "duplicate cell field with valid digest": duplicate_with_matching_digest,
            "unexpected header field": self.as_stream({**self.header, "rows": []}, rows),
            "integer nullability": self.as_stream({**self.header, "header": {
                **self.header["header"], "definition": {**self.definition, "columns": [
                    {**column, "nullable": int(column["nullable"])} for column in self.definition["columns"]
                ]},
            }}, rows),
            "mismatched digest": self.as_stream(self.header, rows, {"sha256": "0" * 64}),
            "incorrect byte history": self.as_stream(self.header, rows, {"bytes": "1"}),
            "extra data after completion": good + b"{}\n",
        }
        for name, stream in cases.items():
            with self.subTest(name=name), self.assertRaises(RuntimeError):
                self.read(stream)
        with self.assertRaisesRegex(RuntimeError, "row count"):
            self.read(good, maximum=2)
        with self.assertRaisesRegex(RuntimeError, "invalid mapped audit stream"):
            self.read(good, content_type="text/html")

    def test_pinned_text_rejects_a_surrogate_escape_with_a_matching_digest(self):
        self.definition["columns"][1]["type"] = "text"
        prefix = (json.dumps(self.header) + "\n").encode("utf-8")
        for key in ("-9", "1", "6"):
            prefix += (json.dumps({"kind": "row", "values": [
                {"type": "int64", "value": key}, {"type": "text", "value": "\ud800"},
            ]}) + "\n").encode("utf-8")
        footer = (json.dumps({"kind": "complete", "sha256": sha256(prefix).hexdigest(),
                              "bytes": str(len(prefix)), "total_rows": "3"}) + "\n").encode("utf-8")
        with self.assertRaisesRegex(RuntimeError, "invalid typed row"):
            self.read(prefix + footer)

    def test_cut_changes_and_resource_refusals_never_return_comparison_counts(self):
        with self.assertRaises(postgres_outbox.OutboxCutMoved):
            self.read(b'{"error":{"code":"TABLE_CUT_CHANGED"}}', status=409)
        with self.assertRaises(postgres_outbox.AuditPageBytesExceeded):
            self.read(b'{"error":{"code":"TABLE_EXPORT_LIMIT"}}', status=413)
        with self.assertRaises(ConnectionError):
            self.read(b"", status=401)

    def test_pinned_rows_must_lie_inside_the_requested_range_even_with_a_valid_footer(self):
        rows = [self.row("-9"), self.row("1"), self.row("5")]
        stream = self.as_stream(self.header, rows)

        def key(value):
            return {"type": "int64", "value": value}

        total, counts, _ = self.read(stream, after=key("-10"), through=key("5"))
        self.assertEqual(total, 3)
        self.assertEqual(counts["equal"], 3)
        for after, through in [(key("-9"), None), (None, key("4"))]:
            with self.subTest(after=after, through=through), self.assertRaisesRegex(RuntimeError, "outside"):
                self.read(stream, after=after, through=through, postgres_rows=[self.row("1")])
        subset = self.as_stream({**self.header, "header": {**self.header["header"], "total_rows": "2"}},
                                rows[1:], {"total_rows": "2"})
        with self.assertRaisesRegex(RuntimeError, "PostgreSQL mapped row falls outside"):
            self.read(subset, after=key("0"), through=key("5"))

    def test_changed_columns_count_only_same_key_rows_and_match_both_readers(self):
        self.definition["columns"].extend([
            {"column_id": str(uuid4()), "name": "quantity", "type": "int64", "nullable": False},
            {"column_id": str(uuid4()), "name": "note", "type": "text", "nullable": True},
        ])

        def row(key, available, quantity, note):
            return self.row(key, available) + [{"type": "int64", "value": quantity}, {"type": "text", "value": note}]

        pg_rows = [row("1", True, "4", "a"), row("5", False, "2", "b"), row("9", True, "6", None)]
        native_rows = [row("1", False, "9", "a"), row("5", False, "2", None), row("7", False, "8", "c")]
        pinned_counts = [0] * 4
        total, result, cut = self.read(self.as_stream(self.header, native_rows), postgres_rows=pg_rows,
                                       column_counts=pinned_counts)
        self.assertEqual(total, 3)
        self.assertEqual(result, {"equal": 0, "changed": 2, "postgres_only": 1, "rowvane_only": 1})
        self.assertEqual(pinned_counts, [0, 1, 1, 1])
        page = {**cut, "table_id": self.table, "schema_version": "1", "storage": "memory",
                "definition": self.definition, "total_rows": "3", "truncated": False, "rows": native_rows}
        paged_counts = [0] * 4
        self.assertEqual(postgres_outbox.audit_table_rows(
            lambda *_: page, self.catalog, self.table, cut, pg_rows, 3, column_counts=paged_counts,
        ), (total, result))
        self.assertEqual(paged_counts, pinned_counts)


class RequirementsOutputTest(unittest.TestCase):
    @unittest.skipUnless(sys.platform == "darwin", "requires native Darwin ACLs")
    def test_requirements_file_refuses_inherited_access_and_cleans_its_stage(self):
        with tempfile.TemporaryDirectory(prefix="rowvane-requirements-acl-") as directory:
            root = Path(directory)
            subprocess.run([
                "/bin/chmod", "+a", "everyone allow list,search,readattr,file_inherit,directory_inherit", root,
            ], check=True, capture_output=True)
            with self.assertRaisesRegex(RuntimeError, "no extended ACL"):
                postgres_outbox.save_requirements(root / "required.json", "{}\n")
            self.assertEqual(list(root.iterdir()), [])

    def test_group_plan_validates_duplicate_and_unbounded_input_before_reading_postgres(self):
        first = {"schema": "uuid_feed", "table_name": "UUID items", "table_id": str(uuid4())}
        second = {"schema": "inventory_feed", "table_name": "stock — current", "table_id": str(uuid4())}
        with tempfile.TemporaryDirectory(prefix="rowvane-named-plan-") as directory:
            plan = Path(directory) / "feeds.json"

            def write(feeds, version="1"):
                plan.write_text(json.dumps({"format_version": version, "feeds": feeds}), encoding="utf-8")

            write([first, second])
            self.assertEqual(postgres_outbox.read_feed_plan(plan), [first, second])
            cases = [
                ([first, {**second, "schema": first["schema"]}], "distinct outbox schema"),
                ([first, {**second, "table_id": first["table_id"]}], "distinct outbox schema"),
                ([first, {**second, "table_name": first["table_name"]}], "distinct RowVane table name"),
                ([{**first, "schema": "rowvane_orders"}], "named PostgreSQL outbox schema"),
                ([{**first, "schema": "inventory;SELECT"}], "lowercase PostgreSQL identifier"),
                ([{**first, "table_id": first["table_id"].upper()}], "lowercase UUIDv4"),
                ([{**first, "table_name": "a\0b"}], "UTF-8 bytes without NUL"),
                ([{**first, "unexpected": "field"}], "schema, table_id and table_name"),
                ([], "between 1 and 8"),
                ([first] * 9, "between 1 and 8"),
            ]
            for feeds, problem in cases:
                with self.subTest(problem=problem):
                    write(feeds)
                    with self.assertRaisesRegex(ValueError, problem):
                        postgres_outbox.read_feed_plan(plan)

            for contents, problem in (
                (b'{"format_version":"1","format_version":"1","feeds":[]}', "repeats a JSON field"),
                (b'{"format_version":"2","feeds":[]}', "must have format_version 1"),
                (b'{"format_version":"1","feeds":[{"schema":"x","schema":"y"}]}', "repeats a JSON field"),
                (b"\xff", "UTF-8 JSON"),
                (b" " * (postgres_outbox.MAX_FEED_DOCUMENT_BYTES + 1), "exceeds 1 MiB"),
            ):
                with self.subTest(problem=problem):
                    plan.write_bytes(contents)
                    with self.assertRaisesRegex(ValueError, problem):
                        postgres_outbox.read_feed_plan(plan)

    def test_group_plan_refuses_a_fifo_without_waiting_for_another_process(self):
        with tempfile.TemporaryDirectory(prefix="rowvane-plan-fifo-") as directory:
            fifo = Path(directory) / "feeds.json"
            os.mkfifo(fifo, 0o600)
            result = subprocess.run([sys.executable, "-B", ROOT / "examples/postgres_outbox.py",
                                     "--prepare-catalog-group", fifo], text=True, capture_output=True, timeout=2)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertIn("regular file", result.stderr)


class AuditPageValidationTest(unittest.TestCase):
    def test_rejects_invalid_single_feed_arguments_before_connecting(self):
        def forbidden(*_):
            self.fail("an invalid audit attempted to open a connection")

        table = str(uuid4())
        for namespace, table_id, limit in [
            ("rowvane_orders", table, 2), ("example;invalid", table, 2),
            ("inventory", table.upper(), 2), ("inventory", table, 0),
            ("inventory", table, True), ("inventory", table, postgres_outbox.MAX_AUDIT_ROWS + 1),
        ]:
            with self.subTest(namespace=namespace, limit=limit), self.assertRaises(ValueError):
                postgres_outbox.audit_outbox(forbidden, forbidden, table_id, outbox_schema=namespace, max_rows=limit)

    def test_rejects_bad_page_counts_order_or_cells_without_printing_row_values(self):
        table = str(uuid4())
        key = str(uuid4())
        definition = {"name": "Items", "primary_key_column_id": key, "columns": [
            {"name": "id", "column_id": key, "type": "int64", "nullable": False},
            {"name": "secret", "column_id": str(uuid4()), "type": "text", "nullable": True},
        ]}
        cut = {"instance_id": str(uuid4()), "run_id": str(uuid4()), "published_commit": "180"}
        catalog = {"operations": [{"operation": "create_table", "catalog_id": table, "definition": definition}]}
        rows = [[{"type": "int64", "value": value}, {"type": "text", "value": "secret-mapped-label"}]
                for value in ["-1", "2"]]
        good = {**cut, "table_id": table, "schema_version": "1", "definition": definition, "storage": "memory",
                "total_rows": "2", "rows": rows, "truncated": False}
        self.assertEqual(
            postgres_outbox.audit_table_rows(lambda *_: good, catalog, table, cut, rows, 3),
            (2, {"equal": 2, "changed": 0, "postgres_only": 0, "rowvane_only": 0}),
        )
        for error in [
            {"total_rows": "03"}, {"total_rows": "3"}, {"truncated": True}, {"schema_version": "2"},
            {"rows": list(reversed(rows))}, {"rows": [rows[0], rows[0]]},
            {"rows": [[{**rows[0][0], "value": "-0"}, rows[0][1]], rows[1]]},
            {"rows": [[rows[0][0], {**rows[0][1], "value": False}], rows[1]]},
        ]:
            with self.subTest(fields=list(error)), self.assertRaises(RuntimeError) as failure:
                postgres_outbox.audit_table_rows(lambda *_: {**good, **error}, catalog, table, cut, rows, 3)
            self.assertNotIn("secret-mapped-label", str(failure.exception))

    def test_wait_does_not_switch_workspace_or_feed_or_accept_a_regression(self):
        prior = {"state": "delivery_pending", "instance_id": str(uuid4()), "run_id": str(uuid4()),
                 "published_commit": "93", "schema": "inventory", "feed_id": str(uuid4()), "table_id": str(uuid4()),
                 "outbox_head": "10", "confirmed_position": "8", "rowvane_offset": "8"}
        ready = {**prior, "state": "matched", "published_commit": "95", "confirmed_position": "10", "rowvane_offset": "10"}
        for replacement in [
            {"instance_id": str(uuid4())}, {"run_id": str(uuid4())}, {"published_commit": "92"}, {"feed_id": str(uuid4())},
            {"table_id": str(uuid4())}, {"outbox_head": "9"}, {"confirmed_position": None}, {"rowvane_offset": "7"},
        ]:
            with self.subTest(fields=list(replacement)), patch("postgres_outbox.time.sleep"):
                observations = iter([prior, {**ready, **replacement}])
                with self.assertRaises(RuntimeError):
                    postgres_outbox.wait_for_audit(lambda _: next(observations), time.monotonic() + 5)
        with patch("postgres_outbox.time.sleep"):
            observations = iter([prior, ready])
            self.assertEqual(postgres_outbox.wait_for_audit(lambda _: next(observations), time.monotonic() + 5), ready)

    def test_expired_audit_refuses_even_a_late_matched_read(self):
        with patch("postgres_outbox.time.monotonic", side_effect=[0.2, 1.0]):
            with self.assertRaisesRegex(TimeoutError, "did not reach a checked delivery cut"):
                postgres_outbox.wait_for_audit(lambda _: {"state": "matched"}, deadline=1.0)

    def test_wait_deadline_interrupts_a_dripping_http_body(self):
        body = json.dumps({"lifecycle": "ready", "instance_id": str(uuid4()), "run_id": str(uuid4()),
                           "published_commit": "0", "capabilities": ["table_inspection", "table_paging",
                                                                       "ordered_sources", "source_inventory"]}).encode()

        class DrippingStatus(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(len(body) + 35))
                self.end_headers()
                try:
                    self.wfile.write(body)
                    for _ in range(35):
                        time.sleep(0.1)
                        self.wfile.write(b" ")
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *_):
                pass

        with (ThreadingHTTPServer(("127.0.0.1", 0), DrippingStatus) as server,
              tempfile.TemporaryDirectory(prefix="rowvane-audit-drip-") as directory):
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            root = Path(directory)
            (root / "session.json").write_text(json.dumps({"api_major": 1, "bearer_token": "0" * 64,
                                                          "address": f"127.0.0.1:{server.server_port}"}))
            report = root / "audit.json"
            try:
                started = time.monotonic()
                result = subprocess.run([sys.executable, "-B", ROOT / "examples/postgres_outbox.py",
                                         "--runtime-dir", root, "--audit", "--mapped", "--outbox-schema", "items",
                                         "--table-id", str(uuid4()), "--audit-wait", "1", "--output", report],
                                        capture_output=True, text=True, timeout=6)
                self.assertLess(time.monotonic() - started, 2.5)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("did not reach a checked delivery cut", result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertFalse(report.exists())
            finally:
                server.shutdown()
                thread.join()

    def test_wait_retains_the_postgres_snapshot_when_the_first_cut_moves(self):
        table = str(uuid4())
        feed = str(uuid4())
        cut = {"instance_id": str(uuid4()), "run_id": str(uuid4()), "published_commit": "2"}
        status = {**cut, "capabilities": ["table_inspection", "table_paging", "ordered_sources", "source_inventory"]}
        cursor = {"feed_id": feed, "instance_id": cut["instance_id"], "table_id": table,
                  "confirmed_position": 5, "rowvane_offset": 5}
        original = {"feed_id": feed, "position": 7, "cursor": cursor}

        with tempfile.TemporaryDirectory(prefix="rowvane-audit-cut-race-") as directory:
            root = Path(directory)
            (root / "session.json").write_text("{}")
            cli = ["postgres_outbox.py", "--runtime-dir", str(root), "--audit", "--mapped", "--outbox-schema", "items",
                   "--table-id", table, "--audit-wait", "5", "--output"]
            replacement = str(uuid4())
            for name, new_snapshot, error in [
                ("replacement", {"feed_id": replacement, "cursor": {**cursor, "feed_id": replacement}}, "changed identity"),
                ("head", {"position": 6}, "position regressed"),
                ("cursor", {"cursor": {**cursor, "confirmed_position": 4, "rowvane_offset": 4}}, "position regressed"),
                ("run", {}, "workspace or run changed"),
            ]:
                snapshots = [{"limited": True, "samples": [{"same_mapping": True, "outbox": outbox}]}
                             for outbox in (original, {**original, **new_snapshot})]
                retry = {**status, "run_id": str(uuid4())} if name == "run" else status
                responses = [(200, status), (200, cut), (200, {**cut, "published_commit": "3"}),
                             (200, retry), (200, cut), (200, cut)]
                binding = {"feed_id": new_snapshot.get("feed_id", feed), "state": "caught_up", "outbox_head": "7",
                           "confirmed_position": "7", "rowvane_offset": "7"}
                output = StringIO()
                destination = root / f"{name}.json"
                with self.subTest(case=name):
                    with (patch.object(sys, "argv", [*cli, str(destination)]),
                          patch("postgres_outbox.request", side_effect=responses),
                          patch("postgres_outbox.read_audit_rows", side_effect=snapshots),
                          patch("postgres_outbox.observe_outbox_at_cut", return_value=(binding, [])),
                          patch("postgres_outbox.time.sleep"), redirect_stdout(output),
                          self.assertRaisesRegex(RuntimeError, error)):
                        postgres_outbox.main()
                    self.assertEqual(output.getvalue(), "")
                    self.assertFalse(destination.exists())

    def test_audit_key_files_preserve_boundaries_and_reject_ambiguous_documents(self):
        with tempfile.TemporaryDirectory(prefix="rowvane-audit-key-") as directory:
            path = Path(directory) / "key.json"
            for value in ["-9223372036854775808", "9223372036854775807"]:
                key = {"type": "int64", "value": value}
                path.write_text(json.dumps(key), encoding="utf-8")
                self.assertEqual(postgres_outbox.read_audit_key(path), key)
            for invalid in [
                b'null', b'[]', b'{"type":"int64","value":1}', b'{"type":"int64","value":"-0"}',
                b'{"type":"int64","value":"9223372036854775808"}', b'{"type":"text","value":"\\u0000"}',
                b'{"type":"int64","value":"0","\\u0076alue":"1"}', b'{' * 4097,
            ]:
                path.write_bytes(invalid)
                with self.subTest(invalid=invalid[:50]), self.assertRaises(ValueError):
                    postgres_outbox.read_audit_key(path)


class AdjacentAuditTest(unittest.TestCase):
    @staticmethod
    def keys(kind, values):
        return [{"type": kind, "value": value} for value in values]

    def test_split_manifest_requires_strict_ordered_typed_points(self):
        integer = self.keys("int64", ["-9223372036854775808", "-10", "-1", "9", "9223372036854775807"])
        text = self.keys("text", ["A", "a", "z", "é"])
        with tempfile.TemporaryDirectory(prefix="rowvane-split-plan-") as directory:
            path = Path(directory) / "points.json"
            for points in (integer, text):
                document = {"format_version": "1", "split_points": points}
                path.write_text(json.dumps(document), encoding="utf-8")
                self.assertEqual(postgres_outbox.read_audit_split_points(path), points)
            for points in [[], [None], [integer[0], text[0]], [integer[1], integer[1]],
                           [integer[2], integer[1]], [text[1], text[0]],
                           self.keys("int64", ["-0"]), self.keys("int64", ["9223372036854775808"]),
                           self.keys("text", ["\0"]), self.keys("text", ["\ud800"]),
                           self.keys("int64", [str(index) for index in range(64)])]:
                path.write_text(json.dumps({"format_version": "1", "split_points": points}), encoding="utf-8")
                with self.subTest(points=points[:2]), self.assertRaises(ValueError):
                    postgres_outbox.read_audit_split_points(path)
            for contents in [b'null', b'{}', b'{"format_version":"2","split_points":[]}',
                             b'{"format_version":"1","split_points":[{"type":"int64","value":"0","value":"1"}]}']:
                path.write_bytes(contents)
                with self.subTest(contents=contents), self.assertRaises(ValueError):
                    postgres_outbox.read_audit_split_points(path)

    def test_adjacent_ranges_report_completed_counts_and_equal_observed_positions(self):
        points = self.keys("int64", ["-9223372036854775808", "9223372036854775807"])
        cut = {"instance_id": str(uuid4()), "run_id": str(uuid4()), "published_commit": "100",
               "schema": "inventory", "feed_id": str(uuid4()), "table_id": str(uuid4()),
               "outbox_head": "8", "confirmed_position": "8", "rowvane_offset": "8"}
        matched = {**cut, "state": "matched", "scope": "key_range", "postgres_rows": "1", "rowvane_rows": "1",
                   "rows": {"equal": "1", "changed": "0", "postgres_only": "0", "rowvane_only": "0"}}
        different = {**matched, "state": "different", "rows": {**matched["rows"], "equal": "0", "changed": "1"}}
        for reports, state, complete, shared in [
            ([matched, matched, matched], "ranges_matched", 3, True),
            ([different, matched, different], "different", 3, True),
            ([matched, {**matched, "published_commit": "101"}, {**matched, "published_commit": "101"}], "cuts_differ", 3, False),
            ([matched, *[{**matched, "published_commit": "101", "outbox_head": "9", "confirmed_position": "9", "rowvane_offset": "9"}] * 2],
             "cuts_differ", 3, False),
            ([matched, {**cut, "state": "limit_exceeded"}, matched], "limit_exceeded", 2, False),
            ([matched, {**cut, "state": "delivery_pending"}, matched], "delivery_pending", 2, False),
        ]:
            with self.subTest(state=state, shared=shared), patch("postgres_outbox.audit_outbox", side_effect=reports) as audit:
                result = postgres_outbox.audit_adjacent_ranges(None, None, cut["table_id"], outbox_schema="inventory",
                                                               split_points=points, max_rows=1)
                self.assertEqual([call.kwargs["after"] for call in audit.call_args_list], [None, *points])
                self.assertEqual([call.kwargs["through"] for call in audit.call_args_list], [*points, None])
                self.assertTrue(all(call.kwargs["max_rows"] == 1 for call in audit.call_args_list))
                self.assertEqual((result["state"], result["completed_ranges"], result["same_observed_positions"]),
                                 (state, complete, shared))
                self.assertFalse(result["single_cut"])
                self.assertEqual(result["range_count"], 3)
                self.assertEqual([entry["open_start"] for entry in result["ranges"]], [True, False, False])
                self.assertEqual([entry["open_end"] for entry in result["ranges"]], [False, False, True])
                self.assertEqual([entry["state"] for entry in result["ranges"]], [entry["state"] for entry in reports])
                self.assertEqual([entry["published_commit"] for entry in result["ranges"]],
                                 [entry["published_commit"] for entry in reports])
                self.assertNotIn("whole_table_cut", result)
                for point in points:
                    self.assertNotIn(point["value"], json.dumps(result))

        for changed in [{**matched, "run_id": str(uuid4())}, {**matched, "feed_id": str(uuid4())},
                        {**matched, "published_commit": "99"}, {**matched, "outbox_head": "7"},
                        {**matched, "outbox_head": "9", "confirmed_position": "9", "rowvane_offset": "9"}]:
            with patch("postgres_outbox.audit_outbox", side_effect=[matched, changed]), self.assertRaises(RuntimeError):
                postgres_outbox.audit_adjacent_ranges(None, None, cut["table_id"], outbox_schema="inventory",
                                                      split_points=points)

    def test_wait_keeps_postgres_observation_continuity_across_ranges(self):
        cut = {"instance_id": str(uuid4()), "run_id": str(uuid4()), "published_commit": "100",
               "schema": "inventory", "feed_id": str(uuid4()), "table_id": str(uuid4()),
               "outbox_head": "8", "confirmed_position": "8", "rowvane_offset": "8"}
        report = {**cut, "state": "matched"}
        snapshots = iter([{**cut, "rowvane_offset": None}, {**cut, "rowvane_offset": None, "outbox_head": "7"}])

        def audit(*args, observe_postgres=None, **kwargs):
            observe_postgres(next(snapshots))
            return report

        with patch("postgres_outbox.audit_outbox", side_effect=audit), self.assertRaisesRegex(RuntimeError, "regressed"):
            postgres_outbox.audit_adjacent_ranges(None, None, cut["table_id"], outbox_schema="inventory",
                                                  split_points=self.keys("int64", ["1"]),
                                                  deadline=time.monotonic() + 5)

        snapshots = iter([{**cut, "rowvane_offset": None, "published_commit": "95"},
                          {**cut, "rowvane_offset": None, "published_commit": "99"}])
        with patch("postgres_outbox.audit_outbox", side_effect=audit), self.assertRaisesRegex(RuntimeError, "regressed"):
            postgres_outbox.audit_adjacent_ranges(None, None, cut["table_id"], outbox_schema="inventory",
                                                  split_points=self.keys("int64", ["1"]))

    def test_invalid_split_invocation_cannot_read_a_feed(self):
        with patch("postgres_outbox.audit_outbox") as audit, self.assertRaises(ValueError):
            postgres_outbox.audit_adjacent_ranges(None, None, str(uuid4()), outbox_schema="inventory",
                                                  split_points=self.keys("int64", ["1", "1"]))
        audit.assert_not_called()

    def test_cli_refuses_split_plan_in_other_modes_or_with_explicit_bounds(self):
        with tempfile.TemporaryDirectory(prefix="rowvane-split-cli-") as directory:
            base = [sys.executable, "-B", ROOT / "examples/postgres_outbox.py", "--runtime-dir", directory,
                    "--mapped", "--outbox-schema", "inventory", "--table-id", str(uuid4()),
                    "--audit-split-points", Path(directory) / "missing.json"]
            for extra in [["--once"], ["--inspect"], ["--audit", "--audit-after-key", "missing.json"],
                          ["--audit", "--audit-through-key", "missing.json"]]:
                result = subprocess.run(base + extra, capture_output=True, text=True, timeout=3)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertIn("--audit-split-points requires a single-feed --audit", result.stderr)


@unittest.skipUnless(PSQL, "ROWVANE_PSQL must connect to an empty disposable database")
class NamedPostgresCaptureTest(MappedPostgresFixture, unittest.TestCase):
    def test_adjacent_range_audit_live_boundaries_and_independent_positions(self):
        sql(PSQL, """
            CREATE TABLE "Warehouse Read"."Range Integers" (id bigint PRIMARY KEY, quantity bigint);
            INSERT INTO "Warehouse Read"."Range Integers" VALUES
                (-9223372036854775808, 11), (9007199254740993, 22), (9223372036854775807, 33);
            CREATE TABLE "Warehouse Read"."Range Text" (id varchar(16) COLLATE "C" PRIMARY KEY, quantity bigint);
            INSERT INTO "Warehouse Read"."Range Text" VALUES
                ('A-private', 1), ('a-private', 2), ('z-private', 3), ('é-private', 4);
        """)
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-adjacent-ranges-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            with self.fresh_daemon(runtime) as restart:
                session = restart()

                def send(method, route, payload=None):
                    status, document = request(session, method, route, payload)
                    self.assertEqual(status, 200, document)
                    return document

                @contextmanager
                def open_rows(route, payload):
                    with open_response(session, "POST", route, payload) as response:
                        yield response

                for namespace, name in [("integer_range_feed", "Range Integers"), ("text_range_feed", "Range Text")]:
                    self.addCleanup(sql, PSQL, f"DROP SCHEMA IF EXISTS {namespace} CASCADE;")
                    self.install({"schema": "Warehouse Read", "table": name, "key": "id", "columns": [
                        {"source": "id", "target": "id"}, {"source": "quantity", "target": "quantity"},
                    ]}, outbox_schema=namespace)
                    manifest = postgres_outbox.prepare_catalog(self.pg, str(uuid4()), name, outbox_schema=namespace)
                    table_id = manifest["tables"][0]["table_id"]
                    manifest_path = root / f"{namespace}.json"
                    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
                    daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", manifest_path)
                    drain(self.pg, send, table_id, mapped=True, outbox_schema=namespace)
                    if namespace == "integer_range_feed":
                        integer_table = table_id
                    else:
                        text_table = table_id

                integer_points = [{"type": "int64", "value": "9007199254740993"}]
                text_points = [{"type": "text", "value": key} for key in ("A-private", "z-private")]

                def audit_int(max_rows=2):
                    return postgres_outbox.audit_adjacent_ranges(
                        self.pg, send, integer_table, outbox_schema="integer_range_feed", split_points=integer_points,
                        max_rows=max_rows, open_rows=open_rows,
                    )

                matched = audit_int()
                self.assertEqual((matched["state"], matched["single_cut"], matched["same_observed_positions"]),
                                 ("ranges_matched", False, True))
                self.assertEqual([entry["postgres_rows"] for entry in matched["ranges"]], ["2", "1"])
                limited = audit_int(max_rows=1)
                self.assertEqual((limited["state"], limited["single_cut"], limited["completed_ranges"]),
                                 ("limit_exceeded", False, 1))
                self.assertEqual([entry["state"] for entry in limited["ranges"]], ["limit_exceeded", "matched"])

                plan = root / "private-split-points.json"
                plan.write_text(json.dumps({"format_version": "1", "split_points": text_points}), encoding="utf-8")
                plan.chmod(0o600)
                output = root / "audit.json"
                cli = [sys.executable, "-B", ROOT / "examples/postgres_outbox.py", "--audit", "--mapped",
                       "--outbox-schema", "text_range_feed", "--table-id", text_table, "--runtime-dir", runtime,
                       "--psql", PSQL, "--audit-split-points", plan, "--audit-max-rows", "2", "--audit-columns"]
                result = subprocess.run(cli + ["--output", output], capture_output=True, text=True, timeout=30)
                self.assertEqual(result.returncode, 0, result.stderr)
                text = json.loads(result.stdout)
                self.assertEqual((text["state"], text["single_cut"], text["same_observed_positions"]),
                                 ("ranges_matched", False, True))
                self.assertEqual([entry["rowvane_rows"] for entry in text["ranges"]], ["1", "2", "1"])
                self.assertEqual(output.read_text(encoding="utf-8"), result.stdout)
                self.assertEqual(output.stat().st_mode & 0o777, 0o600)
                for hidden in ["A-private", "a-private", "z-private", "é-private", "Warehouse Read"]:
                    self.assertNotIn(hidden, result.stdout)

                original_audit = postgres_outbox.audit_outbox
                calls = 0

                def audit_then_move(*args, **kwargs):
                    nonlocal calls
                    report = original_audit(*args, **kwargs)
                    calls += 1
                    if calls == 1:
                        sql(PSQL, 'UPDATE "Warehouse Read"."Range Integers" SET quantity = 44 WHERE id = 9223372036854775807;')
                        drain(self.pg, send, integer_table, mapped=True, outbox_schema="integer_range_feed")
                    return report

                with patch("postgres_outbox.audit_outbox", side_effect=audit_then_move):
                    moved = audit_int()
                self.assertEqual((moved["state"], moved["single_cut"], moved["completed_ranges"]), ("cuts_differ", False, 2))
                self.assertNotIn("whole_table_cut", moved)
                self.assertLess(int(moved["ranges"][0]["rowvane_offset"]), int(moved["ranges"][1]["rowvane_offset"]))

                sql(PSQL, 'UPDATE "Warehouse Read"."Range Integers" SET quantity = 55 WHERE id = 9007199254740993;')
                waiting = audit_int()
                self.assertEqual((waiting["state"], waiting["completed_ranges"], waiting["single_cut"]),
                                 ("delivery_pending", 0, False))
                self.assertTrue(all("rows" not in entry for entry in waiting["ranges"]))
                drain(self.pg, send, integer_table, mapped=True, outbox_schema="integer_range_feed")

                # A repair or trigger-bypassing update can move a mismatch between independently read ranges.
                sql(PSQL, '''BEGIN; SET LOCAL session_replication_role = replica;
                    UPDATE "Warehouse Read"."Range Integers" SET quantity = 99 WHERE id = 9223372036854775807;
                    COMMIT;''')
                reads = 0

                def audit_then_shift(*args, **kwargs):
                    nonlocal reads
                    report = original_audit(*args, **kwargs)
                    reads += 1
                    if reads == 1:
                        sql(PSQL, '''BEGIN; SET LOCAL session_replication_role = replica;
                            UPDATE "Warehouse Read"."Range Integers" SET quantity = 44 WHERE id = 9223372036854775807;
                            UPDATE "Warehouse Read"."Range Integers" SET quantity = 99 WHERE id = -9223372036854775808;
                            COMMIT;''')
                    return report

                with patch("postgres_outbox.audit_outbox", side_effect=audit_then_shift):
                    independent = audit_int()
                self.assertEqual([entry["state"] for entry in independent["ranges"]], ["matched", "matched"])
                self.assertEqual((independent["state"], independent["same_observed_positions"], independent["single_cut"]),
                                 ("ranges_matched", True, False))
                self.assertNotIn("whole_table_cut", independent)

                sql(PSQL, """
                    BEGIN;
                    SET LOCAL session_replication_role = replica;
                    UPDATE "Warehouse Read"."Range Integers" SET quantity = 99
                    WHERE id IN (-9223372036854775808, 9007199254740993, 9223372036854775807);
                    UPDATE "Warehouse Read"."Range Text" SET quantity = 99 WHERE id IN ('A-private', 'é-private');
                    COMMIT;
                """)
                differences = audit_int()
                self.assertEqual((differences["state"], differences["single_cut"], differences["same_observed_positions"]),
                                 ("different", False, True))
                self.assertEqual([entry["rows"]["changed"] for entry in differences["ranges"]], ["2", "1"])
                for hidden in ["-9223372036854775808", "9007199254740993", "9223372036854775807"]:
                    self.assertNotIn(hidden, json.dumps(differences))
                text_differences = subprocess.run(cli, capture_output=True, text=True, timeout=30)
                self.assertEqual(text_differences.returncode, 0, text_differences.stderr)
                text = json.loads(text_differences.stdout)
                self.assertEqual((text["state"], text["single_cut"], text["same_observed_positions"]),
                                 ("different", False, True))
                self.assertEqual([entry["rows"]["changed"] for entry in text["ranges"]], ["1", "0", "1"])
                self.assertEqual([entry["column_differences"] for entry in text["ranges"]], [
                    [{"column": "quantity", "changed_rows": "1"}], [], [{"column": "quantity", "changed_rows": "1"}],
                ])

    def install_uuid_feed(self):
        self.addCleanup(sql, PSQL, 'DROP SCHEMA IF EXISTS uuid_feed CASCADE;')
        sql(PSQL, """
            CREATE TABLE "Warehouse Read"."UUID Items" (
                "Item ID" uuid PRIMARY KEY, "Linked Item" uuid, "Quantity" integer NOT NULL
            );
            INSERT INTO "Warehouse Read"."UUID Items" VALUES
              ('AAAAAAAA-0000-0000-0000-000000000010', 'f0000000-0000-0000-0000-000000000002', 7),
              ('10000000-0000-0000-0000-000000000020', NULL, 2);
        """)
        mapping = {"schema": "Warehouse Read", "table": "UUID Items", "key": "Item ID", "columns": [
            {"source": "Item ID", "target": "item_id"}, {"source": "Linked Item", "target": "linked_item"},
            {"source": "Quantity", "target": "quantity"},
        ]}
        self.install(mapping, outbox_schema="uuid_feed")

    def test_pinned_audit_keeps_the_checked_feed_while_unrelated_rows_keep_changing(self):
        self.install_uuid_feed()
        sql(PSQL, """
            INSERT INTO "Warehouse Read"."UUID Items"
            SELECT ('20000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid, NULL, i
            FROM generate_series(1, 798) AS g(i);
        """)
        table_id = str(uuid4())
        manifest = postgres_outbox.prepare_catalog(
            self.pg, table_id, "Audited inventory", outbox_schema="uuid_feed",
        )
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-pinned-audit-") as directory:
            root = Path(directory)
            path = root / "manifest.json"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            runtime = root / "runtime"
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)

                def send(method, route, payload=None):
                    status, document = request(session, method, route, payload)
                    self.assertEqual(status, 200, document)
                    return document

                drain(self.pg, send, table_id, mapped=True, outbox_schema="uuid_feed")
                other, key, writer = [str(uuid4()) for _ in range(3)]
                send("POST", "/catalog/tables", {"table_id": other, "definition": {
                    "name": "unrelated", "primary_key_column_id": key,
                    "columns": [{"column_id": key, "name": "id", "type": "int64", "nullable": False}],
                }})
                send("POST", "/producers", {"producer_id": writer, "definition": {"label": "unrelated"}})

                def write(number):
                    return send("POST", "/transactions", {
                        "producer_id": writer, "sequence": str(number), "expected_commit": None,
                        "mutations": [{"op": "upsert", "table_id": other,
                                       "row": [{"type": "int64", "value": str(number)}]}],
                    })

                observed = {}
                advances_after = {"/catalog": 1, "/sources": 2}

                def read_under_load(method, route, payload=None):
                    document = send(method, route, payload)
                    if route in advances_after:
                        write(advances_after[route])
                    return document

                @contextmanager
                def open_rows(route, payload):
                    self.assertEqual(route, f"/tables/{table_id}/export-rows")
                    self.assertEqual(payload["source"]["schema_version"], "1")
                    observed["before"] = payload["minimum"]["published_commit"]
                    observed["pin"] = write(3)["published_commit"]
                    with open_response(session, "POST", route, payload) as response:
                        with ThreadPoolExecutor(max_workers=1) as executor:
                            writes = executor.submit(lambda: [write(i) for i in range(4, 15)])
                            yield response
                            observed["last"] = writes.result()[-1]["published_commit"]

                audit = postgres_outbox.audit_outbox(
                    self.pg, read_under_load, table_id, outbox_schema="uuid_feed", max_rows=800, open_rows=open_rows,
                )
                self.assertEqual(audit["state"], "matched")
                self.assertEqual(audit["rows"], {"equal": "800", "changed": "0", "postgres_only": "0", "rowvane_only": "0"})
                self.assertEqual(audit["published_commit"], observed["pin"])
                self.assertLess(int(observed["before"]), int(observed["pin"]))
                self.assertLess(int(observed["pin"]), int(observed["last"]))
                self.assertEqual(send("GET", "/status")["published_commit"], observed["last"])
                def legacy(method, route, payload=None):
                    document = send(method, route, payload)
                    if route == "/status":
                        document["capabilities"].remove("source_bound_table_stream")
                    return document

                def must_not_pin(*_args, **_kwargs):
                    self.fail("The old daemon must use the existing guarded pages")

                fallback = postgres_outbox.audit_outbox(
                    self.pg, legacy, table_id, outbox_schema="uuid_feed", max_rows=800, open_rows=must_not_pin,
                )
                self.assertEqual(fallback["rows"], audit["rows"])

                lower = {"type": "text", "value": "20000000-0000-0000-0000-000000000001"}
                upper = {"type": "text", "value": "20000000-0000-0000-0000-000000000501"}
                range_pin = {}

                @contextmanager
                def open_range(route, payload):
                    self.assertEqual(payload["range"], {"after": lower, "through": upper})
                    self.assertEqual(payload["max_rows"], "500")
                    range_pin["cut"] = write(15)["published_commit"]
                    with open_response(session, "POST", route, payload) as response:
                        yield response

                scoped = postgres_outbox.audit_outbox(
                    self.pg, send, table_id, outbox_schema="uuid_feed", max_rows=500, after=lower,
                    through=upper, open_rows=open_range,
                )
                self.assertEqual(scoped["state"], "matched")
                self.assertEqual(scoped["scope"], "key_range")
                self.assertEqual(scoped["published_commit"], range_pin["cut"])
                self.assertEqual(scoped["rows"], {"equal": "500", "changed": "0", "postgres_only": "0", "rowvane_only": "0"})
                restricted = postgres_outbox.audit_outbox(
                    self.pg, send, table_id, outbox_schema="uuid_feed", max_rows=500, after=lower, through=upper,
                )
                self.assertEqual(restricted["rows"], scoped["rows"])

                plan = root / "group.json"
                plan.write_text(json.dumps({"format_version": "1", "feeds": [
                    {"schema": "uuid_feed", "table_id": table_id, "table_name": "Audited inventory"},
                ]}), encoding="utf-8")
                output = root / "group-audit.json"
                cli = ["postgres_outbox.py", "--audit-group", str(plan), "--runtime-dir", str(runtime),
                       "--psql", PSQL, "--output", str(output)]
                pages = []

                def move_after_first_page(current, method, route, payload, **kwargs):
                    result = request(current, method, route, payload, **kwargs)
                    if route == f"/tables/{table_id}/inspect":
                        pages.append(result[0])
                        if len(pages) == 1:
                            write(16)
                    return result

                with (patch("sys.argv", cli), patch("postgres_outbox.open_response", must_not_pin),
                      patch("postgres_outbox.request", move_after_first_page), redirect_stdout(StringIO()) as stdout):
                    with self.assertRaises(postgres_outbox.OutboxCutMoved):
                        postgres_outbox.main()
                self.assertEqual(pages, [200, 409])
                self.assertEqual(stdout.getvalue(), "")
                self.assertFalse(output.exists())

    def test_audit_caught_up_uuid_feed_compares_every_row_without_disclosing_values(self):
        self.install_uuid_feed()
        sql(PSQL, """
            INSERT INTO "Warehouse Read"."UUID Items"
            SELECT ('20000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid, NULL, i
            FROM generate_series(1, 25) AS g(i);
        """)
        manifest = postgres_outbox.prepare_catalog(self.pg, str(uuid4()), "Audited inventory", outbox_schema="uuid_feed")
        table_id = manifest["tables"][0]["table_id"]
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-feed-audit-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            path = root / "manifest.json"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)

                def send(method, route, payload=None):
                    status, document = request(session, method, route, payload)
                    self.assertEqual(status, 200, document)
                    return document

                drain(self.pg, send, table_id, mapped=True, outbox_schema="uuid_feed")
                requests = []

                def trace(method, route, payload=None):
                    requests.append((method, route, payload))
                    return send(method, route, payload)

                def audit(max_rows=100):
                    return postgres_outbox.audit_outbox(
                        self.pg, trace, table_id, outbox_schema="uuid_feed", max_rows=max_rows,
                    )

                before = send("GET", "/status")["published_commit"]
                matched = audit()
                self.assertEqual(matched["state"], "matched")
                self.assertEqual(matched["postgres_rows"], "27")
                self.assertEqual(matched["rowvane_rows"], "27")
                self.assertEqual(matched["rows"], {"equal": "27", "changed": "0", "postgres_only": "0", "rowvane_only": "0"})
                self.assertEqual(send("GET", "/status")["published_commit"], before)
                self.assertEqual(len([route for method, route, _ in requests if method == "POST"]), 2)
                self.assertTrue(all(method == "GET" or route == f"/tables/{table_id}/inspect"
                                    for method, route, _ in requests))
                self.assertEqual(audit(max_rows=20)["state"], "limit_exceeded")
                lower = {"type": "text", "value": "20000000-0000-0000-0000-000000000025"}
                upper = {"type": "text", "value": "aaaaaaaa-0000-0000-0000-000000000010"}
                narrowed = postgres_outbox.audit_outbox(
                    self.pg, trace, table_id, outbox_schema="uuid_feed", max_rows=1, after=lower, through=upper,
                )
                self.assertEqual((narrowed["state"], narrowed["scope"], narrowed["rowvane_rows"]),
                                 ("matched", "key_range", "1"))
                self.assertNotIn(upper["value"], json.dumps(narrowed))
                empty = postgres_outbox.audit_outbox(
                    self.pg, trace, table_id, outbox_schema="uuid_feed", max_rows=1, after=upper, through=upper,
                )
                self.assertEqual((empty["state"], empty["rowvane_rows"]), ("matched", "0"))
                requests.clear()
                crossing = postgres_outbox.audit_outbox(
                    self.pg, trace, table_id, outbox_schema="uuid_feed", max_rows=21,
                    after={"type": "text", "value": "20000000-0000-0000-0000-000000000004"},
                    through=lower,
                )
                self.assertEqual(crossing["rows"], {
                    "equal": "21", "changed": "0", "postgres_only": "0", "rowvane_only": "0",
                })
                pages = [payload["query"]["after"]["value"] for method, _, payload in requests if method == "POST"]
                self.assertEqual(pages, [
                    "20000000-0000-0000-0000-000000000004",
                    "20000000-0000-0000-0000-000000000024",
                ])
                with self.assertRaisesRegex(ValueError, "mapped INT64 or TEXT primary key"):
                    postgres_outbox.audit_outbox(
                        self.pg, trace, table_id, outbox_schema="uuid_feed",
                        after={"type": "text", "value": "NOT-A-UUID"},
                    )
                with patch("postgres_outbox.MAX_AUDIT_ROW_BYTES", 128):
                    self.assertEqual(audit()["state"], "limit_exceeded")
                with patch("postgres_outbox.MAX_AUDIT_RECEIPT_BYTES", 8):
                    with self.assertRaisesRegex(RuntimeError, "receipt evidence exceeds"):
                        audit()

                sql(PSQL, """
                    BEGIN;
                    SET LOCAL session_replication_role = replica;
                    UPDATE "Warehouse Read"."UUID Items" SET "Quantity" = 784739929
                    WHERE "Item ID" = 'aaaaaaaa-0000-0000-0000-000000000010';
                    COMMIT;
                """)
                different = audit()
                self.assertEqual(different["state"], "different")
                self.assertEqual(different["postgres_rows"], different["rowvane_rows"])
                self.assertEqual(different["rows"], {"equal": "26", "changed": "1", "postgres_only": "0", "rowvane_only": "0"})
                self.assertNotIn("column_differences", different)
                output = root / "column-audit.json"
                detailed = subprocess.run([
                    sys.executable, "-B", str(ROOT / "examples/postgres_outbox.py"), "--audit", "--mapped",
                    "--outbox-schema", "uuid_feed", "--table-id", table_id, "--runtime-dir", str(runtime),
                    "--psql", PSQL, "--audit-columns", "--output", str(output),
                ], text=True, capture_output=True, timeout=20)
                self.assertEqual(detailed.returncode, 0, detailed.stderr)
                metrics = json.loads(detailed.stdout)
                self.assertEqual(metrics["column_differences"], [{"column": "quantity", "changed_rows": "1"}])
                self.assertEqual(metrics["rows"], different["rows"])
                self.assertEqual(metrics["published_commit"], different["published_commit"])
                self.assertEqual(output.read_text(encoding="utf-8"), detailed.stdout)
                for hidden in ["784739929", "aaaaaaaa-0000-0000-0000-000000000010", "Warehouse Read"]:
                    self.assertNotIn(hidden, json.dumps(different))
                    self.assertNotIn(hidden, detailed.stdout)
                sql(PSQL, """
                    BEGIN;
                    SET LOCAL session_replication_role = replica;
                    DELETE FROM "Warehouse Read"."UUID Items" WHERE "Item ID" = '10000000-0000-0000-0000-000000000020';
                    INSERT INTO "Warehouse Read"."UUID Items" VALUES ('f1000000-0000-0000-0000-000000000021', NULL, 91);
                    COMMIT;
                """)
                locations = audit()["rows"]
                self.assertEqual(locations, {"equal": "25", "changed": "1", "postgres_only": "1", "rowvane_only": "1"})
                sql(PSQL, """
                    BEGIN;
                    SET LOCAL session_replication_role = replica;
                    DELETE FROM "Warehouse Read"."UUID Items" WHERE "Item ID" = 'f1000000-0000-0000-0000-000000000021';
                    INSERT INTO "Warehouse Read"."UUID Items" VALUES ('10000000-0000-0000-0000-000000000020', NULL, 2);
                    COMMIT;
                """)

                sql(PSQL, """
                    UPDATE "Warehouse Read"."UUID Items" SET "Quantity" = 8
                    WHERE "Item ID" = 'aaaaaaaa-0000-0000-0000-000000000010';
                """)
                requests.clear()
                self.assertEqual(audit()["state"], "delivery_pending")
                self.assertTrue(all(method == "GET" for method, _, _ in requests))
                drain(self.pg, send, table_id, mapped=True, outbox_schema="uuid_feed")
                self.assertEqual(audit()["state"], "matched")

                def move_cut(method, route, payload=None):
                    if route.endswith("/inspect") and payload["query"]["after"] is not None:
                        send("POST", "/producers", {
                            "producer_id": str(uuid4()), "definition": {"label": "Audit paging fixture"},
                        })
                        code, document = request(session, method, route, payload)
                        self.assertEqual(code, 409)
                        self.assertEqual(document["error"]["code"], "TABLE_CUT_CHANGED")
                        raise postgres_outbox.OutboxCutMoved("RowVane moved during the mapped audit")
                    return send(method, route, payload)

                with self.assertRaises(postgres_outbox.OutboxCutMoved):
                    postgres_outbox.audit_outbox(self.pg, move_cut, table_id, outbox_schema="uuid_feed")

                cli = [
                    sys.executable, "-B", str(ROOT / "examples/postgres_outbox.py"),
                    "--runtime-dir", str(runtime), "--psql", PSQL,
                    "--table-id", table_id, "--mapped", "--outbox-schema", "uuid_feed", "--audit",
                ]
                result = subprocess.run(cli, capture_output=True, text=True, timeout=20, check=True)
                self.assertEqual(json.loads(result.stdout)["state"], "matched")
                self.assertEqual(result.stderr, "")
                report_path = root / "single-audit.json"
                saved = subprocess.run(cli + ["--output", str(report_path)], capture_output=True, text=True,
                                       timeout=20, check=True)
                self.assertEqual(report_path.read_text(encoding="utf-8"), saved.stdout)
                self.assertEqual(report_path.stat().st_mode & 0o777, 0o600)
                self.assertEqual(json.loads(saved.stdout), json.loads(result.stdout))
                limited = subprocess.run(cli + ["--audit-max-rows", "1"], capture_output=True, text=True,
                                         timeout=20, check=True)
                self.assertEqual(json.loads(limited.stdout)["state"], "limit_exceeded")
                after_file, through_file = root / "audit-lower.json", root / "audit-upper.json"
                after_file.write_text(json.dumps(lower), encoding="utf-8")
                through_file.write_text(json.dumps(upper), encoding="utf-8")
                bounded = subprocess.run(cli + ["--audit-max-rows", "1", "--audit-after-key", str(after_file),
                                         "--audit-through-key", str(through_file)],
                                         capture_output=True, text=True, timeout=20, check=True)
                self.assertEqual(json.loads(bounded.stdout)["rows"]["equal"], "1")
                self.assertNotIn(upper["value"], bounded.stdout)
                arguments, statement = root / "audit-arguments.txt", root / "audit-stdin.sql"
                psql = root / "audit-capture-psql"
                psql.write_text("#!/bin/sh\numask 077\n"
                                f"printf '%s\\n' \"$@\" >> {quote(str(arguments))}\n"
                                f"tee -a {quote(str(statement))} | {quote(PSQL)} \"$@\"\n")
                psql.chmod(0o700)
                private = [str(psql) if argument == PSQL else argument for argument in cli]
                result = subprocess.run(private + ["--audit-after-key", str(after_file), "--audit-through-key", str(through_file)],
                                        capture_output=True, text=True, timeout=20, check=True)
                self.assertEqual(json.loads(result.stdout)["rows"]["equal"], "1")
                encoded_key = json.dumps(upper, ensure_ascii=True).encode("ascii").hex()
                self.assertIn(encoded_key, statement.read_text())
                self.assertNotIn(encoded_key, arguments.read_text())
                self.assertNotIn(upper["value"], arguments.read_text())
                self.assertNotIn("--command", arguments.read_text())
                incompatible = subprocess.run(cli + ["--prune-confirmed"], capture_output=True, text=True, timeout=20)
                self.assertEqual(incompatible.returncode, 2)
                self.assertEqual(incompatible.stdout, "")
                self.assertIn("--audit needs one named mapped feed", incompatible.stderr)

    def test_audit_named_integer_and_utf8_feeds_with_an_audit_only_role(self):
        for namespace in ("signed_audit_feed", "text_audit_feed"):
            self.addCleanup(sql, PSQL, f"DROP SCHEMA IF EXISTS {namespace} CASCADE;")
        self.addCleanup(sql, PSQL, "DROP OWNED BY rowvane_audit_reader; DROP ROLE rowvane_audit_reader;")
        sql(PSQL, """
            CREATE ROLE rowvane_audit_reader NOLOGIN;
            CREATE TABLE "Warehouse Read"."Signed Audit" (
                "ID" bigint PRIMARY KEY, "Exact Cost" numeric(21,4), "Seen At" timestamptz, "Flag" boolean
            );
            INSERT INTO "Warehouse Read"."Signed Audit" VALUES
                (-9223372036854775808, -9007199254740993.0001, '1969-12-31 23:59:59.999999+00', NULL),
                (9223372036854775807, NULL, NULL, false);
            CREATE TABLE "Warehouse Read"."Text Audit" (
                "ID" varchar(16) COLLATE "C" PRIMARY KEY, "Line ""note"" count" varchar(16), "Exact Cost" numeric(21,4)
            );
            INSERT INTO "Warehouse Read"."Text Audit" VALUES
                ('éclair', 'stock', -9.0001), ('zebra', NULL, NULL), ('''quote', E'line\nline', 42.0000);
            GRANT USAGE ON SCHEMA "Warehouse Read" TO rowvane_audit_reader;
            GRANT SELECT ("ID", "Exact Cost", "Seen At", "Flag") ON "Warehouse Read"."Signed Audit" TO rowvane_audit_reader;
            GRANT SELECT ("ID", "Line ""note"" count", "Exact Cost") ON "Warehouse Read"."Text Audit" TO rowvane_audit_reader;
        """)
        specifications = [
            ("signed_audit_feed", "Signed Audit", [("Exact Cost", "cost"), ("Seen At", "seen_at"), ("Flag", "flag")], 2),
            ("text_audit_feed", "Text Audit", [('Line "note" count', "note"), ("Exact Cost", "cost")], 3),
        ]
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-audit-role-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                targets = []

                def send(method, route, payload=None):
                    status, outcome = request(session, method, route, payload)
                    self.assertEqual(status, 200, outcome)
                    return outcome

                for namespace, name, attributes, count in specifications:
                    self.install({"schema": "Warehouse Read", "table": name, "key": "ID", "columns": [
                        {"source": previous, "target": projected} for previous, projected in [("ID", "id"), *attributes]
                    ]}, outbox_schema=namespace)
                    sql(PSQL, f"""
                        GRANT USAGE ON SCHEMA {namespace} TO rowvane_audit_reader;
                        GRANT SELECT ON {namespace}.feed, {namespace}.consumer, {namespace}.change_log TO rowvane_audit_reader;
                        GRANT SELECT (singleton, specification) ON {namespace}.capture_mapping TO rowvane_audit_reader;
                        GRANT EXECUTE ON FUNCTION {namespace}.checked_projection(boolean),
                            {namespace}.timestamp_micros(timestamptz), {namespace}.fixed_decimal_text(numeric) TO rowvane_audit_reader;
                    """)
                    table = str(uuid4())
                    manifest = postgres_outbox.prepare_catalog(self.pg, table, name, outbox_schema=namespace)
                    path = root / f"{namespace}.json"
                    path.write_text(json.dumps(manifest), encoding="utf-8")
                    daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                    drain(self.pg, send, table, mapped=True, outbox_schema=namespace)
                    targets.append({"schema": namespace, "table_id": table, "table_name": name})
                    readonly = lambda query: self.pg("SET ROLE rowvane_audit_reader; " + query)
                    report = postgres_outbox.audit_outbox(readonly, send, table, outbox_schema=namespace)
                    self.assertEqual(report["state"], "matched")
                    self.assertEqual(report["rowvane_rows"], str(count))
                    privileges = readonly(f"SELECT to_json(has_table_privilege('{namespace}.consumer', 'UPDATE'));")
                    self.assertFalse(privileges)
                    if namespace == "signed_audit_feed":
                        key = {"type": "int64", "value": "-9223372036854775808"}
                        last = {"type": "int64", "value": "9223372036854775807"}
                    else:
                        key = {"type": "text", "value": "'quote"}
                        last = {"type": "text", "value": "zebra"}
                    window = postgres_outbox.audit_outbox(
                        readonly, send, table, outbox_schema=namespace, max_rows=1, after=key, through=last,
                    )
                    self.assertEqual(window["state"], "matched")
                    self.assertEqual(window["rows"]["equal"], "1")
                    self.assertNotIn(key["value"], json.dumps(window))
                    self.assertNotIn(last["value"], json.dumps(window))

                requests = []

                def traced(method, route, payload=None):
                    requests.append((method, route, payload))
                    return send(method, route, payload)

                group = postgres_outbox.audit_group(readonly, traced, targets, max_rows=5)
                self.assertEqual(group["state"], "matched")
                self.assertEqual([feed["rowvane_rows"] for feed in group["feeds"]], ["2", "3"])
                self.assertEqual([feed["published_commit"] for feed in group["feeds"]], [group["published_commit"]] * 2)
                self.assertEqual(postgres_outbox.audit_group(readonly, traced, targets, max_rows=4)["state"], "limit_exceeded")
                with patch("postgres_outbox.MAX_AUDIT_ROWVANE_BYTES", 40):
                    self.assertEqual(postgres_outbox.audit_group(readonly, traced, targets)["state"], "limit_exceeded")

                sql(PSQL, """
                    UPDATE "Warehouse Read"."Text Audit" SET "Exact Cost" = 41.0000 WHERE "ID" = chr(39) || 'quote';
                """)
                requests.clear()
                waiting = postgres_outbox.audit_group(readonly, traced, targets)
                self.assertEqual(waiting["state"], "delivery_pending")
                self.assertEqual([feed["state"] for feed in waiting["feeds"]], ["matched", "delivery_pending"])
                self.assertEqual([route for method, route, _ in requests if method == "POST"],
                                 [f"/tables/{targets[0]['table_id']}/inspect"])
                plan = root / "audit-feeds.json"
                plan.write_text(json.dumps({"format_version": "1", "feeds": targets}), encoding="utf-8")
                cli_base = [sys.executable, "-B", str(ROOT / "examples/postgres_outbox.py"),
                            "--runtime-dir", str(runtime), "--psql", PSQL, "--audit-group", str(plan)]
                timeout_path = root / "expired-audit.json"
                expired = subprocess.run(cli_base + ["--audit-wait", "1", "--output", str(timeout_path)],
                                         capture_output=True, text=True, timeout=20)
                self.assertNotEqual(expired.returncode, 0)
                self.assertIn("The mapped audit did not reach a checked delivery cut", expired.stderr)
                self.assertEqual(expired.stdout, "")
                self.assertFalse(timeout_path.exists())
                waited = root / "waited-audit.json"
                with subprocess.Popen(cli_base + ["--audit-wait", "10", "--output", str(waited)],
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
                    try:
                        time.sleep(0.3)
                        self.assertIsNone(process.poll())
                        self.assertFalse(waited.exists())
                        drain(self.pg, send, targets[1]["table_id"], mapped=True, outbox_schema=targets[1]["schema"])
                        stdout, stderr = process.communicate(timeout=15)
                        self.assertEqual(process.returncode, 0, stderr)
                        self.assertEqual(json.loads(stdout)["state"], "matched")
                        self.assertEqual(waited.read_text(encoding="utf-8"), stdout)
                    finally:
                        if process.poll() is None:
                            process.kill()
                self.assertEqual(postgres_outbox.audit_group(readonly, traced, targets)["state"], "matched")
                sql(PSQL, """
                    BEGIN;
                    SET LOCAL session_replication_role = replica;
                    UPDATE "Warehouse Read"."Text Audit" SET "Exact Cost" = 717717.0001 WHERE "ID" = 'zebra';
                    COMMIT;
                """)
                mixed = postgres_outbox.audit_group(readonly, traced, targets)
                self.assertEqual(mixed["state"], "different")
                self.assertEqual([feed["state"] for feed in mixed["feeds"]], ["matched", "different"])
                self.assertEqual(mixed["feeds"][1]["rows"]["changed"], "1")
                self.assertNotIn("717717", json.dumps(mixed))

                output = root / "verified-audit.json"
                cli = cli_base + ["--output", str(output)]
                run = subprocess.run(cli, capture_output=True, text=True, timeout=20, check=True)
                self.assertEqual(json.loads(run.stdout), mixed)
                self.assertEqual(output.read_text(encoding="utf-8"), run.stdout)
                self.assertEqual(output.stat().st_mode & 0o777, 0o600)
                old_bytes = output.read_bytes()
                exists = subprocess.run(cli, capture_output=True, text=True, timeout=20)
                self.assertNotEqual(exists.returncode, 0)
                self.assertEqual(output.read_bytes(), old_bytes)
                wrong = root / "changed-binding-plan.json"
                wrong.write_text(json.dumps({"format_version": "1", "feeds": [
                    targets[0], {**targets[1], "table_name": "A different saved table"},
                ]}), encoding="utf-8")
                refused_output = root / "refused-audit.json"
                bad = subprocess.run([arg if arg not in (str(plan), str(output)) else
                                      str(wrong) if arg == str(plan) else str(refused_output) for arg in cli],
                                     capture_output=True, text=True, timeout=20)
                self.assertNotEqual(bad.returncode, 0)
                self.assertEqual(bad.stdout, "")
                self.assertFalse(refused_output.exists())

                cut_moved_output = root / "moved-cut-audit.json"
                observed_pages = []

                def move_later_peer(wire_session, method, route, payload=None, **limits):
                    if method == "POST" and route.endswith("/inspect"):
                        observed_pages.append(route)
                        if route == f"/tables/{targets[1]['table_id']}/inspect":
                            send("POST", "/producers", {"producer_id": str(uuid4()),
                                 "definition": {"label": "Two-feed audit cut fixture"}})
                    return request(wire_session, method, route, payload, **limits)

                output_buffer = StringIO()
                with (patch.object(sys, "argv", ["postgres_outbox.py", *cli_base[3:],
                                                 "--output", str(cut_moved_output)]),
                      patch("postgres_outbox.request", side_effect=move_later_peer),
                      redirect_stdout(output_buffer),
                      self.assertRaisesRegex(postgres_outbox.OutboxCutMoved, "rerun the entire audit")):
                    postgres_outbox.main()
                self.assertEqual(observed_pages, [f"/tables/{target['table_id']}/inspect" for target in targets])
                self.assertEqual(output_buffer.getvalue(), "")
                self.assertFalse(cut_moved_output.exists())

    def test_audit_counts_utf8_bytes_for_mapped_latin1_identifiers_and_values(self):
        database = "rowvane_audit_latin1"
        sql(PSQL, f"CREATE DATABASE {database} ENCODING 'LATIN1' TEMPLATE template0 LC_COLLATE 'C' LC_CTYPE 'C';")
        self.addCleanup(sql, PSQL, f"DROP DATABASE {database};")
        table_name = "é" * 40
        label = "é" * 16
        mapping = {"schema": "public", "table": table_name, "key": "id", "columns": [
            {"source": "id", "target": "id"}, {"source": "label", "target": "label"},
        ]}
        with tempfile.TemporaryDirectory(prefix="rowvane-latin1-audit-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            wrapper = root / "latin1-psql"
            wrapper.write_text("#!/bin/sh\nexport PGCLIENTENCODING=UTF8\n"
                               'export PGOPTIONS="${PGOPTIONS:-} -c client_encoding=UTF8"\n'
                               f"exec {quote(PSQL)} --dbname={database} \"$@\"\n")
            wrapper.chmod(0o700)
            sql(str(wrapper), f"""
                CREATE TABLE "{table_name}" (id integer PRIMARY KEY, label varchar(16));
                INSERT INTO "{table_name}" VALUES (1, '{label}');
            """)
            self.install(mapping, outbox_schema="latin_feed", psql=str(wrapper))
            pg = lambda query: postgres_outbox.postgres_query(str(wrapper), query, audit=True)
            table_id = str(uuid4())
            manifest = postgres_outbox.prepare_catalog(pg, table_id, "Latin-1 audit", outbox_schema="latin_feed")
            manifest_path = root / "manifest.json"
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", manifest_path)

                def send(method, route, payload=None):
                    code, document = request(session, method, route, payload)
                    self.assertEqual(code, 200, document)
                    return document

                drain(pg, send, table_id, mapped=True, outbox_schema="latin_feed")
                self.assertEqual(postgres_outbox.audit_outbox(pg, send, table_id, outbox_schema="latin_feed")["state"], "matched")
                latin1_bytes = len(json.dumps({"id": 1, "image": {"id": 1, "label": label}},
                                              ensure_ascii=False).encode("latin1")) + 2
                with patch("postgres_outbox.MAX_AUDIT_ROW_BYTES", latin1_bytes):
                    report = postgres_outbox.audit_outbox(pg, send, table_id, outbox_schema="latin_feed")
                self.assertEqual(report["state"], "limit_exceeded")
                self.assertNotIn(label, json.dumps(report, ensure_ascii=False))

    def test_named_uuid_capture_bootstraps_exact_native_keys_and_nullable_values(self):
        self.install_uuid_feed()
        self.assertEqual(self.pg("SELECT to_json(pg_typeof(id)::text) FROM uuid_feed.change_log LIMIT 1"), "uuid")
        self.assertEqual(self.pg("SELECT uuid_feed.checked_projection()"), [
            {"name": "item_id", "type": "text", "nullable": False, "encoding": "uuid"},
            {"name": "linked_item", "type": "text", "nullable": True, "encoding": "uuid"},
            {"name": "quantity", "type": "int64", "nullable": False},
        ])
        self.assertEqual(self.pg("SELECT json_agg(id ORDER BY id) FROM uuid_feed.change_log"), [
            "10000000-0000-0000-0000-000000000020", "aaaaaaaa-0000-0000-0000-000000000010",
        ])
        manifest = postgres_outbox.prepare_catalog(self.pg, str(uuid4()), "Inventory UUIDs", outbox_schema="uuid_feed")
        self.assertEqual([column["type"] for column in manifest["tables"][0]["definition"]["columns"]],
                         ["text", "text", "int64"])
        table_id = manifest["tables"][0]["table_id"]
        source_id = manifest["sources"][0]["source_id"]
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        selector = {"mapped": True, "outbox_schema": "uuid_feed"}
        with tempfile.TemporaryDirectory(prefix="rowvane-uuid-capture-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            path = root / "manifest.json"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)

                def send(method, route, payload=None):
                    code, document = request(session, method, route, payload)
                    self.assertEqual(code, 200, document)
                    return document

                def live_rows():
                    status = send("GET", "/status")
                    cut = {key: status[key] for key in ("instance_id", "run_id", "published_commit")}
                    observed = send("POST", f"/tables/{table_id}/inspect", {"expected": cut, "query": {"kind": "preview"}})
                    return [[cell["value"] for cell in row] for row in observed["rows"]]

                lower = "10000000-0000-0000-0000-000000000020"
                upper = "aaaaaaaa-0000-0000-0000-000000000010"
                linked = "f0000000-0000-0000-0000-000000000002"
                self.assertEqual(drain(self.pg, send, table_id, **selector)["confirmed_position"], "1")
                self.assertEqual(live_rows(), [[lower, None, "2"], [upper, linked, "7"]])
                sql(PSQL, f"""
                    BEGIN;
                    UPDATE "Warehouse Read"."UUID Items" SET "Linked Item" = '{linked}', "Quantity" = 9 WHERE "Item ID" = '{lower}';
                    DELETE FROM "Warehouse Read"."UUID Items" WHERE "Item ID" = '{upper}';
                    COMMIT;
                """)

                def drop_after_commit(method, route, payload=None):
                    outcome = send(method, route, payload)
                    if method == "POST" and route == "/source-batches" and payload["offset"] == "2":
                        self.assertEqual(outcome["receipt"]["outcomes"], ["applied", "applied"])
                        raise ConnectionError("lost UUID correction reply")
                    return outcome

                with self.assertRaisesRegex(ConnectionError, "lost UUID correction reply"):
                    drain(self.pg, drop_after_commit, table_id, **selector)
                pending = postgres_outbox.inspect_outbox(self.pg, send, table_id, **selector)
                self.assertEqual((pending["state"], pending["confirmed_position"], pending["rowvane_offset"],
                                  pending["receipt_verified"]), ("one_ahead", "1", "2", True))
                self.assertEqual(live_rows(), [[lower, linked, "9"]])
                committed = send("GET", f"/sources/{source_id}/partitions/0")["latest_receipt"]["commit"]
                session = restart()
                self.assertEqual(drain(self.pg, send, table_id, **selector)["confirmed_position"], "2")
                self.assertEqual(send("GET", f"/sources/{source_id}/partitions/0")["latest_receipt"]["commit"], committed)

                sql(PSQL, f"""INSERT INTO "Warehouse Read"."UUID Items" VALUES ('{upper.upper()}', NULL, 11);""")
                self.assertEqual(drain(self.pg, send, table_id, **selector)["confirmed_position"], "3")
                self.assertEqual(live_rows(), [[lower, linked, "9"], [upper, None, "11"]])
                check = postgres_outbox.inspect_outbox(self.pg, send, table_id, **selector)
                self.assertEqual((check["state"], check["rowvane_offset"], check["receipt_verified"]), ("caught_up", "3", True))

    def test_named_uuid_capture_fits_a_thousand_rows_at_the_mixed_text_budget(self):
        self.addCleanup(sql, PSQL, 'DROP SCHEMA IF EXISTS uuid_feed CASCADE;')
        sql(PSQL, """
            CREATE TABLE "Warehouse Read"."Wide UUID Items" (
                item_id uuid PRIMARY KEY, linked_id uuid, label varchar(27) NOT NULL,
                balance numeric(28,9) NOT NULL, checked_at timestamptz NOT NULL,
                on_hand bigint NOT NULL, reserved bigint, active boolean NOT NULL
            );
        """)
        mapping = {"schema": "Warehouse Read", "table": "Wide UUID Items", "key": "item_id", "columns": [
            {"source": column, "target": column} for column in
            ("item_id", "linked_id", "label", "balance", "checked_at", "on_hand", "reserved", "active")
        ]}
        self.install(mapping, outbox_schema="uuid_feed", error="combined UUID and VARCHAR wire budget")
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('uuid_feed') IS NULL)"))
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Wide UUID Items" ALTER COLUMN label TYPE varchar(26);
            INSERT INTO "Warehouse Read"."Wide UUID Items"
            SELECT md5(n::text)::uuid, md5((n+1000)::text)::uuid, repeat('📦', 26),
                   -9999999999999999999.999999999, TIMESTAMPTZ '2023-11-14 22:13:20.123456+00',
                   -9223372036854775808, 9223372036854775807, true
            FROM generate_series(1, 1000) AS n;
        """)
        self.install(mapping, outbox_schema="uuid_feed")
        self.assertEqual(self.pg("SELECT to_json(count(*)) FROM uuid_feed.change_log WHERE position = 1"), 1000)
        table_id = str(uuid4())
        settings = {"mapped": True, "outbox_schema": "uuid_feed"}
        manifest = postgres_outbox.prepare_catalog(self.pg, table_id, "Wide UUID inventory", outbox_schema="uuid_feed")
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-wide-uuid-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            path = root / "manifest.json"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)

                def send(method, route, payload=None):
                    code, document = request(session, method, route, payload)
                    self.assertEqual(code, 200, document)
                    return document

                limits = send("GET", "/status")["limits"]
                measured = []

                def capture_size(method, route, payload=None):
                    if method == "POST" and route == "/source-batches":
                        self.assertEqual(len(payload["events"]), 1000)
                        row = payload["events"][0]["change"]["row"]
                        self.assertEqual(len(row[2]["value"]), 26)
                        self.assertEqual(row[3]["value"], "-9999999999999999999.999999999")
                        self.assertEqual(row[4]["value"], "1700000000123456")
                        measured.append(len(json.dumps(payload)))
                    response = send(method, route, payload)
                    if method == "POST" and route == "/source-batches":
                        self.assertEqual(len(response["receipt"]["outcomes"]), 1000)
                    return response

                self.assertEqual(drain(self.pg, capture_size, table_id, **settings)["confirmed_position"], "1")
                self.assertEqual(len(measured), 1)
                self.assertLessEqual(measured[0], limits["request_bytes"])
                current = send("GET", "/status")
                cut = {key: current[key] for key in ("instance_id", "run_id", "published_commit")}
                observed = send("POST", f"/tables/{table_id}/inspect", {"expected": cut, "query": {"kind": "preview"}})
                self.assertEqual(observed["total_rows"], "1000")

    def test_uuid_capture_checks_native_source_types_and_live_log_identity(self):
        self.addCleanup(sql, PSQL, 'DROP SCHEMA IF EXISTS uuid_feed CASCADE;')
        sql(PSQL, """
            CREATE DOMAIN "Warehouse Read"."Domain UUID" AS uuid;
            CREATE TABLE "Warehouse Read"."UUID Drift" (
                id uuid PRIMARY KEY, linked "Warehouse Read"."Domain UUID"
            );
            INSERT INTO "Warehouse Read"."UUID Drift" VALUES ('00000000-0000-0000-0000-000000000001', NULL);
        """)
        mapping = {"schema": "Warehouse Read", "table": "UUID Drift", "key": "id",
                   "columns": [{"source": name, "target": name} for name in ("id", "linked")]}
        self.install(mapping, outbox_schema="uuid_feed", error="native UUID columns")
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('uuid_feed') IS NULL)"))
        sql(PSQL, 'ALTER TABLE "Warehouse Read"."UUID Drift" ALTER COLUMN linked TYPE uuid;')
        self.install(mapping, error="UUID capture requires a custom outbox_schema")
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))

        self.install(mapping, outbox_schema="uuid_feed")
        self.assertEqual(self.pg("""
            SELECT to_json(op.opcname) FROM pg_index i JOIN pg_opclass op ON op.oid = i.indclass[1]
            WHERE i.indrelid = 'uuid_feed.change_log'::regclass AND i.indisprimary
        """), "uuid_ops")
        self.assertEqual(self.pg("SELECT to_json(position) FROM uuid_feed.feed"), 1)
        sql(PSQL, """
            ALTER TABLE uuid_feed.change_log ADD COLUMN sentinel bigint NOT NULL DEFAULT 0;
            ALTER TABLE uuid_feed.change_log DROP CONSTRAINT change_log_pkey;
            ALTER TABLE uuid_feed.change_log ADD CONSTRAINT change_log_pkey PRIMARY KEY (sentinel, id);
        """)
        partial = subprocess.run([PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--command", """
            BEGIN;
            UPDATE "Warehouse Read"."UUID Drift" SET linked = '00000000-0000-0000-0000-000000000002';
            INSERT INTO "Warehouse Read"."UUID Drift" VALUES ('00000000-0000-0000-0000-000000000003', NULL);
            COMMIT;
        """], text=True, capture_output=True, timeout=15)
        self.assertNotEqual(partial.returncode, 0, "a mis-keyed outbox accepted a partial correction")
        self.assertIn("RowVane UUID outbox key type or ordering changed", partial.stderr)
        self.assertEqual(self.pg("SELECT to_json(position) FROM uuid_feed.feed"), 1)
        self.assertTrue(self.pg('SELECT to_json(count(*) = 1 AND bool_and(linked IS NULL)) FROM "Warehouse Read"."UUID Drift"'))
        sql(PSQL, """
            ALTER TABLE uuid_feed.change_log DROP CONSTRAINT change_log_pkey;
            ALTER TABLE uuid_feed.change_log DROP COLUMN sentinel;
            ALTER TABLE uuid_feed.change_log ADD CONSTRAINT change_log_pkey PRIMARY KEY (position, id);
        """)
        sql(PSQL, 'ALTER TABLE uuid_feed.change_log ALTER COLUMN id TYPE text COLLATE "C" USING id::text;')

        for statement in (
            "SELECT uuid_feed.checked_projection();",
            """UPDATE "Warehouse Read"."UUID Drift" SET linked = '00000000-0000-0000-0000-000000000002';""",
        ):
            rejected = subprocess.run([PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--command", statement],
                                      text=True, capture_output=True, timeout=15)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn("RowVane UUID outbox key type or ordering changed", rejected.stderr)
        self.assertEqual(self.pg("SELECT to_json(position) FROM uuid_feed.feed"), 1)
        self.assertTrue(self.pg('SELECT to_json(linked IS NULL) FROM "Warehouse Read"."UUID Drift"'))

    def install_named_feeds(self):
        self.assertTrue(self.pg("""
            SELECT to_json(to_regnamespace('inventory_feed') IS NULL
                AND to_regnamespace('supplier_feed') IS NULL)
        """))
        self.addCleanup(sql, PSQL, """
            DROP SCHEMA IF EXISTS inventory_feed CASCADE;
            DROP SCHEMA IF EXISTS supplier_feed CASCADE;
        """)
        sql(PSQL, """
            CREATE TABLE "Warehouse Read"."Vendor Items" (LIKE "Warehouse Read"."Stock Items" INCLUDING ALL);
            INSERT INTO "Warehouse Read"."Vendor Items" VALUES (-3, 12, 800, 'separate feed');
        """)
        self.install(outbox_schema="inventory_feed")
        self.install({**MAPPING, "table": "Vendor Items"}, outbox_schema="supplier_feed")

    def test_grouped_named_catalog_and_inspection_share_feed_bindings_and_a_cut(self):
        self.install_uuid_feed()
        self.addCleanup(sql, PSQL, 'DROP SCHEMA IF EXISTS inventory_feed CASCADE;')
        self.install(outbox_schema="inventory_feed")
        targets = [
            {"schema": "uuid_feed", "table_id": str(uuid4()), "table_name": "UUID inventory"},
            {"schema": "inventory_feed", "table_id": str(uuid4()), "table_name": "Integer inventory"},
        ]
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-grouped-feeds-") as directory:
            root = Path(directory)
            plan = root / "feed targets.json"
            runtime = root / "runtime"
            catalog_path = root / "combined catalog.json"
            requirements_path = root / "required positions.json"
            plan.write_text(json.dumps({"format_version": "1", "feeds": targets}), encoding="utf-8")

            def command(*args):
                return subprocess.run([sys.executable, "-B", ROOT / "examples/postgres_outbox.py", "--psql", PSQL,
                                       *args], text=True, capture_output=True, timeout=25)

            prepared = command("--prepare-catalog-group", plan, "--output", catalog_path)
            self.assertEqual(prepared.returncode, 0, prepared.stderr)
            self.assertEqual(catalog_path.read_text(encoding="utf-8"), prepared.stdout)
            self.assertEqual(catalog_path.stat().st_mode & 0o777, 0o600)
            manifest = json.loads(prepared.stdout)
            self.assertEqual(manifest["format_version"], "2")
            self.assertEqual([table["table_id"] for table in manifest["tables"]], [target["table_id"] for target in targets])
            self.assertEqual([table["definition"]["name"] for table in manifest["tables"]],
                             [target["table_name"] for target in targets])
            self.assertEqual([source["source_id"] for source in manifest["sources"]], [
                self.pg("SELECT to_json(feed_id) FROM uuid_feed.feed"), self.pg("SELECT to_json(feed_id) FROM inventory_feed.feed"),
            ])
            self.assertEqual(self.pg("SELECT to_json(count(*)) FROM uuid_feed.consumer"), 0)
            self.assertEqual(self.pg("SELECT to_json(count(*)) FROM inventory_feed.consumer"), 0)
            occupied = command("--prepare-catalog-group", plan, "--output", catalog_path)
            self.assertNotEqual(occupied.returncode, 0)
            self.assertEqual(occupied.stdout, "")
            self.assertEqual(catalog_path.read_text(encoding="utf-8"), prepared.stdout)

            with self.fresh_daemon(runtime) as restart:
                session = restart()

                def send(method, route, payload=None):
                    code, report = request(session, method, route, payload)
                    self.assertEqual(code, 200, report)
                    return report

                def inspect():
                    read = command("--inspect-group", plan, "--runtime-dir", runtime)
                    self.assertEqual(read.returncode, 0, read.stderr)
                    return json.loads(read.stdout)

                options = ("--runtime-dir", runtime, "--manifest", catalog_path)
                missing = command("--prepare-requirements-group", plan, "--runtime-dir", runtime, "--output", requirements_path)
                self.assertNotEqual(missing.returncode, 0)
                self.assertNotIn("unrecognized arguments", missing.stderr)
                self.assertFalse(requirements_path.exists())

                partial_file = root / "incomplete registration.json"
                partial_file.write_text(json.dumps({**manifest, "sources": manifest["sources"][:1]}), encoding="utf-8")
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", partial_file)
                partial_cut = send("GET", "/status")["published_commit"]
                self.assertEqual([feed["state"] for feed in inspect()["feeds"]], ["prepared", "unbound"])
                refused = command("--drain-group", plan, "--runtime-dir", runtime)
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(refused.stdout, "")
                self.assertIn("register every selected source", refused.stderr)
                position = send("GET", f"/sources/{manifest['sources'][0]['source_id']}/partitions/0")
                self.assertEqual(position["high_water"], "0")
                self.assertEqual(send("GET", "/status")["published_commit"], partial_cut)
                self.assertEqual(self.pg("SELECT to_json(count(*)) FROM uuid_feed.consumer"), 0)

                rejected_output = root / "unexpected drain output.json"
                refused = command("--drain-group", plan, "--runtime-dir", runtime, "--output", rejected_output)
                self.assertNotEqual(refused.returncode, 0)
                self.assertFalse(rejected_output.exists())
                self.assertIn("reports delivery to stdout", refused.stderr)
                daemon_command(daemon, "check-catalog", *options)
                daemon_command(daemon, "apply-catalog", *options)
                cut = send("GET", "/status")["published_commit"]
                daemon_command(daemon, "apply-catalog", *options)
                self.assertEqual(send("GET", "/status")["published_commit"], cut)

                report = inspect()
                self.assertEqual(report["published_commit"], cut)
                self.assertEqual([feed["state"] for feed in report["feeds"]], ["prepared", "prepared"])
                self.assertEqual([feed["schema"] for feed in report["feeds"]], [target["schema"] for target in targets])
                self.assertEqual(self.pg("SELECT to_json(count(*)) FROM uuid_feed.consumer"), 0)
                incorrect = root / "wrong target.json"
                incorrect.write_text(json.dumps({"format_version": "1", "feeds": [
                    {**targets[0], "table_name": "Unrelated table"}, targets[1],
                ]}), encoding="utf-8")
                refused = command("--inspect-group", incorrect, "--runtime-dir", runtime)
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(refused.stdout, "")
                self.assertIn("Apply the grouped catalog", refused.stderr)
                self.assertEqual(send("GET", "/status")["published_commit"], cut)

                advanced = []

                def move_cut_once(method, route, payload=None):
                    result = send(method, route, payload)
                    if route == "/catalog" and not advanced:
                        receipt = send("POST", "/producers", {
                            "producer_id": str(uuid4()), "definition": {"label": "Fixture cut advance"},
                        })
                        advanced.append(receipt["published_commit"])
                    return result

                moved = postgres_outbox.inspect_group(self.pg, move_cut_once, targets)
                self.assertEqual(advanced, [moved["published_commit"]])
                self.assertGreater(int(moved["published_commit"]), int(cut))
                self.assertEqual([feed["state"] for feed in moved["feeds"]], ["prepared", "prepared"])

                self.assertEqual(drain(self.pg, send, targets[0]["table_id"], mapped=True,
                                       outbox_schema="uuid_feed")["confirmed_position"], "1")

                def drop(method, route, payload=None):
                    reply = send(method, route, payload)
                    if method == "POST" and route == "/source-batches":
                        self.assertEqual(reply["receipt"]["offset"], "1")
                        raise ConnectionError("committed inventory reply lost")
                    return reply

                with self.assertRaisesRegex(ConnectionError, "committed inventory reply lost"):
                    drain(self.pg, drop, targets[1]["table_id"], mapped=True, outbox_schema="inventory_feed")
                observed = inspect()
                self.assertEqual(observed["published_commit"], send("GET", "/status")["published_commit"])
                self.assertEqual([feed["state"] for feed in observed["feeds"]], ["caught_up", "one_ahead"])
                self.assertTrue(all(feed["receipt_verified"] for feed in observed["feeds"]))
                self.assertNotIn("mutations", json.dumps(observed))
                self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM inventory_feed.consumer"), 0)

                sql(PSQL, """
                    BEGIN;
                    UPDATE "Warehouse Read"."UUID Items" SET "Quantity" = 23 WHERE "Linked Item" IS NULL;
                    UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 29 WHERE "SKU" = -3;
                    COMMIT;
                """)
                prepared = command("--prepare-requirements-group", plan, "--runtime-dir", runtime, "--output", requirements_path)
                self.assertEqual(prepared.returncode, 0, prepared.stderr)
                requirement = json.loads(requirements_path.read_text(encoding="utf-8"))
                self.assertEqual(requirement, json.loads(prepared.stdout))
                self.assertEqual(requirement["positions"], [
                    {"source_id": source["source_id"], "epoch": "1", "partition": 0, "min_offset": "2"}
                    for source in manifest["sources"]
                ])

                def progress():
                    return daemon_command(daemon, "check-source-progress", "--runtime-dir", runtime,
                                          "--requirements", requirements_path)

                self.assertEqual(progress()["status"], "waiting")
                drain(self.pg, send, targets[0]["table_id"], mapped=True, outbox_schema="uuid_feed")
                halfway = progress()
                self.assertEqual(halfway["status"], "waiting")
                self.assertEqual({item["source_id"]: item["state"] for item in halfway["positions"]}, {
                    manifest["sources"][0]["source_id"]: "reached", manifest["sources"][1]["source_id"]: "waiting",
                })
                drain(self.pg, send, targets[1]["table_id"], mapped=True, outbox_schema="inventory_feed")
                self.assertEqual(progress()["status"], "ready")

    def test_grouped_catalog_only_reads_metadata_and_refuses_duplicate_feed_ids(self):
        if not self.pg("SELECT to_json(rolsuper OR rolcreaterole) FROM pg_roles WHERE rolname = current_user"):
            self.skipTest("disposable PostgreSQL test role lacks CREATEROLE")
        self.install_named_feeds()
        role = f"rv_group_catalog_{uuid4().hex}"
        sql(PSQL, f"CREATE ROLE {role} NOLOGIN; GRANT {role} TO CURRENT_USER;")
        self.addCleanup(sql, PSQL, f"DROP OWNED BY {role}; DROP ROLE {role};")
        sql(PSQL, f"""
            GRANT USAGE ON SCHEMA inventory_feed, supplier_feed TO {role};
            GRANT SELECT ON inventory_feed.feed, supplier_feed.feed TO {role};
            GRANT EXECUTE ON FUNCTION inventory_feed.checked_projection(boolean), supplier_feed.checked_projection(boolean) TO {role};
        """)

        def read_as_operator(statement):
            return self.pg(f"SET ROLE {role}; {statement}")

        self.assertEqual(read_as_operator("""
            SELECT json_build_array(has_schema_privilege(current_user, 'Warehouse Read', 'USAGE'),
                has_table_privilege(current_user, 'inventory_feed.change_log', 'SELECT'),
                has_table_privilege(current_user, 'supplier_feed.consumer', 'SELECT'),
                has_table_privilege(current_user, 'supplier_feed.feed', 'UPDATE'))
        """), [False, False, False, False])
        targets = [{"schema": schema, "table_name": name, "table_id": str(uuid4())} for schema, name in (
            ("supplier_feed", "supplier_stock"), ("inventory_feed", "inventory"),
        )]
        prepared = postgres_outbox.prepare_catalog_group(read_as_operator, targets)
        self.assertEqual(len(prepared["sources"]), 2)
        self.assertEqual(self.pg("SELECT to_json(count(*)) FROM inventory_feed.consumer"), 0)

        sql(PSQL, "UPDATE supplier_feed.feed SET feed_id = (SELECT feed_id FROM inventory_feed.feed);")
        with self.assertRaisesRegex(RuntimeError, "same PostgreSQL feed ID"):
            postgres_outbox.prepare_catalog_group(read_as_operator, targets)
        sql(PSQL, "UPDATE supplier_feed.feed SET feed_id = '01890a4a-12de-747e-a85b-c6720dc22900';")
        with self.assertRaisesRegex(RuntimeError, "invalid named feed ID"):
            postgres_outbox.prepare_catalog_group(read_as_operator, targets)

    def test_grouped_drain_finishes_only_planned_heads_and_recovers_partial_progress(self):
        self.install_uuid_feed()
        self.addCleanup(sql, PSQL, 'DROP SCHEMA IF EXISTS inventory_feed CASCADE;')
        self.install(outbox_schema="inventory_feed")
        targets = [{"schema": schema, "table_name": name, "table_id": str(uuid4())} for schema, name in (
            ("uuid_feed", "UUID inventory"), ("inventory_feed", "Integer inventory"),
        )]
        manifest = postgres_outbox.prepare_catalog_group(self.pg, targets)
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        first, second = (source["source_id"] for source in manifest["sources"])
        with tempfile.TemporaryDirectory(prefix="rowvane-grouped-drain-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            path = root / "manifest.json"
            plan = root / "feeds.json"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            plan.write_text(json.dumps({"format_version": "1", "feeds": targets}), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                published = []

                def send(method, route, payload=None):
                    code, reply = request(session, method, route, payload)
                    self.assertEqual(code, 200, reply)
                    if method == "POST" and route == "/source-batches":
                        published.append((payload["source_id"], payload["offset"], reply["replayed_receipt"]))
                    return reply

                def interrupt(method, route, payload=None):
                    result = send(method, route, payload)
                    if method == "POST" and route == "/source-batches":
                        if payload["source_id"] == first and payload["offset"] == "1":
                            sql(PSQL, 'UPDATE "Warehouse Read"."UUID Items" SET "Quantity" = 42 WHERE "Linked Item" IS NULL;')
                        if payload["source_id"] == second:
                            raise ConnectionError("fixture lost the accepted second feed reply")
                    return result

                with self.assertRaisesRegex(RuntimeError, "inventory_feed.*lost the accepted second feed reply"):
                    postgres_outbox.drain_group(self.pg, interrupt, targets)
                self.assertEqual(published, [(first, "1", False), (second, "1", False)])
                partial = postgres_outbox.inspect_group(self.pg, send, targets)
                self.assertEqual([(feed["state"], feed["outbox_head"], feed["confirmed_position"], feed["rowvane_offset"])
                                  for feed in partial["feeds"]], [("pending", "2", "1", "1"), ("one_ahead", "1", "0", "1")])
                second_commit = send("GET", f"/sources/{second}/partitions/0")["latest_receipt"]["commit"]

                published.clear()
                session = restart()
                complete = postgres_outbox.drain_group(self.pg, send, targets)
                self.assertEqual(published, [(first, "1", True), (first, "2", False), (second, "1", True)])
                self.assertEqual([(feed["state"], feed["target_position"]) for feed in complete["feeds"]],
                                 [("caught_up", "2"), ("caught_up", "1")])
                self.assertEqual(send("GET", f"/sources/{second}/partitions/0")["latest_receipt"]["commit"], second_commit)
                self.assertEqual(int(complete["published_commit"]), int(partial["published_commit"]) + 1)

                finished = subprocess.run([sys.executable, "-B", ROOT / "examples/postgres_outbox.py", "--psql", PSQL,
                                           "--drain-group", plan, "--runtime-dir", runtime],
                                          text=True, capture_output=True, timeout=20)
                self.assertEqual(finished.returncode, 0, finished.stderr)
                self.assertEqual(json.loads(finished.stdout)["published_commit"], complete["published_commit"])

                sql(PSQL, """
                    BEGIN;
                    UPDATE "Warehouse Read"."UUID Items" SET "Quantity" = 17 WHERE "Linked Item" IS NULL;
                    UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 32 WHERE "SKU" = -3;
                    COMMIT;
                """)
                published.clear()

                def advance_first(method, route, payload=None):
                    reply = send(method, route, payload)
                    if (method == "POST" and route == "/source-batches"
                            and payload["source_id"] == first and payload["offset"] == "3"):
                        sql(PSQL, 'UPDATE "Warehouse Read"."UUID Items" SET "Quantity" = 18 WHERE "Linked Item" IS NULL;')
                    return reply

                bounded = postgres_outbox.drain_group(self.pg, advance_first, targets)
                self.assertEqual([(feed["target_position"], feed["outbox_head"], feed["state"]) for feed in bounded["feeds"]],
                                 [("3", "4", "pending"), ("2", "2", "caught_up")])
                self.assertNotIn((first, "4", False), published)
                self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM uuid_feed.consumer"), 3)

    def test_grouped_drain_requires_final_confirmation_through_target(self):
        self.install(outbox_schema="inventory_feed")
        self.addCleanup(sql, PSQL, "DROP SCHEMA IF EXISTS inventory_feed CASCADE;")
        targets = [{"schema": "inventory_feed", "table_name": "Inventory", "table_id": str(uuid4())}]
        manifest = postgres_outbox.prepare_catalog_group(self.pg, targets)
        source = manifest["sources"][0]["source_id"]
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()

        with tempfile.TemporaryDirectory(prefix="rowvane-grouped-final-confirmation-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            path = root / "catalog.json"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                delivered = []
                rewound = False

                def send(method, route, payload=None):
                    code, reply = request(session, method, route, payload)
                    self.assertEqual(code, 200, reply)
                    if method == "POST" and route == "/source-batches":
                        delivered.append(reply["replayed_receipt"])
                    return reply

                def rewind_before_final_inspection(method, route, payload=None):
                    nonlocal rewound
                    if route == "/status" and delivered and not rewound:
                        self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM inventory_feed.consumer"), 1)
                        sql(PSQL, "UPDATE inventory_feed.consumer SET confirmed_position = 0, rowvane_offset = 0")
                        rewound = True
                    return send(method, route, payload)

                with self.assertRaisesRegex(RuntimeError, "inventory_feed.*confirmation fell below grouped drain target"):
                    postgres_outbox.drain_group(self.pg, rewind_before_final_inspection, targets)
                self.assertEqual(delivered, [False])
                remote_commit = send("GET", f"/sources/{source}/partitions/0")["latest_receipt"]["commit"]
                retry = postgres_outbox.drain_group(self.pg, send, targets)
                self.assertEqual(delivered, [False, True])
                self.assertEqual(retry["published_commit"], remote_commit)
                self.assertEqual(retry["feeds"][0]["confirmed_position"], "1")

    def test_grouped_drain_refuses_a_feed_identity_changed_after_preflight(self):
        self.install_named_feeds()
        targets = [{"schema": schema, "table_name": name, "table_id": str(uuid4())} for schema, name in (
            ("inventory_feed", "Inventory"), ("supplier_feed", "Supplier stock"),
        )]
        manifest = postgres_outbox.prepare_catalog_group(self.pg, targets)
        first, second = (item["source_id"] for item in manifest["sources"])
        displaced = str(uuid4())
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()

        with tempfile.TemporaryDirectory(prefix="rowvane-grouped-feed-replaced-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            path = root / "catalog.json"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                attempted = []

                def send(method, route, payload=None):
                    code, reply = request(session, method, route, payload)
                    self.assertEqual(code, 200, reply)
                    if method == "POST" and route == "/source-batches":
                        attempted.append((payload["source_id"], reply["replayed_receipt"]))
                    return reply

                def replace_second_feed(method, route, payload=None):
                    reply = send(method, route, payload)
                    if method == "POST" and route == "/source-batches" and payload["source_id"] == first:
                        sql(PSQL, f"UPDATE supplier_feed.feed SET feed_id = '{displaced}'")
                    return reply

                before = postgres_outbox.inspect_group(self.pg, send, targets)
                with self.assertRaisesRegex(RuntimeError, "Grouped drain stopped at supplier_feed"):
                    postgres_outbox.drain_group(self.pg, replace_second_feed, targets)
                self.assertEqual(attempted, [(first, False)])
                self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM inventory_feed.consumer"), 1)
                self.assertEqual(self.pg("SELECT to_json(count(*)) FROM supplier_feed.consumer"), 0)
                displaced_state = send("GET", f"/sources/{second}/partitions/0")
                self.assertEqual(displaced_state["high_water"], "0")
                self.assertIsNone(displaced_state["latest_receipt"])

                sql(PSQL, f"UPDATE supplier_feed.feed SET feed_id = '{second}'")
                complete = postgres_outbox.drain_group(self.pg, send, targets)
                self.assertEqual(attempted, [(first, False), (second, False)])
                self.assertEqual(int(complete["published_commit"]), int(before["published_commit"]) + 2)
                self.assertEqual(
                    [(feed["feed_id"], feed["target_position"], feed["confirmed_position"], feed["state"])
                     for feed in complete["feeds"]],
                    [(first, "1", "1", "caught_up"), (second, "1", "1", "caught_up")],
                )

    def test_grouped_catalog_waits_for_projection_ddl_and_leaves_no_partial_file(self):
        self.install_uuid_feed()
        self.addCleanup(sql, PSQL, 'DROP SCHEMA IF EXISTS inventory_feed CASCADE;')
        self.install(outbox_schema="inventory_feed")
        targets = [{"schema": schema, "table_name": name, "table_id": str(uuid4())} for schema, name in (
            ("uuid_feed", "UUID stock"), ("inventory_feed", "Current stock"),
        )]
        with tempfile.TemporaryDirectory(prefix="rowvane-grouped-ddl-") as directory:
            root = Path(directory)
            plan = root / "targets.json"
            output = root / "catalog.json"
            plan.write_text(json.dumps({"format_version": "1", "feeds": targets}), encoding="utf-8")
            change = subprocess.Popen([PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1"],
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            prepare = None
            try:
                change.stdin.write('BEGIN;\nALTER TABLE "Warehouse Read"."UUID Items" '
                                   'ALTER COLUMN "Linked Item" TYPE varchar(12) USING NULL::varchar;\n'
                                   "SELECT 'projection locked';\n")
                change.stdin.flush()
                self.assertTrue(select.select([change.stdout], [], [], 5)[0], "projection DDL did not get its lock")
                self.assertEqual(change.stdout.readline().strip(), "projection locked")
                prepare = subprocess.Popen([sys.executable, "-B", ROOT / "examples/postgres_outbox.py", "--psql", PSQL,
                                            "--prepare-catalog-group", plan, "--output", output],
                                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    if self.pg("""
                        SELECT to_json(count(*) = 1) FROM pg_stat_activity
                        WHERE wait_event_type = 'Lock' AND query LIKE '%SELECT jsonb_build_array%'
                            AND position('"uuid_feed".checked_projection()' in query) > 0
                    """):
                        break
                    time.sleep(0.02)
                else:
                    self.fail("group preparation did not wait for the locked projection")
                self.assertFalse(output.exists())
                change.stdin.write("COMMIT;\n")
                change.stdin.close()
                self.assertEqual(change.wait(timeout=10), 0)
                stdout, stderr = prepare.communicate(timeout=15)
                self.assertNotEqual(prepare.returncode, 0)
                self.assertEqual(stdout, "")
                self.assertIn("PostgreSQL outbox query failed", stderr)
                self.assertFalse(output.exists())
                self.assertEqual(sorted(path.name for path in root.iterdir()), ["targets.json"])
            finally:
                for child in (prepare, change):
                    if child is not None and child.poll() is None:
                        child.kill()
                        child.wait(timeout=5)
                if change.stdin is not None:
                    change.stdin.close()
                change.stdout.close()

    def test_two_mapped_schemas_track_independent_tables_in_one_database(self):
        self.install_named_feeds()
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))
        inventory = self.pg("SELECT to_json(feed) FROM inventory_feed.feed")
        suppliers = self.pg("SELECT to_json(feed) FROM supplier_feed.feed")
        self.assertNotEqual(inventory["feed_id"], suppliers["feed_id"])
        self.assertEqual(inventory["position"], 1)
        self.assertEqual(suppliers["position"], 1)
        self.assertEqual(self.pg("SELECT to_json(image) FROM supplier_feed.change_log WHERE id = -3"),
                         {"sku": -3, "on_hand": 12, "unit_cost": 800})

        sql(PSQL, 'UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 16 WHERE "SKU" = -3;')
        self.assertEqual(self.pg("SELECT to_json(position) FROM inventory_feed.feed"), 2)
        self.assertEqual(self.pg("SELECT to_json(feed) FROM supplier_feed.feed"), suppliers)
        sql(PSQL, 'UPDATE "Warehouse Read"."Vendor Items" SET "Unit Cost" = NULL WHERE "SKU" = -3;')
        self.assertEqual(self.pg("SELECT to_json(position) FROM inventory_feed.feed"), 2)
        self.assertEqual(self.pg("SELECT to_json(position) FROM supplier_feed.feed"), 2)
        self.assertEqual(self.pg("SELECT to_json(image) FROM supplier_feed.change_log WHERE position = 2"),
                         {"sku": -3, "on_hand": 12, "unit_cost": None})

    def test_named_install_rejects_invalid_names_and_qualifies_reserved_words(self):
        for name in ("", "MixedCase", "0starts_with_digit", "two.schemas", "white space", "line\nbreak", "x" * 64):
            with self.subTest(name=name):
                self.install(outbox_schema=name, error="outbox_schema must be a lowercase PostgreSQL identifier")
        self.assertTrue(self.pg("""
            SELECT to_json(to_regnamespace('rowvane_orders') IS NULL AND NOT EXISTS (
                SELECT FROM pg_trigger WHERE tgrelid = '"Warehouse Read"."Stock Items"'::regclass
                  AND tgname = 'rowvane_orders_capture'
            ))
        """))
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('select') IS NULL)"))
        self.addCleanup(sql, PSQL, 'DROP SCHEMA IF EXISTS "select" CASCADE;')
        self.install(outbox_schema="select")
        first = self.pg('SELECT to_json(feed_id) FROM "select".feed')
        self.install(outbox_schema="select", error='schema "select" already exists')
        self.assertEqual(self.pg('SELECT to_json(feed_id) FROM "select".feed'), first)
        manifest = postgres_outbox.prepare_catalog(self.pg, str(uuid4()), "stock", outbox_schema="select")
        self.assertEqual(manifest["sources"][0]["source_id"], first)
        self.correct_inventory()
        self.assertEqual(self.pg('SELECT to_json(position) FROM "select".feed'), 2)

    def test_legacy_install_rejects_named_schema_before_creating_orders(self):
        result = subprocess.run([
            PSQL, "-XqAt", "--no-password", "--set=outbox_schema=legacy_orders", "--file=-",
        ], input=(ROOT / "examples/postgres_outbox.sql").read_text(), text=True, capture_output=True, timeout=20)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("a custom outbox_schema requires capture_mapping", result.stderr)
        self.assertTrue(self.pg("""
            SELECT to_json(to_regnamespace('legacy_orders') IS NULL AND to_regclass('public.orders') IS NULL)
        """))

    def test_named_catalog_binds_identical_projections_to_distinct_feeds(self):
        self.install_named_feeds()
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        inventory, suppliers, report = (str(uuid4()) for _ in range(3))
        tables = {"inventory_feed": inventory, "supplier_feed": suppliers}
        feeds = {schema: self.pg(f"SELECT to_json(feed_id) FROM {schema}.feed") for schema in tables}

        def command(schema, table, *args):
            return subprocess.run([sys.executable, "-B", ROOT / "examples/postgres_outbox.py",
                                   "--psql", PSQL, "--mapped", "--outbox-schema", schema,
                                   "--table-id", table, *args], capture_output=True, timeout=20)

        def inspect_cursors():
            return [self.pg(f"SELECT COALESCE(json_agg(confirmed_position), '[]') FROM {schema}.consumer")
                    for schema in tables]

        with tempfile.TemporaryDirectory(prefix="rowvane-named-catalog-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            manifests = {}
            for schema, table in tables.items():
                prepared = command(schema, table, "--prepare-catalog", schema)
                self.assertEqual(prepared.returncode, 0, prepared.stderr)
                manifest = json.loads(prepared.stdout)
                self.assertEqual(manifest["format_version"], "2")
                self.assertEqual(manifest["sources"], [{"source_id": feeds[schema], "definition": {
                    "table_id": table, "mode": "versioned", "partitions": 1, "retention": "keep_rows",
                }}])
                path = root / f"{schema}.json"
                path.write_bytes(prepared.stdout)
                manifests[schema] = path

            self.assertEqual(inspect_cursors(), [[], []])
            with self.fresh_daemon(runtime) as restart:
                session = restart()

                def send(method, route, payload=None):
                    code, document = request(session, method, route, payload)
                    self.assertEqual(code, 200, document)
                    return document

                def inventory_snapshot():
                    inventory = send("GET", "/sources")
                    inventory.pop("request_id")
                    return inventory

                # A matching table without the source binding does not identify a named feed.
                manifest_path = manifests["inventory_feed"]
                unregistered = json.loads(manifest_path.read_bytes())
                unregistered.pop("sources")
                unregistered["format_version"] = "1"
                table_only = root / "table-only.json"
                table_only.write_text(json.dumps(unregistered), encoding="utf-8")
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", table_only)
                before = inventory_snapshot()
                refused = command("inventory_feed", inventory, "--runtime-dir", runtime, "--once")
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn(b"apply", refused.stderr)
                self.assertEqual(inspect_cursors(), [[], []])
                self.assertEqual(inventory_snapshot(), before)

                for path in manifests.values():
                    daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                before = inventory_snapshot()
                for mode in ("--inspect", "--once"):
                    refused = command("supplier_feed", inventory, "--runtime-dir", runtime, mode)
                    self.assertNotEqual(refused.returncode, 0)
                    self.assertEqual(refused.stdout, b"")
                    self.assertIn(b"binding", refused.stderr)
                self.assertEqual(inspect_cursors(), [[], []])
                self.assertEqual(inventory_snapshot(), before)

                ready = command("inventory_feed", inventory, "--runtime-dir", runtime, "--inspect")
                self.assertEqual(ready.returncode, 0, ready.stderr)
                checked = json.loads(ready.stdout)
                self.assertEqual((checked["state"], checked["rowvane_offset"], checked["confirmed_position"]),
                                 ("prepared", "0", None))
                self.assertEqual(inspect_cursors(), [[], []])

                def replace_feed_after_check(statement):
                    if 'INSERT INTO "inventory_feed".consumer' in statement:
                        sql(PSQL, "UPDATE inventory_feed.feed SET feed_id = gen_random_uuid()")
                    return self.pg(statement)

                with self.assertRaisesRegex(RuntimeError, "installation changed"):
                    drain(replace_feed_after_check, send, inventory, mapped=True, outbox_schema="inventory_feed")
                self.assertEqual(inspect_cursors(), [[], []])
                self.assertEqual(inventory_snapshot(), before)
                sql(PSQL, f"UPDATE inventory_feed.feed SET feed_id = '{feeds['inventory_feed']}'")

                send("POST", "/catalog/views", {"view_id": report, "name": "stock_and_supply", "sql": """
                    SELECT i.sku, i.on_hand, s.on_hand AS supplier_stock, s.unit_cost
                    FROM inventory_feed i JOIN supplier_feed s ON i.sku = s.sku
                """})
                for schema, table in tables.items():
                    followed = command(schema, table, "--runtime-dir", runtime, "--once")
                    self.assertEqual(followed.returncode, 0, followed.stderr)
                    self.assertEqual(json.loads(followed.stdout)["source_id"], feeds[schema])
                self.assertEqual(inspect_cursors(), [[1], [1]])

                def compare_report():
                    joined = send("GET", f"/views/{report}/snapshot")
                    expected = self.pg("""
                        SELECT json_agg(json_build_array(i."SKU"::text, i."On Hand"::text,
                            s."On Hand"::text, s."Unit Cost"::text) ORDER BY i."SKU")
                        FROM "Warehouse Read"."Stock Items" i
                        JOIN "Warehouse Read"."Vendor Items" s USING ("SKU")
                    """)
                    self.assertEqual([[cell["value"] for cell in row["values"]] for row in joined["rows"]], expected)

                compare_report()
                sql(PSQL, """
                    BEGIN;
                    UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 9 WHERE "SKU" = -3;
                    UPDATE "Warehouse Read"."Vendor Items" SET "Unit Cost" = NULL WHERE "SKU" = -3;
                    COMMIT;
                """)

                def lose_inventory_receipt(method, path, payload=None):
                    result = send(method, path, payload)
                    if (method, path) == ("POST", "/source-batches") and payload["offset"] == "2":
                        self.assertFalse(result["replayed_receipt"])
                        raise ConnectionError("inventory receipt lost after publish")
                    return result

                with self.assertRaisesRegex(ConnectionError, "inventory receipt lost"):
                    drain(self.pg, lose_inventory_receipt, inventory, mapped=True, outbox_schema="inventory_feed")
                self.assertEqual(inspect_cursors(), [[1], [1]])
                session = restart()
                ahead = postgres_outbox.inspect_outbox(self.pg, send, inventory, mapped=True,
                                                        outbox_schema="inventory_feed")
                self.assertEqual((ahead["state"], ahead["rowvane_offset"], ahead["receipt_verified"]),
                                 ("one_ahead", "2", True))
                replayed = []

                def check_replay(method, path, payload=None):
                    result = send(method, path, payload)
                    if (method, path) == ("POST", "/source-batches"):
                        replayed.append((payload["offset"], result["replayed_receipt"]))
                    return result

                drain(self.pg, check_replay, inventory, mapped=True, outbox_schema="inventory_feed", prune_confirmed=True)
                self.assertEqual(replayed, [("2", True)])
                self.assertEqual(inspect_cursors(), [[2], [1]])
                self.assertEqual(self.pg("SELECT json_agg(DISTINCT position) FROM inventory_feed.change_log"), [2])
                self.assertEqual(self.pg("SELECT json_agg(DISTINCT position) FROM supplier_feed.change_log"), [1, 2])

                sql(PSQL, 'ALTER TABLE "Warehouse Read"."Stock Items" DISABLE TRIGGER rowvane_orders_capture')
                with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                    drain(self.pg, send, inventory, mapped=True, outbox_schema="inventory_feed")
                drain(self.pg, send, suppliers, mapped=True, outbox_schema="supplier_feed")
                self.assertEqual(inspect_cursors(), [[2], [2]])
                requirements = root / "offsets.json"
                snapshot = inventory_snapshot()
                requirements.write_text(json.dumps({"format_version": "1", "positions": [
                    {"source_id": source_id, "epoch": "1", "partition": 0, "min_offset": "2"}
                    for source_id in feeds.values()
                ], "instance_id": snapshot["instance_id"], "lineage": snapshot["lineage"]}), encoding="utf-8")
                waited = daemon_command(daemon, "wait-source", "--runtime-dir", runtime,
                                        "--requirements", requirements, "--timeout", "2")
                self.assertEqual(waited["published_commit"], send("GET", "/status")["published_commit"])
                compare_report()

    def test_report_requirements_capture_a_shared_postgres_cut_and_wait_for_both_feeds(self):
        self.install_named_feeds()
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        tables = {"inventory_feed": str(uuid4()), "supplier_feed": str(uuid4())}
        view_id = str(uuid4())

        def feed_rows():
            return [self.pg(f"""
                SELECT jsonb_build_object(
                    'feed', (SELECT to_jsonb(f) FROM {schema}.feed f),
                    'cursor', (SELECT to_jsonb(c) FROM {schema}.consumer c),
                    'changes', (SELECT jsonb_agg(to_jsonb(r) ORDER BY position, id)
                                FROM {schema}.change_log r)
                )
            """) for schema in tables]

        with tempfile.TemporaryDirectory(prefix="rowvane-postgres-requirements-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            with self.fresh_daemon(runtime) as restart:
                session = restart()

                def send(method, path, payload=None):
                    code, document = request(session, method, path, payload)
                    self.assertEqual(code, 200, document)
                    return document

                feeds = {}
                for schema, table in tables.items():
                    manifest = postgres_outbox.prepare_catalog(self.pg, table, schema, outbox_schema=schema)
                    feeds[schema] = manifest["sources"][0]["source_id"]
                    path = root / f"{schema}.json"
                    path.write_text(json.dumps(manifest), encoding="utf-8")
                    daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                send("POST", "/catalog/views", {"view_id": view_id, "name": "stock_report", "sql": """
                    SELECT i.sku, i.on_hand, s.unit_cost
                    FROM inventory_feed i JOIN supplier_feed s ON i.sku = s.sku
                """})
                initial = postgres_outbox.report_requirements(self.pg, send, list(tables.items()))
                self.assertEqual([position["min_offset"] for position in initial["positions"]], ["1", "1"])
                self.assertTrue(all(feed["cursor"] is None for feed in feed_rows()))
                for schema, table in tables.items():
                    drain(self.pg, send, table, mapped=True, outbox_schema=schema)
                sql(PSQL, """
                    BEGIN;
                    UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 19 WHERE "SKU" = -3;
                    UPDATE "Warehouse Read"."Vendor Items" SET "Unit Cost" = NULL WHERE "SKU" = -3;
                    COMMIT;
                """)
                workspace = send("GET", "/sources")
                before = feed_rows()
                command = [sys.executable, "-B", ROOT / "examples/postgres_outbox.py",
                           "--psql", PSQL, "--runtime-dir", runtime, "--prepare-requirements"]
                options = [option for schema, table in tables.items() for option in ("--feed", f"{schema}={table}")]
                prepared = subprocess.run([*command, *options], capture_output=True, timeout=20)
                self.assertEqual(prepared.returncode, 0, prepared.stderr)
                self.assertEqual(json.loads(prepared.stdout), {
                    "format_version": "1",
                    "instance_id": workspace["instance_id"],
                    "lineage": workspace["lineage"],
                    "positions": [
                        {"source_id": source_id, "epoch": "1", "partition": 0, "min_offset": "2"}
                        for source_id in feeds.values()
                    ],
                })
                self.assertEqual(feed_rows(), before)
                self.assertEqual(send("GET", "/status")["published_commit"], workspace["published_commit"])

                requirements = root / "requirements.json"
                saved = subprocess.run(
                    [*command, *options, "--output", requirements], capture_output=True, timeout=20,
                )
                self.assertEqual(saved.returncode, 0, saved.stderr)
                self.assertEqual(saved.stdout, prepared.stdout)
                self.assertEqual(requirements.read_bytes(), prepared.stdout)
                self.assertEqual(requirements.stat().st_mode & 0o777, 0o600)
                alias = root / "symlink.json"
                alias.symlink_to(requirements)
                for occupied in (requirements, alias):
                    refused = subprocess.run(
                        [*command, *options, "--output", occupied], capture_output=True, timeout=20,
                    )
                    self.assertNotEqual(refused.returncode, 0)
                    self.assertEqual(refused.stdout, b"")
                    self.assertIn(b"new requirements output file", refused.stderr)
                    self.assertEqual(requirements.read_bytes(), prepared.stdout)

                for bad_args, message in [
                    ([], b"select between"),
                    ([*options, *options[:2]], b"distinct"),
                    ([*options, "--once"], b"without other outbox modes"),
                    (["--feed", "wrong;name=" + tables["inventory_feed"]], b"named --feed"),
                    (["--feed", "inventory_feed=" + tables["supplier_feed"]], b"cursor does not match"),
                    (["--feed", "missing_feed=" + tables["inventory_feed"]], b"outbox query failed"),
                ]:
                    with self.subTest(args=bad_args):
                        refused = subprocess.run([*command, *bad_args], capture_output=True, timeout=20)
                        self.assertNotEqual(refused.returncode, 0)
                        self.assertEqual(refused.stdout, b"")
                        self.assertIn(message, refused.stderr)
                self.assertEqual(feed_rows(), before)

                def lose_receipt(method, route, payload=None):
                    result = send(method, route, payload)
                    if route == "/source-batches" and payload["offset"] == "2":
                        raise ConnectionError("fixture dropped one acknowledged response")
                    return result

                with self.assertRaisesRegex(ConnectionError, "acknowledged response"):
                    drain(self.pg, lose_receipt, tables["inventory_feed"], mapped=True, outbox_schema="inventory_feed")
                one_ahead = postgres_outbox.report_requirements(self.pg, send, list(tables.items()))
                self.assertEqual(one_ahead, json.loads(prepared.stdout))
                self.assertEqual(feed_rows(), before)

                def changed_receipt(method, route, payload=None):
                    result = send(method, route, payload)
                    if route == f"/sources/{feeds['inventory_feed']}/partitions/0":
                        result["latest_request_sha256"] = "0" * 64
                    return result

                with self.assertRaisesRegex(RuntimeError, "receipt does not match"):
                    postgres_outbox.report_requirements(self.pg, changed_receipt, list(tables.items()))

                def changed_lineage(method, route, payload=None):
                    result = send(method, route, payload)
                    if route == "/sources":
                        result["lineage"] = {"kind": "released", "authority_epoch": str(uuid4())}
                    return result

                with self.assertRaisesRegex(RuntimeError, "does not match the workspace lineage"):
                    postgres_outbox.report_requirements(self.pg, changed_lineage, list(tables.items()))

                def guarded_status(method, route, payload=None):
                    self.assertEqual((method, route), ("GET", "/status"))
                    return {**send(method, route, payload), "lifecycle": "reconciliation_required"}

                with self.assertRaisesRegex(RuntimeError, "ready RowVane workspace"):
                    postgres_outbox.report_requirements(
                        lambda _: self.fail("PostgreSQL was read for a guarded workspace"),
                        guarded_status, list(tables.items()),
                    )

                def released_status(method, route, payload=None):
                    self.assertEqual((method, route), ("GET", "/status"))
                    return {**send(method, route, payload), "authority_epoch": str(uuid4())}

                with self.assertRaisesRegex(RuntimeError, "original write authority"):
                    postgres_outbox.report_requirements(
                        lambda _: self.fail("PostgreSQL was read for a released workspace"),
                        released_status, list(tables.items()),
                    )

                statuses = []

                def fault_after_snapshot(method, route, payload=None):
                    result = send(method, route, payload)
                    if route == "/status":
                        statuses.append(result["published_commit"])
                        if len(statuses) == 2:
                            result["lifecycle"] = "faulted"
                    return result

                with self.assertRaisesRegex(RuntimeError, "ready RowVane workspace"):
                    postgres_outbox.report_requirements(self.pg, fault_after_snapshot, list(tables.items()))
                self.assertEqual(statuses, [statuses[0], statuses[0]])
                observed = daemon_command(daemon, "check-source-progress", "--runtime-dir", runtime,
                                          "--requirements", requirements)
                self.assertEqual(observed["status"], "waiting")
                self.assertEqual([position["high_water"] for position in observed["positions"]], ["2", "1"])
                drain(self.pg, send, tables["inventory_feed"], mapped=True, outbox_schema="inventory_feed")
                with ThreadPoolExecutor(max_workers=1) as worker:
                    publishing = worker.submit(
                        daemon_command, daemon, "export-live-results", "--runtime-dir", runtime, "--view", view_id,
                        "--wait-for", requirements, "--timeout", "10", "--name", "report.ndjson",
                    )
                    self.assertEqual(feed_rows()[1], before[1])
                    self.assertFalse(publishing.done())
                    self.assertFalse((runtime / "exports").exists())
                    drain(self.pg, send, tables["supplier_feed"], mapped=True, outbox_schema="supplier_feed")
                    exported = publishing.result(timeout=12)
                proof_path = root / "proof.json"
                proof = daemon_command(daemon, "wait-source", "--runtime-dir", runtime,
                                       "--requirements", requirements, "--timeout", "2", "--output", proof_path)
                self.assertEqual(json.loads(proof_path.read_bytes()), proof)
                self.assertEqual(exported["published_commit"], proof["published_commit"])
                rows = [json.loads(line) for line in (runtime / "exports" / "report.ndjson").read_bytes().splitlines()]
                self.assertTrue(any([cell["value"] for cell in row.get("values", [])] == ["-3", "19", None]
                                    for row in rows))
                verified = daemon_command(daemon, "verify-results", "--input", runtime / "exports" / "report.ndjson")
                self.assertEqual(verified, exported)

                def changed_cut(method, route, payload=None):
                    if route == f"/sources/{feeds['supplier_feed']}/partitions/0" and not cut_changes:
                        cut_changes.append(send("POST", "/producers", {
                            "producer_id": str(uuid4()), "definition": {"label": "unrelated cut change"},
                        })["published_commit"])
                    return send(method, route, payload)

                def count_reads(statement):
                    self.assertEqual(statement.count("BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY"), 1)
                    checked_queries.append(statement)
                    return self.pg(statement)

                checked_queries, cut_changes = [], []
                retried = postgres_outbox.report_requirements(count_reads, changed_cut, list(tables.items()))
                self.assertEqual(len(cut_changes), 1)
                self.assertEqual(len(checked_queries), 2)
                self.assertEqual(retried, one_ahead)

                def later_postgres_transaction(statement):
                    snapshot = self.pg(statement)
                    sql(PSQL, """
                        BEGIN;
                        UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 21 WHERE "SKU" = -3;
                        UPDATE "Warehouse Read"."Vendor Items" SET "Unit Cost" = 100 WHERE "SKU" = -3;
                        COMMIT;
                    """)
                    return snapshot

                saved = postgres_outbox.report_requirements(later_postgres_transaction, send, list(tables.items()))
                latest = postgres_outbox.report_requirements(self.pg, send, list(tables.items()))
                self.assertEqual(saved, one_ahead)
                self.assertEqual([position["min_offset"] for position in latest["positions"]], ["3", "3"])
                sql(PSQL, 'UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 22 WHERE "SKU" = -3;')
                read_heads = []

                def watcher_overtakes_snapshot(statement):
                    snapshot = self.pg(statement)
                    read_heads.append([outbox["position"] for outbox in snapshot])
                    if len(read_heads) == 1:
                        caught_up = drain(self.pg, send, tables["inventory_feed"], mapped=True,
                                          outbox_schema="inventory_feed")
                        self.assertEqual(caught_up["confirmed_position"], "4")
                    return snapshot

                recaptured = postgres_outbox.report_requirements(
                    watcher_overtakes_snapshot, send, list(tables.items()),
                )
                self.assertEqual(read_heads, [[4, 3], [4, 3]])
                self.assertEqual([position["min_offset"] for position in recaptured["positions"]], ["4", "3"])

    def test_named_watch_retries_until_binding_cut_stabilizes(self):
        self.install_named_feeds()
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        table = str(uuid4())
        with tempfile.TemporaryDirectory(prefix="rowvane-cut-retry-") as directory:
            root = Path(directory)
            path, runtime = root / "manifest.json", root / "runtime"
            manifest = postgres_outbox.prepare_catalog(self.pg, table, "inventory", outbox_schema="inventory_feed")
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                catalog_reads = 0
                checked_positions = []

                def publish_during_inventory(current, method, route, payload=None):
                    nonlocal catalog_reads
                    result = request(current, method, route, payload)
                    if (method, route) == ("GET", "/catalog"):
                        catalog_reads += 1
                        if catalog_reads <= 4:
                            code, reply = request(session, "POST", "/producers", {
                                "producer_id": str(uuid4()), "definition": {"label": "concurrent write"},
                            })
                            self.assertEqual(code, 200, reply)
                    return result

                def polling_interval(_seconds):
                    checked_positions.append(self.pg("""
                        SELECT COALESCE(json_agg(confirmed_position), '[]') FROM inventory_feed.consumer
                    """))
                    if len(checked_positions) == 2:
                        raise KeyboardInterrupt

                arguments = ["postgres_outbox", "--psql", PSQL, "--runtime-dir", str(runtime), "--table-id", table,
                             "--mapped", "--outbox-schema", "inventory_feed"]
                output = StringIO()
                with (patch.object(sys, "argv", arguments),
                      patch.object(postgres_outbox, "request", side_effect=publish_during_inventory),
                      patch.object(postgres_outbox, "time") as clock,
                      redirect_stdout(output), self.assertRaises(KeyboardInterrupt)):
                    clock.sleep.side_effect = polling_interval
                    postgres_outbox.main()
                self.assertEqual(catalog_reads, 5)
                self.assertEqual(checked_positions, [[], [1]])
                self.assertEqual(json.loads(output.getvalue())["confirmed_position"], "1")

    def create_text_key_source(self):
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('product_feed') IS NULL)"))
        self.addCleanup(sql, PSQL, "DROP SCHEMA IF EXISTS product_feed CASCADE;")
        sql(PSQL, """
            CREATE TABLE "Warehouse Read"."Product Items" (
                "SKU" varchar(16) COLLATE pg_catalog."C" PRIMARY KEY,
                "Title" varchar(16),
                "On Hand" integer NOT NULL
            );
        """)
        return {"schema": "Warehouse Read", "table": "Product Items", "key": "SKU", "columns": [
            {"source": "SKU", "target": "sku"},
            {"source": "Title", "target": "title"},
            {"source": "On Hand", "target": "on_hand"},
        ]}

    def test_named_text_keys_round_trip_and_recover_an_exact_delete(self):
        mapping = self.create_text_key_source()
        sql(PSQL, r"""
            INSERT INTO "Warehouse Read"."Product Items" VALUES
                ('', NULL, 0), ('A', 'upper', 5), ('a', 'lower', 6),
                (E'line\r\nx', 'line', 7), (U&'\00E9', U&'\+01F389', 8), (U&'e\0301', 'decomposed', 9);
        """)
        self.install(mapping, outbox_schema="product_feed")
        self.install()
        self.assertEqual(self.pg("""
            SELECT json_agg(format_type(atttypid, atttypmod) ORDER BY attrelid::regclass::text)
            FROM pg_attribute WHERE attrelid IN ('product_feed.change_log'::regclass,
                'rowvane_orders.change_log'::regclass) AND attname = 'id'
        """), ["text", "bigint"])
        self.assertEqual(self.pg("SELECT json_agg(id ORDER BY id) FROM product_feed.change_log"),
                         ["", "A", "a", "e\u0301", "line\r\nx", "é"])
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        table, view = str(uuid4()), str(uuid4())
        manifest = postgres_outbox.prepare_catalog(self.pg, table, "products", outbox_schema="product_feed")
        columns = manifest["tables"][0]["definition"]["columns"]
        self.assertEqual([(column["type"], column["nullable"]) for column in columns],
                         [("text", False), ("text", True), ("int64", False)])
        source = manifest["sources"][0]["source_id"]
        named = {"mapped": True, "outbox_schema": "product_feed"}

        with tempfile.TemporaryDirectory(prefix="rowvane-text-key-") as directory:
            root = Path(directory)
            path, key_file, runtime = root / "manifest.json", root / "key.json", root / "runtime"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()

                def send(method, route, payload=None):
                    code, document = request(session, method, route, payload)
                    self.assertEqual(code, 200, document)
                    return document

                def compare_report():
                    rows = send("GET", f"/views/{view}/snapshot")["rows"]
                    expected = self.pg("""
                        SELECT json_agg(json_build_array("SKU", "Title", "On Hand"::text) ORDER BY "SKU")
                        FROM "Warehouse Read"."Product Items"
                    """)
                    self.assertEqual(sorted(([cell["value"] for cell in row["values"]] for row in rows),
                                            key=lambda values: values[0]), expected)

                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                send("POST", "/catalog/views", {"view_id": view, "name": "product_report",
                     "sql": "SELECT sku, title, on_hand FROM products"})
                self.assertEqual(drain(self.pg, send, table, **named)["confirmed_position"], "1")
                compare_report()
                rejected = sql(PSQL, """
                    UPDATE "Warehouse Read"."Product Items" SET "SKU" = 'new' WHERE "SKU" = 'a';
                """, check=False)
                self.assertNotEqual(rejected.returncode, 0)
                self.assertIn("stable primary key", rejected.stderr)
                self.assertEqual(self.pg("SELECT to_json(position) FROM product_feed.feed"), 1)

                sql(PSQL, r"""
                    BEGIN;
                    UPDATE "Warehouse Read"."Product Items" SET "On Hand" = 20, "Title" = NULL WHERE "SKU" = 'a';
                    UPDATE "Warehouse Read"."Product Items" SET "Title" = 'was empty' WHERE "SKU" = '';
                    DELETE FROM "Warehouse Read"."Product Items" WHERE "SKU" = E'line\r\nx';
                    COMMIT;
                """)
                submissions = []

                def deliver(method, route, payload=None):
                    result = send(method, route, payload)
                    if route == "/source-batches" and payload["offset"] == "2":
                        submissions.append((json.dumps(payload), result["replayed_receipt"]))
                        if len(submissions) == 1:
                            raise ConnectionError("lost committed text key batch")
                    return result

                with self.assertRaisesRegex(ConnectionError, "lost committed text key batch"):
                    drain(self.pg, deliver, table, **named)
                self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM product_feed.consumer"), 1)
                session = restart()
                checked = postgres_outbox.inspect_outbox(self.pg, send, table, **named)
                self.assertEqual((checked["state"], checked["receipt_verified"]), ("one_ahead", True))
                self.assertEqual(drain(self.pg, deliver, table, prune_confirmed=True, **named)["confirmed_position"], "2")
                self.assertEqual(submissions[0], (submissions[1][0], False))
                self.assertTrue(submissions[1][1])
                changes = [event["change"] for event in json.loads(submissions[0][0])["events"]]
                self.assertEqual(changes[-1], {"op": "delete", "key": {"type": "text", "value": "line\r\nx"}})
                compare_report()

                key_file.write_text(json.dumps({"type": "text", "value": "line\r\nx"}), encoding="utf-8")
                deleted = daemon_command(daemon, "inspect-source-key", "--runtime-dir", runtime,
                                         "--source", source, "--key-file", key_file)
                self.assertEqual((deleted["state"], deleted["revision"]), ("deleted", "2"))

    def test_named_text_key_declared_width_and_collation_fail_before_installation(self):
        mapping = self.create_text_key_source()
        sql(PSQL, 'ALTER TABLE "Warehouse Read"."Product Items" ALTER COLUMN "Title" TYPE varchar(17)')
        self.install(mapping, outbox_schema="product_feed", error="totaling at most 32 declared characters")
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('product_feed') IS NULL)"))
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Product Items" ALTER COLUMN "Title" TYPE varchar(16),
                ALTER COLUMN "SKU" TYPE varchar(16) COLLATE pg_catalog."default";
        """)
        self.install(mapping, outbox_schema="product_feed", error='VARCHAR primary key with COLLATE "C"')
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('product_feed') IS NULL)"))
        sql(PSQL, 'ALTER TABLE "Warehouse Read"."Product Items" ALTER COLUMN "SKU" TYPE varchar(16) COLLATE "C"')
        self.install(mapping, error="VARCHAR primary keys require a custom outbox_schema")
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))
        self.install(mapping, outbox_schema="product_feed")
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Product Items"
            ALTER COLUMN "SKU" TYPE varchar(16) COLLATE pg_catalog."default";
        """)
        rejected = sql(PSQL, 'INSERT INTO "Warehouse Read"."Product Items" VALUES (\'sku\', NULL, 1)', check=False)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn('VARCHAR primary key with COLLATE "C"', rejected.stderr)
        self.assertEqual(self.pg("SELECT to_json(position) FROM product_feed.feed"), 0)

    def test_text_capture_refuses_changed_outbox_key_order(self):
        mapping = self.create_text_key_source()
        sql(PSQL, '''INSERT INTO "Warehouse Read"."Product Items" VALUES ('A', NULL, 1), ('a', NULL, 2)''')
        self.install(mapping, outbox_schema="product_feed")
        sql(PSQL, 'ALTER TABLE product_feed.change_log ALTER COLUMN id TYPE text COLLATE pg_catalog."default"')
        with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
            postgres_outbox.prepare_catalog(self.pg, str(uuid4()), "products", outbox_schema="product_feed")
        rejected = sql(PSQL, """
            BEGIN;
            UPDATE "Warehouse Read"."Product Items" SET "On Hand" = 10 WHERE "SKU" = 'A';
            DELETE FROM "Warehouse Read"."Product Items" WHERE "SKU" = 'a';
            COMMIT;
        """, check=False)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn("RowVane text outbox key type or ordering changed", rejected.stderr)
        self.assertEqual(self.pg("SELECT to_json(position) FROM product_feed.feed"), 1)
        self.assertEqual(self.pg('SELECT json_agg("On Hand" ORDER BY "SKU") FROM "Warehouse Read"."Product Items"'), [1, 2])
        sql(PSQL, 'ALTER TABLE product_feed.change_log ALTER COLUMN id TYPE text COLLATE pg_catalog."C"')
        sql(PSQL, '''DELETE FROM "Warehouse Read"."Product Items" WHERE "SKU" = 'a' ''')
        self.assertEqual(self.pg("SELECT to_json(id) FROM product_feed.change_log WHERE position = 2"), "a")

    def test_text_log_ddl_waits_behind_a_checked_read(self):
        mapping = self.create_text_key_source()
        self.install(mapping, outbox_schema="product_feed")
        command = [PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--file=-"]
        with (ThreadPoolExecutor(max_workers=1) as workers,
              subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as reader):
            try:
                reader.stdin.write("""
                    BEGIN READ ONLY;
                    DO $$ BEGIN PERFORM product_feed.checked_projection(); END $$;
                    SELECT 'pinned';
                """)
                reader.stdin.flush()
                self.assertTrue(select.select([reader.stdout], [], [], 5)[0], "text log check did not finish")
                self.assertEqual(reader.stdout.readline().strip(), "pinned")
                ddl = workers.submit(sql, PSQL, """
                    ALTER TABLE product_feed.change_log ALTER COLUMN id TYPE text COLLATE pg_catalog."default";
                """)
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    waiting = self.pg("""
                        SELECT to_json(count(*)) FROM pg_locks
                        WHERE relation = 'product_feed.change_log'::regclass
                          AND mode = 'AccessExclusiveLock' AND NOT granted
                    """)
                    if waiting == 1:
                        break
                    if ddl.done():
                        self.fail("outbox ordering changed before the checked read released its lock")
                    time.sleep(.025)
                else:
                    self.fail("outbox schema change did not wait for the checked read")
                reader.stdin.write("COMMIT;\n")
                reader.stdin.close()
                self.assertEqual(reader.wait(timeout=5), 0)
                ddl.result(timeout=5)
                with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                    postgres_outbox.prepare_catalog(self.pg, str(uuid4()), "products", outbox_schema="product_feed")
            finally:
                if reader.poll() is None:
                    reader.kill()
                    reader.wait(timeout=5)

    def test_text_log_secondary_unique_index_cannot_suppress_a_distinct_key(self):
        if not self.pg("SELECT to_json(EXISTS (SELECT FROM pg_collation WHERE collprovider = 'i'))"):
            self.skipTest("PostgreSQL lacks ICU collations for the distinct-key regression")
        mapping = self.create_text_key_source()
        self.install(mapping, outbox_schema="product_feed")
        sql(PSQL, """
            CREATE COLLATION "Warehouse Read".fold_case
                (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
            CREATE UNIQUE INDEX unexpected_case_fold ON product_feed.change_log
                (position, id COLLATE "Warehouse Read".fold_case);
        """)
        insert = '''INSERT INTO "Warehouse Read"."Product Items" VALUES ('A', NULL, 1), ('a', NULL, 2)'''
        refused = sql(PSQL, insert, check=False)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("unexpected_case_fold", refused.stderr)
        self.assertEqual(self.pg("SELECT to_json(position) FROM product_feed.feed"), 0)
        self.assertEqual(self.pg('SELECT to_json(count(*)) FROM "Warehouse Read"."Product Items"'), 0)
        sql(PSQL, "DROP INDEX product_feed.unexpected_case_fold")
        sql(PSQL, insert)
        self.assertEqual(self.pg("SELECT json_agg(id ORDER BY id) FROM product_feed.change_log"), ["A", "a"])

    def test_text_key_bootstrap_preserves_bounded_positions_and_final_images(self):
        mapping = self.create_text_key_source()
        sql(PSQL, r"""
            INSERT INTO "Warehouse Read"."Product Items"
            SELECT repeat(U&'\+01F389', 12) || lpad(n::text, 4, '0'), repeat(U&'\+01F389', 16), n
            FROM generate_series(2001, 1, -1) AS g(n);
        """)
        self.install(mapping, outbox_schema="product_feed")
        self.assertEqual(self.pg("""
            SELECT json_agg(json_build_array(position, count, min, max) ORDER BY position)
            FROM (SELECT position, count(*), min(right(id, 4)), max(right(id, 4))
                  FROM product_feed.change_log GROUP BY position) p
        """), [[1, 1000, "0001", "1000"], [2, 1000, "1001", "2000"], [3, 1, "2001", "2001"]])
        refused = sql(PSQL, """
            UPDATE "Warehouse Read"."Product Items" SET "On Hand" = -1 WHERE "On Hand" <= 1001;
        """, check=False)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("at most 1000 distinct", refused.stderr)
        self.assertEqual(self.pg("SELECT to_json(position) FROM product_feed.feed"), 3)
        self.assertEqual(self.pg('SELECT to_json(min("On Hand")) FROM "Warehouse Read"."Product Items"'), 1)

        sql(PSQL, r"""
            BEGIN;
            UPDATE "Warehouse Read"."Product Items" SET "On Hand" = 4004 WHERE "On Hand" = 1;
            DELETE FROM "Warehouse Read"."Product Items" WHERE "On Hand" = 4004;
            INSERT INTO "Warehouse Read"."Product Items" VALUES (repeat(U&'\+01F389', 12) || '0001', NULL, 45);
            DELETE FROM "Warehouse Read"."Product Items" WHERE "On Hand" = 1001;
            COMMIT;
        """)
        self.assertEqual(self.pg("""
            SELECT json_agg(json_build_array(right(id, 4), image->'on_hand') ORDER BY id)
            FROM product_feed.change_log WHERE position = 4
        """), [["0001", 45], ["1001", None]])

        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        table, view = str(uuid4()), str(uuid4())
        named = {"mapped": True, "outbox_schema": "product_feed"}
        manifest = postgres_outbox.prepare_catalog(self.pg, table, "products", outbox_schema="product_feed")
        with tempfile.TemporaryDirectory(prefix="rowvane-bounded-text-key-") as directory:
            root = Path(directory)
            path, runtime = root / "manifest.json", root / "runtime"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()

                def send(method, route, payload=None):
                    code, document = request(session, method, route, payload)
                    self.assertEqual(code, 200, document)
                    return document

                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                send("POST", "/catalog/views", {"view_id": view, "name": "stock_summary",
                     "sql": "SELECT COUNT(*) AS items, SUM(on_hand) AS quantity FROM products"})
                positions = []
                drained = drain(self.pg, send, table, positions.append, **named)
                self.assertEqual([position["confirmed_position"] for position in positions], ["1", "2", "3", "4"])
                self.assertEqual(drained["rowvane_offset"], "4")
                result = send("GET", f"/views/{view}/snapshot")["rows"]
                expected = self.pg('''
                    SELECT json_build_array(count(*)::text, sum("On Hand")::text)
                    FROM "Warehouse Read"."Product Items"
                ''')
                self.assertEqual([[cell["value"] for cell in row["values"]] for row in result], [expected])

    def test_named_text_key_preserves_legacy_integer_receipt_shape(self):
        source = str(uuid4())
        integer = postgres_outbox.batch(source, 3, 3, [
            {"id": 17, "image": None}, {"id": 9007199254740993, "image": {
                "id": 9007199254740993, "customer_id": 4, "amount_minor": None,
            }},
        ], None)
        self.assertEqual(integer["events"], [
            {"revision": "3", "change": {"op": "delete", "key": {"type": "int64", "value": "17"}}},
            {"revision": "3", "change": {"op": "upsert", "row": [
                {"type": "int64", "value": "9007199254740993"}, {"type": "int64", "value": "4"},
                {"type": "int64", "value": None},
            ]}},
        ])
        for invalid in (None, 17, "NUL\0", "a" * 33):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                postgres_outbox.batch(source, 1, 1, [{"id": invalid, "image": None}], None,
                                      (("sku", "text", False),))

    def test_named_watcher_role_can_deliver_without_source_or_other_feed_privileges(self):
        if not self.pg("SELECT to_json(rolsuper OR rolcreaterole) FROM pg_roles WHERE rolname = current_user"):
            self.skipTest("disposable PostgreSQL test role lacks CREATEROLE")
        self.install_named_feeds()
        role = f"rv_watcher_{uuid4().hex}"
        sql(PSQL, f"CREATE ROLE {role} NOLOGIN; GRANT {role} TO CURRENT_USER;")
        self.addCleanup(sql, PSQL, f"DROP OWNED BY {role}; DROP ROLE {role};")
        sql(PSQL, f"""
            GRANT USAGE ON SCHEMA inventory_feed TO {role};
            GRANT SELECT ON inventory_feed.feed, inventory_feed.change_log, inventory_feed.consumer TO {role};
            GRANT EXECUTE ON FUNCTION inventory_feed.checked_projection(boolean) TO {role};
        """)

        def as_watcher(statement):
            return self.pg(f"SET ROLE {role}; {statement}")

        self.assertEqual(as_watcher("""
            SELECT json_build_array(has_schema_privilege(current_user, 'supplier_feed', 'USAGE'),
                has_schema_privilege(current_user, 'Warehouse Read', 'USAGE'),
                has_function_privilege(current_user, 'inventory_feed.record_change(bigint,jsonb)', 'EXECUTE'),
                has_table_privilege(current_user, 'inventory_feed.feed', 'UPDATE'),
                has_table_privilege(current_user, 'inventory_feed.change_log', 'DELETE'))
        """), [False, False, False, False, False])
        table = str(uuid4())
        named = {"mapped": True, "outbox_schema": "inventory_feed"}
        manifest = postgres_outbox.prepare_catalog(as_watcher, table, "inventory", outbox_schema="inventory_feed")
        with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
            postgres_outbox.prepare_catalog(as_watcher, str(uuid4()), "supplier", outbox_schema="supplier_feed")
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()

        with tempfile.TemporaryDirectory(prefix="rowvane-watcher-role-") as directory:
            root = Path(directory)
            path, runtime = root / "manifest.json", root / "runtime"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.fresh_daemon(runtime) as restart:
                session = restart()

                def send(method, route, payload=None):
                    code, document = request(session, method, route, payload)
                    self.assertEqual(code, 200, document)
                    return document

                def position():
                    return self.pg("SELECT COALESCE(json_agg(confirmed_position), '[]') FROM inventory_feed.consumer")

                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--manifest", path)
                self.assertEqual(postgres_outbox.inspect_outbox(as_watcher, send, table, **named)["state"], "prepared")
                requirements = postgres_outbox.report_requirements(as_watcher, send, [("inventory_feed", table)])
                self.assertEqual(requirements["positions"], [{
                    "source_id": manifest["sources"][0]["source_id"], "epoch": "1", "partition": 0, "min_offset": "1",
                }])
                with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                    postgres_outbox.report_requirements(as_watcher, send, [
                        ("inventory_feed", table), ("supplier_feed", str(uuid4())),
                    ])
                with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                    drain(as_watcher, send, table, **named)
                self.assertEqual(position(), [])
                source = manifest["sources"][0]["source_id"]
                remote = send("GET", f"/sources/{source}/partitions/0")
                self.assertEqual(remote["high_water"], "0")

                sql(PSQL, f"""
                    GRANT INSERT (singleton, feed_id, instance_id, table_id),
                          UPDATE (confirmed_position, rowvane_offset) ON inventory_feed.consumer TO {role};
                """)
                self.assertEqual(drain(as_watcher, send, table, **named)["confirmed_position"], "1")
                self.correct_inventory()
                self.assertEqual(drain(as_watcher, send, table, **named)["confirmed_position"], "2")
                with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                    drain(as_watcher, send, table, prune_confirmed=True, **named)
                self.assertEqual(position(), [2])
                self.assertEqual(self.pg("SELECT json_agg(DISTINCT position) FROM inventory_feed.change_log"), [1, 2])

                sql(PSQL, f"GRANT DELETE ON inventory_feed.change_log TO {role};")
                drain(as_watcher, send, table, prune_confirmed=True, **named)
                self.assertEqual(self.pg("SELECT json_agg(DISTINCT position) FROM inventory_feed.change_log"), [2])
                self.assertEqual(self.pg("SELECT to_json(count(*)) FROM supplier_feed.change_log"), 1)
                self.assertEqual(self.pg("SELECT to_json(count(*)) FROM supplier_feed.consumer"), 0)
