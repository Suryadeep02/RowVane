"""Exercise bounded JSON Lines conversion and the native snapshot import path."""
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zlib
from uuid import uuid4
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "examples/jsonl_snapshot.py"
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()
sys.path.insert(0, str(ROOT / "examples"))
from revenue_integration import daemon_command, request, wait_for_session

SCHEMA = {
    "name": "sales", "primary_key": "id", "columns": [
        {"name": "region", "type": "text", "nullable": True},
        {"name": "id", "type": "int64", "nullable": False},
        {"name": "quantity", "type": "int64", "nullable": False},
        {"name": "amount", "type": "decimal(28,4)", "nullable": True},
        {"name": "seen", "type": "timestamp_utc", "nullable": True},
        {"name": "active", "type": "bool", "nullable": True},
    ],
}
# Deliberately use raw JSON tokens: the precision of these values is lost by a float parser.
ROWS = (
    '{"id":-9223372036854775808,"amount":9007199254740993.0001,"quantity":9007199254740993, '
    '"region":"\\uFEFFé\\r\\n\\\"quote\\\"","seen":"1969-12-31T23:59:59.999999Z","active":true}\r\n'
    '{"id":9223372036854775807,"region":"null","quantity":2,"amount":null,"seen":null,"active":false}\n'
    '{"id":0,"region":null,"quantity":3,"amount":-1.0000,"seen":-1,"active":null}\n'
    '{"id":1,"region":null,"quantity":4,"amount":2.0000,"seen":"1970-01-01T00:59:59.999999+01:00","active":null}'
).encode("utf-8")
EXPECTED_CSV = (
    '"region","id","quantity","amount","seen","active"\n'
    '"\ufeffé\r\n""quote""","-9223372036854775808","9007199254740993","9007199254740993.0001",'
    '"1969-12-31T23:59:59.999999Z","true"\n'
    '"null","9223372036854775807","2",null,null,"false"\n'
    'null,"0","3","-1.0000","-1",null\n'
    'null,"1","4","2.0000","1970-01-01T00:59:59.999999+01:00",null\n'
).encode("utf-8")


class JsonlSnapshotTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.schema = self.root / "reviewed.schema.json"
        self.schema.write_text(json.dumps(SCHEMA, ensure_ascii=False), encoding="utf-8")
        self.input = self.root / "rows.jsonl"
        self.output = self.root / "extract"

    def command(self):
        return subprocess.run([sys.executable, "-B", HELPER, "--schema", self.schema,
                               "--input", self.input, "--output", self.output],
                              capture_output=True, timeout=25)

    def assert_success(self):
        result = self.command()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o700)
        self.assertEqual({path.name for path in self.output.iterdir()}, {"schema.json", "snapshot.csv"})
        self.assertTrue(all(path.stat().st_mode & 0o777 == 0o600 for path in self.output.iterdir()))
        self.assertEqual((self.output / "schema.json").read_bytes(), self.schema.read_bytes())
        summary = json.loads(result.stdout)
        csv = (self.output / "snapshot.csv").read_bytes()
        self.assertEqual(summary["csv_sha256"], sha256(csv).hexdigest())
        self.assertEqual(summary["schema_sha256"], sha256(self.schema.read_bytes()).hexdigest())
        self.assertEqual(summary["csv_bytes"], str(len(csv)))
        self.assertNotIn(b"9007199254740993", result.stdout)
        self.assertFalse(list(self.root.glob("*.partial")))
        return csv, summary

    def assert_refused(self):
        result = self.command()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(result.stdout, b"")
        self.assertNotIn(b"Traceback", result.stderr)
        self.assertNotIn(b"private-value", result.stderr)
        self.assertFalse(self.output.exists())
        self.assertFalse(list(self.root.glob("*.partial")))

    def test_plain_and_gzip_preserve_exact_cells(self):
        for zipped in (False, True):
            with self.subTest(zipped=zipped):
                self.output = self.root / f"extract-{zipped}"
                if zipped:
                    self.input = self.root / "rows.jsonl.gz"
                    # A complete concatenated gzip stream can span multiple export members.
                    split = len(ROWS) // 2
                    self.input.write_bytes(gzip.compress(ROWS[:split]) + gzip.compress(ROWS[split:]))
                else:
                    self.input.write_bytes(ROWS)
                csv, summary = self.assert_success()
                self.assertEqual(csv, EXPECTED_CSV)
                self.assertEqual(summary["rows"], "4")

    def test_empty_file_publishes_header_only(self):
        self.input = self.root / "rows.jsonl.gz"
        self.input.write_bytes(gzip.compress(b""))
        csv, summary = self.assert_success()
        self.assertEqual(csv, b'"region","id","quantity","amount","seen","active"\n')
        self.assertEqual(summary["rows"], "0")

    def test_nonflat_missing_extra_duplicate_or_wrong_type_refuses_all_output(self):
        first, _, _ = ROWS.partition(b"\r\n")
        cases = (
            b'[]', b'null', b'{}', b'\n', b'\xff',
            first.replace(b'"id":', b'"private-value":0,"id":'),
            first.replace(b'"id":', b'"id":1,"\\u0069d":'),
            first.replace(b'"active":true', b'"active":{"private-value":0}'),
            first.replace(b'"active":true', b'"active":"true"'),
            first.replace(b'"active":true', b'"active":1'),
            first.replace(b'"quantity":9007199254740993', b'"quantity":"9007199254740993"'),
            first.replace(b'"quantity":9007199254740993', b'"quantity":9007199254740993.0'),
            first.replace(b'"quantity":9007199254740993', b'"quantity":9223372036854775808'),
            first.replace(b'"quantity":9007199254740993', b'"quantity":null'),
            first.replace(b'"quantity":9007199254740993', b'"quantity":NaN'),
            first.replace(b'"id":-9223372036854775808', b'"id":-0'),
            first.replace(b'9007199254740993.0001', b'9007199254740993.00010'),
            first.replace(b'9007199254740993.0001', b'9.0071992547409930001e15'),
            first.replace(b'9007199254740993.0001', b'1234567890123456789012345.0001'),
            first.replace(b'9007199254740993.0001', b'-0.0000'),
            first.replace(b'1969-12-31T23:59:59.999999Z', b'1969-02-30T23:59:59Z'),
            first.replace(b'1969-12-31T23:59:59.999999Z', b'1969-12-31T23:59:59'),
            first.replace(b'1969-12-31T23:59:59.999999Z', b'1969-12-31T23:59:59-00:00'),
            first.replace(b'1969-12-31T23:59:59.999999Z', b'1969-12-31T23:59:59.0000001Z'),
            first.replace(b'"region":"', b'"region":"\\ud800'),
            first.replace(b'"region":"', b'"region":"' + b'x' * 16_385),
            first.replace(b',"active":true', b''),
        )
        for number, invalid in enumerate(cases):
            with self.subTest(case=number):
                self.input.write_bytes(first.replace(b'"id":-9223372036854775808', b'"id":-9') + b'\n' + invalid)
                self.assert_refused()

    def test_duplicate_typed_key_refuses_after_valid_prefix(self):
        first = ROWS.partition(b"\r\n")[0]
        self.input.write_bytes(first + b"\n" + first)
        self.assert_refused()

    def test_gzip_truncated_crc_or_malformed_refuses_without_publication(self):
        self.input = self.root / "rows.jsonl.gz"
        compressed = gzip.compress(ROWS)
        bad_crc = compressed[:-8] + bytes([compressed[-8] ^ 1]) + compressed[-7:]
        for bad in (b"", b"plain text", compressed[:-1], bad_crc, compressed + b"garbage",
                    compressed + gzip.compress(b'{}')[:-3]):
            with self.subTest(size=len(bad)):
                self.input.write_bytes(bad)
                self.assert_refused()

    def test_gzip_member_header_flags_and_crc_are_validated(self):
        self.input = self.root / "rows.jsonl.gz"
        split = len(ROWS) // 2
        for prefix, content in ((b"", ROWS), (gzip.compress(ROWS[:split]), ROWS[split:])):
            compressed = gzip.compress(content)
            header = compressed[:3] + b"\x02" + compressed[4:10]
            valid_crc = (zlib.crc32(header) & 65535).to_bytes(2, "little")
            invalid_crc = bytes([valid_crc[0] ^ 1]) + valid_crc[1:]
            for number, corrupt in enumerate((header + invalid_crc + compressed[10:],
                                               compressed[:3] + b"\x20" + compressed[4:])):
                with self.subTest(member=2 if prefix else 1, case=number):
                    self.output = self.root / f"refused-{bool(prefix)}-{number}"
                    self.input.write_bytes(prefix + corrupt)
                    self.assert_refused()
        self.output = self.root / "valid-header"
        # A valid optional name plus header CRC can be split across compressed reads.
        compressed = gzip.compress(ROWS)
        header = compressed[:3] + b"\x0a" + compressed[4:10] + b"n" * 65_536 + b"\0"
        crc = (zlib.crc32(header) & 65535).to_bytes(2, "little")
        self.input.write_bytes(header + crc + compressed[10:])
        csv, summary = self.assert_success()
        self.assertEqual(csv, EXPECTED_CSV)
        self.assertEqual(summary["rows"], "4")

    def test_malformed_reviewed_schema_is_never_published(self):
        self.input.write_bytes(b"")
        for document in (
            {**SCHEMA, "unreviewed": True}, {**SCHEMA, "primary_key": "region"},
            {**SCHEMA, "columns": SCHEMA["columns"] + [SCHEMA["columns"][0]]},
            {**SCHEMA, "columns": [{**column, "type": "decimal(29,4)"} if column["name"] == "amount"
                                    else column for column in SCHEMA["columns"]]},
            {**SCHEMA, "columns": [{**column, "type": "int128"} if column["name"] == "amount"
                                    else column for column in SCHEMA["columns"]]},
            {**SCHEMA, "columns": [{**column, "nullable": 1} if column["name"] == "amount"
                                    else column for column in SCHEMA["columns"]]},
        ):
            with self.subTest(document=document):
                self.schema.write_text(json.dumps(document), encoding="utf-8")
                self.assert_refused()
        self.schema.write_text(json.dumps(SCHEMA).replace('"primary_key":', '"primary_key":"id","primary_key":'),
                               encoding="utf-8")
        self.assert_refused()

    def test_existing_destination_is_never_replaced(self):
        self.input.write_bytes(ROWS)
        self.output.mkdir()
        marker = self.output / "keep"
        marker.write_bytes(b"untouched")
        result = self.command()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(list(self.output.iterdir()), [marker])
        self.assertEqual(marker.read_bytes(), b"untouched")
        self.assertFalse(list(self.root.glob("*.partial")))

    @unittest.skipUnless(sys.platform == "darwin", "requires native Darwin ACLs")
    def test_inherited_acl_refuses_before_writing_or_publishing_snapshot(self):
        self.input.write_bytes(ROWS)
        parent = self.root / "acl-parent"
        parent.mkdir()
        self.output = parent / "extract"
        subprocess.run([
            "/bin/chmod", "+a", "everyone allow list,search,readattr,file_inherit,directory_inherit", parent,
        ], check=True, capture_output=True)
        self.assert_refused()
        self.assertEqual(list(parent.iterdir()), [])

    def test_raw_file_and_line_limits_refuse(self):
        with self.input.open("wb") as stream:
            stream.truncate(16 * 1024 * 1024 + 1)
        self.assert_refused()
        self.input.write_bytes(b" " * (1024 * 1024 + 1))
        self.assert_refused()

    def test_text_keys_use_exact_decoded_strings(self):
        self.schema.write_text(json.dumps({"name": "items", "primary_key": "id", "columns": [
            {"name": "id", "type": "text", "nullable": False},
        ]}), encoding="utf-8")
        self.input.write_bytes(b'{"id":"null"}\n{"id":""}\n{"id":"0001"}\n{"id":"1"}\n')
        csv, summary = self.assert_success()
        self.assertEqual(csv, b'"id"\n"null"\n""\n"0001"\n"1"\n')
        self.assertEqual(summary["rows"], "4")
        self.output = self.root / "refused"
        self.input.write_bytes(b'{"id":"a"}\n{"id":"\\u0061"}\n')
        self.assert_refused()

    def test_gzip_expanded_limit_and_csv_output_limit(self):
        self.schema.write_text(json.dumps({"name": "items", "primary_key": "id", "columns": [
            {"name": "id", "type": "int64", "nullable": False},
            {"name": "note", "type": "text", "nullable": False},
        ]}), encoding="utf-8")
        self.input = self.root / "rows.jsonl.gz"
        with gzip.open(self.input, "wb") as stream:
            padding = b" " * (1024 * 1024 - 100)
            for index in range(65):
                stream.write(json.dumps({"id": index, "note": "x"}).encode() + padding + b"\n")
        self.assert_refused()
        # At most 16 KiB of UTF-8 in each cell; CSV quoting expands every quote.
        with gzip.open(self.input, "wb") as stream:
            for index in range(530):
                stream.write(json.dumps({"id": index, "note": '"' * 16_384}).encode() + b"\n")
        self.assert_refused()

    def test_row_limit_refuses_100001st_key(self):
        self.schema.write_text(json.dumps({"name": "items", "primary_key": "id", "columns": [
            {"name": "id", "type": "int64", "nullable": False},
        ]}), encoding="utf-8")
        with self.input.open("wb") as stream:
            for index in range(100_000):
                stream.write(f'{{"id":{index}}}\n'.encode())
        csv, summary = self.assert_success()
        self.assertEqual(summary["rows"], "100000")
        self.assertTrue(csv.endswith(b'"99999"\n'))
        with self.input.open("ab") as stream:
            stream.write(b'{"id":100000}\n')
        self.output = self.root / "too-many"
        self.assert_refused()

    def test_late_empty_destination_refuses_without_replacing_or_leaking_stage(self):
        from examples import jsonl_snapshot
        self.input.write_bytes(ROWS)
        publish = jsonl_snapshot.publish_directory

        def concurrent_destination(parent, temporary, name):
            os.mkdir(name, 0o700, dir_fd=parent)
            publish(parent, temporary, name)

        with patch.object(jsonl_snapshot, "publish_directory", side_effect=concurrent_destination):
            with self.assertRaises(jsonl_snapshot.SnapshotError):
                jsonl_snapshot.convert_snapshot(self.schema, self.input, self.output)
        self.assertTrue(self.output.is_dir())
        self.assertEqual(list(self.output.iterdir()), [])
        self.assertFalse(list(self.root.glob("*.partial")))

    @unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
    def test_export_import_and_native_grouped_sum(self):
        self.input = self.root / "rows.jsonl.gz"
        self.input.write_bytes(gzip.compress(ROWS))
        self.assert_success()
        plan = self.root / "snapshot.plan.json"
        data = self.root / "data"
        runtime = self.root / "runtime"
        runtime.mkdir(mode=0o700)
        daemon_command(DAEMON, "prepare-csv-snapshot", "--schema", self.output / "schema.json",
                       "--input", self.output / "snapshot.csv", "--output", plan)
        daemon_command(DAEMON, "init", "--data-dir", data)
        process = subprocess.Popen([DAEMON, "serve", "--data-dir", data, "--runtime-dir", runtime,
                                    "--bind", "127.0.0.1:0"], stdout=subprocess.DEVNULL)
        try:
            session = wait_for_session(runtime, process)
            daemon_command(DAEMON, "apply-catalog", "--runtime-dir", runtime, "--plan", plan)
            views = []
            for name, sql, expected in (
                ("totals", "SELECT region,SUM(quantity) AS total FROM sales GROUP BY region",
                 [[None, "7"], ["null", "2"], ['\ufeffé\r\n"quote"', "9007199254740993"]]),
                ("typed", "SELECT id,amount,seen,active FROM sales",
                 [["-9223372036854775808", "9007199254740993.0001", "-1", True],
                  ["0", "-1.0000", "-1", None], ["1", "2.0000", "-1", None],
                  ["9223372036854775807", None, None, False]]),
            ):
                view = str(uuid4())
                status, result = request(session, "POST", "/catalog/views", {"view_id": view, "name": name, "sql": sql})
                self.assertEqual(status, 200, result)
                views.append((view, expected))
            daemon_command(DAEMON, "ingest-live-file", "--runtime-dir", runtime, "--plan", plan,
                           "--input", self.output / "snapshot.csv")
            for view, expected in views:
                status, snapshot = request(session, "GET", f"/views/{view}/snapshot")
                self.assertEqual(status, 200, snapshot)
                self.assertEqual([[cell["value"] for cell in row["values"]] for row in snapshot["rows"]], expected)
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)


if __name__ == "__main__":
    unittest.main()
