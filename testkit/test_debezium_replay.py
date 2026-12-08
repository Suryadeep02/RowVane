"""Run with ROWVANE_DAEMON=target/debug/rowvane-daemon python3 -B -m unittest discover -s testkit -p test_debezium_replay.py."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "examples"))
from debezium_replay import replay, transactions
from revenue_integration import daemon_command, request, wait_for_session

CAPTURE = ROOT / "examples/debezium_orders.ndjson"
TABLE = "11111111-1111-4111-8111-111111111111"
COLLECTION = "public.orders"
TABLE_DEFINITION = json.loads((ROOT / "fixtures/revenue.json").read_text())["tables"][1]["definition"]


def records():
    return [json.loads(line) for line in CAPTURE.read_bytes().splitlines()]


def encode(document):
    return b"".join(json.dumps(line).encode() + b"\n" for line in document)


class CaptureTest(unittest.TestCase):
    def test_rejects_a_capture_spliced_across_connector_origins(self):
        spliced = records()
        for record in spliced:
            for change in record["changes"]:
                if change["value"] is not None:
                    change["value"]["source"].update(name="orders_a", db="shop_a")
        for change in spliced[-1]["changes"]:
            if change["value"] is not None:
                change["value"]["source"].update(name="orders_b", db="shop_b")
        with self.assertRaisesRegex(RuntimeError, "one PostgreSQL connector and database"):
            list(transactions(encode(spliced), COLLECTION, TABLE_DEFINITION))

    def test_transaction_boundaries_tombstones_and_same_key_updates(self):
        first, update, last = transactions(CAPTURE.read_bytes(), COLLECTION, TABLE_DEFINITION)
        self.assertEqual([first[0], update[0], last[0]], [101, 650, 910])
        self.assertEqual(len(first[1]), 2)
        self.assertEqual(len(update[1]), 1)
        self.assertEqual(update[1][0]["change"]["row"][2]["value"], "4700")
        self.assertEqual(update[1][0]["revision"], "650")
        self.assertEqual(len(last[1]), 2)
        self.assertEqual(last[1][0]["change"], {"op": "delete", "key": {"type": "int64", "value": "102"}})
        self.assertIsNone(last[1][1]["change"]["row"][2]["value"])

    def test_postgres_transaction_id_suffix_varies_by_event_position(self):
        captured = records()
        for record in captured:
            xid = record["end"]["id"].split(":")[0]
            for message in record["changes"]:
                if message["value"] is not None:
                    value = message["value"]
                    value["transaction"]["id"] = f"{xid}:{value['source']['lsn']}"
        self.assertEqual([lsn for lsn, _ in transactions(encode(captured), COLLECTION, TABLE_DEFINITION)],
                         [101, 650, 910])

    def test_rejects_incomplete_or_misordered_transactions(self):
        incomplete = records()
        incomplete[0]["changes"].pop()
        reordered = records()
        reordered[0]["changes"].reverse()
        wrong_key = records()
        wrong_key[0]["changes"][0]["key"]["id"] = 999
        incomplete_image = records()
        incomplete_image[0]["changes"][0]["value"]["after"].pop("amount_minor")
        unexpected_tombstone = records()
        unexpected_tombstone[2]["changes"][1]["key"]["id"] = 999
        mixed = records()
        mixed[1]["end"]["data_collections"].append({"data_collection": "public.other", "event_count": 1})
        wrong_xid = records()
        wrong_xid[0]["changes"][0]["value"]["transaction"]["id"] = "29:95"
        for index, malformed in enumerate([incomplete, reordered, wrong_key, incomplete_image,
                                             unexpected_tombstone, mixed, wrong_xid, list(reversed(records()))]):
            with self.subTest(index=index), self.assertRaises(RuntimeError):
                list(transactions(encode(malformed), COLLECTION, TABLE_DEFINITION))


class NativeReplayTest(unittest.TestCase):
    def test_commit_then_process_crash_before_local_checkpoint(self):
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-debezium-test-") as directory:
            root = Path(directory)
            runtime, state, data = (root / name for name in ("runtime", "progress", "data"))
            runtime.mkdir(mode=0o700)
            state.mkdir(mode=0o700)
            daemon_command(daemon, "demo-init", "--sample", "revenue", "--data-dir", data)
            process = subprocess.Popen([daemon, "serve", "--data-dir", data, "--runtime-dir", runtime,
                                        "--bind", "127.0.0.1:0"], stdout=subprocess.DEVNULL)
            try:
                session = wait_for_session(runtime, process)
                self.check_native_replay(root, state, session)
            finally:
                process.terminate()
                process.wait(timeout=10)

    def check_native_replay(self, root, state, session):
        def send(method, path, payload=None):
            status, document = request(session, method, path, payload)
            self.assertEqual(status, 200, f"{method} {path}")
            return document

        source, view = str(uuid4()), str(uuid4())
        source_route = f"/sources/{source}/partitions/0"
        view_route = f"/views/{view}/snapshot"
        send("POST", "/catalog/views", {"view_id": view, "name": "orders_capture",
              "sql": "SELECT id, customer_id, amount_minor FROM orders"})
        initial_commit = send("GET", "/status")["published_commit"]
        malformed = records()
        malformed[1]["end"]["data_collections"].append({"data_collection": "public.other", "event_count": 1})
        invalid = root / "mixed.ndjson"
        invalid.write_bytes(encode(malformed))
        with self.assertRaisesRegex(RuntimeError, "single-table"):
            replay(send, invalid, state, TABLE, source, COLLECTION)
        self.assertEqual(send("GET", "/status")["published_commit"], initial_commit)
        self.assertEqual(send("GET", view_route)["rows"], [])

        session_path = root / "runtime/session.json"
        # The test worker exits immediately after the daemon acknowledges offset 2.
        # Only this process loses its result. The daemon remains alive.
        child = subprocess.run([sys.executable, "-B", __file__, "crash-worker", session_path, state, source],
                               capture_output=True, text=True, timeout=30)
        self.assertEqual(child.returncode, 73, child.stderr)
        self.assertEqual(send("GET", source_route)["high_water"], "2")
        checkpoint = json.loads((state / "checkpoint.json").read_text())
        self.assertEqual(checkpoint["confirmed_offset"], "1")
        self.assertEqual(checkpoint["upstream_lsn"], "101")
        observed = []

        def inspect_send(method, path, payload=None):
            response = send(method, path, payload)
            if path == "/source-batches":
                observed.append((response["receipt"]["offset"], response["replayed_receipt"]))
            return response

        result = replay(inspect_send, CAPTURE, state, TABLE, source, COLLECTION)
        self.assertEqual(observed, [("2", True), ("3", False)])
        self.assertEqual(result["confirmed_offset"], "3")
        self.assertEqual(result["upstream_lsn"], "910")
        rows = send("GET", view_route)["rows"]
        self.assertCountEqual([[cell["value"] for cell in row["values"]] for row in rows],
                              [["101", "1", "4700"], ["103", "2", None]])
        before = send("GET", "/status")["published_commit"]
        self.assertEqual(replay(send, CAPTURE, state, TABLE, source, COLLECTION), result)
        self.assertEqual(send("GET", "/status")["published_commit"], before)
        edited = root / "edited.ndjson"
        edited.write_bytes(CAPTURE.read_bytes().replace(b"4700", b"4800"))
        with self.assertRaisesRegex(RuntimeError, "checkpoint"):
            replay(send, edited, state, TABLE, source, COLLECTION)
        self.assertEqual(send("GET", "/status")["published_commit"], before)


def crash_worker(session_file, state, source):
    session = json.loads(Path(session_file).read_text())

    def send(method, path, payload=None):
        status, document = request(session, method, path, payload)
        if status != 200:
            raise RuntimeError(f"Unexpected HTTP status {status}")
        if path == "/source-batches" and document["receipt"]["offset"] == "2":
            os._exit(73)
        return document

    replay(send, CAPTURE, Path(state), TABLE, source, COLLECTION)


if __name__ == "__main__":
    if sys.argv[1:2] == ["crash-worker"]:
        crash_worker(*sys.argv[2:])
    else:
        unittest.main()
