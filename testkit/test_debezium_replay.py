"""Run with ROWVANE_DAEMON=target/debug/rowvane-daemon python3 -B -m unittest discover -s testkit -p test_debezium_replay.py."""

import json
from hashlib import sha256
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "examples"))
from debezium_replay import replay, replay_series, transactions
from revenue_integration import daemon_command, request, wait_for_session

CAPTURE = ROOT / "examples/debezium_orders.ndjson"
TABLE = "11111111-1111-4111-8111-111111111111"
COLLECTION = "public.orders"
TABLE_DEFINITION = json.loads((ROOT / "fixtures/revenue.json").read_text())["tables"][1]["definition"]


def records():
    return [json.loads(line) for line in CAPTURE.read_bytes().splitlines()]


def encode(document):
    return b"".join(json.dumps(line).encode() + b"\n" for line in document)


def write_series(directory, captures):
    entries = []
    previous = None
    for sequence, capture in enumerate(captures, 1):
        filename = f"segment-{sequence}.ndjson"
        (directory / filename).write_bytes(capture)
        digest = sha256(capture).hexdigest()
        entries.append({"sequence": sequence, "file": filename, "sha256": digest,
                        "previous_sha256": previous})
        previous = digest
    manifest = directory / "series.json"
    manifest.write_text(json.dumps({"format": 1, "segments": entries}))
    return manifest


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

    def test_series_rejects_bad_links_and_transactions_before_any_write(self):
        fixture = records()
        first, second = encode(fixture[:1]), encode(fixture[1:2])
        foreign = records()[1]
        for change in foreign["changes"]:
            if change["value"] is not None:
                change["value"]["source"]["db"] = "different_database"
        incomplete = records()[1]
        incomplete["changes"].pop()
        with tempfile.TemporaryDirectory(prefix="rowvane-debezium-series-") as directory:
            root = Path(directory)
            state = root / "state"
            state.mkdir(mode=0o700)
            instance, run, source = (str(uuid4()) for _ in range(3))

            def send(method, path, payload=None):
                self.assertEqual(method, "GET", "Invalid series attempted a write")
                if path == "/status":
                    return {"instance_id": instance, "run_id": run, "published_commit": "0",
                            "lifecycle": "ready", "capabilities": ["ordered_sources"],
                            "limits": {"max_batch_ops": "1000", "request_bytes": 1048576}}
                self.assertEqual(path, "/catalog")
                return {"instance_id": instance, "run_id": run, "published_commit": "0",
                        "operations": [{"operation": "create_table", "catalog_id": TABLE,
                                        "definition": TABLE_DEFINITION}], "tables": []}

            for captures in ([first, encode([foreign])], [second, first],
                             [first, encode([incomplete])], [first, second[:-1]]):
                with self.subTest(captures=captures), self.assertRaises(RuntimeError):
                    replay_series(send, write_series(root, captures), state, TABLE, source, COLLECTION)
            for name in ("x" * 65536, "é" * 12000):
                oversized = records()[0]
                for change in oversized["changes"]:
                    change["value"]["source"]["name"] = name
                manifest = write_series(root, [encode([oversized])])
                with self.subTest(name_length=len(name)), self.assertRaisesRegex(RuntimeError, "checkpoint"):
                    replay_series(send, manifest, state, TABLE, source, COLLECTION)

            # Two different quoted identifiers can have the same dotted collection name.
            collection = "sales.public.orders"
            pair = records()[:2]
            for record, (schema, table) in zip(pair, [("sales.public", "orders"), ("sales", "public.orders")]):
                record["end"]["data_collections"][0]["data_collection"] = collection
                for change in record["changes"]:
                    change["value"]["source"].update(schema=schema, table=table)
            manifest = write_series(root, [encode([record]) for record in pair])
            with self.assertRaises(RuntimeError):
                replay_series(send, manifest, state, TABLE, source, collection)

            for field, value in (("sequence", 3), ("previous_sha256", "0" * 64),
                                 ("sha256", "0" * 64), ("file", "../segment-2.ndjson")):
                manifest = write_series(root, [first, second])
                document = json.loads(manifest.read_text())
                document["segments"][1][field] = value
                manifest.write_text(json.dumps(document))
                with self.subTest(field=field), self.assertRaises(RuntimeError):
                    replay_series(send, manifest, state, TABLE, source, COLLECTION)
            self.assertFalse((state / "checkpoint.json").exists())

    def test_series_rechecks_segment_bytes_after_preflight(self):
        with tempfile.TemporaryDirectory(prefix="rowvane-debezium-series-change-") as directory:
            root = Path(directory)
            state = root / "state"
            state.mkdir(mode=0o700)
            manifest = write_series(root, [encode(records()[:1])])
            instance, run, source = (str(uuid4()) for _ in range(3))
            cut = {"instance_id": instance, "run_id": run, "published_commit": "0"}

            def send(method, path, payload=None):
                if (method, path) == ("GET", "/status"):
                    return {**cut, "lifecycle": "ready", "capabilities": ["ordered_sources"],
                            "limits": {"max_batch_ops": "1000", "request_bytes": 1048576}}
                if (method, path) == ("GET", "/catalog"):
                    return {**cut, "operations": [{"operation": "create_table", "catalog_id": TABLE,
                                                   "definition": TABLE_DEFINITION}], "tables": []}
                if (method, path) == ("POST", "/sources"):
                    # Simulate replacement between validation and delivery.
                    (root / "segment-1.ndjson").write_bytes(encode(records()[1:2]))
                    return {**cut, "published_commit": "1", "source_id": source, "commit_id": "1",
                            "outcome": "committed", "replayed_receipt": False}
                if (method, path) == ("GET", f"/sources/{source}/partitions/0"):
                    return {**cut, "published_commit": "1", "epoch": "1", "partition": 0,
                            "high_water": "0", "latest_receipt": None, "partition_ended": False}
                self.fail(f"Changed segment attempted unexpected {method} {path}")

            with self.assertRaisesRegex(RuntimeError, "SHA-256"):
                replay_series(send, manifest, state, TABLE, source, COLLECTION)
            checkpoint = json.loads((state / "checkpoint.json").read_text())
            self.assertEqual(checkpoint["confirmed_offset"], "0")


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

    def test_series_appends_and_recovers_across_segment_boundaries(self):
        self.run_series(self.check_series)

    def test_series_rejects_stale_and_inconsistent_commit_receipts(self):
        self.run_series(self.check_receipts)

    def test_series_check_is_read_only_and_observes_exact_progress(self):
        self.run_series(self.check_series_read_only)

    def run_series(self, scenario):
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-debezium-series-native-") as directory:
            root = Path(directory)
            runtime, state, data = (root / name for name in ("runtime", "progress", "data"))
            runtime.mkdir(mode=0o700)
            state.mkdir(mode=0o700)
            daemon_command(daemon, "demo-init", "--sample", "revenue", "--data-dir", data)
            process = subprocess.Popen([daemon, "serve", "--data-dir", data, "--runtime-dir", runtime,
                                        "--bind", "127.0.0.1:0"], stdout=subprocess.DEVNULL)
            try:
                session = wait_for_session(runtime, process)
                scenario(root, state, session)
            finally:
                process.terminate()
                process.wait(timeout=10)

    def check_receipts(self, root, state, session):
        source = str(uuid4())
        manifest = write_series(root, [encode(records()[:2])])
        checkpoint = state / "checkpoint.json"
        first_commit = None

        def send(method, path, payload=None):
            nonlocal first_commit
            status, response = request(session, method, path, payload)
            self.assertEqual(status, 200, f"{method} {path}")
            if path == "/sources" and fault == "registration":
                return {**response, "source_id": str(uuid4())}
            if path.endswith("/partitions/0") and fault == "position":
                return {**response, "published_commit": "0"}
            if path == "/source-batches":
                if payload["offset"] == "1":
                    first_commit = response["commit_id"]
                elif fault == "stale":
                    return {**response, "commit_id": first_commit,
                            "receipt": {**response["receipt"], "commit": first_commit}}
                elif fault == "replay":
                    return {**response, "receipt": {**response["receipt"], "changed_key_count": "0"}}
                elif fault == "overflow":
                    return {**response, "published_commit": str(1 << 64)}
            return response

        for fault in ("registration", "position"):
            with self.subTest(fault=fault):
                with self.assertRaises(RuntimeError):
                    replay_series(send, manifest, state, TABLE, source, COLLECTION)
                self.assertFalse(checkpoint.exists())
        for fault in ("stale", "replay", "overflow"):
            with self.subTest(fault=fault):
                with self.assertRaises(RuntimeError):
                    replay_series(send, manifest, state, TABLE, source, COLLECTION)
                self.assertEqual(json.loads(checkpoint.read_text())["confirmed_offset"], "1")
        fault = None
        result = replay_series(send, manifest, state, TABLE, source, COLLECTION)
        self.assertEqual(result["confirmed_offset"], "2")
        self.assertEqual(result["upstream_lsn"], "650")

    def check_series_read_only(self, root, state, session):
        source = str(uuid4())
        captures = [encode([record]) for record in records()]
        manifest = write_series(root, captures)
        missing = root / "not-created"
        command = [sys.executable, "-B", ROOT / "examples/debezium_replay.py", "--runtime-dir", root / "runtime",
                   "--state-dir", missing, "--table-id", TABLE, "--source-id", source, "--collection", COLLECTION,
                   "--series-manifest", manifest, "--check-only"]

        def send(method, path, payload=None):
            status, response = request(session, method, path, payload)
            self.assertEqual(status, 200, f"{method} {path}")
            return response

        before = send("GET", "/status")["published_commit"]
        result = subprocess.run(command, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["recording"], {"valid": True, "segments": 3, "transactions": "3", "ending_lsn": "910"})
        self.assertEqual(report["progress"]["source_state"], "unregistered")
        self.assertIsNone(report["progress"]["local_confirmed_offset"])
        self.assertIsNone(report["progress"]["remote_offset"])
        self.assertEqual(report["progress"]["published_commit"], before)
        self.assertFalse(missing.exists())
        self.assertEqual(send("GET", "/status")["published_commit"], before)

        from debezium_replay import check_series

        fault = None
        def reads_only(method, path, payload=None):
            nonlocal fault
            self.assertEqual(method, "GET", "A series check attempted a write")
            reply = send(method, path, payload)
            if path == "/sources" and fault == "lineage":
                reply["lineage"] = {"kind": "unexpected"}
            if path in ("/status", "/sources"):
                field = "write_lineage" if path == "/status" else "lineage"
                if fault == "missing_lineage":
                    reply.pop(field)
                elif fault == "released_lineage":
                    reply[field] = {"kind": "released", "authority_epoch": source}
            if path == "/status":
                if fault == "no_inventory":
                    reply["capabilities"].remove("source_inventory")
                elif fault == "lost_inventory":
                    fault = "no_inventory"
            if path == "/status" and fault == "lifecycle" and reply["published_commit"] == before:
                reply["lifecycle"] = "faulted"
            if path.endswith("/partitions/0"):
                if fault == "digest":
                    reply["latest_request_sha256"] = "0" * 64
                elif fault == "cut":
                    reply["published_commit"] = str(int(reply["published_commit"]) + 1)
            return reply

        manifest = write_series(root, captures[:2])
        send("POST", "/sources", {"source_id": source, "definition": {
            "table_id": TABLE, "partitions": 1, "mode": "versioned"}})
        before = send("GET", "/status")["published_commit"]
        report = check_series(reads_only, manifest, missing, TABLE, source, COLLECTION)
        self.assertEqual(report["progress"]["source_state"], "registered")
        self.assertEqual(report["progress"]["remote_offset"], "0")
        self.assertIsNone(report["progress"]["local_confirmed_offset"])
        self.assertIsNone(report["progress"]["remote_receipt_matches_recording"])
        with self.assertRaisesRegex(RuntimeError, "source registration"):
            check_series(reads_only, manifest, missing, TABLE, str(uuid4()), COLLECTION)
        self.assertFalse(missing.exists())
        self.assertEqual(send("GET", "/status")["published_commit"], before)

        def interrupted(method, path, payload=None):
            reply = send(method, path, payload)
            if path == "/source-batches" and payload["offset"] == "2":
                raise RuntimeError("simulated lost acknowledgement")
            return reply

        with self.assertRaisesRegex(RuntimeError, "lost acknowledgement"):
            replay_series(interrupted, manifest, state, TABLE, source, COLLECTION)
        before = send("GET", "/status")["published_commit"]
        checkpoint = state / "checkpoint.json"
        saved = checkpoint.read_bytes()
        state_files = set(state.iterdir())
        manifest = write_series(root, captures)
        report = check_series(reads_only, manifest, state, TABLE, source, COLLECTION)
        self.assertEqual(report["recording"]["transactions"], "3")
        self.assertEqual(report["progress"]["source_state"], "registered")
        self.assertEqual(report["progress"]["accepted_segments"], 2)
        self.assertEqual(report["progress"]["local_confirmed_offset"], "1")
        self.assertEqual(report["progress"]["remote_offset"], "2")
        self.assertTrue(report["progress"]["remote_receipt_matches_recording"])
        self.assertEqual(report["progress"]["published_commit"], before)

        for fault in ("digest", "cut", "lineage", "lifecycle", "missing_lineage", "released_lineage",
                      "no_inventory", "lost_inventory"):
            with self.subTest(fault=fault), self.assertRaises(RuntimeError):
                check_series(reads_only, manifest, state, TABLE, source, COLLECTION)
        fault = None
        with self.assertRaises(RuntimeError):
            check_series(reads_only, manifest, missing, TABLE, source, COLLECTION)
        # A changed accepted segment can appear structurally valid, but no longer
        # matches the binding in the checkpoint. A malformed last segment also fails.
        for altered in ([captures[0], captures[1].replace(b"4700", b"4800"), captures[2]],
                        [captures[0], captures[1], captures[2][:-1]]):
            with self.assertRaises(RuntimeError):
                check_series(reads_only, write_series(root, altered), state, TABLE, source, COLLECTION)
        self.assertEqual(send("GET", "/status")["published_commit"], before)
        self.assertEqual(checkpoint.read_bytes(), saved)
        self.assertEqual(set(state.iterdir()), state_files)
        self.assertFalse(missing.exists())

        manifest = write_series(root, captures)
        replay_series(send, manifest, state, TABLE, source, COLLECTION)
        before = send("GET", "/status")["published_commit"]
        report = check_series(reads_only, manifest, state, TABLE, source, COLLECTION)
        self.assertEqual(report["progress"]["local_confirmed_offset"], "3")
        self.assertEqual(report["progress"]["remote_offset"], "3")
        self.assertTrue(report["progress"]["remote_receipt_matches_recording"])
        self.assertEqual(send("GET", "/status")["published_commit"], before)

    def check_series(self, root, state, session):
        source, view = str(uuid4()), str(uuid4())
        source_route = f"/sources/{source}/partitions/0"
        view_route = f"/views/{view}/snapshot"
        captures = [encode([record]) for record in records()]

        def send(method, path, payload=None):
            status, document = request(session, method, path, payload)
            self.assertEqual(status, 200, f"{method} {path}")
            return document

        send("POST", "/catalog/views", {"view_id": view, "name": "orders_series",
              "sql": "SELECT id, customer_id, amount_minor FROM orders"})
        manifest = write_series(root, captures[:1])
        result = subprocess.run([sys.executable, "-B", ROOT / "examples/debezium_replay.py",
                                 "--runtime-dir", root / "runtime", "--state-dir", state,
                                 "--table-id", TABLE, "--source-id", source, "--collection", COLLECTION,
                                 "--series-manifest", manifest],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["confirmed_offset"], "1")

        manifest = write_series(root, captures[:2])
        child = subprocess.run([sys.executable, "-B", __file__, "series-crash-worker",
                               root / "runtime/session.json", state, source, manifest],
                               capture_output=True, text=True, timeout=30)
        self.assertEqual(child.returncode, 73, child.stderr)
        self.assertEqual(send("GET", source_route)["high_water"], "2")
        checkpoint = json.loads((state / "checkpoint.json").read_text())
        self.assertEqual(checkpoint["confirmed_offset"], "1")
        self.assertEqual(checkpoint["upstream_lsn"], "101")
        before = send("GET", "/status")["published_commit"]
        # An accepted but unconfirmed segment is already immutable, even if the operator
        # replaces its digest and the segment chain remains internally consistent.
        changed = captures[1].replace(b"4700", b"4800")
        for shortened in ([captures[0]], [captures[0], changed]):
            with self.assertRaisesRegex(RuntimeError, "checkpoint"):
                replay_series(send, write_series(root, shortened), state, TABLE, source, COLLECTION)
            self.assertEqual(send("GET", "/status")["published_commit"], before)

        manifest = write_series(root, captures)
        observed = []

        def inspect_send(method, path, payload=None):
            response = send(method, path, payload)
            if path == "/source-batches":
                observed.append((response["receipt"]["offset"], response["replayed_receipt"]))
                if payload["offset"] == "3" and not response["replayed_receipt"]:
                    # A malformed acknowledgement must not advance local state,
                    # even when the native daemon actually committed the batch.
                    return {**response, "source_id": str(uuid4())}
            return response

        with self.assertRaisesRegex(RuntimeError, "expected series batch"):
            replay_series(inspect_send, manifest, state, TABLE, source, COLLECTION)
        self.assertEqual(observed, [("2", True), ("3", False)])
        self.assertEqual(send("GET", source_route)["high_water"], "3")
        checkpoint = json.loads((state / "checkpoint.json").read_text())
        self.assertEqual(checkpoint["confirmed_offset"], "2")
        self.assertEqual(checkpoint["upstream_lsn"], "650")
        observed.clear()
        completed = replay_series(inspect_send, manifest, state, TABLE, source, COLLECTION)
        self.assertEqual(observed, [("3", True)])
        self.assertEqual(completed["confirmed_offset"], "3")
        self.assertEqual(completed["upstream_lsn"], "910")
        self.assertEqual(completed["confirmed_segments"], 3)
        rows = send("GET", view_route)["rows"]
        self.assertCountEqual([[cell["value"] for cell in row["values"]] for row in rows],
                              [["101", "1", "4700"], ["103", "2", None]])
        committed = send("GET", "/status")["published_commit"]
        self.assertEqual(replay_series(send, manifest, state, TABLE, source, COLLECTION), completed)
        self.assertEqual(send("GET", "/status")["published_commit"], committed)
        checkpoint_file = state / "checkpoint.json"
        checkpoint_bytes = checkpoint_file.read_bytes()
        invalid = json.loads(checkpoint_bytes)
        del invalid["upstream_lsn"]
        checkpoint_file.write_text(json.dumps(invalid))
        with self.assertRaisesRegex(RuntimeError, "checkpoint"):
            replay_series(send, manifest, state, TABLE, source, COLLECTION)
        self.assertEqual(send("GET", "/status")["published_commit"], committed)
        checkpoint_file.write_bytes(checkpoint_bytes)


def crash_worker(session_file, state, source, manifest=None):
    session = json.loads(Path(session_file).read_text())

    def send(method, path, payload=None):
        status, document = request(session, method, path, payload)
        if status != 200:
            raise RuntimeError(f"Unexpected HTTP status {status}")
        if path == "/source-batches" and document["receipt"]["offset"] == "2":
            os._exit(73)
        return document

    if manifest is None:
        replay(send, CAPTURE, Path(state), TABLE, source, COLLECTION)
    else:
        replay_series(send, Path(manifest), Path(state), TABLE, source, COLLECTION)


if __name__ == "__main__":
    if sys.argv[1:2] in (["crash-worker"], ["series-crash-worker"]):
        crash_worker(*sys.argv[2:])
    else:
        unittest.main()
