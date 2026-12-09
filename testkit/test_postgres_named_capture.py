"""Exercise isolated named feeds backed by live PostgreSQL and RowVane."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

from testkit.test_postgres_mapped_capture import MAPPING, MappedPostgresFixture
from testkit.test_postgres_outbox import PSQL, ROOT, sql
import postgres_outbox
from postgres_outbox import drain
from revenue_integration import daemon_command, request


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


@unittest.skipUnless(PSQL, "ROWVANE_PSQL must connect to an empty disposable database")
class NamedPostgresCaptureTest(MappedPostgresFixture, unittest.TestCase):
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
