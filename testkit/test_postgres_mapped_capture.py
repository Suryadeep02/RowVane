"""Exercise an explicitly mapped table in a disposable PostgreSQL database."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from uuid import uuid4

from testkit.test_postgres_outbox import PSQL, ROOT, postgres_query, sql
from postgres_outbox import drain
from revenue_integration import daemon_command, request, wait_for_session


MAPPING = {
    "schema": "Warehouse Read",
    "table": "Stock Items",
    "key": "SKU",
    "columns": [
        {"source": "SKU", "target": "sku"},
        {"source": "On Hand", "target": "on_hand"},
        {"source": "Unit Cost", "target": "unit_cost"},
    ],
}


@unittest.skipUnless(PSQL, "ROWVANE_PSQL must connect to an empty disposable database")
class MappedPostgresCaptureTest(unittest.TestCase):
    def setUp(self):
        self.assertTrue(postgres_query(PSQL, """
            SELECT to_json(to_regnamespace('rowvane_orders') IS NULL
                AND to_regnamespace('Warehouse Read') IS NULL AND to_regclass('public.orders') IS NULL)
        """))
        self.addCleanup(
            sql, PSQL,
            'DROP SCHEMA IF EXISTS rowvane_orders CASCADE; '
            'DROP SCHEMA IF EXISTS "Warehouse Read" CASCADE; DROP TABLE IF EXISTS public.orders;',
        )
        sql(PSQL, """
            CREATE SCHEMA "Warehouse Read";
            CREATE TABLE "Warehouse Read"."Stock Items" (
                "SKU" bigint PRIMARY KEY, "On Hand" bigint NOT NULL, "Unit Cost" bigint, stock_note text
            );
            INSERT INTO "Warehouse Read"."Stock Items" VALUES (19, 5, NULL, 'spare'), (-3, 2, 400, NULL);
        """)

    def install(self, mapping=MAPPING):
        install = subprocess.run([
            PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1",
            "--set=attach_existing=on", f"--set=capture_mapping={json.dumps(mapping)}",
            "--file=-",
        ], input=(ROOT / "examples/postgres_outbox.sql").read_text(),
            text=True, capture_output=True, timeout=20)
        self.assertEqual(install.returncode, 0, install.stderr)

    def pg(self, statement):
        return postgres_query(PSQL, statement)

    def correct_inventory(self):
        sql(PSQL, """
            BEGIN;
            UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 8 WHERE "SKU" = -3;
            DELETE FROM "Warehouse Read"."Stock Items" WHERE "SKU" = 19;
            COMMIT;
            BEGIN;
            INSERT INTO "Warehouse Read"."Stock Items" VALUES (7, 1, NULL, NULL);
            ROLLBACK;
        """)

    def test_named_table_is_seeded_and_followed_with_an_ordered_projection(self):
        self.install()
        self.assertTrue(postgres_query(PSQL, "SELECT to_json(to_regclass('public.orders') IS NULL)"))
        self.assertEqual(postgres_query(PSQL, """
            SELECT json_agg(to_jsonb(c) ORDER BY c.position, c.id) FROM rowvane_orders.change_log c
        """), [
            {"id": -3, "position": 1, "image": {"sku": -3, "on_hand": 2, "unit_cost": 400}},
            {"id": 19, "position": 1, "image": {"sku": 19, "on_hand": 5, "unit_cost": None}},
        ])
        self.correct_inventory()
        self.assertEqual(postgres_query(PSQL, """
            SELECT json_agg(to_jsonb(c) ORDER BY c.id) FROM rowvane_orders.change_log c WHERE c.position > 1
        """), [
            {"id": -3, "position": 2, "image": {"sku": -3, "on_hand": 8, "unit_cost": 400}},
            {"id": 19, "position": 2, "image": None},
        ])

    def test_lost_receipt_and_schema_drift_never_advance_the_postgres_cursor(self):
        self.install()
        self.correct_inventory()
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-mapped-capture-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            runtime.mkdir(mode=0o700)
            daemon_command(daemon, "init", "--data-dir", root / "data")
            process = subprocess.Popen([
                daemon, "serve", "--data-dir", root / "data", "--runtime-dir", runtime, "--bind", "127.0.0.1:0",
            ], stdout=subprocess.DEVNULL)
            try:
                self.check_drift(wait_for_session(runtime, process))
            finally:
                process.terminate()
                process.wait(timeout=10)

    def test_legacy_shaped_mapping_still_requires_mapped_delivery(self):
        aliases = ("id", "customer_id", "amount_minor")
        mapping = {**MAPPING, "columns": [
            {**column, "target": name} for column, name in zip(MAPPING["columns"], aliases)
        ]}
        self.install(mapping)
        instance, table = str(uuid4()), str(uuid4())
        columns = [
            {"column_id": str(uuid4()), "name": name, "type": "int64", "nullable": index == 2}
            for index, name in enumerate(aliases)
        ]

        def send(method, path, payload=None):
            if (method, path) == ("GET", "/status"):
                return {"instance_id": instance, "lifecycle": "ready", "capabilities": ["ordered_sources"]}
            if (method, path) == ("GET", "/catalog"):
                return {"operations": [{"operation": "create_table", "catalog_id": table, "definition": {
                    "primary_key_column_id": columns[0]["column_id"], "columns": columns,
                }}], "tables": []}
            self.fail("a legacy watcher tried to change an explicitly mapped feed")

        with self.assertRaisesRegex(RuntimeError, "start the adapter with --mapped"):
            drain(self.pg, send, table)
        self.assertEqual(self.pg("SELECT to_json(count(*)) FROM rowvane_orders.consumer"), 0)

    def check_drift(self, session):
        table, view = str(uuid4()), str(uuid4())
        columns = [
            {"column_id": str(uuid4()), "name": name, "type": "int64", "nullable": nullable}
            for name, nullable in [("sku", False), ("on_hand", False), ("unit_cost", True)]
        ]
        deliveries = []
        change_nullability = 'ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Unit Cost"'

        def send(method, path, payload=None):
            status, result = request(session, method, path, payload)
            self.assertEqual(status, 200, (method, path, result))
            if path == "/source-batches":
                deliveries.append((payload, result["receipt"], result["replayed_receipt"]))
                if len(deliveries) == 1:
                    raise ConnectionError("the durable bootstrap reply was lost")
                if len(deliveries) == 2:
                    sql(PSQL, change_nullability + " SET NOT NULL")
            return result

        send("POST", "/catalog/tables", {"table_id": table, "definition": {
            "name": "inventory", "primary_key_column_id": columns[0]["column_id"], "columns": columns,
        }})
        send("POST", "/catalog/views", {"view_id": view, "name": "inventory_report",
                                        "sql": "SELECT sku, on_hand, unit_cost FROM inventory"})
        with self.assertRaisesRegex(ConnectionError, "durable bootstrap reply"):
            drain(self.pg, send, table, prune_confirmed=True, mapped=True)
        self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 0)

        with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
            drain(self.pg, send, table, prune_confirmed=True, mapped=True)
        self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 0)
        self.assertEqual(deliveries[0][:2], deliveries[1][:2])
        self.assertTrue(deliveries[1][2])
        self.assertEqual(self.pg("SELECT to_json(count(*)) FROM rowvane_orders.change_log"), 4)
        sql(PSQL, change_nullability + " DROP NOT NULL")
        self.assertEqual(drain(self.pg, send, table, prune_confirmed=True, mapped=True)["confirmed_position"], "2")
        self.assertEqual(deliveries[0][:2], deliveries[2][:2])
        self.assertEqual(self.pg("SELECT to_json(count(*)) FROM rowvane_orders.change_log"), 2)
        rows = send("GET", f"/views/{view}/snapshot")["rows"]
        self.assertEqual([[value["value"] for value in row["values"]] for row in rows], [["-3", "8", "400"]])

        trigger = ('CREATE OR REPLACE TRIGGER rowvane_orders_capture AFTER {} ON "Warehouse Read"."Stock Items" '
                   'FOR EACH ROW EXECUTE FUNCTION rowvane_orders.capture_mapped_row()')
        lookup_trigger = """
            SELECT to_json(oid) FROM pg_trigger WHERE tgrelid = '"Warehouse Read"."Stock Items"'::regclass
            AND tgname = 'rowvane_orders_capture'
        """
        initial_trigger = self.pg(lookup_trigger)
        sql(PSQL, trigger.format("UPDATE"))
        self.assertEqual(self.pg(lookup_trigger), initial_trigger)
        with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
            drain(self.pg, send, table, mapped=True)
        self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 2)
        sql(PSQL, trigger.format("INSERT OR UPDATE OR DELETE"))
        self.assertEqual(drain(self.pg, send, table, mapped=True)["confirmed_position"], "2")

        sql(PSQL, 'ALTER TABLE "Warehouse Read"."Stock Items" DROP COLUMN "Unit Cost", ADD COLUMN "Unit Cost" bigint')
        with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
            drain(self.pg, send, table, mapped=True)
        failed_update = sql(PSQL, 'UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 999 WHERE "SKU" = -3',
                            check=False)
        self.assertNotEqual(failed_update.returncode, 0)
        self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 2)
