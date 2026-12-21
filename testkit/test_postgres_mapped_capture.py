"""Exercise an explicitly mapped table in a disposable PostgreSQL database."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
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
from uuid import UUID, uuid4

from testkit.test_postgres_outbox import PSQL, ROOT, postgres_query, sql
import postgres_outbox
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
TIMESTAMP_MAPPING = {**MAPPING, "columns": [
    *MAPPING["columns"][:2], {"source": "Seen At", "target": "seen_at"},
]}


class MappedPostgresFixture:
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

    def install(self, mapping=MAPPING, *, error=None, outbox_schema=None, psql=PSQL):
        namespace = [] if outbox_schema is None else [f"--set=outbox_schema={outbox_schema}"]
        install = subprocess.run([
            psql, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1",
            "--set=attach_existing=on", f"--set=capture_mapping={json.dumps(mapping)}",
            *namespace,
            "--file=-",
        ], input=(ROOT / "examples/postgres_outbox.sql").read_text(),
            text=True, capture_output=True, timeout=20)
        if error is None:
            self.assertEqual(install.returncode, 0, install.stderr)
        else:
            self.assertNotEqual(install.returncode, 0)
            self.assertIn(error, install.stderr)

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

    @contextmanager
    def fresh_daemon(self, runtime=None):
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-mapped-capture-") as directory:
            root = Path(directory)
            runtime = runtime if runtime is not None else root / "runtime"
            runtime.mkdir(mode=0o700)
            daemon_command(daemon, "init", "--data-dir", root / "data")
            process = None

            def restart(max_batch_ops=None):
                nonlocal process
                if process is not None:
                    process.terminate()
                    process.wait(timeout=10)
                config = root / "daemon.json"
                config.write_text(json.dumps({
                    "data_dir": str(root / "data"), "runtime_dir": str(runtime), "bind": "127.0.0.1:0",
                    "limits": {} if max_batch_ops is None else {"max_batch_ops": max_batch_ops},
                }), encoding="utf-8")
                process = subprocess.Popen([daemon, "serve", "--config", config], stdout=subprocess.DEVNULL)
                return wait_for_session(runtime, process)

            try:
                yield restart
            finally:
                if process is not None:
                    process.terminate()
                    process.wait(timeout=10)


@unittest.skipUnless(PSQL, "ROWVANE_PSQL must connect to an empty disposable database")
class MappedPostgresCaptureTest(MappedPostgresFixture, unittest.TestCase):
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

    def test_outbox_inspection_rechecks_trigger_after_the_ddl_lock(self):
        self.install()
        command = [PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--file=-"]
        with (ThreadPoolExecutor(max_workers=2) as readers,
              subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as ddl):
            try:
                ddl.stdin.write('BEGIN;\nALTER TABLE "Warehouse Read"."Stock Items" '
                                "DISABLE TRIGGER rowvane_orders_capture;\nSELECT 'locked';\n")
                ddl.stdin.flush()
                self.assertTrue(select.select([ddl.stdout], [], [], 5)[0], "DDL did not acquire its lock")
                self.assertEqual(ddl.stdout.readline().strip(), "locked")
                inspection = readers.submit(postgres_outbox.read_outbox, self.pg, inspection=True, mapped=True)
                preparation = readers.submit(subprocess.run, [
                    sys.executable, "-B", ROOT / "examples/postgres_outbox.py", "--psql", PSQL,
                    "--mapped", "--table-id", str(uuid4()), "--prepare-catalog", "inventory",
                ], capture_output=True, timeout=20)
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    waiting = self.pg("""SELECT to_json(COUNT(*)) FROM pg_locks
                        WHERE relation = '"Warehouse Read"."Stock Items"'::regclass
                          AND mode = 'ShareUpdateExclusiveLock' AND NOT granted""")
                    if waiting == 2:
                        break
                    time.sleep(.025)
                else:
                    self.fail("inspection and catalog preparation did not both wait on the DDL lock")
                ddl.stdin.write("COMMIT;\n")
                ddl.stdin.close()
                self.assertEqual(ddl.wait(timeout=5), 0)
                with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                    inspection.result(timeout=5)
                refused = preparation.result(timeout=5)
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(refused.stdout, b"")
                self.assertIn(b"PostgreSQL outbox query failed", refused.stderr)
            finally:
                if ddl.poll() is None:
                    ddl.kill()
                    ddl.wait(timeout=5)

    def test_lost_receipt_and_schema_drift_never_advance_the_postgres_cursor(self):
        self.install()
        self.correct_inventory()
        with self.fresh_daemon() as restart:
            self.check_drift(restart(), restart)

    def test_prepared_catalog_bootstraps_a_mapped_report(self):
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Stock Items"
                ALTER COLUMN "Unit Cost" TYPE numeric(28,4),
                ADD COLUMN "Active" boolean, ADD COLUMN "Status" varchar(16);
            UPDATE "Warehouse Read"."Stock Items"
            SET "Unit Cost" = 9007199254740993.0001, "Active" = false, "Status" = U&'Caf\\00E9'
            WHERE "SKU" = 19;
        """)
        self.install({**MAPPING, "columns": [
            *MAPPING["columns"], {"source": "Active", "target": "active"},
            {"source": "Status", "target": "status"},
        ]})
        table, view = str(uuid4()), str(uuid4())
        table_name = "Warehouse inventory"
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        adapter = [sys.executable, "-B", ROOT / "examples/postgres_outbox.py",
                   "--psql", PSQL, "--mapped", "--table-id", table]
        prepare = [*adapter, "--prepare-catalog", table_name]
        for arguments, expected in [
            (["--once"], b"separate mode"),
            (["--table-id", table.upper()], b"canonical lowercase UUIDv4"),
            (["--prepare-catalog", ""], b"table name must contain"),
        ]:
            with self.subTest(arguments=arguments):
                rejected = subprocess.run([*prepare, "--psql", "/nonexistent", *arguments],
                                          capture_output=True, timeout=20)
                self.assertNotEqual(rejected.returncode, 0)
                self.assertEqual(rejected.stdout, b"")
                self.assertIn(expected, rejected.stderr)

        def outbox():
            return self.pg("""
                SELECT jsonb_build_object('feed', (SELECT to_jsonb(f) FROM rowvane_orders.feed f),
                    'cursor', (SELECT to_jsonb(c) FROM rowvane_orders.consumer c),
                    'rows', (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.position, r.id)
                             FROM rowvane_orders.change_log r))
            """)

        before = outbox()
        result = subprocess.run(prepare, capture_output=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(outbox(), before)
        self.assertIsNone(before["cursor"])
        manifest = json.loads(result.stdout)
        entry, = manifest["tables"]
        definition = entry["definition"]
        columns = definition["columns"]
        self.assertEqual(manifest, {"format_version": "1", "tables": [entry], "views": []})
        self.assertEqual(entry["table_id"], table)
        self.assertEqual(definition["name"], table_name)
        self.assertEqual(definition["primary_key_column_id"], columns[0]["column_id"])
        self.assertEqual(len({UUID(column["column_id"]) for column in columns}), 5)
        self.assertTrue(all(UUID(column["column_id"]).version == 4 for column in columns))
        self.assertEqual([(c["name"], c["type"], c["nullable"]) for c in columns], [
            ("sku", "int64", False), ("on_hand", "int64", False), ("unit_cost", "decimal(28,4)", True),
            ("active", "bool", True), ("status", "text", True),
        ])
        self.assertEqual(result.stderr, b"")

        with tempfile.TemporaryDirectory(prefix="rowvane-prepared-catalog-") as directory:
            root = Path(directory)
            path, runtime = root / "catalog.json", root / "runtime"
            path.write_bytes(result.stdout)
            with self.fresh_daemon(runtime) as restart:
                session = restart()

                def send(method, route, payload=None):
                    code, document = request(session, method, route, payload)
                    self.assertEqual(code, 200, document)
                    return document

                catalog_options = ("--runtime-dir", runtime, "--manifest", path)
                checked = daemon_command(daemon, "check-catalog", *catalog_options)
                self.assertEqual((checked["published_commit"], checked["would_apply"]), ("0", 1))
                applied = daemon_command(daemon, "apply-catalog", *catalog_options)
                repeated = daemon_command(daemon, "apply-catalog", *catalog_options)
                self.assertEqual((applied["applied"], repeated["applied"], repeated["unchanged"]), (1, 0, 1))
                self.assertEqual(repeated["published_commit"], applied["published_commit"])
                self.assertEqual(send("GET", "/sources")["sources"], [])
                send("POST", "/catalog/views", {"view_id": view, "name": "inventory_report",
                     "sql": 'SELECT sku, on_hand, unit_cost, active, status FROM "Warehouse inventory"'})

                def follow(position):
                    watched = subprocess.run([*adapter, "--runtime-dir", runtime, "--once"],
                                             capture_output=True, timeout=20)
                    self.assertEqual(watched.returncode, 0, watched.stderr)
                    self.assertEqual(json.loads(watched.stdout)["confirmed_position"], str(position))
                    observed = [[cell["value"] for cell in row["values"]]
                                for row in send("GET", f"/views/{view}/snapshot")["rows"]]
                    expected = self.pg("""
                        SELECT jsonb_agg(jsonb_build_array("SKU"::text, "On Hand"::text,
                            "Unit Cost"::text, "Active", "Status") ORDER BY "SKU")
                        FROM "Warehouse Read"."Stock Items"
                    """)
                    self.assertEqual(observed, expected)

                follow(1)
                sql(PSQL, """UPDATE "Warehouse Read"."Stock Items"
                    SET "Unit Cost" = NULL, "Active" = true, "Status" = E'line\\nnew' WHERE "SKU" = 19""")
                follow(2)
                self.assertEqual(path.read_bytes(), result.stdout)

        sql(PSQL, 'ALTER TABLE "Warehouse Read"."Stock Items" DISABLE TRIGGER rowvane_orders_capture')
        after = outbox()
        refused = subprocess.run(prepare, capture_output=True, timeout=20)
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(refused.stdout, b"")
        self.assertIn(b"PostgreSQL outbox query failed", refused.stderr)
        self.assertEqual(outbox(), after)

    def test_mapped_integer_and_boolean_values_survive_corrections_and_lost_reply(self):
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "SKU" TYPE integer,
                ALTER COLUMN "On Hand" TYPE smallint, ADD COLUMN "Active" boolean;
            UPDATE "Warehouse Read"."Stock Items" SET "Active" = false WHERE "SKU" = 19;
        """)
        self.install({**MAPPING, "columns": [*MAPPING["columns"][:2], {"source": "Active", "target": "active"}]})
        with self.fresh_daemon() as restart:
            self.check_scalar_delivery(restart())

    def test_mapped_timestamps_recover_exact_microseconds_and_nulls(self):
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Stock Items" ADD COLUMN "Seen At" timestamp with time zone;
            SET TIME ZONE 'Asia/Kolkata';
            UPDATE "Warehouse Read"."Stock Items" SET "Seen At" = TIMESTAMPTZ '1970-01-01 05:29:59.999999+05:30'
            WHERE "SKU" = -3;
        """)
        self.install(TIMESTAMP_MAPPING)
        self.assertEqual(self.pg("""
            SELECT json_agg(image->'seen_at' ORDER BY id) FROM rowvane_orders.change_log
        """), [-1, None])
        with self.fresh_daemon() as restart:
            session = restart()
            table, view = str(uuid4()), str(uuid4())
            columns = [
                {"column_id": str(uuid4()), "name": name, "type": kind, "nullable": nullable}
                for name, kind, nullable in [("sku", "int64", False), ("on_hand", "int64", False),
                                             ("seen_at", "timestamp_utc", True)]
            ]

            def send(method, path, payload=None):
                status, result = request(session, method, path, payload)
                self.assertEqual(status, 200, (method, path, result))
                return result

            def stamps():
                return [row["values"][1] for row in send("GET", f"/views/{view}/snapshot")["rows"]]

            send("POST", "/catalog/tables", {"table_id": table, "definition": {
                "name": "timestamp_inventory", "primary_key_column_id": columns[0]["column_id"],
                "columns": columns,
            }})
            send("POST", "/catalog/views", {"view_id": view, "name": "inventory_events",
                                            "sql": "SELECT sku, seen_at FROM timestamp_inventory"})
            self.assertEqual(drain(self.pg, send, table, mapped=True)["confirmed_position"], "1")
            self.assertEqual(stamps(), [{"type": "timestamp_utc", "value": "-1"},
                                        {"type": "timestamp_utc", "value": None}])
            sql(PSQL, """
                BEGIN;
                SET LOCAL TIME ZONE 'America/Los_Angeles';
                UPDATE "Warehouse Read"."Stock Items" SET "Seen At" = TIMESTAMPTZ '1969-12-31 16:00:00.000001-08'
                WHERE "SKU" = -3;
                UPDATE "Warehouse Read"."Stock Items" SET "Seen At" = TIMESTAMPTZ '3000-01-01 00:00:00.000001+00'
                WHERE "SKU" = 19;
                COMMIT;
            """)

            def lose_reply(method, path, payload=None):
                result = send(method, path, payload)
                if path == "/source-batches" and not result["replayed_receipt"]:
                    self.assertEqual(result["receipt"]["offset"], "2")
                    raise ConnectionError("lost timestamp correction reply")
                return result

            with self.assertRaisesRegex(ConnectionError, "lost timestamp correction reply"):
                drain(self.pg, lose_reply, table, mapped=True)
            session = restart()

            def read_only(method, path, payload=None):
                self.assertEqual(method, "GET")
                return send(method, path, payload)

            inspection = postgres_outbox.inspect_outbox(self.pg, read_only, table, mapped=True)
            self.assertTrue(inspection["receipt_verified"])
            self.assertEqual((inspection["state"], inspection["confirmed_position"], inspection["rowvane_offset"]),
                             ("one_ahead", "1", "2"))
            cut = send("GET", "/status")["published_commit"]
            self.assertEqual(drain(self.pg, send, table, mapped=True)["confirmed_position"], "2")
            self.assertEqual(stamps(), [{"type": "timestamp_utc", "value": "1"},
                                        {"type": "timestamp_utc", "value": "32503680000000001"}])
            self.assertEqual(send("GET", "/status")["published_commit"], cut)
            sql(PSQL, 'ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Seen At" TYPE timestamptz(0)')
            self.assertEqual(self.pg('SELECT to_json(EXTRACT(EPOCH FROM "Seen At")) '
                                     'FROM "Warehouse Read"."Stock Items" WHERE "SKU" = -3'), 0)
            self.assertEqual(self.pg("SELECT to_json(position) FROM rowvane_orders.feed"), 2)
            with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                postgres_outbox.inspect_outbox(self.pg, read_only, table, mapped=True)
            with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                drain(self.pg, send, table, mapped=True)
            refused = sql(PSQL, 'UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 7', check=False)
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn("source projection or triggers changed", refused.stderr)
            self.assertEqual(self.pg("SELECT to_json(position) FROM rowvane_orders.feed"), 2)
            self.assertEqual(send("GET", "/status")["published_commit"], cut)

    def test_timestamp_mapping_refuses_ambiguous_and_unrepresentable_values(self):
        sql(PSQL, 'ALTER TABLE "Warehouse Read"."Stock Items" ADD COLUMN "Seen At" timestamp')
        self.install(TIMESTAMP_MAPPING, error="mapped capture requires nongenerated")
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Seen At" TYPE timestamptz
                USING "Seen At" AT TIME ZONE 'UTC';
            UPDATE "Warehouse Read"."Stock Items" SET "Seen At" = '-infinity' WHERE "SKU" = -3;
        """)
        self.install(TIMESTAMP_MAPPING, error="requires a finite timestamp")
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))
        sql(PSQL, 'UPDATE "Warehouse Read"."Stock Items" SET "Seen At" = NULL')
        self.install(TIMESTAMP_MAPPING)
        boundary = "(DATE '1970-01-01' + 106751991)::timestamptz + INTERVAL '14454.775807 seconds'"
        sql(PSQL, f"""
            SET TIME ZONE 'UTC';
            UPDATE "Warehouse Read"."Stock Items" SET "Seen At" = {boundary} WHERE "SKU" = -3;
        """)
        self.assertEqual(self.pg("SELECT image->'seen_at' FROM rowvane_orders.change_log WHERE position = 2"), 2**63 - 1)
        for expression, error in [("TIMESTAMPTZ 'infinity'", "requires a finite timestamp"),
                                  (f"{boundary} + INTERVAL '1 microsecond'", "signed 64-bit")]:
            result = sql(PSQL, f"""
                BEGIN;
                SET LOCAL TIME ZONE 'UTC';
                UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 7 WHERE "SKU" = 19;
                UPDATE "Warehouse Read"."Stock Items" SET "Seen At" = {expression} WHERE "SKU" = -3;
                COMMIT;
            """, check=False)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr)
            self.assertEqual(self.pg("SELECT to_json(position) FROM rowvane_orders.feed"), 2)
            self.assertEqual(self.pg("SELECT to_json(max(position)) FROM rowvane_orders.change_log"), 2)
            self.assertEqual(self.pg('SELECT to_json("On Hand") FROM "Warehouse Read"."Stock Items" WHERE "SKU" = 19'), 5)

    def test_mapped_decimals_preserve_scale_and_exact_receipt(self):
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Unit Cost" TYPE numeric(28,4),
                ADD COLUMN "Whole Units" numeric(9,0) NOT NULL DEFAULT 0,
                ADD COLUMN "Fraction" numeric(3,3) NOT NULL DEFAULT 0.5;
            UPDATE "Warehouse Read"."Stock Items" SET "Unit Cost" = 9007199254740993.0001 WHERE "SKU" = -3;
        """)
        self.install({**MAPPING, "columns": [*MAPPING["columns"],
            {"source": "Whole Units", "target": "whole_units"}, {"source": "Fraction", "target": "fraction"},
        ]})
        self.assertEqual(self.pg("""SELECT json_agg(json_build_array(image->'unit_cost', image->'whole_units',
                                  image->'fraction') ORDER BY id) FROM rowvane_orders.change_log"""),
                         [["9007199254740993.0001", "0", "0.500"], [None, "0", "0.500"]])
        with self.fresh_daemon() as restart:
            session = restart()
            table, view = str(uuid4()), str(uuid4())
            columns = [
                {"column_id": str(uuid4()), "name": name, "type": kind, "nullable": nullable}
                for name, kind, nullable in [("sku", "int64", False), ("on_hand", "int64", False),
                                             ("unit_cost", "decimal(28,4)", True),
                                             ("whole_units", "decimal(9,0)", False),
                                             ("fraction", "decimal(3,3)", False)]
            ]

            def send(method, path, payload=None):
                status, result = request(session, method, path, payload)
                self.assertEqual(status, 200, (method, path, result))
                return result

            def total():
                return send("GET", f"/views/{view}/snapshot")["rows"][0]["values"][0]["value"]

            send("POST", "/catalog/tables", {"table_id": table, "definition": {
                "name": "exact_inventory", "primary_key_column_id": columns[0]["column_id"],
                "columns": columns,
            }})
            send("POST", "/catalog/views", {"view_id": view, "name": "inventory_cost",
                                            "sql": "SELECT SUM(unit_cost) AS total FROM exact_inventory"})
            self.assertEqual(drain(self.pg, send, table, mapped=True)["confirmed_position"], "1")
            self.assertEqual(total(), "9007199254740993.0001")
            sql(PSQL, """
                BEGIN;
                UPDATE "Warehouse Read"."Stock Items" SET "Unit Cost" = 9007199254740993.01 WHERE "SKU" = -3;
                UPDATE "Warehouse Read"."Stock Items" SET "Unit Cost" = -0.0001 WHERE "SKU" = 19;
                COMMIT;
            """)
            self.assertEqual(self.pg("""SELECT json_agg(image->'unit_cost' ORDER BY id)
                                       FROM rowvane_orders.change_log WHERE position = 2"""),
                             ["9007199254740993.0100", "-0.0001"])

            def lose_reply(method, path, payload=None):
                result = send(method, path, payload)
                if path == "/source-batches" and not result["replayed_receipt"]:
                    self.assertEqual(result["receipt"]["offset"], "2")
                    raise ConnectionError("lost decimal correction reply")
                return result

            with self.assertRaisesRegex(ConnectionError, "lost decimal correction reply"):
                drain(self.pg, lose_reply, table, mapped=True)
            session = restart()
            inspection = postgres_outbox.inspect_outbox(self.pg, send, table, mapped=True)
            self.assertTrue(inspection["receipt_verified"])
            self.assertEqual((inspection["state"], inspection["confirmed_position"], inspection["rowvane_offset"]),
                             ("one_ahead", "1", "2"))
            cut = send("GET", "/status")["published_commit"]
            self.assertEqual(drain(self.pg, send, table, mapped=True)["confirmed_position"], "2")
            self.assertEqual(total(), "9007199254740993.0099")
            self.assertEqual(total(), self.pg('SELECT to_json(SUM("Unit Cost")::text) '
                                             'FROM "Warehouse Read"."Stock Items"'))
            sql(PSQL, 'ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Unit Cost" TYPE numeric(28,3)')
            with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                postgres_outbox.inspect_outbox(self.pg, send, table, mapped=True)
            with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                drain(self.pg, send, table, mapped=True)
            self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 2)
            self.assertEqual(send("GET", "/status")["published_commit"], cut)

    def test_mapped_decimals_refuse_unsupported_types_and_nonfinite_values(self):
        declarations = ["numeric", "numeric(29,4)", "numeric(28,10)"]
        if self.pg("SELECT to_json(current_setting('server_version_num')::integer)") >= 150000:
            declarations.extend(["numeric(3,4)", "numeric(3,-1)"])
        for declaration in declarations:
            sql(PSQL, f'ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Unit Cost" '
                      f'TYPE {declaration} USING NULL')
            self.install(error="requires NUMERIC precision from 1 to 28 and scale from 0 to 9")
            self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Unit Cost" TYPE numeric(28,4);
            UPDATE "Warehouse Read"."Stock Items" SET "Unit Cost" = 'NaN' WHERE "SKU" = -3;
        """)
        self.install(error="requires a finite NUMERIC value")
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))
        sql(PSQL, 'UPDATE "Warehouse Read"."Stock Items" SET "Unit Cost" = NULL')
        self.install()
        refused = sql(PSQL, """
            BEGIN;
            UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 7 WHERE "SKU" = 19;
            UPDATE "Warehouse Read"."Stock Items" SET "Unit Cost" = 'NaN' WHERE "SKU" = -3;
            COMMIT;
        """, check=False)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("requires a finite NUMERIC value", refused.stderr)
        self.assertEqual(self.pg("SELECT to_json(position) FROM rowvane_orders.feed"), 1)
        self.assertEqual(self.pg('SELECT to_json("On Hand") FROM "Warehouse Read"."Stock Items" WHERE "SKU" = 19'), 5)

    def test_mapped_varchar_labels_recover_a_full_unicode_batch(self):
        metrics = [f"Metric {index}" for index in range(6)]
        add_metrics = ", ".join(f'ADD COLUMN "{name}" numeric(28,9) NOT NULL '
                                'DEFAULT -9999999999999999999.999999999' for name in metrics)
        sql(PSQL, f'ALTER TABLE "Warehouse Read"."Stock Items" ADD COLUMN "Status" varchar(32), {add_metrics}')
        sql(PSQL, '''UPDATE "Warehouse Read"."Stock Items" SET "Status" =
                     'North, "A"' || chr(13) || chr(10) || chr(128230) WHERE "SKU" = -3''')
        self.install({**MAPPING, "columns": [MAPPING["columns"][0], {"source": "Status", "target": "status"},
                     *({"source": name, "target": f"metric_{index}"} for index, name in enumerate(metrics))]})
        status_text = 'North, "A"\r\n📦'
        self.assertEqual(self.pg("SELECT json_agg(image->'status' ORDER BY id) FROM rowvane_orders.change_log"),
                         [status_text, None])

        with self.fresh_daemon() as restart:
            session = restart(1000)
            table, view = str(uuid4()), str(uuid4())
            layout = [("sku", "int64", False), ("status", "text", True)]
            layout += [(f"metric_{index}", "decimal(28,9)", False) for index in range(6)]
            columns = [{"column_id": str(uuid4()), "name": name, "type": kind, "nullable": nullable}
                       for name, kind, nullable in layout]

            def send(method, path, payload=None):
                code, result = request(session, method, path, payload)
                self.assertEqual(code, 200, (method, path, result))
                return result

            def labels():
                rows = send("GET", f"/views/{view}/snapshot")["rows"]
                return {row["values"][0]["value"]: row["values"][1]["value"] for row in rows}

            def pg_with_latin1_default(statement):
                options = os.environ.get("PGOPTIONS", "")
                with patch.dict(os.environ, {"PGCLIENTENCODING": "LATIN1",
                                             "PGOPTIONS": f"{options} -c client_encoding=LATIN1"}):
                    return self.pg(statement)

            send("POST", "/catalog/tables", {"table_id": table, "definition": {
                "name": "labeled_inventory", "primary_key_column_id": columns[0]["column_id"], "columns": columns,
            }})
            send("POST", "/catalog/views", {"view_id": view, "name": "Inventory by status",
                                            "sql": "SELECT status, COUNT(*) AS n FROM labeled_inventory GROUP BY status"})
            self.assertEqual(drain(pg_with_latin1_default, send, table, mapped=True)["confirmed_position"], "1")
            self.assertEqual(labels(), {status_text: "1", None: "1"})
            sql(PSQL, '''INSERT INTO "Warehouse Read"."Stock Items" ("SKU", "On Hand", "Status")
                         SELECT '-9223372036854775808'::bigint + series.id, 0, repeat(chr(128230), 32)
                         FROM generate_series(0, 999) AS series(id)''')

            def lose_reply(method, path, payload=None):
                result = send(method, path, payload)
                if path == "/source-batches" and not result["replayed_receipt"]:
                    self.assertEqual(len(payload["events"]), 1000)
                    self.assertEqual(result["receipt"]["offset"], "2")
                    worst = {**payload, "offset": str((1 << 63) - 1),
                             "events": [{**event, "revision": str((1 << 63) - 1)} for event in payload["events"]]}
                    size = len(json.dumps(worst))
                    self.assertGreater(size, 900_000)
                    self.assertLess(size, 1_048_576)
                    raise ConnectionError("lost Unicode batch reply")
                return result

            with self.assertRaisesRegex(ConnectionError, "lost Unicode batch reply"):
                drain(pg_with_latin1_default, lose_reply, table, mapped=True)
            session = restart(1000)
            inspection = postgres_outbox.inspect_outbox(pg_with_latin1_default, send, table, mapped=True)
            self.assertTrue(inspection["receipt_verified"])
            self.assertEqual((inspection["state"], inspection["confirmed_position"], inspection["rowvane_offset"]),
                             ("one_ahead", "1", "2"))
            cut = send("GET", "/status")["published_commit"]
            self.assertEqual(drain(pg_with_latin1_default, send, table, mapped=True)["confirmed_position"], "2")
            self.assertEqual(labels(), {status_text: "1", None: "1", "📦" * 32: "1000"})

            sql(PSQL, '''ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Status" TYPE varchar(31)
                         USING left("Status", 31)''')
            with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
                drain(self.pg, send, table, mapped=True)
            refused = sql(PSQL, '''UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = 3 WHERE "SKU" = -3''',
                          check=False)
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn("source projection or triggers changed", refused.stderr)
            self.assertEqual(self.pg("SELECT to_json(position) FROM rowvane_orders.feed"), 2)
            self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 2)
            self.assertEqual(send("GET", "/status")["published_commit"], cut)

    def test_mapped_varchar_checks_the_sum_of_declared_widths(self):
        mapping = {**MAPPING, "columns": [MAPPING["columns"][0],
                   {"source": "Status", "target": "status"}, {"source": "Region", "target": "region"}]}
        sql(PSQL, '''ALTER TABLE "Warehouse Read"."Stock Items"
                     ADD COLUMN "Status" varchar, ADD COLUMN "Region" varchar(1)''')
        expected = "requires bounded VARCHAR(n) columns totaling at most 32 declared characters"
        self.install(mapping, error=expected)
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))
        sql(PSQL, '''ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Status" TYPE varchar(32)''')
        self.install(mapping, error=expected)
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))
        sql(PSQL, '''ALTER TABLE "Warehouse Read"."Stock Items"
                     ALTER COLUMN "Status" TYPE varchar(16), ALTER COLUMN "Region" TYPE varchar(16)''')
        self.install(mapping)
        self.assertEqual(postgres_outbox.mapped_columns(self.pg),
                         (("sku", "int64", False), ("status", "text", True), ("region", "text", True)))

    def test_mapping_refuses_integer_domains_and_boolean_keys(self):
        sql(PSQL, """
            CREATE DOMAIN "Warehouse Read".cents AS bigint;
            ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "Unit Cost" TYPE "Warehouse Read".cents;
        """)
        self.install(error="mapped capture requires nongenerated")
        sql(PSQL, """
            ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "SKU" TYPE boolean USING ("SKU" > 0);
        """)
        self.install({**MAPPING, "columns": MAPPING["columns"][:2]},
                     error="requires a nondeferrable SMALLINT, INTEGER or BIGINT primary key")
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))

    def check_scalar_delivery(self, session):
        table, view = str(uuid4()), str(uuid4())
        columns = [
            {"column_id": str(uuid4()), "name": name, "type": kind, "nullable": nullable}
            for name, kind, nullable in [("sku", "int64", False), ("on_hand", "int64", False), ("active", "bool", True)]
        ]

        def send(method, path, payload=None):
            status, result = request(session, method, path, payload)
            self.assertEqual(status, 200, (method, path, result))
            return result

        def rows():
            return [tuple((value["type"], value["value"]) for value in row["values"])
                    for row in send("GET", f"/views/{view}/snapshot")["rows"]]

        send("POST", "/catalog/tables", {"table_id": table, "definition": {
            "name": "inventory", "primary_key_column_id": columns[0]["column_id"], "columns": columns,
        }})
        send("POST", "/catalog/views", {"view_id": view, "name": "inventory_report",
                                        "sql": "SELECT sku, on_hand, active FROM inventory"})
        self.assertEqual(drain(self.pg, send, table, mapped=True)["confirmed_position"], "1")
        self.assertEqual(rows(), [
            (("int64", "-3"), ("int64", "2"), ("bool", None)),
            (("int64", "19"), ("int64", "5"), ("bool", False)),
        ])
        sql(PSQL, """
            BEGIN;
            UPDATE "Warehouse Read"."Stock Items" SET "On Hand" = -32768, "Active" = true WHERE "SKU" = -3;
            UPDATE "Warehouse Read"."Stock Items" SET "Active" = NULL WHERE "SKU" = 19;
            COMMIT;
        """)

        def lose_reply(method, path, payload=None):
            result = send(method, path, payload)
            if path == "/source-batches" and not result["replayed_receipt"]:
                self.assertEqual(result["receipt"]["offset"], "2")
                raise ConnectionError("lost boolean correction reply")
            return result

        with self.assertRaisesRegex(ConnectionError, "lost boolean correction reply"):
            drain(self.pg, lose_reply, table, mapped=True)
        inspection = postgres_outbox.inspect_outbox(self.pg, send, table, mapped=True)
        self.assertEqual((inspection["state"], inspection["confirmed_position"], inspection["rowvane_offset"]),
                         ("one_ahead", "1", "2"))
        self.assertTrue(inspection["receipt_verified"])
        self.assertEqual(drain(self.pg, send, table, mapped=True)["confirmed_position"], "2")
        self.assertEqual(rows(), [
            (("int64", "-3"), ("int64", "-32768"), ("bool", True)),
            (("int64", "19"), ("int64", "5"), ("bool", None)),
        ])

        sql(PSQL, """
            BEGIN;
            DELETE FROM "Warehouse Read"."Stock Items" WHERE "SKU" = -3;
            UPDATE "Warehouse Read"."Stock Items" SET "Active" = false WHERE "SKU" = 19;
            COMMIT;
        """)
        self.assertEqual(drain(self.pg, send, table, mapped=True)["confirmed_position"], "3")
        self.assertEqual(rows(), [(("int64", "19"), ("int64", "5"), ("bool", False))])
        sql(PSQL, 'ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "SKU" TYPE bigint')
        with self.assertRaisesRegex(RuntimeError, "PostgreSQL outbox query failed"):
            drain(self.pg, send, table, mapped=True)
        self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 3)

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

    def check_drift(self, session, restart):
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

        def inspect(alter_digest=False, move_catalog=False):
            catalog_reads = 0

            def read_only(method, path, payload=None):
                nonlocal catalog_reads
                self.assertEqual(method, "GET")
                self.assertIsNone(payload)
                reply = send(method, path, payload)
                if path == "/catalog":
                    catalog_reads += 1
                    if move_catalog and catalog_reads == 1:
                        send("POST", "/producers", {"producer_id": str(uuid4()), "definition": {"label": "concurrent commit"}})
                if alter_digest and "/partitions/" in path:
                    reply["latest_request_sha256"] = "0" * 64
                return reply

            report = postgres_outbox.inspect_outbox(self.pg, read_only, table, mapped=True)
            if move_catalog:
                self.assertEqual(catalog_reads, 2)
            return report

        before = send("GET", "/status")["published_commit"]
        unbound = inspect()
        self.assertEqual((unbound["state"], unbound["outbox_head"], unbound["pending_positions"]), ("unbound", "2", "2"))
        self.assertIsNone(unbound["confirmed_position"])
        self.assertIsNone(unbound["rowvane_offset"])
        self.assertEqual(self.pg("SELECT to_json(count(*)) FROM rowvane_orders.consumer"), 0)
        self.assertEqual(send("GET", "/status")["published_commit"], before)
        moved = inspect(move_catalog=True)
        self.assertEqual(moved["rowvane_commit"], str(int(before) + 1))
        before = moved["rowvane_commit"]

        def stop_before_source(method, path, payload=None):
            if (method, path) == ("POST", "/sources"):
                raise ConnectionError("source registration was not sent")
            return send(method, path, payload)

        with self.assertRaisesRegex(ConnectionError, "source registration was not sent"):
            drain(self.pg, stop_before_source, table, mapped=True)
        awaiting = inspect()
        self.assertEqual((awaiting["state"], awaiting["confirmed_position"]), ("awaiting_source", "0"))
        self.assertIsNone(awaiting["rowvane_offset"])
        self.assertEqual(send("GET", "/status")["published_commit"], before)

        with self.assertRaisesRegex(ConnectionError, "durable bootstrap reply"):
            drain(self.pg, send, table, prune_confirmed=True, mapped=True)
        self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 0)
        session = restart(1)
        self.assertEqual(int(send("GET", "/status")["limits"]["max_batch_ops"]), 1)
        before = send("GET", "/status")["published_commit"]
        pending = inspect()
        self.assertEqual((pending["state"], pending["confirmed_position"], pending["rowvane_offset"]), ("one_ahead", "0", "1"))
        self.assertTrue(pending["receipt_verified"])
        self.assertEqual(pending["rowvane_ahead_by"], "1")
        self.assertEqual(pending["pending_positions"], "2")
        self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 0)
        self.assertEqual(send("GET", "/status")["published_commit"], before)
        with self.assertRaisesRegex(RuntimeError, "receipt"):
            inspect(alter_digest=True)
        session = restart()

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
        caught_up = inspect()
        self.assertEqual((caught_up["state"], caught_up["confirmed_position"], caught_up["rowvane_offset"]), ("caught_up", "2", "2"))
        self.assertTrue(caught_up["receipt_verified"])
        unrelated = str(uuid4())
        sql(PSQL, f"UPDATE rowvane_orders.consumer SET instance_id = '{unrelated}'")
        try:
            with self.assertRaisesRegex(RuntimeError, "workspace or position"):
                inspect()
            self.assertEqual(self.pg("SELECT to_json(instance_id) FROM rowvane_orders.consumer"), unrelated)
        finally:
            sql(PSQL, f"UPDATE rowvane_orders.consumer SET instance_id = '{caught_up['instance_id']}'")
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
            inspect()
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


@unittest.skipUnless(PSQL, "ROWVANE_PSQL must connect to an empty disposable database")
class SelectSnapshotTest(MappedPostgresFixture, unittest.TestCase):
    def test_select_only_extract_preserves_typed_cells_and_imports_natively(self):
        role = f"rv_extract_{uuid4().hex}"
        self.addCleanup(sql, PSQL, f"DROP OWNED BY {role}; DROP ROLE {role};")
        sql(PSQL, f'''
            CREATE ROLE {role} NOLOGIN;
            GRANT {role} TO CURRENT_USER;
            CREATE TABLE "Warehouse Read"."Snapshots" (
                id uuid PRIMARY KEY, cost numeric(28,4), seen timestamptz,
                note text, units bigint, active boolean, hidden text
            );
            INSERT INTO "Warehouse Read"."Snapshots" VALUES
                ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', 9007199254740993.0001,
                    '1969-12-31 23:59:59.999999+00', U&'\\FEFF\\00E9' || E'\\r\\n"quote"', -9223372036854775808, true, 'private'),
                ('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', NULL, NULL, 'null', 9223372036854775807, false, 'private'),
                ('cccccccc-cccc-4ccc-8ccc-cccccccccccc', -1.0000, '2026-01-01 00:00:00.000001+00', NULL, 0, NULL, 'private');
            GRANT USAGE ON SCHEMA "Warehouse Read" TO {role};
            GRANT SELECT (id,cost,seen,note,units,active) ON "Warehouse Read"."Snapshots" TO {role};
        ''')
        columns = [("id", "uuid", False), ("cost", "decimal(28,4)", True), ("seen", "timestamp_utc", True),
                   ("note", "text", True), ("units", "int64", False), ("active", "bool", True)]
        specification = {"schema": "Warehouse Read", "table": "Snapshots", "table_name": "snapshot_rows", "key": "id",
                         "columns": [{"source": name, "target": name, "type": kind, "nullable": nullable}
                                     for name, kind, nullable in columns]}
        readonly = lambda statement: postgres_outbox.postgres_extract_query(PSQL, f"SET ROLE {role}; " + statement)
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-select-snapshot-") as directory:
            root = Path(directory)
            output = root / "extract"
            projection = root / "projection.json"
            projection.write_text(json.dumps(specification), encoding="utf-8")
            cli = [sys.executable, "-B", ROOT / "examples/postgres_outbox.py", "--psql", PSQL,
                   "--extract-snapshot", projection, "--output", output]
            with patch.dict(os.environ, {"PGOPTIONS": f"-c role={role}"}):
                exported = subprocess.run(cli, capture_output=True, timeout=35)
            self.assertEqual(exported.returncode, 0, exported.stderr)
            result = json.loads(exported.stdout)
            self.assertEqual(result["rows"], "3")
            self.assertEqual(result["scope"], "point-in-time-select-visible-rows")
            self.assertNotIn("aaaaaaaa", json.dumps(result))
            self.assertEqual(output.stat().st_mode & 0o777, 0o700)
            self.assertEqual({path.name for path in output.iterdir()}, {"snapshot.csv", "schema.json"})
            self.assertTrue(all(path.stat().st_mode & 0o777 == 0o600 for path in output.iterdir()))
            self.assertEqual(json.loads((output / "schema.json").read_text()), {
                "name": "snapshot_rows", "primary_key": "id",
                "columns": [{"name": name, "type": "text" if kind == "uuid" else kind, "nullable": nullable}
                            for name, kind, nullable in columns],
            })
            raw = (output / "snapshot.csv").read_bytes()
            self.assertIn('"\ufeffé\r\n""quote"""'.encode("utf-8"), raw)
            self.assertIn(b'"null"', raw)
            self.assertNotIn(b"private", raw)
            plan = root / "snapshot.plan.json"
            daemon_command(daemon, "prepare-csv-snapshot", "--schema", output / "schema.json", "--input",
                           output / "snapshot.csv", "--output", plan)
            runtime = root / "runtime"
            with self.fresh_daemon(runtime) as restart:
                session = restart()
                daemon_command(daemon, "apply-catalog", "--runtime-dir", runtime, "--plan", plan)
                view = str(uuid4())
                status, result = request(session, "POST", "/catalog/views", {"view_id": view, "name": "snapshot_report",
                                         "sql": "SELECT id, cost, seen, note, units, active FROM snapshot_rows"})
                self.assertEqual(status, 200, result)
                daemon_command(daemon, "ingest-live-file", "--runtime-dir", runtime, "--plan", plan,
                               "--input", output / "snapshot.csv")
                status, snapshot = request(session, "GET", f"/views/{view}/snapshot")
                self.assertEqual(status, 200)
                self.assertEqual([[cell["value"] for cell in row["values"]] for row in snapshot["rows"]], [
                    ["aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "9007199254740993.0001", "-1", '\ufeffé\r\n"quote"',
                     "-9223372036854775808", True],
                    ["bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", None, None, "null", "9223372036854775807", False],
                    ["cccccccc-cccc-4ccc-8ccc-cccccccccccc", "-1.0000", "1767225600000001", None, "0", None],
                ])
            # A denied column and an existing output must leave the destination untouched.
            denied = {**specification, "columns": [*specification["columns"], {
                "source": "hidden", "target": "hidden", "type": "text", "nullable": True}]}
            with self.assertRaises(RuntimeError):
                postgres_outbox.extract_snapshot(readonly, denied, root / "denied")
            self.assertFalse((root / "denied").exists())
            with self.assertRaises((ValueError, RuntimeError, FileExistsError)):
                postgres_outbox.extract_snapshot(readonly, specification, output)
            self.assertEqual((output / "snapshot.csv").read_bytes(), raw)
            sql(PSQL, f'''
                ALTER TABLE "Warehouse Read"."Snapshots" ENABLE ROW LEVEL SECURITY;
                CREATE POLICY extract_scope ON "Warehouse Read"."Snapshots" FOR SELECT TO {role}
                    USING (id = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb');
            ''')
            rls = postgres_outbox.extract_snapshot(readonly, specification, root / "visible")
            self.assertEqual(rls["rows"], "1")
            self.assertIn(b"bbbbbbbb", (root / "visible" / "snapshot.csv").read_bytes())
            self.assertNotIn(b"aaaaaaaa", (root / "visible" / "snapshot.csv").read_bytes())
            self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))

    def test_extract_keeps_one_snapshot_during_a_concurrent_commit(self):
        specification = {"schema": "Warehouse Read", "table": "Stock Items", "table_name": "stock_snapshot", "key": "SKU",
                         "columns": [{"source": "SKU", "target": "sku", "type": "int64", "nullable": False},
                                     {"source": "On Hand", "target": "quantity", "type": "int64", "nullable": False}]}
        with (tempfile.TemporaryDirectory(prefix="rowvane-select-cut-") as directory,
              ThreadPoolExecutor(max_workers=1) as executor,
              subprocess.Popen([PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--file=-"],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as writer):
            root = Path(directory)
            # The additional advisory-lock barrier is test-only. It pauses the
            # checked COPY after it takes its single statement snapshot.
            writer.stdin.write("SELECT pg_advisory_lock(81237);\nSELECT 'locked';\n")
            writer.stdin.flush()
            self.assertTrue(select.select([writer.stdout], [], [], 5)[0])
            self.assertEqual(writer.stdout.readline().rstrip("\n"), "")
            self.assertEqual(writer.stdout.readline().strip(), "locked")

            def pausing_read(statement):
                statement = statement.replace("COPY (WITH shape AS MATERIALIZED (",
                    "COPY (WITH barrier AS MATERIALIZED (SELECT pg_advisory_lock(81237)), shape AS MATERIALIZED (", 1)
                statement = statement.replace(" AS matched), sampled AS (", " AS matched FROM barrier), sampled AS (", 1)
                return postgres_outbox.postgres_extract_query(PSQL, statement)

            extraction = executor.submit(postgres_outbox.extract_snapshot, pausing_read, specification, root / "before")
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if self.pg("SELECT to_json(EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND objid=81237 AND NOT granted))"):
                        break
                    time.sleep(0.025)
                else:
                    self.fail("extract did not reach the snapshot barrier")
                ddl = sql(PSQL, 'SET lock_timeout=\'100ms\'; ALTER TABLE "Warehouse Read"."Stock Items" ADD COLUMN drift bigint;',
                          check=False)
                self.assertNotEqual(ddl.returncode, 0, "DDL replaced the relation shape before the row COPY")
                sql(PSQL, 'UPDATE "Warehouse Read"."Stock Items" SET "On Hand"=123 WHERE "SKU"=-3;')
            finally:
                writer.stdin.write("SELECT pg_advisory_unlock(81237);\n")
                writer.stdin.close()
                writer.wait(timeout=5)
            result = extraction.result(timeout=10)
            self.assertEqual(result["rows"], "2")
            self.assertIn(b'"-3","2"', (root / "before" / "snapshot.csv").read_bytes())
            postgres_outbox.extract_snapshot(lambda q: postgres_outbox.postgres_extract_query(PSQL, q), specification, root / "after")
            self.assertIn(b'"-3","123"', (root / "after" / "snapshot.csv").read_bytes())

    def test_publication_race_preserves_existing_directory(self):
        specification = {"schema": "Warehouse Read", "table": "Stock Items", "table_name": "stock_snapshot", "key": "SKU",
                         "columns": [{"source": "SKU", "target": "sku", "type": "int64", "nullable": False}]}
        with tempfile.TemporaryDirectory(prefix="rowvane-extract-conflict-") as directory:
            root = Path(directory)
            target = root / "extract"

            def conflicted(statement):
                output = postgres_outbox.postgres_extract_query(PSQL, statement)
                target.mkdir()
                (target / "untouched").write_text("existing", encoding="utf-8")
                return output

            with self.assertRaises(RuntimeError):
                postgres_outbox.extract_snapshot(conflicted, specification, target)
            self.assertEqual(list(root.iterdir()), [target])
            self.assertEqual(list(target.iterdir()), [target / "untouched"])
            self.assertEqual((target / "untouched").read_text(), "existing")

    def extract_while_waiting_for_rewrite(self, specification, target, alteration):
        with (ThreadPoolExecutor(max_workers=1) as executor,
              subprocess.Popen([PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--file=-"],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as ddl):
            ddl.stdin.write('BEGIN; ALTER TABLE "Warehouse Read"."Stock Items" ALTER COLUMN "On Hand" '
                            + alteration + '; SELECT \'locked\';\n')
            ddl.stdin.flush()
            self.assertTrue(select.select([ddl.stdout], [], [], 5)[0], "DDL did not acquire its lock")
            self.assertEqual(ddl.stdout.readline().strip(), "locked")
            extraction = executor.submit(postgres_outbox.extract_snapshot,
                                         lambda q: postgres_outbox.postgres_extract_query(PSQL, q), specification, target)
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if self.pg('''SELECT to_json(EXISTS(SELECT 1 FROM pg_locks
                        WHERE relation='"Warehouse Read"."Stock Items"'::regclass
                        AND mode='AccessShareLock' AND NOT granted))'''):
                        break
                    time.sleep(0.025)
                else:
                    self.fail("extract did not wait for the DDL lock")
            finally:
                ddl.stdin.write("COMMIT;\n")
                ddl.stdin.close()
                self.assertEqual(ddl.wait(timeout=5), 0)
            return extraction.result(timeout=10)

    def test_extract_refuses_type_changed_while_waiting_for_table_lock(self):
        specification = {"schema": "Warehouse Read", "table": "Stock Items", "table_name": "stock_snapshot", "key": "SKU",
                         "columns": [{"source": "SKU", "target": "sku", "type": "int64", "nullable": False},
                                     {"source": "On Hand", "target": "quantity", "type": "int64", "nullable": False}]}
        with tempfile.TemporaryDirectory(prefix="rowvane-select-rewrite-") as directory:
            target = Path(directory) / "extract"
            with self.assertRaises(RuntimeError):
                self.extract_while_waiting_for_rewrite(specification, target, 'TYPE text USING "On Hand"::text')
            self.assertFalse(target.exists())
            self.assertEqual(list(Path(directory).iterdir()), [])
            self.assertEqual(self.pg('SELECT to_json(count(*)) FROM "Warehouse Read"."Stock Items"'), 2)

    def test_extract_reads_rewritten_rows_when_projected_types_still_match(self):
        specification = {"schema": "Warehouse Read", "table": "Stock Items", "table_name": "stock_snapshot", "key": "SKU",
                         "columns": [{"source": "SKU", "target": "sku", "type": "int64", "nullable": False},
                                     {"source": "On Hand", "target": "quantity", "type": "int64", "nullable": False}]}
        with tempfile.TemporaryDirectory(prefix="rowvane-select-rewrite-") as directory:
            target = Path(directory) / "extract"
            result = self.extract_while_waiting_for_rewrite(specification, target, 'TYPE bigint USING "On Hand" + 100')
            self.assertEqual(result["rows"], "2")
            self.assertEqual(set((target / "snapshot.csv").read_bytes().splitlines()),
                             {b"sku,quantity", b'"-3","102"', b'"19","105"'})

    def test_extract_refuses_incomplete_or_invalid_projection_without_output(self):
        specification = {"schema": "Warehouse Read", "table": "Stock Items", "table_name": "stock_snapshot", "key": "SKU",
                         "columns": [{"source": "SKU", "target": "sku", "type": "int64", "nullable": False},
                                     {"source": "Unit Cost", "target": "cost", "type": "int64", "nullable": False}]}
        with tempfile.TemporaryDirectory(prefix="rowvane-extract-refusal-") as directory:
            root = Path(directory)
            pg = lambda statement: postgres_outbox.postgres_extract_query(PSQL, statement)
            with self.assertRaises((ValueError, RuntimeError)):
                postgres_outbox.extract_snapshot(pg, specification, root / "nullable_mismatch")
            wrong_type = {**specification, "columns": [{**specification["columns"][0], "type": "text"}]}
            with self.assertRaises((ValueError, RuntimeError)):
                postgres_outbox.extract_snapshot(pg, wrong_type, root / "type_mismatch")
            valid = {**specification, "columns": [specification["columns"][0]]}
            with patch.object(postgres_outbox, "MAX_EXTRACT_ROWS", 1):
                with self.assertRaises(RuntimeError):
                    postgres_outbox.extract_snapshot(pg, valid, root / "row_limit")
            with patch.object(postgres_outbox, "MAX_EXTRACT_BYTES", 8):
                with self.assertRaises(RuntimeError):
                    postgres_outbox.extract_snapshot(pg, valid, root / "byte_limit")
            with patch.object(postgres_outbox, "MAX_EXTRACT_COPY_BYTES", 12):
                with self.assertRaises(RuntimeError):
                    postgres_outbox.extract_snapshot(pg, valid, root / "copy_limit")
            # A column can be deliberately selected as an import key only if
            # every role-visible row has a unique non-null value.
            duplicated = {**valid, "key": "On Hand", "columns": [{"source": "On Hand", "target": "key", "type": "int64", "nullable": False}]}
            sql(PSQL, 'UPDATE "Warehouse Read"."Stock Items" SET "On Hand"=9;')
            with self.assertRaises(RuntimeError):
                postgres_outbox.extract_snapshot(pg, duplicated, root / "duplicates")
            oversized = {**valid, "columns": [valid["columns"][0], {"source": "stock_note", "target": "note", "type": "text", "nullable": True}]}
            sql(PSQL, 'UPDATE "Warehouse Read"."Stock Items" SET stock_note=repeat(\'x\', 16385);')
            with self.assertRaises(RuntimeError):
                postgres_outbox.extract_snapshot(pg, oversized, root / "cell_limit")
            self.assertEqual(list(root.iterdir()), [])
            sql(PSQL, 'DELETE FROM "Warehouse Read"."Stock Items";')
            empty = postgres_outbox.extract_snapshot(pg, valid, root / "empty")
            self.assertEqual(empty["rows"], "0")
            self.assertEqual((root / "empty" / "snapshot.csv").read_bytes(), b"sku\n")


class SelectSnapshotArgumentsTest(unittest.TestCase):
    def test_truncated_copy_never_becomes_an_empty_snapshot(self):
        columns = [{"source": "id", "target": "id", "type": "int64", "nullable": False}]
        with self.assertRaises(RuntimeError):
            postgres_outbox.snapshot_csv(columns, b'"{""matched"":true}"\n')
        with self.assertRaises(RuntimeError):
            postgres_outbox.snapshot_csv(columns, b'"{""matched"":1}"\n"{""complete"":true}"\n')
        with self.assertRaises(RuntimeError):
            postgres_outbox.snapshot_csv(columns, b'"{""matched"":true}"\n"{""complete"":true}"')

    def test_copy_sql_union_order_does_not_change_verified_result(self):
        columns = [{"source": "id", "target": "id", "type": "int64", "nullable": False}]
        row = b'"[""1""]"\n'
        shape = b'"{""matched"":true}"\n'
        footer = b'"{""complete"":true}"\n'
        self.assertEqual(postgres_outbox.snapshot_csv(columns, row + shape + footer), (b'id\n"1"\n', 1))
        for invalid in (shape + row + shape + footer, row + footer, shape + footer + row):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                postgres_outbox.snapshot_csv(columns, invalid)

    def test_invalid_extract_cli_inputs_refuse_before_connection_or_output(self):
        with tempfile.TemporaryDirectory(prefix="rowvane-select-arguments-") as directory:
            root = Path(directory)
            projection = root / "projection.json"
            projection.write_text('{"schema":"public","schema":"other"}', encoding="utf-8")
            command = [sys.executable, "-B", ROOT / "examples/postgres_outbox.py", "--psql", "/nonexistent",
                       "--extract-snapshot", projection, "--output", root / "out"]
            for extra in ([], ["--mapped"], ["--runtime-dir", str(root)], ["--once"], ["--audit-max-rows", "1"]):
                with self.subTest(extra=extra):
                    refused = subprocess.run([*command, *extra], capture_output=True, timeout=5)
                    self.assertNotEqual(refused.returncode, 0)
                    self.assertEqual(refused.stdout, b"")
                    self.assertNotIn(b"psql was not found", refused.stderr)
                    self.assertFalse((root / "out").exists())
