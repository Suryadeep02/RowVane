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


@unittest.skipUnless(PSQL, "ROWVANE_PSQL must connect to an empty disposable database")
class NamedPostgresCaptureTest(MappedPostgresFixture, unittest.TestCase):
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
