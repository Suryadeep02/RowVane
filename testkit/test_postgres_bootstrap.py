"""Exercise orders bootstrap in an empty disposable ROWVANE_PSQL database."""

import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import time
import unittest
from uuid import uuid4

from testkit.test_postgres_outbox import PSQL, ROOT, TABLE, sql
from postgres_outbox import drain, postgres_query
from revenue_integration import daemon_command, request, wait_for_session


ORDERS = "CREATE TABLE public.orders (id bigint PRIMARY KEY, customer_id bigint NOT NULL, amount_minor bigint)"
INSTALLER = ROOT / "examples/postgres_outbox.sql"
ATTACH_COMMAND = [PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--set=attach_existing=on"]


@unittest.skipUnless(PSQL, "ROWVANE_PSQL must connect to an empty disposable database")
class PostgresBootstrapTest(unittest.TestCase):
    def setUp(self):
        self.assertTrue(self.pg("""
            SELECT to_json(to_regnamespace('rowvane_orders') IS NULL AND to_regclass('public.orders') IS NULL
                           AND to_regclass('public.orders_child') IS NULL
                           AND to_regprocedure('public.bootstrap_customer_amount()') IS NULL)
        """))
        self.addCleanup(self.reset_database)

    def pg(self, statement):
        return postgres_query(PSQL, statement)

    def reset_database(self):
        sql(PSQL, "DROP TABLE IF EXISTS public.orders, public.orders_child; "
                  "DROP FUNCTION IF EXISTS public.bootstrap_customer_amount(); "
                  "DROP SCHEMA IF EXISTS rowvane_orders CASCADE;")

    def attach(self, session_setup=""):
        return subprocess.run(ATTACH_COMMAND + ["--file=-"], input=session_setup + INSTALLER.read_text(),
                              capture_output=True, text=True, timeout=20)

    def test_attach_existing_table_preserves_rows_and_seeds_by_primary_key(self):
        sql(PSQL, ORDERS + "; INSERT INTO public.orders VALUES (100, 2, NULL), (-1, 1, 2000);")
        installed = self.attach()
        self.assertEqual(installed.returncode, 0, installed.stderr)
        self.assertEqual(self.pg("SELECT to_json(position) FROM rowvane_orders.feed"), 1)
        self.assertEqual(self.pg("SELECT json_agg(to_jsonb(c) ORDER BY c.id) FROM rowvane_orders.change_log c"), [
            {"id": -1, "position": 1, "image": {"id": -1, "customer_id": 1, "amount_minor": 2000}},
            {"id": 100, "position": 1, "image": {"id": 100, "customer_id": 2, "amount_minor": None}},
        ])
        self.assertEqual(self.pg("SELECT json_agg(id ORDER BY id) FROM public.orders"), [-1, 100])

    def test_refuses_invalid_tables_without_modifying_them(self):
        bad_tables = [
            (ORDERS.replace("amount_minor bigint", "amount_minor numeric"), "column"),
            (ORDERS.replace("customer_id bigint NOT NULL", "customer_id bigint"), "column"),
            (ORDERS.replace("amount_minor bigint", "amount_minor bigint, extra bigint"), "column"),
            (ORDERS.replace("amount_minor bigint", "amount_minor bigint GENERATED ALWAYS AS (customer_id) STORED"),
             "column"),
            (ORDERS.replace("id bigint PRIMARY KEY", "id bigint PRIMARY KEY DEFERRABLE"), "primary key"),
            (ORDERS.replace("id bigint PRIMARY KEY", "id bigint NOT NULL"), "primary key"),
            (ORDERS.replace("CREATE TABLE", "CREATE UNLOGGED TABLE"), "ordinary permanent"),
            (ORDERS + "; ALTER TABLE public.orders ENABLE ROW LEVEL SECURITY", "row-level security"),
            (ORDERS + "; CREATE TABLE public.orders_child () INHERITS (public.orders)", "inheritance"),
            (ORDERS.replace("public.orders", "public.orders_child") +
             "; CREATE TABLE public.orders () INHERITS (public.orders_child)", "inheritance"),
            (ORDERS + " PARTITION BY RANGE(id); "
             "CREATE TABLE public.orders_child PARTITION OF public.orders FOR VALUES FROM (0) TO (100)",
             "ordinary permanent"),
        ]
        for definition, error in bad_tables:
            with self.subTest(error=error, definition=definition):
                sql(PSQL, definition + "; INSERT INTO public.orders (id, customer_id) VALUES (1, 2);")
                self.assert_refused(error)
                self.assertEqual(self.pg("SELECT json_agg(o ORDER BY id) FROM public.orders o")[0]["id"], 1)
                self.reset_database()

    def test_rejects_too_many_existing_rows(self):
        sql(PSQL, ORDERS + "; INSERT INTO public.orders SELECT n, 2, NULL FROM generate_series(1, 100001) n;")
        self.assert_refused("100000")
        self.assertEqual(self.pg("SELECT to_json(count(*)) FROM public.orders"), 100001)

    def test_refuses_existing_application_triggers(self):
        sql(PSQL, ORDERS + "; INSERT INTO public.orders VALUES (1, 2, 10); " + """
            CREATE FUNCTION public.bootstrap_customer_amount() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF pg_trigger_depth() = 1 THEN
                    UPDATE public.orders SET amount_minor = 42 WHERE id = NEW.id;
                END IF;
                RETURN NULL;
            END;
            $$;
            CREATE TRIGGER adjust_after_write AFTER UPDATE ON public.orders FOR EACH ROW
            EXECUTE FUNCTION public.bootstrap_customer_amount();
        """)
        self.assert_refused("user triggers")
        sql(PSQL, "UPDATE public.orders SET amount_minor = 11 WHERE id = 1;")
        self.assertEqual(self.pg("SELECT to_json(amount_minor) FROM public.orders WHERE id = 1"), 42)

    def test_refuses_view_without_waiting_on_its_base_table(self):
        sql(PSQL, ORDERS.replace("public.orders", "public.orders_child") + "; "
                  "CREATE VIEW public.orders AS SELECT * FROM public.orders_child;")
        self.addCleanup(sql, PSQL, "DROP VIEW public.orders;")
        with subprocess.Popen([PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--file=-"],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True) as blocker:
            try:
                blocker.stdin.write("BEGIN; LOCK TABLE ONLY public.orders_child IN ACCESS EXCLUSIVE MODE;\n"
                                    "\\echo locked\n")
                blocker.stdin.flush()
                self.assertTrue(select.select([blocker.stdout], [], [], 5)[0], "base table lock was not acquired")
                self.assertEqual(blocker.stdout.readline().strip(), "locked")
                refused = self.attach("SET lock_timeout = '200ms';\n")
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn("ordinary permanent", refused.stderr)
                self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))
                blocker.stdin.write("ROLLBACK;\n\\q\n")
                blocker.stdin.flush()
                self.assertEqual(blocker.wait(timeout=5), 0)
            finally:
                if blocker.poll() is None:
                    blocker.kill()

    def assert_refused(self, error):
        triggers = ("SELECT to_json(count(*)) FROM pg_trigger WHERE "
                    "tgrelid = 'public.orders'::regclass AND NOT tgisinternal")
        before = self.pg(triggers)
        installed = self.attach()
        self.assertNotEqual(installed.returncode, 0)
        self.assertIn(error, installed.stderr)
        self.assertTrue(self.pg("SELECT to_json(to_regnamespace('rowvane_orders') IS NULL)"))
        self.assertEqual(self.pg(triggers), before)

    def test_bootstrap_receipt_and_waiting_writer_are_recovered_in_order(self):
        sql(PSQL, ORDERS + "; INSERT INTO public.orders SELECT n, 2, CASE WHEN n % 121 <> 0 THEN n * 2 END "
                          "FROM generate_series(1250, -1250, -1) n;")
        self.attach_with_waiting_writer()
        self.assertEqual(self.pg("""
            SELECT json_agg(positions ORDER BY position) FROM (
                SELECT position, count(*) AS rows, min(id) AS first_id, max(id) AS last_id
                FROM rowvane_orders.change_log GROUP BY position
            ) positions
        """), [
            {"position": 1, "rows": 1000, "first_id": -1250, "last_id": -251},
            {"position": 2, "rows": 1000, "first_id": -250, "last_id": 749},
            {"position": 3, "rows": 501, "first_id": 750, "last_id": 1250},
            {"position": 4, "rows": 2, "first_id": 0, "last_id": 1000},
        ])
        self.assertTrue(self.pg("SELECT to_json(image -> 'amount_minor' = 'null'::jsonb) "
                                "FROM rowvane_orders.change_log WHERE position = 2 AND id = 0"))
        self.assertTrue(self.pg("SELECT to_json(image IS NULL) "
                                "FROM rowvane_orders.change_log WHERE position = 4 AND id = 1000"))
        self.check_receipt_recovery()

    def attach_with_waiting_writer(self):
        marker = "LOCK TABLE ONLY public.orders IN ACCESS EXCLUSIVE MODE;"
        prefix, separator, remainder = INSTALLER.read_text().partition(marker)
        self.assertTrue(separator, "installer must lock only orders before reading the bootstrap cut")
        with subprocess.Popen(ATTACH_COMMAND + ["--file=-"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True) as installer:
            try:
                installer.stdin.write("SET default_transaction_isolation = 'repeatable read';\n" + prefix + separator
                                      + "\n\\echo locked\n")
                installer.stdin.flush()
                self.assertTrue(select.select([installer.stdout], [], [], 5)[0], "installer did not acquire its lock")
                self.assertEqual(installer.stdout.readline().strip(), "locked")
                command = """
                    SET application_name = 'rowvane_bootstrap_writer';
                    SET lock_timeout = '10s';
                    BEGIN;
                    UPDATE public.orders SET amount_minor = 1234 WHERE id = 0;
                    DELETE FROM public.orders WHERE id = 1000;
                    COMMIT;
                """
                with subprocess.Popen([PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--command", command],
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE) as writer:
                    try:
                        deadline = time.monotonic() + 5
                        while not self.pg("""
                            SELECT to_json(EXISTS (
                                SELECT FROM pg_locks l JOIN pg_stat_activity a USING (pid)
                                WHERE a.application_name = 'rowvane_bootstrap_writer' AND NOT l.granted
                                  AND l.relation = 'public.orders'::regclass
                            ))
                        """):
                            self.assertLess(time.monotonic(), deadline, "writer did not wait on orders")
                            time.sleep(0.05)
                        installer.stdin.write(remainder)
                        installer.stdin.close()
                        installer.stdin = None
                        _, install_errors = installer.communicate(timeout=15)
                        self.assertEqual(installer.returncode, 0, install_errors)
                        _, writer_errors = writer.communicate(timeout=10)
                        self.assertEqual(writer.returncode, 0, writer_errors)
                    finally:
                        if writer.poll() is None:
                            writer.kill()
            finally:
                if installer.poll() is None:
                    installer.kill()

    def check_receipt_recovery(self):
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        with tempfile.TemporaryDirectory(prefix="rowvane-bootstrap-test-") as directory:
            root = Path(directory)
            runtime = root / "runtime"
            runtime.mkdir(mode=0o700)
            daemon_command(daemon, "demo-init", "--sample", "revenue", "--data-dir", root / "data")
            with subprocess.Popen([daemon, "serve", "--data-dir", root / "data", "--runtime-dir", runtime,
                                   "--bind", "127.0.0.1:0"], stdout=subprocess.DEVNULL) as process:
                try:
                    session = wait_for_session(runtime, process)
                    self.verify_bootstrap(session)
                finally:
                    process.terminate()
                    process.wait(timeout=10)

    def verify_bootstrap(self, session):
        view = str(uuid4())
        source_id = self.pg("SELECT to_json(feed_id) FROM rowvane_orders.feed")
        sent = []

        def send(method, path, payload=None):
            response, document = request(session, method, path, payload)
            self.assertEqual(response, 200, f"{method} {path}")
            if path == "/source-batches":
                sent.append((payload, document["receipt"], document["published_commit"], document["replayed_receipt"]))
                if len(sent) == 1:
                    raise ConnectionError("bootstrap reply lost")
            return document

        send("POST", "/catalog/views", {"view_id": view, "name": "bootstrap_orders",
             "sql": "SELECT COUNT(*) AS orders, COUNT(amount_minor) AS priced, SUM(amount_minor) AS total FROM orders"})
        with self.assertRaisesRegex(ConnectionError, "bootstrap reply lost"):
            drain(self.pg, send, TABLE)
        self.assertEqual(self.pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer"), 0)
        self.assertEqual(send("GET", f"/sources/{source_id}/partitions/0")["high_water"], "1")
        result = drain(self.pg, send, TABLE)
        self.assertEqual((result["confirmed_position"], result["rowvane_offset"]), ("4", "4"))
        self.assertEqual(sent[0][:3], sent[1][:3])
        self.assertEqual([record[3] for record in sent], [False, True, False, False, False])
        self.assertEqual([len(record[0]["events"]) for record in sent], [1000, 1000, 1000, 501, 2])
        row, = send("GET", f"/views/{view}/snapshot")["rows"]
        self.assertEqual([value["value"] for value in row["values"]], ["2500", "2480", "-766"])


if __name__ == "__main__":
    unittest.main()
