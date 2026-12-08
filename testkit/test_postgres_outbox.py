"""Test the live adapter with ROWVANE_PSQL pointed at a disposable PostgreSQL database."""

from pathlib import Path
import json
import os
import select
import subprocess
import sys
import tempfile
import time
import unittest
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "examples"))
from postgres_outbox import drain, postgres_query
from revenue_integration import daemon_command, request, wait_for_session


TABLE = "11111111-1111-4111-8111-111111111111"
PSQL = os.environ.get("ROWVANE_PSQL")


def sql(psql, commands, check=True):
    return subprocess.run([psql, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--file=-"],
                          input=commands, text=True, capture_output=True, check=check, timeout=15)


@unittest.skipUnless(PSQL, "ROWVANE_PSQL must connect to an empty disposable database")
class LivePostgresTest(unittest.TestCase):
    def test_live_transactions_and_crash_before_postgres_checkpoint(self):
        daemon = Path(os.environ.get("ROWVANE_DAEMON", "target/debug/rowvane-daemon")).resolve()
        setup = (ROOT / "examples/postgres_outbox.sql").read_text()
        sql(PSQL, setup)
        try:
            oversized = sql(PSQL, "INSERT INTO public.orders SELECT n, 1, NULL FROM generate_series(1, 1001) n",
                            check=False)
            self.assertNotEqual(oversized.returncode, 0)
            self.assertIn("at most 1000 distinct orders", oversized.stderr)
            self.assertEqual(postgres_query(PSQL, "SELECT to_json(count(*)) FROM public.orders"), 0)
            self.assertEqual(postgres_query(PSQL, "SELECT to_json(position) FROM rowvane_orders.feed"), 0)
            sql(PSQL, "BEGIN; INSERT INTO public.orders SELECT n, 1, NULL FROM generate_series(1, 1000) n; "
                      "UPDATE public.orders SET amount_minor = 5 WHERE id = 1000; ROLLBACK;")
            with tempfile.TemporaryDirectory(prefix="rowvane-pg-test-") as directory:
                root = Path(directory)
                runtime = root / "runtime"
                runtime.mkdir(mode=0o700)
                data = root / "data"
                daemon_command(daemon, "demo-init", "--sample", "revenue", "--data-dir", data)
                process = subprocess.Popen([daemon, "serve", "--data-dir", data, "--runtime-dir", runtime,
                                            "--bind", "127.0.0.1:0"], stdout=subprocess.DEVNULL)
                try:
                    session = wait_for_session(runtime, process)
                    self.check_transactions(runtime, session)
                finally:
                    process.terminate()
                    process.wait(timeout=10)
        finally:
            sql(PSQL, "DROP TABLE public.orders; DROP SCHEMA rowvane_orders CASCADE;")

    def check_transactions(self, runtime, session):
        def send(method, path, payload=None):
            status, document = request(session, method, path, payload)
            self.assertEqual(status, 200, f"{method} {path}")
            return document

        pg = lambda statement: postgres_query(PSQL, statement)
        view = str(uuid4())
        view_route = f"/views/{view}/snapshot"
        send("POST", "/catalog/views", {"view_id": view, "name": "orders_outbox",
             "sql": "SELECT id, customer_id, amount_minor FROM orders"})
        observed = []

        def inspect_send(method, path, payload=None):
            response = send(method, path, payload)
            if path == "/source-batches":
                observed.append((response["receipt"]["offset"], response["replayed_receipt"],
                                 len(response["receipt"]["outcomes"])))
            return response

        sql(PSQL, "BEGIN; INSERT INTO public.orders VALUES (999, 1, 1); ROLLBACK; "
                  "BEGIN; INSERT INTO public.orders VALUES (101, 1, 3000); "
                  "INSERT INTO public.orders VALUES (102, 2, 8000); COMMIT;")
        result = drain(pg, inspect_send, TABLE)
        source_route = f"/sources/{result['source_id']}/partitions/0"
        self.assertEqual(observed, [("1", False, 2)])
        self.assertEqual(result["confirmed_position"], "1")
        self.assertEqual(result["rowvane_offset"], "1")
        self.assertEqual(pg("SELECT to_json(feed_id) FROM rowvane_orders.consumer"), result["source_id"])
        replacement = "UPDATE rowvane_orders.feed SET feed_id = gen_random_uuid()"
        self.assertNotEqual(sql(PSQL, replacement, check=False).returncode, 0)

        sql(PSQL, "BEGIN; UPDATE public.orders SET amount_minor = 4500 WHERE id = 101; "
                  "UPDATE public.orders SET amount_minor = 4700 WHERE id = 101; "
                  "DELETE FROM public.orders WHERE id = 102; COMMIT;")
        child = subprocess.run([sys.executable, "-B", __file__, "crash-worker", runtime / "session.json"],
                               capture_output=True, text=True, timeout=20)
        self.assertEqual(child.returncode, 73, child.stderr)
        self.assertEqual(send("GET", source_route)["high_water"], "2")
        self.assertEqual(str(pg("SELECT to_json(confirmed_position) FROM rowvane_orders.consumer")), "1")

        observed.clear()
        result = drain(pg, inspect_send, TABLE)
        self.assertEqual(observed, [("2", True, 2)])
        self.assertEqual(result["confirmed_position"], "2")
        self.assertEqual(result["rowvane_offset"], "2")
        self.assertEqual([cell["value"] for cell in send("GET", view_route)["rows"][0]["values"]],
                         ["101", "1", "4700"])
        before = send("GET", "/status")["published_commit"]
        self.assertEqual(drain(pg, send, TABLE), result)
        self.assertEqual(send("GET", "/status")["published_commit"], before)
        self.assertNotEqual(sql(PSQL, "TRUNCATE public.orders", check=False).returncode, 0)
        self.assertNotEqual(sql(PSQL, "UPDATE public.orders SET id = 201 WHERE id = 101", check=False).returncode, 0)
        self.check_write_order(pg, send)
        adapter = [sys.executable, "-B", ROOT / "examples/postgres_outbox.py", "--runtime-dir", runtime,
                   "--table-id", TABLE, "--psql", PSQL]
        once = subprocess.run(adapter + ["--once"], capture_output=True, text=True, check=True, timeout=20)
        result = json.loads(once.stdout)
        self.assertEqual(result["confirmed_position"], "4")
        rows = send("GET", view_route)["rows"]
        self.assertCountEqual([[cell["value"] for cell in row["values"]] for row in rows],
                              [["101", "1", "4700"], ["103", "2", None], ["104", "2", "9000"]])
        with subprocess.Popen(adapter, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as watcher:
            try:
                sql(PSQL, "UPDATE public.orders SET amount_minor = 9500 WHERE id = 104")
                self.assertTrue(select.select([watcher.stdout], [], [], 10)[0], "live adapter did not publish")
                self.assertEqual(json.loads(watcher.stdout.readline())["confirmed_position"], "5")
            finally:
                watcher.terminate()
                watcher.wait(timeout=5)
        rows = send("GET", view_route)["rows"]
        self.assertIn(["104", "2", "9500"], [[cell["value"] for cell in row["values"]] for row in rows])
        mismatched = "UPDATE rowvane_orders.consumer SET confirmed_position = 1, rowvane_offset = 1"
        sql(PSQL, mismatched)
        with self.assertRaisesRegex(RuntimeError, "position"):
            drain(pg, send, TABLE)
        self.assertEqual(send("GET", source_route)["high_water"], "5")

    def check_write_order(self, pg, send):
        flags = [PSQL, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--file=-"]
        with subprocess.Popen(flags, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True) as first:
            try:
                first.stdin.write("BEGIN; INSERT INTO public.orders VALUES (103, 2, NULL);\n\\echo locked\n")
                first.stdin.flush()
                self.assertTrue(select.select([first.stdout], [], [], 5)[0], "first transaction did not acquire its lock")
                self.assertEqual(first.stdout.readline().strip(), "locked")
                with subprocess.Popen(flags + ["--command=INSERT INTO public.orders VALUES (104, 2, 9000)"],
                                      stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as second:
                    try:
                        deadline = time.monotonic() + 5
                        while not pg("SELECT to_json(count(*) > 0) FROM pg_stat_activity "
                                     "WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO public.orders VALUES (104%'"):
                            self.assertLess(time.monotonic(), deadline, "second writer did not wait for the first")
                            time.sleep(0.02)
                        self.assertEqual(drain(pg, send, TABLE)["confirmed_position"], "2")
                        first.stdin.write("COMMIT;\n\\q\n")
                        first.stdin.flush()
                        self.assertEqual(first.wait(timeout=10), 0)
                        self.assertEqual(second.wait(timeout=10), 0)
                    finally:
                        if second.poll() is None:
                            second.kill()
            finally:
                if first.poll() is None:
                    first.kill()
        self.assertEqual(pg("SELECT json_agg(id ORDER BY position) FROM rowvane_orders.change_log WHERE position >= 3"),
                         [103, 104])


def crash_worker(session_file):
    session = json.loads(Path(session_file).read_text())

    def send(method, path, payload=None):
        status, document = request(session, method, path, payload)
        if status != 200:
            raise RuntimeError(f"Unexpected HTTP status {status}")
        if path == "/source-batches" and document["receipt"]["offset"] == "2":
            os._exit(73)
        return document

    drain(lambda statement: postgres_query(PSQL, statement), send, TABLE)


if __name__ == "__main__":
    if sys.argv[1:2] == ["crash-worker"]:
        crash_worker(sys.argv[2])
    else:
        unittest.main()
