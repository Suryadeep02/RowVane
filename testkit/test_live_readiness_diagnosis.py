from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
from threading import Barrier
from time import sleep
import unittest
from uuid import uuid4

from examples import rehearse_report as rehearsal


ROOT = Path(__file__).resolve().parents[1]
DAEMON = Path(os.environ.get("ROWVANE_DAEMON", ROOT / "target/debug/rowvane-daemon")).resolve()


def instant(value):
    return {"type": "timestamp_utc", "value": str(value)}


@unittest.skipUnless(DAEMON.is_file(), "build rowvane-daemon or set ROWVANE_DAEMON")
class ReadinessDiagnosisTest(unittest.TestCase):
    def test_same_cut_details_locate_a_late_and_unset_partition_across_one_hundred_partitions(self):
        with rehearsal.local_workspace(DAEMON) as workspace, rehearsal.serve(DAEMON, workspace) as session:
            tables = {
                f"feed_{index}": {"name": f"feed_{index}", "primary_key": "id",
                                  "columns": [{"name": "id", "type": "int64", "nullable": False}]}
                for index in range(4)
            }
            table_ids = rehearsal.register_tables(session, tables)
            sources = {}
            for name, table_id in table_ids.items():
                source_id = sources[name] = str(uuid4())
                rehearsal.call(session, "POST", "/sources", {"source_id": source_id, "definition": {
                    "table_id": table_id, "partitions": 25, "mode": "versioned",
                }})
            before = rehearsal.call(session, "GET", "/status")
            requirements = {
                "format_version": "3", "instance_id": before["instance_id"], "lineage": {"kind": "original"},
                "positions": [],
                "watermarks": [{"source_id": source, "epoch": "1", "min_watermark": instant(100)}
                               for source in sources.values()],
                "rolling_clocks": [{"source_id": sources["feed_0"], "epoch": "1", "min_rolling_time": instant(110)}],
            }
            for name, source_id in sources.items():
                for partition in range(25):
                    if name == "feed_3" and partition == 24:
                        continue
                    watermark = 90 if (name, partition) == ("feed_2", 17) else 120
                    rehearsal.call(session, "POST", "/source-controls", {
                        "source_id": source_id, "epoch": "1", "partition": partition, "sequence": "1",
                        "expected_offset": "0", "action": {"op": "advance_watermark", "watermark": instant(watermark)},
                    })
            rehearsal.call(session, "POST", "/source-clocks", {
                "source_id": sources["feed_0"], "epoch": "1", "sequence": "1", "time": instant(100),
            })
            current = rehearsal.call(session, "GET", "/status")
            legacy = rehearsal.call(session, "POST", "/source-progress/check", requirements)
            detailed = rehearsal.call(session, "POST", "/source-progress/check?details=yes", requirements)
            self.assertEqual(rehearsal.cut(detailed), rehearsal.cut(current))
            self.assertEqual(detailed["report"], legacy["report"])
            self.assertNotIn("partition_details", legacy)
            self.assertEqual(detailed["report"]["rolling_clocks"][0]["state"], "waiting")
            details = detailed["partition_details"]
            self.assertEqual(sum(len(source["partitions"]) for source in details), 100)
            blockers = {(source["source_id"], partition["partition"], None if partition["watermark"] is None
                         else partition["watermark"]["value"]) for source in details for partition in source["partitions"]
                        if not partition["ended"] and (partition["watermark"] is None or int(partition["watermark"]["value"]) < 100)}
            self.assertEqual(blockers, {(sources["feed_2"], 17, "90"), (sources["feed_3"], 24, None)})
            self.assertEqual(rehearsal.cut(rehearsal.call(session, "GET", "/status")), rehearsal.cut(current))

    def test_each_read_uses_one_cut_while_partition_watermarks_advance(self):
        with rehearsal.local_workspace(DAEMON) as workspace, rehearsal.serve(DAEMON, workspace) as session:
            table_ids = rehearsal.register_tables(session, {
                "deliveries": {"name": "deliveries", "primary_key": "id",
                               "columns": [{"name": "id", "type": "int64", "nullable": False}]},
            })
            source_id = str(uuid4())
            rehearsal.call(session, "POST", "/sources", {"source_id": source_id, "definition": {
                "table_id": table_ids["deliveries"], "partitions": 2, "mode": "versioned",
            }})

            def advance(partition, sequence):
                return rehearsal.call(session, "POST", "/source-controls", {
                    "source_id": source_id, "epoch": "1", "partition": partition, "sequence": str(sequence),
                    "expected_offset": "0", "action": {
                        "op": "advance_watermark", "watermark": instant(10 * sequence + partition),
                    },
                })

            for partition in range(2):
                advance(partition, 1)
            initial = rehearsal.call(session, "GET", "/status")
            requirements = {
                "format_version": "2", "instance_id": initial["instance_id"], "lineage": {"kind": "original"},
                "positions": [], "watermarks": [{"source_id": source_id, "epoch": "1", "min_watermark": instant(50)}],
            }
            route = "/source-progress/check?details=yes"
            barrier = Barrier(2, timeout=10)

            def write():
                barrier.wait()
                for sequence in range(2, 9):
                    for partition in range(2):
                        advance(partition, sequence)
                        sleep(0.008)

            def check():
                result = rehearsal.call(session, "POST", route, requirements)
                report = result["report"]
                self.assertEqual(rehearsal.cut(result), rehearsal.cut(report))
                (details,) = result["partition_details"]
                self.assertEqual(details["table_id"], table_ids["deliveries"])
                values = [int(part["watermark"]["value"]) for part in details["partitions"]]
                watermark = min(values)
                self.assertEqual(report["watermarks"][0]["observed_watermark"], instant(watermark))
                self.assertEqual(report["status"], "ready" if watermark >= 50 else "waiting")
                # Each alternating write publishes one commit. Match the exact pair to that commit.
                distance = int(result["published_commit"]) - int(initial["published_commit"])
                self.assertEqual(values, [10 * (1 + (distance + 1) // 2), 11 + 10 * (distance // 2)])
                return distance

            self.assertEqual(check(), 0)
            intermediate = set()
            with ThreadPoolExecutor(max_workers=1) as pool:
                writer = pool.submit(write)
                barrier.wait()
                while not writer.done():
                    intermediate.add(check())
                writer.result()
            self.assertTrue(any(0 < distance < 14 for distance in intermediate), intermediate)
            self.assertEqual(check(), 14)
            final = rehearsal.call(session, "GET", "/status")
            self.assertEqual(int(final["published_commit"]), int(initial["published_commit"]) + 14)

    def test_detailed_checks_require_authentication_and_leave_offset_only_reports_compatible(self):
        with rehearsal.local_workspace(DAEMON) as workspace, rehearsal.serve(DAEMON, workspace) as session:
            tables = rehearsal.register_tables(session, {
                "orders": {"name": "orders", "primary_key": "id",
                           "columns": [{"name": "id", "type": "int64", "nullable": False}]},
            })
            source_id = str(uuid4())
            rehearsal.call(session, "POST", "/sources", {"source_id": source_id, "definition": {
                "table_id": tables["orders"], "partitions": 1, "mode": "versioned",
            }})
            initial = rehearsal.call(session, "GET", "/status")
            requirements = {
                "format_version": "1", "instance_id": initial["instance_id"],
                "lineage": {"kind": "original"},
                "positions": [{"source_id": source_id, "epoch": "1", "partition": 0, "min_offset": "1"}],
            }
            route = "/source-progress/check"
            unauthenticated = {**session, "bearer_token": "0" * 64}
            status, _ = rehearsal.request(unauthenticated, "POST", route + "?details=yes", requirements)
            self.assertEqual(status, 401)
            status, _ = rehearsal.request(session, "POST", route + "?details=unexpected", requirements)
            self.assertEqual(status, 404)
            detailed = rehearsal.call(session, "POST", route + "?details=yes", requirements)
            self.assertEqual(detailed.pop("partition_details"), [])
            self.assertEqual(detailed["report"], rehearsal.call(session, "POST", route, requirements)["report"])
            self.assertEqual(rehearsal.cut(initial), rehearsal.cut(rehearsal.call(session, "GET", "/status")))
