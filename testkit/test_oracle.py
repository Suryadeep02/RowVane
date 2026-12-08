import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest
from oracle import Oracle, decode_line, MAX_MESSAGE_BYTES


def integer(value):
    return {"type": "int64", "value": None if value is None else str(value)}


def payload(rows, sql, output_types):
    return {
        "tables": [{
            "id": "11111111-1111-4111-8111-111111111111",
            "name": "facts",
            "schema": {"columns": [
                {"name": "id", "data_type": "int64", "nullable": False},
                {"name": "amount", "data_type": "int64", "nullable": True},
            ], "primary_key": 0},
            "rows": [[integer(key), integer(amount)] for key, amount in rows],
        }],
        "queries": [{"id": "result", "sql": sql, "types": output_types}],
    }


class OracleTests(unittest.TestCase):
    def setUp(self):
        self.oracle = Oracle()

    def tearDown(self):
        self.oracle.close()

    def test_exact_wide_sum_and_count_are_typed_without_float_conversion(self):
        result = self.oracle.evaluate(payload([(1, 9223372036854775807), (2, 1)],
            "SELECT SUM(amount) AS total, COUNT(*) AS n FROM facts", ["int128", "int128"]))
        self.assertEqual(result["outcome"], "ok", result)
        self.assertEqual(result["results"][0]["rows"], [{"values": [
            {"type": "int128", "value": "9223372036854775808"},
            {"type": "int128", "value": "2"},
        ], "multiplicity": "1"}])
        self.assertEqual(result["version"], "2.0.0")
        self.assertEqual(result["results"][0].get("columns"), [
            {"name": "total", "type": "int128"}, {"name": "n", "type": "int128"},
        ])

    def test_subprocess_serves_a_query_under_worker_resource_limits(self):
        request = {"request_id": "1", "payload": payload([(1, 9223372036854775807), (2, 1)],
            "SELECT SUM(amount) AS total FROM facts", ["int128"])}
        worker = subprocess.run(
            [sys.executable, "-I", "-B", "-X", "utf8", Path(__file__).with_name("oracle.py")],
            input=json.dumps(request) + "\n", text=True, capture_output=True,
            env={"PATH": "/usr/bin:/bin"}, timeout=10,
        )
        self.assertEqual(worker.returncode, 0, worker.stderr)
        result = json.loads(worker.stdout)
        self.assertEqual(result.get("request_id"), "1", result)
        self.assertEqual(result.get("outcome"), "ok", result)
        self.assertEqual(result["results"][0]["rows"], [{
            "values": [{"type": "int128", "value": "9223372036854775808"}], "multiplicity": "1",
        }])

    def test_duplicate_rows_are_a_bag_and_next_request_replaces_prior_base_state(self):
        result = self.oracle.evaluate(payload([(1, 7), (2, 7)], "SELECT amount FROM facts", ["int64"]))
        self.assertEqual(result["outcome"], "ok", result)
        self.assertEqual(result["results"][0]["rows"], [{"values": [integer(7)], "multiplicity": "2"}])
        result = self.oracle.evaluate(payload([], "SELECT SUM(amount) AS total, COUNT(*) AS n FROM facts", ["int128", "int128"]))
        self.assertEqual(result["results"][0]["rows"], [{"values": [
            {"type": "int128", "value": None}, {"type": "int128", "value": "0"},
        ], "multiplicity": "1"}])

    def test_external_reads_extensions_and_multiple_statements_are_never_successful_checks(self):
        for sql in ["SELECT * FROM read_csv('/private/tmp/private-sentinel.csv')",
                    "SELECT * FROM read_csv('https://example.invalid/private-sentinel.csv')", "INSTALL httpfs",
                    "SELECT amount FROM facts; SELECT 1", "SET enable_external_access=true"]:
            result = self.oracle.evaluate(payload([], sql, ["int64"]))
            self.assertEqual(result["outcome"], "checker_error", result)
            self.assertNotEqual(result["code"], "NOT_IMPLEMENTED")

    def test_typed_input_coercions_and_unknown_fields_reject(self):
        good = payload([(1, 1)], "SELECT amount FROM facts", ["int64"])
        self.assertEqual(self.oracle.evaluate(good)["outcome"], "ok")
        for value in [1, "01", "+1", "-0", "9223372036854775808"]:
            bad = copy.deepcopy(good)
            bad["tables"][0]["rows"][0][1]["value"] = value
            self.assertEqual(self.oracle.evaluate(bad)["code"], "INVALID_INPUT")
        bad = copy.deepcopy(good)
        bad["tables"][0]["secret"] = "unexpected"
        self.assertEqual(self.oracle.evaluate(bad)["code"], "INVALID_INPUT")

    def test_wrong_declared_output_type_is_a_checker_error(self):
        result = self.oracle.evaluate(payload([(1, 1)], "SELECT amount FROM facts", ["text"]))
        self.assertEqual(result["outcome"], "checker_error")
        self.assertEqual(result["code"], "ORACLE_TYPE_MISMATCH")

    def test_decode_rejects_duplicate_keys_floats_and_oversized_messages(self):
        self.assertEqual(decode_line(b'{"tables":[],"queries":[]}'), {"tables": [], "queries": []})
        for line in [b'{"x":1,"x":2}', b'{"x":1,"\\u0078":2}', b'{"x":1.5}', b'x' * (MAX_MESSAGE_BYTES + 1)]:
            with self.assertRaises(ValueError):
                decode_line(line)

    def test_structural_type_errors_are_checker_errors_not_escaped_exceptions(self):
        good = payload([(1, 1)], "SELECT amount FROM facts", ["int64"])
        for location in ("output", "input"):
            bad = copy.deepcopy(good)
            if location == "output":
                bad["queries"][0]["types"] = [{"invalid": "type"}]
            else:
                bad["tables"][0]["schema"]["columns"][1]["data_type"] = []
            try:
                result = self.oracle.evaluate(bad)
            except Exception:
                result = {"outcome": "escaped_exception"}
            self.assertEqual(result["outcome"], "checker_error")


if __name__ == "__main__":
    unittest.main()
