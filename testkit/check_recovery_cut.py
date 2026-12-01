"""Independently check the synthetic revenue cut in a local recovery report."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "fixtures/revenue.json"
CHECKER = ROOT / "testkit/oracle.py"
UUID4 = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
SHA256 = re.compile(r"[0-9a-f]{64}")
DECIMAL = re.compile(r"0|-?[1-9][0-9]{0,38}")
CHECKER_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,63}")
PLATFORM = re.compile(r"[A-Za-z0-9_-]{1,32}")
FILESYSTEM = re.compile(r"[A-Za-z0-9_.+-]{1,32}")
S1_REQUEST_SHA256 = "482a690cecc0dcdc3cb5af74d0b32e9ac3a2dc7ac7093afdd3fc060bdfe7eef9"


def compact(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def checker_request(fixture, step):
    if not 0 <= step < len(fixture["batches"]):
        raise ValueError("Unknown revenue fixture cut")
    tables = {}
    for table in fixture["tables"]:
        definition = table["definition"]
        columns = definition["columns"]
        key = next(index for index, column in enumerate(columns)
                   if column["column_id"] == definition["primary_key_column_id"])
        tables[table["table_id"]] = {
            "id": table["table_id"], "name": definition["name"],
            "schema": {"primary_key": key, "columns": [
                {"name": col["name"], "data_type": col["type"], "nullable": col["nullable"]}
                for col in columns
            ]},
            "rows": {},
        }
    for batch in fixture["batches"][:step + 1]:
        for mutation in batch["mutations"]:
            table = tables[mutation["table_id"]]
            if mutation["op"] == "delete":
                table["rows"].pop(compact(mutation["key"]))
            else:
                row = mutation["row"]
                key = compact(row[table["schema"]["primary_key"]])
                if mutation["op"] == "insert" and key in table["rows"]:
                    raise ValueError("Duplicate fixture insertion")
                table["rows"][key] = row
    return {
        "tables": [{**table, "rows": list(table["rows"].values())} for table in tables.values()],
        "queries": [{"id": "revenue", "sql": fixture["view"]["sql"],
                     "types": ["text", "int128", "int128", "int128"]}],
    }


def oracle(request):
    try:
        with tempfile.TemporaryDirectory(prefix="rowvane-check-") as directory:
            completed = subprocess.run(
                [sys.executable, "-I", "-B", CHECKER],
                input=compact({"request_id": "1", "payload": request}) + "\n",
                cwd=directory, env={"PATH": "/usr/bin:/bin", "TMPDIR": directory},
                text=True, capture_output=True, timeout=10,
            )
        if completed.returncode != 0 or len(completed.stdout) > 1_048_576:
            return {"outcome": "checker_error", "code": "CHECKER_PROCESS_FAILED"}
        reply = json.loads(completed.stdout)
        if not isinstance(reply, dict) or (reply.get("outcome") == "ok" and reply.get("request_id") != "1"):
            return {"outcome": "checker_error", "code": "CHECKER_PROTOCOL"}
        return reply
    except subprocess.TimeoutExpired:
        return {"outcome": "checker_error", "code": "CHECKER_TIMEOUT"}
    except (OSError, ValueError):
        return {"outcome": "checker_error", "code": "CHECKER_PROTOCOL"}


def matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def int128(value, minimum):
    return matches(DECIMAL, value) and minimum <= int(value) < (1 << 127)


def revenue_rows(rows):
    if not isinstance(rows, list) or len(rows) > 32:
        return False
    for row in rows:
        if not isinstance(row, dict) or row.keys() != {"values", "multiplicity"} or not int128(row["multiplicity"], 1):
            return False
        cells = row["values"]
        if not isinstance(cells, list) or len(cells) != 4:
            return False
        if cells[0] not in ({"type": "text", "value": "Retail"}, {"type": "text", "value": "Business"}):
            return False
        for index, cell in enumerate(cells[1:], start=1):
            if (not isinstance(cell, dict) or cell.keys() != {"type", "value"} or cell["type"] != "int128"
                    or not (index == 1 and cell["value"] is None or int128(cell["value"], -(1 << 127)))):
                return False
    return True


def fields(value, *keys):
    if not isinstance(value, dict) or value.keys() != set(keys):
        raise ValueError("Unsupported recovery report fields")
    return value


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate recovery report field")
    return result


def compare(request, observed):
    if not revenue_rows(observed):
        return {"status": "checker_failed", "code": "UNSUPPORTED_OBSERVATION"}
    reply = oracle(request)
    if reply.get("outcome") != "ok":
        code = reply.get("code")
        return {"status": "checker_failed", "code": code if matches(CHECKER_CODE, code) else "CHECKER_ERROR"}
    results = reply.get("results")
    if (reply.get("version") != "2.0.0" or not isinstance(results, list) or len(results) != 1
            or not isinstance(results[0], dict) or results[0].get("id") != "revenue"):
        return {"status": "checker_failed", "code": "CHECKER_PROTOCOL"}
    expected = results[0].get("rows")
    if not revenue_rows(expected):
        return {"status": "checker_failed", "code": "CHECKER_PROTOCOL"}
    equal = sorted(map(compact, expected)) == sorted(map(compact, observed))
    return {"status": "matched" if equal else "mismatch", "checker_version": reply["version"],
            "expected_rows": expected, "observed_rows": observed}


def check(path):
    with path.open("rb") as report_file:
        contents = report_file.read(32_769)
    if len(contents) > 32_768:
        raise ValueError("Recovery report exceeds its bound")
    report = fields(json.loads(contents, object_pairs_hook=unique_object),
                    "schema", "scenario", "mode", "failure_point", "daemon_sha256", "fixture_sha256",
                    "instance_id", "platform", "child_exit_status", "before", "after", "comparison")
    fixture_bytes = FIXTURE.read_bytes()
    fixture = json.loads(fixture_bytes)
    comparison = fields(report["comparison"], "kind", "outcome", "commit", "view_id", "generation",
                        "expected_rows", "observed_rows")
    before = fields(report["before"], "run_id", "acknowledged_commit", "checkpoint_cut", "request_sha256", "receipt")
    after = fields(report["after"], "run_id", "recovered_commit", "replayed_frames", "repaired_tail_bytes",
                   "receipt_replayed", "capability_rotated")
    platform = fields(report["platform"], "os", "machine", "filesystem")
    expected = comparison["expected_rows"]
    observed = comparison["observed_rows"]
    if (report["schema"] != "1" or report["scenario"] != "revenue"
            or report["mode"] != "native_process_kill"
            or type(report["child_exit_status"]) is not int or report["child_exit_status"] != -9
            or report["failure_point"] != "after_acknowledgment"
            or report["fixture_sha256"] != hashlib.sha256(fixture_bytes).hexdigest()
            or not matches(SHA256, report["daemon_sha256"]) or not matches(UUID4, report["instance_id"])
            or not matches(PLATFORM, platform["os"]) or not matches(PLATFORM, platform["machine"])
            or not matches(FILESYSTEM, platform["filesystem"])
            or not matches(UUID4, before["run_id"]) or not matches(UUID4, after["run_id"])
            or before["run_id"] == after["run_id"] or before["checkpoint_cut"] != "5"
            or before["acknowledged_commit"] != "6"
            or before["request_sha256"] != S1_REQUEST_SHA256
            or before["receipt"] != {"commit": "6", "operation_count": "1", "changed_key_count": "1"}
            or after["recovered_commit"] != "6" or comparison["commit"] != "6"
            or after["replayed_frames"] != "1" or after["repaired_tail_bytes"] != "0"
            or after["receipt_replayed"] is not True or after["capability_rotated"] is not True
            or comparison["view_id"] != fixture["view"]["view_id"] or comparison["generation"] != "1"
            or comparison["kind"] != "canonical_fixture" or not revenue_rows(expected) or not revenue_rows(observed)):
        raise ValueError("Unsupported recorded revenue cut")
    expected_rows = sorted(
        (tuple(cell["value"] for cell in row["values"]) + (row["multiplicity"],) for row in expected),
        key=compact,
    )
    if (expected_rows != [("Business", "20000", "2", "1", "1"), ("Retail", "21500", "3", "3", "1")]
            or comparison["outcome"] != ("matched" if sorted(map(compact, expected)) == sorted(map(compact, observed))
                                         else "mismatch")):
        raise ValueError("Unsupported recorded revenue cut")
    request = checker_request(fixture, 1)
    return {
        "schema": "1", "mode": "recorded_native_recovery", "scenario": "revenue",
        "source_report_sha256": hashlib.sha256(contents).hexdigest(),
        "fixture_sha256": report["fixture_sha256"], "daemon_sha256": report["daemon_sha256"],
        "checker": "DuckDB", "checker_sha256": hashlib.sha256(CHECKER.read_bytes()).hexdigest(),
        "cut": {"instance_id": report["instance_id"], "run_id": after["run_id"],
                "published_commit": after["recovered_commit"], "view_id": comparison["view_id"],
                "generation": comparison["generation"]},
        "checker_input_json": compact(request),
        "comparison": compare(request, observed),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--recovery-report", required=True, type=Path)
    args = parser.parse_args()
    try:
        result = check(args.recovery_report)
    except (OSError, ValueError, KeyError, TypeError, StopIteration, RecursionError):
        print("Unable to read a supported local recovery report.", file=sys.stderr)
        return 1
    print(compact(result))
    return {"matched": 0, "mismatch": 2, "checker_failed": 1}[result["comparison"]["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
