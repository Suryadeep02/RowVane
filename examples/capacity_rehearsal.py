#!/usr/bin/env python3
"""Exercise durable writes, pinned reports, and recovery in a synthetic workspace."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
import http.client
import json
from math import ceil
from pathlib import Path
import platform
import resource
import subprocess
import sys
import tempfile
from time import monotonic_ns
from uuid import uuid4

from revenue_integration import daemon_command, open_response, request, verify_export, wait_for_session


BUCKETS = 137
CUT_FIELDS = ("instance_id", "run_id", "published_commit", "generation", "view_id")


def cell(kind, value):
    return {"type": kind, "value": None if value is None else str(value)}


def expected_rows(rows):
    grouped = {}
    for bucket, value in rows.values():
        total, count = grouped.get(bucket, (None, 0))
        if value is not None:
            total = (total if total is not None else 0) + value
        grouped[bucket] = (total, count + 1)
    return [
        {"values": [cell("int64", bucket), cell("int128", total), cell("int128", count)], "multiplicity": "1"}
        for bucket, (total, count) in sorted(grouped.items())
    ]


def next_changes(writer, sequence, batch_size):
    for index in range(batch_size):
        key = writer * batch_size + index
        if (sequence + index) % 4 == 0:
            yield key, None
        else:
            bucket = (key + sequence) % BUCKETS
            value = None if (key + sequence) % 11 == 0 else sequence * 3 - key * 7
            yield key, (bucket, value)


def admission_summary(latencies, refusals, scheduled):
    ordered = sorted(latencies)
    accepted = len(ordered)
    offered = accepted + len(refusals)
    timings = {f"p{q}": round(ordered[ceil(accepted * q / 100) - 1] / 1e6, 3) for q in (50, 95, 99)} if ordered else None
    return {"scheduled": scheduled, "offered": offered, "accepted": accepted, "refused": len(refusals),
            "unattempted": scheduled - offered, "refusals": refusals, "accepted_latency_ms": timings}


def call(session, method, route, body=None):
    status, result = request(session, method, route, body, max_bytes=1024 * 1024, timeout=15)
    if status != 200:
        raise RuntimeError(f"{method} {route} returned HTTP {status} ({error_code(result)}).")
    return result


def error_code(response):
    return response.get("error", {}).get("code", "UNKNOWN_ERROR")


def transaction(producer, sequence, table, changes):
    mutations = []
    for key, row in changes:
        if row is None:
            mutations.append({"op": "delete", "table_id": table, "key": cell("int64", key)})
        else:
            bucket, value = row
            mutations.append({"op": "upsert", "table_id": table,
                              "row": [cell("int64", key), cell("int64", bucket), cell("int64", value)]})
    return {"producer_id": producer, "sequence": str(sequence), "expected_commit": None, "mutations": mutations}


@dataclass
class WriterRun:
    latencies: list
    refusal: dict | None
    latest_request: dict | None
    latest_receipt: dict | None


def run_writer(session, producer, writer, table, sequences, batch_size, result):
    for sequence in sequences:
        mutation = transaction(producer, sequence, table, next_changes(writer, sequence, batch_size))
        start = monotonic_ns()
        try:
            status, reply = request(session, "POST", "/transactions", mutation, max_bytes=1024 * 1024, timeout=15)
        except (OSError, http.client.HTTPException, ValueError, RuntimeError):
            raise RuntimeError(f"Writer {writer + 1} sequence {sequence} had an indeterminate transport outcome.") from None
        elapsed = monotonic_ns() - start
        if status != 200:
            code = error_code(reply)
            if code in ("OUTCOME_UNKNOWN", "UNKNOWN_ERROR"):
                raise RuntimeError(f"Writer {writer + 1} sequence {sequence} had an indeterminate write outcome.")
            result.refusal = {"http_status": status, "code": code}
            break
        if (reply["replayed_receipt"] or reply["producer_id"] != producer or reply["sequence"] != str(sequence)
                or reply["receipt"]["operation_count"] != str(batch_size)):
            raise RuntimeError("The writer received an unexpected transaction receipt.")
        result.latencies.append(elapsed)
        result.latest_request, result.latest_receipt = mutation, reply["receipt"]
    return result


def start_report(session, view):
    return call(session, "POST", f"/views/{view}/snapshot-handles", {"page_size": "64"})


def read_report(session, page, expected):
    cut = {key: page[key] for key in CUT_FIELDS}
    columns = page["columns"]
    path = f"/snapshot-handles/{page['handle']}"
    rows = []
    while True:
        if (any(page[key] != value for key, value in cut.items()) or page["columns"] != columns
                or page["offset"] != str(len(rows)) or page["total_rows"] != str(len(expected))):
            raise RuntimeError("Pinned report mixed cuts or returned inconsistent page metadata.")
        rows.extend(page["rows"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
        if not page["rows"] or len(rows) >= len(expected):
            raise RuntimeError("Pinned report pagination did not make progress.")
        page = call(session, "GET", f"{path}/pages/{cursor}")
    if rows != expected:
        raise RuntimeError("The complete typed report differs from the independent workload model.")
    with open_response(session, "GET", path + "/export", timeout=15) as response:
        if response.status != 200:
            raise RuntimeError(f"Pinned report export returned HTTP {response.status}.")
        verify_export(response, cut, expected_rows=rows, expected_columns=columns)
    return cut["published_commit"]


@contextmanager
def local_daemon(daemon, workspace):
    with (workspace / "daemon.log").open("wb") as log:
        process = subprocess.Popen([daemon, "serve", "--service-config", workspace / "config.json"],
                                   stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        try:
            yield wait_for_session(workspace / "runtime", process)
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
                    raise RuntimeError("The rehearsal daemon did not stop in time.") from None


def register_producer(session, label):
    producer = str(uuid4())
    call(session, "POST", "/producers", {"producer_id": producer, "definition": {"label": label}})
    return producer


def initialize(session, count):
    table, view, key, bucket, amount = (str(uuid4()) for _ in range(5))
    columns = [{"column_id": identifier, "name": name, "type": "int64", "nullable": nullable}
               for identifier, name, nullable in ((key, "id", False), (bucket, "bucket", False), (amount, "amount", True))]
    call(session, "POST", "/catalog/tables", {"table_id": table, "definition": {
        "name": "facts", "primary_key_column_id": key, "columns": columns,
    }})
    call(session, "POST", "/catalog/views", {"view_id": view, "name": "Rehearsal totals", "sql": (
        "SELECT bucket, SUM(amount) AS amount_sum, COUNT(*) AS row_count FROM facts GROUP BY bucket"
    )})
    producer = register_producer(session, "rehearsal seed")
    rows = {key: (key % BUCKETS, None if key % 13 == 0 else key % 257 - 128) for key in range(count)}
    for sequence, begin in enumerate(range(0, count, 1_000), 1):
        changes = ((key, rows[key]) for key in range(begin, min(begin + 1_000, count)))
        call(session, "POST", "/transactions", transaction(producer, sequence, table, changes))
    return table, view, rows


def run_rehearsal(daemon, workspace, profile):
    daemon_command(daemon, "init-workspace", "--workspace-dir", workspace)
    if profile.group_commit:
        path = workspace / "config.json"
        config = json.loads(path.read_text(encoding="utf-8"))
        config.setdefault("limits", {})["group_commit"] = True
        path.write_text(json.dumps(config), encoding="utf-8")

    with local_daemon(daemon, workspace) as session:
        started = monotonic_ns()
        table, view, rows = initialize(session, profile.rows)
        seed_ns = monotonic_ns() - started
        producers = [register_producer(session, f"rehearsal writer {index}") for index in range(profile.writers)]
        before = call(session, "GET", "/status")
        pinned = start_report(session, view)
        initial_rows = expected_rows(rows)
        started = monotonic_ns()
        with ThreadPoolExecutor(max_workers=profile.writers) as pool:
            initial = [pool.submit(run_writer, session, producer, index, table, range(1, 2), profile.batch_size,
                                   WriterRun([], None, None, None)) for index, producer in enumerate(producers)]
            writers = [task.result() for task in initial]
            def submit_phase(sequences):
                return [pool.submit(run_writer, session, producer, index, table, sequences, profile.batch_size, writer)
                        for index, (producer, writer) in enumerate(zip(producers, writers))
                        if writer.refusal is None]

            pending = submit_phase(range(2, profile.batches))
            checkpoint_started = monotonic_ns()
            profile_args = ("--profile", "yes") if profile.include_checkpoint_profile else ()
            checkpoint = daemon_command(daemon, "checkpoint", "--runtime-dir", workspace / "runtime", *profile_args)
            checkpoint_ns = monotonic_ns() - checkpoint_started
            pinned_commit = read_report(session, pinned, initial_rows)
            for task in pending:
                task.result()
            # Hold the last batch until after checkpointing so a successful run must recover a WAL suffix.
            for task in submit_phase(range(profile.batches, profile.batches + 1)):
                task.result()
        traffic_ns = monotonic_ns() - started
        latencies = [latency for writer in writers for latency in writer.latencies]
        refusals = [writer.refusal for writer in writers if writer.refusal is not None]
        for index, writer in enumerate(writers):
            for sequence in range(1, len(writer.latencies) + 1):
                for key, row in next_changes(index, sequence, profile.batch_size):
                    if row is None:
                        rows.pop(key, None)
                    else:
                        rows[key] = row
        expected = expected_rows(rows)
        final = call(session, "GET", "/status")
        final_page = start_report(session, view)
        final_commit = read_report(session, final_page, expected)
        if (pinned_commit != before["published_commit"] or final_commit != final["published_commit"]
                or int(final_commit) - int(pinned_commit) != len(latencies)
                or not int(pinned_commit) <= int(checkpoint["cut"]) <= int(final_commit)):
            raise RuntimeError("The observed publication, writer receipts and checkpoint cuts disagree.")
        if not refusals and int(final_commit) - int(checkpoint["cut"]) < profile.writers:
            raise RuntimeError("The successful run did not produce a post-checkpoint suffix for each writer.")

    recovery_started = monotonic_ns()
    with local_daemon(daemon, workspace) as session:
        recovery_ns = monotonic_ns() - recovery_started
        recovered = call(session, "GET", "/status")
        if (recovered["instance_id"] != final["instance_id"] or recovered["run_id"] == final["run_id"]
                or recovered["published_commit"] != final_commit):
            raise RuntimeError("The recovered workspace has an unexpected instance, run, or commit.")
        replayed_frames = int(recovered["replayed_frames"])
        checkpoint_cut = recovered["checkpoint"]["cut"]
        if checkpoint_cut != checkpoint["cut"] or replayed_frames != int(final_commit) - int(checkpoint_cut):
            raise RuntimeError("The recovered checkpoint and replayed WAL frames do not account for the final commit.")
        status, expired = request(session, "GET", f"/snapshot-handles/{pinned['handle']}/export", max_bytes=1024 * 1024)
        if status == 200 or error_code(expired) != "SNAPSHOT_EXPIRED":
            raise RuntimeError("A snapshot from the retired process remained readable.")
        retained = 0
        for writer in writers:
            if writer.latest_request is None:
                continue
            replay = call(session, "POST", "/transactions", writer.latest_request)
            if not replay["replayed_receipt"] or replay["receipt"] != writer.latest_receipt:
                raise RuntimeError("An exact writer receipt could not be recovered.")
            retained += 1
        recovered_commit = read_report(session, start_report(session, view), expected)
        if recovered_commit != final_commit:
            raise RuntimeError("Receipt replay changed the published commit.")

    system = platform.system()
    peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * (1 if system == "Darwin" else 1024)
    engine_bytes = sum(path.stat().st_size for path in (workspace / "engine").rglob("*") if path.is_file())
    report = {
        "format": "rowvane-capacity-rehearsal-v1", "platform": {"system": system, "architecture": platform.machine()},
        "profile": {"rows": profile.rows, "writers": profile.writers, "batches_per_writer": profile.batches,
                    "changes_per_batch": profile.batch_size, "group_commit": profile.group_commit},
        "traffic": admission_summary(latencies, refusals, profile.writers * profile.batches),
        "cuts": {"pinned": pinned_commit, "checkpoint": checkpoint["cut"], "final": final_commit, "recovered": recovered_commit},
        "verified": {"seed_groups": len(initial_rows), "final_groups": len(expected),
                     "recovered_receipts": retained, "old_lease_retired": True,
                     "post_checkpoint_commits": int(final_commit) - int(checkpoint["cut"]), "replayed_frames": replayed_frames},
        "milliseconds": {"seed": round(seed_ns / 1e6, 3), "traffic_with_reader_and_checkpoint": round(traffic_ns / 1e6, 3),
                         "checkpoint": round(checkpoint_ns / 1e6, 3), "restart_ready": round(recovery_ns / 1e6, 3)},
        "native_child_peak_rss_bytes": peak,
        "storage": {"pinned_active_wal_bytes": int(before["usage"]["active_wal_bytes"]),
                    "final_active_wal_bytes": int(final["usage"]["active_wal_bytes"]), "engine_bytes": engine_bytes},
    }
    if profile.include_checkpoint_profile:
        recorded = checkpoint.get("profile")
        if (not isinstance(recorded, dict) or recorded.get("cut") != checkpoint["cut"]
                or recorded.get("trigger") != "manual" or int(recorded["elapsed_nanos"]) > checkpoint_ns):
            raise RuntimeError("The checkpoint command did not return its exact writer profile.")
        report["format"] = "rowvane-capacity-rehearsal-v2"
        report["checkpoint_profile"] = recorded
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon", type=Path, required=True, help="path to the local release daemon")
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--batches", type=int, default=32, help="batches per writer")
    parser.add_argument("--batch-size", type=int, default=16, help="changes per batch")
    parser.add_argument("--group-commit", action="store_true")
    parser.add_argument("--include-checkpoint-profile", action="store_true", help="emit a v2 report with writer-side checkpoint timings")
    options = parser.parse_args()
    if platform.system() not in ("Darwin", "Linux"):
        parser.error("this rehearsal supports macOS and Linux")
    if not (1 <= options.writers <= 8 and 2 <= options.batches <= 128 and 1 <= options.batch_size <= 64
            and options.writers * options.batch_size <= options.rows <= 100_000):
        parser.error("use 1–8 writers, 2–128 batches, 1–64 changes per batch, and enough rows for one batch per writer up to 100,000")
    try:
        with tempfile.TemporaryDirectory(prefix="rowvane-capacity-") as scratch:
            report = run_rehearsal(options.daemon.resolve(strict=True), Path(scratch) / "workspace", options)
        print(json.dumps(report, indent=2))
        return int(report["traffic"]["accepted"] != report["traffic"]["scheduled"])
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(f"capacity rehearsal: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
