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
from threading import Event
from time import monotonic_ns, sleep
from uuid import uuid4

from revenue_integration import daemon_command, open_response, request, verify_export, wait_for_session


BUCKETS = 137
NANOS_PER_SECOND = 1_000_000_000
MAX_ARRIVAL_SECONDS = 60
WRITER_PRESSURE = "/admin/writer-pressure"
PIN_REFRESH_SECONDS = 10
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


@dataclass
class ArrivalCounts:
    offered: int = 0
    missed: int = 0
    unattempted_after_refusal: int = 0
    max_lateness_ns: int | None = None


def wait_until(deadline, clock=monotonic_ns, wait=sleep):
    now = clock()
    while now < deadline:
        wait((deadline - now) / NANOS_PER_SECOND)
        now = clock()
    return now


def pace_arrivals(writer, writers, slots, start, rate, offer, *, clock=monotonic_ns, wait=sleep):
    counts = ArrivalCounts()

    def begins_at(slot):
        return start + (writer + slot * writers) * NANOS_PER_SECOND // rate

    for slot in range(slots):
        begins = begins_at(slot)
        now = wait_until(begins, clock, wait)
        if now >= begins_at(slot + 1):
            counts.missed += 1
            continue
        counts.offered += 1
        counts.max_lateness_ns = max(counts.max_lateness_ns or 0, now - begins)
        if not offer(counts.offered):
            received = clock()
            expired = sum(begins_at(later + 1) <= received for later in range(slot + 1, slots))
            counts.missed += expired
            counts.unattempted_after_refusal = slots - slot - 1 - expired
            break
    return counts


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
    first = page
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
    verify_pinned_export(session, first, rows)
    return cut["published_commit"]


def verify_pinned_export(session, page, rows):
    cut = {key: page[key] for key in CUT_FIELDS}
    with open_response(session, "GET", f"/snapshot-handles/{page['handle']}/export", timeout=15) as response:
        if response.status != 200:
            raise RuntimeError(f"Pinned report export returned HTTP {response.status}.")
        verify_export(response, cut, expected_rows=rows, expected_columns=page["columns"])


def keep_pinned(session, pinned, expected, done):
    while not done.wait(PIN_REFRESH_SECONDS):
        verify_pinned_export(session, pinned, expected)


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


def checkpoint_workspace(daemon, workspace, include_profile):
    profile_args = ("--profile", "yes") if include_profile else ()
    started = monotonic_ns()
    receipt = daemon_command(daemon, "checkpoint", "--runtime-dir", workspace / "runtime", *profile_args)
    return receipt, monotonic_ns() - started


def pressure_delta(before, after, traffic):
    if any(before[field] != after[field] for field in ("instance_id", "run_id")):
        raise RuntimeError("Writer pressure changed runs during the traffic interval.")
    if int(after["published_commit"]) - int(before["published_commit"]) != traffic["accepted"]:
        raise RuntimeError("The writer pressure cut does not account for the accepted paced writes.")
    start, end = before["direct_queue"], after["direct_queue"]
    if start["waiting"] != "0" or end["waiting"] != "0":
        raise RuntimeError("Writer pressure cannot be reconciled while scheduled writers are still waiting.")
    admitted = int(end["admitted"]) - int(start["admitted"])
    refused_full = int(end["refused_full"]) - int(start["refused_full"])
    start_widths, end_widths = before["wal_data_syncs_by_width"], after["wal_data_syncs_by_width"]
    if len(start_widths) != 16 or len(end_widths) != 16 or len(start["waits"]) != 12 or len(end["waits"]) != 12:
        raise RuntimeError("Writer pressure has unexpected histogram bounds.")
    widths = [int(last) - int(first) for first, last in zip(start_widths, end_widths)]
    waits = []
    for first, last in zip(start["waits"], end["waits"]):
        if first["upper_micros"] != last["upper_micros"]:
            raise RuntimeError("Writer wait buckets changed during the traffic interval.")
        waits.append({"upper_micros": last["upper_micros"], "count": int(last["count"]) - int(first["count"])})
    if (min(widths) < 0 or any(bucket["count"] < 0 for bucket in waits)
            or not traffic["accepted"] <= admitted <= traffic["offered"]
            or not 0 <= refused_full <= traffic["offered"] - admitted
            or sum(bucket["count"] for bucket in waits) != admitted
            or sum(width * count for width, count in enumerate(widths, 1)) != traffic["accepted"]):
        raise RuntimeError("Writer pressure does not account for the observed arrivals and durable writes.")
    return {"admitted": admitted, "refused_full": refused_full, "waits": waits, "wal_data_syncs_by_width": widths}


def paced_traffic(pool, session, daemon, workspace, table, producers, pinned, initial_rows, profile, rate, status):
    before = call(session, "GET", WRITER_PRESSURE)
    if any(before[field] != status[field] for field in ("instance_id", "run_id", "published_commit")):
        raise RuntimeError("The pinned report and the initial writer pressure cut disagree.")
    scheduled = profile.writers * profile.batches
    start = monotonic_ns() + 50_000_000

    def run(index, producer):
        writer = WriterRun([], None, None, None)

        def offer(sequence):
            run_writer(session, producer, index, table, range(sequence, sequence + 1), profile.batch_size, writer)
            return writer.refusal is None

        return writer, pace_arrivals(index, profile.writers, profile.batches, start, rate, offer)

    pending = [pool.submit(run, index, producer) for index, producer in enumerate(producers)]
    halfway = start + (scheduled // 2) * NANOS_PER_SECOND // rate
    done = Event()
    reader = pool.submit(keep_pinned, session, pinned, initial_rows, done)
    try:
        checkpoint_called = wait_until(halfway)
        checkpoint, checkpoint_ns = checkpoint_workspace(daemon, workspace, True)
    finally:
        done.set()
        reader.result()
    pinned_commit = read_report(session, pinned, initial_rows)
    writers, arrivals = zip(*(task.result() for task in pending))
    after = call(session, "GET", WRITER_PRESSURE)
    latencies = [latency for writer in writers for latency in writer.latencies]
    refusals = [writer.refusal for writer in writers if writer.refusal is not None]
    traffic = admission_summary(latencies, refusals, scheduled)
    missed = sum(item.missed for item in arrivals)
    unattempted = sum(item.unattempted_after_refusal for item in arrivals)
    if traffic["offered"] != sum(item.offered for item in arrivals) or traffic["unattempted"] != missed + unattempted:
        raise RuntimeError("The paced arrival windows do not account for the offered requests.")
    if (checkpoint["instance_id"] != before["instance_id"] or checkpoint["run_id"] != before["run_id"]
            or not int(before["published_commit"]) <= int(checkpoint["cut"]) <= int(after["published_commit"])):
        raise RuntimeError("The checkpoint cut was outside the paced traffic interval.")
    pacing = {
        "missed_windows": missed, "unattempted_after_refusal": unattempted,
        "max_offer_lateness_ns": max((item.max_lateness_ns for item in arrivals if item.max_lateness_ns is not None), default=None),
        "checkpoint_call_lateness_ns": checkpoint_called - halfway,
        "writer_pressure": pressure_delta(before, after, traffic),
    }
    return writers, checkpoint, checkpoint_ns, pinned_commit, traffic, pacing, after["published_commit"]


def run_rehearsal(daemon, workspace, profile):
    rate = getattr(profile, "arrivals_per_second", None)
    include_profile = profile.include_checkpoint_profile or rate is not None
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
        probe_producer = register_producer(session, "rehearsal recovery probe") if rate is not None else None
        before = call(session, "GET", "/status")
        pinned = start_report(session, view)
        initial_rows = expected_rows(rows)
        started = monotonic_ns()
        probe = None
        pacing = None
        if rate is not None:
            with ThreadPoolExecutor(max_workers=profile.writers + 1) as pool:
                writers, checkpoint, checkpoint_ns, pinned_commit, traffic, pacing, paced_end = paced_traffic(
                    pool, session, daemon, workspace, table, producers, pinned, initial_rows, profile, rate, before,
                )
        else:
            with ThreadPoolExecutor(max_workers=profile.writers) as pool:
                initial = [pool.submit(run_writer, session, producer, index, table, range(1, 2), profile.batch_size,
                                       WriterRun([], None, None, None)) for index, producer in enumerate(producers)]
                writers = [task.result() for task in initial]

                def submit_phase(sequences):
                    return [pool.submit(run_writer, session, producer, index, table, sequences, profile.batch_size, writer)
                            for index, (producer, writer) in enumerate(zip(producers, writers))
                            if writer.refusal is None]

                pending = submit_phase(range(2, profile.batches))
                checkpoint, checkpoint_ns = checkpoint_workspace(daemon, workspace, include_profile)
                pinned_commit = read_report(session, pinned, initial_rows)
                for task in pending:
                    task.result()
                # Hold the last batch until after checkpointing so the run must recover a WAL suffix.
                for task in submit_phase(range(profile.batches, profile.batches + 1)):
                    task.result()
        traffic_ns = monotonic_ns() - started
        latencies = [latency for writer in writers for latency in writer.latencies]
        refusals = [writer.refusal for writer in writers if writer.refusal is not None]
        if pacing is None:
            traffic = admission_summary(latencies, refusals, profile.writers * profile.batches)
        for index, writer in enumerate(writers):
            for sequence in range(1, len(writer.latencies) + 1):
                for key, row in next_changes(index, sequence, profile.batch_size):
                    if row is None:
                        rows.pop(key, None)
                    else:
                        rows[key] = row
        if pacing is not None:
            if read_report(session, start_report(session, view), expected_rows(rows)) != paced_end:
                raise RuntimeError("The checked paced report did not match the interval cut.")
            probe = run_writer(session, probe_producer, 0, table, range(1, 2), 1, WriterRun([], None, None, None))
            if probe.refusal is not None or len(probe.latencies) != 1:
                raise RuntimeError("The post-checkpoint recovery probe was not accepted.")
            rows.update(next_changes(0, 1, 1))
        expected = expected_rows(rows)
        final = call(session, "GET", "/status")
        final_page = start_report(session, view)
        final_commit = read_report(session, final_page, expected)
        if (pinned_commit != before["published_commit"] or final_commit != final["published_commit"]
                or int(final_commit) - int(pinned_commit) != len(latencies) + int(probe is not None)
                or not int(pinned_commit) <= int(checkpoint["cut"]) <= int(final_commit)):
            raise RuntimeError("The observed publication, writer receipts and checkpoint cuts disagree.")
        if pacing is None and not refusals and int(final_commit) - int(checkpoint["cut"]) < profile.writers:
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
        for writer in (*writers, probe) if probe else writers:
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
        "traffic": traffic,
        "cuts": {"pinned": pinned_commit, "checkpoint": checkpoint["cut"], "final": final_commit, "recovered": recovered_commit},
        "verified": {"seed_groups": len(initial_rows), "final_groups": len(expected),
                     "recovered_receipts": retained - int(probe is not None), "old_lease_retired": True,
                     "post_checkpoint_commits": int(final_commit) - int(checkpoint["cut"]), "replayed_frames": replayed_frames},
        "milliseconds": {"seed": round(seed_ns / 1e6, 3), "traffic_with_reader_and_checkpoint": round(traffic_ns / 1e6, 3),
                         "checkpoint": round(checkpoint_ns / 1e6, 3), "restart_ready": round(recovery_ns / 1e6, 3)},
        "native_child_peak_rss_bytes": peak,
        "storage": {"pinned_active_wal_bytes": int(before["usage"]["active_wal_bytes"]),
                    "final_active_wal_bytes": int(final["usage"]["active_wal_bytes"]), "engine_bytes": engine_bytes},
    }
    if include_profile:
        recorded = checkpoint.get("profile")
        if (not isinstance(recorded, dict) or recorded.get("cut") != checkpoint["cut"]
                or recorded.get("trigger") != "manual" or int(recorded["elapsed_nanos"]) > checkpoint_ns):
            raise RuntimeError("The checkpoint command did not return its exact writer profile.")
        report["format"] = "rowvane-capacity-rehearsal-v2"
        report["checkpoint_profile"] = recorded
    if pacing is not None:
        report["format"] = "rowvane-capacity-rehearsal-v3"
        report["profile"]["arrivals_per_second"] = rate
        report["pacing"] = pacing
        report["cuts"]["paced_end"] = paced_end
        report["verified"]["recovery_probe_replayed"] = True
    return report


def add_workload_arguments(parser):
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--batches", type=int, default=32, help="batches per writer")
    parser.add_argument("--batch-size", type=int, default=16, help="changes per batch")
    parser.add_argument("--arrivals-per-second", type=int, help="pace the aggregate arrivals and emit a v3 report")


def validate_workload(options):
    if platform.system() not in ("Darwin", "Linux"):
        raise ValueError("this rehearsal supports macOS and Linux")
    if not (1 <= options.writers <= 8 and 2 <= options.batches <= 128 and 1 <= options.batch_size <= 64
            and options.writers * options.batch_size <= options.rows <= 100_000):
        raise ValueError("use 1–8 writers, 2–128 batches, 1–64 changes per batch, and enough rows for one batch per writer up to 100,000")
    if options.arrivals_per_second is not None and (not 1 <= options.arrivals_per_second <= 2_000
            or options.writers * options.batches > options.arrivals_per_second * MAX_ARRIVAL_SECONDS):
        raise ValueError("use 1–2,000 arrivals per second and a paced schedule of at most 60 seconds")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon", type=Path, required=True, help="path to the local release daemon")
    add_workload_arguments(parser)
    parser.add_argument("--group-commit", action="store_true")
    parser.add_argument("--include-checkpoint-profile", action="store_true", help="emit a v2 report with writer-side checkpoint timings")
    options = parser.parse_args()
    try:
        validate_workload(options)
    except ValueError as error:
        parser.error(str(error))
    try:
        with tempfile.TemporaryDirectory(prefix="rowvane-capacity-") as scratch:
            report = run_rehearsal(options.daemon.resolve(strict=True), Path(scratch) / "workspace", options)
        print(json.dumps(report, indent=2))
        if options.arrivals_per_second is not None:
            return int(report["traffic"]["refused"] > 0)
        return int(report["traffic"]["accepted"] != report["traffic"]["scheduled"])
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(f"capacity rehearsal: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
