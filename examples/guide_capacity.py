#!/usr/bin/env python3
"""Choose a follow-up experiment from a RowVane capacity summary."""

import argparse
import json
import os
from pathlib import Path
import sys

from draft_report import DraftError, REASONING_EFFORTS, call_openai, check_model, read_text, structured_response


FORMAT = "rowvane-capacity-guidance-v1"
PACED_FORMAT = "rowvane-capacity-guidance-v2"
SUMMARY_LIMIT = 16 * 1024
SUMMARY_ERROR = "The capacity guidance summary has invalid fields or measurements."
WAIT_BUCKETS = (100, 250, 500, 1000, 2000, 5000, 10_000, 50_000, 100_000, 500_000, 2_000_000)

EXPERIMENTS = {
    "repeat": (
        "Repeat the baseline",
        "Run the same synthetic workload five times on the same daemon build, machine and filesystem. Compare the medians and the spread before changing the workload.",
    ),
    "collect_phases": (
        "Record writer checkpoint phases",
        "Repeat with --include-checkpoint-profile. Compare the full checkpoint command with time on the writer and inspect the measured write and verification phases.",
    ),
    "compare_modes": (
        "Compare single sync and group sync",
        "Repeat with the other sync mode on the same build, machine and filesystem. Compare full admission and accepted latency along with checkpoint and recovery evidence.",
    ),
    "vary_writers": (
        "Vary the number of independent writers",
        "Repeat with one writer and with multiple writers allowed by the row count and batch size. Hold the other workload parameters fixed and report offered and accepted batches alongside p99.",
    ),
    "vary_rows": (
        "Vary the seeded row count",
        "Keep the writer and batch settings fixed. Compare 10,000 with 100,000 seed rows and record checkpoint and restart to ready on the same machine.",
    ),
    "vary_rate": (
        "Vary the target arrival rate",
        "Keep the dataset, writer count, batch settings and sync mode fixed. Repeat at two target rates and compare missed windows, offered requests, accepted latency and writer waits.",
    ),
    "vary_replay": (
        "Vary the number of replayed WAL frames",
        "Repeat at different batches per writer with the same seed size and write settings. Check the recorded WAL suffix actually changes before comparing restart to ready. That timer includes process startup and readiness checks.",
    ),
    "inspect_refusals": (
        "Inspect the recorded refusal",
        "Open the original capacity report for the refusal codes. Fix the reason or adjust the synthetic workload before comparing accepted latency across runs.",
    ),
}

ORDER = {
    "write-latency": ("inspect_refusals", "collect_phases", "vary_rate", "vary_writers", "compare_modes", "repeat", "vary_rows", "vary_replay"),
    "admission": ("inspect_refusals", "vary_rate", "vary_writers", "compare_modes", "repeat", "vary_rows", "collect_phases", "vary_replay"),
    "recovery": ("inspect_refusals", "vary_replay", "collect_phases", "vary_rows", "repeat", "vary_rate", "vary_writers", "compare_modes"),
}


class Arguments(argparse.ArgumentParser):
    def error(self, _message):
        self.exit(2, "Invalid options. Run guide_capacity.py --help.\n")


def require(condition):
    if not condition:
        raise DraftError(SUMMARY_ERROR)


def fields(document, *expected):
    require(type(document) is dict and set(document) == set(expected))
    return document


def count(value, lower, upper):
    return type(value) is int and lower <= value <= upper


def duration(value, maximum=86_400_000):
    return type(value) in (int, float) and 0 <= value <= maximum


def check_paced_run(run, writers, batches):
    accepted, refused = run["accepted"], run["refused"]
    skipped = run["unattempted"]
    missed = run["missed_windows"]
    require(count(missed, 0, skipped) and 0 <= skipped - missed <= refused * (batches - 1))
    admitted, mailbox_refusals = run["mailbox_admitted"], run["mailbox_refusals"]
    require(count(admitted, accepted, accepted + refused) and count(mailbox_refusals, 0, accepted + refused - admitted))
    width = writers if run["group_commit"] else 1
    require(count(run["producer_syncs"], (accepted + width - 1) // width, accepted))
    bucket = run["p95_wait_upper_micros"]
    require(bucket is None or (admitted > 0 and type(bucket) is int and bucket in WAIT_BUCKETS))
    require(count(run["replayed_frames"], 1, accepted + 1))


def read_summary(filename):
    try:
        parsed = json.loads(read_text(filename, SUMMARY_LIMIT, "capacity guidance summary"))
    except (ValueError, RecursionError):
        raise DraftError(SUMMARY_ERROR) from None
    document = fields(parsed, "format", "workload", "runs")
    paced = document["format"] == PACED_FORMAT
    require(paced or document["format"] == FORMAT)
    rate_fields = ("arrivals_per_second",) if paced else ()
    workload = fields(document["workload"], "rows", "writers", "batches_per_writer", "changes_per_batch", *rate_fields)
    writers, batches, size = workload["writers"], workload["batches_per_writer"], workload["changes_per_batch"]
    require(count(writers, 1, 8) and count(batches, 2, 128) and count(size, 1, 64)
            and count(workload["rows"], writers * size, 100_000))
    scheduled = writers * batches
    if paced:
        require(count(workload["arrivals_per_second"], 1, 2_000) and scheduled <= workload["arrivals_per_second"] * 60)
    runs = document["runs"]
    require(type(runs) is list and 1 <= len(runs) <= 2)
    for item in runs:
        paced_fields = ("missed_windows", "mailbox_admitted", "mailbox_refusals", "p95_wait_upper_micros", "producer_syncs") if paced else ()
        run = fields(item, "group_commit", "accepted", "refused", "unattempted", "accepted_p99_ms", "checkpoint_command_ms",
                     "writer_checkpoint_ms", "candidate_write_ms", "restart_ready_ms", "replayed_frames", *paced_fields)
        accepted, refused = run["accepted"], run["refused"]
        require(type(run["group_commit"]) is bool and count(refused, 0, writers) and count(accepted, 0, scheduled - refused)
                and count(run["unattempted"], 0, scheduled) and run["unattempted"] == scheduled - accepted - refused)
        if paced:
            check_paced_run(run, writers, batches)
        else:
            completed = writers - refused
            other_accepted = accepted - completed * batches
            require(other_accepted >= 0)
            writers_with_receipts = completed + (other_accepted + batches - 2) // (batches - 1)
            require(count(run["replayed_frames"], completed, accepted - writers_with_receipts))
        require((run["accepted_p99_ms"] is None if accepted == 0 else duration(run["accepted_p99_ms"]))
                and duration(run["restart_ready_ms"]) and duration(run["checkpoint_command_ms"]))
        writer_ms, candidate_ms = run["writer_checkpoint_ms"], run["candidate_write_ms"]
        require((writer_ms is None and not paced) or duration(writer_ms, run["checkpoint_command_ms"] + 0.0005))
        require(candidate_ms is None or (writer_ms is not None and duration(candidate_ms, writer_ms)))
    if len(runs) == 2:
        require(not any(run["refused"] for run in runs) and runs[0]["group_commit"] != runs[1]["group_commit"])
    return document


def available_experiments(summary, focus):
    runs, workload = summary["runs"], summary["workload"]
    refused = any(run["refused"] for run in runs)
    available = {"repeat", "vary_rows", "vary_replay"}
    if refused:
        available = {"inspect_refusals", "repeat"}
    elif len(runs) == 1 and workload["writers"] >= 2:
        available.add("compare_modes")
    if any(run["writer_checkpoint_ms"] is None for run in runs):
        available.add("collect_phases")
    if not refused and workload["rows"] >= 2 * workload["changes_per_batch"]:
        available.add("vary_writers")
    if not refused and summary["format"] == PACED_FORMAT:
        available.add("vary_rate")
    return [experiment for experiment in ORDER[focus] if experiment in available]


def build_request(summary, focus, available, model, effort):
    primary_options = ["inspect_refusals"] if "inspect_refusals" in available else available
    request = {
        "model": model,
        "store": False,
        "instructions": (
            "Rank two distinct synthetic follow-up experiments for the selected focus. Use only the offered experiment IDs. "
            "A refusal affects the accepted latency denominator. A command includes client startup and queue time. "
            "In paced runs compare missed windows alongside offered and accepted requests. "
            "Restart to ready includes process startup. Observed timings are for a synthetic fixture. "
            "Each experiment is a hypothesis testing step, never a production guarantee."
        ),
        "input": json.dumps({"evidence": summary, "focus": focus, "experiments": {
            experiment: EXPERIMENTS[experiment][1] for experiment in available
        }}),
        "max_output_tokens": 2_500,
        "text": {"format": {"type": "json_schema", "name": "rowvane_capacity_guidance", "strict": True, "schema": {
            "type": "object", "properties": {
                "first": {"type": "string", "enum": primary_options},
                "second": {"type": "string", "enum": [item for item in available if item != "inspect_refusals"]},
            },
            "required": ["first", "second"], "additionalProperties": False,
        }}},
    }
    if effort:
        request["reasoning"] = {"effort": effort}
    return request


def checked_choices(response, available):
    data = structured_response(response, "capacity recommendation")
    if (set(data) != {"first", "second"} or data["first"] not in available or data["second"] not in available
            or data["first"] == data["second"] or ("inspect_refusals" in available and data["first"] != "inspect_refusals")):
        raise DraftError("OpenAI returned invalid experiment choices.")
    return data["first"], data["second"]


def show_guidance(summary, choices):
    workload = summary["workload"]
    scheduled = workload["writers"] * workload["batches_per_writer"]
    print(f"Synthetic workload: {workload['rows']:,} seed rows, {workload['writers']} writers, {workload['changes_per_batch']} changes per batch.")
    paced = summary["format"] == PACED_FORMAT
    if paced:
        print(f"Target: {workload['arrivals_per_second']:,} arrivals per second across the writers.")
    for run in summary["runs"]:
        mode = "Group sync" if run["group_commit"] else "Single sync"
        print(f"{mode}: {run['accepted']} of {scheduled} accepted, {run['refused']} refused, {run['unattempted']} unattempted.")
        if paced:
            print(f"  {run['accepted'] + run['refused']} offered, {run['missed_windows']} missed windows, {run['producer_syncs']} producer synchronizations.")
            if run["mailbox_admitted"]:
                limit = run["p95_wait_upper_micros"]
                print("  p95 wait bucket: " + (f"≤{limit:,} µs" if limit is not None else ">2,000,000 µs"))
        if run["accepted_p99_ms"] is not None:
            print(f"  Accepted p99: {run['accepted_p99_ms']:g} ms")
        print(f"  Checkpoint command: {run['checkpoint_command_ms']:g} ms")
        if run["writer_checkpoint_ms"] is not None:
            print(f"  Writer checkpoint: {run['writer_checkpoint_ms']:.3f} ms")
        print(f"  Restart to ready: {run['restart_ready_ms']:g} ms · WAL frames replayed: {run['replayed_frames']}")
    print("Suggested next tests")
    for index, experiment in enumerate(choices, 1):
        name, step = EXPERIMENTS[experiment]
        print(f"  {index}. {name}\n     {step}")


def main(argv=None):
    parser = Arguments(description=__doc__)
    parser.add_argument("--summary", type=Path, required=True, help="summary downloaded from Capacity rehearsal reports")
    parser.add_argument("--focus", choices=tuple(ORDER), default="write-latency")
    parser.add_argument("--model", help="an OpenAI Responses model with Structured Outputs")
    parser.add_argument("--reasoning-effort", choices=REASONING_EFFORTS, help="optional effort supported by the selected model")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--show-request", action="store_true", help="show the exact request without connecting")
    mode.add_argument("--send", action="store_true", help="send the reviewed measurements to OpenAI for ranking")
    options = parser.parse_args(argv)
    try:
        summary = read_summary(options.summary)
        available = available_experiments(summary, options.focus)
        if not (options.show_request or options.send):
            if options.model or options.reasoning_effort:
                raise DraftError("Use --model and --reasoning-effort with --show-request or --send.")
            show_guidance(summary, available[:2])
            return 0
        check_model(options.model)
        request = build_request(summary, options.focus, available, options.model, options.reasoning_effort)
        key = os.environ.get("OPENAI_API_KEY", "")
        if key and key in json.dumps(request):
            raise DraftError("Remove the API key from the request input before continuing.")
        if options.show_request:
            print(json.dumps(request, indent=2))
            return 0
        if not key or not key.isascii() or any(character.isspace() for character in key):
            raise DraftError("Set OPENAI_API_KEY in this process's environment before sending.")
        show_guidance(summary, checked_choices(call_openai(request, key), available))
        return 0
    except DraftError as error:
        print(f"rowvane-capacity: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
