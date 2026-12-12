#!/usr/bin/env python3
"""Collect interleaved single-sync and group-sync capacity reports on one host."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import selectors
import signal
import subprocess
import sys
import tempfile
from time import monotonic, sleep
from uuid import uuid4

from capacity_rehearsal import add_workload_arguments, validate_workload


REPORT_BYTES = 65_536
TRIAL_TIMEOUT = 180
SHUTDOWN_GRACE = 3
POLL_SECONDS = 0.2
REHEARSAL = Path(__file__).with_name("capacity_rehearsal.py").resolve()


class TrialFailure(Exception):
    pass


def make_plan(pairs):
    trials = []
    for pair in range(1, pairs + 1):
        modes = ("single", "grouped") if pair % 2 else ("grouped", "single")
        for mode in modes:
            trials.append({"pair": pair, "mode": mode, "status": "planned", "failure": None, "report": None})
    return trials


def private_binary(source, destination):
    binary = source.resolve(strict=True)
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise OSError("Expected a readable, executable local daemon file.")
    digest = sha256()
    with binary.open("rb") as input_file, destination.open("xb") as output_file:
        for chunk in iter(lambda: input_file.read(1024 * 1024), b""):
            output_file.write(chunk)
            digest.update(chunk)
    destination.chmod(0o700)
    return digest.hexdigest()


def publish_file(directory, name, data, *, replace=False):
    with tempfile.NamedTemporaryFile(dir=directory, prefix=".trial-", delete=False) as pending:
        temporary = Path(pending.name)
        try:
            pending.write(data)
            pending.flush()
            os.fsync(pending.fileno())
            pending.close()
            if replace:
                os.replace(temporary, directory / name)
            else:
                os.link(temporary, directory / name, follow_symlinks=False)
        finally:
            temporary.unlink(missing_ok=True)


def save_manifest(directory, document):
    publish_file(directory, "series.json", (json.dumps(document, indent=2) + "\n").encode("utf-8"), replace=True)


def signal_owned_group(process, signum):
    try:
        os.killpg(process.pid, signum)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        # Darwin can leave an exited group present until the leader is reaped.
        if process.poll() is None:
            raise
        return False


def terminate_process_group(process):
    if signal_owned_group(process, signal.SIGTERM):
        # Keep the leader unreaped until the group receives its final signal.
        sleep(SHUTDOWN_GRACE)
        signal_owned_group(process, signal.SIGKILL)
    process.wait(timeout=max(1, SHUTDOWN_GRACE))


def run_trial(binary, workload, mode, cancelled=lambda: False):
    args = [sys.executable, "-B", str(REHEARSAL), "--daemon", str(binary), "--include-checkpoint-profile",
            "--rows", str(workload["rows"]), "--writers", str(workload["writers"]),
            "--batches", str(workload["batches_per_writer"]), "--batch-size", str(workload["changes_per_batch"])]
    if mode == "grouped":
        args.append("--group-commit")
    if workload["arrivals_per_second"] is not None:
        args.extend(("--arrivals-per-second", str(workload["arrivals_per_second"])))
    environment = os.environ.copy()
    environment.pop("OPENAI_API_KEY", None)
    with tempfile.TemporaryDirectory(dir=binary.parent, prefix="trial-") as scratch:
        environment["TMPDIR"] = scratch
        return collect_trial(args, environment, cancelled)


def collect_trial(args, environment, cancelled):
    if cancelled():
        raise KeyboardInterrupt
    process = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                               start_new_session=True, env=environment)
    deadline = monotonic() + TRIAL_TIMEOUT
    result = bytearray()
    try:
        with process.stdout, selectors.DefaultSelector() as reader:
            reader.register(process.stdout, selectors.EVENT_READ)
            while True:
                if cancelled():
                    raise KeyboardInterrupt
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TrialFailure("timeout")
                if not reader.select(min(POLL_SECONDS, remaining)):
                    continue
                piece = os.read(process.stdout.fileno(), min(4096, REPORT_BYTES + 1 - len(result)))
                if not piece:
                    break
                result.extend(piece)
                if len(result) > REPORT_BYTES:
                    raise TrialFailure("report_too_large")
        # The rehearsal writes its report after both daemon contexts have closed.
        if not result:
            raise TrialFailure("no_report")
        while True:
            if cancelled():
                raise KeyboardInterrupt
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TrialFailure("timeout")
            try:
                return process.wait(timeout=min(POLL_SECONDS, remaining)), bytes(result)
            except subprocess.TimeoutExpired:
                continue
    except BaseException:
        terminate_process_group(process)
        raise


def fail(trial, reason):
    trial.update(status="failed", failure=reason, report=None)


def cut(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 20 or not value.isascii() or not value.isdecimal():
        raise ValueError("invalid commit cut")
    commit = int(value)
    if str(commit) != value or commit >= 1 << 64:
        raise ValueError("invalid commit cut")
    return commit


def checked_recovery(report, paced):
    try:
        cuts = report["cuts"]
        pinned, checkpoint, final, recovered = (cut(cuts[key]) for key in ("pinned", "checkpoint", "final", "recovered"))
        verified = report["verified"]
        profile = report["checkpoint_profile"]
        accepted = report["traffic"]["accepted"]
        traffic_end = cut(cuts["paced_end"]) if paced else final
        suffix = final - checkpoint
        return (pinned <= checkpoint <= traffic_end and final == recovered and traffic_end - pinned == accepted
                and final - traffic_end == int(paced) and verified["old_lease_retired"] is True
                and (not paced or verified["recovery_probe_replayed"] is True)
                and type(verified["replayed_frames"]) is int and verified["replayed_frames"] == suffix
                and type(verified["post_checkpoint_commits"]) is int and verified["post_checkpoint_commits"] == suffix
                and profile["cut"] == cuts["checkpoint"] and profile["trigger"] == "manual")
    except (KeyError, TypeError, ValueError):
        return False


def record_trial(directory, trial, workload, exit_code, raw):
    if not raw:
        fail(trial, "no_report")
        return
    if len(raw) > REPORT_BYTES:
        fail(trial, "report_too_large")
        return
    try:
        report = json.loads(raw)
        profile = report["profile"]
        traffic = report["traffic"]
    except (ValueError, TypeError, KeyError, RecursionError):
        fail(trial, "invalid_report")
        return
    paced = workload["arrivals_per_second"] is not None
    expected = {key: value for key, value in workload.items() if value is not None}
    expected["group_commit"] = trial["mode"] == "grouped"
    scheduled = workload["writers"] * workload["batches_per_writer"]
    if (profile != expected or any(type(profile[key]) is not type(value) for key, value in expected.items())
            or report.get("format") != f"rowvane-capacity-rehearsal-v{3 if paced else 2}"
            or not isinstance(traffic, dict) or traffic.get("scheduled") != scheduled
            or any(type(traffic.get(key)) is not int for key in ("scheduled", "offered", "accepted", "refused", "unattempted"))
            or not 0 <= traffic["accepted"] <= scheduled or not 0 <= traffic["refused"] <= workload["writers"]
            or traffic.get("offered") != traffic["accepted"] + traffic["refused"]
            or traffic.get("unattempted") != scheduled - traffic["offered"] or traffic["unattempted"] < 0):
        fail(trial, "report_mismatch")
        return
    refused = traffic["refused"] > 0
    if (not paced and traffic["unattempted"] and not refused) or exit_code != int(refused):
        fail(trial, "exit_mismatch")
        return
    if not checked_recovery(report, paced):
        fail(trial, "invalid_report")
        return
    file = f"trial-{trial['pair']:02d}-{trial['mode']}.json"
    publish_file(directory, file, raw)
    trial.update(status="refused" if refused else "completed", report={"file": file, "sha256": sha256(raw).hexdigest()})


def main(argv=None, cancelled=lambda: False):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon", type=Path, required=True, help="path to the local release daemon")
    parser.add_argument("--output-dir", type=Path, required=True, help="new directory for the manifest and original reports")
    parser.add_argument("--pairs", type=int, choices=range(2, 6), default=3)
    add_workload_arguments(parser)
    options = parser.parse_args(argv)
    try:
        validate_workload(options)
    except ValueError as error:
        parser.error(str(error))
    workload = {"rows": options.rows, "writers": options.writers, "batches_per_writer": options.batches,
                "changes_per_batch": options.batch_size, "arrivals_per_second": options.arrivals_per_second}
    directory = options.output_dir
    try:
        with tempfile.TemporaryDirectory(prefix="rowvane-trials-") as scratch:
            binary = Path(scratch) / "rowvane-daemon"
            digest = private_binary(options.daemon, binary)
            directory.mkdir(mode=0o700)
            manifest = {"format": "rowvane-capacity-trial-series-v1", "series_id": uuid4().hex, "daemon_sha256": digest,
                        "workload": workload, "trials": make_plan(options.pairs)}
            save_manifest(directory, manifest)
            for trial in manifest["trials"]:
                if cancelled():
                    return 130
                trial["status"] = "running"
                save_manifest(directory, manifest)
                try:
                    status, raw = run_trial(binary, workload, trial["mode"], cancelled)
                    record_trial(directory, trial, workload, status, raw)
                except TrialFailure as error:
                    fail(trial, str(error))
                except OSError:
                    fail(trial, "local_io")
                except KeyboardInterrupt:
                    fail(trial, "interrupted")
                    save_manifest(directory, manifest)
                    print("Trial collection interrupted. The recorded files remain in the output directory.", file=sys.stderr)
                    return 130
                save_manifest(directory, manifest)
                print(f"Pair {trial['pair']} {trial['mode']}: {trial['status']}", file=sys.stderr)
        print(directory / "series.json")
        return int(any(trial["status"] != "completed" for trial in manifest["trials"]))
    except OSError:
        print("Could not prepare the daemon copy or write the new trial output directory.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    stopping = False

    def request_stop(_number, _frame):
        global stopping
        stopping = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    raise SystemExit(main(cancelled=lambda: stopping))
