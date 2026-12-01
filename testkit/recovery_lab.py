"""Run a native process-kill experiment on a new synthetic revenue workspace."""

import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import re
import selectors
import stat
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[1]
DAEMON = ROOT / "target/debug/rowvane-daemon"
FIXTURE = ROOT / "fixtures/revenue.json"
PRODUCER = "260e7ee4-bd42-4a8f-bd95-60690adda150"


class LabError(RuntimeError):
    pass


def require(condition, code):
    if not condition:
        raise LabError(code)


def identity(info):
    return info.st_dev, info.st_ino


def protected(info, mode, check_kind):
    return (check_kind(info.st_mode) and info.st_uid == os.geteuid()
            and stat.S_IMODE(info.st_mode) == mode)


def checked_file(path, bound):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as file:
        info = os.fstat(file.fileno())
        require(protected(info, 0o600, stat.S_ISREG) and info.st_nlink == 1, "LAB_PRIVATE_FILE_CHANGED")
        contents = file.read(bound + 1)
        require(len(contents) <= bound, "LAB_PRIVATE_FILE_LIMIT")
        return json.loads(contents), identity(info)


def write_private(path, value):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as file:
        json.dump(value, file, indent=2, sort_keys=True)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())
        return identity(os.fstat(file.fileno()))


class Lab:
    def __init__(self, path):
        self.path = path
        self.root_id = identity(path.lstat())
        self.marker = path / "ownership.json"
        self.marker_id = None
        self.data = path / "data"
        self.runtime = path / "runtime"
        self.data_id = None
        self.runtime_id = None

    @classmethod
    def create(cls, path):
        path = path.parent.resolve(strict=True) / path.name
        try:
            path.mkdir(mode=0o700)
        except FileExistsError as error:
            raise LabError("LAB_TARGET_EXISTS") from error
        require(protected(path.lstat(), 0o700, stat.S_ISDIR), "LAB_PRIVATE_ROOT_REQUIRED")
        lab = cls(path)
        lab.runtime.mkdir(mode=0o700)
        lab.runtime_id = identity(lab.runtime.lstat())
        return lab

    def mark(self, instance):
        data = self.data.lstat()
        require(protected(data, 0o700, stat.S_ISDIR), "LAB_PRIVATE_DATA_REQUIRED")
        self.data_id = identity(data)
        self.marker_id = write_private(self.marker, {"schema": "1", "scenario": "revenue", "instance_id": instance})

    def verify(self, instance):
        try:
            info = self.path.lstat()
            require(protected(info, 0o700, stat.S_ISDIR) and identity(info) == self.root_id, "LAB_ROOT_CHANGED")
            marker, marker_id = checked_file(self.marker, 2048)
        except (OSError, ValueError) as error:
            raise LabError("LAB_MARKER_CHANGED") from error
        require(marker_id == self.marker_id and marker == {
            "schema": "1", "scenario": "revenue", "instance_id": instance,
        }, "LAB_MARKER_CHANGED")
        for path, expected, code in [
            (self.data, self.data_id, "LAB_DATA_ROOT_CHANGED"),
            (self.runtime, self.runtime_id, "LAB_RUNTIME_ROOT_CHANGED"),
        ]:
            try:
                info = path.lstat()
            except OSError as error:
                raise LabError(code) from error
            require(protected(info, 0o700, stat.S_ISDIR) and identity(info) == expected, code)


def kill_acknowledged(lab, child, acknowledged):
    lab.verify(acknowledged["instance_id"])
    commit = acknowledged.get("commit_id")
    require(acknowledged.get("outcome") == "committed" and isinstance(commit, str)
            and bool(re.fullmatch(r"[1-9][0-9]{0,19}", commit))
            and acknowledged.get("published_commit") == commit, "LAB_ACKNOWLEDGMENT_REQUIRED")
    require(child.poll() is None, "LAB_CHILD_EXITED")
    child.kill()


class Daemon:
    def __init__(self, lab, port=0):
        self.lab = lab
        self.child = subprocess.Popen([
            DAEMON, "serve", "--data-dir", lab.data, "--runtime-dir", lab.runtime,
            "--bind", f"127.0.0.1:{port}",
        ], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
        self.port = 0
        self.run_id = ""
        self.capability = ""

    def __enter__(self):
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(self.child.stdout, selectors.EVENT_READ)
                require(selector.select(timeout=6), "LAB_STARTUP_TIMEOUT")
            startup = json.loads(self.child.stdout.readline(4097))
            result = re.fullmatch(r"127\.0\.0\.1:([1-9][0-9]{0,4})", startup.get("listening", ""))
            require(result is not None and startup.get("api_major") == 1, "LAB_STARTUP_PROTOCOL")
            self.port = int(result[1])
            require(self.port <= 65535, "LAB_STARTUP_PROTOCOL")
            session, _ = checked_file(self.lab.runtime / "session.json", 4096)
            require(session.get("address") == startup["listening"] and session.get("api_major") == 1,
                    "LAB_SESSION_MISMATCH")
            self.capability = session["bearer_token"]
            self.run_id = session["run_id"]
            require(bool(re.fullmatch(r"[0-9a-f]{64}", self.capability)), "LAB_SESSION_PROTOCOL")
            deadline = time.monotonic() + 6
            while True:
                status, ready = self.exchange("ready")
                if status == 200:
                    require(ready.get("ready") is True, "LAB_NOT_READY")
                    break
                require(status == 503 and ready.get("error", {}).get("code") == "NOT_READY"
                        and time.monotonic() < deadline, "LAB_NOT_READY")
                time.sleep(0.02)
            return self
        except BaseException:
            self.close()
            raise

    def __exit__(self, *_):
        self.close()

    def close(self):
        if self.child.poll() is None:
            self.child.terminate()
            try:
                self.child.wait(timeout=6)
            except subprocess.TimeoutExpired:
                self.child.kill()
                self.child.wait(timeout=6)
        self.child.stdout.close()

    def exchange(self, path, body=None):
        headers = {"Authorization": "Bearer " + self.capability, "X-RowVane-API-Major": "1"}
        payload = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            payload = json.dumps(body).encode()
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request("GET" if payload is None else "POST", "/api/v1/" + path, payload, headers)
            response = connection.getresponse()
            contents = response.read(1_048_577)
            require(len(contents) <= 1_048_576, "LAB_RESPONSE_LIMIT")
            return response.status, json.loads(contents)
        finally:
            connection.close()

    def request(self, path, body=None):
        status, result = self.exchange(path, body)
        require(status == 200, f"LAB_API_REFUSED_{status}")
        require(result.get("run_id") == self.run_id, "LAB_RUN_MISMATCH")
        return result


def sha256(path):
    with path.open("rb") as contents:
        return hashlib.file_digest(contents, "sha256").hexdigest()


def expected_revenue():
    return [
        {"values": [{"type": "text", "value": segment}]
         + [{"type": "int128", "value": counter} for counter in counters], "multiplicity": "1"}
        for segment, counters in [("Business", ("20000", "2", "1")), ("Retail", ("21500", "3", "3"))]
    ]


def run(lab):
    executable_hash = sha256(DAEMON)
    fixture_bytes = FIXTURE.read_bytes()
    fixture = json.loads(fixture_bytes)
    seed = subprocess.run([
        DAEMON, "demo-init", "--sample", "revenue", "--data-dir", lab.data,
    ], check=True, capture_output=True, timeout=15)
    instance = json.loads(seed.stdout)["instance_id"]
    lab.mark(instance)
    view_path = "views/" + fixture["view"]["view_id"] + "/snapshot"
    expected = expected_revenue()
    with Daemon(lab) as before:
        before.request("catalog/views", fixture["view"])
        before.request("producers", {"producer_id": PRODUCER, "definition": {"label": "Synthetic recovery lab"}})
        before.request("transactions", {
            "producer_id": PRODUCER, "sequence": "1", "expected_commit": "4",
            "mutations": fixture["batches"][0]["mutations"],
        })
        checkpoint = before.request("admin/checkpoints", {})
        require(checkpoint["cut"] == "5", "LAB_CHECKPOINT_MISMATCH")
        correction = {
            "producer_id": PRODUCER, "sequence": "2", "expected_commit": "5",
            "mutations": fixture["batches"][1]["mutations"],
        }
        requested = before.request("transactions/fingerprint", correction)
        acknowledged = before.request("transactions", correction)
        snapshot = before.request(view_path)
        require(acknowledged["commit_id"] == "6" and snapshot["published_commit"] == "6"
                and snapshot["rows"] == expected, "LAB_BEFORE_CUT_MISMATCH")
        lab.verify(snapshot["instance_id"])
        print(json.dumps({"failure_point": "after_acknowledgment", "acknowledged_commit": "6",
                          "checkpoint_cut": "5", "expected_recovered_commit": "6"}), flush=True)
        kill_acknowledged(lab, before.child, acknowledged)
        exit_status = before.child.wait(timeout=6)
        require(exit_status == -9, "LAB_NATIVE_KILL_NOT_OBSERVED")
        port = before.port

    lab.verify(instance)
    require(sha256(DAEMON) == executable_hash, "LAB_EXECUTABLE_CHANGED")
    with Daemon(lab, port) as after:
        status = after.request("status")
        diagnostics = after.request("diagnostics/export", {})
        recovered = after.request(view_path)
        replay = after.request("transactions", correction)
        producer = after.request(f"producers/{PRODUCER}/status")
        require(status["instance_id"] == instance and recovered["instance_id"] == instance
                and after.run_id != before.run_id and after.capability != before.capability, "LAB_RECOVERED_IDENTITY_MISMATCH")
        require(status["published_commit"] == "6" and status["replayed_frames"] == "1"
                and recovered["published_commit"] == "6" and recovered["rows"] == expected
                and recovered["generation"] == snapshot["generation"], "LAB_RECOVERED_CUT_MISMATCH")
        require(replay["replayed_receipt"] is True and replay["commit_id"] == "6"
                and replay["receipt"] == acknowledged["receipt"]
                and producer["latest_request_sha256"] == requested["request_sha256"]
                and producer["latest_receipt"] == replay["receipt"], "LAB_RETRY_RECEIPT_MISMATCH")
        require(sha256(DAEMON) == executable_hash, "LAB_EXECUTABLE_CHANGED")
        report = {
            "schema": "1", "scenario": "revenue", "mode": "native_process_kill", "failure_point": "after_acknowledgment",
            "daemon_sha256": executable_hash, "fixture_sha256": hashlib.sha256(fixture_bytes).hexdigest(),
            "instance_id": instance, "platform": {"os": platform.system(), "machine": platform.machine()},
            "child_exit_status": exit_status,
            "before": {"run_id": before.run_id, "acknowledged_commit": "6", "checkpoint_cut": "5",
                       "request_sha256": requested["request_sha256"], "receipt": acknowledged["receipt"]},
            "after": {"run_id": after.run_id, "recovered_commit": "6", "replayed_frames": "1",
                      "repaired_tail_bytes": diagnostics["recovery"]["repaired_tail_bytes"],
                      "receipt_replayed": True, "capability_rotated": True},
            "comparison": {"kind": "canonical_fixture", "outcome": "matched", "commit": "6",
                           "view_id": recovered["view_id"], "generation": recovered["generation"],
                           "expected_rows": expected, "observed_rows": recovered["rows"]},
        }
    write_private(lab.path / "recovery.json", report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", required=True, type=Path, help="A new directory under an existing parent")
    args = parser.parse_args()
    try:
        require(DAEMON.is_file() and os.access(DAEMON, os.X_OK), "LAB_BUILD_DAEMON_FIRST")
        report = run(Lab.create(args.workspace))
    except (LabError, OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        code = str(error) if isinstance(error, LabError) else type(error).__name__
        print(f"Recovery lab stopped. {code}. Inspect the selected workspace for retained state.", file=sys.stderr)
        return 1
    print(json.dumps({"report": "recovery.json", "mode": report["mode"], "recovered_commit": report["after"]["recovered_commit"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
