"""Run a native process-kill experiment on a new synthetic revenue workspace."""

import argparse
import ctypes
import errno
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
CONSOLE = ROOT / "console/dist"
PRODUCER = "260e7ee4-bd42-4a8f-bd95-60690adda150"


class LabError(RuntimeError):
    pass


LAB_ERRORS = (LabError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError, http.client.HTTPException)


def require(condition, code):
    if not condition:
        raise LabError(code)


def identity(info):
    return info.st_dev, info.st_ino


def protected(info, mode, check_kind):
    return (check_kind(info.st_mode) and info.st_uid == os.geteuid()
            and stat.S_IMODE(info.st_mode) == mode)


def checked_file(path, bound, directory=None):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as file:
        info = os.fstat(file.fileno())
        require(protected(info, 0o600, stat.S_ISREG) and info.st_nlink == 1, "LAB_PRIVATE_FILE_CHANGED")
        contents = file.read(bound + 1)
        require(len(contents) <= bound, "LAB_PRIVATE_FILE_LIMIT")
        return json.loads(contents), identity(info)


def write_private(path, value, directory=None):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
    with os.fdopen(fd, "w", encoding="utf-8") as file:
        json.dump(value, file, indent=2, sort_keys=True)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())
        return identity(os.fstat(file.fileno()))


def private_directory(fd, code):
    require(protected(os.fstat(fd), 0o700, stat.S_ISDIR), code)
    if sys.platform == "darwin":
        libc = ctypes.CDLL(None, use_errno=True)
        libc.acl_get_fd_np.restype = ctypes.c_void_p
        libc.acl_free.argtypes = [ctypes.c_void_p]
        acl = libc.acl_get_fd_np(fd, 0x00000100)
        if acl:
            libc.acl_free(acl)
            raise LabError(code)
        require(ctypes.get_errno() == errno.ENOENT, code)


class Lab:
    def __init__(self, path, parent_id, root_fd, runtime_fd):
        self.path = path
        self.parent_id = parent_id
        self.root_fd = root_fd
        self.runtime_fd = runtime_fd
        self.root_id = identity(os.fstat(root_fd))
        self.marker = path / "ownership.json"
        self.marker_id = None
        self.data = path / "data"
        self.runtime = path / "runtime"
        self.data_id = None
        self.runtime_id = identity(os.fstat(runtime_fd))
        self.phase = "sample_initialization"
        self.exit_status = None

    @classmethod
    def create(cls, path):
        path = path.parent.resolve(strict=True) / path.name
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        parent_fd = os.open(path.parent, flags)
        root_fd = runtime_fd = None
        try:
            private_directory(parent_fd, "LAB_PRIVATE_PARENT_REQUIRED")
            try:
                os.mkdir(path.name, mode=0o700, dir_fd=parent_fd)
            except FileExistsError as error:
                raise LabError("LAB_TARGET_EXISTS") from error
            root_fd = os.open(path.name, flags, dir_fd=parent_fd)
            private_directory(root_fd, "LAB_PRIVATE_ROOT_REQUIRED")
            os.mkdir("runtime", mode=0o700, dir_fd=root_fd)
            runtime_fd = os.open("runtime", flags, dir_fd=root_fd)
            private_directory(runtime_fd, "LAB_PRIVATE_RUNTIME_REQUIRED")
            return cls(path, identity(os.fstat(parent_fd)), root_fd, runtime_fd)
        except BaseException:
            for fd in (root_fd, runtime_fd):
                if fd is not None:
                    os.close(fd)
            raise
        finally:
            os.close(parent_fd)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        if self.root_fd is not None:
            os.close(self.runtime_fd)
            os.close(self.root_fd)
            self.root_fd = self.runtime_fd = None

    def verify_root(self):
        parent = self.path.parent.lstat()
        require(protected(parent, 0o700, stat.S_ISDIR) and identity(parent) == self.parent_id, "LAB_PARENT_CHANGED")
        info = self.path.lstat()
        require(protected(info, 0o700, stat.S_ISDIR) and identity(info) == self.root_id, "LAB_ROOT_CHANGED")
        private_directory(self.root_fd, "LAB_ROOT_CHANGED")

    def child_scope(self):
        self.verify_root()
        root_fd = self.root_fd

        def enter_owned_root():
            os.fchdir(root_fd)
            os.close(root_fd)

        return {"pass_fds": (root_fd,), "preexec_fn": enter_owned_root}

    def mark(self, instance):
        self.verify_root()
        data = os.stat("data", dir_fd=self.root_fd, follow_symlinks=False)
        require(protected(data, 0o700, stat.S_ISDIR), "LAB_PRIVATE_DATA_REQUIRED")
        self.data_id = identity(data)
        self.marker_id = write_private("ownership.json", {
            "schema": "1", "scenario": "revenue", "instance_id": instance,
        }, self.root_fd)

    def verify(self, instance):
        try:
            self.verify_root()
            marker, marker_id = checked_file("ownership.json", 2048, self.root_fd)
        except (OSError, ValueError) as error:
            raise LabError("LAB_MARKER_CHANGED") from error
        require(marker_id == self.marker_id and marker == {
            "schema": "1", "scenario": "revenue", "instance_id": instance,
        }, "LAB_MARKER_CHANGED")
        for path, expected, code in [
            ("data", self.data_id, "LAB_DATA_ROOT_CHANGED"),
            ("runtime", self.runtime_id, "LAB_RUNTIME_ROOT_CHANGED"),
        ]:
            try:
                info = os.stat(path, dir_fd=self.root_fd, follow_symlinks=False)
            except OSError as error:
                raise LabError(code) from error
            require(protected(info, 0o700, stat.S_ISDIR) and identity(info) == expected, code)


def kill_acknowledged(lab, child, acknowledged):
    lab.verify(acknowledged["instance_id"])
    require(acknowledged.get("outcome") == "committed" and acknowledged.get("commit_id") == "6"
            and acknowledged.get("published_commit") == "6" and acknowledged.get("producer_id") == PRODUCER
            and acknowledged.get("sequence") == "2" and acknowledged.get("replayed_receipt") is False
            and acknowledged.get("receipt") == {"commit": "6", "operation_count": "1", "changed_key_count": "1"},
            "LAB_ACKNOWLEDGMENT_REQUIRED")
    require(child.poll() is None, "LAB_CHILD_EXITED")
    child.kill()


def startup_line(fd, timeout=6):
    deadline = time.monotonic() + timeout
    data = bytearray()
    with selectors.DefaultSelector() as selector:
        selector.register(fd, selectors.EVENT_READ)
        while b"\n" not in data:
            remaining = deadline - time.monotonic()
            require(remaining > 0 and selector.select(remaining), "LAB_STARTUP_TIMEOUT")
            chunk = os.read(fd, min(512, 4097 - len(data)))
            require(chunk, "LAB_CHILD_EXITED")
            data.extend(chunk)
            require(len(data) <= 4096, "LAB_STARTUP_PROTOCOL")
    return json.loads(data.partition(b"\n")[0])


def wait_ready(daemon, instance, timeout=6):
    deadline = time.monotonic() + timeout
    while True:
        remaining = max(0.01, deadline - time.monotonic())
        try:
            status, ready = daemon.exchange("ready", timeout=min(5, remaining))
        except (ConnectionError, TimeoutError, http.client.HTTPException) as error:
            raise LabError("LAB_READY_UNAVAILABLE") from error
        if status == 200:
            require(ready.get("ready") is True and ready.get("instance_id") == instance
                    and ready.get("run_id") == daemon.run_id, "LAB_READY_IDENTITY_MISMATCH")
            return
        require(status == 503 and ready.get("error", {}).get("code") == "NOT_READY"
                and time.monotonic() < deadline, "LAB_NOT_READY")
        time.sleep(0.02)


class Daemon:
    def __init__(self, lab, instance, port=0, console=None, *, stderr=None, executable=DAEMON):
        self.lab = lab
        self.instance = instance
        lab.verify(instance)
        command = [
            executable, "serve", "--data-dir", "data", "--runtime-dir", "runtime",
            "--bind", f"127.0.0.1:{port}",
        ]
        if console is not None:
            command.extend(["--console-dir", console])
        self.child = subprocess.Popen(
            command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=stderr, **lab.child_scope(),
        )
        self.port = 0
        self.run_id = ""
        self.capability = ""

    def __enter__(self):
        try:
            startup = startup_line(self.child.stdout.fileno())
            result = re.fullmatch(r"127\.0\.0\.1:([1-9][0-9]{0,4})", startup.get("listening", ""))
            require(result is not None and startup.get("api_major") == 1, "LAB_STARTUP_PROTOCOL")
            self.port = int(result[1])
            require(self.port <= 65535, "LAB_STARTUP_PROTOCOL")
            session, _ = checked_file("session.json", 4096, self.lab.runtime_fd)
            require(session.get("address") == startup["listening"] and session.get("api_major") == 1,
                    "LAB_SESSION_MISMATCH")
            self.capability = session["bearer_token"]
            self.run_id = session["run_id"]
            require(bool(re.fullmatch(r"[0-9a-f]{64}", self.capability)), "LAB_SESSION_PROTOCOL")
            wait_ready(self, self.instance)
            self.lab.verify(self.instance)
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

    def exchange(self, path, body=None, *, timeout=5):
        headers = {"Authorization": "Bearer " + self.capability, "X-RowVane-API-Major": "1"}
        payload = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            payload = json.dumps(body).encode()
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            connection.request("GET" if payload is None else "POST", "/api/v1/" + path, payload, headers)
            response = connection.getresponse()
            contents = response.read(1_048_577)
            require(len(contents) <= 1_048_576, "LAB_RESPONSE_LIMIT")
            return response.status, json.loads(contents)
        finally:
            connection.close()

    def request(self, path, body=None):
        if body is not None:
            self.lab.verify(self.instance)
        status, result = self.exchange(path, body)
        require(status == 200, f"LAB_API_REFUSED_{status}")
        require(result.get("run_id") == self.run_id and result.get("instance_id") == self.instance, "LAB_RUN_MISMATCH")
        return result


def sha256(path):
    with path.open("rb") as contents:
        return hashlib.file_digest(contents, "sha256").hexdigest()


def filesystem_type(path):
    if sys.platform != "darwin":
        return "unavailable"
    try:
        mounts = subprocess.run(["/sbin/mount"], check=True, capture_output=True, text=True, timeout=3).stdout
    except (OSError, subprocess.SubprocessError):
        return "unavailable"
    best = 0
    found = "unavailable"
    for line in mounts.splitlines():
        _, separator, mounted = line.partition(" on ")
        mount, options, description = mounted.rpartition(" (")
        if separator and options and path.is_relative_to(mount) and len(mount) > best:
            filesystem = description.split(",", 1)[0].removesuffix(")")
            if re.fullmatch(r"[A-Za-z0-9_-]{1,32}", filesystem):
                found, best = filesystem, len(mount)
    return found


def save_report(lab, report, capabilities):
    encoded = json.dumps(report, sort_keys=True)
    require(not any(capability and capability in encoded for capability in capabilities), "LAB_REPORT_CREDENTIAL")
    lab.verify_root()
    write_private("recovery.json", report, lab.root_fd)


def failure_code(error):
    if isinstance(error, LabError) and re.fullmatch(r"LAB_[A-Z0-9_]{1,64}", str(error)):
        return str(error)
    return "LAB_PROCESS_OR_IO_FAILURE"


def save_failure(lab, error):
    lab.verify_root()
    write_private("recovery-failure.json", {
        "schema": "1", "scenario": "revenue", "mode": "recorded_recovery_failure",
        "phase": lab.phase, "code": failure_code(error), "child_exit_status": lab.exit_status,
    }, lab.root_fd)


def expected_revenue():
    return [
        {"values": [{"type": "text", "value": segment}]
         + [{"type": "int128", "value": counter} for counter in counters], "multiplicity": "1"}
        for segment, counters in [("Business", ("20000", "2", "1")), ("Retail", ("21500", "3", "3"))]
    ]


def run(lab, keep_open=False, *, executable=DAEMON):
    executable_hash = sha256(executable)
    fixture_bytes = FIXTURE.read_bytes()
    fixture = json.loads(fixture_bytes)
    seed = subprocess.run([
        executable, "demo-init", "--sample", "revenue", "--data-dir", "data",
    ], check=True, capture_output=True, timeout=15, **lab.child_scope())
    instance = json.loads(seed.stdout)["instance_id"]
    lab.mark(instance)
    view_path = "views/" + fixture["view"]["view_id"] + "/snapshot"
    expected = expected_revenue()
    lab.phase = "initial_readiness"
    with Daemon(lab, instance, executable=executable) as before:
        lab.phase = "prepare_and_acknowledge"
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
        lab.phase = "process_kill"
        kill_acknowledged(lab, before.child, acknowledged)
        exit_status = before.child.wait(timeout=6)
        require(exit_status == -9, "LAB_NATIVE_KILL_NOT_OBSERVED")
        lab.exit_status = exit_status
        port = before.port

    lab.verify(instance)
    require(sha256(executable) == executable_hash, "LAB_EXECUTABLE_CHANGED")
    lab.phase = "reopen_readiness"
    with Daemon(lab, instance, port, CONSOLE if keep_open else None, executable=executable) as after:
        lab.phase = "verify_recovered_cut"
        status = after.request("status")
        diagnostics = after.request("diagnostics/export", {})
        recovered = after.request(view_path)
        producer = after.request(f"producers/{PRODUCER}/status")
        require(status["instance_id"] == instance and recovered["instance_id"] == instance
                and after.run_id != before.run_id and after.capability != before.capability, "LAB_RECOVERED_IDENTITY_MISMATCH")
        require(status["published_commit"] == "6" and status["replayed_frames"] == "1"
                and recovered["published_commit"] == "6" and recovered["rows"] == expected
                and recovered["generation"] == snapshot["generation"], "LAB_RECOVERED_CUT_MISMATCH")
        require(producer["high_water_sequence"] == "2"
                and producer["latest_request_sha256"] == requested["request_sha256"]
                and producer["latest_receipt"] == acknowledged["receipt"], "LAB_RECOVERED_PRODUCER_MISMATCH")
        lab.phase = "verify_exact_retry"
        replay = after.request("transactions", correction)
        require(replay["replayed_receipt"] is True and replay["commit_id"] == "6"
                and replay["receipt"] == acknowledged["receipt"]
                and producer["latest_request_sha256"] == requested["request_sha256"]
                and producer["latest_receipt"] == replay["receipt"], "LAB_RETRY_RECEIPT_MISMATCH")
        require(sha256(executable) == executable_hash, "LAB_EXECUTABLE_CHANGED")
        report = {
            "schema": "1", "scenario": "revenue", "mode": "native_process_kill", "failure_point": "after_acknowledgment",
            "daemon_sha256": executable_hash, "fixture_sha256": hashlib.sha256(fixture_bytes).hexdigest(),
            "instance_id": instance, "platform": {"os": platform.system(), "machine": platform.machine(),
                                                    "filesystem": filesystem_type(lab.path)},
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
        lab.phase = "record_report"
        save_report(lab, report, (before.capability, after.capability))
        print(json.dumps({"report": "recovery.json", "mode": report["mode"],
                          "recovered_commit": report["after"]["recovered_commit"]}), flush=True)
        if keep_open:
            sys.stdin.readline()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", required=True, type=Path, help="A new directory under an existing parent")
    parser.add_argument("--keep-open", action="store_true",
                        help="Serve the built local console on the recovered run until Enter or EOF")
    parser.add_argument("--release", action="store_true", help="Use the project’s locally built release daemon")
    args = parser.parse_args()
    executable = ROOT / "target/release/rowvane-daemon" if args.release else DAEMON
    try:
        require(executable.is_file() and os.access(executable, os.X_OK), "LAB_BUILD_DAEMON_FIRST")
        require(not args.keep_open or (CONSOLE / "index.html").is_file(), "LAB_BUILD_CONSOLE_FIRST")
        with Lab.create(args.workspace) as lab:
            try:
                run(lab, args.keep_open, executable=executable)
            except LAB_ERRORS as error:
                try:
                    save_failure(lab, error)
                except LAB_ERRORS:
                    pass
                raise
    except KeyboardInterrupt:
        return 130
    except LAB_ERRORS as error:
        print(f"Recovery lab stopped. {failure_code(error)}. Inspect the selected workspace for retained state.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
