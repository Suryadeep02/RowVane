"""Create a local revenue view, correct an order and read the published totals."""

import argparse
from contextlib import contextmanager
from hashlib import sha256
import http.client
from ipaddress import IPv4Address, IPv6Address
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from uuid import uuid4


class ExportLimit(RuntimeError):
    """RowVane cannot export this result within its byte limit."""


def daemon_command(daemon, *args):
    result = subprocess.run(
        [daemon, *args], check=True, stdout=subprocess.PIPE, text=True, timeout=20
    )
    return json.loads(result.stdout)


def _loopback_endpoint(session):
    error = RuntimeError("Expected an API v1 session on a numeric loopback address")
    endpoint = session.get("address")
    if session.get("api_major") != 1 or not isinstance(endpoint, str):
        raise error
    host, _, port = endpoint.rpartition(":")
    if not port.isascii() or not port.isdecimal() or len(port) > 5:
        raise error
    number = int(port)
    if not 1 <= number <= 65535:
        raise error
    try:
        if host.startswith("[") and host.endswith("]"):
            address = IPv6Address(host[1:-1])
            allowed = address == IPv6Address("::1")
        else:
            address = IPv4Address(host)
            allowed = address.is_loopback
    except ValueError:
        raise error from None
    if not allowed:
        raise error
    return str(address), number


@contextmanager
def open_response(session, method, path, payload=None, *, timeout=5):
    host, port = _loopback_endpoint(session)
    headers = {
        "Authorization": "Bearer " + session["bearer_token"],
        "X-RowVane-API-Major": "1",
        "Content-Type": "application/json",
    }
    connection = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        body = json.dumps(payload) if payload is not None else None
        connection.request(method, "/api/v1" + path, body, headers)
        with connection.getresponse() as response:
            yield response
    finally:
        connection.close()


def request(session, method, path, payload=None, *, max_bytes=None, timeout=5):
    with open_response(session, method, path, payload, timeout=timeout) as response:
        data = response.read() if max_bytes is None else response.read(max_bytes + 1)
        if max_bytes is not None and len(data) > max_bytes:
            raise RuntimeError("RowVane returned a response above the read limit")
        return response.status, json.loads(data)


def wait_for_session(runtime, process):
    deadline = time.monotonic() + 15
    credential = runtime / "session.json"
    while time.monotonic() < deadline and process.poll() is None:
        if credential.exists():
            session = json.loads(credential.read_text(encoding="utf-8"))
            try:
                status, info = request(session, "GET", "/status")
                if status == 200 and info["lifecycle"] == "ready":
                    return session
            except (ConnectionError, http.client.HTTPException):
                pass
        time.sleep(0.05)
    raise RuntimeError("The local daemon did not become ready")


def verify_export(lines, cut, expected_rows=None, expected_columns=None, *, on_row=None):
    lines = iter(lines)
    header_line = next(lines, b"")
    header = json.loads(header_line) if header_line.endswith(b"\n") else {}
    if (header.get("kind") != "header" or header.get("format") != "rowvane-results-v1"
            or any(header.get(key) != value for key, value in cut.items())
            or (expected_columns is not None and header.get("columns") != expected_columns)):
        raise RuntimeError("Export header does not match the pinned snapshot")

    digest = sha256(header_line)
    size, rows, multiplicity = len(header_line), 0, 0
    for line in lines:
        if not line.endswith(b"\n"):
            break
        record = json.loads(line)
        if record.get("kind") == "incomplete" and record.get("code") == "EXPORT_LIMIT":
            raise ExportLimit("The pinned result exceeds RowVane's export limit")
        if record["kind"] == "complete":
            if (record.get("sha256") != digest.hexdigest() or record.get("bytes") != str(size)
                    or header.get("total_rows") != str(rows) or record.get("total_rows") != str(rows)
                    or header.get("total_multiplicity") != str(multiplicity)
                    or record.get("total_multiplicity") != str(multiplicity)
                    or any(record.get(key) != value for key, value in cut.items())
                    or (expected_rows is not None and rows != len(expected_rows))
                    or next(lines, None) is not None):
                raise RuntimeError("Export completion does not match its data")
            return
        if record["kind"] != "row":
            break
        row = {key: record[key] for key in ("values", "multiplicity")}
        if expected_rows is not None:
            if rows >= len(expected_rows) or row != expected_rows[rows]:
                raise RuntimeError("Export rows do not match the snapshot pages")
        if on_row is not None:
            on_row(row)
        digest.update(line)
        size += len(line)
        rows += 1
        multiplicity += int(record["multiplicity"])
    raise RuntimeError("Export ended without a valid completion record")


def snapshot(send, session, view_id):
    page = send("POST", f"/views/{view_id}/snapshot-handles", {"page_size": "1"})
    path = f"/snapshot-handles/{page['handle']}"
    cut = {key: page[key] for key in ("instance_id", "run_id", "published_commit", "generation", "view_id")}
    totals = {}
    try:
        while True:
            for row in page["rows"]:
                region, cents = row["values"]
                totals[region["value"]] = int(cents["value"])
            if page["next_cursor"] is None:
                break
            page = send("GET", f"{path}/pages/{page['next_cursor']}")
            if any(page[key] != value for key, value in cut.items()):
                raise RuntimeError("The snapshot cut changed between pages")
        with open_response(session, "GET", path + "/export") as response:
            if response.status != 200:
                raise RuntimeError(f"Snapshot export returned HTTP {response.status}")
            verify_export(response, cut)
    finally:
        send("DELETE", path)
    return cut["published_commit"], totals


def run(daemon, workspace, process):
    runtime = workspace / "runtime"
    client = workspace / "client"
    session = wait_for_session(runtime, process)

    def send(method, path, payload=None):
        status, document = request(session, method, path, payload)
        if status != 200:
            code = document.get("error", {}).get("code", "UNKNOWN_ERROR")
            raise RuntimeError(f"{method} {path} returned {status} ({code})")
        return document

    table, view, order_id, region_id, cents_id = (str(uuid4()) for _ in range(5))
    columns = [
        {"column_id": column_id, "name": name, "type": kind, "nullable": False}
        for column_id, name, kind in (
            (order_id, "id", "int64"),
            (region_id, "region", "text"),
            (cents_id, "amount_cents", "int64"),
        )
    ]
    send("POST", "/catalog/tables", {"table_id": table, "definition": {
        "name": "orders", "primary_key_column_id": order_id, "columns": columns,
    }})
    send("POST", "/catalog/views", {"view_id": view, "name": "regional_revenue", "sql": (
        "SELECT region, SUM(amount_cents) AS revenue_cents FROM orders GROUP BY region"
    )})

    client_args = ("--runtime-dir", runtime, "--client-dir", client)
    registration = daemon_command(daemon, "register-client", *client_args)
    batch = workspace / "batch.json"

    def submit(expected_commit, orders):
        mutations = [
            {"op": "upsert", "table_id": table, "row": [
                {"type": "int64", "value": str(key)},
                {"type": "text", "value": region},
                {"type": "int64", "value": str(cents)},
            ]}
            for key, region, cents in orders
        ]
        batch.write_text(json.dumps({"expected_commit": expected_commit, "mutations": mutations}),
                         encoding="utf-8")
        return daemon_command(daemon, "submit", *client_args, "--request", batch)

    submit(registration["published_commit"], [(1, "east", 1200), (2, "east", 100), (3, "west", 800)])
    before_commit, before = snapshot(send, session, view)
    correction = submit(before_commit, [(1, "east", 1500)])
    after_commit, after = snapshot(send, session, view)
    recovered = daemon_command(daemon, "submit", *client_args)
    if recovered != correction or send("GET", "/status")["published_commit"] != after_commit:
        raise RuntimeError("The correction receipt could not be recovered at the same commit")
    return {
        "initial_commit": before_commit,
        "initial_totals_cents": before,
        "corrected_commit": after_commit,
        "corrected_totals_cents": after,
        "confirmed_sequence": correction["sequence"],
        "receipt_reused": True,
        "export_verified": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon", type=Path, required=True, help="Path to the built RowVane daemon")
    daemon = parser.parse_args().daemon.resolve()
    with tempfile.TemporaryDirectory(prefix="rowvane-revenue-") as temporary:
        workspace = Path(temporary)
        for name in ("runtime", "client"):
            (workspace / name).mkdir(mode=0o700)
        data = workspace / "data"
        daemon_command(daemon, "init", "--data-dir", data)
        with subprocess.Popen(
            [daemon, "serve", "--data-dir", data, "--runtime-dir", workspace / "runtime",
             "--bind", "127.0.0.1:0"], stdout=subprocess.DEVNULL
        ) as process:
            try:
                print(json.dumps(run(daemon, workspace, process), indent=2))
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
