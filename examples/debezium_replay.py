"""Replay a recorded single-table Debezium PostgreSQL feed into RowVane."""

import argparse
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
from uuid import UUID

from revenue_integration import request


MAX_CAPTURE_BYTES = 16 * 1024 * 1024
MAX_TRANSACTION_EVENTS = 1_000
MAX_U64 = (1 << 64) - 1


def integer(value):
    if type(value) is int:
        return value
    if isinstance(value, str) and re.fullmatch(r"0|-?[1-9][0-9]{0,19}", value):
        return int(value)
    raise ValueError("expected a canonical integer")


def cell(value, column):
    kind = column["type"]
    if value is None and column["nullable"]:
        return {"type": kind, "value": None}
    if kind == "int64":
        number = integer(value)
        if not -(1 << 63) <= number < (1 << 63):
            raise ValueError("INT64 value is out of bounds")
        value = str(number)
    elif kind == "bool" and type(value) is bool:
        pass
    elif kind != "text" or not isinstance(value, str) or len(value.encode()) > 16_384:
        raise ValueError("value does not match the target column type")
    if value == "__debezium_unavailable_value":
        raise ValueError("Debezium omitted a TOAST column value")
    return {"type": kind, "value": value}


def transactions(capture, collection, definition):
    """Validate complete transaction groups and emit one final mutation per key."""
    columns = definition["columns"]
    if any(column["type"] not in ("int64", "text", "bool") for column in columns):
        raise RuntimeError("Replay supports INT64, TEXT and BOOL columns")
    primary = next(column for column in columns if column["column_id"] == definition["primary_key_column_id"])
    names = {column["name"] for column in columns}
    previous_lsn = 0
    origin = None
    for line_number, line in enumerate(io.BytesIO(capture), 1):
        try:
            record = json.loads(line)
            end, messages = record["end"], record["changes"]
            tx_id, lsn_text = end["id"].split(":")
            lsn = integer(lsn_text)
            count = integer(end["event_count"])
            entries = end["data_collections"]
            if (not isinstance(entries, list) or len(entries) != 1
                    or entries[0]["data_collection"] != collection
                    or integer(entries[0]["event_count"]) != count):
                raise ValueError("expected END metadata for a single-table transaction")
            if (not line.endswith(b"\n") or end["status"] != "END" or not 0 <= integer(tx_id) <= 0xFFFFFFFF
                    or not previous_lsn < lsn <= MAX_U64 or not 1 <= count <= MAX_TRANSACTION_EVENTS
                    or not isinstance(messages, list) or len(messages) > 2 * count):
                raise ValueError("invalid transaction boundary, LSN or event count")

            changes = {}
            order = 0
            deleted_key = None
            for message in messages:
                key = message["key"]
                if not isinstance(key, dict) or set(key) != {primary["name"]}:
                    raise ValueError("event key must name the target primary key")
                typed_key = cell(key[primary["name"]], primary)
                value = message["value"]
                if value is None:
                    if typed_key != deleted_key:
                        raise ValueError("Kafka tombstone must follow its delete")
                    deleted_key = None
                    continue
                order += 1
                transaction, source = value["transaction"], value["source"]
                event_origin = (source.get("name"), source.get("db"))
                if (not all(isinstance(part, str) and part for part in event_origin)
                        or (origin is not None and event_origin != origin)):
                    raise ValueError("expected one PostgreSQL connector and database for the capture")
                origin = event_origin
                event_tx_id, event_lsn = transaction["id"].split(":")
                if (source["connector"] != "postgresql" or f"{source['schema']}.{source['table']}" != collection
                        or event_tx_id != tx_id or not 0 < integer(event_lsn) <= lsn
                        or integer(transaction["total_order"]) != order
                        or integer(transaction["data_collection_order"]) != order):
                    raise ValueError("change is outside the declared single-table transaction order")
                op, after = value["op"], value["after"]
                deleted_key = None
                if op == "d" and after is None:
                    change = {"op": "delete", "key": typed_key}
                    deleted_key = typed_key
                elif op in ("c", "u") and isinstance(after, dict) and set(after) == names:
                    if cell(after[primary["name"]], primary) != typed_key:
                        raise ValueError("row image has a different primary key")
                    change = {"op": "upsert", "row": [cell(after[col["name"]], col) for col in columns]}
                else:
                    raise ValueError("expected an insert, update or delete with a complete row image")
                changes[typed_key["value"]] = {"revision": str(lsn), "change": change}

            if order != count:
                raise ValueError("captured changes do not match the END event count")
        except (AttributeError, KeyError, TypeError, RecursionError):
            raise RuntimeError(f"Capture line {line_number} has invalid Debezium metadata") from None
        except (json.JSONDecodeError, UnicodeError):
            raise RuntimeError(f"Capture line {line_number} is not valid UTF-8 JSON") from None
        except ValueError as error:
            raise RuntimeError(f"Capture line {line_number}: {error}") from None
        previous_lsn = lsn
        yield lsn, list(changes.values())


@contextmanager
def locked_directory(directory):
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise RuntimeError("Replay state must be an owner-only directory with mode 0700")
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("A replay is already using this state directory") from None
        yield descriptor
    finally:
        os.close(descriptor)


def checkpoint(directory, descriptor, state):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory, delete=False) as pending:
        temporary = Path(pending.name)
        try:
            json.dump(state, pending)
            pending.write("\n")
            pending.flush()
            os.fsync(pending.fileno())
            os.replace(temporary, directory / "checkpoint.json")
            os.fsync(descriptor)
        finally:
            temporary.unlink(missing_ok=True)


def confirmed_state(descriptor, binding, positions):
    try:
        file = os.open("checkpoint.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=descriptor)
    except FileNotFoundError:
        return None
    with os.fdopen(file, encoding="utf-8") as saved:
        info = os.fstat(saved.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600 or info.st_size > 65_536):
            raise RuntimeError("Replay checkpoint must be a private regular file")
        try:
            state = json.load(saved)
            offset = integer(state["confirmed_offset"])
            lsn = str(positions[offset - 1]) if 0 < offset <= len(positions) else None
            if (state["binding"] == binding and 0 <= offset <= len(positions)
                    and state["upstream_lsn"] == lsn):
                return state
        except (KeyError, TypeError, UnicodeError, ValueError):
            pass
    raise RuntimeError("Replay checkpoint does not match this capture or target")


def replay(send, capture, state_dir, table_id, source_id, collection):
    table_id, source_id = str(UUID(table_id)), str(UUID(source_id))
    status = send("GET", "/status")
    if (status["lifecycle"] != "ready" or "ordered_sources" not in status["capabilities"]
            or status.get("authority_epoch") is not None):
        raise RuntimeError("Replay requires a ready ordered-source workspace with its original write authority")
    catalog = send("GET", "/catalog")
    definition = next((entry["definition"] for entry in catalog["operations"]
                       if entry["operation"] == "create_table" and entry["catalog_id"] == table_id), None)
    if definition is None or any(entry["table_id"] == table_id for entry in catalog["tables"]):
        raise RuntimeError("Choose an existing target table with its original schema")

    with capture.open("rb") as stream:
        data = stream.read(MAX_CAPTURE_BYTES + 1)
    if not data or len(data) > MAX_CAPTURE_BYTES:
        raise RuntimeError("Capture must contain at least one transaction and fit within 16 MiB")
    positions, batches = [], []
    for lsn, events in transactions(data, collection, definition):
        batch = {"source_id": source_id, "epoch": "1", "partition": 0, "offset": str(len(batches) + 1),
                 "events": events}
        limits = status["limits"]
        if len(events) > int(limits["max_batch_ops"]) or len(json.dumps(batch)) > limits["request_bytes"]:
            raise RuntimeError("Capture transaction exceeds the daemon batch limits")
        positions.append(lsn)
        batches.append(batch)

    binding = {"format": 1, "capture_sha256": sha256(data).hexdigest(), "instance_id": status["instance_id"],
               "source_id": source_id, "table_id": table_id, "collection": collection,
               "schema_sha256": sha256(json.dumps(definition, sort_keys=True).encode()).hexdigest()}
    with locked_directory(state_dir) as descriptor:
        state = confirmed_state(descriptor, binding, positions)
        if state is None:
            state = {"binding": binding, "confirmed_offset": "0", "upstream_lsn": None}
            checkpoint(state_dir, descriptor, state)

        send("POST", "/sources", {"source_id": source_id, "definition": {
            "table_id": table_id, "partitions": 1, "mode": "versioned",
        }})
        remote = send("GET", f"/sources/{source_id}/partitions/0")
        high_water = integer(remote["high_water"])
        confirmed = integer(state["confirmed_offset"])
        if (remote["epoch"] != "1" or remote.get("schema_version") is not None or remote["partition_ended"]
                or not confirmed <= high_water <= min(confirmed + 1, len(batches))):
            raise RuntimeError("RowVane source position is inconsistent with the replay checkpoint")
        # With no pending write, verify the last acknowledged batch still matches the engine.
        if confirmed and high_water == confirmed:
            recorded = send("POST", "/source-batches", batches[confirmed - 1])
            if recorded["replayed_receipt"] is not True:
                raise RuntimeError("RowVane did not confirm the saved batch")

        for position, batch in zip(positions[confirmed:], batches[confirmed:]):
            reply = send("POST", "/source-batches", batch)
            receipt = reply["receipt"]
            if (receipt["offset"] != batch["offset"]
                    or receipt["outcomes"] != ["applied"] * len(batch["events"])
                    or reply["replayed_receipt"] != (integer(batch["offset"]) == high_water)):
                raise RuntimeError("RowVane did not confirm the expected replay batch")
            state.update(confirmed_offset=batch["offset"], upstream_lsn=str(position))
            checkpoint(state_dir, descriptor, state)

    return {"source_id": source_id, "confirmed_offset": state["confirmed_offset"], "upstream_lsn": state["upstream_lsn"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-dir", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, required=True, help="Existing private replay state directory")
    parser.add_argument("--capture", type=Path, required=True, help="Immutable NDJSON of complete transactions")
    parser.add_argument("--table-id", required=True, help="Target RowVane table UUID")
    parser.add_argument("--source-id", required=True, help="Stable UUID for this exclusive writer")
    parser.add_argument("--collection", required=True, help="Debezium collection name such as public.orders")
    options = parser.parse_args()
    session = json.loads((options.runtime_dir / "session.json").read_text(encoding="utf-8"))

    def send(method, path, payload=None):
        status, document = request(session, method, path, payload)
        if status != 200:
            code = document.get("error", {}).get("code", "UNKNOWN_ERROR")
            raise RuntimeError(f"{method} {path} returned {status} ({code})")
        return document

    print(json.dumps(replay(send, options.capture, options.state_dir, options.table_id,
                            options.source_id, options.collection), indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError) as error:
        sys.exit(str(error))
