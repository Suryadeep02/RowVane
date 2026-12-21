"""Replay a recorded single-table Debezium PostgreSQL feed into RowVane."""

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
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
MAX_CHECKPOINT_BYTES = 65_536
MAX_SERIES_MANIFEST_BYTES = 1024 * 1024
MAX_SERIES_SEGMENTS = 4096
MAX_CHECK_RESPONSE_BYTES = 16 * 1024 * 1024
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
    for lsn, events, _ in transaction_stream(capture, collection, definition):
        yield lsn, events


def transaction_stream(capture, collection, definition, previous_lsn=0, origin=None):
    columns = definition["columns"]
    if any(column["type"] not in ("int64", "text", "bool") for column in columns):
        raise RuntimeError("Replay supports INT64, TEXT and BOOL columns")
    primary = next(column for column in columns if column["column_id"] == definition["primary_key_column_id"])
    names = {column["name"] for column in columns}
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
                event_origin = (source.get("name"), source.get("db"), source.get("schema"), source.get("table"))
                if (not all(isinstance(part, str) and part for part in event_origin)
                        or (origin is not None and event_origin != origin)):
                    raise ValueError("expected one PostgreSQL connector and database, schema and table for the capture")
                if origin is None:
                    origin = event_origin  # Share one origin across all segment descriptors.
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
        yield lsn, list(changes.values()), origin


@contextmanager
def private_directory(directory):
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise RuntimeError("Replay state must be an owner-only directory with mode 0700")
        yield descriptor
    finally:
        os.close(descriptor)


@contextmanager
def locked_directory(directory):
    with private_directory(directory) as descriptor:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("A replay is already using this state directory") from None
        yield descriptor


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


def read_checkpoint(descriptor):
    try:
        file = os.open("checkpoint.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=descriptor)
    except FileNotFoundError:
        return None
    with os.fdopen(file, "rb") as saved:
        info = os.fstat(saved.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600 or info.st_size > MAX_CHECKPOINT_BYTES):
            raise RuntimeError("Replay checkpoint must be a private regular file")
        try:
            data = saved.read(MAX_CHECKPOINT_BYTES + 1)
            if len(data) <= MAX_CHECKPOINT_BYTES:
                state = json.loads(data.decode("utf-8"))
                if isinstance(state, dict):
                    return state
        except (TypeError, UnicodeError, ValueError, RecursionError):
            pass
    raise RuntimeError("Replay checkpoint is not a valid JSON object")


def confirmed_state(descriptor, binding, positions):
    state = read_checkpoint(descriptor)
    if state is None:
        return None
    try:
        offset = integer(state["confirmed_offset"])
        lsn = str(positions[offset - 1]) if 0 < offset <= len(positions) else None
        if (state["binding"] == binding and 0 <= offset <= len(positions)
                and state["upstream_lsn"] == lsn):
            return state
    except (KeyError, TypeError, UnicodeError, ValueError):
        pass
    raise RuntimeError("Replay checkpoint does not match this capture or target")


def series_u64(value):
    if isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,19}", value) and int(value) <= MAX_U64:
        return int(value)
    raise RuntimeError("RowVane returned an invalid series counter")


def series_cut(reply, status, minimum):
    published = series_u64(reply.get("published_commit"))
    if (reply.get("instance_id") != status["instance_id"] or reply.get("run_id") != status["run_id"]
            or published < minimum):
        raise RuntimeError("The RowVane target changed while checking the series")
    return published


def replay_target(send, table_id, source_id, check_cut=False):
    table_id, source_id = str(UUID(table_id)), str(UUID(source_id))
    status = send("GET", "/status")
    if (status["lifecycle"] != "ready" or "ordered_sources" not in status["capabilities"]
            or status.get("authority_epoch") is not None):
        raise RuntimeError("Replay requires a ready ordered-source workspace with its original write authority")
    catalog = send("GET", "/catalog")
    cut = series_cut(catalog, status, series_u64(status["published_commit"])) if check_cut else None
    definition = next((entry["definition"] for entry in catalog["operations"]
                       if entry["operation"] == "create_table" and entry["catalog_id"] == table_id), None)
    if definition is None or any(entry["table_id"] == table_id for entry in catalog["tables"]):
        raise RuntimeError("Choose an existing target table with its original schema")
    return table_id, source_id, status, definition, cut


def source_batches(data, collection, definition, source_id, limits, start_offset=0,
                   previous_lsn=0, origin=None):
    for offset, (lsn, events, current_origin) in enumerate(
            transaction_stream(data, collection, definition, previous_lsn, origin), start_offset + 1):
        batch = {"source_id": source_id, "epoch": "1", "partition": 0, "offset": str(offset),
                 "events": events}
        if (offset > MAX_U64 or len(events) > int(limits["max_batch_ops"])
                or len(json.dumps(batch)) > limits["request_bytes"]):
            raise RuntimeError("Capture transaction exceeds the daemon batch limits")
        yield lsn, batch, current_origin


def replay(send, capture, state_dir, table_id, source_id, collection):
    table_id, source_id, status, definition, _ = replay_target(send, table_id, source_id)

    with capture.open("rb") as stream:
        data = stream.read(MAX_CAPTURE_BYTES + 1)
    if not data or len(data) > MAX_CAPTURE_BYTES:
        raise RuntimeError("Capture must contain at least one transaction and fit within 16 MiB")
    positions, batches = [], []
    for lsn, batch, _ in source_batches(data, collection, definition, source_id, status["limits"]):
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


@dataclass(frozen=True)
class SeriesSegment:
    file: Path
    digest: str
    prefix_digest: str
    first_offset: int
    last_offset: int
    previous_lsn: int
    last_lsn: int
    origin: tuple


def read_regular_file(path, limit, label):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise RuntimeError(f"{label} must be a regular file within {limit} bytes")
        data = stream.read(limit + 1)
    if not data or len(data) > limit:
        raise RuntimeError(f"{label} must be nonempty and within {limit} bytes")
    return data


def read_series_entries(manifest):
    def unique_object(pairs):
        document = dict(pairs)
        if len(document) != len(pairs):
            raise ValueError("duplicate manifest field")
        return document

    data = read_regular_file(manifest, MAX_SERIES_MANIFEST_BYTES, "Series manifest")
    try:
        document = json.loads(data, object_pairs_hook=unique_object)
        entries = document["segments"]
        if (set(document) != {"format", "segments"} or type(document["format"]) is not int
                or document["format"] != 1 or not isinstance(entries, list)
                or not 1 <= len(entries) <= MAX_SERIES_SEGMENTS):
            raise ValueError("invalid series manifest")
        previous = None
        filenames = set()
        for sequence, entry in enumerate(entries, 1):
            filename, digest = entry["file"], entry["sha256"]
            if (set(entry) != {"sequence", "file", "sha256", "previous_sha256"}
                    or type(entry["sequence"]) is not int or entry["sequence"] != sequence
                    or entry["previous_sha256"] != previous or not isinstance(digest, str)
                    or not re.fullmatch(r"[0-9a-f]{64}", digest)
                    or not isinstance(filename, str) or not filename
                    or filename in (".", "..") or "/" in filename or "\\" in filename
                    or "\0" in filename or len(filename.encode("utf-8")) > 255
                    or filename in filenames):
                raise ValueError("invalid segment sequence, link, digest or filename")
            filenames.add(filename)
            previous = digest
    except (KeyError, TypeError, ValueError, UnicodeError, RecursionError):
        raise RuntimeError("Series manifest requires consecutive, predecessor-linked segment files and SHA-256 digests") from None
    return entries


def segment_batches(file, digest, collection, definition, source_id, limits, start_offset, previous_lsn, origin):
    data = read_regular_file(file, MAX_CAPTURE_BYTES, "Series segment")
    if sha256(data).hexdigest() != digest:
        raise RuntimeError("Series segment bytes do not match the manifest SHA-256")
    yield from source_batches(data, collection, definition, source_id, limits,
                              start_offset, previous_lsn, origin)


def prepare_series(manifest, collection, definition, source_id, limits):
    segments = []
    offset, lsn, origin = 0, 0, None
    prefix = b""
    for entry in read_series_entries(manifest):
        file = manifest.parent / entry["file"]
        digest = entry["sha256"]
        before_offset, previous_lsn = offset, lsn
        for lsn, batch, origin in segment_batches(file, digest, collection, definition, source_id, limits,
                                                   before_offset, previous_lsn, origin):
            offset = integer(batch["offset"])
        prefix = sha256(prefix + bytes.fromhex(digest)).digest()
        segments.append(SeriesSegment(file, digest, prefix.hex(), before_offset + 1, offset,
                                      previous_lsn, lsn, origin))
    return segments


def series_batches(segments, collection, definition, source_id, limits, start_offset):
    for segment in segments:
        if segment.last_offset < start_offset:
            continue
        for lsn, batch, _ in segment_batches(segment.file, segment.digest, collection, definition, source_id,
                                              limits, segment.first_offset - 1, segment.previous_lsn, segment.origin):
            if integer(batch["offset"]) >= start_offset:
                yield lsn, batch


def series_position(state, binding, segments):
    if state is None:
        return 0, 0
    try:
        accepted = state["accepted_segments"]
        confirmed = integer(state["confirmed_offset"])
        lsn = state["upstream_lsn"]
        if (state["binding"] == binding and type(accepted) is int and 1 <= accepted <= len(segments)
                and state["accepted_prefix_sha256"] == segments[accepted - 1].prefix_digest
                and state["confirmed_offset"] == str(confirmed)
                and 0 <= confirmed <= segments[accepted - 1].last_offset
                and ((confirmed == 0 and lsn is None) or (confirmed > 0 and isinstance(lsn, str)))):
            return accepted, confirmed
    except (KeyError, TypeError, ValueError):
        pass
    raise RuntimeError("Replay checkpoint does not match the accepted series prefix or target")


def series_write_cut(reply, status, source_id, minimum):
    published = series_cut(reply, status, minimum)
    commit = series_u64(reply.get("commit_id"))
    replayed = reply.get("replayed_receipt")
    if (reply.get("source_id") != source_id or reply.get("outcome") != "committed"
            or type(replayed) is not bool or not 0 < commit <= published
            or (not replayed and commit <= minimum)):
        raise RuntimeError("RowVane did not confirm the expected series batch or registration")
    return published


def confirmed_series_batch(send, status, batch, minimum, retained=None):
    reply = send("POST", "/source-batches", batch)
    published = series_write_cut(reply, status, batch["source_id"], minimum)
    try:
        receipt = reply["receipt"]
        if (type(reply["partition"]) is int and reply["partition"] == batch["partition"]
                and reply["commit_id"] == receipt["commit"]
                and receipt["offset"] == batch["offset"]
                and series_u64(receipt["commit"]) >= series_u64(batch["offset"])
                and receipt["outcomes"] == ["applied"] * len(batch["events"])
                and series_u64(receipt["changed_key_count"]) <= len(batch["events"])
                and reply["replayed_receipt"] is (retained is not None)
                and (retained is None or receipt == retained)):
            return published
    except (KeyError, TypeError):
        pass
    raise RuntimeError("RowVane did not confirm the expected series batch")


def series_state(binding, segments, offset, lsn):
    return {"binding": binding, "accepted_segments": len(segments),
            "accepted_prefix_sha256": segments[-1].prefix_digest,
            "confirmed_offset": str(offset), "upstream_lsn": str(lsn) if lsn is not None else None}


def prepare_target_series(send, manifest, table_id, source_id, collection):
    table_id, source_id, status, definition, cut = replay_target(send, table_id, source_id, check_cut=True)
    limits = status["limits"]
    segments = prepare_series(manifest, collection, definition, source_id, limits)
    binding = {"format": 2, "instance_id": status["instance_id"], "source_id": source_id,
               "table_id": table_id, "collection": collection, "origin": list(segments[0].origin),
               "schema_sha256": sha256(json.dumps(definition, sort_keys=True).encode()).hexdigest()}

    # Include JSON escaping, the trailing newline and room for the largest progress values.
    if len(json.dumps(series_state(binding, segments, MAX_U64, MAX_U64))) + 1 > MAX_CHECKPOINT_BYTES:
        raise RuntimeError("Series identity exceeds the replay checkpoint limit")
    return status, definition, cut, segments, binding


def replay_series(send, manifest, state_dir, table_id, source_id, collection):
    """Replay an append-only series without buffering more than one segment."""
    status, definition, cut, segments, binding = prepare_target_series(send, manifest, table_id, source_id, collection)
    source_id, table_id = binding["source_id"], binding["table_id"]
    limits = status["limits"]

    with locked_directory(state_dir) as descriptor:
        state = read_checkpoint(descriptor)
        accepted, confirmed = series_position(state, binding, segments)
        batches = series_batches(segments, collection, definition, source_id, limits, max(1, confirmed))
        lsn = None
        if confirmed:
            lsn, last_batch = next(batches)
            if state["upstream_lsn"] != str(lsn):
                raise RuntimeError("Replay checkpoint upstream position does not match the series")

        registered = send("POST", "/sources", {"source_id": source_id, "definition": {
            "table_id": table_id, "partitions": 1, "mode": "versioned",
        }})
        cut = series_write_cut(registered, status, source_id, cut)
        remote = send("GET", f"/sources/{source_id}/partitions/0")
        cut = series_cut(remote, status, cut)
        high_water = series_u64(remote.get("high_water"))
        retained = remote.get("latest_receipt")
        # A batch can be in doubt only if its segment was durably accepted before sending.
        previous_end = segments[accepted - 1].last_offset if accepted else 0
        if (remote.get("epoch") != "1" or type(remote.get("partition")) is not int or remote["partition"] != 0
                or remote.get("schema_version") is not None or remote.get("partition_ended") is not False
                or (high_water == 0 and retained is not None)
                or (high_water > 0 and (not isinstance(retained, dict)
                    or not series_u64(registered["commit_id"]) < series_u64(retained.get("commit")) <= cut))
                or not confirmed <= high_water <= min(confirmed + 1, previous_end)):
            raise RuntimeError("RowVane source position is inconsistent with the series checkpoint")

        if confirmed and confirmed == high_water:
            cut = confirmed_series_batch(send, status, last_batch, cut, retained)
        state = series_state(binding, segments, confirmed, lsn)
        if accepted != len(segments):
            checkpoint(state_dir, descriptor, state)

        for lsn, batch in batches:
            expected = retained if integer(batch["offset"]) == high_water else None
            cut = confirmed_series_batch(send, status, batch, cut, expected)
            state = series_state(binding, segments, batch["offset"], lsn)
            checkpoint(state_dir, descriptor, state)

    return {"source_id": source_id, "confirmed_offset": state["confirmed_offset"],
            "upstream_lsn": state["upstream_lsn"], "confirmed_segments": len(segments)}


def optional_series_checkpoint(state_dir):
    try:
        with private_directory(state_dir) as descriptor:
            return read_checkpoint(descriptor)
    except FileNotFoundError:
        return None


def check_series(send, manifest, state_dir, table_id, source_id, collection):
    """Validate the recording and observe progress at one cut without enrolling or replaying."""
    def require_inventory(document):
        capabilities = document.get("capabilities")
        if (document.get("write_lineage") != {"kind": "original"} or not isinstance(capabilities, list)
                or not {"ordered_sources", "source_inventory"}.issubset(capabilities)):
            raise RuntimeError("Series checks require source inventory and the original write authority")

    state = optional_series_checkpoint(state_dir)
    status, definition, cut, segments, binding = prepare_target_series(send, manifest, table_id, source_id, collection)
    require_inventory(status)
    source_id, table_id = binding["source_id"], binding["table_id"]
    if cut != series_u64(status["published_commit"]):
        raise RuntimeError("The RowVane target changed while checking the series; retry the check")
    accepted, confirmed = series_position(state, binding, segments)
    batches = series_batches(segments, collection, definition, source_id, status["limits"], max(1, confirmed))
    last_batch = None
    if confirmed:
        lsn, last_batch = next(batches)
        if state["upstream_lsn"] != str(lsn):
            raise RuntimeError("Replay checkpoint upstream position does not match the series")

    def read_at_cut(path):
        reply = send("GET", path)
        if series_cut(reply, status, cut) != cut:
            raise RuntimeError("The RowVane target changed while checking the series; retry the check")
        return reply

    inventory = read_at_cut("/sources")
    sources = inventory.get("sources")
    if (inventory.get("lineage") != status.get("write_lineage") or not isinstance(sources, list)
            or any(not isinstance(source, dict) for source in sources)):
        raise RuntimeError("RowVane source inventory does not match the observed workspace")
    related = [source for source in sources
               if source["source_id"] == source_id or source["table_id"] == table_id]
    high_water, receipt_matches = None, None
    if related:
        expected = {"source_id": source_id, "table_id": table_id, "mode": "versioned", "retention": "keep_rows",
                    "schema_version": "1", "epoch": "1"}
        if (len(related) != 1 or any(related[0].get(key) != value for key, value in expected.items())
                or len(related[0]["partitions"]) != 1):
            raise RuntimeError("RowVane source registration does not match this Debezium series")
        summary = related[0]["partitions"][0]
        remote = read_at_cut(f"/sources/{source_id}/partitions/0")
        high_water = series_u64(remote.get("high_water"))
        previous_end = segments[accepted - 1].last_offset if accepted else 0
        receipt = remote.get("latest_receipt")
        if (remote.get("epoch") != "1" or type(remote.get("partition")) is not int or remote["partition"] != 0
                or remote.get("schema_version") is not None or remote.get("partition_ended") is not False
                or any(summary.get(key) != remote.get(key) for key in ("partition", "high_water", "partition_ended"))
                or not confirmed <= high_water <= min(confirmed + 1, previous_end)
                or (high_water == 0 and (receipt is not None or remote.get("latest_request_sha256") is not None))):
            raise RuntimeError("RowVane source position is inconsistent with the series checkpoint")
        if high_water:
            batch = last_batch if high_water == confirmed else next(batches)[1]
            canonical = json.dumps(batch, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
            digest = sha256(canonical).hexdigest()
            if (not isinstance(receipt, dict) or remote.get("latest_request_sha256") != digest
                    or receipt.get("offset") != str(high_water)
                    or receipt.get("outcomes") != ["applied"] * len(batch["events"])
                    or not high_water <= series_u64(receipt.get("commit")) <= cut
                    or series_u64(receipt.get("changed_key_count")) > len(batch["events"])):
                raise RuntimeError("Retained RowVane receipt does not match the series batch")
            receipt_matches = True
    elif state is not None:
        raise RuntimeError("Replay checkpoint has no matching RowVane source")

    latest = read_at_cut("/status")
    require_inventory(latest)
    if (latest.get("lifecycle") != "ready" or latest.get("authority_epoch") is not None
            or latest.get("limits") != status["limits"]
            or optional_series_checkpoint(state_dir) != state):
        raise RuntimeError("The RowVane target or checkpoint changed while checking the series; retry the check")

    return {"source_id": source_id, "table_id": table_id,
            "recording": {"valid": True, "segments": len(segments), "transactions": str(segments[-1].last_offset),
                          "ending_lsn": str(segments[-1].last_lsn)},
            "progress": {"instance_id": status["instance_id"], "run_id": status["run_id"], "published_commit": str(cut),
                         "source_state": "registered" if related else "unregistered", "accepted_segments": accepted,
                         "local_confirmed_offset": str(confirmed) if state is not None else None,
                         "local_confirmed_lsn": state["upstream_lsn"] if state is not None else None,
                         "remote_offset": str(high_water) if related else None,
                         "remote_receipt_matches_recording": receipt_matches}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-dir", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, required=True, help="Existing private replay state directory")
    recording = parser.add_mutually_exclusive_group(required=True)
    recording.add_argument("--capture", type=Path, help="Immutable NDJSON of complete transactions")
    recording.add_argument("--series-manifest", type=Path, help="Append-only JSON manifest of immutable NDJSON segments")
    parser.add_argument("--check-only", action="store_true", help="Check a series and observe progress without writing")
    parser.add_argument("--table-id", required=True, help="Target RowVane table UUID")
    parser.add_argument("--source-id", required=True, help="Stable UUID for this exclusive writer")
    parser.add_argument("--collection", required=True, help="Debezium collection name such as public.orders")
    options = parser.parse_args()
    if options.check_only and options.series_manifest is None:
        parser.error("--check-only requires --series-manifest")
    session_path = options.runtime_dir / "session.json"
    session = (json.loads(read_regular_file(session_path, MAX_CHECKPOINT_BYTES, "Runtime session")) if options.check_only
               else json.loads(session_path.read_text(encoding="utf-8")))

    def send(method, path, payload=None):
        if options.check_only and method != "GET":
            raise RuntimeError("The series check only permits read requests")
        status, document = request(session, method, path, payload,
                                   max_bytes=MAX_CHECK_RESPONSE_BYTES if options.check_only else None)
        if status != 200:
            code = document.get("error", {}).get("code", "UNKNOWN_ERROR")
            raise RuntimeError(f"{method} {path} returned {status} ({code})")
        return document

    execute = check_series if options.check_only else replay_series if options.series_manifest is not None else replay
    capture = options.series_manifest if options.series_manifest is not None else options.capture
    print(json.dumps(execute(send, capture, options.state_dir, options.table_id,
                             options.source_id, options.collection), indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError) as error:
        sys.exit(str(error))
