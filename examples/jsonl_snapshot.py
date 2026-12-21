#!/usr/bin/env python3
"""Convert a local named-row JSON Lines export into a reviewed CSV snapshot."""

import argparse
from contextlib import contextmanager
import ctypes
from datetime import datetime
import errno
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
import stat
import sys
from uuid import uuid4
import zlib


MAX_SCHEMA_BYTES = 64 * 1024
MAX_INPUT_BYTES = 16 * 1024 * 1024
MAX_EXPANDED_BYTES = 64 * 1024 * 1024
MAX_LINE_BYTES = 1024 * 1024
MAX_CSV_BYTES = 16 * 1024 * 1024
MAX_ROWS = 100_000
MAX_TEXT_BYTES = 16_384


class SnapshotError(ValueError):
    pass


class JsonNumber(str):
    """Retain the exact JSON numeric token without using Python floats."""


def unique_fields(pairs):
    result = {}
    for field, value in pairs:
        if field in result:
            raise SnapshotError("duplicate JSON field")
        result[field] = value
    return result


def invalid_number(_):
    raise SnapshotError("non-finite JSON number")


class BoundedInput(io.RawIOBase):
    def __init__(self, source, limit):
        self.source = source
        self.remaining = limit

    def readable(self):
        return True

    def readinto(self, buffer):
        # Count the actual bytes, including any bytes appended after opening.
        count = self.source.readinto(memoryview(buffer)[:self.remaining + 1])
        self.remaining -= count
        if self.remaining < 0:
            raise SnapshotError("input exceeds its byte limit")
        return count


class GzipMembers(io.RawIOBase):
    """Stream complete gzip members, validating header flags and both CRCs via zlib."""

    def __init__(self, source):
        self.source = source
        self.decoder = None
        self.pending = b""
        self.complete_member = False

    def readable(self):
        return True

    def readinto(self, buffer):
        if not buffer:
            return 0
        while True:
            if self.decoder is None:
                if not self.pending:
                    self.pending = self.source.read(64 * 1024)
                if not self.pending:
                    if self.complete_member:
                        return 0
                    raise SnapshotError("gzip contains no complete member")
                self.decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
            # Respect the caller's output size even for highly compressible chunks.
            output = self.decoder.decompress(self.pending, len(buffer))
            if self.decoder.eof:
                self.pending = self.decoder.unused_data
                self.decoder = None
                self.complete_member = True
            else:
                self.pending = self.decoder.unconsumed_tail
            if output:
                buffer[:len(output)] = output
                return len(output)
            if self.decoder is not None and not self.pending:
                self.pending = self.source.read(64 * 1024)
                if not self.pending:
                    raise SnapshotError("gzip member did not complete")


@contextmanager
def open_input(path, limit):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb", buffering=0) as source:
        metadata = os.fstat(source.fileno())
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > limit:
            raise SnapshotError("choose a regular local file within its byte limit")
        with io.BufferedReader(BoundedInput(source, limit)) as bounded:
            yield bounded


def identifier(value):
    return type(value) is str and bool(value) and "\x00" not in value and len(value.encode("utf-8")) <= MAX_TEXT_BYTES


def decimal_shape(kind):
    match = re.fullmatch(r"decimal\(([1-9][0-9]?),([0-9])\)", kind)
    if match:
        precision, scale = map(int, match.groups())
        if scale <= precision <= 28:
            return precision, scale
    return None


def reviewed_schema(path):
    error = SnapshotError("choose a valid reviewed CSV snapshot schema")
    with open_input(path, MAX_SCHEMA_BYTES) as source:
        raw = source.read()
    try:
        schema = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_fields,
                            parse_int=JsonNumber, parse_float=JsonNumber, parse_constant=invalid_number)
        if (not isinstance(schema, dict) or set(schema) != {"name", "primary_key", "columns"}
                or not identifier(schema["name"]) or not identifier(schema["primary_key"])
                or not isinstance(schema["columns"], list)):
            raise error
        columns = {}
        for column in schema["columns"]:
            if (not isinstance(column, dict) or set(column) != {"name", "type", "nullable"}
                    or not identifier(column["name"]) or column["name"] in columns
                    or type(column["nullable"]) is not bool or type(column["type"]) is not str):
                raise error
            kind = column["type"]
            if kind not in ("int64", "text", "bool", "timestamp_utc") and decimal_shape(kind) is None:
                raise error
            columns[column["name"]] = column
        key = columns.get(schema["primary_key"])
        if key is None or key["nullable"] or key["type"] not in ("int64", "text"):
            raise error
    except (UnicodeError, ValueError, RecursionError):
        raise error from None
    return raw, schema, columns


def int64_token(value):
    return (type(value) is JsonNumber and len(value) <= 20
            and re.fullmatch(r"0|-?[1-9][0-9]*", value) is not None
            and -(1 << 63) <= int(value) < 1 << 63)


def decimal_token(value, precision, scale):
    if type(value) is not JsonNumber or len(value) > precision + 3:
        return False
    whole, point, fraction = value.removeprefix("-").partition(".")
    digits = whole + fraction
    significant = digits.lstrip("0")
    return (bool(whole) and (len(whole) == 1 or not whole.startswith("0"))
            and bool(point) == (scale > 0) and len(fraction) == scale
            and re.fullmatch(r"[0-9]+", digits) is not None and len(significant) <= precision
            and (bool(significant) or not value.startswith("-")))


def timestamp_text(value):
    if type(value) is not str:
        return False
    match = re.fullmatch(r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.[0-9]{1,6})?"
                         r"(Z|[+-][0-9]{2}:[0-9]{2})", value)
    if not match:
        return False
    try:
        datetime(*map(int, match.groups()[:6]))
    except ValueError:
        return False
    zone = match.group(7)
    return zone == "Z" or (zone != "-00:00" and int(zone[1:3]) < 24 and int(zone[4:]) < 60)


def encode_cell(value, column):
    kind = column["type"]
    if value is None and column["nullable"]:
        return "null"
    if kind == "text" and type(value) is str and len(value.encode("utf-8")) <= MAX_TEXT_BYTES:
        return quote(value)
    if kind == "bool" and type(value) is bool:
        return quote("true" if value else "false")
    if ((kind in ("int64", "timestamp_utc") and int64_token(value))
            or (kind == "timestamp_utc" and timestamp_text(value))
            or (kind.startswith("decimal(") and decimal_token(value, *decimal_shape(kind)))):
        return quote(value)
    raise SnapshotError("cell differs from its reviewed type or NULL rule")


def quote(value):
    return '"' + value.replace('"', '""') + '"'


def csv_record(values):
    return (",".join(values) + "\n").encode("utf-8")


@contextmanager
def jsonl_input(path):
    with open_input(path, MAX_INPUT_BYTES) as source:
        if path.suffix.lower() == ".gz":
            with io.BufferedReader(GzipMembers(source)) as expanded:
                yield expanded
        else:
            yield source


def write_snapshot(source, destination, columns, key):
    digest = sha256()
    csv_bytes = 0

    def emit(record, limit):
        nonlocal csv_bytes
        if len(record) > limit or csv_bytes + len(record) > MAX_CSV_BYTES:
            raise SnapshotError("snapshot exceeds the CSV byte limit")
        destination.write(record)
        digest.update(record)
        csv_bytes += len(record)

    emit(csv_record(quote(name) for name in columns), MAX_SCHEMA_BYTES)
    seen = set()
    expanded = 0
    with jsonl_input(source) as stream:
        while True:
            # Read only one bounded physical line, even from a compressed stream.
            line = stream.readline(min(MAX_LINE_BYTES, MAX_EXPANDED_BYTES - expanded) + 1)
            if not line:
                break
            expanded += len(line)
            if expanded > MAX_EXPANDED_BYTES or len(line) > MAX_LINE_BYTES or len(seen) >= MAX_ROWS:
                raise SnapshotError("snapshot exceeds its expanded, line or row limit")
            try:
                row = json.loads(line.decode("utf-8"), object_pairs_hook=unique_fields,
                                 parse_int=JsonNumber, parse_float=JsonNumber, parse_constant=invalid_number)
                if not isinstance(row, dict) or row.keys() != columns.keys():
                    raise SnapshotError("row fields differ from the reviewed schema")
                record = csv_record(encode_cell(row[name], column) for name, column in columns.items())
                if row[key] in seen:
                    raise SnapshotError("duplicate snapshot key")
                seen.add(row[key])
            except (UnicodeError, ValueError, RecursionError):
                # Never include a source value, field name or parser excerpt in errors.
                raise SnapshotError(f"invalid JSON Lines row {len(seen) + 1}") from None
            emit(record, MAX_LINE_BYTES)
    return {"rows": str(len(seen)), "csv_bytes": str(csv_bytes), "csv_sha256": digest.hexdigest()}


def publish_directory(parent, temporary, destination):
    # Publish the two files together, refusing even an empty destination created concurrently.
    system = ctypes.CDLL(None, use_errno=True)
    if sys.platform == "darwin":
        rename, exclusive = getattr(system, "renameatx_np", None), 0x00000004  # RENAME_EXCL
    elif sys.platform.startswith("linux"):
        rename, exclusive = getattr(system, "renameat2", None), 1  # RENAME_NOREPLACE
    else:
        rename = None
    if rename is None:
        raise SnapshotError("atomic snapshot directory publication is unavailable on this platform")
    rename.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
    rename.restype = ctypes.c_int
    if rename(parent, os.fsencode(temporary), parent, os.fsencode(destination), exclusive) != 0:
        raise SnapshotError("could not publish the snapshot at a new destination")


def check_private_output(descriptor, mode):
    metadata = os.fstat(descriptor)
    if metadata.st_uid != os.geteuid() or stat.S_IMODE(metadata.st_mode) != mode:
        raise SnapshotError("snapshot output paths need owner-only permissions")
    if sys.platform == "darwin":
        system = ctypes.CDLL(None, use_errno=True)
        system.acl_get_fd_np.argtypes = (ctypes.c_int, ctypes.c_int)
        system.acl_get_fd_np.restype = ctypes.c_void_p
        system.acl_free.argtypes = (ctypes.c_void_p,)
        # Darwin extended ACLs can grant access in addition to the POSIX mode.
        acl = system.acl_get_fd_np(descriptor, 0x00000100)  # ACL_TYPE_EXTENDED
        if acl:
            system.acl_free(acl)
            raise SnapshotError("private snapshot output paths must have no extended ACL")
        if ctypes.get_errno() != errno.ENOENT:
            raise SnapshotError("could not verify that private snapshot paths have no extended ACL")


@contextmanager
def private_file(directory, name):
    descriptor = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
    with os.fdopen(descriptor, "wb") as stream:
        os.fchmod(stream.fileno(), 0o600)
        check_private_output(stream.fileno(), 0o600)
        yield stream
        stream.flush()
        os.fsync(stream.fileno())


def convert_snapshot(schema_path, source, output):
    schema_bytes, schema, columns = reviewed_schema(schema_path)
    if not output.name or output.name in (".", ".."):
        raise SnapshotError("choose a new snapshot output directory")
    parent = os.open(output.parent, os.O_RDONLY | os.O_DIRECTORY)
    temporary = f".rowvane-jsonl-{uuid4().hex}.partial"
    try:
        try:
            os.stat(output.name, dir_fd=parent, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise SnapshotError("choose a new snapshot output directory")
        os.mkdir(temporary, 0o700, dir_fd=parent)
        published = False
        try:
            stage = os.open(temporary, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            try:
                os.fchmod(stage, 0o700)
                check_private_output(stage, 0o700)
                with private_file(stage, "snapshot.csv") as csv:
                    summary = write_snapshot(source, csv, columns, schema["primary_key"])
                with private_file(stage, "schema.json") as reviewed:
                    reviewed.write(schema_bytes)
                os.fsync(stage)
                publish_directory(parent, temporary, output.name)
                published = True
            finally:
                if not published:
                    for name in ("snapshot.csv", "schema.json"):
                        try:
                            os.unlink(name, dir_fd=stage)
                        except FileNotFoundError:
                            pass
                os.close(stage)
        finally:
            if not published:
                os.rmdir(temporary, dir_fd=parent)
        os.fsync(parent)
    finally:
        os.close(parent)
    return {"kind": "rowvane-jsonl-snapshot-v1", **summary, "schema_sha256": sha256(schema_bytes).hexdigest()}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema", type=Path, required=True, help="reviewed CSV snapshot schema JSON")
    parser.add_argument("--input", type=Path, required=True, help="local JSON Lines or .jsonl.gz file")
    parser.add_argument("--output", type=Path, required=True, help="new directory for snapshot.csv and schema.json")
    args = parser.parse_args(argv)
    try:
        summary = convert_snapshot(args.schema, args.input, args.output)
    except SnapshotError as error:
        print(f"JSON Lines snapshot refused. {error}.", file=sys.stderr)
        return 1
    except (OSError, EOFError, zlib.error):
        print("JSON Lines snapshot refused. Check the files, gzip integrity and output permissions.", file=sys.stderr)
        return 1
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
