"""Follow a live PostgreSQL outbox or extract a reviewed SELECT-only snapshot."""

import argparse
import csv
from contextlib import contextmanager
import errno
from hashlib import sha256
import http.client
import io
import json
import os
import re
import selectors
import signal
import stat
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from uuid import UUID, uuid4

from revenue_integration import open_response, request


ORDERS_COLUMNS = (("id", "int64", False), ("customer_id", "int64", False), ("amount_minor", "int64", True))
MAX_CAPTURE_TEXT_CHARS = 32
MAX_CAPTURE_TEXT_BYTES = 12 * MAX_CAPTURE_TEXT_CHARS
UUID_TEXT_BYTES = 36
UUID_TEXT = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
DEFAULT_OUTBOX_SCHEMA = "rowvane_orders"
MAX_REQUIREMENT_FEEDS = 8
MAX_FEED_DOCUMENT_BYTES = 1_048_576
MAX_AUDIT_ROWS = 1_000
MAX_AUDIT_ROW_BYTES = 512 * 1024
MAX_AUDIT_RECEIPT_BYTES = 1_048_576
MAX_AUDIT_GROUP_EVIDENCE_BYTES = 4 * 1_048_576
MAX_AUDIT_ROWVANE_BYTES = 2 * 1_048_576
MAX_AUDIT_KEY_BYTES = 4096
MAX_AUDIT_RANGES = 64
MAX_AUDIT_WAIT_SECONDS = 600
MAX_EXTRACT_ROWS = 100_000
MAX_EXTRACT_BYTES = 16 * 1024 * 1024
MAX_EXTRACT_COPY_BYTES = 64 * 1024 * 1024
MAX_EXTRACT_CELL_BYTES = 16 * 1024
AUDIT_TIMEOUT_MESSAGE = "The mapped audit did not reach a checked delivery cut before the deadline"


class OutboxCutMoved(RuntimeError):
    pass


class OutboxCursorAdvanced(RuntimeError):
    pass


class AuditPageBytesExceeded(RuntimeError):
    pass


def schema_identifier(name):
    if re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", name) is None:
        raise ValueError("outbox schema must be a lowercase PostgreSQL identifier of at most 63 bytes")
    return name if name == DEFAULT_OUTBOX_SCHEMA else f'"{name}"'


def pin_mapped_projection(schema):
    return f"DO $check$ BEGIN PERFORM {schema}.checked_projection(); END $check$;"


def psql_environment():
    environment = dict(os.environ)
    options = environment.get("PGOPTIONS", "")
    environment["PGOPTIONS"] = f"{options} -c search_path=pg_catalog,pg_temp -c client_encoding=UTF8".strip()
    environment["PGCLIENTENCODING"] = "UTF8"
    environment.setdefault("PGCONNECT_TIMEOUT", "5")
    return environment


def postgres_query(psql, statement, *, audit=False, timeout=30):
    command = [psql, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1"]
    command.extend(["--file=-"] if audit else ["--command", statement])
    try:
        result = subprocess.run(command, input=statement if audit else None, capture_output=True,
                                encoding="utf-8", timeout=timeout, env=psql_environment())
    except FileNotFoundError:
        raise RuntimeError("PostgreSQL client psql was not found") from None
    except subprocess.TimeoutExpired:
        if audit:
            raise TimeoutError("The PostgreSQL audit read reached its deadline") from None
        raise RuntimeError("PostgreSQL outbox query did not finish within 30 seconds") from None
    except UnicodeError:
        raise RuntimeError("PostgreSQL returned invalid UTF-8 in the outbox result") from None
    if result.returncode:
        raise RuntimeError("PostgreSQL outbox query failed. Check the connection, privileges and installed schema.")
    try:
        return json.loads(result.stdout)
    except ValueError:
        raise RuntimeError("PostgreSQL returned an invalid or missing outbox record") from None


def read_outbox(pg, *, inspection=False, mapped=False, outbox_schema=DEFAULT_OUTBOX_SCHEMA):
    schema = schema_identifier(outbox_schema)
    statement = outbox_select(schema, inspection=inspection, mapped=mapped)
    if inspection:
        # Take the outbox snapshot after acquiring the mapped table's DDL lock.
        pin = pin_mapped_projection(schema) if mapped else ""
        statement = f"BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY; {pin} {statement}; COMMIT;"
    return pg(statement)


def outbox_select(schema, *, inspection, mapped, audit=False):
    fields = ""
    consumer = f"CROSS JOIN {schema}.consumer c"
    if inspection:
        fields += f"'mapped', to_regclass('{schema}.capture_mapping') IS NOT NULL,"
        if mapped:
            fields += f"'projection', {schema}.checked_projection(),"
        consumer = f"LEFT JOIN {schema}.consumer c ON c.singleton"

    def evidence(position):
        selected = f"SELECT id, image FROM {schema}.change_log WHERE position = {position} ORDER BY id LIMIT 1001"
        if audit:
            return f"""WITH evidence AS MATERIALIZED ({selected}), measured AS (
                SELECT coalesce(sum(octet_length(convert_to(to_jsonb(evidence)::text, 'UTF8')) + 2), 0) AS bytes
                FROM evidence
            )
                SELECT CASE WHEN bytes <= {MAX_AUDIT_RECEIPT_BYTES}
                    THEN (SELECT jsonb_agg(to_jsonb(evidence) ORDER BY id) FROM evidence)
                    ELSE '"limit_exceeded"'::jsonb END FROM measured"""
        return f"SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM ({selected}) r"

    return f"""
        SELECT jsonb_build_object(
            {fields}
            'feed_id', f.feed_id, 'position', f.position, 'cursor', to_jsonb(c),
            'previous', ({evidence("c.confirmed_position")}),
            'next', ({evidence("c.confirmed_position + 1")})
        ) FROM {schema}.feed f {consumer}
    """


def read_named_feeds(pg, feeds, *, positions):
    schemas = [schema_identifier(name) for name, _ in feeds]
    # Pin every projection before reading all selected feeds in one statement.
    pins = " ".join(pin_mapped_projection(schema) for schema in sorted(schemas))
    if positions:
        reads = ", ".join(f"({outbox_select(schema, inspection=True, mapped=True)})" for schema in schemas)
    else:
        reads = ", ".join(f"(SELECT jsonb_build_object('feed_id', feed_id, 'projection', {schema}.checked_projection()) "
                          f"FROM {schema}.feed)" for schema in schemas)
    snapshots = pg(f"BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY; {pins} "
                   f"SELECT jsonb_build_array({reads}); COMMIT;")
    if (not isinstance(snapshots, list) or len(snapshots) != len(schemas)
            or any(not isinstance(outbox, dict) for outbox in snapshots)):
        raise RuntimeError("PostgreSQL did not return an outbox record for every selected feed")
    return snapshots


def feed_identities(outboxes):
    ids = [outbox.get("feed_id") for outbox in outboxes]
    if any(not canonical_uuid4(feed) for feed in ids):
        raise RuntimeError("PostgreSQL returned an invalid named feed ID")
    if len(set(ids)) != len(ids):
        raise RuntimeError("Selected outbox schemas share the same PostgreSQL feed ID")
    return ids


def batch(source_id, position, offset, changes, limits, columns=ORDERS_COLUMNS):
    max_events = 1000 if limits is None else min(1000, int(limits["max_batch_ops"]))
    if not changes or len(changes) > max_events:
        raise RuntimeError("PostgreSQL outbox position is missing or exceeds the supported transaction size")

    def scalar(value, kind):
        if kind == "bool":
            if value is not None and type(value) is not bool:
                raise RuntimeError("PostgreSQL outbox row contains an invalid BOOLEAN")
            return {"type": "bool", "value": value}
        if kind.startswith("decimal("):
            shape = decimal_type(kind)
            if shape is None or (value is not None and not decimal_text(value, *shape)):
                raise RuntimeError("PostgreSQL outbox row contains an invalid fixed-scale NUMERIC")
            return {"type": kind, "value": value}
        if kind == "text":
            if value is not None and (type(value) is not str or "\0" in value):
                raise RuntimeError("PostgreSQL outbox row contains an invalid VARCHAR")
            return {"type": "text", "value": value}
        if kind == "uuid":
            if value is not None and (type(value) is not str or UUID_TEXT.fullmatch(value) is None):
                raise RuntimeError("PostgreSQL outbox row contains an invalid UUID")
            return {"type": "text", "value": value}
        if value is not None and (type(value) is not int or not -(1 << 63) <= value < (1 << 63)):
            sql_type = "TIMESTAMPTZ" if kind == "timestamp_utc" else "BIGINT"
            raise RuntimeError(f"PostgreSQL outbox row contains an invalid {sql_type}")
        return {"type": kind, "value": str(value) if value is not None else None}

    names = {name for name, _, _ in columns}
    primary, key_type, _ = columns[0]
    events = []
    for record in changes:
        row, key = record["image"], record["id"]
        if key is None:
            raise RuntimeError("PostgreSQL outbox row has an empty primary key")
        key_cell = scalar(key, key_type)
        if row is None:
            if key_type == "text" and len(key) > MAX_CAPTURE_TEXT_CHARS:
                raise RuntimeError("PostgreSQL outbox key exceeds the mapped VARCHAR character limit")
            change = {"op": "delete", "key": key_cell}
        else:
            if (set(row) != names or row[primary] != key
                    or any(row[name] is None and not nullable for name, _, nullable in columns)):
                raise RuntimeError("PostgreSQL outbox row does not match the configured projection")
            values = [scalar(row[name], kind) for name, kind, _ in columns]
            text_width = sum(len(row[name]) for name, kind, _ in columns if kind == "text" and row[name] is not None)
            if text_width > MAX_CAPTURE_TEXT_CHARS:
                raise RuntimeError("PostgreSQL outbox row exceeds the mapped VARCHAR character limit")
            uuid_count = sum(kind == "uuid" and row[name] is not None for name, kind, _ in columns)
            if 12 * text_width + UUID_TEXT_BYTES * uuid_count > MAX_CAPTURE_TEXT_BYTES:
                raise RuntimeError("PostgreSQL outbox row exceeds the combined UUID and VARCHAR wire budget")
            change = {"op": "upsert", "row": values}
        events.append({"revision": str(position), "change": change})

    payload = {"source_id": source_id, "epoch": "1", "partition": 0, "offset": str(offset), "events": events}
    if limits is not None and len(json.dumps(payload)) > limits["request_bytes"]:
        raise RuntimeError("PostgreSQL outbox transaction exceeds the daemon request limit")
    return payload


def cursor_position(outbox, source_id, instance_id, table_id):
    cursor = outbox["cursor"]
    position, published, offset = cursor["confirmed_position"], outbox["position"], cursor["rowvane_offset"]
    if (outbox["feed_id"] != source_id or cursor["feed_id"] != source_id
            or cursor["instance_id"] != instance_id or cursor["table_id"] != table_id
            or not 0 <= position <= published or position != offset):
        raise RuntimeError("PostgreSQL outbox cursor does not match this feed, workspace or position")
    return position, offset


def mapped_columns(pg):
    return projection_columns(pg("""
        BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY;
        SELECT rowvane_orders.checked_projection();
        COMMIT;
    """))


def canonical_uuid4(value):
    return isinstance(value, str) and UUID_TEXT.fullmatch(value) is not None and UUID(value).version == 4


def check_catalog_target(table_id, table_name):
    if not canonical_uuid4(table_id):
        raise ValueError("table ID must be a canonical lowercase UUIDv4")
    if (not isinstance(table_name, str) or not table_name or "\0" in table_name
            or len(table_name.encode("utf-8")) > 16_384):
        raise ValueError("table name must contain 1 through 16384 UTF-8 bytes without NUL")


def table_entry(table_id, table_name, projection):
    columns = [{"column_id": str(uuid4()), "name": name, "type": rowvane_type(kind), "nullable": nullable}
               for name, kind, nullable in projection]
    return {"table_id": table_id, "definition": {
        "name": table_name, "primary_key_column_id": columns[0]["column_id"], "columns": columns,
    }}


def source_entry(source_id, table_id):
    return {"source_id": source_id, "definition": {
        "table_id": table_id, "mode": "versioned", "partitions": 1, "retention": "keep_rows",
    }}


def prepare_catalog(pg, table_id, table_name, *, outbox_schema=DEFAULT_OUTBOX_SCHEMA):
    check_catalog_target(table_id, table_name)
    schema = schema_identifier(outbox_schema)
    sources = []
    if outbox_schema == DEFAULT_OUTBOX_SCHEMA:
        projection = mapped_columns(pg)
    else:
        outbox = pg(f"""
            BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY;
            {pin_mapped_projection(schema)}
            SELECT jsonb_build_object('feed_id', feed_id, 'projection', {schema}.checked_projection())
            FROM {schema}.feed;
            COMMIT;
        """)
        projection = projection_columns(outbox["projection"])
        sources.append(source_entry(str(UUID(outbox["feed_id"])), table_id))
    manifest = {"format_version": "1", "tables": [table_entry(table_id, table_name, projection)], "views": []}
    if sources:
        manifest.update(format_version="2", sources=sources)
    return manifest


def unique_json_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("an object repeats a JSON field")
    return fields


def read_feed_plan(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as plan:
        if not stat.S_ISREG(os.fstat(plan.fileno()).st_mode):
            raise ValueError("the feed plan must be a regular file")
        contents = plan.read(MAX_FEED_DOCUMENT_BYTES + 1)
    if len(contents) > MAX_FEED_DOCUMENT_BYTES:
        raise ValueError("the feed plan exceeds 1 MiB")
    try:
        document = json.loads(contents.decode("utf-8"), object_pairs_hook=unique_json_fields)
    except (json.JSONDecodeError, UnicodeDecodeError, RecursionError):
        raise ValueError("provide a UTF-8 JSON named feed plan") from None
    if (not isinstance(document, dict) or set(document) != {"format_version", "feeds"}
            or document["format_version"] != "1" or not isinstance(document["feeds"], list)):
        raise ValueError("the feed plan must have format_version 1 and a feeds array")
    targets = document["feeds"]
    if not 1 <= len(targets) <= MAX_REQUIREMENT_FEEDS:
        raise ValueError(f"select between 1 and {MAX_REQUIREMENT_FEEDS} named feeds")
    for target in targets:
        if not isinstance(target, dict) or set(target) != {"schema", "table_id", "table_name"}:
            raise ValueError("each feed needs schema, table_id and table_name")
        name = target["schema"]
        if not isinstance(name, str) or name == DEFAULT_OUTBOX_SCHEMA:
            raise ValueError("each feed needs a named PostgreSQL outbox schema")
        schema_identifier(name)
        check_catalog_target(target["table_id"], target["table_name"])
    check_requirements_selection([(target["schema"], target["table_id"]) for target in targets])
    if len({target["table_name"] for target in targets}) != len(targets):
        raise ValueError("choose a distinct RowVane table name for each feed")
    return targets


def prepare_catalog_group(pg, targets):
    feeds = [(target["schema"], target["table_id"]) for target in targets]
    outboxes = read_named_feeds(pg, feeds, positions=False)
    ids = feed_identities(outboxes)
    tables = [table_entry(target["table_id"], target["table_name"], projection_columns(outbox.get("projection")))
              for target, outbox in zip(targets, outboxes)]
    sources = [source_entry(source_id, target["table_id"]) for source_id, target in zip(ids, targets)]
    return {"format_version": "2", "tables": tables, "sources": sources, "views": []}


def decimal_type(kind):
    if not isinstance(kind, str):
        return None
    match = re.fullmatch(r"decimal\(([1-9][0-9]?),([0-9])\)", kind)
    if match is None:
        return None
    precision, scale = map(int, match.groups())
    return (precision, scale) if scale <= precision <= 28 else None


def decimal_text(value, precision, scale):
    if not isinstance(value, str) or len(value) > precision + 3:
        return False
    whole, point, fraction = value.removeprefix("-").partition(".")
    digits = whole + fraction
    significant = digits.lstrip("0")
    return (bool(whole) and (len(whole) == 1 or not whole.startswith("0"))
            and bool(point) == (scale > 0) and len(fraction) == scale
            and digits.isascii() and digits.isdecimal() and len(significant) <= precision
            and (bool(significant) or not value.startswith("-")))


def projection_columns(projection):
    if not isinstance(projection, list) or not 1 <= len(projection) <= 8:
        raise RuntimeError("PostgreSQL returned an invalid capture projection")
    fields = {"name", "type", "nullable"}
    if any(not isinstance(column, dict)
           or (set(column) != fields and (set(column) != fields | {"encoding"}
                                         or column["encoding"] != "uuid" or column["type"] != "text"))
           or not isinstance(column["name"], str) or not column["name"]
           or (column["type"] not in ("int64", "bool", "timestamp_utc", "text") and decimal_type(column["type"]) is None)
           or type(column["nullable"]) is not bool for column in projection):
        raise RuntimeError("PostgreSQL returned an invalid capture projection")
    if (projection[0]["type"] not in ("int64", "text") or projection[0]["nullable"]
            or len({column["name"] for column in projection}) != len(projection)):
        raise RuntimeError("PostgreSQL capture requires an integer or bounded VARCHAR primary key first and unique column names")
    return tuple((column["name"], column.get("encoding", column["type"]), column["nullable"]) for column in projection)


def rowvane_type(kind):
    return "text" if kind == "uuid" else kind


def check_table_projection(catalog, table_id, expected, mapped):
    definition = next((entry["definition"] for entry in catalog["operations"]
                       if entry["operation"] == "create_table" and entry["catalog_id"] == table_id), {})
    columns = tuple((column["name"], column["type"], column["nullable"]) for column in definition.get("columns", []))
    wire_columns = tuple((name, rowvane_type(kind), nullable) for name, kind, nullable in expected)
    if (columns != wire_columns or definition["primary_key_column_id"] != definition["columns"][0]["column_id"]
            or any(item["table_id"] == table_id for item in catalog["tables"])):
        if mapped:
            raise RuntimeError("Choose the original RowVane table matching the ordered PostgreSQL capture projection")
        raise RuntimeError("Choose the original RowVane orders table with id, customer_id and amount_minor")


def inspect_outbox(pg, send, table_id, *, mapped=False, outbox_schema=DEFAULT_OUTBOX_SCHEMA):
    report, _ = observe_outbox(pg, send, str(UUID(table_id)), send("GET", "/status"),
                               mapped=mapped, outbox_schema=outbox_schema)
    return report


def audit_identifier(value):
    if type(value) is not str or not value or "\0" in value or len(value) > 63:
        raise RuntimeError("The installed PostgreSQL mapping has an invalid identifier")
    return '"' + value.replace('"', '""') + '"'


def audit_pg_json(value):
    encoded = json.dumps(value, ensure_ascii=True).encode("ascii").hex()
    return f"convert_from(decode('{encoded}', 'hex'), 'UTF8')::jsonb"


def read_audit_key(path):
    def unique_fields(pairs):
        if len(dict(pairs)) != len(pairs):
            raise ValueError("an audit key repeats a JSON field")
        return dict(pairs)

    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            raise ValueError("an audit key must be a regular file")
        contents = source.read(MAX_AUDIT_KEY_BYTES + 1)
    if len(contents) > MAX_AUDIT_KEY_BYTES:
        raise ValueError("an audit key file exceeds 4 KiB")
    try:
        key = json.loads(contents.decode("utf-8"), object_pairs_hook=unique_fields)
    except (json.JSONDecodeError, UnicodeDecodeError, RecursionError):
        raise ValueError("provide a UTF-8 typed JSON audit key") from None
    if key is None:
        raise ValueError("provide a typed JSON audit key")
    checked_audit_keys(key, None)
    return key


def checked_audit_keys(after, through, kind=None):
    typed = [key for key in (after, through) if key is not None]
    if not typed:
        return
    wire = rowvane_type(kind) if kind is not None else None
    if kind is None and isinstance(typed[0], dict):
        wire = typed[0].get("type")
    try:
        valid = wire in ("int64", "text") and all(
            valid_audit_cell(key, {"type": wire, "nullable": False})
            and len(key["value"].encode("utf-8")) <= MAX_AUDIT_KEY_BYTES
            and (kind != "uuid" or UUID_TEXT.fullmatch(key["value"]) is not None) for key in typed)
    except UnicodeError:
        valid = False
    if not valid:
        raise ValueError("audit keys must match the mapped INT64 or TEXT primary key")
    convert = int if wire == "int64" else str
    if after is not None and through is not None and convert(after["value"]) > convert(through["value"]):
        raise ValueError("the audit lower key exceeds its upper key")


def checked_audit_split_points(points):
    if not isinstance(points, list) or not 1 <= len(points) < MAX_AUDIT_RANGES:
        raise ValueError(f"provide between 1 and {MAX_AUDIT_RANGES - 1} audit split points")
    previous = None
    for point in points:
        if point is None:
            raise ValueError("each audit split point must be a typed key")
        checked_audit_keys(previous, point)
        if previous == point:
            raise ValueError("audit split points must be strictly increasing")
        previous = point


def read_audit_split_points(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as plan:
        if not stat.S_ISREG(os.fstat(plan.fileno()).st_mode):
            raise ValueError("the audit split plan must be a regular file")
        contents = plan.read(MAX_FEED_DOCUMENT_BYTES + 1)
    if len(contents) > MAX_FEED_DOCUMENT_BYTES:
        raise ValueError("the audit split plan exceeds 1 MiB")
    try:
        document = json.loads(contents.decode("utf-8"), object_pairs_hook=unique_json_fields)
    except (json.JSONDecodeError, UnicodeDecodeError, RecursionError):
        raise ValueError("provide a UTF-8 JSON audit split plan") from None
    if (not isinstance(document, dict) or set(document) != {"format_version", "split_points"}
            or document["format_version"] != "1"):
        raise ValueError("the audit split plan must have format_version 1 and split_points")
    points = document["split_points"]
    checked_audit_split_points(points)
    return points


def audit_mapping_select(schema):
    return f"""SELECT CASE WHEN octet_length(convert_to(specification::text, 'UTF8')) <= 16384
                    THEN jsonb_build_object('specification', specification, 'projection', {schema}.checked_projection()) END
               FROM {schema}.capture_mapping WHERE singleton"""


def audit_sample_select(schema, mapping, max_rows, after, through):
    if (not isinstance(mapping, dict) or not isinstance(mapping.get("specification"), dict)
            or set(mapping["specification"]) != {"schema", "table", "key", "columns"}):
        raise RuntimeError("The installed PostgreSQL mapping exceeds the audit scope")
    specification = mapping["specification"]
    columns = projection_columns(mapping["projection"])
    attributes = specification["columns"]
    if (not isinstance(attributes, list) or len(attributes) != len(columns)
            or any(not isinstance(entry, dict) or set(entry) != {"source", "target"}
                   or entry["target"] != column[0] for entry, column in zip(attributes, columns))
            or specification["key"] != attributes[0]["source"]):
        raise RuntimeError("The installed PostgreSQL mapping differs from its checked projection")
    relation = audit_identifier(specification["schema"]) + "." + audit_identifier(specification["table"])
    key = "source." + audit_identifier(specification["key"])
    key_kind = columns[0][1]
    checked_audit_keys(after, through, key_kind)
    sql_key_type = {"int64": "bigint", "uuid": "uuid", "text": "text"}[key_kind]
    range_filters = " ".join(f"AND {key} {operator} ({audit_pg_json(bound)}->>'value')::{sql_key_type}"
                             for operator, bound in ((">", after), ("<=", through)) if bound is not None)
    expressions = []
    for attribute, (name, kind, _) in zip(attributes, columns):
        column = "source." + audit_identifier(attribute["source"])
        if kind == "timestamp_utc":
            column = f"{schema}.timestamp_micros({column})"
        elif kind.startswith("decimal("):
            column = f"{schema}.fixed_decimal_text({column})"
        if re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", name) is None:
            raise RuntimeError("The installed PostgreSQL mapping has an invalid target name")
        expressions.append(f"'{name}', {column}")
    projection = ", ".join(expressions)
    original_mapping = audit_pg_json(specification)
    original_projection = audit_pg_json(mapping["projection"])
    outbox = outbox_select(schema, inspection=True, mapped=True, audit=True)
    return f"""
        WITH binding AS MATERIALIZED (
            SELECT ({outbox}) AS outbox,
                specification = {original_mapping}
                  AND {schema}.checked_projection() = {original_projection} AS same_mapping
            FROM {schema}.capture_mapping WHERE singleton
        ), sample AS MATERIALIZED (
            SELECT {key} AS id, jsonb_build_object({projection}) AS image
            FROM ONLY {relation} AS source CROSS JOIN binding
            WHERE same_mapping AND outbox->'cursor'->'confirmed_position' = outbox->'position' {range_filters}
            ORDER BY {key} LIMIT {max_rows + 1}
        ), size AS (
            SELECT count(*) AS rows, coalesce(sum(octet_length(convert_to(to_jsonb(sample)::text, 'UTF8')) + 2), 0) AS bytes
            FROM sample
        )
        SELECT jsonb_build_object('outbox', outbox, 'same_mapping', same_mapping,
            'sample_rows', size.rows, 'sample_bytes', size.bytes,
            'limited', size.rows > {max_rows} OR size.bytes > {MAX_AUDIT_ROW_BYTES},
            'rows', CASE WHEN size.rows <= {max_rows} AND size.bytes <= {MAX_AUDIT_ROW_BYTES}
                         THEN coalesce((SELECT jsonb_agg(to_jsonb(sample) ORDER BY id) FROM sample), '[]'::jsonb)
                    END) FROM binding CROSS JOIN size
    """


def read_audit_rows(pg, schemas, max_rows, key_ranges):
    pins = " ".join(pin_mapped_projection(schema) for schema in sorted(schemas))
    transaction = f"BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY; SET LOCAL statement_timeout = '10s'; {pins}"
    selectors = ", ".join(f"({audit_mapping_select(schema)})" for schema in schemas)
    mappings = pg(f"{transaction} SELECT jsonb_build_array({selectors}); COMMIT;")
    if not isinstance(mappings, list) or len(mappings) != len(schemas):
        raise RuntimeError("PostgreSQL did not return a checked mapping for every audit feed")
    queries = ", ".join(f"({audit_sample_select(schema, mapping, max_rows, after, through)})"
                        for schema, mapping, (after, through) in zip(schemas, mappings, key_ranges))
    return pg(f"""
        {transaction}
        WITH collected AS MATERIALIZED (SELECT jsonb_build_array({queries}) AS samples),
        measured AS (
            SELECT sum((sample->>'sample_rows')::bigint) > {max_rows}
                OR sum((sample->>'sample_bytes')::bigint) > {MAX_AUDIT_ROW_BYTES} AS limited,
                sum(octet_length(convert_to((sample->'outbox')::text, 'UTF8')))
                  > {MAX_AUDIT_GROUP_EVIDENCE_BYTES} AS evidence_limited
            FROM collected CROSS JOIN LATERAL jsonb_array_elements(samples) AS item(sample)
        )
        SELECT CASE WHEN evidence_limited
            THEN jsonb_build_object('evidence_limited', true)
            ELSE jsonb_build_object('limited', limited, 'samples',
                CASE WHEN limited THEN (
                    SELECT jsonb_agg(sample - 'rows' ORDER BY index)
                    FROM jsonb_array_elements(samples) WITH ORDINALITY AS item(sample, index)
                ) ELSE samples END)
            END FROM collected CROSS JOIN measured;
        COMMIT;
    """)


def valid_audit_cell(cell, column):
    kind = column["type"]
    if not isinstance(cell, dict) or set(cell) != {"type", "value"} or cell["type"] != kind:
        return False
    value = cell["value"]
    if value is None:
        return column["nullable"]
    if kind == "bool":
        return type(value) is bool
    if kind == "text":
        if type(value) is not str or "\0" in value or len(value) > 16_384:
            return False
        try:
            return len(value.encode("utf-8")) <= 16_384
        except UnicodeEncodeError:
            return False
    if kind in ("int64", "timestamp_utc"):
        return (type(value) is str and len(value) <= 20 and re.fullmatch(r"0|-?[1-9][0-9]*", value)
                and -(1 << 63) <= int(value) < 1 << 63)
    return decimal_text(value, *decimal_type(kind))


def extract_projection(specification):
    if (not isinstance(specification, dict)
            or set(specification) != {"schema", "table", "table_name", "key", "columns"}):
        raise ValueError("the extract projection needs schema, table, table_name, key and columns")

    def identifier(value):
        if not isinstance(value, str) or not value or len(value.encode("utf-8")) > 63:
            raise ValueError("choose PostgreSQL identifiers of at most 63 UTF-8 bytes")
        return audit_identifier(value)

    relation = identifier(specification["schema"]) + "." + identifier(specification["table"])
    table_name = specification["table_name"]
    if not isinstance(table_name, str) or not table_name or "\0" in table_name or len(table_name.encode("utf-8")) > 16_384:
        raise ValueError("choose a valid RowVane table name")
    columns = specification["columns"]
    if not isinstance(columns, list) or not 1 <= len(columns) <= 8:
        raise ValueError("select between one and eight columns")
    for column in columns:
        if (not isinstance(column, dict) or set(column) != {"source", "target", "type", "nullable"}
                or not isinstance(column["target"], str) or re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", column["target"]) is None
                or type(column["nullable"]) is not bool or not isinstance(column["type"], str)
                or (column["type"] not in ("int64", "text", "uuid", "bool", "timestamp_utc")
                    and decimal_type(column["type"]) is None)):
            raise ValueError("each extract column needs a source, lowercase target, supported type and nullability")
        identifier(column["source"])
    if (specification["key"] != columns[0]["source"] or columns[0]["nullable"]
            or columns[0]["type"] not in ("int64", "text", "uuid")
            or len({column["source"] for column in columns}) != len(columns)
            or len({column["target"] for column in columns}) != len(columns)):
        raise ValueError("choose a distinct non-null integer, UUID or text key as the first selected column")
    return relation, columns


def read_extract_projection(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            raise ValueError("choose a regular extract projection file")
        contents = source.read(65_537)
    if len(contents) > 65_536:
        raise ValueError("the extract projection exceeds 64 KiB")
    try:
        specification = json.loads(contents.decode("utf-8"), object_pairs_hook=unique_json_fields)
    except (ValueError, RecursionError):
        raise ValueError("choose a valid UTF-8 extract projection JSON object") from None
    extract_projection(specification)
    return specification


def extract_copy_statement(specification, relation, columns):
    def literal(value):
        return f"({audit_pg_json(value)} #>> '{{}}')"

    native_types = {"int64": "smallint,integer,bigint", "text": "text,varchar", "uuid": "uuid",
                    "bool": "boolean", "timestamp_utc": "timestamptz"}
    requirements, expressions, bounds = [], [], []
    for column in columns:
        kind = column["type"]
        expression = "source." + audit_identifier(column["source"])
        if kind.startswith("decimal("):
            expected = f"a.atttypid = 'numeric'::regtype AND format_type(a.atttypid, a.atttypmod) = {literal(kind.replace('decimal', 'numeric'))}"
        else:
            types = ",".join(f"'{native}'::regtype" for native in native_types[kind].split(","))
            expected = f"a.atttypid IN ({types})"
        requirements.append(f"""EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid
            AND a.attnum > 0 AND NOT a.attisdropped AND a.attname = {literal(column['source'])} AND {expected})""")
        if kind == "timestamp_utc":
            utc = f"({expression} AT TIME ZONE 'UTC')"
            # Use the same integer day/time conversion as mapped outbox capture.
            rendered = f"""CASE WHEN isfinite({expression}) THEN
                trunc((({utc}::date - DATE '1970-01-01')::numeric * 86400000000)
                      + EXTRACT(EPOCH FROM {utc}::time) * 1000000)::text
                ELSE {expression}::text END"""
        else:
            rendered = f"{expression}::text"
        if kind == "text":
            bounds.append(f"({expression} IS NULL OR octet_length(convert_to({expression}::text, 'UTF8')) <= {MAX_EXTRACT_CELL_BYTES})")
        expressions.append(rendered)
    shape = f"""SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r', 'p') AND n.nspname = {literal(specification['schema'])}
        AND c.relname = {literal(specification['table'])} AND {' AND '.join(requirements)}) AS matched"""
    bounded = " AND ".join(bounds) or "TRUE"
    selected = ", ".join("source." + audit_identifier(column["source"]) for column in columns)
    return f"""
        BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY;
        SET LOCAL statement_timeout = '25s';
        SET LOCAL lock_timeout = '5s';
        /* A zero-row SELECT takes the normal AccessShare lock before the checked snapshot. */
        COPY (SELECT {selected} FROM {relation} AS source LIMIT 0) TO STDOUT WITH (FORMAT csv);
        /* READ COMMITTED takes a fresh snapshot here, after acquiring the relation lock. */
        COPY (WITH shape AS MATERIALIZED ({shape}), sampled AS (
                SELECT CASE WHEN {bounded} THEN jsonb_build_array({', '.join(expressions)})
                            ELSE jsonb_build_object('oversized', true) END AS record
                FROM {relation} AS source CROSS JOIN shape
                WHERE shape.matched LIMIT {MAX_EXTRACT_ROWS + 1})
              SELECT jsonb_build_object('matched', matched) FROM shape
              UNION ALL SELECT record FROM sampled) TO STDOUT WITH (FORMAT csv);
        COPY (SELECT jsonb_build_object('complete', true)) TO STDOUT WITH (FORMAT csv);
        COMMIT;
    """


def postgres_extract_query(psql, statement):
    # COPY to the client streams under the ordinary role's read permissions.
    # Bound output before decoding or materializing rows in Python.
    command = [psql, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--file=-"]
    deadline = time.monotonic() + 30
    with tempfile.TemporaryFile() as query:
        query.write(statement.encode("utf-8"))
        query.seek(0)
        try:
            process = subprocess.Popen(command, stdin=query, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                       env=psql_environment())
        except FileNotFoundError:
            raise RuntimeError("PostgreSQL client psql was not found") from None
        with process:
            try:
                output = bytearray()
                with selectors.DefaultSelector() as selector:
                    selector.register(process.stdout, selectors.EVENT_READ)
                    while True:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0 or not selector.select(remaining):
                            raise RuntimeError("PostgreSQL snapshot extraction reached its deadline")
                        chunk = os.read(process.stdout.fileno(), 65_536)
                        if not chunk:
                            break
                        if len(output) + len(chunk) > MAX_EXTRACT_COPY_BYTES:
                            raise RuntimeError("PostgreSQL snapshot exceeds the bounded COPY output")
                        output.extend(chunk)
                remaining = deadline - time.monotonic()
                if remaining <= 0 or process.wait(timeout=remaining) != 0:
                    raise RuntimeError("PostgreSQL snapshot read failed. Check the reviewed types, connection and SELECT privileges.")
                return output
            except subprocess.TimeoutExpired:
                raise RuntimeError("PostgreSQL snapshot extraction reached its deadline") from None
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()


def snapshot_csv(columns, output):
    if len(output) > MAX_EXTRACT_COPY_BYTES:
        raise RuntimeError("PostgreSQL snapshot exceeds the bounded COPY output")
    if not output.endswith(b"\n"):
        raise RuntimeError("PostgreSQL snapshot COPY did not complete exactly")
    target_names = [column["target"] for column in columns]
    data = bytearray((",".join(target_names) + "\n").encode("utf-8"))
    if len(data) > MAX_EXTRACT_BYTES:
        raise RuntimeError("PostgreSQL snapshot exceeds the CSV byte limit")
    keys = set()
    previous_limit = csv.field_size_limit(2 * 1024 * 1024)
    try:
        reader = csv.reader(io.TextIOWrapper(io.BytesIO(output), encoding="utf-8", newline=""), strict=True)

        def record(fields):
            if len(fields) != 1:
                raise RuntimeError("PostgreSQL returned an invalid snapshot record")
            return json.loads(fields[0], object_pairs_hook=unique_json_fields)

        matched = False
        complete = False
        for fields in reader:
            row = record(fields)
            if isinstance(row, dict) and set(row) == {"matched"}:
                if matched or row["matched"] is not True:
                    raise RuntimeError("PostgreSQL relation or column types differ from the reviewed projection")
                matched = True
                continue
            if isinstance(row, dict) and set(row) == {"complete"} and row["complete"] is True:
                complete = True
                break
            if len(keys) >= MAX_EXTRACT_ROWS:
                raise RuntimeError("PostgreSQL snapshot exceeds the row limit")
            if not isinstance(row, list) or len(row) != len(columns):
                raise RuntimeError("PostgreSQL snapshot row is malformed or exceeds the cell limit")
            rendered = []
            for column, value in zip(columns, row):
                kind = column["type"]
                # The COPY projection intentionally uses text for exact typed values.
                if kind == "bool" and value in ("true", "false"):
                    typed_value = value == "true"
                else:
                    typed_value = value
                if ((value is not None and not isinstance(value, str))
                        or (kind == "uuid" and value is not None and UUID_TEXT.fullmatch(value) is None)
                        or not valid_audit_cell({"type": rowvane_type(kind), "value": typed_value},
                                                {"type": rowvane_type(kind), "nullable": column["nullable"]})):
                    raise RuntimeError("PostgreSQL snapshot contains a value outside the reviewed RowVane type")
                rendered.append('null' if value is None else '"' + value.replace('"', '""') + '"')
            if row[0] in keys:
                raise RuntimeError("PostgreSQL snapshot contains duplicate selected keys")
            keys.add(row[0])
            line = (",".join(rendered) + "\n").encode("utf-8")
            if len(data) + len(line) > MAX_EXTRACT_BYTES:
                raise RuntimeError("PostgreSQL snapshot exceeds the CSV byte limit")
            data.extend(line)
        if not matched or not complete or next(reader, None) is not None:
            raise RuntimeError("PostgreSQL snapshot COPY did not complete exactly")
    except (UnicodeError, ValueError, RecursionError, csv.Error):
        raise RuntimeError("PostgreSQL returned invalid UTF-8 or malformed snapshot records") from None
    finally:
        csv.field_size_limit(previous_limit)
    return data, len(keys)


def rename_extract_directory(directory, source, destination):
    # Both platforms used by the native bundles provide a no-replace directory rename.
    import ctypes

    system = ctypes.CDLL(None, use_errno=True)
    if sys.platform == "darwin":
        rename, exclusive = getattr(system, "renameatx_np", None), 0x00000004  # RENAME_EXCL
    elif sys.platform.startswith("linux"):
        rename, exclusive = getattr(system, "renameat2", None), 1  # RENAME_NOREPLACE
    else:
        rename = None
    if rename is None:
        raise RuntimeError("atomic snapshot directory publication is unavailable on this platform")
    rename.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
    rename.restype = ctypes.c_int
    if rename(directory, os.fsencode(source), directory, os.fsencode(destination), exclusive) != 0:
        number = ctypes.get_errno()
        if number == errno.EEXIST:
            raise RuntimeError("choose a new snapshot output directory") from None
        raise OSError(number, "could not publish the snapshot directory")


def extract_snapshot(pg, specification, path):
    relation, columns = extract_projection(specification)
    if not path.name or path.name in (".", ".."):
        raise ValueError("choose a new snapshot output directory")
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    temporary = f".rowvane-extract-{uuid4().hex}.partial"
    try:
        try:
            os.stat(path.name, dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise RuntimeError("choose a new snapshot output directory")
        data, rows = snapshot_csv(columns, pg(extract_copy_statement(specification, relation, columns)))
        schema = {"name": specification["table_name"], "primary_key": columns[0]["target"],
                  "columns": [{"name": column["target"], "type": rowvane_type(column["type"]), "nullable": column["nullable"]}
                              for column in columns]}
        schema_bytes = (json.dumps(schema, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        if len(schema_bytes) > 65_536:
            raise RuntimeError("the reviewed schema exceeds 64 KiB")
        os.mkdir(temporary, 0o700, dir_fd=directory)
        published = False
        written = []
        try:
            stage = os.open(temporary, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            try:
                check_private_output(stage, 0o700)
                for filename, contents in (("snapshot.csv", data), ("schema.json", schema_bytes)):
                    descriptor = os.open(filename, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=stage)
                    written.append(filename)
                    with os.fdopen(descriptor, "wb") as pending:
                        check_private_output(pending.fileno(), 0o600)
                        pending.write(contents)
                        pending.flush()
                        os.fsync(pending.fileno())
                os.fsync(stage)
                rename_extract_directory(directory, temporary, path.name)
                published = True
            finally:
                if not published:
                    for filename in written:
                        os.unlink(filename, dir_fd=stage)
                os.close(stage)
        finally:
            if not published:
                os.rmdir(temporary, dir_fd=directory)
        os.fsync(directory)
    finally:
        os.close(directory)
    return {"kind": "rowvane-postgres-snapshot-extract-v1", "scope": "point-in-time-select-visible-rows",
            "rows": str(rows), "csv_bytes": str(len(data)), "csv_sha256": sha256(data).hexdigest(),
            "schema_sha256": sha256(schema_bytes).hexdigest()}


def checked_postgres_audit_keys(rows, convert, lower, upper):
    keys = [convert(row[0]["value"]) for row in rows]
    if any(left >= right for left, right in zip(keys, keys[1:])):
        raise RuntimeError("PostgreSQL mapped rows are not in strict primary-key order")
    if ((keys and lower is not None and keys[0] <= lower)
            or (keys and upper is not None and keys[-1] > upper)):
        raise RuntimeError("PostgreSQL mapped row falls outside the checked audit range")
    return keys


def count_audit_match(compared, postgres_row, row, column_counts):
    if postgres_row == row:
        compared["equal"] += 1
        return
    compared["changed"] += 1
    if column_counts is not None:
        for index, (left, right) in enumerate(zip(postgres_row, row)):
            column_counts[index] += left != right


def audit_table_rows(send, catalog, table_id, expected, postgres_rows, max_rows, after=None, through=None, *, column_counts=None):
    definition = next(entry["definition"] for entry in catalog["operations"]
                      if entry["operation"] == "create_table" and entry["catalog_id"] == table_id)
    key_type = definition["columns"][0]["type"]
    key_value = int if key_type == "int64" else str
    bounded = after is not None or through is not None
    from_start = after is None
    ceiling = key_value(through["value"]) if through is not None else None
    last_key = key_value(after["value"]) if after is not None else None
    postgres_keys = checked_postgres_audit_keys(postgres_rows, key_value, last_key, ceiling)
    postgres_index = 0
    compared = {"equal": 0, "changed": 0, "postgres_only": 0, "rowvane_only": 0}
    consumed = 0
    total = None
    while True:
        page = send("POST", f"/tables/{table_id}/inspect", {"expected": expected, "query": {"kind": "page", "after": after}})
        if any(page.get(field) != value for field, value in expected.items()):
            raise OutboxCutMoved("RowVane moved during the mapped audit; rerun the entire audit")
        count = page.get("total_rows")
        if (page.get("table_id") != table_id or page.get("schema_version") != "1" or page.get("storage") != "memory"
                or page.get("definition") != definition or type(count) is not str or not count.isascii()
                or not count.isdecimal() or len(count) > 20 or str(int(count)) != count
                or (total is not None and total != int(count)) or type(page.get("truncated")) is not bool
                or not isinstance(page.get("rows"), list) or len(page["rows"]) > 20):
            raise RuntimeError("RowVane returned an inconsistent mapped table page")
        total = int(count)
        if not bounded and total > max_rows:
            return total, None
        page_size = len(page["rows"])
        if (consumed + page_size > total or
                (from_start and page["truncated"] != (consumed + page_size < total)) or
                (page["truncated"] and not page["rows"])):
            raise RuntimeError("RowVane returned an incomplete mapped table page")
        reached_end = False
        for row in page["rows"]:
            if (not isinstance(row, list) or len(row) != len(definition["columns"])
                    or any(not valid_audit_cell(cell, column)
                           for cell, column in zip(row, definition["columns"]))):
                raise RuntimeError("RowVane mapped row differs from the checked schema")
            after = row[0]
            value = key_value(after["value"])
            if last_key is not None and value <= last_key:
                raise RuntimeError("RowVane mapped table pages are not in strict primary-key order")
            last_key = value
            if ceiling is not None and value > ceiling:
                reached_end = True
                continue
            if consumed == max_rows:
                return consumed + 1, None
            consumed += 1
            while postgres_index < len(postgres_keys) and postgres_keys[postgres_index] < value:
                compared["postgres_only"] += 1
                postgres_index += 1
            if postgres_index < len(postgres_keys) and postgres_keys[postgres_index] == value:
                count_audit_match(compared, postgres_rows[postgres_index], row, column_counts)
                postgres_index += 1
            else:
                compared["rowvane_only"] += 1
        if reached_end or not page["truncated"] or (ceiling is not None and last_key == ceiling):
            compared["postgres_only"] += len(postgres_keys) - postgres_index
            return consumed, compared
        if key_type == "text" and len(after["value"].encode("utf-8")) > MAX_AUDIT_KEY_BYTES:
            return consumed, None


def read_audit_record(response, limit):
    data = response.readline(limit + 1)
    if len(data) > limit:
        raise AuditPageBytesExceeded
    if not data.endswith(b"\n"):
        raise RuntimeError("RowVane ended the mapped audit stream before completion")
    try:
        record = json.loads(data.decode("utf-8"), object_pairs_hook=unique_json_fields)
    except (ValueError, RecursionError):
        raise RuntimeError("RowVane returned an invalid mapped audit stream") from None
    if not isinstance(record, dict):
        raise RuntimeError("RowVane returned an invalid mapped audit stream")
    return data, record


def audit_pinned_rows(open_rows, catalog, table_id, expected, binding, postgres_rows, max_rows, after=None, through=None,
                      *, column_counts=None):
    definition = next(entry["definition"] for entry in catalog["operations"]
                      if entry["operation"] == "create_table" and entry["catalog_id"] == table_id)
    payload = {"minimum": expected, "max_rows": str(max_rows),
               "source": {"source_id": binding["feed_id"], "epoch": "1",
                          "offset": binding["rowvane_offset"], "schema_version": "1"}}
    key_type = int if definition["columns"][0]["type"] == "int64" else str
    lower = key_type(after["value"]) if after is not None else None
    upper = key_type(through["value"]) if through is not None else None
    if lower is not None or upper is not None:
        payload["range"] = {"after": after, "through": through}
    keys = checked_postgres_audit_keys(postgres_rows, key_type, lower, upper)
    postgres = dict(zip(keys, postgres_rows))
    compared = {"equal": 0, "changed": 0, "postgres_only": 0, "rowvane_only": 0}
    with open_rows(f"/tables/{table_id}/export-rows", payload) as response:
        if response.status != 200:
            if response.status == 401:
                raise ConnectionError("RowVane session changed")
            try:
                error = json.loads(response.read(4097))
                code = error["error"]["code"]
            except (ValueError, KeyError, TypeError, RecursionError):
                raise RuntimeError("RowVane refused the mapped audit stream") from None
            if code == "TABLE_CUT_CHANGED":
                raise OutboxCutMoved("RowVane source binding changed before the mapped audit stream")
            if code in ("TABLE_EXPORT_LIMIT", "TABLE_PIN_LIMIT"):
                raise AuditPageBytesExceeded
            raise RuntimeError("RowVane refused the mapped audit stream")
        if response.getheader("Content-Type") != "application/x-ndjson":
            raise RuntimeError("RowVane returned an invalid mapped audit stream")
        data, first = read_audit_record(response, MAX_FEED_DOCUMENT_BYTES)
        header = first.get("header")
        cut = header.get("cut") if isinstance(header, dict) else None
        if (set(first) != {"kind", "format", "header"} or first.get("kind") != "header"
                or first.get("format") != "rowvane-table-rows-v1"
                or not isinstance(header, dict)
                or set(header) != {"cut", "table_id", "definition", "schema_version", "total_rows"}
                or not isinstance(cut, dict) or set(cut) != set(expected)
                or any(cut[field] != expected[field] for field in ("instance_id", "run_id"))
                or not isinstance(cut["published_commit"], str)
                or not re.fullmatch(r"0|[1-9][0-9]{0,19}", cut["published_commit"])
                or not int(expected["published_commit"]) <= int(cut["published_commit"]) < (1 << 64)
                or header.get("table_id") != table_id or header.get("schema_version") != "1"
                or json.dumps(header.get("definition"), sort_keys=True) != json.dumps(definition, sort_keys=True)):
            raise RuntimeError("RowVane returned an inconsistent mapped audit stream header")
        total = header.get("total_rows")
        if (not isinstance(total, str) or not re.fullmatch(r"0|[1-9][0-9]{0,3}", total)
                or int(total) > max_rows):
            raise RuntimeError("RowVane returned an inconsistent mapped audit row count")
        size, digest = len(data), sha256(data)
        if size > MAX_AUDIT_ROWVANE_BYTES:
            raise AuditPageBytesExceeded
        seen, last = 0, None
        while True:
            data, frame = read_audit_record(response, MAX_FEED_DOCUMENT_BYTES)
            kind = frame.get("kind")
            if kind == "complete":
                if (len(data) > 1024 or set(frame) != {"kind", "bytes", "sha256", "total_rows"}
                        or frame["bytes"] != str(size) or frame["sha256"] != digest.hexdigest()
                        or frame["total_rows"] != total or str(seen) != total or response.read(1)):
                    raise RuntimeError("RowVane mapped audit stream did not verify its completion")
                compared["postgres_only"] = len(postgres)
                return seen, compared, cut
            if kind == "incomplete" and frame.get("code") == "EXPORT_LIMIT":
                raise AuditPageBytesExceeded
            size += len(data)
            if size > MAX_AUDIT_ROWVANE_BYTES:
                raise AuditPageBytesExceeded
            digest.update(data)
            row = frame.get("values")
            if (kind != "row" or set(frame) != {"kind", "values"} or seen >= int(total)
                    or not isinstance(row, list) or len(row) != len(definition["columns"])
                    or any(not valid_audit_cell(cell, column)
                           for cell, column in zip(row, definition["columns"]))):
                raise RuntimeError("RowVane mapped audit stream returned an invalid typed row")
            key = key_type(row[0]["value"])
            if last is not None and key <= last:
                raise RuntimeError("RowVane mapped audit stream is not in strict primary-key order")
            if (lower is not None and key <= lower) or (upper is not None and key > upper):
                raise RuntimeError("RowVane mapped row falls outside the checked audit range")
            last = key
            seen += 1
            match = postgres.pop(key, None)
            if match is None:
                compared["rowvane_only"] += 1
            else:
                count_audit_match(compared, match, row, column_counts)


def audit_outbox(pg, send, table_id, *, outbox_schema, max_rows=MAX_AUDIT_ROWS, after=None, through=None,
                 observe_postgres=None, open_rows=None, include_columns=False):
    group = audit_group(pg, send, [{"schema": outbox_schema, "table_id": table_id,
                                   "after": after, "through": through}], max_rows=max_rows,
                        observe_postgres=observe_postgres, open_rows=open_rows, include_columns=include_columns)
    return group["feeds"][0]


def audit_adjacent_ranges(pg, send, table_id, *, outbox_schema, split_points, max_rows=MAX_AUDIT_ROWS,
                          open_rows=None, include_columns=False, deadline=None):
    """Compare contiguous (after, through] ranges without exposing their split keys."""
    checked_audit_split_points(split_points)
    ranges = []
    last_report = None
    last_postgres = None
    for after, through in zip([None, *split_points], [*split_points, None]):
        def check(observe_postgres=None):
            nonlocal last_report

            def observe(snapshot):
                nonlocal last_postgres
                if last_postgres is not None:
                    verify_audit_continuity(last_postgres, snapshot)
                if last_report is not None and int(snapshot["published_commit"]) < int(last_report["published_commit"]):
                    raise RuntimeError("The observed RowVane commit regressed between range checks")
                last_postgres = snapshot
                if observe_postgres is not None:
                    observe_postgres(snapshot)

            report = audit_outbox(pg, send, table_id, outbox_schema=outbox_schema, max_rows=max_rows,
                                  after=after, through=through, open_rows=open_rows,
                                  include_columns=include_columns, observe_postgres=observe)
            if last_report is not None:
                verify_audit_continuity(last_report, report)
            last_report = report
            return report

        report = wait_for_audit(check, deadline) if deadline is not None else check()
        ranges.append({"range_number": len(ranges) + 1, "open_start": after is None,
                       "open_end": through is None, **report})

    completed = sum(entry["state"] in ("matched", "different") for entry in ranges)
    cut_fields = ("instance_id", "run_id", "published_commit", "schema", "feed_id", "table_id",
                  "outbox_head", "confirmed_position", "rowvane_offset")
    first_cut = {field: ranges[0][field] for field in cut_fields}
    same_observed_positions = completed == len(ranges) and all(
        all(entry[field] == value for field, value in first_cut.items()) for entry in ranges
    )
    states = {entry["state"] for entry in ranges}
    state = next(candidate for candidate in ("limit_exceeded", "delivery_pending", "different", "matched")
                 if candidate in states)
    if state == "matched":
        state = "ranges_matched" if same_observed_positions else "cuts_differ"
    # Each PostgreSQL range came from its own snapshot, even when all positions agree.
    return {"format_version": "1", "scope": "adjacent_key_ranges", "state": state, "single_cut": False,
            "same_observed_positions": same_observed_positions,
            "range_count": len(ranges), "completed_ranges": completed, "ranges": ranges}


def audit_group(pg, send, targets, *, max_rows=MAX_AUDIT_ROWS, observe_postgres=None, open_rows=None,
                include_columns=False):
    if type(max_rows) is not int or not 1 <= max_rows <= MAX_AUDIT_ROWS:
        raise ValueError(f"the audit row limit must be between 1 and {MAX_AUDIT_ROWS}")
    feeds = [(target["schema"], target["table_id"]) for target in targets]
    check_requirements_selection(feeds)
    if any(schema == DEFAULT_OUTBOX_SCHEMA or not canonical_uuid4(table) for schema, table in feeds):
        raise ValueError("the mapped audit needs named PostgreSQL feeds and RowVane table UUIDs")
    schemas = [schema_identifier(schema) for schema, _ in feeds]
    key_ranges = [(target.get("after"), target.get("through")) for target in targets]
    for after, through in key_ranges:
        checked_audit_keys(after, through)
    status = send("GET", "/status")
    pin_capability = "source_bound_table_stream" if key_ranges == [(None, None)] else "source_bound_table_range"
    pin = (open_rows if len(feeds) == 1 and pin_capability in status["capabilities"]
           and "encrypted_storage" not in status["capabilities"] else None)
    if not {"table_inspection", "table_paging"}.issubset(status["capabilities"]):
        raise RuntimeError("the mapped audit requires RowVane table paging")
    read = outbox_metadata_reader(send, status)
    measured = read_audit_rows(pg, schemas, max_rows, key_ranges)
    if not isinstance(measured, dict):
        raise RuntimeError("PostgreSQL returned an invalid mapped audit group")
    if measured.get("evidence_limited") is True:
        raise RuntimeError("PostgreSQL group receipt evidence exceeds the audit byte limit")
    samples = measured.get("samples")
    if (not isinstance(samples, list) or len(samples) != len(feeds) or type(measured.get("limited")) is not bool
            or any(not isinstance(sample, dict) or sample.get("same_mapping") is not True
                   or not isinstance(sample.get("outbox"), dict) for sample in samples)):
        raise RuntimeError("The PostgreSQL mapping changed during the audit")
    outboxes = [sample["outbox"] for sample in samples]
    identities = feed_identities(outboxes)
    if any(outbox.get(side) == "limit_exceeded" for outbox in outboxes for side in ("previous", "next")):
        raise RuntimeError("PostgreSQL receipt evidence exceeds the audit byte limit")
    if observe_postgres is not None:
        snapshot = {field: status[field] for field in ("instance_id", "run_id", "published_commit")}
        snapshot["feeds"] = []
        for (schema, table), outbox, source in zip(feeds, outboxes, identities):
            head, confirmed = outbox_positions(outbox, source, snapshot["instance_id"], table)
            snapshot["feeds"].append({"schema": schema, "table_id": table, "feed_id": source,
                                      "outbox_head": head, "confirmed_position": confirmed, "rowvane_offset": None})
        # Preserve the PostgreSQL baseline even if a subsequent RowVane read loses its cut.
        observe_postgres(snapshot)
    catalog, inventory = read("/catalog"), read("/sources")
    if pin is None and catalog["published_commit"] != inventory["published_commit"]:
        raise OutboxCutMoved("RowVane moved while binding the mapped audit; rerun the entire audit")
    expected = {field: inventory[field] for field in ("instance_id", "run_id", "published_commit")}
    names = {target["table_id"]: target["table_name"] for target in targets if "table_name" in target}
    if names:
        check_grouped_tables(catalog, names)
    bindings = [observe_outbox_at_cut(outbox, read, table, catalog, inventory, mapped=True, named=True,
                                      permit_later_cut=pin is not None)
                for (_, table), outbox in zip(feeds, outboxes)]
    if pin is not None:
        expected["published_commit"] = bindings[0][0]["rowvane_commit"]
    reports = []
    available = max_rows
    page_bytes = MAX_AUDIT_ROWVANE_BYTES

    def read_page(method, path, payload):
        nonlocal page_bytes
        page = send(method, path, payload)
        page_bytes -= len(json.dumps(page, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        if page_bytes < 0:
            raise AuditPageBytesExceeded
        return page

    for (schema, table), sample, (binding, columns), (after, through) in zip(feeds, samples, bindings, key_ranges):
        report = {"feed_id": binding["feed_id"], "schema": schema, "table_id": table, **expected,
              "outbox_head": binding["outbox_head"], "confirmed_position": binding["confirmed_position"],
              "rowvane_offset": binding["rowvane_offset"]}
        if after is not None or through is not None:
            report["scope"] = "key_range"
        if binding["state"] != "caught_up":
            reports.append({"state": "delivery_pending", **report})
        elif measured["limited"] or page_bytes <= 0:
            reports.append({"state": "limit_exceeded", **report})
        else:
            try:
                metrics, used, compared_cut = compare_audit_sample(
                    read_page, catalog, table, expected, binding, columns, sample, available, after, through,
                    open_rows=pin, include_columns=include_columns,
                )
            except AuditPageBytesExceeded:
                reports.append({"state": "limit_exceeded", **report})
            else:
                available -= used
                if pin is not None:
                    expected = compared_cut
                    report.update(compared_cut)
                reports.append({**metrics, **report})
    states = {feed["state"] for feed in reports}
    state = next(candidate for candidate in ("limit_exceeded", "delivery_pending", "different", "matched")
                 if candidate in states)
    return {"format_version": "1", "state": state, **expected, "feeds": reports}


def compare_audit_sample(send, catalog, table_id, expected, binding, columns, sample, available, after, through,
                         *, open_rows=None, include_columns=False):
    pg_rows = sample.get("rows")
    if (sample.get("limited") is not False or not isinstance(pg_rows, list)
            or type(sample.get("sample_rows")) is not int
            or len(pg_rows) != sample["sample_rows"] or len(pg_rows) > MAX_AUDIT_ROWS
            or any(not isinstance(row, dict) or set(row) != {"id", "image"} or not isinstance(row["image"], dict)
                   for row in pg_rows)):
        raise RuntimeError("PostgreSQL returned an incomplete mapped audit sample")
    typed_rows = []
    if pg_rows:
        payload = batch(binding["feed_id"], 1, 1, pg_rows, None, columns)
        typed_rows = [entry["change"]["row"] for entry in payload["events"]]
    column_counts = [0] * len(columns) if include_columns else None
    if open_rows is None:
        total, compared = audit_table_rows(
            send, catalog, table_id, expected, typed_rows, available, after, through, column_counts=column_counts,
        )
    else:
        total, compared, expected = audit_pinned_rows(
            open_rows, catalog, table_id, expected, binding, typed_rows, available, after, through,
            column_counts=column_counts,
        )
    if compared is None:
        return {"state": "limit_exceeded"}, min(total, available), expected
    report = {"state": "matched" if compared["equal"] == total == len(typed_rows) else "different",
              "postgres_rows": str(len(typed_rows)), "rowvane_rows": str(total),
              "rows": {kind: str(count) for kind, count in compared.items()}}
    if column_counts is not None:
        report["column_differences"] = [{"column": column[0], "changed_rows": str(count)}
                                        for column, count in zip(columns, column_counts) if count]
    return report, total, expected


def audit_read_timeout(deadline, cap):
    if deadline is None:
        return cap
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError(AUDIT_TIMEOUT_MESSAGE)
    return min(remaining, cap)


@contextmanager
def audit_http_deadline(deadline):
    if deadline is None:
        yield
        return

    # Socket timeouts limit inactivity. A timed CLI read must also stop a continuously arriving response.
    def expire(_signal, _frame):
        raise TimeoutError(AUDIT_TIMEOUT_MESSAGE)

    remaining = audit_read_timeout(deadline, float("inf"))
    previous_handler = signal.getsignal(signal.SIGALRM)
    previous_time, previous_interval = signal.getitimer(signal.ITIMER_REAL)
    started = time.monotonic()
    signal.signal(signal.SIGALRM, expire)
    try:
        signal.setitimer(signal.ITIMER_REAL, remaining)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        if previous_time:
            signal.setitimer(signal.ITIMER_REAL, max(1e-6, previous_time - (time.monotonic() - started)),
                             previous_interval)


def wait_for_audit(check, deadline):
    prior = None
    postgres = None

    def observe_postgres(snapshot):
        nonlocal postgres
        if postgres is not None:
            verify_audit_continuity(postgres, snapshot)
        postgres = snapshot

    while True:
        audit_read_timeout(deadline, 1)
        try:
            report = check(observe_postgres)
        except (OutboxCutMoved, OutboxCursorAdvanced, TimeoutError):
            report = None
        if report is not None:
            if prior is not None:
                verify_audit_continuity(prior, report)
            if report["state"] != "delivery_pending":
                audit_read_timeout(deadline, 1)
                return report
            prior = report
        time.sleep(audit_read_timeout(deadline, 0.25))


def verify_audit_continuity(prior, current):
    if (any(prior[field] != current[field] for field in ("instance_id", "run_id"))
            or int(current["published_commit"]) < int(prior["published_commit"])):
        raise RuntimeError("The RowVane workspace or run changed while waiting for the audit")
    previous_feeds = prior.get("feeds", [prior])
    latest_feeds = current.get("feeds", [current])
    if len(previous_feeds) != len(latest_feeds):
        raise RuntimeError("The selected PostgreSQL feeds changed while waiting for the audit")
    for before, after in zip(previous_feeds, latest_feeds):
        if any(before[field] != after[field] for field in ("schema", "feed_id", "table_id")):
            raise RuntimeError("A PostgreSQL feed changed identity while waiting for the audit")
        if prior["published_commit"] == current["published_commit"] and before["rowvane_offset"] != after["rowvane_offset"]:
            raise RuntimeError("The RowVane source offset changed at the same published commit")
        for field in ("outbox_head", "confirmed_position", "rowvane_offset"):
            if before[field] is not None and (after[field] is None or int(after[field]) < int(before[field])):
                raise RuntimeError("A mapped feed position regressed while waiting for the audit")


def observe_outbox(pg, send, table_id, status, *, mapped, outbox_schema, expected_name=None):
    read = outbox_metadata_reader(send, status)
    outbox = read_outbox(pg, inspection=True, mapped=mapped, outbox_schema=outbox_schema)
    for _ in range(4):
        catalog, inventory = read("/catalog"), read("/sources")
        if catalog["published_commit"] != inventory["published_commit"]:
            continue
        if expected_name is not None:
            check_grouped_tables(catalog, {table_id: expected_name})
        try:
            return observe_outbox_at_cut(outbox, read, table_id, catalog, inventory,
                                         mapped=mapped, named=outbox_schema != DEFAULT_OUTBOX_SCHEMA)
        except OutboxCutMoved:
            continue
    raise OutboxCutMoved("RowVane metadata moved during outbox inspection; rerun the same command")


def outbox_metadata_reader(send, status):
    if not {"ordered_sources", "source_inventory"}.issubset(status["capabilities"]):
        raise RuntimeError("Outbox inspection requires a RowVane daemon with ordered source inventory")
    instance_id = str(UUID(status["instance_id"]))
    run_id = str(UUID(status["run_id"]))
    commit = int(status["published_commit"])

    def checked_get(path):
        nonlocal commit
        document = send("GET", path)
        observed = int(document["published_commit"])
        if document["instance_id"] != instance_id or document["run_id"] != run_id or observed < commit:
            raise RuntimeError("RowVane changed workspace or published cut during outbox inspection")
        commit = observed
        return document

    return checked_get


def outbox_positions(outbox, source_id, instance_id, table_id):
    head = outbox["position"]
    if type(head) is not int or not 0 <= head < (1 << 63):
        raise RuntimeError("PostgreSQL returned an invalid outbox head")
    confirmed = cursor_position(outbox, source_id, instance_id, table_id)[0] if outbox["cursor"] is not None else None
    return head, confirmed


def observe_outbox_at_cut(outbox, read, table_id, catalog, inventory, *, mapped, named, permit_later_cut=False):
    instance_id = inventory["instance_id"]
    commit = int(inventory["published_commit"])
    if outbox["mapped"] is not mapped:
        raise RuntimeError("This PostgreSQL feed has an explicit table mapping; start the adapter with --mapped")
    columns = projection_columns(outbox["projection"]) if mapped else ORDERS_COLUMNS
    source_id = str(UUID(outbox["feed_id"]))
    head, confirmed = outbox_positions(outbox, source_id, instance_id, table_id)
    check_table_projection(catalog, table_id, columns, mapped)
    related = [source for source in inventory["sources"]
               if source["source_id"] == source_id or source["table_id"] == table_id]
    remote = None
    if related:
        expected = {"source_id": source_id, "table_id": table_id, "mode": "versioned", "retention": "keep_rows",
                    "schema_version": "1", "epoch": "1"}
        if ((confirmed is None and not named)
                or len(related) != 1 or any(related[0].get(key) != value for key, value in expected.items())
                or len(related[0]["partitions"]) != 1):
            raise RuntimeError("RowVane source registration does not match the PostgreSQL outbox binding")
        remote = read(f"/sources/{source_id}/partitions/0")
        summary = related[0]["partitions"][0]
        if remote["published_commit"] != inventory["published_commit"]:
            if (not permit_later_cut or any(summary[key] != remote[key]
                    for key in ("partition", "high_water", "partition_ended"))):
                raise OutboxCutMoved("RowVane metadata moved during outbox inspection; rerun the same command")
            commit = int(remote["published_commit"])
    elif confirmed:
        raise RuntimeError("The confirmed PostgreSQL outbox cursor has no corresponding RowVane source")

    high_water = None
    verified = None
    if remote is not None:
        high_water = int(remote["high_water"])
        position = confirmed or 0
        ceiling = 0 if confirmed is None else min(position + 1, head)
        if (remote["epoch"] != "1" or remote["partition"] != 0 or remote["partition_ended"]
                or remote.get("schema_version") is not None or str(high_water) != remote["high_water"]
                or any(summary[key] != remote[key] for key in ("partition", "high_water", "partition_ended"))
                or high_water < position
                or (high_water == 0 and (remote.get("latest_receipt") is not None
                                         or remote.get("latest_request_sha256") is not None))):
            raise RuntimeError("The observed RowVane source position does not match the PostgreSQL outbox cursor")
        if high_water > ceiling:
            raise OutboxCursorAdvanced(
                "The observed RowVane source position does not match the PostgreSQL outbox cursor"
            )
        if high_water:
            changes = outbox["previous"] if high_water == confirmed else outbox["next"]
            payload = batch(source_id, high_water, high_water, changes, None, columns)
            canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
            digest = sha256(canonical.encode("utf-8")).hexdigest()
            receipt = remote.get("latest_receipt") or {}
            if (remote.get("latest_request_sha256") != digest or receipt.get("offset") != str(high_water)
                    or receipt.get("outcomes") != ["applied"] * len(payload["events"])
                    or not 0 < int(receipt.get("commit", "0")) <= commit):
                raise RuntimeError("The retained RowVane receipt does not match the PostgreSQL outbox batch")
            verified = True

    if confirmed is None:
        state = "unbound" if high_water is None else "prepared"
    elif high_water is None:
        state = "awaiting_source"
    elif high_water == confirmed + 1:
        state = "one_ahead"
    elif head == confirmed and high_water == confirmed:
        state = "caught_up"
    else:
        state = "pending"
    report = {"state": state, "feed_id": source_id, "table_id": table_id, "instance_id": instance_id,
              "outbox_head": str(head), "confirmed_position": None if confirmed is None else str(confirmed),
              "rowvane_offset": None if high_water is None else str(high_water), "rowvane_commit": str(commit),
              "rowvane_ahead_by": None if high_water is None else str(high_water - (confirmed or 0)),
              "pending_positions": str(head - (confirmed or 0)), "receipt_verified": verified}
    return report, columns


def requirement_feed(argument):
    schema, _, table = argument.partition("=")
    try:
        schema_identifier(schema)
        if schema == DEFAULT_OUTBOX_SCHEMA:
            raise ValueError("the default outbox is not a named feed")
        return schema, str(UUID(table))
    except ValueError as error:
        raise argparse.ArgumentTypeError("provide a named --feed SCHEMA=TABLE_UUID") from error


def check_requirements_selection(feeds):
    if not 1 <= len(feeds) <= MAX_REQUIREMENT_FEEDS:
        raise ValueError(f"select between 1 and {MAX_REQUIREMENT_FEEDS} named feeds")
    schemas, tables = zip(*feeds)
    if len(set(schemas)) != len(feeds) or len(set(tables)) != len(feeds):
        raise ValueError("choose a distinct outbox schema and RowVane table for each feed")


def check_requirements_authority(status, operation="PostgreSQL report requirements"):
    if status["lifecycle"] != "ready" or status.get("authority_epoch") is not None:
        raise RuntimeError(f"{operation} need a ready RowVane workspace with original write authority")


def check_grouped_tables(catalog, expected_names):
    tables = {entry["catalog_id"]: entry["definition"]["name"] for entry in catalog["operations"]
              if entry["operation"] == "create_table"}
    if any(tables.get(table_id) != name for table_id, name in expected_names.items()):
        raise RuntimeError("Apply the grouped catalog before checking its named RowVane tables")


def observe_named_feeds(pg, send, feeds, *, expected_names=None, require_sources=False):
    check_requirements_selection(feeds)
    status = send("GET", "/status")
    operation = "PostgreSQL report requirements" if require_sources else "Grouped PostgreSQL feed checks"
    check_requirements_authority(status, operation)
    read = outbox_metadata_reader(send, status)
    lineage = {"kind": "original"}
    for _ in range(4):
        outboxes = read_named_feeds(pg, feeds, positions=True)
        feed_identities(outboxes)
        catalog, inventory = read("/catalog"), read("/sources")
        if catalog["published_commit"] != inventory["published_commit"]:
            continue
        if inventory.get("lineage") != lineage:
            raise RuntimeError("RowVane source inventory does not match the workspace lineage")
        if expected_names is not None:
            check_grouped_tables(catalog, expected_names)
        try:
            reports = [observe_outbox_at_cut(outbox, read, table, catalog, inventory, mapped=True, named=True)[0]
                       for (_, table), outbox in zip(feeds, outboxes)]
        except (OutboxCutMoved, OutboxCursorAdvanced):
            continue
        if require_sources and any(report["rowvane_offset"] is None for report in reports):
            raise RuntimeError("Apply each selected named feed's catalog manifest before preparing requirements")
        final_status = read("/status")
        check_requirements_authority(final_status, operation)
        if final_status["published_commit"] != inventory["published_commit"]:
            continue
        return final_status, reports
    activity = "preparing report requirements" if require_sources else "checking the named feeds"
    raise OutboxCutMoved(f"RowVane metadata moved while {activity}; rerun the same command")


def report_requirements(pg, send, feeds, *, expected_names=None):
    status, reports = observe_named_feeds(pg, send, feeds, expected_names=expected_names, require_sources=True)
    return {"format_version": "1", "instance_id": status["instance_id"], "lineage": {"kind": "original"}, "positions": [
        {"source_id": report["feed_id"], "epoch": "1", "partition": 0, "min_offset": report["outbox_head"]}
        for report in reports
    ]}


def inspect_group(pg, send, targets):
    feeds = [(target["schema"], target["table_id"]) for target in targets]
    names = {target["table_id"]: target["table_name"] for target in targets}
    status, reports = observe_named_feeds(pg, send, feeds, expected_names=names)
    return {"format_version": "1", **{key: status[key] for key in ("instance_id", "run_id", "published_commit")}, "feeds": [
        {"schema": target["schema"], "table_name": target["table_name"],
         **{key: value for key, value in report.items() if key not in ("instance_id", "rowvane_commit")}}
        for target, report in zip(targets, reports)
    ]}


def drain_group(pg, send, targets):
    before = inspect_group(pg, send, targets)
    if any(feed["rowvane_offset"] is None for feed in before["feeds"]):
        raise RuntimeError("Apply the grouped catalog and register every selected source before draining feeds")
    for feed in before["feeds"]:
        try:
            drain(pg, send, feed["table_id"], mapped=True, outbox_schema=feed["schema"], target=feed)
        except (ValueError, RuntimeError, OSError, http.client.HTTPException) as error:
            raise RuntimeError(f"Grouped drain stopped at {feed['schema']}: {error}") from None
    after = inspect_group(pg, send, targets)
    if any(after[key] != before[key] for key in ("instance_id", "run_id")):
        raise RuntimeError("The RowVane session changed during grouped delivery; rerun the same command")
    for planned, feed in zip(before["feeds"], after["feeds"]):
        if feed["feed_id"] != planned["feed_id"]:
            raise RuntimeError("A PostgreSQL feed changed during grouped delivery")
        target = int(planned["outbox_head"])
        if int(feed["confirmed_position"] or "0") < target or int(feed["rowvane_offset"] or "0") < target:
            raise RuntimeError(f"{feed['schema']} confirmation fell below grouped drain target; rerun the same command")
        feed["target_position"] = planned["outbox_head"]
    return after


def check_private_output(descriptor, mode):
    info = os.fstat(descriptor)
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != mode:
        raise RuntimeError("Feed documents need owner-only output permissions")
    if sys.platform == "darwin":
        import ctypes

        system = ctypes.CDLL(None, use_errno=True)
        system.acl_get_fd_np.argtypes = (ctypes.c_int, ctypes.c_int)
        system.acl_get_fd_np.restype = ctypes.c_void_p
        system.acl_free.argtypes = (ctypes.c_void_p,)
        # ACL_TYPE_EXTENDED is Darwin's inherited permissions ACL.
        acl = system.acl_get_fd_np(descriptor, 0x00000100)
        if acl:
            system.acl_free(acl)
            raise RuntimeError("Private feed document paths must have no extended ACL")
        if ctypes.get_errno() != errno.ENOENT:
            raise RuntimeError("Could not verify that private feed document paths have no extended ACL")


def save_requirements(path, line):
    if not path.name:
        raise ValueError("choose a new requirements output file")
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    temporary = f".rowvane-requirements-{uuid4().hex}.partial"
    try:
        os.mkdir(temporary, 0o700, dir_fd=directory)
        try:
            stage = os.open(temporary, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            try:
                check_private_output(stage, 0o700)
                filename = "requirements.json"
                descriptor = os.open(filename, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                     0o600, dir_fd=stage)
                try:
                    with os.fdopen(descriptor, "w", encoding="utf-8") as pending:
                        check_private_output(pending.fileno(), 0o600)
                        pending.write(line)
                        pending.flush()
                        os.fsync(pending.fileno())
                        try:
                            os.link(filename, path.name, src_dir_fd=stage, dst_dir_fd=directory, follow_symlinks=False)
                        except FileExistsError:
                            raise RuntimeError("choose a new requirements output file") from None
                finally:
                    os.unlink(filename, dir_fd=stage)
            finally:
                os.close(stage)
        finally:
            os.rmdir(temporary, dir_fd=directory)
        os.fsync(directory)
    finally:
        os.close(directory)


def drain(pg, send, table_id, progress=lambda _: None, *, prune_confirmed=False, mapped=False,
          outbox_schema=DEFAULT_OUTBOX_SCHEMA, target=None):
    table_id = str(UUID(table_id))
    schema = schema_identifier(outbox_schema)
    named = outbox_schema != DEFAULT_OUTBOX_SCHEMA
    if named and not mapped:
        raise ValueError("a custom --outbox-schema requires --mapped")
    if target is not None and (not named or prune_confirmed):
        raise ValueError("a bounded drain needs a named feed without pruning")
    status = send("GET", "/status")
    instance_id = str(UUID(status["instance_id"]))
    if (status["lifecycle"] != "ready" or "ordered_sources" not in status["capabilities"]
            or status.get("authority_epoch") is not None):
        raise RuntimeError("Live PostgreSQL requires a ready ordered-source workspace with original write authority")
    feed_guard = ""
    target_position = None
    if named:
        binding, expected = observe_outbox(pg, send, table_id, status, mapped=mapped, outbox_schema=outbox_schema,
                                           expected_name=target["table_name"] if target else None)
        if binding["state"] in ("unbound", "awaiting_source"):
            raise RuntimeError("Prepare and apply the named outbox catalog before following this feed")
        source_id = binding["feed_id"]
        if target is not None:
            target_position = int(target["outbox_head"])
            if source_id != target["feed_id"] or int(binding["outbox_head"]) < target_position:
                raise RuntimeError("The PostgreSQL feed no longer matches the grouped drain target")
            confirmed = binding["confirmed_position"] or "0"
            if int(confirmed) >= target_position:
                return {"source_id": source_id, "confirmed_position": confirmed, "rowvane_offset": binding["rowvane_offset"]}
        feed_guard = f"AND EXISTS (SELECT FROM {schema}.feed WHERE feed_id = '{source_id}')"
    else:
        catalog = send("GET", "/catalog")
        expected = mapped_columns(pg) if mapped else ORDERS_COLUMNS
        check_table_projection(catalog, table_id, expected, mapped)

    def checked(statement):
        if mapped:
            # The projection check keeps its source relation lock through this operation.
            # No PostgreSQL transaction stays open while calling RowVane.
            body = statement.rstrip().removesuffix(";")
            statement = f"""
                BEGIN ISOLATION LEVEL READ COMMITTED;
                {pin_mapped_projection(schema)}
                {body};
                COMMIT;
            """
        return pg(statement)

    # UUIDs above are canonical values, and every other dynamic SQL value is an integer or database UUID.
    expected_mode = "true" if mapped else "false"
    matched = checked(f"""
        WITH installation AS MATERIALIZED (
            SELECT (to_regclass('{schema}.capture_mapping') IS NOT NULL) = {expected_mode} {feed_guard} AS matches
        ), registered AS (
            INSERT INTO {schema}.consumer (singleton, feed_id, instance_id, table_id)
            SELECT true, feed_id, '{instance_id}', '{table_id}'
            FROM {schema}.feed CROSS JOIN installation WHERE installation.matches
            ON CONFLICT (singleton) DO NOTHING
        )
        SELECT to_json(matches) FROM installation;
    """)
    if matched is not True:
        if named:
            raise RuntimeError("The PostgreSQL outbox installation changed after checking its feed binding")
        raise RuntimeError("This PostgreSQL feed has an explicit table mapping; start the adapter with --mapped")
    outbox = read_outbox(checked, outbox_schema=outbox_schema)
    if not named:
        source_id = str(UUID(outbox["feed_id"]))
    position, offset = cursor_position(outbox, source_id, instance_id, table_id)

    if offset == 0 and not named:
        send("POST", "/sources", {"source_id": source_id, "definition": {
            "table_id": table_id, "partitions": 1, "mode": "versioned",
        }})
    remote = send("GET", f"/sources/{source_id}/partitions/0")
    high_water = int(remote["high_water"])
    if (remote["instance_id"] != instance_id or remote["epoch"] != "1" or remote["partition_ended"]
            or remote.get("schema_version") is not None
            or not offset <= high_water <= min(offset + 1, outbox["position"])):
        raise RuntimeError("RowVane source position does not match the PostgreSQL outbox cursor")

    if target_position is not None and position >= target_position:
        return {"source_id": source_id, "confirmed_position": str(position), "rowvane_offset": str(high_water)}

    def submit(payload, previous):
        reply = send("POST", "/source-batches", payload)
        receipt = reply["receipt"]
        if (reply["instance_id"] != instance_id or receipt["offset"] != payload["offset"]
                or reply["replayed_receipt"] is not previous
                or receipt["outcomes"] != ["applied"] * len(payload["events"])):
            raise RuntimeError("RowVane did not confirm the expected PostgreSQL outbox batch")

    if offset and high_water == offset:
        submit(batch(source_id, position, offset, outbox["previous"], status["limits"], expected), True)

    while position < (outbox["position"] if target_position is None else target_position):
        next_position, next_offset = position + 1, offset + 1
        payload = batch(source_id, next_position, next_offset, outbox["next"], status["limits"], expected)
        submit(payload, next_offset == high_water)
        advanced = checked(f"""
            WITH advanced AS (
                UPDATE {schema}.consumer c
                SET confirmed_position = {next_position}, rowvane_offset = {next_offset}
                FROM {schema}.feed f
                WHERE f.feed_id = '{source_id}' AND f.position >= {next_position}
                  AND c.feed_id = f.feed_id AND c.instance_id = '{instance_id}' AND c.table_id = '{table_id}'
                  AND c.confirmed_position = {position} AND c.rowvane_offset = {offset}
                RETURNING 1
            ) SELECT to_json(count(*) = 1) FROM advanced;
        """)
        if advanced is not True:
            raise RuntimeError("The PostgreSQL outbox cursor changed during delivery")
        progress({"source_id": source_id, "confirmed_position": str(next_position), "rowvane_offset": str(next_offset)})
        outbox = read_outbox(checked, outbox_schema=outbox_schema)
        position, offset = cursor_position(outbox, source_id, instance_id, table_id)
        if (position, offset) != (next_position, next_offset):
            raise RuntimeError("The PostgreSQL outbox cursor changed after delivery")

    if prune_confirmed and position:
        # The current position is still needed to verify RowVane's retained receipt.
        cleaned = checked(f"""
            WITH confirmed AS MATERIALIZED (
                SELECT confirmed_position FROM {schema}.consumer
                WHERE singleton AND feed_id = '{source_id}' AND instance_id = '{instance_id}'
                  AND table_id = '{table_id}' AND confirmed_position = {position} AND rowvane_offset = {offset}
                FOR UPDATE
            ), expired AS (
                SELECT log.position, log.id FROM {schema}.change_log log, confirmed
                WHERE log.position < confirmed.confirmed_position
                ORDER BY log.position, log.id LIMIT 1000
            ), removed AS (
                DELETE FROM {schema}.change_log log USING expired
                WHERE log.position = expired.position AND log.id = expired.id
            )
            SELECT to_json(EXISTS (SELECT 1 FROM confirmed));
        """)
        if cleaned is not True:
            raise RuntimeError("The PostgreSQL outbox cursor changed during history cleanup")

    return {"source_id": source_id, "confirmed_position": str(position), "rowvane_offset": str(offset)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-dir", type=Path, help="RowVane directory containing session.json")
    parser.add_argument("--table-id", help="Matching RowVane table UUID")
    parser.add_argument("--mapped", action="store_true", help="Follow an explicitly mapped PostgreSQL table")
    parser.add_argument("--outbox-schema", metavar="NAME",
                        help="Installed outbox schema for a mapped feed (default: rowvane_orders)")
    parser.add_argument("--psql", default="psql", help="Path to psql. Connection settings come from libpq.")
    parser.add_argument("--once", action="store_true", help="Drain pending transactions and exit")
    parser.add_argument("--inspect", action="store_true", help="Read the outbox and RowVane positions once")
    parser.add_argument("--extract-snapshot", type=Path, metavar="PROJECTION_JSON",
                        help="Extract one reviewed PostgreSQL projection using SELECT-only access")
    parser.add_argument("--audit", action="store_true", help="Compare one caught-up named mapped feed with its RowVane table")
    parser.add_argument("--audit-max-rows", type=int, metavar="N",
                        help=f"Maximum rows per side, or per range with --audit-split-points (default {MAX_AUDIT_ROWS})")
    parser.add_argument("--audit-columns", action="store_true", help="Include counts of differing values by mapped column")
    parser.add_argument("--audit-after-key", type=Path, metavar="FILE", help="Start after a typed primary key in a single-feed audit")
    parser.add_argument("--audit-through-key", type=Path, metavar="FILE", help="Include rows through a typed primary key in a single-feed audit")
    parser.add_argument("--audit-split-points", type=Path, metavar="FILE",
                        help="Audit adjacent ranges using an ordered private JSON split plan in a single-feed audit")
    parser.add_argument("--audit-wait", type=int, metavar="SECONDS", help="Wait for separate watchers to deliver a checked audit cut")
    parser.add_argument("--prepare-catalog", metavar="TABLE_NAME",
                        help="Print a catalog manifest from the checked PostgreSQL mapping")
    parser.add_argument("--prepare-requirements", action="store_true",
                        help="Print wait-source requirements for the selected named feeds")
    grouped = parser.add_mutually_exclusive_group()
    grouped.add_argument("--prepare-catalog-group", type=Path, metavar="FEEDS_JSON",
                         help="Prepare one catalog from a JSON plan of named PostgreSQL feeds")
    grouped.add_argument("--inspect-group", type=Path, metavar="FEEDS_JSON",
                         help="Inspect the same named feeds at one checked RowVane cut")
    grouped.add_argument("--audit-group", type=Path, metavar="FEEDS_JSON",
                         help="Compare the named mapped feeds at one checked RowVane cut")
    grouped.add_argument("--prepare-requirements-group", type=Path, metavar="FEEDS_JSON",
                         help="Prepare wait-source requirements from the grouped feed plan")
    grouped.add_argument("--drain-group", type=Path, metavar="FEEDS_JSON",
                         help="Drain each named feed once through its checked position")
    parser.add_argument("--feed", action="append", default=[], type=requirement_feed, metavar="SCHEMA=TABLE_UUID",
                        help="Named feed and RowVane table for --prepare-requirements (repeat for each feed)")
    parser.add_argument("--output", type=Path, metavar="NEW_PATH",
                        help="Save grouped output or requirements to a new owner-only file, or an extract to a new directory")
    parser.add_argument("--prune-confirmed", action="store_true",
                        help="Remove up to 1000 older confirmed rows after verifying the latest receipt")
    options = parser.parse_args()
    plan_path = (options.prepare_catalog_group or options.inspect_group or options.audit_group
                 or options.prepare_requirements_group or options.drain_group)
    if options.extract_snapshot is not None:
        if (options.output is None or options.runtime_dir is not None or options.table_id is not None
                or options.mapped or options.outbox_schema is not None or options.once or options.inspect
                or options.audit or options.prepare_catalog is not None or options.prepare_requirements
                or plan_path is not None or options.feed or options.prune_confirmed or options.audit_columns
                or options.audit_max_rows is not None or options.audit_wait is not None
                or options.audit_after_key is not None or options.audit_through_key is not None
                or options.audit_split_points is not None):
            parser.error("--extract-snapshot requires --output and uses no outbox, runtime or other report modes")
        specification = read_extract_projection(options.extract_snapshot)
        result = extract_snapshot(lambda statement: postgres_extract_query(options.psql, statement), specification, options.output)
        print(json.dumps(result), flush=True)
        return
    targets = None
    if plan_path is not None:
        if (options.table_id is not None or options.mapped or options.outbox_schema is not None or options.feed
                or options.once or options.inspect or options.audit or options.prune_confirmed or options.prepare_catalog is not None
                or options.prepare_requirements):
            parser.error("use the grouped feed plan without single-feed selectors or other modes")
        if options.prepare_catalog_group is not None and options.runtime_dir is not None:
            parser.error("--prepare-catalog-group reads PostgreSQL only and uses no --runtime-dir")
        if options.prepare_catalog_group is None and options.runtime_dir is None:
            parser.error("grouped inspection, audits, report requirements and delivery need --runtime-dir")
        if options.drain_group is not None and options.output is not None:
            parser.error("--drain-group reports delivery to stdout; use --inspect-group to save a report")
        targets = read_feed_plan(plan_path)
    elif options.prepare_requirements:
        if (options.table_id is not None or options.mapped or options.outbox_schema is not None
                or options.once or options.inspect or options.audit or options.prune_confirmed or options.prepare_catalog is not None):
            parser.error("--prepare-requirements uses --feed without other outbox modes or selectors")
        try:
            check_requirements_selection(options.feed)
        except ValueError as error:
            parser.error(str(error))
    else:
        if options.feed or (options.output is not None and not options.audit):
            parser.error("--feed requires --prepare-requirements, and --output needs a report mode")
        if options.table_id is None:
            parser.error("--table-id is required")
    if options.outbox_schema is None:
        options.outbox_schema = DEFAULT_OUTBOX_SCHEMA
    try:
        schema_identifier(options.outbox_schema)
    except ValueError as error:
        parser.error(str(error))
    if options.outbox_schema != DEFAULT_OUTBOX_SCHEMA and not options.mapped:
        parser.error("a custom --outbox-schema requires --mapped")
    if options.inspect and options.prune_confirmed:
        parser.error("choose inspection or history pruning")
    if options.audit and (not options.mapped or options.outbox_schema == DEFAULT_OUTBOX_SCHEMA or options.inspect
                          or options.once or options.prune_confirmed or options.prepare_catalog is not None):
        parser.error("--audit needs one named mapped feed and no delivery or inspection mode")
    auditing = options.audit or options.audit_group is not None
    if options.audit_max_rows is not None and (
            not auditing or not 1 <= options.audit_max_rows <= MAX_AUDIT_ROWS):
        parser.error(f"--audit-max-rows requires an audit and a value between 1 and {MAX_AUDIT_ROWS}")
    if options.audit_columns and not auditing:
        parser.error("--audit-columns requires --audit or --audit-group")
    if options.audit_wait is not None and (
            not auditing or not 1 <= options.audit_wait <= MAX_AUDIT_WAIT_SECONDS):
        parser.error(f"--audit-wait requires an audit and a duration between 1 and {MAX_AUDIT_WAIT_SECONDS} seconds")
    if (options.audit_after_key is not None or options.audit_through_key is not None) and not options.audit:
        parser.error("typed key bounds require a single-feed --audit")
    if options.audit_split_points is not None and (not options.audit or options.audit_after_key is not None
                                                    or options.audit_through_key is not None):
        parser.error("--audit-split-points requires a single-feed --audit without explicit key bounds")
    after = None if options.audit_after_key is None else read_audit_key(options.audit_after_key)
    through = None if options.audit_through_key is None else read_audit_key(options.audit_through_key)
    split_points = None if options.audit_split_points is None else read_audit_split_points(options.audit_split_points)
    one_shot = options.once or options.inspect or options.audit or options.prepare_requirements or plan_path is not None
    deadline = None if options.audit_wait is None else time.monotonic() + options.audit_wait

    def pg(statement):
        return postgres_query(options.psql, statement, audit=auditing, timeout=audit_read_timeout(deadline, 30))

    def emit(result, destination=None, *, bounded=False):
        line = json.dumps(result) + "\n"
        if bounded and len(line) > MAX_FEED_DOCUMENT_BYTES:
            raise RuntimeError("the grouped feed document exceeds 1 MiB")
        if destination is not None:
            save_requirements(destination, line)
        print(line, end="", flush=True)

    if options.prepare_catalog_group is not None:
        emit(prepare_catalog_group(pg, targets), options.output, bounded=True)
        return
    if options.prepare_catalog is not None:
        if not options.mapped:
            parser.error("--prepare-catalog requires --mapped")
        if options.runtime_dir is not None or options.once or options.inspect or options.prune_confirmed:
            parser.error("--prepare-catalog is a separate mode without runtime, watching, inspection or pruning")
        emit(prepare_catalog(pg, options.table_id, options.prepare_catalog, outbox_schema=options.outbox_schema))
        return
    if options.runtime_dir is None:
        parser.error("--runtime-dir is required")

    while True:
        try:
            session = json.loads((options.runtime_dir / "session.json").read_text(encoding="utf-8"))

            def send(method, path, payload=None):
                limits = {"max_bytes": MAX_FEED_DOCUMENT_BYTES, "timeout": audit_read_timeout(deadline, 5)} if auditing else {}
                with audit_http_deadline(deadline):
                    status, document = request(session, method, path, payload, **limits)
                if status == 401:
                    raise ConnectionError("RowVane session changed")
                if status != 200:
                    error = document.get("error", {})
                    code = error.get("code", "UNKNOWN_ERROR")
                    if auditing and code == "TABLE_CUT_CHANGED":
                        raise OutboxCutMoved("RowVane moved during the mapped audit; rerun the entire audit")
                    message = f"RowVane {method} {path} returned {status} ({code})"
                    if not one_shot and error.get("retryable") is True:
                        # Reopen from both durable positions before deciding whether to send again.
                        raise ConnectionError(message)
                    raise RuntimeError(message)
                return document

            if options.prepare_requirements:
                emit(report_requirements(pg, send, options.feed), options.output)
                return
            if options.prepare_requirements_group is not None:
                feeds = [(target["schema"], target["table_id"]) for target in targets]
                names = {target["table_id"]: target["table_name"] for target in targets}
                emit(report_requirements(pg, send, feeds, expected_names=names), options.output, bounded=True)
                return
            if options.inspect_group is not None:
                emit(inspect_group(pg, send, targets), options.output, bounded=True)
                return
            if options.drain_group is not None:
                emit(drain_group(pg, send, targets), bounded=True)
                return
            if options.inspect:
                emit(inspect_outbox(pg, send, options.table_id, mapped=options.mapped, outbox_schema=options.outbox_schema))
                return
            if auditing:
                maximum = options.audit_max_rows or MAX_AUDIT_ROWS

                @contextmanager
                def open_rows(path, payload):
                    timeout = audit_read_timeout(deadline, 5)
                    with audit_http_deadline(deadline), open_response(session, "POST", path, payload, timeout=timeout) as reply:
                        yield reply

                if split_points is not None:
                    result = audit_adjacent_ranges(pg, send, options.table_id, outbox_schema=options.outbox_schema,
                                                   split_points=split_points, max_rows=maximum, open_rows=open_rows,
                                                   include_columns=options.audit_columns, deadline=deadline)
                    emit(result, options.output, bounded=True)
                    return

                def check(observe_postgres=None):
                    if options.audit_group is not None:
                        return audit_group(pg, send, targets, max_rows=maximum, observe_postgres=observe_postgres,
                                           include_columns=options.audit_columns)
                    return audit_outbox(pg, send, options.table_id, outbox_schema=options.outbox_schema,
                                        max_rows=maximum, after=after, through=through,
                                        observe_postgres=observe_postgres, open_rows=open_rows,
                                        include_columns=options.audit_columns)

                result = wait_for_audit(check, deadline) if deadline is not None else check()
                emit(result, options.output, bounded=True)
                return
            result = drain(pg, send, options.table_id, progress=emit if not options.once else lambda _: None,
                           prune_confirmed=options.prune_confirmed, mapped=options.mapped,
                           outbox_schema=options.outbox_schema)
            if options.once:
                emit(result)
                return
        except (OutboxCutMoved, ConnectionError, TimeoutError, FileNotFoundError, http.client.HTTPException):
            if one_shot:
                raise
        time.sleep(1)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError, http.client.HTTPException) as error:
        sys.exit(str(error))
