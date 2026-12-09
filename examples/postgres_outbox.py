"""Follow the live PostgreSQL outbox installed by postgres_outbox.sql."""

import argparse
import errno
from hashlib import sha256
import http.client
import json
import os
import re
import stat
from pathlib import Path
import subprocess
import sys
import time
from uuid import UUID, uuid4

from revenue_integration import request


ORDERS_COLUMNS = (("id", "int64", False), ("customer_id", "int64", False), ("amount_minor", "int64", True))
MAX_CAPTURE_TEXT_CHARS = 32
MAX_CAPTURE_TEXT_BYTES = 12 * MAX_CAPTURE_TEXT_CHARS
UUID_TEXT_BYTES = 36
UUID_TEXT = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
DEFAULT_OUTBOX_SCHEMA = "rowvane_orders"
MAX_REQUIREMENT_FEEDS = 8
MAX_FEED_DOCUMENT_BYTES = 1_048_576


class OutboxCutMoved(RuntimeError):
    pass


class OutboxCursorAdvanced(RuntimeError):
    pass


def schema_identifier(name):
    if re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", name) is None:
        raise ValueError("outbox schema must be a lowercase PostgreSQL identifier of at most 63 bytes")
    return name if name == DEFAULT_OUTBOX_SCHEMA else f'"{name}"'


def pin_mapped_projection(schema):
    return f"DO $check$ BEGIN PERFORM {schema}.checked_projection(); END $check$;"


def postgres_query(psql, statement):
    environment = dict(os.environ)
    options = environment.get("PGOPTIONS", "")
    environment["PGOPTIONS"] = f"{options} -c search_path=pg_catalog,pg_temp -c client_encoding=UTF8".strip()
    environment["PGCLIENTENCODING"] = "UTF8"
    environment.setdefault("PGCONNECT_TIMEOUT", "5")
    try:
        result = subprocess.run([psql, "-XqAt", "--no-password", "--set=ON_ERROR_STOP=1", "--command", statement],
                                capture_output=True, encoding="utf-8", timeout=30, env=environment)
    except FileNotFoundError:
        raise RuntimeError("PostgreSQL client psql was not found") from None
    except subprocess.TimeoutExpired:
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


def outbox_select(schema, *, inspection, mapped):
    fields = ""
    consumer = f"CROSS JOIN {schema}.consumer c"
    if inspection:
        fields += f"'mapped', to_regclass('{schema}.capture_mapping') IS NOT NULL,"
        if mapped:
            fields += f"'projection', {schema}.checked_projection(),"
        consumer = f"LEFT JOIN {schema}.consumer c ON c.singleton"
    return f"""
        SELECT jsonb_build_object(
            {fields}
            'feed_id', f.feed_id, 'position', f.position, 'cursor', to_jsonb(c),
            'previous', (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM (
                SELECT id, image FROM {schema}.change_log
                WHERE position = c.confirmed_position ORDER BY id LIMIT 1001
            ) r),
            'next', (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM (
                SELECT id, image FROM {schema}.change_log
                WHERE position = c.confirmed_position + 1 ORDER BY id LIMIT 1001
            ) r)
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


def read_feed_plan(path):
    def unique_fields(pairs):
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ValueError("the feed plan repeats a JSON field")
        return fields

    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as plan:
        if not stat.S_ISREG(os.fstat(plan.fileno()).st_mode):
            raise ValueError("the feed plan must be a regular file")
        contents = plan.read(MAX_FEED_DOCUMENT_BYTES + 1)
    if len(contents) > MAX_FEED_DOCUMENT_BYTES:
        raise ValueError("the feed plan exceeds 1 MiB")
    try:
        document = json.loads(contents.decode("utf-8"), object_pairs_hook=unique_fields)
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


def observe_outbox_at_cut(outbox, read, table_id, catalog, inventory, *, mapped, named):
    instance_id = inventory["instance_id"]
    commit = int(inventory["published_commit"])
    if outbox["mapped"] is not mapped:
        raise RuntimeError("This PostgreSQL feed has an explicit table mapping; start the adapter with --mapped")
    columns = projection_columns(outbox["projection"]) if mapped else ORDERS_COLUMNS
    source_id = str(UUID(outbox["feed_id"]))
    head = outbox["position"]
    if type(head) is not int or not 0 <= head < (1 << 63):
        raise RuntimeError("PostgreSQL returned an invalid outbox head")

    confirmed = cursor_position(outbox, source_id, instance_id, table_id)[0] if outbox["cursor"] is not None else None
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
        if remote["published_commit"] != inventory["published_commit"]:
            raise OutboxCutMoved("RowVane metadata moved during outbox inspection; rerun the same command")
        summary = related[0]["partitions"][0]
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
    parser.add_argument("--prepare-catalog", metavar="TABLE_NAME",
                        help="Print a catalog manifest from the checked PostgreSQL mapping")
    parser.add_argument("--prepare-requirements", action="store_true",
                        help="Print wait-source requirements for the selected named feeds")
    grouped = parser.add_mutually_exclusive_group()
    grouped.add_argument("--prepare-catalog-group", type=Path, metavar="FEEDS_JSON",
                         help="Prepare one catalog from a JSON plan of named PostgreSQL feeds")
    grouped.add_argument("--inspect-group", type=Path, metavar="FEEDS_JSON",
                         help="Inspect the same named feeds at one checked RowVane cut")
    grouped.add_argument("--prepare-requirements-group", type=Path, metavar="FEEDS_JSON",
                         help="Prepare wait-source requirements from the grouped feed plan")
    grouped.add_argument("--drain-group", type=Path, metavar="FEEDS_JSON",
                         help="Drain each named feed once through its checked position")
    parser.add_argument("--feed", action="append", default=[], type=requirement_feed, metavar="SCHEMA=TABLE_UUID",
                        help="Named feed and RowVane table for --prepare-requirements (repeat for each feed)")
    parser.add_argument("--output", type=Path, metavar="NEW_PATH",
                        help="Save grouped output or requirements to a new owner-only file")
    parser.add_argument("--prune-confirmed", action="store_true",
                        help="Remove up to 1000 older confirmed rows after verifying the latest receipt")
    options = parser.parse_args()
    plan_path = options.prepare_catalog_group or options.inspect_group or options.prepare_requirements_group or options.drain_group
    targets = None
    if plan_path is not None:
        if (options.table_id is not None or options.mapped or options.outbox_schema is not None or options.feed
                or options.once or options.inspect or options.prune_confirmed or options.prepare_catalog is not None
                or options.prepare_requirements):
            parser.error("use the grouped feed plan without single-feed selectors or other modes")
        if options.prepare_catalog_group is not None and options.runtime_dir is not None:
            parser.error("--prepare-catalog-group reads PostgreSQL only and uses no --runtime-dir")
        if options.prepare_catalog_group is None and options.runtime_dir is None:
            parser.error("grouped inspection, report requirements and delivery need --runtime-dir")
        if options.drain_group is not None and options.output is not None:
            parser.error("--drain-group reports delivery to stdout; use --inspect-group to save a report")
        targets = read_feed_plan(plan_path)
    elif options.prepare_requirements:
        if (options.table_id is not None or options.mapped or options.outbox_schema is not None
                or options.once or options.inspect or options.prune_confirmed or options.prepare_catalog is not None):
            parser.error("--prepare-requirements uses --feed without other outbox modes or selectors")
        try:
            check_requirements_selection(options.feed)
        except ValueError as error:
            parser.error(str(error))
    else:
        if options.feed or options.output is not None:
            parser.error("--feed and --output require --prepare-requirements")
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
    one_shot = options.once or options.inspect or options.prepare_requirements or plan_path is not None

    def pg(statement):
        return postgres_query(options.psql, statement)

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
                status, document = request(session, method, path, payload)
                if status == 401:
                    raise ConnectionError("RowVane session changed")
                if status != 200:
                    error = document.get("error", {})
                    code = error.get("code", "UNKNOWN_ERROR")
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
