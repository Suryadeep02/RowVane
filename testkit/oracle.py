"""Independent, development-only SQL recomputation worker. Not an engine backend."""
import json
import os
import sys
import re
from collections import Counter
from decimal import Decimal

if (__name__ == "__main__" and sys.platform.startswith("linux")
        and os.environ.get("MALLOC_ARENA_MAX") != "1"):
    # glibc's per-thread reservations can exhaust the worker's address-space limit.
    os.execve(sys.executable, sys.orig_argv, {**os.environ, "MALLOC_ARENA_MAX": "1"})

import duckdb

MAX_MESSAGE_BYTES = 16 * 1024 * 1024
MAX_ROWS = 250_000
TYPES = {"int64": "BIGINT", "text": "VARCHAR", "bool": "BOOLEAN", "timestamp_utc": "BIGINT"}


class ProtocolError(ValueError):
    def __init__(self, code):
        self.code = code


def fail(code="INVALID_INPUT"):
    raise ProtocolError(code)


def fields(value, names):
    if type(value) is not dict or set(value) != set(names):
        fail()


def quote(name):
    if type(name) is not str or not name or "\0" in name or len(name.encode()) > 16_384:
        fail()
    return '"' + name.replace('"', '""') + '"'


def integer(text, bits):
    if type(text) is not str or not re.fullmatch(r"0|-?[1-9][0-9]*", text):
        fail()
    value = int(text)
    if not -(1 << (bits - 1)) <= value < (1 << (bits - 1)):
        fail()
    return value


def decimal_type(kind, max_precision):
    match = re.fullmatch(r"decimal\(([1-9][0-9]?),([0-9])\)", kind) if type(kind) is str else None
    if match:
        precision, scale = map(int, match.groups())
        if scale <= precision <= max_precision:
            return precision, scale
    return None


def decimal_value(raw, precision, scale):
    if type(raw) is not str or len(raw) > 40:
        fail()
    match = re.fullmatch(r"(-?)(0|[1-9][0-9]*)(?:\.([0-9]+))?", raw)
    if not match:
        fail()
    sign, whole, fraction = match.groups()
    fraction = fraction or ""
    unscaled = (whole + fraction).lstrip("0")
    if len(fraction) != scale or len(unscaled) > precision or (sign and not unscaled):
        fail()
    return Decimal(raw)


def scalar(value, column):
    fields(value, ("type", "value"))
    if value["type"] != column["data_type"]:
        fail()
    raw = value["value"]
    if raw is None:
        if not column["nullable"]:
            fail()
        return None
    if value["type"] in ("int64", "timestamp_utc"):
        return integer(raw, 64)
    if value["type"] == "text":
        if type(raw) is not str or len(raw.encode()) > 16_384:
            fail()
        return raw
    if value["type"] == "bool" and type(raw) is bool:
        return raw
    kind = decimal_type(value["type"], 28)
    if kind:
        return decimal_value(raw, *kind)
    fail()


def duplicate_checked(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            fail()
        result[key] = value
    return result


def no_float(_value):
    fail()


def decode_line(line):
    if len(line) > MAX_MESSAGE_BYTES:
        fail()
    return json.loads(line, object_pairs_hook=duplicate_checked,
                      parse_float=no_float, parse_constant=no_float)


class Oracle:
    def __init__(self):
        self.connection = None
        self.signature = None

    def connect(self):
        if duckdb.__version__ != "2.0.0":
            fail("CHECKER_VERSION")
        self.connection = duckdb.connect(":memory:", config={
            "enable_external_access": "false",
            "autoinstall_known_extensions": "false",
            "autoload_known_extensions": "false",
            "max_temp_directory_size": "0B",
            "memory_limit": "128MB", "threads": "1",
        })
        self.connection.execute("SET lock_configuration=true")

    def load(self, tables):
        if type(tables) is not list or len(tables) > 16:
            fail()
        normalized, names, row_count = [], set(), 0
        for table in tables:
            fields(table, ("id", "name", "schema", "rows"))
            quote(table["name"])
            if table["name"].casefold() in names:
                fail("UNSUPPORTED_COMPARISON")
            names.add(table["name"].casefold())
            schema = table["schema"]
            fields(schema, ("columns", "primary_key"))
            columns, primary_key = schema["columns"], schema["primary_key"]
            if type(columns) is not list or not columns or len(columns) > 16_384:
                fail()
            if type(primary_key) is not int or not 0 <= primary_key < len(columns):
                fail()
            column_names = set()
            for column in columns:
                fields(column, ("name", "data_type", "nullable"))
                quote(column["name"])
                kind = column["data_type"]
                if (type(kind) is not str or (kind not in TYPES and not decimal_type(kind, 28))
                        or type(column["nullable"]) is not bool):
                    fail()
                if column["name"].casefold() in column_names:
                    fail("UNSUPPORTED_COMPARISON")
                column_names.add(column["name"].casefold())
            key_column = columns[primary_key]
            if key_column["nullable"] or key_column["data_type"] not in ("int64", "text"):
                fail()
            if type(table["rows"]) is not list:
                fail()
            row_count += len(table["rows"])
            if row_count > MAX_ROWS:
                fail("CHECKER_LIMIT")
            rows, keys = [], set()
            for row in table["rows"]:
                if type(row) is not list or len(row) != len(columns):
                    fail()
                values = [scalar(v, c) for v, c in zip(row, columns)]
                if values[primary_key] in keys:
                    fail()
                keys.add(values[primary_key])
                rows.append(values)
            normalized.append((table["name"], schema, rows))
        signature = json.dumps([(name, schema) for name, schema, _ in normalized], sort_keys=True)
        if self.connection is None or signature != self.signature:
            self.close()
            self.connect()
            for name, schema, _ in normalized:
                definitions = [quote(c["name"]) + " " + TYPES.get(c["data_type"], c["data_type"].upper()) +
                    (" NOT NULL" if not c["nullable"] else "") for c in schema["columns"]]
                definitions.append("PRIMARY KEY (" + quote(schema["columns"][schema["primary_key"]]["name"]) + ")")
                self.connection.execute("CREATE TABLE " + quote(name) + " (" + ",".join(definitions) + ")")
            self.signature = signature
        for name, schema, rows in normalized:
            self.connection.execute("DELETE FROM " + quote(name))
            if rows:
                self.connection.executemany("INSERT INTO " + quote(name) + " VALUES (" +
                    ",".join("?" for _ in schema["columns"]) + ")", rows)

    def query(self, query):
        fields(query, ("id", "sql", "types"))
        sql, types = query["sql"], query["types"]
        if type(sql) is not str or len(sql.encode()) > 32_768 or type(types) is not list or len(types) > 2_000:
            fail()
        if any(type(t) is not str for t in types):
            fail()
        statements = self.connection.extract_statements(sql)
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            fail("INVALID_QUERY")
        cursor = self.connection.execute(sql)
        compatible = {kind: {database_type} for kind, database_type in TYPES.items()}
        compatible["int128"] = {"BIGINT", "HUGEINT"}
        decimals = [decimal_type(kind, 38) for kind in types]
        if len(cursor.description) != len(types) or any(
                str(column[1]) not in ({kind.upper()} if decimal else compatible.get(kind, set()))
                for column, kind, decimal in zip(cursor.description, types, decimals)):
            fail("ORACLE_TYPE_MISMATCH")
        columns = [{"name": c[0], "type": t} for c, t in zip(cursor.description, types)]
        bag, rows_seen, retained_bytes = Counter(), 0, 0
        while True:
            rows = cursor.fetchmany(64)
            if not rows:
                break
            for row in rows:
                rows_seen += 1
                if rows_seen > MAX_ROWS:
                    fail("CHECKER_LIMIT")
                values = []
                for value, kind, decimal in zip(row, types, decimals):
                    if value is not None:
                        if kind in ("int64", "int128", "timestamp_utc"):
                            if type(value) is not int:
                                fail("ORACLE_TYPE_MISMATCH")
                            value = str(value)
                            integer(value, 128 if kind == "int128" else 64)
                        elif kind == "bool" and type(value) is not bool:
                            fail("ORACLE_TYPE_MISMATCH")
                        elif kind == "text" and (type(value) is not str or len(value.encode()) > 16_384):
                            fail("ORACLE_TYPE_MISMATCH")
                        elif decimal:
                            if type(value) is not Decimal:
                                fail("ORACLE_TYPE_MISMATCH")
                            value = format(value, f".{decimal[1]}f")
                            decimal_value(value, *decimal)
                    values.append({"type": kind, "value": value})
                key = json.dumps(values, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
                if key not in bag:
                    retained_bytes += len(key.encode()) + 80
                    if retained_bytes > MAX_MESSAGE_BYTES:
                        fail("CHECKER_LIMIT")
                bag[key] += 1
        return {"id": query["id"], "columns": columns, "rows": [
            {"values": json.loads(key), "multiplicity": str(bag[key])} for key in sorted(bag)
        ]}

    def evaluate(self, payload):
        try:
            fields(payload, ("tables", "queries"))
            if type(payload["queries"]) is not list or len(payload["queries"]) > 16:
                fail()
            self.load(payload["tables"])
            results = [self.query(q) for q in payload["queries"]]
            return {"outcome": "ok", "version": duckdb.__version__, "results": results}
        except ProtocolError as error:
            return {"outcome": "checker_error", "code": error.code, "version": duckdb.__version__}
        except duckdb.PermissionException:
            return {"outcome": "checker_error", "code": "PERMISSION_DENIED", "version": duckdb.__version__}
        except duckdb.Error:
            return {"outcome": "checker_error", "code": "CHECKER_ERROR", "version": duckdb.__version__}
        except (ValueError, TypeError, KeyError, RecursionError):
            return {"outcome": "checker_error", "code": "INVALID_INPUT", "version": duckdb.__version__}

    def close(self):
        if self.connection is not None:
            self.connection.close()
        self.connection, self.signature = None, None


def main():
    # This worker receives trusted test fixtures, never raw public-console SQL.
    # The parent owns timeout/termination; native resource caps add containment.
    try:
        import resource
        resource.setrlimit(resource.RLIMIT_CPU, (60, 60))
        if sys.platform.startswith("linux"):
            resource.setrlimit(resource.RLIMIT_AS, (1 << 30, 1 << 30))
    except (ImportError, ValueError, OSError):
        print(json.dumps({"outcome": "checker_error", "code": "RESOURCE_SETUP"}), flush=True)
        return
    oracle = Oracle()
    try:
        while True:
            line = sys.stdin.buffer.readline(MAX_MESSAGE_BYTES + 1)
            if not line:
                break
            if len(line) > MAX_MESSAGE_BYTES:
                print(json.dumps({"outcome": "checker_error", "code": "CHECKER_LIMIT"}), flush=True)
                break
            try:
                envelope = decode_line(line)
                fields(envelope, ("request_id", "payload"))
                integer(envelope["request_id"], 64)
                response = oracle.evaluate(envelope["payload"])
                response["request_id"] = envelope["request_id"]
            except Exception:
                response = {"outcome": "checker_error", "code": "INVALID_INPUT"}
            encoded = json.dumps(response, allow_nan=False, ensure_ascii=False)
            if len(encoded.encode()) > MAX_MESSAGE_BYTES:
                encoded = json.dumps({"outcome": "checker_error", "code": "CHECKER_LIMIT"})
            print(encoded, flush=True)
    finally:
        oracle.close()


if __name__ == "__main__":
    main()
