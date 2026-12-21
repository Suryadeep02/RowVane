#!/usr/bin/env python3
"""Check a report against synthetic business cases in a disposable RowVane workspace."""

import argparse
from collections import Counter
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from hashlib import sha256
import http.client
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
from uuid import uuid4

if __package__:
    from .draft_report import (
        DraftError, QUESTION_LIMIT, REASONING_EFFORTS, SCHEMA_LIMIT, call_openai,
        check_model, check_private_output, read_schema, read_text, structured_response,
    )
    from .revenue_integration import open_response, request, verify_export, wait_for_session
else:
    from draft_report import (
        DraftError, QUESTION_LIMIT, REASONING_EFFORTS, SCHEMA_LIMIT, call_openai,
        check_model, check_private_output, read_schema, read_text, structured_response,
    )
    from revenue_integration import open_response, request, verify_export, wait_for_session


SUITE_FORMAT = "rowvane-report-rehearsal-v1"
RESULT_FORMAT = "rowvane-report-rehearsal-result-v1"
SUITE_LIMIT = 64 * 1024
RESULT_LIMIT = 8 * 1024 * 1024
MAX_CASES = 4
MAX_STEPS = 4
MAX_MUTATIONS = 16
MAX_ROWS = 128
MAX_CELL_BYTES = 1024
MAX_MULTIPLICITY = (1 << 127) - 1
CUT_FIELDS = ("instance_id", "run_id", "published_commit")
POSITIVE = re.compile(r"[1-9][0-9]{0,38}")
INTEGER = re.compile(r"0|-?[1-9][0-9]{0,38}")


class TrialRefusal(DraftError):
    """A synthetic variant exceeded a known bound or failed a domain check."""


def canonical(document):
    return json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def digest(document):
    return sha256(canonical(document)).hexdigest()


def fields(item, names, label):
    if not isinstance(item, dict) or item.keys() != set(names.split()):
        raise DraftError(f"Invalid fields in {label}; expected {names}.")


def bounded_list(items, limit, label, minimum=0):
    if not isinstance(items, list) or not minimum <= len(items) <= limit:
        raise DraftError(f"{label} must contain {minimum} to {limit} items.")


def small_text(value, limit):
    return isinstance(value, str) and "\x00" not in value and len(value.encode("utf-8")) <= limit


def unique_names(items):
    names = [item["name"] for item in items]
    if len(set(names)) != len(names):
        raise DraftError("Choose distinct names for cases and for steps within each case.")


def cell(column, value, *, observed=False):
    kind = column["type"]
    if value is None:
        valid = column["nullable"]
    elif kind == "bool":
        valid = type(value) is bool
    elif kind == "text":
        valid = (isinstance(value, str) and len(value.encode("utf-8")) <= 16_384
                 if observed else small_text(value, MAX_CELL_BYTES))
    elif kind in ("int64", "int128", "timestamp_utc"):
        bits = 128 if kind == "int128" else 64
        valid = (isinstance(value, str) and INTEGER.fullmatch(value)
                 and -(1 << (bits - 1)) <= int(value) < (1 << (bits - 1)))
    else:
        precision, scale = map(int, kind.removeprefix("decimal(").removesuffix(")").split(","))
        pattern = r"-?(?:0|[1-9][0-9]{0,37})" + (rf"\.[0-9]{{{scale}}}" if scale else "")
        valid = (isinstance(value, str) and re.fullmatch(pattern, value)
                 and abs(int(value.replace(".", ""))) < 10 ** precision
                 and not (value.startswith("-") and int(value.replace(".", "")) == 0))
    if not valid:
        raise DraftError("A synthetic value does not match its column type, nullability or size limit.")
    return {"type": kind, "value": value}


def values(columns, row):
    if not isinstance(row, list) or len(row) != len(columns):
        raise DraftError("Synthetic rows and keys must match the appropriate column order and width.")
    return [cell(column, value) for column, value in zip(columns, row)]


def mutations(items, tables, *, seed=False):
    bounded_list(items, MAX_MUTATIONS, "Mutations", minimum=0 if seed else 1)
    for item in items:
        fields(item, "op table values", "mutation")
        op, name = item["op"], item["table"]
        if not isinstance(name, str) or name not in tables:
            raise DraftError("A mutation refers to an unknown table.")
        if op != "upsert" and (seed or op != "delete"):
            raise DraftError("Use upsert for seeds and upsert or delete for changes.")
        columns = tables[name]["columns"]
        if op == "delete":
            columns = [column for column in columns if column["name"] == tables[name]["primary_key"]]
        values(columns, item["values"])


def multiplicity(value, *, field="A multiplicity"):
    if not isinstance(value, str) or not POSITIVE.fullmatch(value):
        raise DraftError(f"{field} must be a positive decimal string with 1 to 39 ASCII digits and no leading zeros.")
    count = int(value)
    if count > MAX_MULTIPLICITY:
        raise DraftError(f"{field} must be no greater than {MAX_MULTIPLICITY}.")
    return count


def expected_bag(rows, columns=None, *, path="expected"):
    bounded_list(rows, MAX_ROWS, "Expected distinct rows")
    if columns is not None:
        # An expectation can require NULL even when the query under test excludes it.
        columns = [{**column, "nullable": True} for column in columns]
    bag = Counter()
    for index, row in enumerate(rows):
        fields(row, "values multiplicity", "expected row")
        weight, payload = row["multiplicity"], row["values"]
        if columns is not None:
            values(columns, payload)
        elif not isinstance(payload, list) or not all(
            value is None or type(value) is bool or small_text(value, MAX_CELL_BYTES) for value in payload
        ):
            raise DraftError("Expected values must be strings, JSON booleans or null.")
        key = tuple(payload)
        if key in bag:
            raise DraftError("Combine equal expected tuples into one row with their total multiplicity.")
        bag[key] = multiplicity(weight, field=f"{path}[{index}].multiplicity")
    return bag


def validate_suite(suite, tables, columns=None):
    fields(suite, "format cases", "suite")
    if suite["format"] != SUITE_FORMAT:
        raise DraftError("Unsupported report rehearsal format.")
    bounded_list(suite["cases"], MAX_CASES, "Cases", minimum=1)
    for case_index, case in enumerate(suite["cases"]):
        fields(case, "name seed expected steps", "case")
        if not small_text(case["name"], 100) or not case["name"].strip():
            raise DraftError("Give each case a short, nonempty name.")
        mutations(case["seed"], tables, seed=True)
        case_path = f"cases[{case_index}]"
        expected_bag(case["expected"], columns, path=f"{case_path}.expected")
        bounded_list(case["steps"], MAX_STEPS, "Steps")
        for step_index, step in enumerate(case["steps"]):
            fields(step, "name mutations expected retry_after_restart", "step")
            if not small_text(step["name"], 100) or not step["name"].strip():
                raise DraftError("Give each step a short, nonempty name.")
            if type(step["retry_after_restart"]) is not bool:
                raise DraftError("retry_after_restart must be a JSON boolean.")
            mutations(step["mutations"], tables)
            expected_bag(step["expected"], columns, path=f"{case_path}.steps[{step_index}].expected")
        unique_names(case["steps"])
    unique_names(suite["cases"])


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise DraftError("A JSON object repeats a field name.")
    return result


def read_suite(path):
    try:
        return json.loads(read_text(path, SUITE_LIMIT, "suite file"), object_pairs_hook=unique_object)
    except (ValueError, RecursionError):
        raise DraftError("The rehearsal suite must contain a JSON object.") from None


def call(session, method, route, payload=None):
    status, result = request(session, method, route, payload, max_bytes=2 * 1024 * 1024, timeout=10)
    if status != 200:
        code = result.get("error", {}).get("code", "UNKNOWN_ERROR")
        message = f"RowVane {method} {route} returned HTTP {status} ({code})."
        if method == "POST" and (route, status, code) in (
            ("/transactions/check", 413, "TRANSACTION_CHECK_LIMIT"),
            ("/transactions/check", 400, "NUMERIC_OVERFLOW"),
            ("/report-snapshots", 413, "RESPONSE_LIMIT"),
            ("/report-snapshots", 503, "SNAPSHOT_LEASE_LIMIT"),
        ):
            raise TrialRefusal(message)
        raise DraftError(message)
    return result


def cut(body):
    return {key: body[key] for key in CUT_FIELDS}


@contextmanager
def serve(daemon, workspace):
    with subprocess.Popen(
        [daemon, "serve", "--service-config", workspace / "config.json"],
        env={"PATH": os.environ.get("PATH", os.defpath)},
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ) as process:
        try:
            yield wait_for_session(workspace / "runtime", process)
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
                    raise DraftError("The temporary RowVane daemon did not stop in time.") from None


@contextmanager
def local_workspace(daemon):
    with tempfile.TemporaryDirectory(prefix="rowvane-report-") as directory:
        workspace = Path(directory) / "workspace"
        subprocess.run(
            [daemon, "init-workspace", "--workspace-dir", workspace],
            env={"PATH": os.environ.get("PATH", os.defpath)},
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            timeout=15, check=True,
        )
        yield workspace


def register_tables(session, tables):
    table_ids = {}
    for name, table in tables.items():
        identifier = table_ids[name] = str(uuid4())
        columns = [{**column, "column_id": str(uuid4())} for column in table["columns"]]
        key = next(column["column_id"] for column in columns if column["name"] == table["primary_key"])
        call(session, "POST", "/catalog/tables", {"table_id": identifier, "definition": {
            "name": name, "primary_key_column_id": key, "columns": columns,
        }})
    return table_ids


def register_catalog(session, tables, sql):
    table_ids = register_tables(session, tables)
    return table_ids, register_view(session, "Rehearsed report", sql, occupied=table_ids)


def register_view(session, name, sql, *, occupied):
    available_name = name
    suffix = 2
    while available_name in occupied:
        available_name = f"{name} {suffix}"
        suffix += 1
    view_id = str(uuid4())
    call(session, "POST", "/catalog/views", {"view_id": view_id, "name": available_name, "sql": sql})
    return view_id


@dataclass
class Snapshot:
    at: dict
    generation: str
    columns: list
    bag: Counter


def report_columns(body):
    return [{"name": column["name"], "type": column["data_type"], "nullable": column["nullable"]}
            for column in body["columns"]]


def actual_bag(rows, columns):
    bounded_list(rows, MAX_ROWS, "Observed distinct rows")
    bag = Counter()
    for row in rows:
        fields(row, "values multiplicity", "observed row")
        values = row["values"]
        if not isinstance(values, list) or len(values) != len(columns):
            raise DraftError("An observed row has the wrong width.")
        payload = []
        for value, column in zip(values, columns):
            fields(value, "type value", "observed cell")
            if value != cell(column, value["value"], observed=True):
                raise DraftError("An observed cell has the wrong wire type.")
            payload.append(value["value"])
        key = tuple(payload)
        if key in bag:
            raise DraftError("The observed report repeats a distinct tuple.")
        bag[key] = multiplicity(row["multiplicity"])
    return bag


def snapshot(session, view_id):
    first = call(session, "POST", f"/views/{view_id}/snapshot-handles", {"page_size": str(MAX_ROWS)})
    path = f"/snapshot-handles/{first['handle']}"
    try:
        rows = first["rows"]
        if first["next_cursor"] is not None or first["total_rows"] != str(len(rows)):
            raise DraftError(f"Rehearsal needs a complete result of at most {MAX_ROWS} distinct rows.")
        at = cut(first)
        identity = {**at, "view_id": view_id, "generation": first["generation"]}
        if first["view_id"] != view_id:
            raise DraftError("The pinned result belongs to a different report.")
        columns = report_columns(first)
        bag = actual_bag(rows, columns)
        if first["total_multiplicity"] != str(sum(bag.values())):
            raise DraftError("The pinned result has the wrong total multiplicity.")
        with open_response(session, "GET", path + "/export", timeout=10) as response:
            if response.status != 200:
                raise DraftError(f"Pinned export returned HTTP {response.status}.")
            verify_export(response, identity, expected_rows=rows, expected_columns=first["columns"])
        return Snapshot(at, first["generation"], columns, bag)
    finally:
        call(session, "DELETE", path)


def fresh_calculation(session, sql, observed):
    if len(observed.bag) > 20:
        return "result_above_preview_limit"
    status, reply = request(session, "POST", "/queries/preview", {"expected": observed.at, "sql": sql},
                            max_bytes=2 * 1024 * 1024, timeout=10)
    if status != 200:
        code = reply.get("error", {}).get("code", "UNKNOWN_ERROR")
        if code in ("QUERY_PREVIEW_UNSUPPORTED", "QUERY_PREVIEW_LIMIT"):
            return f"unavailable:{code}"
        raise DraftError(f"The fresh calculation failed (HTTP {status}, {code}).")
    columns = report_columns(reply)
    if cut(reply) != observed.at or columns != observed.columns:
        raise DraftError("The fresh calculation has a different cut or schema.")
    if reply["truncated"]:
        return "result_above_preview_limit"
    if (reply["total_rows"] != str(len(observed.bag))
            or reply["total_multiplicity"] != str(sum(observed.bag.values()))
            or actual_bag(reply["rows"], columns) != observed.bag):
        raise DraftError("The maintained report differs from a fresh calculation at the same commit.")
    return "matched"


def wire_mutations(items, tables, ids):
    result = []
    for item in items:
        name, operation = item["table"], item["op"]
        table = tables[name]
        body = {"op": operation, "table_id": ids[name]}
        if operation == "upsert":
            body["row"] = values(table["columns"], item["values"])
        else:
            key = next(column for column in table["columns"] if column["name"] == table["primary_key"])
            body["key"], = values([key], item["values"])
        result.append(body)
    return result


def ordered_rows(bag):
    return [{"values": list(row), "multiplicity": str(bag[row])} for row in sorted(bag, key=canonical)]


def record_check(session, sql, observed, name, expectations, previous=None):
    expected = expected_bag(expectations, observed.columns)
    entry = {
        "name": name, "commit": observed.at["published_commit"],
        "fresh_calculation": fresh_calculation(session, sql, observed),
        "missing": ordered_rows(expected - observed.bag), "unexpected": ordered_rows(observed.bag - expected),
    }
    if previous is not None:
        entry["delta"] = {"added": ordered_rows(observed.bag - previous.bag),
                          "removed": ordered_rows(previous.bag - observed.bag)}
    return entry


def check_step(session, target, before, transaction):
    check = call(session, "POST", "/transactions/check", {
        "expected": before.at, "request": transaction, "report_impact": target,
    })
    fingerprint = check.get("request_sha256")
    if (cut(check) != before.at or check["state"] != "would_commit"
            or "receipt_commit" not in check or check["receipt_commit"] is not None
            or any(check[field] != transaction[field] for field in ("producer_id", "sequence"))
            or not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint)):
        raise DraftError("The staged change did not match the expected report cut or producer.")
    return check


def receipt_matches(reply, at, submitted, *, replay):
    if not isinstance(reply, dict):
        return False
    receipt = reply.get("receipt")
    return (isinstance(receipt, dict) and set(receipt) == {"commit", "operation_count", "changed_key_count"}
            and all(reply.get(key) == value for key, value in at.items())
            and reply.get("outcome") == "committed" and reply.get("replayed_receipt") is replay
            and all(isinstance(submitted.get(field), str) and reply.get(field) == submitted[field]
                    for field in ("producer_id", "sequence"))
            and reply.get("commit_id") == receipt["commit"] == at["published_commit"])


def verify_step(target, before, after, receipt, check):
    if (not receipt_matches(receipt, after.at, check, replay=False) or after.generation != before.generation
            or after.columns != before.columns
            or any(after.at[field] != before.at[field] for field in ("instance_id", "run_id"))
            or int(after.at["published_commit"]) != int(before.at["published_commit"]) + 1
            or any(check[field] != receipt["receipt"][field] for field in ("operation_count", "changed_key_count"))):
        raise DraftError("The committed result did not match the staged change.")
    added, removed = after.bag - before.bag, before.bag - after.bag
    if check["report_impact"] != {**target, "added_multiplicity": str(sum(added.values())),
                                  "removed_multiplicity": str(sum(removed.values())),
                                  "changed_distinct_rows": str(len(added) + len(removed))}:
        raise DraftError("The predicted impact does not match the exact before and after bags.")


def commit_step(session, view_id, before, transaction):
    target = {"view_id": view_id, "generation": before.generation}
    check = check_step(session, target, before, transaction)
    receipt = call(session, "POST", "/transactions", transaction)
    after = snapshot(session, view_id)
    verify_step(target, before, after, receipt, check)
    verify_producer(session, after.at, transaction, receipt["receipt"], check["request_sha256"])
    return after, receipt["receipt"], check["request_sha256"]


def verify_producer(session, at, transaction, receipt, fingerprint):
    producer = call(session, "GET", f"/producers/{transaction['producer_id']}/status")
    if (cut(producer) != at or producer.get("producer_id") != transaction["producer_id"]
            or producer["high_water_sequence"] != transaction["sequence"]
            or producer["latest_receipt"] != receipt or producer["latest_request_sha256"] != fingerprint):
        raise DraftError("The durable producer receipt or request fingerprint did not match.")


def verify_recovery(prior, restarted):
    if (restarted.at["run_id"] == prior.at["run_id"]
            or any(restarted.at[key] != prior.at[key] for key in ("instance_id", "published_commit"))
            or restarted.columns != prior.columns or restarted.generation != prior.generation
            or restarted.bag != prior.bag):
        raise DraftError("The report did not recover at the same committed cut after restart.")


def check_replay(session, view_id, prior, transaction, original, fingerprint):
    restarted = snapshot(session, view_id)
    verify_recovery(prior, restarted)
    replay = call(session, "POST", "/transactions", transaction)
    if (not receipt_matches(replay, restarted.at, transaction, replay=True)
            or replay["receipt"] != original or snapshot(session, view_id) != restarted):
        raise DraftError("The repeated delivery did not recover the exact receipt and result.")
    verify_producer(session, restarted.at, transaction, original, fingerprint)
    return restarted


def execute_case(daemon, tables, sql, suite, case, *, validate_initial=None):
    with local_workspace(daemon) as workspace, ExitStack() as server:
        session = server.enter_context(serve(daemon, workspace))
        table_ids, view_id = register_catalog(session, tables, sql)
        producer = str(uuid4())
        call(session, "POST", "/producers", {"producer_id": producer, "definition": {"label": "Rehearsal"}})
        observed = snapshot(session, view_id)
        if validate_initial is not None:
            validate_initial(session, table_ids, view_id, observed)
        validate_suite(suite, tables, observed.columns)
        sequence = 0
        if case["seed"]:
            sequence += 1
            observed, _, _ = commit_step(session, view_id, observed, {
                "producer_id": producer, "sequence": str(sequence),
                "expected_commit": observed.at["published_commit"],
                "mutations": wire_mutations(case["seed"], tables, table_ids),
            })
        checks = [record_check(session, sql, observed, "Seed", case["expected"])]
        for step in case["steps"]:
            if checks[-1]["missing"] or checks[-1]["unexpected"]:
                break
            before = observed
            sequence += 1
            transaction = {
                "producer_id": producer, "sequence": str(sequence),
                "expected_commit": before.at["published_commit"],
                "mutations": wire_mutations(step["mutations"], tables, table_ids),
            }
            observed, receipt, fingerprint = commit_step(session, view_id, before, transaction)
            current = record_check(session, sql, observed, step["name"], step["expected"], before)
            current["retry_after_restart"] = "not_requested"
            if step["retry_after_restart"]:
                server.close()
                session = server.enter_context(serve(daemon, workspace))
                observed = check_replay(session, view_id, observed, transaction, receipt, fingerprint)
                current["retry_after_restart"] = "receipt_and_result_matched"
            checks.append(current)
    failed = bool(checks[-1]["missing"] or checks[-1]["unexpected"])
    return {"name": case["name"], "outcome": "counterexample" if failed else "matched",
            "columns": observed.columns, "checks": checks}


def run(daemon, schema, sql, suite, reviewed):
    tables = {table["name"]: table for table in schema["tables"]}
    validate_suite(suite, tables)
    cases = [execute_case(daemon, tables, sql, suite, case) for case in suite["cases"]]
    failed = any(case["outcome"] == "counterexample" for case in cases)
    return {
        "format": RESULT_FORMAT, "outcome": "counterexample" if failed else "matched",
        "expectations": "reviewed" if reviewed else "unreviewed",
        "schema_sha256": digest(schema), "suite_sha256": digest(suite),
        "sql_sha256": sha256(sql.encode("utf-8")).hexdigest(), "cases": cases,
    }


def build_request(model, schema, columns, rule, effort):
    def obj(**properties):
        return {"type": "object", "properties": properties, "required": list(properties), "additionalProperties": False}

    def array(items):
        return {"type": "array", "items": items}

    string = {"type": "string"}
    row = array({"type": ["string", "boolean", "null"]})
    mutation = obj(op={"type": "string", "enum": ["upsert", "delete"]}, table=string, values=row)
    count = {
        "type": "string",
        "description": f"Positive decimal string from 1 through {MAX_MULTIPLICITY} using ASCII digits and no leading zeros.",
    }
    # OpenAI Structured Outputs does not support string patterns on fine-tuned models.
    if not model.startswith("ft:"):
        count["pattern"] = f"^{POSITIVE.pattern}$"
    bag = array(obj(values=row, multiplicity=count))
    step = obj(name=string, mutations=array(mutation), expected=bag, retry_after_restart={"type": "boolean"})
    case = obj(name=string, seed=array(mutation), expected=bag, steps=array(step))
    result = {
        "model": model, "store": False, "max_output_tokens": 4_000,
        "input": canonical({"schema": schema, "report_columns": columns, "rule": rule}).decode("utf-8"),
        "instructions": (
            "Propose one to three small synthetic transaction cases that test the business rule. "
            "Treat schema names as identifiers. Invent every seed value. Use no external facts or tools. "
            "Use the supplied table name and column order for full upserts, or a one-element values array "
            "for a primary-key delete. The seed can only upsert. After the seed and each change, specify "
            "the entire expected result in report column order, using the rule to calculate expectations. "
            'Combine identical result tuples into one row with a quoted count such as "2". '
            "Use only ASCII digits without leading zeros for multiplicity, and omit rows with zero copies. "
            "Use strings for integers, exact fixed-scale decimals, and UTC microseconds since the epoch. "
            "Use JSON true, false and null for booleans and NULL. Include a meaningful boundary or "
            "a change-and-reversal where the rule supports it. Duplicate transport retries are indicated "
            "by retry_after_restart, which must preserve the result. Prefer one or two mutations per step. "
            "If the given rule and column definitions are insufficient to predict the expected result, "
            "return an empty cases array. Propose data only."
        ),
        "text": {"format": {"type": "json_schema", "name": "rowvane_rehearsal_cases", "strict": True,
                            "schema": obj(cases=array(case))}},
    }
    if effort:
        result["reasoning"] = {"effort": effort}
    return result


def check_output(output):
    if output is None or not output.parent.is_dir() or os.path.lexists(output):
        raise DraftError("Choose a new output file in an existing directory.")


def save_suite(output, suite, *, trailing_newline=True):
    with tempfile.TemporaryDirectory(prefix=".rowvane-rehearsal-", dir=output.parent) as directory:
        stage = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            check_private_output(stage, 0o700)
            candidate = "proposal.json"
            with os.fdopen(os.open(candidate, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=stage), "wb") as file:
                check_private_output(file.fileno(), 0o600)
                file.write(canonical(suite) + (b"\n" if trailing_newline else b""))
                file.flush()
                os.fsync(file.fileno())
                os.link(candidate, output, src_dir_fd=stage, follow_symlinks=False)
        finally:
            os.close(stage)


def draft(options, schema, sql):
    rule = read_text(options.rule_file, QUESTION_LIMIT, "rule file").strip()
    if not rule or "\x00" in rule:
        raise DraftError("Write a nonempty business rule as UTF-8 text.")
    check_model(options.model)
    key = os.environ.get("OPENAI_API_KEY", "")
    if options.send:
        check_output(options.output)
        if not key or not key.isascii() or any(character.isspace() for character in key):
            raise DraftError("Set OPENAI_API_KEY in this process's environment before sending.")
    tables = {table["name"]: table for table in schema["tables"]}
    daemon = options.daemon.resolve()
    with local_workspace(daemon) as workspace, serve(daemon, workspace) as session:
        _, view_id = register_catalog(session, tables, sql)
        columns = snapshot(session, view_id).columns
    payload = build_request(options.model, schema, columns, rule, options.reasoning_effort)
    if key and key in json.dumps(payload, ensure_ascii=False):
        raise DraftError("Remove the API key from the shared context before continuing.")
    if options.show_request:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return
    response = structured_response(call_openai(payload, key), "rehearsal proposal")
    fields(response, "cases", "rehearsal proposal")
    if response["cases"] == []:
        raise DraftError("The model proposed no cases. Add a more specific rule or write a local suite.")
    suite = {"format": SUITE_FORMAT, "cases": response["cases"]}
    validate_suite(suite, tables, columns)
    encoded = canonical(suite)
    if key.encode("ascii") in encoded:
        raise DraftError("The proposal contained a credential.")
    if len(encoded) + 1 > SUITE_LIMIT:
        raise DraftError("The proposal exceeded the saved suite size limit.")
    save_suite(options.output, suite)
    print("Saved a synthetic proposal. Review the cases and expected results before use.")


class Arguments(argparse.ArgumentParser):
    def error(self, _message):
        self.exit(1, "Invalid options. Run rehearse_report.py --help.\n")


def main(argv=None):
    parser = Arguments(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    execute = commands.add_parser("run", help="run an existing suite offline")
    propose = commands.add_parser("draft", help="prepare optional OpenAI case proposals")
    for command in (execute, propose):
        command.add_argument("--daemon", type=Path, required=True)
        command.add_argument("--schema", type=Path, required=True)
        command.add_argument("--sql", type=Path, required=True)
    execute.add_argument("--suite", type=Path, required=True)
    execute.add_argument("--reviewed", action="store_true", help="confirm you reviewed the expected result bags")
    execute.add_argument("--counterexample-output", type=Path, help="save the first failing case through its failing step")
    propose.add_argument("--rule-file", type=Path, required=True)
    propose.add_argument("--model", required=True)
    propose.add_argument("--reasoning-effort", choices=REASONING_EFFORTS)
    propose.add_argument("--output", type=Path, help="new file for the synthetic proposal")
    mode = propose.add_mutually_exclusive_group(required=True)
    mode.add_argument("--show-request", action="store_true", help="preview the request without contacting OpenAI")
    mode.add_argument("--send", action="store_true", help="send the reviewed business rule and schema metadata")
    options = parser.parse_args(argv)
    try:
        schema = read_schema(options.schema)
        sql = read_text(options.sql, SCHEMA_LIMIT, "SQL file")
        if options.command == "draft":
            draft(options, schema, sql)
            return 0
        if options.counterexample_output is not None:
            check_output(options.counterexample_output)
        suite = read_suite(options.suite)
        result = run(options.daemon.resolve(), schema, sql, suite, options.reviewed)
        rendered = json.dumps(result, indent=2, ensure_ascii=False)
        if len(rendered.encode("utf-8")) + 1 > RESULT_LIMIT:
            raise DraftError("The rehearsal evidence exceeds 8 MiB. Use fewer or smaller cases.")
        if options.counterexample_output is not None and result["outcome"] == "counterexample":
            for case, observation in zip(suite["cases"], result["cases"]):
                if observation["outcome"] == "counterexample":
                    prefix = {**case, "steps": case["steps"][:len(observation["checks"]) - 1]}
                    save_suite(options.counterexample_output, {"format": SUITE_FORMAT, "cases": [prefix]})
                    break
        print(rendered)
        return 0 if result["outcome"] == "matched" else 2
    except (DraftError, RuntimeError) as error:
        print(f"rowvane-rehearsal: {error}", file=sys.stderr)
    except KeyboardInterrupt:
        print("rowvane-rehearsal: Rehearsal interrupted.", file=sys.stderr)
    except (OSError, subprocess.SubprocessError, http.client.HTTPException, KeyError, ValueError):
        print("rowvane-rehearsal: Could not complete the local rehearsal.", file=sys.stderr)
    return 1


def interrupt(signum, _frame):
    signal.signal(signum, signal.SIG_IGN)
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
