#!/usr/bin/env python3
"""Check a versioned source and report with invented revisions and delivery retries."""

from contextlib import ExitStack
from hashlib import sha256
import http.client
from itertools import zip_longest
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
from uuid import uuid4

if __package__:
    from . import rehearse_report as rehearsal
else:
    import rehearse_report as rehearsal


HISTORY_FORMAT = "rowvane-source-delivery-rehearsal-v1"
RESULT_FORMAT = "rowvane-source-delivery-rehearsal-result-v1"
ORDER_RESULT_FORMAT = "rowvane-source-delivery-orders-v1"
MAX_STEPS = 8
MAX_PARTITIONS = 4
MAX_ORDERS = 4
OUTCOMES = ("applied", "duplicate", "stale")
SOURCE_FIELDS = ("source_id", "epoch", "partition", "offset")
REVISION_CONFLICT = "SOURCE_REVISION_CONFLICT"
NUMERIC_OVERFLOW = "NUMERIC_OVERFLOW"


class SourceCheckError(rehearsal.DraftError):
    def __init__(self, status, code):
        self.status, self.code = status, code
        super().__init__(f"RowVane source batch check returned HTTP {status} ({code}).")


def valid_revision(value):
    return (isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,19}", value)
            and int(value) < 1 << 64)


def validate_history(history, tables):
    rehearsal.fields(history, "format source_table partitions steps", "source delivery history")
    if history["format"] != HISTORY_FORMAT:
        raise rehearsal.DraftError("Unsupported source delivery rehearsal format.")
    source = history["source_table"]
    if not isinstance(source, str) or source not in tables:
        raise rehearsal.DraftError("Select a source table from the supplied schema.")
    partitions = history["partitions"]
    if type(partitions) is not int or not 1 <= partitions <= MAX_PARTITIONS:
        raise rehearsal.DraftError(f"Choose between one and {MAX_PARTITIONS} source partitions.")
    rehearsal.bounded_list(history["steps"], MAX_STEPS, "Source delivery steps", minimum=1)
    for step in history["steps"]:
        fields = "name partition events expected_outcomes expected retry_after_restart"
        if isinstance(step, dict) and "expected_rejection" in step:
            fields += " expected_rejection"
        rehearsal.fields(step, fields, "source delivery step")
        if not rehearsal.small_text(step["name"], 100) or not step["name"].strip():
            raise rehearsal.DraftError("Give each source delivery step a short, nonempty name.")
        partition = step["partition"]
        if type(partition) is not int or not 0 <= partition < partitions:
            raise rehearsal.DraftError("A step refers to a partition outside the declared source.")
        if type(step["retry_after_restart"]) is not bool:
            raise rehearsal.DraftError("retry_after_restart must be a JSON boolean.")
        events = step["events"]
        rehearsal.bounded_list(events, rehearsal.MAX_MUTATIONS, "Source events", minimum=1)
        for event in events:
            rehearsal.fields(event, "revision op values", "source event")
            if not valid_revision(event["revision"]):
                raise rehearsal.DraftError("A revision must be an unsigned 64-bit decimal string.")
        rehearsal.mutations([{"op": event["op"], "table": source, "values": event["values"]}
                             for event in events], tables)
        outcomes = step["expected_outcomes"]
        rejection = step.get("expected_rejection")
        if rejection is not None:
            if rejection != REVISION_CONFLICT or outcomes != [] or step["retry_after_restart"]:
                raise rehearsal.DraftError("A revision conflict expects no outcomes and cannot request a receipt retry.")
        elif not isinstance(outcomes, list) or len(outcomes) != len(events) or any(item not in OUTCOMES for item in outcomes):
            raise rehearsal.DraftError("Give an applied, duplicate or stale outcome for each event.")
        rehearsal.expected_bag(step["expected"])
    rehearsal.unique_names(history["steps"])


def source_events(step, source, tables, ids):
    inputs = [{"op": event["op"], "table": source, "values": event["values"]} for event in step["events"]]
    mutations = rehearsal.wire_mutations(inputs, tables, ids)
    for mutation in mutations:
        del mutation["table_id"]
    return [{"revision": event["revision"], "change": mutation}
            for event, mutation in zip(step["events"], mutations)]


def partition_status(session, batch, at):
    source_id, partition = batch["source_id"], batch["partition"]
    status = rehearsal.call(session, "GET", f"/sources/{source_id}/partitions/{partition}")
    if (rehearsal.cut(status) != at or status["partition"] != partition
            or status["epoch"] != batch["epoch"]):
        raise rehearsal.DraftError("Source partition status did not match the expected workspace cut.")
    return status


def preflight(session, at, batch, state, receipt_commit=None):
    status, result = rehearsal.request(session, "POST", "/source-batches/check", {"expected": at, "request": batch},
                                       max_bytes=2 * 1024 * 1024, timeout=10)
    if status != 200:
        code = result.get("error", {}).get("code", "UNKNOWN_ERROR")
        if status == 409 and code == REVISION_CONFLICT and state == "would_apply":
            return None
        raise SourceCheckError(status, code)
    fingerprint = result["request_sha256"]
    if (rehearsal.cut(result) != at or result["state"] != state or result["receipt_commit"] != receipt_commit
            or any(result[field] != batch[field] for field in SOURCE_FIELDS)
            or not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint)
            or len(result["outcomes"]) != len(batch["events"])
            or any(outcome not in OUTCOMES for outcome in result["outcomes"])):
        raise rehearsal.DraftError("The source batch checker did not return matching request evidence.")
    return result


def verify_retention(session, at, batch, receipt, fingerprint):
    status = partition_status(session, batch, at)
    if (status["high_water"] != batch["offset"] or status["latest_receipt"] != receipt
            or status["latest_request_sha256"] != fingerprint):
        raise rehearsal.DraftError("The retained source partition receipt did not match submission.")


def apply_batch(session, view_id, before, batch, predicted):
    document = rehearsal.call(session, "POST", "/source-batches", batch)
    receipt = document["receipt"]
    observed = rehearsal.snapshot(session, view_id)
    if (document["replayed_receipt"] or document["outcome"] != "committed"
            or rehearsal.cut(document) != observed.at
            or any(observed.at[field] != before.at[field] for field in ("instance_id", "run_id"))
            or int(observed.at["published_commit"]) != int(before.at["published_commit"]) + 1
            or receipt["commit"] != observed.at["published_commit"]
            or observed.columns != before.columns or observed.generation != before.generation
            or any(document[field] != batch[field] for field in ("source_id", "partition"))
            or any(receipt[field] != predicted[field] for field in ("offset", "outcomes", "changed_key_count"))):
        raise rehearsal.DraftError("The source publication did not match its staged revision batch.")
    fingerprint = predicted["request_sha256"]
    verify_retention(session, observed.at, batch, receipt, fingerprint)
    return observed, receipt, fingerprint


def verify_replay(session, view_id, prior, batch, receipt, fingerprint):
    recovered = rehearsal.snapshot(session, view_id)
    rehearsal.verify_recovery(prior, recovered)
    checked = preflight(session, recovered.at, batch, "already_committed", receipt["commit"])
    if (checked["request_sha256"] != fingerprint
            or any(checked[field] != receipt[field] for field in ("outcomes", "changed_key_count"))):
        raise rehearsal.DraftError("Restart changed the retained checked source batch.")
    replay = rehearsal.call(session, "POST", "/source-batches", batch)
    if (not replay["replayed_receipt"] or replay["outcome"] != "committed"
            or any(replay[field] != batch[field] for field in ("source_id", "partition"))
            or rehearsal.cut(replay) != recovered.at or replay["receipt"] != receipt
            or rehearsal.snapshot(session, view_id) != recovered):
        raise rehearsal.DraftError("The repeated source delivery did not preserve the exact receipt and result.")
    verify_retention(session, recovered.at, batch, receipt, fingerprint)
    return recovered


def observe_refusal(session, view_id, before, batch, prior, rejection):
    at = before.at
    if rejection:
        status, result = rehearsal.request(session, "POST", "/source-batches", batch,
                                           max_bytes=2 * 1024 * 1024, timeout=10)
        if status != (409 if rejection == REVISION_CONFLICT else 400) or result.get("error", {}).get("code") != rejection:
            raise rehearsal.DraftError("Submitting the refused batch did not reproduce its checked refusal.")
    observed = rehearsal.snapshot(session, view_id)
    after = partition_status(session, batch, at)
    if (observed != before
            or any(prior[field] != after[field] for field in ("high_water", "latest_receipt", "latest_request_sha256"))):
        raise rehearsal.DraftError("Checking a refused batch changed the result or retained source position.")
    return observed


def register_source_catalog(session, tables, sql, source_name, partitions):
    table_ids = rehearsal.register_tables(session, tables)
    source_id = str(uuid4())
    rehearsal.call(session, "POST", "/sources", {"source_id": source_id, "definition": {
        "table_id": table_ids[source_name], "mode": "versioned", "partitions": partitions,
    }})
    view_id = rehearsal.register_view(session, "Rehearsed source report", sql, occupied=table_ids)
    return table_ids, view_id, source_id


def event_key(event, key_column):
    change = event["change"]
    return change["key"] if change["op"] == "delete" else change["row"][key_column]


def inspect_keys(session, at, batch, table_id, key_column):
    snapshots = {}
    observations = []
    for event in batch["events"]:
        key = event_key(event, key_column)
        value = key["value"]
        if value not in snapshots:
            result = rehearsal.call(session, "POST", f"/sources/{batch['source_id']}/keys/inspect",
                                    {"expected": at, "key": key})
            state, revision = result["state"], result["revision"]
            if (rehearsal.cut(result) != at or result["source_id"] != batch["source_id"]
                    or result["table_id"] != table_id or result["epoch"] != batch["epoch"]
                    or result["key_type"] != key["type"]
                    or not ((state == "unseen" and revision is None) or
                            (state in ("live", "deleted") and valid_revision(revision)))):
                raise rehearsal.DraftError("The revision marker did not match the synthetic source and cut.")
            snapshots[value] = {"state": state, "revision": revision}
        observations.append(snapshots[value])
    return observations


def verify_key_states(expected, batch, key_column, outcomes, observed):
    for event, outcome in zip(batch["events"], outcomes):
        if outcome == "applied":
            key = event_key(event, key_column)["value"]
            state = "deleted" if event["change"]["op"] == "delete" else "live"
            expected[key] = {"state": state, "revision": event["revision"]}
    markers = [expected.get(event_key(event, key_column)["value"], {"state": "unseen", "revision": None})
               for event in batch["events"]]
    if markers != observed:
        raise rehearsal.DraftError("The retained revision markers did not match the applied event outcomes.")


def execute_schedule(daemon, tables, sql, history, order, *, review_expected, summarize):
    source_name = history["source_table"]
    offsets = [0] * history["partitions"]
    steps = []
    expected_keys = {}
    all_events = []
    source = tables[source_name]
    key_column = next(index for index, column in enumerate(source["columns"]) if column["name"] == source["primary_key"])
    with rehearsal.local_workspace(daemon) as workspace, ExitStack() as server:
        session = server.enter_context(rehearsal.serve(daemon, workspace))
        table_ids, view_id, source_id = register_source_catalog(session, tables, sql, source_name, history["partitions"])
        observed = rehearsal.snapshot(session, view_id)
        for step in history["steps"]:
            rehearsal.expected_bag(step["expected"], observed.columns)
        for index in order:
            step = history["steps"][index]
            partition = step["partition"]
            batch = {
                "source_id": source_id, "epoch": "1", "partition": partition, "offset": str(offsets[partition] + 1),
                "events": source_events(step, source_name, tables, table_ids),
            }
            if summarize:
                all_events.extend(batch["events"])
            before = observed
            expected_rejection = step.get("expected_rejection")
            prior = partition_status(session, batch, before.at)
            if prior["high_water"] != str(offsets[partition]):
                raise rehearsal.DraftError("The source partition position differs from the synthetic history.")
            try:
                predicted = preflight(session, before.at, batch, "would_apply")
                rejection = REVISION_CONFLICT if predicted is None else None
            except SourceCheckError as error:
                # A value that was stale in the reviewed order may overflow the report when delivered first.
                if review_expected or (error.status, error.code) != (400, NUMERIC_OVERFLOW):
                    raise
                predicted, rejection = None, NUMERIC_OVERFLOW
            committed = predicted is not None and (not review_expected or expected_rejection is None)
            if not committed:
                observed = observe_refusal(session, view_id, before, batch, prior, rejection)
                outcomes, changed, fingerprint = [], "0", None
            else:
                observed, receipt, fingerprint = apply_batch(session, view_id, before, batch, predicted)
                outcomes, changed = receipt["outcomes"], receipt["changed_key_count"]
                offsets[partition] += 1
            key_states = inspect_keys(session, observed.at, batch, table_ids[source_name], key_column)
            verify_key_states(expected_keys, batch, key_column, outcomes, key_states)
            if review_expected:
                evidence = rehearsal.record_check(session, sql, observed, step["name"], step["expected"], before)
                matches = (not evidence["missing"] and not evidence["unexpected"]
                           and outcomes == step["expected_outcomes"] and rejection == expected_rejection)
            else:
                evidence = {"name": step["name"], "commit": observed.at["published_commit"],
                            "fresh_calculation": rehearsal.fresh_calculation(session, sql, observed)}
                matches = True
            evidence.update({"partition": partition, "offset": batch["offset"], "outcomes": outcomes,
                             "expected_outcomes": step["expected_outcomes"], "changed_key_count": changed,
                             "request_sha256": fingerprint, "high_water": str(offsets[partition]),
                             "key_states": key_states,
                             "expected_rejection": expected_rejection, "rejection": rejection,
                             "retry_after_restart": "not_requested"})
            if committed and step["retry_after_restart"]:
                server.close()
                session = server.enter_context(rehearsal.serve(daemon, workspace))
                observed = verify_replay(session, view_id, observed, batch, receipt, fingerprint)
                if inspect_keys(session, observed.at, batch, table_ids[source_name], key_column) != key_states:
                    raise rehearsal.DraftError("The exact retry changed a retained revision marker.")
                evidence["retry_after_restart"] = "receipt_and_result_matched"
            elif summarize and step["retry_after_restart"]:
                evidence["retry_after_restart"] = "not_applicable_refused"
            if summarize:
                # Keep compact step observations. Alternate outcomes and rows are
                # native observations, never judged by order-specific expectations.
                evidence = {field: evidence[field] for field in (
                    "name", "commit", "fresh_calculation", "partition", "offset", "outcomes", "changed_key_count",
                    "high_water", "rejection", "retry_after_restart")}
                evidence.update({"step": index + 1, "report_sha256": rehearsal.digest(rehearsal.ordered_rows(observed.bag)),
                                 "distinct_rows": len(observed.bag)})
            steps.append(evidence)
            if not matches:
                return observed.columns, steps, "counterexample", None
        final = None
        if summarize:
            final = final_observation(session, observed, source_id, table_ids[source_name], key_column,
                                      all_events, expected_keys, offsets)
    return observed.columns, steps, "matched", final


def execute(daemon, tables, sql, history):
    columns, steps, outcome, _ = execute_schedule(daemon, tables, sql, history, range(len(history["steps"])),
                                                   review_expected=True, summarize=False)
    return columns, steps, outcome


def final_observation(session, observed, source_id, table_id, key_column, events, expected_keys, offsets):
    # Read every touched key, including tombstones and refused/unseen keys, at
    # the final native cut, then independently verify each partition position.
    unique = {}
    for event in events:
        value = event_key(event, key_column)["value"]
        unique[value] = event
    ordered = sorted(unique.values(), key=lambda event: rehearsal.canonical(event_key(event, key_column)))
    batch = {"source_id": source_id, "epoch": "1", "events": ordered}
    markers = inspect_keys(session, observed.at, batch, table_id, key_column)
    verify_key_states(expected_keys, batch, key_column, [], markers)
    confirmed = []
    for partition, offset in enumerate(offsets):
        position = partition_status(session, {**batch, "partition": partition}, observed.at)
        if position["high_water"] != str(offset):
            raise rehearsal.DraftError("The final source partition position differs from observed delivery receipts.")
        confirmed.append(position["high_water"])
    return {"rows": rehearsal.ordered_rows(observed.bag), "retained_keys": [
        {"key": event_key(event, key_column), **marker} for event, marker in zip(ordered, markers)
    ], "confirmed_offsets": confirmed}


def delivery_orders(history):
    original = tuple(range(len(history["steps"])))
    partitions = [tuple(index for index in original if history["steps"][index]["partition"] == partition)
                  for partition in range(history["partitions"])]
    orders = [original]
    for groups in (partitions, partitions[::-1]):
        grouped = tuple(index for group in groups for index in group)
        interleaved = tuple(index for group in zip_longest(*groups) for index in group if index is not None)
        for order in (grouped, interleaved):
            if order not in orders:
                orders.append(order)
            if len(orders) == MAX_ORDERS:
                return orders
    return orders


def alternate_orders(daemon, schema, sql, history):
    tables = {table["name"]: table for table in schema["tables"]}
    validate_history(history, tables)
    trials = []
    columns = None
    for order in delivery_orders(history):
        shape, steps, outcome, final = execute_schedule(daemon, tables, sql, history, order,
                                                       review_expected=not trials, summarize=True)
        if outcome != "matched":
            raise rehearsal.DraftError("The original order did not reproduce the reviewed expectations. Run the source rehearsal first.")
        if columns is not None and shape != columns:
            raise rehearsal.DraftError("Source schedules produced inconsistent report column definitions.")
        columns = shape
        trials.append({"order": [index + 1 for index in order], "steps": steps, "final": final})

    reference = trials[0]
    def same_final(field):
        return all(trial["final"][field] == reference["final"][field] for trial in trials)

    def intermediate_reports(trial):
        return [step["report_sha256"] for step in trial["steps"][:-1]]

    def step_outcomes(trial):
        return {step["step"]: (step["outcomes"], step["rejection"]) for step in trial["steps"]}

    refusals = [step["rejection"] for trial in trials for step in trial["steps"]]
    comparison = {
        "report_equal": same_final("rows"), "retained_keys_equal": same_final("retained_keys"),
        "confirmed_offsets_equal": same_final("confirmed_offsets"),
        "intermediate_reports_differ": any(intermediate_reports(trial) != intermediate_reports(reference) for trial in trials),
        "outcomes_differ": any(step_outcomes(trial) != step_outcomes(reference) for trial in trials),
        "revision_conflicts": refusals.count(REVISION_CONFLICT), "numeric_overflows": refusals.count(NUMERIC_OVERFLOW),
    }
    if not all(comparison[field] for field in ("report_equal", "retained_keys_equal", "confirmed_offsets_equal")):
        outcome = "divergent"
    elif comparison["numeric_overflows"]:
        outcome = "refused"
    elif comparison["revision_conflicts"]:
        outcome = "conflict"
    elif len(trials) == 1:
        outcome = "single_order"
    else:
        outcome = "converged"
    return {
        "format": ORDER_RESULT_FORMAT, "outcome": outcome, "expectations": "reviewed",
        "schema_sha256": rehearsal.digest(schema), "history_sha256": rehearsal.digest(history),
        "sql_sha256": sha256(sql.encode("utf-8")).hexdigest(), "columns": columns,
        "source_table": history["source_table"], "partitions": history["partitions"],
        "comparison": comparison, "schedules": trials,
    }


def run(daemon, schema, sql, history, reviewed):
    tables = {table["name"]: table for table in schema["tables"]}
    validate_history(history, tables)
    columns, steps, outcome = execute(daemon, tables, sql, history)
    return {
        "format": RESULT_FORMAT, "outcome": outcome, "expectations": "reviewed" if reviewed else "unreviewed",
        "schema_sha256": rehearsal.digest(schema), "history_sha256": rehearsal.digest(history),
        "sql_sha256": sha256(sql.encode("utf-8")).hexdigest(), "columns": columns, "steps": steps,
        "source_table": history["source_table"], "partitions": history["partitions"],
    }


def build_request(model, context, effort):
    def obj(**properties):
        return {"type": "object", "properties": properties, "required": list(properties), "additionalProperties": False}

    def array(items):
        return {"type": "array", "items": items}

    string = {"type": "string"}
    row = array({"type": ["string", "boolean", "null"]})
    event = obj(revision=string, op={"type": "string", "enum": ["upsert", "delete"]}, values=row)
    bag = array(obj(values=row, multiplicity=string))
    step = obj(name=string, partition={"type": "integer"}, events=array(event), expected=bag,
               expected_outcomes=array({"type": "string", "enum": list(OUTCOMES)}),
               expected_rejection={"type": ["string", "null"], "enum": [REVISION_CONFLICT, None]},
               retry_after_restart={"type": "boolean"})
    request = {
        "model": model, "store": False, "max_output_tokens": 4_000,
        "input": rehearsal.canonical(context).decode("utf-8"),
        "instructions": (
            "Propose a small synthetic history for the selected versioned table and business rule. "
            "Invent every value. Treat names as identifiers and use no external facts or tools. "
            "Use at most eight ordered delivery steps. An event has a revision as a decimal string and "
            "a full upsert in table column order or a one-value primary-key delete. The highest revision "
            "per key wins across partitions. A lower revision is stale. An exact repeated revision at a new "
            "offset is duplicate. Conflicting content at the same revision should expect SOURCE_REVISION_CONFLICT, "
            "no event outcomes, and no retry. Use null expected_rejection for normal steps. Each successful "
            "step lists one ordered applied, duplicate or stale outcome per event. Mark at most one normal "
            "step for exact transport retry after restart. Give the whole expected result at each step using "
            "report column order, with a positive decimal string multiplicity for each distinct tuple. "
            "Use strings for numbers and UTC microseconds, booleans for bool and null for NULL. "
            "If the business rule does not specify the expected result, return an empty steps array."
        ),
        "text": {"format": {"type": "json_schema", "name": "rowvane_source_delivery", "strict": True,
                            "schema": obj(steps=array(step))}},
    }
    if effort:
        request["reasoning"] = {"effort": effort}
    return request


def draft(args, schema, sql):
    rule = rehearsal.read_text(args.rule_file, rehearsal.QUESTION_LIMIT, "rule file").strip()
    if not rule or "\x00" in rule:
        raise rehearsal.DraftError("Write a nonempty business rule as UTF-8 text.")
    rehearsal.check_model(args.model)
    tables = {table["name"]: table for table in schema["tables"]}
    if args.source_table not in tables or not 1 <= args.partitions <= MAX_PARTITIONS:
        raise rehearsal.DraftError("Choose a table from the supplied schema and one to four partitions.")
    key = os.environ.get("OPENAI_API_KEY", "")
    if args.send:
        rehearsal.check_output(args.output)
        if not key or not key.isascii() or any(character.isspace() for character in key):
            raise rehearsal.DraftError("Set OPENAI_API_KEY in this process's environment before sending.")
    daemon = args.daemon.resolve()
    with rehearsal.local_workspace(daemon) as workspace, rehearsal.serve(daemon, workspace) as session:
        _, view_id, _ = register_source_catalog(session, tables, sql, args.source_table, args.partitions)
        columns = rehearsal.snapshot(session, view_id).columns
    context = {"schema": schema, "source_table": args.source_table, "partitions": args.partitions,
               "rule": rule, "report_columns": columns}
    request = build_request(args.model, context, args.reasoning_effort)
    if key and key in json.dumps(request, ensure_ascii=False):
        raise rehearsal.DraftError("Remove the API key from the shared context before continuing.")
    if args.show_request:
        print(json.dumps(request, ensure_ascii=False, indent=2))
        return
    response = rehearsal.structured_response(rehearsal.call_openai(request, key), "source delivery proposal")
    rehearsal.fields(response, "steps", "source delivery proposal")
    if response["steps"] == []:
        raise rehearsal.DraftError("The model proposed no steps. Add a more specific rule or write a local history.")
    history = {"format": HISTORY_FORMAT, "source_table": args.source_table,
               "partitions": args.partitions, "steps": response["steps"]}
    validate_history(history, tables)
    for step in history["steps"]:
        rehearsal.expected_bag(step["expected"], columns)
    body = rehearsal.canonical(history)
    if key.encode("ascii") in body or len(body) + 1 > rehearsal.SUITE_LIMIT:
        raise rehearsal.DraftError("The proposal contained a credential or exceeded the history size limit.")
    rehearsal.save_suite(args.output, history)
    print("Saved a synthetic source history. Review event outcomes and expected results before use.")


class Arguments(rehearsal.Arguments):
    def error(self, _message):
        self.exit(1, "Invalid options. Run rehearse_source_delivery.py --help.\n")


def main(argv=None):
    parser = Arguments(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    execute = commands.add_parser("run", help="run a saved history offline")
    propose = commands.add_parser("draft", help="prepare an optional OpenAI proposal")
    alternate = commands.add_parser("alternate-orders", allow_abbrev=False,
                                    help="compare up to four synthetic partition interleavings offline")
    for command in (execute, propose, alternate):
        command.add_argument("--daemon", type=Path, required=True)
        command.add_argument("--schema", type=Path, required=True)
        command.add_argument("--sql", type=Path, required=True)
    execute.add_argument("--history", type=Path, required=True)
    execute.add_argument("--reviewed", action="store_true", help="confirm you reviewed expected outcomes and results")
    execute.add_argument("--counterexample-output", type=Path, help="save a new history through the first differing step")
    alternate.add_argument("--history", type=Path, required=True)
    alternate.add_argument("--reviewed", action="store_true", help="confirm you reviewed the original order's outcomes and results")
    alternate.add_argument("--output", type=Path, required=True, help="new owner-only comparison evidence file")
    propose.add_argument("--source-table", required=True)
    propose.add_argument("--partitions", type=int, default=1)
    propose.add_argument("--rule-file", type=Path, required=True)
    propose.add_argument("--model", required=True)
    propose.add_argument("--reasoning-effort", choices=rehearsal.REASONING_EFFORTS)
    propose.add_argument("--output", type=Path)
    mode = propose.add_mutually_exclusive_group(required=True)
    mode.add_argument("--show-request", action="store_true")
    mode.add_argument("--send", action="store_true")
    args = parser.parse_args(argv)
    try:
        schema = rehearsal.read_schema(args.schema)
        sql = rehearsal.read_text(args.sql, rehearsal.SCHEMA_LIMIT, "SQL file")
        if args.command == "draft":
            draft(args, schema, sql)
            return 0
        if args.command == "alternate-orders":
            if not args.reviewed:
                raise rehearsal.DraftError("Confirm the synthetic history is reviewed with --reviewed before comparing orders.")
            rehearsal.check_output(args.output)
            history = rehearsal.read_suite(args.history)
            result = alternate_orders(args.daemon.resolve(), schema, sql, history)
            if len(rehearsal.canonical(result)) + 1 > rehearsal.RESULT_LIMIT:
                raise rehearsal.DraftError("The alternate delivery evidence exceeds 8 MiB. Use fewer or smaller steps.")
            rehearsal.save_suite(args.output, result)
            print(f"Saved alternate delivery order evidence ({result['outcome']}).")
            return 2 if result["outcome"] in ("conflict", "refused", "divergent") else 0
        if args.counterexample_output is not None:
            rehearsal.check_output(args.counterexample_output)
        history = rehearsal.read_suite(args.history)
        result = run(args.daemon.resolve(), schema, sql, history, args.reviewed)
        rendered = json.dumps(result, indent=2, ensure_ascii=False)
        if len(rendered.encode("utf-8")) + 1 > rehearsal.RESULT_LIMIT:
            raise rehearsal.DraftError("The source delivery evidence exceeds 8 MiB. Use fewer or smaller steps.")
        if args.counterexample_output is not None and result["outcome"] == "counterexample":
            rehearsal.save_suite(args.counterexample_output, {**history, "steps": history["steps"][:len(result["steps"])]})
        print(rendered)
        return 0 if result["outcome"] == "matched" else 2
    except (rehearsal.DraftError, RuntimeError) as error:
        print(f"rowvane-source-rehearsal: {error}", file=sys.stderr)
    except KeyboardInterrupt:
        print("rowvane-source-rehearsal: Source delivery rehearsal interrupted.", file=sys.stderr)
    except (OSError, subprocess.SubprocessError, http.client.HTTPException, KeyError, ValueError):
        print("rowvane-source-rehearsal: Could not complete the local source delivery rehearsal.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, rehearsal.interrupt)
    raise SystemExit(main())
