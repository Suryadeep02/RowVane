#!/usr/bin/env python3
"""Check source progress and rolling report membership against a synthetic history."""

from contextlib import ExitStack
from hashlib import sha256
import http.client
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
from uuid import uuid4

if __package__:
    from . import rehearse_report as report, rehearse_source_delivery as source
else:
    import rehearse_report as report
    import rehearse_source_delivery as source


SCENARIO_FORMAT = "rowvane-event-time-rehearsal-v1"
RESULT_FORMAT = "rowvane-event-time-rehearsal-result-v1"
MAX_STEPS = 12
DELIVERY_REJECTIONS = ("WINDOW_EXPIRED", "WINDOW_FUTURE_LIMIT", source.REVISION_CONFLICT)


def utc(value):
    return report.cell({"type": "timestamp_utc", "nullable": False}, value)


def validate(scenario, tables):
    report.fields(scenario, "format source_table initial_clock requirements steps", "event-time scenario")
    if scenario["format"] != SCENARIO_FORMAT:
        raise report.DraftError("Unsupported event-time rehearsal format.")
    table = scenario["source_table"]
    if not isinstance(table, str) or table not in tables:
        raise report.DraftError("Choose an existing table from the rehearsal schema.")
    utc(scenario["initial_clock"])
    requirements = scenario["requirements"]
    report.fields(requirements, "offsets watermark rolling_time", "event-time requirements")
    offsets = requirements["offsets"]
    report.bounded_list(offsets, source.MAX_PARTITIONS, "Required partition offsets", minimum=1)
    if any(not source.valid_revision(offset) for offset in offsets):
        raise report.DraftError("Use unsigned decimal strings for required offsets.")
    utc(requirements["watermark"])
    utc(requirements["rolling_time"])
    report.bounded_list(scenario["steps"], MAX_STEPS, "Event-time steps", minimum=1)
    field_names = {"delivery": "partition events", "watermark": "partition time", "clock": "time retry_after_restart"}
    for step in scenario["steps"]:
        kind = step.get("kind") if isinstance(step, dict) else None
        if not isinstance(kind, str) or kind not in field_names:
            raise report.DraftError("Choose a delivery, watermark or clock step.")
        fields = "name kind expect " + field_names[kind]
        if kind == "delivery" and "expected_rejection" in step:
            fields += " expected_rejection"
        report.fields(step, fields, "event-time step")
        if not report.small_text(step["name"], 100) or not step["name"].strip():
            raise report.DraftError("Give each step a short, nonempty name.")
        if kind != "clock":
            partition = step["partition"]
            if type(partition) is not int or not 0 <= partition < len(offsets):
                raise report.DraftError("A step refers to a partition outside the source.")
        elif type(step["retry_after_restart"]) is not bool:
            raise report.DraftError("retry_after_restart must be a JSON boolean.")
        if kind == "delivery":
            if step.get("expected_rejection") is not None and step["expected_rejection"] not in DELIVERY_REJECTIONS:
                raise report.DraftError("The expected delivery rejection is unsupported.")
            report.bounded_list(step["events"], report.MAX_MUTATIONS, "Source events", minimum=1)
            for event in step["events"]:
                report.fields(event, "revision op values", "source event")
                if not source.valid_revision(event["revision"]):
                    raise report.DraftError("A revision must be an unsigned decimal string.")
            report.mutations([{"op": event["op"], "table": table, "values": event["values"]}
                              for event in step["events"]], tables)
        else:
            utc(step["time"])
        expectation = step["expect"]
        report.fields(expectation, "readiness rows", "step expectation")
        if expectation["readiness"] not in ("waiting", "ready"):
            raise report.DraftError("Expect a waiting or ready observation.")
        report.expected_bag(expectation["rows"])
    report.unique_names(scenario["steps"])


def clock_request(source_id, sequence, time):
    return {"source_id": source_id, "epoch": "1", "sequence": str(sequence), "time": utc(time)}


def open_catalog(session, tables, sql, scenario, partitions):
    ids = report.register_tables(session, tables)
    source_id = str(uuid4())
    table = ids[scenario["source_table"]]
    report.call(session, "POST", "/sources", {"source_id": source_id, "definition": {
        "table_id": table, "mode": "versioned", "partitions": partitions,
    }})
    request = clock_request(source_id, 1, scenario["initial_clock"])
    report.call(session, "POST", "/source-clocks", request)
    view_id = report.register_view(session, "Rehearsed event-time report", sql, occupied=ids)
    return source_id, view_id, ids


def window_geometry(session, view_id, table_id, observed):
    reply = report.call(session, "GET", f"/views/{view_id}/plan")
    plan = reply["plan"]
    inputs = plan["inputs"]
    rolling = plan.get("rolling")
    if (report.cut(reply) != observed.at or reply["generation"] != observed.generation
            or rolling is None or len(inputs) != 1 or inputs[0]["id"] != table_id):
        raise report.DraftError("Choose a rolling report over the selected source table.")
    column = inputs[0]["schema"]["columns"][rolling["input_column"]]["name"]
    return {
        "column": column, "horizon_microseconds": rolling["geometry"]["horizon"],
        "future_buffer_microseconds": rolling["geometry"]["future"],
    }


def prerequisites(scenario, source_id, instance):
    required = scenario["requirements"]
    identity = {"source_id": source_id, "epoch": "1"}
    return {
        "format_version": "3", "instance_id": instance, "lineage": {"kind": "original"},
        "positions": [{**identity, "partition": partition, "min_offset": minimum}
                      for partition, minimum in enumerate(required["offsets"])],
        "watermarks": [{**identity, "min_watermark": utc(required["watermark"])}],
        "rolling_clocks": [{**identity, "min_rolling_time": utc(required["rolling_time"])}],
    }


def readiness(session, wanted, at, table_id, offsets, watermarks, clock_position):
    envelope = report.call(session, "POST", "/source-progress/check", wanted)
    response = envelope["report"]
    if (report.cut(envelope) != at or report.cut(response) != at
            or response["requirements_version"] != wanted["format_version"] or response["lineage"] != wanted["lineage"]
            or response["status"] not in ("waiting", "ready")):
        raise report.DraftError("Source readiness did not describe the published scenario cut.")
    for name in ("positions", "watermarks", "rolling_clocks"):
        actual, required = response[name], wanted[name]
        if len(actual) != len(required) or any(
                observed["table_id"] != table_id or any(observed[field] != value for field, value in requirement.items())
                for observed, requirement in zip(actual, required)):
            raise report.DraftError("The readiness reply described different source requirements.")

    def status(observation, reached):
        if observation["state"] != ("reached" if reached else "waiting"):
            raise report.DraftError("An event-time readiness state disagreed with its observed threshold.")
        return "ready" if reached else "waiting"

    positions = []
    for item, offset in zip(response["positions"], offsets):
        if item["high_water"] != str(offset) or item["partition_ended"]:
            raise report.DraftError("A partition's readiness position does not match the delivered history.")
        positions.append({"partition": item["partition"], "offset": str(offset),
                          "status": status(item, offset >= int(item["min_offset"]))})
    watermark, = response["watermarks"]
    clock, = response["rolling_clocks"]
    effective = None if None in watermarks else min(watermarks, key=int)
    if (watermark["source_complete"]
            or watermark["observed_watermark"] != (None if effective is None else utc(effective))
            or clock["observed_clock"] != clock_position):
        raise report.DraftError("The observed watermark or rolling clock does not match the history.")
    rolling_time = clock_position["time"]["value"]
    watermark_state = status(watermark, effective is not None and int(effective) >= int(watermark["min_watermark"]["value"]))
    clock_state = status(clock, int(rolling_time) >= int(clock["min_rolling_time"]["value"]))
    states = [item["status"] for item in positions] + [watermark_state, clock_state]
    if response["status"] != ("ready" if all(state == "ready" for state in states) else "waiting"):
        raise report.DraftError("The overall progress disagreed with the individual readiness states.")
    detail = {
        "readiness": response["status"], "positions": positions,
        "watermark": {"observed": effective, "status": watermark_state},
        "rolling_clock": {"observed": rolling_time, "status": clock_state},
    }
    return detail


def verify_control_reply(reply, request, cut, *, replay=False):
    identity = ["source_id", "sequence"]
    if "partition" in request:
        identity.append("partition")
    if (report.cut(reply) != cut or reply["outcome"] != "committed" or reply["replayed_receipt"] is not replay
            or reply["receipt"]["commit"] != cut["published_commit"]
            or any(reply[field] != request[field] for field in identity)):
        raise report.DraftError("The event-time control receipt did not match the submitted request.")


def check_control(session, route, request, cut, target=None, receipt=None):
    body = {"expected": cut, "request": request}
    if target is not None:
        body["report_impact"] = target
    checked = report.call(session, "POST", route + "/check", body)
    identity = ("source_id", "epoch", "sequence")
    if "partition" in request:
        identity += ("partition", "expected_offset")
    if (report.cut(checked) != cut or any(checked[field] != request[field] for field in identity)
            or checked["state"] != ("would_commit" if receipt is None else "already_committed")
            or checked["receipt_commit"] != (receipt["commit"] if receipt is not None else None)
            or not re.fullmatch(r"[0-9a-f]{64}", checked["request_sha256"])):
        raise report.DraftError("The event-time control check did not match the requested cut and sequence.")
    return checked


def verify_control_retention(session, request, at, receipt, fingerprint):
    observation = source.partition_status(session, {**request, "partition": request.get("partition", 0)}, at)
    if "partition" in request:
        matches = (observation["high_water"] == request["expected_offset"]
                   and observation["partition_watermark"] == request["action"]["watermark"]
                   and observation["control_sequence"] == request["sequence"]
                   and observation["latest_control_receipt"] == receipt
                   and observation["latest_control_sha256"] == fingerprint)
    else:
        matches = observation["rolling_clock"] == {"time": request["time"], "sequence": request["sequence"],
                                                  "latest_receipt": receipt, "latest_request_sha256": fingerprint}
    if not matches:
        raise report.DraftError("The retained event-time control did not match its exact receipt and fingerprint.")


def advance_control(session, route, request, view, before, target=None):
    checked = check_control(session, route, request, before.at, target)
    receipt = report.call(session, "POST", route, request)
    after = report.snapshot(session, view)
    verify_control_reply(receipt, request, after.at)
    if (after.columns != before.columns or after.generation != before.generation
            or any(after.at[field] != before.at[field] for field in ("instance_id", "run_id"))
            or int(after.at["published_commit"]) != int(before.at["published_commit"]) + 1):
        raise report.DraftError("The event-time control advanced a different report cut.")
    if target is not None:
        added, removed = after.bag - before.bag, before.bag - after.bag
        expected = {**target, "changed_distinct_rows": str(len(added) + len(removed)),
                    "added_multiplicity": str(sum(added.values())), "removed_multiplicity": str(sum(removed.values()))}
        if checked["report_impact"] != expected:
            raise report.DraftError("The predicted rolling impact disagreed with the complete observed result.")
    elif after.bag != before.bag:
        raise report.DraftError("A partition watermark unexpectedly changed the rolling report.")
    verify_control_retention(session, request, after.at, receipt["receipt"], checked["request_sha256"])
    return after, receipt["receipt"], checked["request_sha256"]


def retry_clock(session, view_id, before, request, target, receipt, fingerprint):
    recovered = report.snapshot(session, view_id)
    report.verify_recovery(before, recovered)
    checked = check_control(session, "/source-clocks", request, recovered.at, target, receipt)
    if checked["request_sha256"] != fingerprint:
        raise report.DraftError("The restarted clock check did not preserve the exact request fingerprint.")
    retry = report.call(session, "POST", "/source-clocks", request)
    verify_control_reply(retry, request, recovered.at, replay=True)
    if retry["receipt"] != receipt or report.snapshot(session, view_id) != recovered:
        raise report.DraftError("The exact clock retry changed the original receipt or report.")
    verify_control_retention(session, request, recovered.at, receipt, fingerprint)
    return recovered


def deliver(session, view, table, key_column, before, batch, expected_rejection):
    current = source.partition_status(session, batch, before.at)
    if current["high_water"] != str(int(batch["offset"]) - 1):
        raise report.DraftError("A delivery did not start from its recorded partition offset.")
    markers = source.inspect_keys(session, before.at, batch, table, key_column)
    try:
        checked = source.preflight(session, before.at, batch, "would_apply")
        rejection = source.REVISION_CONFLICT if checked is None else None
    except source.SourceCheckError as error:
        if error.status != 409 or error.code not in DELIVERY_REJECTIONS:
            raise
        checked, rejection = None, error.code
    if rejection is None and expected_rejection is None:
        after, _, _ = source.apply_batch(session, view, before, batch, checked)
        return after, None, True
    if rejection is not None:
        status, reply = report.request(session, "POST", "/source-batches", batch, max_bytes=2 * 1024 * 1024, timeout=10)
        if status != 409 or reply.get("error", {}).get("code") != rejection:
            raise report.DraftError("The checked event-time refusal did not reproduce on submission.")
    after = report.snapshot(session, view)
    retained = source.partition_status(session, batch, before.at)
    if (after != before or any(retained[field] != current[field] for field in ("high_water", "latest_receipt", "latest_request_sha256"))
            or source.inspect_keys(session, before.at, batch, table, key_column) != markers):
        raise report.DraftError("A refused event-time batch advanced its cut, offset, or revision markers.")
    return after, rejection, False


def run(daemon, schema, sql, scenario, reviewed=False):
    tables = {table["name"]: table for table in schema["tables"]}
    validate(scenario, tables)
    source_name = scenario["source_table"]
    partitions = len(scenario["requirements"]["offsets"])
    table = tables[source_name]
    key_column = next(index for index, column in enumerate(table["columns"]) if column["name"] == table["primary_key"])
    steps = []
    failed = False
    with report.local_workspace(daemon) as workspace, ExitStack() as server:
        session = server.enter_context(report.serve(daemon, workspace))
        source_id, view_id, ids = open_catalog(session, tables, sql, scenario, partitions)
        observed = report.snapshot(session, view_id)
        window_geometry(session, view_id, ids[source_name], observed)
        wanted = prerequisites(scenario, source_id, observed.at["instance_id"])
        positions, controls = [0] * partitions, [0] * partitions
        watermarks = [None] * partitions
        clock_position = {"time": utc(scenario["initial_clock"]), "sequence": "1"}
        clock = 1
        for step in scenario["steps"]:
            report.expected_bag(step["expect"]["rows"], observed.columns)
        for step in scenario["steps"]:
            before = observed
            kind = step["kind"]
            retry = "not_requested"
            rejection = None
            expected_rejection = step.get("expected_rejection")
            if kind == "delivery":
                partition = step["partition"]
                batch = {"source_id": source_id, "epoch": "1", "partition": partition,
                         "offset": str(positions[partition] + 1), "events": source.source_events(step, source_name, tables, ids)}
                observed, rejection, committed = deliver(
                    session, view_id, ids[source_name], key_column, before, batch, expected_rejection,
                )
                positions[partition] += int(committed)
            elif kind == "watermark":
                partition = step["partition"]
                controls[partition] += 1
                request = {"source_id": source_id, "epoch": "1", "partition": partition, "sequence": str(controls[partition]),
                           "expected_offset": str(positions[partition]),
                           "action": {"op": "advance_watermark", "watermark": utc(step["time"])}}
                observed, _, _ = advance_control(session, "/source-controls", request, view_id, before)
                watermarks[partition] = step["time"]
            else:
                clock += 1
                request = clock_request(source_id, clock, step["time"])
                target = {"view_id": view_id, "generation": before.generation}
                observed, receipt, fingerprint = advance_control(session, "/source-clocks", request, view_id, before, target)
                clock_position = {"time": request["time"], "sequence": request["sequence"]}
                if step["retry_after_restart"]:
                    server.close()
                    session = server.enter_context(report.serve(daemon, workspace))
                    observed = retry_clock(session, view_id, observed, request, target, receipt, fingerprint)
                    retry = "receipt_and_result_matched"
            check = report.record_check(session, sql, observed, step["name"], step["expect"]["rows"], before)
            check.update(readiness(session, wanted, observed.at, ids[source_name], positions, watermarks, clock_position))
            check.update({"kind": kind, "expected_readiness": step["expect"]["readiness"], "retry_after_restart": retry,
                          "expected_rejection": expected_rejection, "rejection": rejection,
                          "request": {field: step[field] for field in ("partition", "time") if field in step}})
            steps.append(check)
            failed = bool(check["missing"] or check["unexpected"] or check["readiness"] != check["expected_readiness"]
                          or rejection != expected_rejection)
            if failed:
                break
    return {
        "format": RESULT_FORMAT, "outcome": "counterexample" if failed else "matched",
        "expectations": "reviewed" if reviewed else "unreviewed",
        "schema_sha256": report.digest(schema), "scenario_sha256": report.digest(scenario),
        "sql_sha256": sha256(sql.encode("utf-8")).hexdigest(), "columns": observed.columns,
        "requirements": scenario["requirements"], "initial_clock": scenario["initial_clock"], "steps": steps,
    }


def build_draft_request(model, context, effort):
    def obj(**properties):
        return {"type": "object", "properties": properties, "required": list(properties), "additionalProperties": False}

    def array(items):
        return {"type": "array", "items": items}

    string = {"type": "string"}
    partition = {"type": "integer"}
    row = array({"type": ["string", "boolean", "null"]})
    event = obj(revision=string, op={"type": "string", "enum": ["upsert", "delete"]}, values=row)
    expected = obj(readiness={"type": "string", "enum": ["waiting", "ready"]},
                   rows=array(obj(values=row, multiplicity=string)))
    variants = [
        obj(name=string, kind={"type": "string", "enum": ["delivery"]}, partition=partition, events=array(event), expect=expected,
            expected_rejection={"type": ["string", "null"], "enum": [*DELIVERY_REJECTIONS, None]}),
        obj(name=string, kind={"type": "string", "enum": ["watermark"]}, partition=partition, time=string, expect=expected),
        obj(name=string, kind={"type": "string", "enum": ["clock"]}, time=string,
            retry_after_restart={"type": "boolean"}, expect=expected),
    ]
    schema = obj(requirements=obj(offsets=array(string), watermark=string, rolling_time=string),
                 steps=array({"anyOf": variants}))
    request = {
        "model": model, "store": False, "max_output_tokens": 5_000,
        "input": report.canonical(context).decode("utf-8"),
        "instructions": (
            "Invent a bounded synthetic timing scenario for the supplied report and rule, using only the selected "
            "versioned table and partition count. Produce no code, tools, or real values. Supply one target offset "
            "per partition, an effective watermark target, and a rolling time target. Offsets start at one per "
            "partition. Each watermark is independent, the effective watermark waits for all partitions and is "
            "then their minimum. Only a clock step advances evaluation time. The rolling report contains events "
            "strictly above clock minus horizon and at or below clock; future events within the buffer can enter "
            "later. A new event at or below the lower edge returns WINDOW_EXPIRED. A new event beyond the future "
            "buffer returns WINDOW_FUTURE_LIMIT. A refused batch does not advance its offset or change the report. "
            "Use null expected_rejection for an accepted delivery. Keep the three requirements explicit. "
            "Give the full expected result in report column order and "
            "ready only when all requirements are met. Use strings for numeric cells, multiplicity, revision, "
            "and signed UTC microseconds. Use JSON booleans and null for typed cells. Give one to eight steps. "
            "For a useful boundary, leave one partition or the independent clock behind, then advance it. "
            "An exact clock retry should preserve the result. If the rule is too vague to calculate expectations, "
            "return an empty steps array."
        ),
        "text": {"format": {"type": "json_schema", "name": "rowvane_event_time", "strict": True, "schema": schema}},
    }
    if effort:
        request["reasoning"] = {"effort": effort}
    return request


def draft(args, schema, sql):
    table, partitions = args.source_table, args.partitions
    tables = {entry["name"]: entry for entry in schema["tables"]}
    if table not in tables or not 1 <= partitions <= source.MAX_PARTITIONS:
        raise report.DraftError("Choose a supplied source table and one to four partitions.")
    utc(args.initial_clock)
    rule = report.read_text(args.rule_file, report.QUESTION_LIMIT, "rule file").strip()
    if not rule or "\x00" in rule:
        raise report.DraftError("Write a nonempty timing rule as UTF-8 text.")
    report.check_model(args.model)
    credential = os.environ.get("OPENAI_API_KEY", "")
    if args.send:
        report.check_output(args.output)
        if not credential or not credential.isascii() or any(character.isspace() for character in credential):
            raise report.DraftError("Set OPENAI_API_KEY in this process's environment before sending.")
    daemon = args.daemon.resolve()
    context = {"schema": schema, "source_table": table, "initial_clock": args.initial_clock, "partitions": partitions, "rule": rule}
    seed = {"format": SCENARIO_FORMAT, "source_table": table, "initial_clock": args.initial_clock}
    with report.local_workspace(daemon) as workspace, report.serve(daemon, workspace) as session:
        _, view_id, ids = open_catalog(session, tables, sql, seed, partitions)
        observed = report.snapshot(session, view_id)
        context["report_columns"] = observed.columns
        context["rolling_window"] = window_geometry(session, view_id, ids[table], observed)
    request = build_draft_request(args.model, context, args.reasoning_effort)
    if credential and credential in json.dumps(request, ensure_ascii=False):
        raise report.DraftError("Remove the API key from the shared context before continuing.")
    if args.show_request:
        print(json.dumps(request, ensure_ascii=False, indent=2))
        return 0
    response = report.structured_response(report.call_openai(request, credential), "event-time proposal")
    report.fields(response, "requirements steps", "event-time proposal")
    if response["steps"] == []:
        raise report.DraftError("The model proposed no steps. Add a more specific rule or write a local scenario.")
    scenario = {**seed, **response}
    encoded = report.canonical(scenario)
    if credential.encode("ascii") in encoded or len(encoded) + 1 > report.SUITE_LIMIT:
        raise report.DraftError("The proposal contained a credential or exceeded the scenario size limit.")
    validate(scenario, tables)
    if len(scenario["requirements"]["offsets"]) != partitions:
        raise report.DraftError("The proposal changed the chosen partition count.")
    result = run(daemon, schema, sql, scenario)
    rendered = render_result(result)
    report.save_suite(args.output, scenario)
    print(rendered)
    return 0 if result["outcome"] == "matched" else 2


def render_result(result):
    rendered = json.dumps(result, indent=2, ensure_ascii=False)
    if len(rendered.encode("utf-8")) + 1 > report.RESULT_LIMIT:
        raise report.DraftError("The event-time evidence exceeds 8 MiB. Use fewer or smaller steps.")
    return rendered


class Arguments(report.Arguments):
    def error(self, _message):
        self.exit(1, "Invalid options. Run rehearse_event_time.py --help.\n")


def main(argv=None):
    parser = Arguments(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    execute = commands.add_parser("run", help="run an existing event-time scenario offline")
    propose = commands.add_parser("draft", help="prepare and check an optional OpenAI timing scenario")
    for command in (execute, propose):
        command.add_argument("--daemon", type=Path, required=True)
        command.add_argument("--schema", type=Path, required=True)
        command.add_argument("--sql", type=Path, required=True)
    execute.add_argument("--scenario", type=Path, required=True)
    execute.add_argument("--counterexample-output", type=Path)
    execute.add_argument("--reviewed", action="store_true", help="record that you reviewed the expected outcomes")
    propose.add_argument("--source-table", required=True)
    propose.add_argument("--initial-clock", required=True)
    propose.add_argument("--partitions", type=int, required=True)
    propose.add_argument("--rule-file", type=Path, required=True)
    propose.add_argument("--model", required=True)
    propose.add_argument("--reasoning-effort", choices=report.REASONING_EFFORTS)
    propose.add_argument("--output", type=Path)
    mode = propose.add_mutually_exclusive_group(required=True)
    mode.add_argument("--show-request", action="store_true")
    mode.add_argument("--send", action="store_true")
    args = parser.parse_args(argv)
    try:
        schema = report.read_schema(args.schema)
        sql = report.read_text(args.sql, report.SCHEMA_LIMIT, "SQL file")
        if args.command == "draft":
            return draft(args, schema, sql)
        if args.counterexample_output is not None:
            report.check_output(args.counterexample_output)
        scenario = report.read_suite(args.scenario)
        result = run(args.daemon.resolve(), schema, sql, scenario, args.reviewed)
        rendered = render_result(result)
        if args.counterexample_output is not None and result["outcome"] == "counterexample":
            report.save_suite(args.counterexample_output, {**scenario, "steps": scenario["steps"][:len(result["steps"])]})
        print(rendered)
        return 0 if result["outcome"] == "matched" else 2
    except (report.DraftError, RuntimeError) as error:
        print(f"rowvane-event-time: {error}", file=sys.stderr)
    except KeyboardInterrupt:
        print("rowvane-event-time: Event-time rehearsal interrupted.", file=sys.stderr)
    except (OSError, subprocess.SubprocessError, http.client.HTTPException, KeyError, ValueError):
        print("rowvane-event-time: Could not complete the local event-time rehearsal.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, report.interrupt)
    raise SystemExit(main())
