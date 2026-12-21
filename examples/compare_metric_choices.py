#!/usr/bin/env python3
"""Compare competing interpretations of a business metric using synthetic change histories."""

from contextlib import ExitStack
import http.client
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from uuid import uuid4

if __package__:
    from . import rehearse_report as rehearsal, review_report_change as comparison
    from .draft_report import call_openai, validate_schema
else:
    import rehearse_report as rehearsal
    import review_report_change as comparison
    from draft_report import call_openai, validate_schema


PROPOSAL_FORMAT = "rowvane-metric-choices-v1"
SELECTION_FORMAT = "rowvane-metric-selection-v1"
DECISION_FORMAT = "rowvane-metric-decision-v1"
REGRESSION_FORMAT = "rowvane-metric-regression-v1"
DECISION_LIMIT = 1024 * 1024
CHOICES = ("first", "second")
SQL_LIMIT = 8192


def build_request(model, schema, question, effort):
    def obj(**properties):
        return {"type": "object", "properties": properties, "required": list(properties), "additionalProperties": False}

    def array(items):
        return {"type": "array", "items": items}

    string = {"type": "string"}
    row = array({"type": ["string", "boolean", "null"]})
    mutation = obj(op={"type": "string", "enum": ["upsert", "delete"]}, table=string, values=row)
    step = obj(name=string, mutations=array(mutation), retry_after_restart={"type": "boolean"})
    case = obj(name=string, seed=array(mutation), steps=array(step))
    interpretation = obj(label=string, rule=string, sql=string)
    request = {
        "model": model, "store": False, "max_output_tokens": 4000,
        "input": rehearsal.canonical({"schema": schema, "question": question}).decode("utf-8"),
        "instructions": (
            "Propose two plausible interpretations of the business question that could produce different results. "
            "Give each a short distinct label, explain its business rule, and give one read-only SELECT query "
            "using only the supplied table and column identifiers. Use the same report columns, aliases and "
            "types if possible. Prefer simple joins, filters, GROUP BY and supported aggregate functions. "
            "Invent one to three small synthetic transaction cases that could distinguish the interpretations. "
            "Use full rows in table column order for upserts and a one-element values array for a primary-key "
            "delete. Seeds may only upsert. Use strings for integers, exact fixed-scale decimals and UTC "
            "microseconds since the epoch. Use JSON true, false and null for booleans and NULL. "
            "Include a plausible boundary or correction (such as an unknown quantity) where appropriate. "
            "Prefer one or two mutations per step. Set retry_after_restart when replaying the same transaction "
            "would be meaningful. Do not predict results or provide expected counts; native comparison will "
            "measure them. Do not use real records, external facts or tools. If the question and schema do "
            "not permit two plausible interpretations, return an empty cases array."
        ),
        "text": {"format": {"type": "json_schema", "name": "rowvane_metric_choices", "strict": True,
                            "schema": obj(choices=obj(first=interpretation, second=interpretation),
                                          cases=array(case))}},
    }
    if effort:
        request["reasoning"] = {"effort": effort}
    return request


def validate_interpretation(item):
    rehearsal.fields(item, "label rule sql", "metric interpretation")
    for field, limit in (("label", 100), ("rule", 1024), ("sql", SQL_LIMIT)):
        if not rehearsal.small_text(item[field], limit) or not item[field].strip():
            raise rehearsal.DraftError(f"A metric {field} must be nonempty text within {limit} bytes.")


def check_size(document):
    if len(rehearsal.canonical(document)) + 1 > rehearsal.SUITE_LIMIT:
        raise rehearsal.DraftError("The metric artifact exceeds the saved suite size limit. Use smaller cases.")


def validate_proposal(proposal, schema, tables):
    rehearsal.fields(proposal, "format schema_sha256 choices history", "metric proposal")
    if proposal["format"] != PROPOSAL_FORMAT or proposal["schema_sha256"] != rehearsal.digest(schema):
        raise rehearsal.DraftError("The metric proposal must match the selected schema.")
    choices = proposal["choices"]
    rehearsal.fields(choices, "first second", "metric choices")
    for choice in CHOICES:
        validate_interpretation(choices[choice])
    for field in ("label", "rule", "sql"):
        if choices["first"][field].strip() == choices["second"][field].strip():
            raise rehearsal.DraftError("Provide two distinct metric interpretations.")
    history = proposal["history"]
    if not isinstance(history, dict) or history.get("format") != comparison.HISTORY_FORMAT:
        raise rehearsal.DraftError("The metric proposal must contain synthetic history without expected results.")
    comparison.validate_history(history, tables)
    check_size(proposal)


def compare(daemon, schema, tables, proposal):
    choices = proposal["choices"]
    return comparison.review(daemon, schema, tables, choices["first"]["sql"], choices["second"]["sql"],
                             proposal["history"])


def capture_decision_bags(daemon, tables, proposal, case_index, step_count, review_case):
    """Reproduce the first difference using two pinned reports at the same published cut."""
    case = proposal["history"]["cases"][case_index]
    check = review_case["checks"][step_count]
    first_sql, second_sql = (proposal["choices"][choice]["sql"] for choice in CHOICES)
    with rehearsal.local_workspace(daemon) as workspace, ExitStack() as server:
        session = server.enter_context(rehearsal.serve(daemon, workspace))
        ids, first = rehearsal.register_catalog(session, tables, first_sql)
        second = rehearsal.register_view(session, "Second interpretation", second_sql, occupied=ids)
        targets = [{"view_id": view_id, "generation": "1"} for view_id in (first, second)]
        producer = str(uuid4())
        rehearsal.call(session, "POST", "/producers", {"producer_id": producer, "definition": {"label": "Metric decision"}})
        pair = comparison.paired_at(session, targets, rehearsal.cut(rehearsal.call(session, "GET", "/status")))
        sequence = 0
        if case["seed"]:
            sequence += 1
            pair, _, _, _ = comparison.publish_change(
                session, targets, pair, producer, sequence, rehearsal.wire_mutations(case["seed"], tables, ids))
        for step in case["steps"][:step_count]:
            sequence += 1
            pair, transaction, receipt, fingerprint = comparison.publish_change(
                session, targets, pair, producer, sequence, rehearsal.wire_mutations(step["mutations"], tables, ids))
            if step["retry_after_restart"]:
                server.close()
                session = server.enter_context(rehearsal.serve(daemon, workspace))
                pair = comparison.recover_pair(session, targets, pair, transaction, receipt, fingerprint)
        actual = comparison.compare_pair(pair, check["name"])
        if (any(actual[field] != check[field] for field in actual)
                or pair[0].columns != review_case["baseline_columns"] or pair[1].columns != review_case["candidate_columns"]):
            raise rehearsal.DraftError("The native replay did not reproduce the distinguishing result.")
        return {"case_index": case_index, "step_count": step_count, "commit": actual["commit"],
                "first": rehearsal.ordered_rows(pair[0].bag), "second": rehearsal.ordered_rows(pair[1].bag)}


def build_decision(daemon, schema, tables, proposal):
    review = compare(daemon, schema, tables, proposal)
    if any(case["schema_changes"] for case in review["cases"]):
        raise rehearsal.DraftError("A metric decision needs both interpretations to have the same output schema. Review the column change separately.")
    for case_index, case in enumerate(review["cases"]):
        step_count = len(case["checks"]) - 1
        check = case["checks"][-1]
        if check["outcome"] == "different":
            observation = capture_decision_bags(daemon, tables, proposal, case_index, step_count, case)
            decision = {"format": DECISION_FORMAT, "schema": schema, "proposal": proposal,
                        "proposal_sha256": rehearsal.digest(proposal), "review": review, "observation": observation}
            decision["binding_sha256"] = rehearsal.digest(decision)
            if len(rehearsal.canonical(decision)) + 1 > DECISION_LIMIT:
                raise rehearsal.DraftError("Metric decision exceeds 1 MiB. Use a smaller synthetic history.")
            return decision
    raise rehearsal.DraftError("No distinguishing result was observed in the synthetic cases. Add a case that exercises the difference.")


def read_decision_artifact(path):
    def reject_number(_value):
        raise rehearsal.DraftError("Metric evidence must use exact unsigned integer indices.")

    def integer(value):
        if value.startswith("-"):
            reject_number(value)
        return int(value)

    try:
        return json.loads(rehearsal.read_text(path, DECISION_LIMIT, "metric evidence file"),
                          object_pairs_hook=rehearsal.unique_object, parse_int=integer,
                          parse_float=reject_number, parse_constant=reject_number)
    except (ValueError, RecursionError):
        raise rehearsal.DraftError("Choose a valid metric evidence JSON file.") from None


def verify_binding(document):
    if document["binding_sha256"] != rehearsal.digest({key: value for key, value in document.items()
                                                        if key != "binding_sha256"}):
        raise rehearsal.DraftError("The metric evidence binding does not match its contents.")


def decision_context(decision):
    rehearsal.fields(decision, "format schema proposal proposal_sha256 review observation binding_sha256", "metric decision")
    verify_binding(decision)
    if decision["format"] != DECISION_FORMAT:
        raise rehearsal.DraftError("Choose a supported metric decision file.")
    schema = validate_schema(decision["schema"])
    if len(rehearsal.canonical(schema)) > rehearsal.SCHEMA_LIMIT:
        raise rehearsal.DraftError("The selected schema exceeds the schema size limit.")
    tables = {table["name"]: table for table in schema["tables"]}
    validate_proposal(decision["proposal"], schema, tables)
    if decision["proposal_sha256"] != rehearsal.digest(decision["proposal"]):
        raise rehearsal.DraftError("The metric proposal binding does not match.")
    return schema, tables


def verify_native_decision(daemon, decision, schema, tables):
    observed = build_decision(daemon, schema, tables, decision["proposal"])
    if rehearsal.canonical(observed) != rehearsal.canonical(decision):
        raise rehearsal.DraftError("Native replay did not reproduce the recorded metric decision.")


def regression_document(decision, choice):
    if choice not in CHOICES:
        raise rehearsal.DraftError("Choose one of the two interpretations explicitly.")
    observation = decision["observation"]
    case_index, step_count = observation["case_index"], observation["step_count"]
    case = decision["proposal"]["history"]["cases"][case_index]
    witness = comparison.witness_history({**case, "steps": case["steps"][:step_count]})
    case_review = decision["review"]["cases"][case_index]
    columns = case_review["baseline_columns" if choice == "first" else "candidate_columns"]
    regression = {"format": REGRESSION_FORMAT, "choice": choice, "decision": decision,
                  "witness_sha256": rehearsal.digest(witness),
                  "expected": {"columns": columns, "rows": observation[choice]}}
    regression["binding_sha256"] = rehearsal.digest(regression)
    if len(rehearsal.canonical(regression)) + 1 > DECISION_LIMIT:
        raise rehearsal.DraftError("The metric regression exceeds 1 MiB. Use smaller synthetic cases.")
    return regression


def candidate_at_witness(daemon, tables, sql, case, step_count):
    """Read the candidate's actual complete bag at the original distinguishing change."""
    with rehearsal.local_workspace(daemon) as workspace, ExitStack() as server:
        session = server.enter_context(rehearsal.serve(daemon, workspace))
        ids, view_id = rehearsal.register_catalog(session, tables, sql)
        producer = str(uuid4())
        rehearsal.call(session, "POST", "/producers", {"producer_id": producer, "definition": {"label": "Metric regression"}})
        observed = rehearsal.snapshot(session, view_id)
        sequence = 0
        if case["seed"]:
            sequence += 1
            observed, _, _ = rehearsal.commit_step(session, view_id, observed, {
                "producer_id": producer, "sequence": str(sequence), "expected_commit": observed.at["published_commit"],
                "mutations": rehearsal.wire_mutations(case["seed"], tables, ids),
            })
        for step in case["steps"][:step_count]:
            sequence += 1
            transaction = {"producer_id": producer, "sequence": str(sequence), "expected_commit": observed.at["published_commit"],
                           "mutations": rehearsal.wire_mutations(step["mutations"], tables, ids)}
            observed, receipt, fingerprint = rehearsal.commit_step(session, view_id, observed, transaction)
            if step["retry_after_restart"]:
                server.close()
                session = server.enter_context(rehearsal.serve(daemon, workspace))
                observed = rehearsal.check_replay(session, view_id, observed, transaction, receipt, fingerprint)
        rehearsal.fresh_calculation(session, sql, observed)
        return {"columns": observed.columns, "rows": rehearsal.ordered_rows(observed.bag)}


def check_regression(daemon, regression, candidate_sql):
    rehearsal.fields(regression, "format choice decision witness_sha256 expected binding_sha256", "metric regression")
    verify_binding(regression)
    decision = regression["decision"]
    schema, tables = decision_context(decision)
    verify_native_decision(daemon, decision, schema, tables)
    if rehearsal.canonical(regression_document(decision, regression["choice"])) != rehearsal.canonical(regression):
        raise rehearsal.DraftError("The regression does not match the chosen decision and witness.")
    observation = decision["observation"]
    case = decision["proposal"]["history"]["cases"][observation["case_index"]]
    actual = candidate_at_witness(daemon, tables, candidate_sql, case, observation["step_count"])
    expected = regression["expected"]
    return {"format": "rowvane-metric-regression-result-v1", "choice": regression["choice"],
            "outcome": "matched" if actual == expected else "different",
            "regression_sha256": regression["binding_sha256"], "expected": expected, "observed": actual}


def record_case(daemon, tables, sql, case):
    """Capture the actual native result after every change, including those after the first difference."""
    with rehearsal.local_workspace(daemon) as workspace, ExitStack() as server:
        session = server.enter_context(rehearsal.serve(daemon, workspace))
        ids, view_id = rehearsal.register_catalog(session, tables, sql)
        producer = str(uuid4())
        rehearsal.call(session, "POST", "/producers", {"producer_id": producer, "definition": {"label": "Metric choice"}})
        observed = rehearsal.snapshot(session, view_id)
        sequence = 0
        if case["seed"]:
            sequence += 1
            observed, _, _ = rehearsal.commit_step(session, view_id, observed, {
                "producer_id": producer, "sequence": str(sequence),
                "expected_commit": observed.at["published_commit"],
                "mutations": rehearsal.wire_mutations(case["seed"], tables, ids),
            })
        rehearsal.fresh_calculation(session, sql, observed)
        expected = rehearsal.ordered_rows(observed.bag)
        steps = []
        for step in case["steps"]:
            sequence += 1
            transaction = {
                "producer_id": producer, "sequence": str(sequence),
                "expected_commit": observed.at["published_commit"],
                "mutations": rehearsal.wire_mutations(step["mutations"], tables, ids),
            }
            observed, receipt, fingerprint = rehearsal.commit_step(session, view_id, observed, transaction)
            rehearsal.fresh_calculation(session, sql, observed)
            if step["retry_after_restart"]:
                server.close()
                session = server.enter_context(rehearsal.serve(daemon, workspace))
                observed = rehearsal.check_replay(session, view_id, observed, transaction, receipt, fingerprint)
            steps.append({**step, "expected": rehearsal.ordered_rows(observed.bag)})
        return {**case, "expected": expected, "steps": steps}


def build_selection(daemon, tables, proposal, choice):
    interpretation = proposal["choices"][choice]
    suite = {"format": rehearsal.SUITE_FORMAT, "cases": [
        record_case(daemon, tables, interpretation["sql"], case) for case in proposal["history"]["cases"]
    ]}
    rehearsal.validate_suite(suite, tables)
    selection = {"format": SELECTION_FORMAT, "schema_sha256": proposal["schema_sha256"],
                 "choice": choice, "interpretation": interpretation, "suite": suite}
    check_size(selection)
    return selection


def draft(options, schema, tables):
    question = rehearsal.read_text(options.question_file, rehearsal.QUESTION_LIMIT, "question file").strip()
    if not question or "\x00" in question:
        raise rehearsal.DraftError("Write a nonempty business question as UTF-8 text.")
    rehearsal.check_model(options.model)
    key = os.environ.get("OPENAI_API_KEY", "")
    request = build_request(options.model, schema, question, options.reasoning_effort)
    if key and key in rehearsal.canonical(request).decode("utf-8"):
        raise rehearsal.DraftError("Remove the API key from the shared context before continuing.")
    if options.show_request:
        print(json.dumps(request, ensure_ascii=False, indent=2))
        return
    rehearsal.check_output(options.output)
    if options.daemon is None:
        raise rehearsal.DraftError("Specify a local daemon executable with --daemon before sending.")
    if not key or not key.isascii() or any(character.isspace() for character in key):
        raise rehearsal.DraftError("Set OPENAI_API_KEY in this process's environment before sending.")
    daemon = options.daemon.resolve()
    with rehearsal.local_workspace(daemon) as workspace, rehearsal.serve(daemon, workspace) as session:
        rehearsal.register_tables(session, tables)
    response = rehearsal.structured_response(call_openai(request, key), "metric choices proposal",
                                             object_pairs_hook=rehearsal.unique_object)
    rehearsal.fields(response, "choices cases", "metric choices proposal")
    proposal = {"format": PROPOSAL_FORMAT, "schema_sha256": rehearsal.digest(schema),
                "choices": response["choices"],
                "history": {"format": comparison.HISTORY_FORMAT, "cases": response["cases"]}}
    if key.encode("ascii") in rehearsal.canonical(proposal):
        raise rehearsal.DraftError("The proposal contained a credential.")
    validate_proposal(proposal, schema, tables)
    compare(daemon, schema, tables, proposal)
    # Check the full history for both choices, even if paired comparison stopped at an early witness.
    for choice in CHOICES:
        build_selection(daemon, tables, proposal, choice)
    rehearsal.save_suite(options.output, proposal)
    print("Saved two locally checked interpretations. Compare the observed results before choosing a rule.")


def validate_selection(selection, schema, tables):
    rehearsal.fields(selection, "format schema_sha256 choice interpretation suite", "metric selection")
    if selection["format"] != SELECTION_FORMAT or selection["schema_sha256"] != rehearsal.digest(schema):
        raise rehearsal.DraftError("The metric selection must match the selected schema.")
    if selection["choice"] not in CHOICES:
        raise rehearsal.DraftError("Choose a supported metric interpretation.")
    validate_interpretation(selection["interpretation"])
    rehearsal.validate_suite(selection["suite"], tables)


def render_evidence(result):
    rendered = json.dumps(result, ensure_ascii=False, indent=2)
    if len(rendered.encode("utf-8")) + 1 > rehearsal.RESULT_LIMIT:
        raise rehearsal.DraftError("The metric evidence exceeds 8 MiB. Use fewer or smaller cases.")
    return rendered


class Arguments(rehearsal.Arguments):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, allow_abbrev=False, **kwargs)

    def error(self, _message):
        self.exit(1, "Invalid options. Run compare_metric_choices.py --help.\n")


def main(argv=None):
    parser = Arguments(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    propose = commands.add_parser("draft", help="preview or request two proposed metric interpretations")
    contrast = commands.add_parser("compare", help="compare both interpretations locally on the same commit")
    decision = commands.add_parser("decision", help="save the first observed distinguishing change for review in the console")
    choose = commands.add_parser("choose", help="save native-observed expectations for an explicitly chosen interpretation")
    replay = commands.add_parser("rehearse", help="retest the selected interpretation offline")
    save_regression = commands.add_parser("save-regression", help="freeze one explicitly chosen native decision")
    regression = commands.add_parser("regress", help="check candidate SQL against the frozen native decision offline")
    for command in (propose, contrast, choose, replay, decision):
        command.add_argument("--schema", type=Path, required=True)
        command.add_argument("--daemon", type=Path, required=command is not propose)
    propose.add_argument("--question-file", type=Path, required=True)
    propose.add_argument("--model", required=True)
    propose.add_argument("--reasoning-effort", choices=rehearsal.REASONING_EFFORTS)
    propose.add_argument("--output", type=Path, help="new private proposal file (required when sending)")
    mode = propose.add_mutually_exclusive_group(required=True)
    mode.add_argument("--show-request", action="store_true", help="preview selected schema and question without sending")
    mode.add_argument("--send", action="store_true", help="send the reviewed schema and question to OpenAI")
    for command in (contrast, choose, decision):
        command.add_argument("--proposal", type=Path, required=True)
    contrast.add_argument("--counterexample-output", type=Path, help="save the first distinguishing synthetic history")
    choose.add_argument("--choice", choices=CHOICES, required=True)
    choose.add_argument("--output", type=Path, required=True, help="new private selection file")
    decision.add_argument("--output", type=Path, required=True, help="new private metric decision file")
    replay.add_argument("--selection", type=Path, required=True)
    replay.add_argument("--reviewed", action="store_true", help="confirm a person reviewed the expected results")
    save_regression.add_argument("--daemon", type=Path, required=True)
    save_regression.add_argument("--decision", type=Path, required=True)
    save_regression.add_argument("--choice", choices=CHOICES, required=True)
    save_regression.add_argument("--output", type=Path, required=True, help="new private metric regression file")
    regression.add_argument("--daemon", type=Path, required=True)
    regression.add_argument("--regression", type=Path, required=True)
    regression.add_argument("--candidate-sql", type=Path, required=True)
    options = parser.parse_args(argv)
    try:
        if options.command == "save-regression":
            rehearsal.check_output(options.output)
            recorded = read_decision_artifact(options.decision)
            schema, tables = decision_context(recorded)
            verify_native_decision(options.daemon.resolve(), recorded, schema, tables)
            rehearsal.save_suite(options.output, regression_document(recorded, options.choice))
            print("Saved a private metric regression with the selected native expectation.")
            return 0
        if options.command == "regress":
            recorded = read_decision_artifact(options.regression)
            sql = rehearsal.read_text(options.candidate_sql, 32 * 1024, "candidate SQL file")
            result = check_regression(options.daemon.resolve(), recorded, sql)
            print(render_evidence(result))
            return 0 if result["outcome"] == "matched" else 2
        schema = rehearsal.read_schema(options.schema)
        tables = {table["name"]: table for table in schema["tables"]}
        if options.command == "draft":
            draft(options, schema, tables)
            return 0
        daemon = options.daemon.resolve()
        if options.command == "rehearse":
            selection = rehearsal.read_suite(options.selection)
            validate_selection(selection, schema, tables)
            result = rehearsal.run(daemon, schema, selection["interpretation"]["sql"], selection["suite"], options.reviewed)
            print(render_evidence(result))
            return 0 if result["outcome"] == "matched" else 2
        proposal = rehearsal.read_suite(options.proposal)
        validate_proposal(proposal, schema, tables)
        if options.command == "compare":
            if options.counterexample_output is not None:
                rehearsal.check_output(options.counterexample_output)
            result = compare(daemon, schema, tables, proposal)
            rendered = render_evidence(result)
            if options.counterexample_output is not None:
                witness = comparison.first_difference(proposal["history"], result["cases"])
                if witness is not None:
                    comparison.save_witness(options.counterexample_output, witness[0])
            print(rendered)
            return 0 if result["outcome"] == "matched" else 2
        rehearsal.check_output(options.output)
        if options.command == "decision":
            result = build_decision(daemon, schema, tables, proposal)
            rehearsal.save_suite(options.output, result)
            print("Saved a locally observed metric decision. Open the file in Report rehearsal to review both results.")
            return 0
        selection = build_selection(daemon, tables, proposal, options.choice)
        rehearsal.save_suite(options.output, selection)
        print("Saved a locally observed fixture. Review the expected results before use.")
        return 0
    except (rehearsal.DraftError, RuntimeError) as error:
        print(f"rowvane-metric-choices: {error}", file=sys.stderr)
    except KeyboardInterrupt:
        print("rowvane-metric-choices: Comparison interrupted.", file=sys.stderr)
    except (OSError, subprocess.SubprocessError, http.client.HTTPException, KeyError, ValueError, TypeError, RecursionError):
        print("rowvane-metric-choices: Could not complete the metric comparison.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, rehearsal.interrupt)
    raise SystemExit(main())
