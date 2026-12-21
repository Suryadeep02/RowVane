#!/usr/bin/env python3
"""Compare two SQL reports on the same synthetic transaction history."""

from contextlib import ExitStack
from hashlib import sha256
import http.client
from itertools import zip_longest
import json
from pathlib import Path
import signal
import subprocess
import sys
from uuid import uuid4

if __package__:
    from . import rehearse_report as rehearsal
else:
    import rehearse_report as rehearsal


FORMAT = "rowvane-report-change-review-v1"
HISTORY_FORMAT = "rowvane-report-change-history-v1"
EXPORT_BYTES = 2 * 1024 * 1024
REDUCTION_LIMIT = 12
SEARCH_LIMIT = 8


def bounded_lines(response):
    remaining = EXPORT_BYTES
    while True:
        line = response.readline(remaining + 1)
        if not line:
            return
        remaining -= len(line)
        if remaining < 0:
            raise rehearsal.TrialRefusal("A pinned report exceeded the paired export limit.")
        yield line


def read_pinned(session, first, target):
    if any(first[key] != value for key, value in target.items()):
        raise rehearsal.DraftError("A pinned result belongs to a different report generation.")
    count = first["total_rows"]
    if (not isinstance(count, str) or not rehearsal.INTEGER.fullmatch(count)
            or not 0 <= int(count) < 1 << 64 or first["offset"] != "0"):
        raise rehearsal.DraftError("A pinned result has an invalid row count or initial offset.")
    if int(count) > rehearsal.MAX_ROWS:
        raise rehearsal.TrialRefusal(f"Compare reports of at most {rehearsal.MAX_ROWS} distinct rows.")
    at = rehearsal.cut(first)
    path = f"/snapshot-handles/{first['handle']}/export"
    rows = []

    def collect(row):
        if len(rows) >= int(count):
            raise rehearsal.DraftError("A paired export exceeded its pinned row count.")
        rows.append(row)

    with rehearsal.open_response(session, "GET", path, timeout=10) as response:
        if response.status != 200:
            raise rehearsal.DraftError(f"Paired pinned export returned HTTP {response.status}.")
        rehearsal.verify_export(bounded_lines(response), {**at, **target}, expected_columns=first["columns"],
                                on_row=collect)
    if count != str(len(rows)) or first["rows"] != rows[:1] or (first["next_cursor"] is None) != (len(rows) <= 1):
        raise rehearsal.DraftError("A paired export differed from its pinned first page.")
    columns = rehearsal.report_columns(first)
    bag = rehearsal.actual_bag(rows, columns)
    if first["total_multiplicity"] != str(sum(bag.values())):
        raise rehearsal.DraftError("A paired snapshot declared the wrong total multiplicity.")
    return rehearsal.Snapshot(at, target["generation"], columns, bag)


def paired_at(session, targets, at):
    reply = rehearsal.call(session, "POST", "/report-snapshots", {"minimum": at, "views": targets})
    with ExitStack() as leases:
        pages = reply["snapshots"]
        for page in pages:
            leases.callback(rehearsal.call, session, "DELETE", f"/snapshot-handles/{page['handle']}")
        if (len(pages) != 2 or rehearsal.cut(reply) != at
                or any(rehearsal.cut(page) != at for page in pages)):
            raise rehearsal.DraftError("The paired reports did not come from the exact requested commit.")
        return [read_pinned(session, page, target) for page, target in zip(pages, targets)]


def publish_change(session, targets, prior, producer, sequence, mutations):
    transaction = {"producer_id": producer, "sequence": str(sequence),
                   "expected_commit": prior[0].at["published_commit"], "mutations": mutations}
    checks = [rehearsal.check_step(session, target, before, transaction) for target, before in zip(targets, prior)]
    fingerprint = checks[0]["request_sha256"]
    if checks[1]["request_sha256"] != fingerprint:
        raise rehearsal.DraftError("The two checks staged different transaction fingerprints.")
    receipt = rehearsal.call(session, "POST", "/transactions", transaction)
    after = paired_at(session, targets, rehearsal.cut(receipt))
    for target, before, observed, check in zip(targets, prior, after, checks):
        rehearsal.verify_step(target, before, observed, receipt, check)
    rehearsal.verify_producer(session, after[0].at, transaction, receipt["receipt"], fingerprint)
    return after, transaction, receipt["receipt"], fingerprint


def recover_pair(session, targets, prior, transaction, original, fingerprint):
    at = rehearsal.cut(rehearsal.call(session, "GET", "/status"))
    recovered = paired_at(session, targets, at)
    for before, after in zip(prior, recovered):
        rehearsal.verify_recovery(before, after)
    replay = rehearsal.call(session, "POST", "/transactions", transaction)
    if (not rehearsal.receipt_matches(replay, at, transaction, replay=True) or replay["receipt"] != original
            or paired_at(session, targets, at) != recovered):
        raise rehearsal.DraftError("Retry did not preserve both reports and the exact receipt.")
    rehearsal.verify_producer(session, at, transaction, original, fingerprint)
    return recovered


def compare_pair(pair, name):
    baseline, candidate = pair
    compatible = [item["type"] for item in baseline.columns] == [item["type"] for item in candidate.columns]
    left = rehearsal.ordered_rows(baseline.bag - candidate.bag) if compatible else []
    right = rehearsal.ordered_rows(candidate.bag - baseline.bag) if compatible else []
    if not compatible:
        result = "incompatible"
    else:
        result = "different" if left or right else "matched"
    return {"name": name, "commit": baseline.at["published_commit"], "outcome": result,
            "baseline_only": left, "candidate_only": right}


def evaluate_case(daemon, tables, baseline_sql, candidate_sql, case, compare=compare_pair, validate_initial=None):
    with rehearsal.local_workspace(daemon) as workspace, ExitStack() as server:
        session = server.enter_context(rehearsal.serve(daemon, workspace))
        ids, baseline = rehearsal.register_catalog(session, tables, baseline_sql)
        candidate = rehearsal.register_view(session, "Candidate report", candidate_sql, occupied=ids)
        targets = [{"view_id": view_id, "generation": "1"} for view_id in (baseline, candidate)]
        producer = str(uuid4())
        rehearsal.call(session, "POST", "/producers", {"producer_id": producer, "definition": {"label": "Report review"}})
        pair = paired_at(session, targets, rehearsal.cut(rehearsal.call(session, "GET", "/status")))
        if validate_initial is not None:
            validate_initial(session, targets, pair)
        left_columns, right_columns = (item.columns for item in pair)
        changes = [
            {"position": index, "baseline": left, "candidate": right}
            for index, (left, right) in enumerate(zip_longest(left_columns, right_columns), start=1) if left != right
        ]
        sequence = 0
        if case["seed"]:
            sequence += 1
            pair, _, _, _ = publish_change(
                session, targets, pair, producer, sequence, rehearsal.wire_mutations(case["seed"], tables, ids),
            )
        checks = [compare(pair, "Seed")]
        for step in case["steps"]:
            if checks[-1]["outcome"] != "matched":
                break
            sequence += 1
            pair, transaction, receipt, fingerprint = publish_change(
                session, targets, pair, producer, sequence, rehearsal.wire_mutations(step["mutations"], tables, ids),
            )
            check = compare(pair, step["name"])
            check["retry_after_restart"] = "not_requested"
            if step["retry_after_restart"]:
                server.close()
                session = server.enter_context(rehearsal.serve(daemon, workspace))
                pair = recover_pair(session, targets, pair, transaction, receipt, fingerprint)
                check["retry_after_restart"] = "receipt_and_both_results_matched"
            checks.append(check)
    return {"name": case["name"], "baseline_columns": left_columns, "candidate_columns": right_columns,
            "schema_changes": changes, "checks": checks}


def validate_history(suite, tables):
    if isinstance(suite, dict) and suite.get("format") == HISTORY_FORMAT:
        rehearsal.fields(suite, "format cases", "report change history")
        rehearsal.bounded_list(suite["cases"], rehearsal.MAX_CASES, "Cases", minimum=1)
        cases = []
        for case in suite["cases"]:
            rehearsal.fields(case, "name seed steps", "report change case")
            rehearsal.bounded_list(case["steps"], rehearsal.MAX_STEPS, "Steps")
            steps = []
            for step in case["steps"]:
                rehearsal.fields(step, "name mutations retry_after_restart", "report change step")
                steps.append({**step, "expected": []})
            cases.append({**case, "expected": [], "steps": steps})
        rehearsal.validate_suite({"format": rehearsal.SUITE_FORMAT, "cases": cases}, tables)
    else:
        rehearsal.validate_suite(suite, tables)


def review(daemon, schema, tables, baseline, candidate, suite):
    validate_history(suite, tables)
    cases = [evaluate_case(daemon, tables, baseline, candidate, case) for case in suite["cases"]]
    different = any(case["schema_changes"] or case["checks"][-1]["outcome"] != "matched" for case in cases)
    return {
        "format": FORMAT, "outcome": "different" if different else "matched",
        "schema_sha256": rehearsal.digest(schema), "suite_sha256": rehearsal.digest(suite),
        "baseline_sql_sha256": sha256(baseline.encode("utf-8")).hexdigest(),
        "candidate_sql_sha256": sha256(candidate.encode("utf-8")).hexdigest(),
        "cases": cases,
    }


def first_difference(suite, observations):
    for case, observation in zip(suite["cases"], observations):
        last = observation["checks"][-1]
        if last["outcome"] != "matched":
            prefix = {**case, "steps": case["steps"][:len(observation["checks"]) - 1]}
            return prefix, last
    for case, observation in zip(suite["cases"], observations):
        if observation["schema_changes"]:
            return {**case, "steps": []}, observation["checks"][0]
    return None


def witness_history(case):
    history = {"name": case["name"], "seed": case["seed"], "steps": [
        {name: step[name] for name in ("name", "mutations", "retry_after_restart")} for step in case["steps"]
    ]}
    return {"format": HISTORY_FORMAT, "cases": [history]}


def save_witness(output, case):
    rehearsal.save_suite(output, witness_history(case))


def without(items, index):
    return items[:index] + items[index + 1:]


def possible_reductions(case):
    steps = case["steps"]
    for index in range(len(steps) - 1):
        yield {**case, "steps": without(steps, index)}
    for index in range(len(case["seed"])):
        yield {**case, "seed": without(case["seed"], index)}
    for step_index, step in enumerate(steps):
        inputs = step["mutations"]
        if len(inputs) < 2:
            continue
        for event_index in range(len(inputs)):
            replacement = {**step, "mutations": without(inputs, event_index)}
            yield {**case, "steps": steps[:step_index] + [replacement] + steps[step_index + 1:]}


def event_key(mutation, key_positions):
    table = mutation["table"]
    position = 0 if mutation["op"] == "delete" else key_positions[table]
    return table, mutation["values"][position]


def keys_before_last_step(case, key_positions):
    if not case["steps"]:
        return set()
    keys = {event_key(mutation, key_positions) for mutation in case["seed"]}
    for step in case["steps"][:-1]:
        for mutation in step["mutations"]:
            key = event_key(mutation, key_positions)
            if mutation["op"] == "delete":
                keys.discard(key)
            else:
                keys.add(key)
    return keys


def minimize_witness(daemon, tables, baseline, candidate, case, original):
    summary = {"attempts": 0, "accepted": 0, "refused": 0, "completed": False}
    signature = ("name", "outcome", "baseline_only", "candidate_only")
    key_positions = {
        name: next(index for index, column in enumerate(table["columns"]) if column["name"] == table["primary_key"])
        for name, table in tables.items()
    }
    initial_keys = keys_before_last_step(case, key_positions)
    while True:
        for reduced in possible_reductions(case):
            if reduced["steps"]:
                touched = {event_key(event, key_positions) for event in reduced["steps"][-1]["mutations"]}
                if touched.intersection(initial_keys) != touched.intersection(keys_before_last_step(reduced, key_positions)):
                    # Preserve whether the witnessing change addresses an existing key.
                    continue
            if summary["attempts"] == REDUCTION_LIMIT:
                return case, summary
            summary["attempts"] += 1
            try:
                checks = evaluate_case(daemon, tables, baseline, candidate, reduced)["checks"]
            except rehearsal.TrialRefusal:
                summary["refused"] += 1
                continue
            if (len(checks) == 1 + len(reduced["steps"])
                    and all(checks[-1][field] == original[field] for field in signature)):
                case = reduced
                summary["accepted"] += 1
                break
        else:
            summary["completed"] = True
            return case, summary


def search_variants(seed, tables, key_positions):
    # Match schema order, then the original order of rows in each table.
    rows = [row for name in tables for row in seed if row["table"] == name]
    occupied = {event_key(row, key_positions) for row in rows}

    def clear_values():
        for row in rows:
            name = row["table"]
            for index, column in enumerate(tables[name]["columns"]):
                if index != key_positions[name] and column["nullable"] and row["values"][index] is not None:
                    values = row["values"].copy()
                    values[index] = None
                    yield "clear nullable value", {**row, "values": values}

    def delete_rows():
        for row in rows:
            name, key = event_key(row, key_positions)
            yield "delete row", {"op": "delete", "table": name, "values": [key]}

    def clone_rows():
        for row in rows:
            name = row["table"]
            index = key_positions[name]
            integer = tables[name]["columns"][index]["type"] == "int64"
            # A seed has at most MAX_MUTATIONS rows, so one of these keys is free.
            keys = (str(number) if integer else f"rowvane-synthetic-{number}"
                    for number in range(rehearsal.MAX_MUTATIONS + 1))
            values = row["values"].copy()
            values[index] = next(key for key in keys if (name, key) not in occupied)
            yield "clone row", {**row, "values": values}

    # Give all three classes of change a turn even when a wide row has many
    # nullable columns. Equal proposed mutations consume only one attempt.
    seen = set()
    for group in zip_longest(clear_values(), delete_rows(), clone_rows()):
        for item in group:
            if item is None:
                continue
            kind, mutation = item
            identity = rehearsal.canonical(mutation)
            if identity not in seen:
                seen.add(identity)
                yield kind, mutation
                if len(seen) == SEARCH_LIMIT:
                    return


def search(daemon, schema, tables, baseline, candidate, source):
    validate_history(source, tables)
    if len(source["cases"]) != 1 or source["cases"][0]["steps"]:
        raise rehearsal.DraftError("Search requires one seed-only case with no existing steps.")
    original = source["cases"][0]
    seed = {"name": original["name"], "seed": original["seed"], "steps": []}
    key_positions = {
        name: next(index for index, column in enumerate(table["columns"]) if column["name"] == table["primary_key"])
        for name, table in tables.items()
    }
    if len({event_key(row, key_positions) for row in seed["seed"]}) != len(seed["seed"]):
        raise rehearsal.DraftError("Search requires distinct seed primary keys within each table.")

    selected = {"format": HISTORY_FORMAT, "cases": [seed]}
    result = review(daemon, schema, tables, baseline, candidate, selected)
    summary = {"seed_suite_sha256": rehearsal.digest(source), "attempts": 0, "checked": 0, "refused": 0,
               "limit": SEARCH_LIMIT}
    if result["outcome"] == "matched":
        for index, (kind, mutation) in enumerate(search_variants(seed["seed"], tables, key_positions), start=1):
            summary["attempts"] += 1
            step = {"name": f"Search {index}: {kind}", "mutations": [mutation], "retry_after_restart": False}
            trial = {"format": HISTORY_FORMAT, "cases": [{**seed, "steps": [step]}]}
            if len(rehearsal.canonical(trial)) + 1 > rehearsal.SUITE_LIMIT:
                summary["refused"] += 1
                continue
            try:
                observation = review(daemon, schema, tables, baseline, candidate, trial)
            except rehearsal.TrialRefusal:
                summary["refused"] += 1
                continue
            summary["checked"] += 1
            selected, result = trial, observation
            if result["outcome"] != "matched":
                break

    if result["outcome"] == "different":
        differs = result["cases"][0]["checks"][-1]["outcome"] == "different"
        summary["status"] = "witness" if differs else "schema_difference"
    else:
        summary["status"] = "incomplete" if summary["refused"] else "exhausted"
    result["search"] = summary
    return selected, result


class Arguments(rehearsal.Arguments):
    def error(self, _message):
        self.exit(1, "Invalid options. Run review_report_change.py --help.\n")


def main(argv=None):
    parser = Arguments(description=__doc__)
    parser.add_argument("--daemon", type=Path, required=True)
    parser.add_argument("--schema", type=Path, required=True)
    parser.add_argument("--baseline-sql", type=Path, required=True)
    parser.add_argument("--candidate-sql", type=Path, required=True)
    parser.add_argument("--suite", type=Path, required=True)
    parser.add_argument("--counterexample-output", type=Path, help="save a new file with the first distinguishing case")
    parser.add_argument("--minimize", action="store_true", help="replay up to 12 reductions of the first row witness")
    parser.add_argument("--search", action="store_true", help="try up to eight local single-step variants of one seed-only case")
    args = parser.parse_args(argv)
    try:
        if args.minimize and args.counterexample_output is None:
            raise rehearsal.DraftError("Minimizing a witness requires --counterexample-output.")
        if args.counterexample_output is not None:
            rehearsal.check_output(args.counterexample_output)
        schema = rehearsal.read_schema(args.schema)
        tables = {table["name"]: table for table in schema["tables"]}
        daemon = args.daemon.resolve()
        baseline = rehearsal.read_text(args.baseline_sql, rehearsal.SCHEMA_LIMIT, "baseline SQL file")
        candidate = rehearsal.read_text(args.candidate_sql, rehearsal.SCHEMA_LIMIT, "candidate SQL file")
        suite = rehearsal.read_suite(args.suite)
        if args.search:
            suite, result = search(daemon, schema, tables, baseline, candidate, suite)
        else:
            result = review(daemon, schema, tables, baseline, candidate, suite)
        witness = first_difference(suite, result["cases"]) if args.counterexample_output is not None else None
        if witness is not None:
            case, check = witness
            if args.minimize and check["outcome"] == "different":
                case, result["minimization"] = minimize_witness(daemon, tables, baseline, candidate, case, check)
                if result["minimization"]["accepted"]:
                    result["minimization"]["witness_sha256"] = rehearsal.digest(witness_history(case))
        rendered = json.dumps(result, indent=2, ensure_ascii=False)
        if len(rendered.encode("utf-8")) + 1 > rehearsal.RESULT_LIMIT:
            raise rehearsal.DraftError("The review evidence exceeds 8 MiB. Use fewer or smaller cases.")
        if witness is not None:
            save_witness(args.counterexample_output, case)
        print(rendered)
        if args.search and result["search"]["status"] == "incomplete":
            return 1
        return 0 if result["outcome"] == "matched" else 2
    except (rehearsal.DraftError, RuntimeError) as error:
        print(f"rowvane-review: {error}", file=sys.stderr)
    except KeyboardInterrupt:
        print("rowvane-review: Report change review interrupted.", file=sys.stderr)
    except (OSError, subprocess.SubprocessError, http.client.HTTPException, KeyError, ValueError):
        print("rowvane-review: Could not complete the local report change review.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, rehearsal.interrupt)
    raise SystemExit(main())
