"""Watch a RowVane view and render only complete, verified results."""

import argparse
from contextlib import suppress
from http.client import HTTPException
import json
import os
from pathlib import Path
import stat
import sys
import time
from urllib.parse import urlencode
from uuid import UUID

from revenue_integration import ExportLimit, open_response, verify_export


class RefreshNeeded(Exception):
    """The next attempt needs a fresh session, cursor, or snapshot."""


RETRY = (RefreshNeeded, OSError, HTTPException)
CUT_KEYS = ("instance_id", "run_id", "view_id", "generation", "published_commit")
MAX_EVENT_BYTES = 4 * 1024
MAX_RESUME_BYTES = 4 * 1024
RESUME_FORMAT = "rowvane-view-resume-v1"


def canonical_id(value):
    if not isinstance(value, str) or len(value) != 36:
        return False
    try:
        parsed = UUID(value)
        return parsed.version == 4 and str(parsed) == value
    except ValueError:
        return False


def checked_lineage(value):
    if isinstance(value, dict):
        kind = value.get("kind")
        if kind == "original" and set(value) == {"kind"}:
            return dict(value)
        if kind == "guarded" and set(value) == {"kind", "backup_index_sha256"}:
            digest = value["backup_index_sha256"]
            if isinstance(digest, str) and len(digest) == 64 and all(c in "0123456789abcdef" for c in digest):
                return dict(value)
        if kind == "released" and set(value) == {"kind", "authority_epoch"} and canonical_id(value["authority_epoch"]):
            return dict(value)
    raise RuntimeError("WATCH_LINEAGE_PROTOCOL: the daemon returned an invalid write lineage")


def checked_resume_token(value):
    invalid = RuntimeError("WATCH_RESUME_TOKEN: provide a valid versioned view resume token")
    if (not isinstance(value, dict)
            or set(value) != {"format", "instance_id", "write_lineage", "view_id", "generation", "published_commit"}
            or value["format"] != RESUME_FORMAT
            or not canonical_id(value["instance_id"]) or not canonical_id(value["view_id"])):
        raise invalid
    generation, commit = parse_u64(value["generation"]), parse_u64(value["published_commit"])
    if generation is None or commit is None or not 0 < generation <= commit:
        raise invalid
    try:
        return {**value, "write_lineage": checked_lineage(value["write_lineage"])}
    except RuntimeError as exc:
        raise invalid from exc


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def read_resume_token(path):
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as file:
            if not stat.S_ISREG(os.fstat(file.fileno()).st_mode):
                raise ValueError("resume token needs a regular file")
            data = file.read(MAX_RESUME_BYTES + 1)
        if len(data) > MAX_RESUME_BYTES:
            raise ValueError("resume token too large")
        return checked_resume_token(json.loads(data.decode("utf-8"), object_pairs_hook=unique_pairs))
    except (OSError, ValueError, UnicodeError, RecursionError) as exc:
        raise RuntimeError("WATCH_RESUME_TOKEN: provide a bounded versioned view resume token") from exc


def json_response(session, method, route, payload=None):
    with open_response(session, method, route, payload) as response:
        if response.status in (401, 410, 429, 503):
            raise RefreshNeeded
        if response.status != 200:
            raise RuntimeError(f"{method} {route} returned HTTP {response.status}")
        try:
            return json.load(response, object_pairs_hook=unique_pairs)
        except (ValueError, RecursionError) as exc:
            raise RuntimeError("WATCH_PROTOCOL: the daemon returned invalid JSON") from exc


def read_snapshot(session, view, page_size, status, *, expected_generation=None, after_commit=None):
    first = json_response(session, "POST", f"/views/{view}/snapshot-handles", {"page_size": str(page_size)})
    route = f"/snapshot-handles/{first['handle']}"
    try:
        minimum = parse_u64(status.get("published_commit"))
        observed = parse_u64(first.get("published_commit"))
        generation = parse_u64(first.get("generation"))
        if (minimum is None or observed is None or generation is None or not 0 < generation <= observed
                or not canonical_id(status.get("run_id")) or status["run_id"] != session.get("run_id")
                or status["run_id"] != status["event_cursor"]["run_id"]):
            raise RuntimeError("WATCH_PROTOCOL: the daemon returned an invalid snapshot cut")
        if (first["run_id"] != status["event_cursor"]["run_id"] or first["instance_id"] != status["instance_id"]
                or first["view_id"] != view or observed < minimum):
            raise RefreshNeeded
        cut = {key: first[key] for key in CUT_KEYS}
        if expected_generation is not None and first["generation"] != str(expected_generation):
            raise RuntimeError("VIEW_GENERATION_CHANGED: the saved view generation differs from the requested generation")
        if after_commit is not None:
            if observed < after_commit:
                raise RuntimeError("WATCH_CHECKPOINT_AHEAD: the selected view has not reached the supplied commit checkpoint")
            if observed == after_commit:
                return cut
        page_keys = (*CUT_KEYS, "handle", "columns", "total_rows", "total_multiplicity")
        total_rows = parse_u64(first.get("total_rows"))
        if total_rows is None:
            raise RefreshNeeded
        page, rows = first, []
        while True:
            page_rows = page["rows"]
            if not isinstance(page_rows, list):
                raise RefreshNeeded
            count = len(rows) + len(page_rows)
            if (any(page[key] != first[key] for key in page_keys) or page["offset"] != str(len(rows))
                    or count > total_rows
                    or (page["next_cursor"] is not None and (not page_rows or count == total_rows))):
                raise RefreshNeeded
            rows.extend(page_rows)
            if page["next_cursor"] is None:
                break
            page = json_response(session, "GET", f"{route}/pages/{page['next_cursor']}")
        if (total_rows != len(rows)
                or first["total_multiplicity"] != str(sum(int(row["multiplicity"]) for row in rows))):
            raise RefreshNeeded
        with open_response(session, "GET", route + "/export") as reply:
            if reply.status in (401, 410, 429, 503):
                raise RefreshNeeded
            if reply.status != 200:
                raise RuntimeError(f"Pinned export returned HTTP {reply.status}")
            try:
                verify_export(reply, cut, expected_rows=rows, expected_columns=first["columns"])
            except ExportLimit:
                raise
            except (RuntimeError, json.JSONDecodeError) as exc:
                raise RefreshNeeded from exc
        return {**cut, "columns": first["columns"], "rows": rows}
    finally:
        with suppress(*RETRY):
            json_response(session, "DELETE", route)


def wait_for_change(session, cursor, frame):
    query = urlencode({"run_id": cursor["run_id"], "after": cursor["sequence"]})
    sequence = int(cursor["sequence"])
    with open_response(session, "GET", "/events?" + query, timeout=35) as reply:
        if reply.status in (401, 409, 429, 503):
            return
        if reply.status != 200:
            raise RuntimeError(f"Event stream returned HTTP {reply.status}")
        while line := reply.readline(MAX_EVENT_BYTES + 1):
            if len(line) > MAX_EVENT_BYTES or not line.endswith(b"\n"):
                return
            try:
                event = json.loads(line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                return
            sequence += 1
            if (not isinstance(event, dict)
                    or event.get("kind") == "resnapshot_required" or event.get("run_id") != frame["run_id"]
                    or event.get("instance_id") != frame["instance_id"]
                    or event.get("event_sequence") != str(sequence)):
                return
            commit = parse_u64(event.get("commit_id"))
            if commit is None or commit > int(frame["published_commit"]):
                return


def watch(session_file, view, page_size, *, expected_instance=None, expected_generation=None, after_commit=None,
          include_resume_token=False, resume_token=None):
    if resume_token is not None:
        token = checked_resume_token(resume_token)
        if after_commit is not None:
            raise RuntimeError("WATCH_RESUME_TOKEN: --resume-token conflicts with --after-commit")
        if (view != token["view_id"] or (expected_instance is not None and expected_instance != token["instance_id"])
                or (expected_generation is not None and str(expected_generation) != token["generation"])):
            raise RuntimeError("WATCH_RESUME_TOKEN: the selected workspace or view differs from the token")
        expected_instance = token["instance_id"]
        expected_generation = int(token["generation"])
        after_commit = int(token["published_commit"])
        observed_lineage = token["write_lineage"]
        observed_status = True
        include_resume_token = True
    else:
        observed_lineage = None
        observed_status = False
    previous = None
    while True:
        try:
            session = json.loads(session_file.read_text(encoding="utf-8"))
            status = json_response(session, "GET", "/status")
            if "encrypted_storage" in status["capabilities"]:
                raise RuntimeError("Use an unencrypted workspace for this dashboard example")
            if expected_instance is not None and status["instance_id"] != expected_instance:
                raise RuntimeError("WATCH_INSTANCE_CHANGED: the session belongs to a different workspace")
            lineage = checked_lineage(status["write_lineage"]) if "write_lineage" in status else None
            if include_resume_token and lineage is None:
                raise RuntimeError("WATCH_LINEAGE_REQUIRED: resume tokens need an explicit write lineage")
            if observed_status and observed_lineage != lineage:
                raise RuntimeError("WATCH_LINEAGE_CHANGED: the session belongs to a different write lineage")
            expected_instance = status["instance_id"]
            observed_lineage = lineage
            observed_status = True
            frame = read_snapshot(session, view, page_size, status, expected_generation=expected_generation,
                                  after_commit=after_commit)
            commit, generation = int(frame["published_commit"]), int(frame["generation"])
            if previous is not None:
                last_commit, last_generation, _ = previous
                if (commit < last_commit or generation < last_generation
                        or (commit == last_commit and generation != last_generation)):
                    raise RuntimeError("WATCH_CUT_REGRESSION: the published view moved behind its last reported cut")
            cut = commit, generation, frame["run_id"]
            changed = cut != previous
            previous = cut
            if changed and (after_commit is None or commit > after_commit):
                if after_commit is not None or include_resume_token:
                    after_commit = commit
                if include_resume_token:
                    frame["resume_token"] = checked_resume_token({"format": RESUME_FORMAT,
                        "instance_id": frame["instance_id"], "write_lineage": lineage,
                        "view_id": frame["view_id"], "generation": frame["generation"],
                        "published_commit": frame["published_commit"]})
                yield frame
            wait_for_change(session, status["event_cursor"], frame)
        except RETRY:
            time.sleep(0.25)


def render(frame):
    print(f"View {frame['view_id']}  Commit {frame['published_commit']}  Generation {frame['generation']}")
    names = [column["name"] for column in frame["columns"]]
    print(" | ".join([name if name.isprintable() else repr(name) for name in names] + ["multiplicity"]))
    for row in frame["rows"]:
        values = [repr(cell["value"]) if cell["type"] == "text" else str(cell["value"])
                  for cell in row["values"]]
        print(" | ".join(values + [row["multiplicity"]]))
    print(flush=True)


def parse_u64(text):
    if (not isinstance(text, str) or not 1 <= len(text) <= 20 or not text.isascii() or not text.isdecimal()
            or (len(text) > 1 and text.startswith("0"))):
        return None
    number = int(text)
    return number if number < 1 << 64 else None


def decimal_u64(text):
    number = parse_u64(text)
    if number is None:
        raise argparse.ArgumentTypeError("provide a canonical unsigned 64-bit decimal integer")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-dir", type=Path, required=True)
    parser.add_argument("--view", type=UUID, required=True, help="ID of the view to follow")
    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument("--json", action="store_true", help="Print one JSON document per complete result")
    parser.add_argument("--expect-instance", type=UUID, help="Require this workspace instance")
    parser.add_argument("--expect-generation", type=decimal_u64, help="Require this saved view generation")
    parser.add_argument("--after-commit", type=decimal_u64, help="Resume after the last accepted published commit")
    parser.add_argument("--include-resume-token", choices=["yes"], help="Include a write-lineage-bound token with each JSON frame")
    parser.add_argument("--resume-token", type=Path, help="Read a previously accepted frame's resume token")
    options = parser.parse_args()
    if not 1 <= options.page_size <= 1000:
        parser.error("--page-size must be between 1 and 1000")
    if options.expect_generation == 0:
        parser.error("--expect-generation requires a positive integer")
    if (options.include_resume_token or options.resume_token) and not options.json:
        parser.error("resume tokens require --json")
    try:
        token = read_resume_token(options.resume_token) if options.resume_token is not None else None
        for frame in watch(options.runtime_dir / "session.json", str(options.view), options.page_size,
                           expected_instance=str(options.expect_instance) if options.expect_instance else None,
                           expected_generation=options.expect_generation, after_commit=options.after_commit,
                           include_resume_token=options.include_resume_token == "yes", resume_token=token):
            if options.json:
                print(json.dumps(frame, ensure_ascii=False), flush=True)
            else:
                if sys.stdout.isatty():
                    print("\x1b[2J\x1b[H", end="")
                render(frame)
    except KeyboardInterrupt:
        pass
    except (RuntimeError, json.JSONDecodeError) as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    main()
