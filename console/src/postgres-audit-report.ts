import { validId } from "./client.ts";
import type { Cut } from "./client.ts";

const MAX_BYTES = 64 * 1024;
const MAX_RANGE_BYTES = 256 * 1024;
const U64_MAX = (1n << 64n) - 1n;
const OUTBOX_MAX = (1n << 63n) - 1n;
const MAX_ROWS = 1000n;
const STATES = ["limit_exceeded", "delivery_pending", "different", "matched"] as const;
const CUT_FIELDS = ["instance_id", "run_id", "published_commit"] as const;
const ROW_FIELDS = ["equal", "changed", "postgres_only", "rowvane_only"] as const;

export type AuditState = (typeof STATES)[number];
export type AuditFeed = Cut & {
  feed_id: string;
  table_id: string;
  schema: string;
  scope?: "key_range";
  outbox_head: string;
  confirmed_position: string | null;
  rowvane_offset: string | null;
} & ({
  state: "matched" | "different";
  postgres_rows: string;
  rowvane_rows: string;
  rows: Record<(typeof ROW_FIELDS)[number], string>;
  column_differences?: { column: string; changed_rows: string }[];
} | { state: "limit_exceeded" | "delivery_pending" });
export type GroupAudit = Cut & { state: AuditState; feeds: AuditFeed[] };
type AuditRange = AuditFeed & { range_number: number; open_start: boolean; open_end: boolean };
export type AdjacentAudit = {
  format_version: "1"; scope: "adjacent_key_ranges";
  state: Exclude<AuditState, "matched"> | "ranges_matched" | "cuts_differ";
  single_cut: false; same_observed_positions: boolean; range_count: number; completed_ranges: number;
  ranges: AuditRange[];
};
export type PostgresAudit = GroupAudit | AdjacentAudit;

function invalid(): Error {
  return new Error("Choose a valid RowVane PostgreSQL audit report.");
}

function object(raw: unknown): Record<string, unknown> {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw invalid();
  return raw as Record<string, unknown>;
}

function onlyFields(value: Record<string, unknown>, required: readonly string[], optional: readonly string[] = []) {
  if (required.some((key) => !Object.hasOwn(value, key)) ||
      Object.keys(value).some((key) => !required.includes(key) && !optional.includes(key))) throw invalid();
}

function counter(value: unknown, limit: bigint): string {
  if (typeof value !== "string" || /^(?:0|[1-9][0-9]{0,19})$/.exec(value)?.[0] !== value ||
      BigInt(value) > limit) throw invalid();
  return value;
}

function readCut(value: Record<string, unknown>): Cut {
  const { instance_id, run_id } = value;
  if (!validId(instance_id) || !validId(run_id)) throw invalid();
  return { instance_id, run_id, published_commit: counter(value.published_commit, U64_MAX) };
}

function stateOf(value: unknown): AuditState {
  const state = STATES.find((candidate) => candidate === value);
  if (state === undefined) throw invalid();
  return state;
}

function identifier(value: unknown): value is string {
  return typeof value === "string" && /^[a-z_][a-z_0-9]{0,62}$/.exec(value)?.[0] === value;
}

function readColumns(raw: unknown, difference: bigint): { column: string; changed_rows: string }[] {
  if (!Array.isArray(raw) || raw.length > 8) throw invalid();
  const columns = raw.map((item) => {
    const value = object(item);
    onlyFields(value, ["column", "changed_rows"]);
    if (!identifier(value.column)) throw invalid();
    const changed_rows = counter(value.changed_rows, difference);
    if (changed_rows === "0") throw invalid();
    return { column: value.column, changed_rows };
  });
  if (new Set(columns.map(({ column }) => column)).size !== columns.length ||
      columns.reduce((sum, value) => sum + BigInt(value.changed_rows), 0n) < difference) throw invalid();
  return columns;
}

function pendingPosition(head: string, confirmed: string | null, offset: string | null): boolean {
  if (confirmed === null) return offset === null || offset === "0";
  if (offset === null) return confirmed === "0";
  const source = BigInt(offset);
  const saved = BigInt(confirmed);
  return (source === saved || source === saved + 1n) && !(offset === head && confirmed === head);
}

function readFeed(raw: unknown, enclosing?: Cut): AuditFeed {
  const value = object(raw);
  const cut = readCut(value);
  const state = stateOf(value.state);
  const complete = state === "matched" || state === "different";
  const required = [...CUT_FIELDS, "state", "feed_id", "table_id", "schema", "outbox_head", "confirmed_position", "rowvane_offset"];
  if (complete) required.push("postgres_rows", "rowvane_rows", "rows");
  onlyFields(value, required, complete ? ["scope", "column_differences"] : ["scope"]);
  if ((enclosing && CUT_FIELDS.some((key) => value[key] !== enclosing[key])) ||
      !validId(value.feed_id) || !validId(value.table_id) || !identifier(value.schema) ||
      (value.scope !== undefined && value.scope !== "key_range")) throw invalid();
  const { feed_id, table_id, schema, scope } = value;
  const outbox_head = counter(value.outbox_head, OUTBOX_MAX);
  const confirmed_position = value.confirmed_position === null ? null : counter(value.confirmed_position, OUTBOX_MAX);
  const rowvane_offset = value.rowvane_offset === null ? null : counter(value.rowvane_offset, OUTBOX_MAX);
  if ([confirmed_position, rowvane_offset].some((position) => position !== null && BigInt(position) > BigInt(outbox_head)) ||
      (state === "delivery_pending" ? !pendingPosition(outbox_head, confirmed_position, rowvane_offset) :
        confirmed_position !== outbox_head || rowvane_offset !== outbox_head)) throw invalid();
  const feed = { ...cut, feed_id, table_id, schema, outbox_head, confirmed_position, rowvane_offset,
    ...(scope === "key_range" ? { scope: "key_range" as const } : {}) };
  if (!complete) return { ...feed, state };

  const postgres_rows = counter(value.postgres_rows, MAX_ROWS);
  const rowvane_rows = counter(value.rowvane_rows, MAX_ROWS);
  const counts = object(value.rows);
  onlyFields(counts, ROW_FIELDS);
  const rows = {
    equal: counter(counts.equal, MAX_ROWS), changed: counter(counts.changed, MAX_ROWS),
    postgres_only: counter(counts.postgres_only, MAX_ROWS), rowvane_only: counter(counts.rowvane_only, MAX_ROWS),
  };
  const changed = BigInt(rows.changed);
  const matchedKeys = BigInt(rows.equal) + changed;
  if (matchedKeys + BigInt(rows.postgres_only) !== BigInt(postgres_rows) ||
      matchedKeys + BigInt(rows.rowvane_only) !== BigInt(rowvane_rows) ||
      (state === "matched") !== (rows.changed === "0" && rows.postgres_only === "0" && rows.rowvane_only === "0")) throw invalid();
  const column_differences = value.column_differences === undefined ? undefined : readColumns(value.column_differences, changed);
  return { ...feed, state, postgres_rows, rowvane_rows, rows, ...(column_differences ? { column_differences } : {}) };
}

function readAdjacentAudit(value: Record<string, unknown>): AdjacentAudit {
  onlyFields(value, ["format_version", "scope", "state", "single_cut", "same_observed_positions", "range_count", "completed_ranges", "ranges"]);
  if (value.format_version !== "1" || value.single_cut !== false || !Array.isArray(value.ranges) ||
      value.ranges.length < 2 || value.ranges.length > 64 || value.range_count !== value.ranges.length) throw invalid();
  const range_count = value.ranges.length;
  const ranges = value.ranges.map((raw, index): AuditRange => {
    const { range_number, open_start, open_end, ...fields } = object(raw);
    if (range_number !== index + 1 || open_start !== (index === 0) || open_end !== (index === range_count - 1)) throw invalid();
    const feed = readFeed(fields);
    if (feed.scope !== "key_range") throw invalid();
    return { ...feed, range_number, open_start, open_end };
  });
  const identity = ["instance_id", "run_id", "schema", "feed_id", "table_id"] as const;
  const positions = ["published_commit", "outbox_head", "confirmed_position", "rowvane_offset"] as const;
  const first = ranges[0]!;
  for (let index = 1; index < ranges.length; index++) {
    const previous = ranges[index - 1]!, current = ranges[index]!;
    if (identity.some((field) => first[field] !== current[field]) ||
      (previous.published_commit === current.published_commit && previous.rowvane_offset !== current.rowvane_offset) || positions.some((field) => {
      const prior = previous[field], latest = current[field];
      return prior !== null && (latest === null || BigInt(latest) < BigInt(prior));
    })) throw invalid();
  }
  const completed_ranges = ranges.filter((range) => "rows" in range).length;
  const same_observed_positions = completed_ranges === ranges.length &&
    ranges.every((range) => positions.every((field) => range[field] === first[field]));
  const result = STATES.find((candidate) => ranges.some((range) => range.state === candidate));
  const state = result === "matched" ? same_observed_positions ? "ranges_matched" : "cuts_differ" : result;
  if (!state || value.state !== state || value.completed_ranges !== completed_ranges ||
      value.same_observed_positions !== same_observed_positions) throw invalid();
  return { format_version: "1", scope: "adjacent_key_ranges", state, single_cut: false, same_observed_positions,
    range_count, completed_ranges, ranges };
}

export async function readPostgresAudit(file: Pick<Blob, "size" | "arrayBuffer">): Promise<PostgresAudit> {
  if (!file.size || file.size > MAX_RANGE_BYTES) throw new Error("Choose a range audit report up to 256 KiB or a regular report up to 64 KiB.");
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength !== file.size) throw invalid();
  let raw: unknown;
  try {
    raw = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    if (file.size > MAX_BYTES) throw new Error("Choose a regular audit report up to 64 KiB.");
    throw invalid();
  }
  const value = object(raw);
  if (value.scope === "adjacent_key_ranges") return readAdjacentAudit(value);
  if (file.size > MAX_BYTES) throw new Error("Choose a regular audit report up to 64 KiB.");
  const cut = readCut(value);
  const state = stateOf(value.state);
  if (!Object.hasOwn(value, "format_version")) return { ...cut, state, feeds: [readFeed(value)] };
  onlyFields(value, ["format_version", ...CUT_FIELDS, "state", "feeds"]);
  if (value.format_version !== "1" || !Array.isArray(value.feeds) || value.feeds.length < 1 || value.feeds.length > 8) throw invalid();
  const feeds = value.feeds.map((feed) => readFeed(feed, cut));
  if (STATES.find((candidate) => feeds.some((feed) => feed.state === candidate)) !== state ||
      (["feed_id", "table_id", "schema"] as const).some((key) =>
        new Set(feeds.map((feed) => feed[key])).size !== feeds.length)) throw invalid();
  const counts = feeds.filter((feed) => "rows" in feed);
  if (counts.reduce((sum, feed) => sum + BigInt(feed.postgres_rows), 0n) > MAX_ROWS ||
      counts.reduce((sum, feed) => sum + BigInt(feed.rowvane_rows), 0n) > MAX_ROWS) throw invalid();
  return { ...cut, state, feeds };
}
