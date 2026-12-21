import { validId } from "./client.ts";
import type { Cut } from "./client.ts";

const MAX_BYTES = 64 * 1024;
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
export type PostgresAudit = Cut & { state: AuditState; feeds: AuditFeed[] };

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

export async function readPostgresAudit(file: Pick<Blob, "size" | "arrayBuffer">): Promise<PostgresAudit> {
  if (!file.size || file.size > MAX_BYTES) throw new Error("Choose an audit report between 1 byte and 64 KiB.");
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength !== file.size) throw invalid();
  let raw: unknown;
  try {
    raw = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    throw invalid();
  }
  const value = object(raw);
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
