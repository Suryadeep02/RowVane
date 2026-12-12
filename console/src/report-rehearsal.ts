import { checkResultRow, resultColumns } from "./client.ts";
import type { Cell, DataType } from "./client.ts";

export const REHEARSAL_REPORT_BYTES = 8 * 1024 * 1024;
const invalid = "Choose a valid RowVane report rehearsal result.";
const MAX_COMMIT = (1n << 64n) - 1n;

type Outcome = "matched" | "counterexample";
type Column = { name: string; type: DataType; nullable: boolean };
type Row = { values: Cell["value"][]; multiplicity: string };
export type RehearsalCheck = {
  name: string;
  commit: string;
  fresh_calculation: string;
  missing: Row[];
  unexpected: Row[];
  delta?: { added: Row[]; removed: Row[] };
  retry_after_restart?: "not_requested" | "receipt_and_result_matched";
};
export type RehearsalCase = { name: string; outcome: Outcome; columns: Column[]; checks: RehearsalCheck[] };
export type RehearsalReport = {
  format: "rowvane-report-rehearsal-result-v1";
  outcome: Outcome;
  expectations: "reviewed" | "unreviewed";
  sql_sha256: string;
  schema_sha256: string;
  suite_sha256: string;
  cases: RehearsalCase[];
};

function expect(condition: unknown): asserts condition {
  if (!condition) throw new Error(invalid);
}

function object(value: unknown): Record<string, unknown> {
  expect(typeof value === "object" && value !== null && !Array.isArray(value));
  return value as Record<string, unknown>;
}

function list(value: unknown, min: number, max: number): unknown[] {
  expect(Array.isArray(value) && value.length >= min && value.length <= max);
  return value;
}

function label(value: unknown): value is string {
  return typeof value === "string" && value.length <= 200 && value.trim() !== "" && !value.includes("\0");
}

function hash(value: unknown): value is string {
  return typeof value === "string" && /^[0-9a-f]{64}$/.exec(value)?.[0] === value;
}

function outcome(value: unknown): value is Outcome {
  return value === "matched" || value === "counterexample";
}

function parseColumns(value: unknown): Column[] {
  const wire = list(value, 1, 2_000).map((raw) => {
    const { name, type, nullable } = object(raw);
    expect(typeof name === "string" && name.length > 0 && name.length <= 16_384);
    return { name, data_type: type, nullable };
  });
  return resultColumns(wire).map(({ name, data_type, nullable }) => ({ name, type: data_type, nullable }));
}

function disjointBags(first: unknown, second: unknown, columns: Column[], firstIsExpected = false): [Row[], Row[]] {
  const wire = columns.map(({ name, type, nullable }) => ({ name, data_type: type, nullable }));
  const tuples = new Set<string>();
  function bag(value: unknown, allowExpectedNulls = false): Row[] {
    const schema = allowExpectedNulls ? wire.map((column) => ({ ...column, nullable: true })) : wire;
    return list(value, 0, 128).map((raw) => {
      const row = object(raw);
      expect(Array.isArray(row.values) && row.values.length === wire.length);
      const values = row.values.map((value, index) => ({ type: wire[index]!.data_type, value }));
      const checked = checkResultRow({ values, multiplicity: row.multiplicity }, schema);
      const cells = checked.values.map(({ value }) => value);
      const key = JSON.stringify(cells);
      expect(!tuples.has(key));
      tuples.add(key);
      return { values: cells, multiplicity: checked.multiplicity };
    });
  }
  return [bag(first, firstIsExpected), bag(second)];
}

function parseCase(raw: unknown): RehearsalCase {
  const { name, outcome: result, columns: rawColumns, checks: rawChecks } = object(raw);
  expect(label(name) && outcome(result));
  const columns = parseColumns(rawColumns);
  const checks: RehearsalCheck[] = [];
  let lastCommit: bigint | undefined;
  let counterexample = false;
  for (const rawCheck of list(rawChecks, 1, 5)) {
    const { name, commit, fresh_calculation, missing, unexpected, delta, retry_after_restart } = object(rawCheck);
    expect(label(name) && !counterexample);
    expect(typeof commit === "string" && /^(?:0|[1-9][0-9]{0,19})$/.exec(commit)?.[0] === commit);
    const at = BigInt(commit);
    expect(at <= MAX_COMMIT && (lastCommit === undefined || at === lastCommit + 1n));
    expect(typeof fresh_calculation === "string" && (fresh_calculation === "matched" ||
      fresh_calculation === "result_above_preview_limit" || /^unavailable:[A-Z_]{1,80}$/.exec(fresh_calculation)?.[0] === fresh_calculation));
    const [absent, extra] = disjointBags(missing, unexpected, columns, true);
    counterexample = absent.length > 0 || extra.length > 0;
    const check = { name, commit, fresh_calculation, missing: absent, unexpected: extra };
    if (lastCommit === undefined) {
      expect(name === "Seed" && delta === undefined && retry_after_restart === undefined);
      checks.push(check);
    } else {
      expect(retry_after_restart === "not_requested" || retry_after_restart === "receipt_and_result_matched");
      const change = object(delta);
      const [added, removed] = disjointBags(change.added, change.removed, columns);
      checks.push({ ...check, delta: { added, removed }, retry_after_restart });
    }
    lastCommit = at;
  }
  expect(counterexample === (result === "counterexample"));
  return { name, outcome: result, columns, checks };
}

export function parseReportRehearsal(raw: unknown): RehearsalReport {
  try {
    const { format, outcome: result, expectations, sql_sha256, schema_sha256, suite_sha256, cases: rawCases } = object(raw);
    expect(format === "rowvane-report-rehearsal-result-v1" && outcome(result));
    expect(expectations === "reviewed" || expectations === "unreviewed");
    expect(hash(sql_sha256) && hash(schema_sha256) && hash(suite_sha256));
    const cases = list(rawCases, 1, 4).map(parseCase);
    expect(cases.some((entry) => entry.outcome === "counterexample") === (result === "counterexample"));
    expect(new Set(cases.map((entry) => entry.name)).size === cases.length);
    return { format, outcome: result, expectations, cases, sql_sha256, schema_sha256, suite_sha256 };
  } catch {
    throw new Error(invalid);
  }
}

export async function readReportRehearsal(file: Pick<File, "size" | "arrayBuffer">): Promise<RehearsalReport> {
  if (file.size < 1 || file.size > REHEARSAL_REPORT_BYTES) throw new Error("The rehearsal file exceeds the allowed size or is empty.");
  try {
    const bytes = await file.arrayBuffer();
    if (bytes.byteLength !== file.size) throw new Error(invalid);
    return parseReportRehearsal(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)));
  } catch {
    throw new Error(invalid);
  }
}
