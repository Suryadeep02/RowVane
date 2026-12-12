import { checkResultRow, resultColumns } from "./client.ts";
import type { Cell, DataType } from "./client.ts";

export const REHEARSAL_REPORT_BYTES = 8 * 1024 * 1024;
const invalid = "Choose a valid RowVane report rehearsal result.";
const MAX_COMMIT = (1n << 64n) - 1n;

type Outcome = "matched" | "counterexample";
type ReviewOutcome = "matched" | "different" | "incompatible";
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
export type ReportChangeCheck = {
  name: string;
  commit: string;
  outcome: ReviewOutcome;
  baseline_only: Row[];
  candidate_only: Row[];
  retry_after_restart?: "not_requested" | "receipt_and_both_results_matched";
};
export type ReportChangeCase = {
  name: string;
  baseline_columns: Column[];
  candidate_columns: Column[];
  schema_changes: { position: number; baseline: Column | null; candidate: Column | null }[];
  checks: ReportChangeCheck[];
};
export type ReportChangeReview = {
  format: "rowvane-report-change-review-v1";
  outcome: "matched" | "different";
  schema_sha256: string;
  suite_sha256: string;
  baseline_sql_sha256: string;
  candidate_sql_sha256: string;
  cases: ReportChangeCase[];
  minimization?: { attempts: number; accepted: number; refused: number; completed: boolean };
};
export type ReportEvidence = RehearsalReport | ReportChangeReview;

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

function validateCommit(commit: unknown, previous: bigint | undefined): asserts commit is string {
  expect(typeof commit === "string" && /^(?:0|[1-9][0-9]{0,19})$/.exec(commit)?.[0] === commit);
  const at = BigInt(commit);
  expect(at <= MAX_COMMIT && (previous === undefined || at === previous + 1n));
}

function parseColumns(value: unknown): Column[] {
  const wire = list(value, 1, 2_000).map((raw) => {
    const { name, type, nullable } = object(raw);
    expect(typeof name === "string" && name.length > 0 && name.length <= 16_384);
    return { name, data_type: type, nullable };
  });
  return resultColumns(wire).map(({ name, data_type, nullable }) => ({ name, type: data_type, nullable }));
}

function disjointBags(first: unknown, second: unknown, firstColumns: Column[], secondColumns = firstColumns): [Row[], Row[]] {
  const tuples = new Set<string>();
  function bag(value: unknown, columns: Column[]): Row[] {
    const wire = columns.map(({ name, type, nullable }) => ({ name, data_type: type, nullable }));
    return list(value, 0, 128).map((raw) => {
      const row = object(raw);
      expect(Array.isArray(row.values) && row.values.length === wire.length);
      const values = row.values.map((value, index) => ({ type: wire[index]!.data_type, value }));
      const checked = checkResultRow({ values, multiplicity: row.multiplicity }, wire);
      const cells = checked.values.map(({ value }) => value);
      const key = JSON.stringify(cells);
      expect(!tuples.has(key));
      tuples.add(key);
      return { values: cells, multiplicity: checked.multiplicity };
    });
  }
  return [bag(first, firstColumns), bag(second, secondColumns)];
}

function parseCase(raw: unknown): RehearsalCase {
  const { name, outcome: result, columns: rawColumns, checks: rawChecks } = object(raw);
  expect(label(name) && outcome(result));
  const columns = parseColumns(rawColumns);
  const expectedColumns = columns.map((column) => ({ ...column, nullable: true }));
  const checks: RehearsalCheck[] = [];
  let lastCommit: bigint | undefined;
  let counterexample = false;
  for (const rawCheck of list(rawChecks, 1, 5)) {
    const { name, commit, fresh_calculation, missing, unexpected, delta, retry_after_restart } = object(rawCheck);
    expect(label(name) && !counterexample);
    validateCommit(commit, lastCommit);
    expect(typeof fresh_calculation === "string" && (fresh_calculation === "matched" ||
      fresh_calculation === "result_above_preview_limit" || /^unavailable:[A-Z_]{1,80}$/.exec(fresh_calculation)?.[0] === fresh_calculation));
    const [absent, extra] = disjointBags(missing, unexpected, expectedColumns, columns);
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
    lastCommit = BigInt(commit);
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

function parseSchemaChanges(value: unknown, baseline: Column[], candidate: Column[]): ReportChangeCase["schema_changes"] {
  const left = list(value, 0, 2_000).map((entry) => {
    const { position, baseline, candidate } = object(entry);
    return {
      position,
      baseline: baseline === null ? null : parseColumns([baseline])[0],
      candidate: candidate === null ? null : parseColumns([candidate])[0],
    };
  });
  const expected: ReportChangeCase["schema_changes"] = [];
  for (let index = 0; index < Math.max(baseline.length, candidate.length); index++) {
    const before = baseline[index] ?? null;
    const after = candidate[index] ?? null;
    if (JSON.stringify(before) !== JSON.stringify(after)) {
      expected.push({ position: index + 1, baseline: before, candidate: after });
    }
  }
  expect(JSON.stringify(expected) === JSON.stringify(left));
  return expected;
}

function parseChangeCase(raw: unknown): ReportChangeCase {
  const { name, baseline_columns, candidate_columns, schema_changes, checks: rawChecks } = object(raw);
  expect(label(name));
  const baseline = parseColumns(baseline_columns);
  const candidate = parseColumns(candidate_columns);
  const changes = parseSchemaChanges(schema_changes, baseline, candidate);
  const compatible = baseline.length === candidate.length && baseline.every((column, index) => column.type === candidate[index]!.type);
  const checks: ReportChangeCheck[] = [];
  let previous: bigint | undefined;
  for (const rawCheck of list(rawChecks, 1, 5)) {
    const { name, commit, outcome, baseline_only, candidate_only, retry_after_restart } = object(rawCheck);
    expect(label(name) && (checks.at(-1)?.outcome ?? "matched") === "matched");
    validateCommit(commit, previous);
    const [before, after] = disjointBags(baseline_only, candidate_only, baseline, candidate);
    const differs = before.length > 0 || after.length > 0;
    const expected: ReviewOutcome = compatible ? (differs ? "different" : "matched") : "incompatible";
    expect(outcome === expected && (compatible || !differs));
    const entry: ReportChangeCheck = { name, commit, outcome: expected, baseline_only: before, candidate_only: after };
    if (previous === undefined) {
      expect(name === "Seed" && retry_after_restart === undefined);
    } else {
      expect(retry_after_restart === "not_requested" || retry_after_restart === "receipt_and_both_results_matched");
      entry.retry_after_restart = retry_after_restart;
    }
    checks.push(entry);
    previous = BigInt(commit);
  }
  return { name, baseline_columns: baseline, candidate_columns: candidate, schema_changes: changes, checks };
}

export function parseReportChangeReview(raw: unknown): ReportChangeReview {
  try {
    const { format, outcome, schema_sha256, suite_sha256, baseline_sql_sha256, candidate_sql_sha256,
      cases: rawCases, minimization } = object(raw);
    expect(format === "rowvane-report-change-review-v1" && (outcome === "matched" || outcome === "different"));
    expect(hash(schema_sha256) && hash(suite_sha256) && hash(baseline_sql_sha256) && hash(candidate_sql_sha256));
    const cases = list(rawCases, 1, 4).map(parseChangeCase);
    expect(new Set(cases.map((entry) => entry.name)).size === cases.length);
    for (const side of ["baseline_columns", "candidate_columns"] as const) {
      const schema = JSON.stringify(cases[0]![side]);
      expect(cases.every((entry) => JSON.stringify(entry[side]) === schema));
    }
    const differs = cases.some((entry) => entry.schema_changes.length > 0 || entry.checks.at(-1)?.outcome !== "matched");
    expect(differs === (outcome === "different"));
    const report: ReportChangeReview = { format, outcome, schema_sha256, suite_sha256, baseline_sql_sha256, candidate_sql_sha256, cases };
    if (minimization !== undefined) {
      const { attempts, accepted, refused, completed } = object(minimization);
      const bounded = (value: unknown): value is number => typeof value === "number" && Number.isInteger(value) && value >= 0 && value <= 12;
      expect(bounded(attempts) && bounded(accepted) && bounded(refused) && accepted + refused <= attempts);
      expect(typeof completed === "boolean" && (completed || attempts === 12));
      expect(cases.some((entry) => entry.checks.at(-1)?.outcome === "different"));
      report.minimization = { attempts, accepted, refused, completed };
    }
    return report;
  } catch {
    throw new Error("Choose a valid RowVane report change review.");
  }
}

async function readEvidenceFile(file: Pick<File, "size" | "arrayBuffer">, message: string): Promise<unknown> {
  if (file.size < 1 || file.size > REHEARSAL_REPORT_BYTES) throw new Error("The report evidence file exceeds the allowed size or is empty.");
  try {
    const bytes = await file.arrayBuffer();
    if (bytes.byteLength !== file.size) throw new Error(message);
    return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    throw new Error(message);
  }
}

export async function readReportRehearsal(file: Pick<File, "size" | "arrayBuffer">): Promise<RehearsalReport> {
  return parseReportRehearsal(await readEvidenceFile(file, invalid));
}

export async function readReportEvidence(file: Pick<File, "size" | "arrayBuffer">): Promise<ReportEvidence> {
  const raw = await readEvidenceFile(file, "Choose a valid RowVane report evidence file.");
  return object(raw).format === "rowvane-report-change-review-v1"
    ? parseReportChangeReview(raw)
    : parseReportRehearsal(raw);
}
