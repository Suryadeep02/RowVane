import { checkResultRow, resultColumns, validInputType, validInt64, validText } from "./client.ts";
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
type SearchSummary = {
  seed_suite_sha256: string;
  attempts: number;
  checked: number;
  refused: number;
  limit: number;
  status: "incomplete" | "exhausted" | "witness" | "schema_difference";
};
export type ReportChangeReview = {
  format: "rowvane-report-change-review-v1";
  outcome: "matched" | "different";
  schema_sha256: string;
  suite_sha256: string;
  baseline_sql_sha256: string;
  candidate_sql_sha256: string;
  cases: ReportChangeCase[];
  search?: SearchSummary;
  minimization?: { attempts: number; accepted: number; refused: number; completed: boolean; witness_sha256?: string };
};
type SourceOutcome = "applied" | "duplicate" | "stale";
type RevisionConflict = "SOURCE_REVISION_CONFLICT";
export type SourceDeliveryStep = Omit<RehearsalCheck, "delta" | "retry_after_restart"> & {
  partition: number;
  offset: string;
  high_water: string;
  outcomes: SourceOutcome[];
  expected_outcomes: SourceOutcome[];
  changed_key_count: string;
  request_sha256: string | null;
  rejection: RevisionConflict | null;
  expected_rejection: RevisionConflict | null;
  key_states: { state: "unseen" | "live" | "deleted"; revision: string | null }[];
  delta: NonNullable<RehearsalCheck["delta"]>;
  retry_after_restart: NonNullable<RehearsalCheck["retry_after_restart"]>;
};
export type SourceDeliveryRehearsal = {
  format: "rowvane-source-delivery-rehearsal-result-v1";
  outcome: Outcome;
  expectations: RehearsalReport["expectations"];
  schema_sha256: string;
  history_sha256: string;
  sql_sha256: string;
  source_table: string;
  partitions: number;
  columns: Column[];
  steps: SourceDeliveryStep[];
};
type OrderStep = Pick<SourceDeliveryStep, "name" | "partition" | "offset" | "high_water" | "outcomes" |
  "changed_key_count" | "commit" | "fresh_calculation"> & {
  step: number;
  report_sha256: string;
  distinct_rows: number;
  rejection: RevisionConflict | "NUMERIC_OVERFLOW" | null;
  retry_after_restart: SourceDeliveryStep["retry_after_restart"] | "not_applicable_refused";
};
type DeliverySchedule = {
  order: number[];
  steps: OrderStep[];
  final: {
    rows: Row[];
    confirmed_offsets: string[];
    retained_keys: (SourceDeliveryStep["key_states"][number] & { key: { type: "int64" | "text"; value: string } })[];
  };
};
export type SourceDeliveryOrders = Omit<SourceDeliveryRehearsal, "format" | "outcome" | "steps" | "expectations"> & {
  format: "rowvane-source-delivery-orders-v1";
  expectations: "reviewed";
  outcome: "converged" | "single_order" | "conflict" | "refused" | "divergent";
  comparison: {
    report_equal: boolean;
    retained_keys_equal: boolean;
    confirmed_offsets_equal: boolean;
    intermediate_reports_differ: boolean;
    outcomes_differ: boolean;
    revision_conflicts: number;
    numeric_overflows: number;
  };
  schedules: DeliverySchedule[];
};
type Readiness = "ready" | "waiting";
type TimeGate = { observed: string | null; status: Readiness };
type TimingRefusal = "WINDOW_EXPIRED" | "WINDOW_FUTURE_LIMIT" | "SOURCE_REVISION_CONFLICT";
export type EventTimeStep = Omit<RehearsalCheck, "delta" | "retry_after_restart"> & {
  kind: "delivery" | "watermark" | "clock";
  readiness: Readiness;
  expected_readiness: Readiness;
  positions: { partition: number; offset: string; status: Readiness }[];
  watermark: TimeGate;
  rolling_clock: TimeGate;
  rejection: TimingRefusal | null;
  expected_rejection: TimingRefusal | null;
  request: { partition?: number; time?: string };
  delta: NonNullable<RehearsalCheck["delta"]>;
  retry_after_restart: NonNullable<RehearsalCheck["retry_after_restart"]>;
};
export type EventTimeRehearsal = {
  format: "rowvane-event-time-rehearsal-result-v1";
  outcome: Outcome;
  expectations: RehearsalReport["expectations"];
  schema_sha256: string;
  sql_sha256: string;
  scenario_sha256: string;
  initial_clock: string;
  columns: Column[];
  requirements: { offsets: string[]; watermark: string; rolling_time: string };
  steps: EventTimeStep[];
};
type MetricMutation = { op: "upsert" | "delete"; table: string; values: Cell["value"][] };
type MetricCase = { name: string; seed: MetricMutation[]; steps: {
  name: string; mutations: MetricMutation[]; retry_after_restart: boolean;
}[] };
type MetricInterpretation = { label: string; rule: string; sql: string };
export type MetricDecision = {
  format: "rowvane-metric-decision-v1";
  schema: { format: "rowvane-report-schema-v1"; tables: { name: string; primary_key: string; columns: Column[] }[] };
  proposal: { format: "rowvane-metric-choices-v1"; schema_sha256: string;
    choices: { first: MetricInterpretation; second: MetricInterpretation };
    history: { format: "rowvane-report-change-history-v1"; cases: MetricCase[] } };
  proposal_sha256: string;
  review: ReportChangeReview;
  observation: { case_index: number; step_count: number; commit: string; first: Row[]; second: Row[] };
  binding_sha256: string;
};
export type MetricInvariant = {
  format: "rowvane-metric-invariant-result-v1";
  outcome: "equal" | "different" | "incomplete";
  reason: "baseline_mismatch" | "native_refusal" | "native_validation_failed" | "evidence_limit" | null;
  proposal_sha256: string;
  table_count: number;
  choice: string;
  target: { table: string; column: string };
  rehearsal: RehearsalReport | null;
  binding_sha256: string;
};
type ReconciliationCheck = {
  name: string;
  commit: string;
  outcome: "matched" | "different";
  scalar_total: string | null;
  grouped_total: string | null;
  grouped_rows: Row[];
  retry_after_restart?: "not_requested" | "receipt_and_both_results_matched";
};
type ReconciliationCase = {
  name: string;
  seed_present: boolean;
  step_count: number;
  scalar_columns: Column[];
  grouped_columns: Column[];
  checks: ReconciliationCheck[];
};
export type MetricReconciliation = {
  format: "rowvane-metric-reconciliation-result-v1";
  outcome: "equal" | "different" | "incomplete";
  reason: "incompatible_reports" | "native_refusal" | "native_validation_failed" | "evidence_limit" | null;
  proposal_sha256: string;
  table_count: number;
  history_case_count: number;
  choice: string;
  label: string;
  measure_column: string;
  cases: ReconciliationCase[];
  binding_sha256: string;
};
type ThresholdOperator = ">" | ">=" | "<" | "<=";
export type ThresholdRehearsal = {
  format: "rowvane-threshold-result-v1";
  outcome: "matched" | "different" | "incomplete";
  reason: "incompatible_report" | "native_refusal" | "native_validation_failed" | "evidence_limit" | null;
  proposal_sha256: string;
  table_count: number;
  operator: ThresholdOperator;
  native_operator: ThresholdOperator | null;
  pivot: string;
  target: { table: string; column: string };
  nullable: boolean;
  witness_sha256: string | null;
  rehearsal: RehearsalReport | null;
  binding_sha256: string;
};
export type ReportEvidence = ThresholdRehearsal | RehearsalReport | ReportChangeReview | SourceDeliveryRehearsal | SourceDeliveryOrders | EventTimeRehearsal | MetricDecision | MetricInvariant | MetricReconciliation;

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

function validateCommit(commit: unknown, previous: bigint | undefined, advancement = 1n): asserts commit is string {
  expect(typeof commit === "string" && /^(?:0|[1-9][0-9]{0,19})$/.exec(commit)?.[0] === commit);
  const at = BigInt(commit);
  expect(at <= MAX_COMMIT && (previous === undefined || at === previous + advancement));
}

function freshResult(value: unknown): value is string {
  return typeof value === "string" && (value === "matched" || value === "result_above_preview_limit" ||
    /^unavailable:[A-Z_]{1,80}$/.exec(value)?.[0] === value);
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
    expect(freshResult(fresh_calculation));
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

function attemptCount(value: unknown, limit: number): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 0 && value <= limit;
}

function parseSearch(raw: unknown, cases: ReportChangeCase[]): SearchSummary {
  const { seed_suite_sha256, attempts, checked, refused, limit, status } =
    exactObject(raw, "seed_suite_sha256 attempts checked refused limit status");
  expect(hash(seed_suite_sha256) && limit === 8 && attemptCount(attempts, limit) &&
    attemptCount(checked, attempts) && attemptCount(refused, attempts) && checked + refused === attempts);
  expect(cases.length === 1);
  const { checks, schema_changes } = cases[0]!;
  expect(checks.length === (checked === 0 ? 1 : 2));
  if (attempts > 0) expect(checks[0]!.outcome === "matched" && !schema_changes.length);
  const last = checks.at(-1)!;
  const expected = last.outcome === "different" ? "witness" : schema_changes.length ? "schema_difference" :
    refused > 0 ? "incomplete" : "exhausted";
  expect(status === expected);
  if (checked > 0) {
    // Only the last evaluated variant is saved. Later attempts may have been refused.
    const match = /^Search ([1-8]): (clear nullable value|delete row|clone row)$/.exec(last.name);
    expect(match && last.retry_after_restart === "not_requested");
    const index = Number(match[1]);
    expect(checked <= index && index <= attempts && (status !== "witness" || index === attempts));
  }
  return { seed_suite_sha256, attempts, checked, refused, limit, status: expected };
}

export function parseReportChangeReview(raw: unknown): ReportChangeReview {
  try {
    const { format, outcome, schema_sha256, suite_sha256, baseline_sql_sha256, candidate_sql_sha256,
      cases: rawCases, minimization, search } = object(raw);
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
    if (search !== undefined) report.search = parseSearch(search, cases);
    if (minimization !== undefined) {
      const { attempts, accepted, refused, completed, witness_sha256 } = object(minimization);
      expect(attemptCount(attempts, 12) && attemptCount(accepted, attempts) && attemptCount(refused, attempts) && accepted + refused <= attempts);
      expect(typeof completed === "boolean" && (completed || attempts === 12));
      expect(cases.some((entry) => entry.checks.at(-1)?.outcome === "different"));
      report.minimization = { attempts, accepted, refused, completed };
      if (witness_sha256 !== undefined) {
        expect(accepted > 0 && hash(witness_sha256) && witness_sha256 !== suite_sha256);
        report.minimization.witness_sha256 = witness_sha256;
      }
    }
    return report;
  } catch {
    throw new Error("Choose a valid RowVane report change review.");
  }
}

const METRIC_DECISION_BYTES = 1024 * 1024;
const encoder = new TextEncoder();

function exactObject(value: unknown, fields: string): Record<string, unknown> {
  const result = object(value);
  const names = fields.split(" ");
  expect(Object.keys(result).length === names.length && names.every((name) => Object.hasOwn(result, name)));
  return result;
}

function metricText(value: unknown, limit: number, nonempty = true): string {
  expect(typeof value === "string" && (!nonempty || value.trim() !== "") && !value.includes("\0") &&
    !/\p{Surrogate}/u.test(value) && encoder.encode(value).length <= limit);
  return value;
}

function metricIdentifier(value: unknown): string {
  const identifier = metricText(value, 16_384, false);
  expect(identifier.length > 0);
  return identifier;
}

function canonicalMetric(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalMetric).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const fields = object(value);
    return `{${Object.keys(fields).sort().map((key) => `${JSON.stringify(key)}:${canonicalMetric(fields[key])}`).join(",")}}`;
  }
  expect(value === null || typeof value === "boolean" || typeof value === "string" || Number.isSafeInteger(value));
  return JSON.stringify(value);
}

// JSON.parse collapses repeated keys and rounds numbers. Count properties in the
// original and parsed JSON, checking for exact unsigned integer tokens.
function metricFieldCount(text: string): number {
  let fields = 0;
  for (const token of text.matchAll(/"(?:[^"\\]|\\.)*"[ \t\r\n]*(:)?|(-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)/gs)) {
    if (token[1]) fields++;
    if (token[2] !== undefined) expect(/^(?:0|[1-9][0-9]*)$/.test(token[2]));
  }
  return fields;
}

async function metricDigest(value: string): Promise<string> {
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", encoder.encode(value)));
  return Array.from(digest, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

function metricSchema(raw: unknown): MetricDecision["schema"] {
  const { format, tables: rawTables } = exactObject(raw, "format tables");
  expect(format === "rowvane-report-schema-v1");
  const tables = list(rawTables, 1, 8).map((rawTable) => {
    const { name, primary_key, columns: rawColumns } = exactObject(rawTable, "name primary_key columns");
    const columns = parseColumns(list(rawColumns, 1, 2_000).map((column) => exactObject(column, "name type nullable")));
    expect(columns.every((column) => validInputType(column.type) && metricIdentifier(column.name)));
    expect(new Set(columns.map((column) => column.name)).size === columns.length);
    const key = columns.find((column) => column.name === primary_key);
    expect(key && !key.nullable && (key.type === "text" || key.type === "int64"));
    return { name: metricIdentifier(name), primary_key: metricIdentifier(primary_key), columns };
  });
  expect(new Set(tables.map((table) => table.name)).size === tables.length);
  return { format, tables };
}

function metricProposal(raw: unknown, schema: MetricDecision["schema"]): MetricDecision["proposal"] {
  const { format, schema_sha256, choices: rawChoices, history: rawHistory } = exactObject(raw, "format schema_sha256 choices history");
  expect(format === "rowvane-metric-choices-v1" && hash(schema_sha256));
  const choices = exactObject(rawChoices, "first second");
  function interpretation(value: unknown): MetricInterpretation {
    const { label, rule, sql } = exactObject(value, "label rule sql");
    return { label: metricText(label, 100), rule: metricText(rule, 1024), sql: metricText(sql, 8192) };
  }
  const first = interpretation(choices.first);
  const second = interpretation(choices.second);
  expect(first.label.trim() !== second.label.trim() && first.rule.trim() !== second.rule.trim() && first.sql.trim() !== second.sql.trim());
  const history = exactObject(rawHistory, "format cases");
  expect(history.format === "rowvane-report-change-history-v1");
  function mutations(raw: unknown, seed: boolean): MetricMutation[] {
    return list(raw, seed ? 0 : 1, 16).map((entry) => {
      const { op, table, values } = exactObject(entry, "op table values");
      const source = schema.tables.find((item) => item.name === table);
      expect(source && (op === "upsert" || (!seed && op === "delete")) && Array.isArray(values));
      const columns = op === "delete" ? source.columns.filter((column) => column.name === source.primary_key) : source.columns;
      expect(values.length === columns.length);
      const cells = values.map((value, index) => ({ type: columns[index]!.type, value }));
      for (const cell of cells) if (cell.type === "text" && cell.value !== null) metricText(cell.value, 1024, false);
      const row = checkResultRow({ values: cells, multiplicity: "1" }, columns.map(({ name, type, nullable }) => ({ name, data_type: type, nullable })));
      return { op, table: source.name, values: row.values.map((cell) => cell.value) };
    });
  }
  const cases = list(history.cases, 1, 4).map((rawCase) => {
    const { name, seed, steps } = exactObject(rawCase, "name seed steps");
    const changes = list(steps, 0, 4).map((rawStep) => {
      const { name, mutations: events, retry_after_restart } = exactObject(rawStep, "name mutations retry_after_restart");
      expect(typeof retry_after_restart === "boolean");
      return { name: metricText(name, 100), mutations: mutations(events, false), retry_after_restart };
    });
    expect(new Set(changes.map((step) => step.name)).size === changes.length);
    return { name: metricText(name, 100), seed: mutations(seed, true), steps: changes };
  });
  expect(new Set(cases.map((entry) => entry.name)).size === cases.length);
  return { format, schema_sha256, choices: { first, second }, history: { format: history.format, cases } };
}

function checkMetricCells(rows: Row[], columns: Column[]) {
  expect(rows.every((row) => row.values.every((value, index) => columns[index]!.type !== "text" || value === null ||
    (typeof value === "string" && validText(value)))));
}

function observedBag(rows: unknown, columns: Column[]): Row[] {
  const [result] = disjointBags(rows, [], columns);
  checkMetricCells(result, columns);
  expect(canonicalMetric(result) === canonicalMetric(rows));
  return result;
}

function sameDifference(first: Row[], second: Row[], difference: Row[]): boolean {
  const other = new Map(second.map((row) => [canonicalMetric(row.values), BigInt(row.multiplicity)]));
  const reported = new Map(difference.map((row) => [canonicalMetric(row.values), BigInt(row.multiplicity)]));
  for (const row of first) {
    const key = canonicalMetric(row.values);
    const remaining = BigInt(row.multiplicity) - (other.get(key) ?? 0n);
    if (remaining > 0n) {
      if (reported.get(key) !== remaining) return false;
      reported.delete(key);
    }
  }
  return reported.size === 0;
}

export async function parseMetricDecision(raw: unknown, source?: string): Promise<MetricDecision> {
  try {
    const { format, schema: rawSchema, proposal: rawProposal, proposal_sha256, review: rawReview,
      observation: rawObservation, binding_sha256 } = exactObject(raw, "format schema proposal proposal_sha256 review observation binding_sha256");
    expect(format === "rowvane-metric-decision-v1" && hash(proposal_sha256) && hash(binding_sha256));
    const schema = metricSchema(rawSchema);
    const proposal = metricProposal(rawProposal, schema);
    const review = parseReportChangeReview(exactObject(rawReview,
      "format outcome schema_sha256 suite_sha256 baseline_sql_sha256 candidate_sql_sha256 cases"));
    expect(canonicalMetric(review) === canonicalMetric(rawReview));
    const { case_index, step_count, commit, first: rawFirst, second: rawSecond } = exactObject(rawObservation, "case_index step_count commit first second");
    const cases = proposal.history.cases;
    expect(review.outcome === "different" && review.cases.length === cases.length && review.cases.every((entry) => entry.schema_changes.length === 0));
    for (const column of review.cases[0]!.baseline_columns) metricIdentifier(column.name);
    const selected = review.cases.findIndex((entry) => entry.checks.at(-1)?.outcome === "different");
    expect(selected >= 0 && case_index === selected);
    for (const [index, entry] of review.cases.entries()) {
      const history = cases[index]!;
      expect(entry.name === history.name && entry.checks.length <= history.steps.length + 1);
      // Each disposable workspace registers the tables, two views and a producer before the optional seed.
      const seedCommit = schema.tables.length + 3 + Number(history.seed.length > 0);
      expect(entry.checks[0]!.commit === String(seedCommit));
      for (const check of entry.checks) {
        checkMetricCells(check.baseline_only, entry.baseline_columns);
        checkMetricCells(check.candidate_only, entry.candidate_columns);
      }
      if (entry.checks.at(-1)?.outcome === "matched") expect(entry.checks.length === history.steps.length + 1);
      for (const [step, check] of entry.checks.slice(1).entries()) {
        const event = history.steps[step]!;
        expect(check.name === event.name && check.retry_after_restart === (event.retry_after_restart
          ? "receipt_and_both_results_matched" : "not_requested"));
      }
    }
    const observed = review.cases[selected]!;
    const check = observed.checks.at(-1)!;
    expect(step_count === observed.checks.length - 1 && commit === check.commit);
    const first = observedBag(rawFirst, observed.baseline_columns);
    const second = observedBag(rawSecond, observed.candidate_columns);
    expect(sameDifference(first, second, check.baseline_only) && sameDifference(second, first, check.candidate_only));
    const decision = { format, schema, proposal, proposal_sha256, review,
      observation: { case_index: selected, step_count: observed.checks.length - 1, commit: check.commit, first, second } } as const;
    const encoded = canonicalMetric(decision);
    expect(encoder.encode(encoded).length <= METRIC_DECISION_BYTES && encoder.encode(canonicalMetric(schema)).length <= 32 * 1024 &&
      encoder.encode(canonicalMetric(proposal)).length <= 64 * 1024);
    const [schemaHash, proposalHash, historyHash, firstHash, secondHash, bindingHash] = await Promise.all([
      canonicalMetric(schema), canonicalMetric(proposal), canonicalMetric(proposal.history),
      proposal.choices.first.sql, proposal.choices.second.sql, encoded,
    ].map(metricDigest));
    expect(schemaHash === proposal.schema_sha256 && schemaHash === review.schema_sha256 && proposalHash === proposal_sha256 &&
      historyHash === review.suite_sha256 && firstHash === review.baseline_sql_sha256 && secondHash === review.candidate_sql_sha256 && bindingHash === binding_sha256);
    const canonical = canonicalMetric({ ...decision, binding_sha256 });
    expect(canonicalMetric(raw) === canonical);
    if (source !== undefined) expect(metricFieldCount(source) === metricFieldCount(canonical));
    return { ...decision, binding_sha256 };
  } catch {
    throw new Error("Choose a valid RowVane metric decision with matching proposal and observed results.");
  }
}

export async function metricRegressionBlob(raw: MetricDecision, choice: "first" | "second"): Promise<Blob> {
  if (choice !== "first" && choice !== "second") throw new Error("Choose one of the two interpretations first.");
  const decision = await parseMetricDecision(raw);
  const { case_index, step_count } = decision.observation;
  const history = decision.proposal.history.cases[case_index]!;
  const review = decision.review.cases[case_index]!;
  const witness = {
    format: decision.proposal.history.format,
    cases: [{ ...history, steps: history.steps.slice(0, step_count) }],
  };
  const regression = {
    format: "rowvane-metric-regression-v1", choice, decision,
    witness_sha256: await metricDigest(canonicalMetric(witness)),
    expected: {
      columns: choice === "first" ? review.baseline_columns : review.candidate_columns,
      rows: decision.observation[choice],
    },
  };
  const document = { ...regression, binding_sha256: await metricDigest(canonicalMetric(regression)) };
  const bytes = encoder.encode(canonicalMetric(document) + "\n");
  if (bytes.length > METRIC_DECISION_BYTES) throw new Error("The metric regression exceeds 1 MiB. Use smaller synthetic cases.");
  return new Blob([bytes], { type: "application/json" });
}

function sourceOutcomes(value: unknown): SourceOutcome[] {
  return list(value, 0, 16).map((item) => {
    expect(item === "applied" || item === "duplicate" || item === "stale");
    return item;
  });
}

// Reconstruct the bounded schedules from the original partition assignments.
function deliveryOrders(steps: OrderStep[], partitions: number): number[][] {
  const orders = [steps.map((_, index) => index + 1)];
  const groups = Array.from({ length: partitions }, (_, p) => steps.filter((s) => s.partition === p).map((s) => s.step));
  for (const direction of [groups, groups.toReversed()]) {
    const interleaved = steps.flatMap((_, i) => direction.flatMap((group) => group.slice(i, i + 1)));
    for (const order of [direction.flat(), interleaved]) {
      if (!orders.some((other) => other.join() === order.join())) orders.push(order);
    }
  }
  return orders.slice(0, 4);
}

// The helper sorts the canonical UTF-8 bytes, including for non-BMP keys.
function checkDeliveryOrder(values: unknown[]) {
  let previous = new Uint8Array();
  for (const value of values) {
    const current = encoder.encode(canonicalMetric(value));
    const index = previous.findIndex((byte, i) => byte !== current[i]);
    expect(index === -1 ? previous.length < current.length : previous[index]! < current[index]!);
    previous = current;
  }
}

function deliveryMarkers(raw: unknown): DeliverySchedule["final"]["retained_keys"] {
  const markers: DeliverySchedule["final"]["retained_keys"] = list(raw, 1, 128).map((entry) => {
    const { key, state, revision } = exactObject(entry, "key state revision");
    const { type, value } = exactObject(key, "type value");
    if (type === "int64") expect(validInt64(value));
    else {
      expect(type === "text" && typeof value === "string");
      metricText(value, 1024, false);
    }
    if (state === "unseen") expect(revision === null);
    else {
      expect(state === "live" || state === "deleted");
      validateCommit(revision, undefined);
    }
    return { key: { type, value }, state, revision };
  });
  expect(markers.every((m) => m.key.type === markers[0]!.key.type));
  checkDeliveryOrder(markers.map((m) => m.key));
  return markers;
}

async function parseDeliveryOrders(raw: unknown, text: string): Promise<SourceDeliveryOrders> {
  try {
    const { format, expectations, schema_sha256, sql_sha256, history_sha256, source_table, partitions,
      columns: rawColumns, schedules: rawSchedules } = exactObject(raw,
      "format expectations outcome schema_sha256 sql_sha256 history_sha256 source_table partitions columns schedules comparison");
    expect(format === "rowvane-source-delivery-orders-v1" && expectations === "reviewed");
    expect(hash(schema_sha256) && hash(sql_sha256) && hash(history_sha256) && attemptCount(partitions, 4) && partitions > 0);
    const columns = parseColumns(rawColumns);
    columns.forEach((column) => metricIdentifier(column.name));
    const schedules: DeliverySchedule[] = [];
    const eventCounts = new Map<number, number>();
    const rowCounts = new Map([[await metricDigest("[]"), 0]]);
    let initialCommit: bigint | undefined;
    for (const schedule of list(rawSchedules, 1, 4)) {
      const { steps: rawSteps, final } = exactObject(schedule, "order steps final");
      const positions = Array<number>(partitions).fill(0);
      const steps: OrderStep[] = [];
      let previous = initialCommit;
      for (const rawStep of list(rawSteps, 1, 8)) {
        const { step, name, partition, offset, high_water, commit, outcomes: rawOutcomes, changed_key_count,
          rejection, retry_after_restart, fresh_calculation, distinct_rows, report_sha256 } = exactObject(rawStep,
          "step name partition offset high_water commit outcomes changed_key_count rejection retry_after_restart fresh_calculation distinct_rows report_sha256");
        expect(attemptCount(step, 8) && step > 0 && attemptCount(partition, partitions - 1));
        const original = schedules[0]?.steps[step - 1];
        if (original) expect(original.name === name && original.partition === partition);
        else expect(schedules.length === 0 && step === steps.length + 1 && !steps.some((s) => s.name === name));
        expect(rejection === null || rejection === "SOURCE_REVISION_CONFLICT" || (original && rejection === "NUMERIC_OVERFLOW"));
        const outcomes = sourceOutcomes(rawOutcomes);
        expect((outcomes.length === 0) === (rejection !== null));
        if (outcomes.length) {
          expect(!eventCounts.has(step) || eventCounts.get(step) === outcomes.length);
          eventCounts.set(step, outcomes.length);
        }
        expect(typeof changed_key_count === "string" && String(Number(changed_key_count)) === changed_key_count &&
          attemptCount(Number(changed_key_count), outcomes.filter((event) => event === "applied").length));
        expect(retry_after_restart === "not_requested" || (rejection && retry_after_restart === "not_applicable_refused") ||
          (!rejection && retry_after_restart === "receipt_and_result_matched"));
        if (original) expect((original.retry_after_restart === "not_requested") === (retry_after_restart === "not_requested"));
        else if (rejection) expect(retry_after_restart === "not_requested");
        expect(offset === String(positions[partition]! + 1));
        const advance = rejection ? 0n : 1n;
        validateCommit(commit, previous, advance);
        initialCommit ??= BigInt(commit) - advance;
        // One to eight tables, one source and one view are registered first.
        expect(initialCommit >= 3n && initialCommit <= 10n);
        previous = BigInt(commit);
        positions[partition] = positions[partition]! + Number(advance);
        expect(high_water === String(positions[partition]));
        expect(attemptCount(distinct_rows, 128) && hash(report_sha256) && (
          fresh_calculation === "result_above_preview_limit" || (distinct_rows <= 20 && (fresh_calculation === "matched" ||
            fresh_calculation === "unavailable:QUERY_PREVIEW_UNSUPPORTED" || fresh_calculation === "unavailable:QUERY_PREVIEW_LIMIT"))));
        expect(!rowCounts.has(report_sha256) || rowCounts.get(report_sha256) === distinct_rows);
        if (!distinct_rows) expect(rowCounts.has(report_sha256));
        rowCounts.set(report_sha256, distinct_rows);
        if (changed_key_count === "0" && steps.length) expect(steps.at(-1)!.report_sha256 === report_sha256);
        steps.push({ step, name: metricText(name, 100), partition, offset, high_water, commit, outcomes, changed_key_count,
          rejection, retry_after_restart, fresh_calculation, distinct_rows, report_sha256 });
      }
      const result = exactObject(final, "rows retained_keys confirmed_offsets");
      const rows = observedBag(result.rows, columns);
      checkDeliveryOrder(rows.map((row) => row.values));
      const last = steps.at(-1)!;
      expect(last.distinct_rows === rows.length && last.report_sha256 === await metricDigest(canonicalMetric(rows)));
      const retained_keys = deliveryMarkers(result.retained_keys);
      const reference = schedules[0];
      if (reference) expect(canonicalMetric(retained_keys.map((m) => m.key)) === canonicalMetric(reference.final.retained_keys.map((m) => m.key)));
      schedules.push({ order: steps.map((s) => s.step), steps, final: { rows, retained_keys, confirmed_offsets: positions.map(String) } });
    }
    const original = schedules[0]!;
    expect(canonicalMetric(schedules.map((s) => s.order)) === canonicalMetric(deliveryOrders(original.steps, partitions)));
    // Each trial starts empty. Applied tombstones retain a marker even when no row changes.
    for (const { steps, final: { retained_keys } } of schedules) {
      const outcomes = steps.flatMap((s) => s.outcomes);
      const seen = retained_keys.filter((m) => m.state !== "unseen").length;
      const live = retained_keys.filter((m) => m.state === "live").length;
      if (outcomes.length) expect(outcomes[0] === "applied" && seen > 0);
      expect(seen <= outcomes.filter((event) => event === "applied").length);
      expect(steps.every((s) => Number(s.changed_key_count) <= seen));
      expect(live <= steps.reduce((sum, s) => sum + Number(s.changed_key_count), 0));
      // Only rejected batches can introduce unseen keys. Use the history limit if every order refused a step.
      const refusedEvents = steps.filter((s) => s.rejection).reduce((sum, s) => sum + (eventCounts.get(s.step) ?? 16), 0);
      expect(retained_keys.length - seen <= refusedEvents);
    }
    const same = (select: (s: DeliverySchedule) => unknown) => new Set(schedules.map((s) => canonicalMetric(select(s)))).size === 1;
    const events = schedules.flatMap((s) => s.steps);
    const comparison = {
      report_equal: same((s) => s.final.rows), retained_keys_equal: same((s) => s.final.retained_keys),
      confirmed_offsets_equal: same((s) => s.final.confirmed_offsets),
      intermediate_reports_differ: !same((s) => s.steps.slice(0, -1).map((item) => item.report_sha256)),
      outcomes_differ: !same((s) => s.steps.toSorted((a, b) => a.step - b.step).map((item) => [item.outcomes, item.rejection])),
      revision_conflicts: events.filter((event) => event.rejection === "SOURCE_REVISION_CONFLICT").length,
      numeric_overflows: events.filter((event) => event.rejection === "NUMERIC_OVERFLOW").length,
    };
    const outcome = !comparison.report_equal || !comparison.retained_keys_equal || !comparison.confirmed_offsets_equal
      ? "divergent" : comparison.numeric_overflows ? "refused" : comparison.revision_conflicts ? "conflict"
        : schedules.length === 1 ? "single_order" : "converged";
    const report: SourceDeliveryOrders = { format, expectations, outcome, schema_sha256, sql_sha256, history_sha256,
      source_table: metricIdentifier(source_table), partitions, columns, schedules, comparison };
    const canonical = canonicalMetric(report);
    expect(canonicalMetric(raw) === canonical && metricFieldCount(text) === metricFieldCount(canonical));
    return report;
  } catch {
    throw new Error("Choose valid RowVane delivery orders with matching results and offsets.");
  }
}

export function parseSourceDeliveryRehearsal(raw: unknown): SourceDeliveryRehearsal {
  try {
    const { format, outcome: result, expectations, schema_sha256, sql_sha256, history_sha256,
      source_table, partitions, columns: rawColumns, steps: rawSteps } = object(raw);
    expect(format === "rowvane-source-delivery-rehearsal-result-v1" && outcome(result));
    expect(expectations === "reviewed" || expectations === "unreviewed");
    expect(hash(schema_sha256) && hash(sql_sha256) && hash(history_sha256));
    expect(typeof source_table === "string" && source_table.length > 0 && source_table.length <= 16_384);
    expect(typeof partitions === "number" && Number.isInteger(partitions) && partitions >= 1 && partitions <= 4);
    const positions = Array<number>(partitions).fill(0);
    const columns = parseColumns(rawColumns);
    const expectedColumns = columns.map((column) => ({ ...column, nullable: true }));
    const steps: SourceDeliveryStep[] = [];
    let previous: bigint | undefined;
    let differed = false;
    for (const rawStep of list(rawSteps, 1, 8)) {
      const { name, partition, offset, high_water, commit, outcomes, expected_outcomes, changed_key_count,
        request_sha256, rejection, expected_rejection, key_states, missing, unexpected, delta,
        retry_after_restart, fresh_calculation } = object(rawStep);
      expect(label(name) && !differed && freshResult(fresh_calculation));
      expect(typeof partition === "number" && Number.isInteger(partition) && partition >= 0 && partition < partitions);
      expect(rejection === null || rejection === "SOURCE_REVISION_CONFLICT");
      expect(expected_rejection === null || expected_rejection === "SOURCE_REVISION_CONFLICT");
      expect(retry_after_restart === "not_requested" || retry_after_restart === "receipt_and_result_matched");
      const attemptedRefusal = expected_rejection !== null || rejection !== null;
      const last = positions[partition]!;
      expect(offset === String(last + 1) && high_water === String(attemptedRefusal ? last : last + 1));
      validateCommit(commit, previous, attemptedRefusal ? 0n : 1n);
      const observed = sourceOutcomes(outcomes);
      const expected = sourceOutcomes(expected_outcomes);
      const keys: SourceDeliveryStep["key_states"] = list(key_states, 1, 16).map((rawMarker) => {
        const { state, revision } = object(rawMarker);
        if (state === "unseen") {
          expect(revision === null);
        } else {
          expect(state === "live" || state === "deleted");
          validateCommit(revision, undefined);
        }
        return { state, revision };
      });
      expect(typeof changed_key_count === "string" &&
        /^(?:0|[1-9][0-9]?)$/.exec(changed_key_count)?.[0] === changed_key_count &&
        Number(changed_key_count) <= observed.filter((value) => value === "applied").length);
      if (attemptedRefusal) {
        expect(request_sha256 === null && observed.length === 0 && retry_after_restart === "not_requested");
        expect(expected.length === (expected_rejection === null ? keys.length : 0));
      } else {
        expect(hash(request_sha256) && observed.length === keys.length && observed.length === expected.length &&
          keys.every((key) => key.state !== "unseen"));
        positions[partition] = last + 1;
      }
      const [absent, extra] = disjointBags(missing, unexpected, expectedColumns, columns);
      const changes = object(delta);
      const [added, removed] = disjointBags(changes.added, changes.removed, columns);
      expect(changed_key_count !== "0" || (added.length === 0 && removed.length === 0));
      differed = absent.length > 0 || extra.length > 0 || rejection !== expected_rejection ||
        observed.some((value, index) => value !== expected[index]);
      steps.push({ name, partition, offset, high_water, commit, outcomes: observed, expected_outcomes: expected,
        changed_key_count, request_sha256, rejection, expected_rejection, fresh_calculation, missing: absent, unexpected: extra,
        key_states: keys,
        delta: { added, removed }, retry_after_restart });
      previous = BigInt(commit);
    }
    expect(new Set(steps.map((step) => step.name)).size === steps.length);
    expect(differed === (result === "counterexample"));
    return { format, outcome: result, expectations, schema_sha256, sql_sha256, history_sha256,
      source_table, partitions, columns, steps };
  } catch {
    throw new Error("Choose a valid RowVane source delivery rehearsal.");
  }
}

function parseTimeGate(value: unknown, target: string, recorded: string | null): TimeGate {
  const { observed, status } = object(value);
  expect(observed === recorded);
  const expected = recorded !== null && BigInt(recorded) >= BigInt(target) ? "ready" : "waiting";
  expect(status === expected);
  return { observed: recorded, status: expected };
}

function timingRefusal(value: unknown): value is TimingRefusal | null {
  return value === null || value === "WINDOW_EXPIRED" || value === "WINDOW_FUTURE_LIMIT" || value === "SOURCE_REVISION_CONFLICT";
}

export function parseEventTimeRehearsal(raw: unknown): EventTimeRehearsal {
  try {
    const { format, outcome: result, expectations, schema_sha256, sql_sha256, scenario_sha256, initial_clock,
      columns: rawColumns, requirements: rawRequirements, steps: rawSteps } = object(raw);
    expect(format === "rowvane-event-time-rehearsal-result-v1" && outcome(result));
    expect(expectations === "reviewed" || expectations === "unreviewed");
    expect(hash(schema_sha256) && hash(sql_sha256) && hash(scenario_sha256));
    expect(validInt64(initial_clock));
    const columns = parseColumns(rawColumns);
    const expectedColumns = columns.map((column) => ({ ...column, nullable: true }));
    const { offsets: rawOffsets, watermark, rolling_time } = object(rawRequirements);
    expect(validInt64(watermark) && validInt64(rolling_time));
    const offsets = list(rawOffsets, 1, 4).map((minimum) => {
      validateCommit(minimum, undefined);
      return minimum;
    });
    const steps: EventTimeStep[] = [];
    const watermarks = Array<string | null>(offsets.length).fill(null);
    let clock = initial_clock;
    let differed = false;
    for (const rawStep of list(rawSteps, 1, 12)) {
      const { name, kind, commit, readiness, expected_readiness, fresh_calculation, positions: rawPositions,
        watermark: rawWatermark, rolling_clock, missing, unexpected, delta, retry_after_restart,
        rejection, expected_rejection, request: rawRequest } = object(rawStep);
      expect(label(name) && !differed && freshResult(fresh_calculation));
      expect(kind === "delivery" || kind === "watermark" || kind === "clock");
      expect(expected_readiness === "ready" || expected_readiness === "waiting");
      expect(timingRefusal(rejection) && timingRefusal(expected_rejection));
      const uncommitted = rejection !== null || expected_rejection !== null;
      expect(!uncommitted || kind === "delivery");
      const operation = object(rawRequest);
      const request: EventTimeStep["request"] = {};
      if (kind === "clock") {
        expect(Object.keys(operation).length === 1 && validInt64(operation.time) && BigInt(operation.time) >= BigInt(clock));
        request.time = clock = operation.time;
      } else {
        const { partition, time } = operation;
        expect(typeof partition === "number" && Number.isInteger(partition) && partition >= 0 && partition < offsets.length);
        request.partition = partition;
        if (kind === "watermark") {
          const prior = watermarks[partition];
          expect(Object.keys(operation).length === 2 && validInt64(time) && (prior == null || BigInt(time) >= BigInt(prior)));
          request.time = watermarks[partition] = time;
        } else {
          expect(Object.keys(operation).length === 1);
        }
      }
      const previous = steps.at(-1);
      validateCommit(commit, previous ? BigInt(previous.commit) : undefined, uncommitted ? 0n : 1n);
      const observations = list(rawPositions, offsets.length, offsets.length);
      const positions = observations.map((entry, index): EventTimeStep["positions"][number] => {
        const { partition, offset, status } = object(entry);
        expect(partition === index);
        validateCommit(offset, undefined);
        const prior = BigInt(previous?.positions[index]?.offset ?? "0");
        const current = BigInt(offset);
        expect(current === prior + (kind === "delivery" && !uncommitted && request.partition === index ? 1n : 0n));
        const expected = current >= BigInt(offsets[index]!) ? "ready" : "waiting";
        expect(status === expected);
        return { partition, offset, status: expected };
      });
      const minimum = watermarks.reduce<string | null>((lowest, value) => lowest === null || value === null
        ? null : BigInt(value) < BigInt(lowest) ? value : lowest, watermarks[0]!);
      const effective = parseTimeGate(rawWatermark, watermark, minimum);
      const rolling = parseTimeGate(rolling_clock, rolling_time, clock);
      const allReady = effective.status === "ready" && rolling.status === "ready" && positions.every((item) => item.status === "ready");
      const observedReadiness = allReady ? "ready" : "waiting";
      expect(readiness === observedReadiness);
      expect(retry_after_restart === "not_requested" || (kind === "clock" && retry_after_restart === "receipt_and_result_matched"));
      const [absent, extra] = disjointBags(missing, unexpected, expectedColumns, columns);
      const changes = object(delta);
      const [added, removed] = disjointBags(changes.added, changes.removed, columns);
      expect((kind !== "watermark" && !uncommitted) || (added.length === 0 && removed.length === 0));
      differed = absent.length > 0 || extra.length > 0 || readiness !== expected_readiness || rejection !== expected_rejection;
      steps.push({ name, kind, commit, readiness: observedReadiness, expected_readiness, fresh_calculation, positions,
        watermark: effective, rolling_clock: rolling, retry_after_restart, missing: absent, unexpected: extra,
        rejection, expected_rejection, request,
        delta: { added, removed } });
    }
    expect(new Set(steps.map((step) => step.name)).size === steps.length);
    expect(differed === (result === "counterexample"));
    return { format, outcome: result, expectations, schema_sha256, sql_sha256, scenario_sha256, initial_clock, columns,
      requirements: { offsets, watermark, rolling_time }, steps };
  } catch {
    throw new Error("Choose a valid RowVane event-time rehearsal.");
  }
}

async function readEvidenceFile(file: Pick<File, "size" | "arrayBuffer">, message: string): Promise<{ raw: unknown; text: string }> {
  if (file.size < 1 || file.size > REHEARSAL_REPORT_BYTES) throw new Error("The report evidence file exceeds the allowed size or is empty.");
  try {
    const bytes = await file.arrayBuffer();
    if (bytes.byteLength !== file.size) throw new Error(message);
    const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
    return { raw: JSON.parse(text), text };
  } catch {
    throw new Error(message);
  }
}

export async function readReportRehearsal(file: Pick<File, "size" | "arrayBuffer">): Promise<RehearsalReport> {
  return parseReportRehearsal((await readEvidenceFile(file, invalid)).raw);
}

async function parseMetricInvariant(raw: unknown, text: string): Promise<MetricInvariant> {
  const { format, outcome, reason, proposal_sha256, table_count, choice, target, rehearsal: report, binding_sha256 } = exactObject(raw,
    "format outcome reason proposal_sha256 table_count choice target rehearsal binding_sha256");
  expect(format === "rowvane-metric-invariant-result-v1" && hash(proposal_sha256) && hash(binding_sha256) &&
    typeof table_count === "number" && Number.isInteger(table_count) && table_count >= 1 && table_count <= 8 &&
    typeof choice === "string" && /^(?:[1-9]|1[0-6])$/.exec(choice)?.[0] === choice);
  const fields = exactObject(target, "table column");
  const selected = { table: metricIdentifier(fields.table), column: metricIdentifier(fields.column) };
  expect(outcome === "equal" || outcome === "different" || outcome === "incomplete");
  expect(reason === null || reason === "baseline_mismatch" || reason === "native_refusal" ||
    reason === "native_validation_failed" || reason === "evidence_limit");
  const rehearsal = report === null ? null : parseReportRehearsal(report);
  if (rehearsal === null) {
    expect(outcome === "incomplete" && reason !== null && reason !== "baseline_mismatch");
  } else {
    expect(rehearsal.expectations === "reviewed" && rehearsal.cases.length === 1);
    const entry = rehearsal.cases[0]!;
    const [baseline, variant] = entry.checks;
    expect(baseline && entry.checks.length <= 2 && baseline.commit === String(table_count + 3));
    metricText(entry.name, 100);
    entry.columns.forEach((column) => metricIdentifier(column.name));
    for (const check of entry.checks) {
      expect(["matched", "result_above_preview_limit", "unavailable:QUERY_PREVIEW_UNSUPPORTED",
        "unavailable:QUERY_PREVIEW_LIMIT"].includes(check.fresh_calculation));
      metricText(check.name, 100);
      checkMetricCells(check.missing, entry.columns);
      checkMetricCells(check.unexpected, entry.columns);
      for (const row of check.missing) row.values.forEach((value, index) => {
        if (entry.columns[index]!.type === "text" && value !== null) metricText(value, 1024, false);
      });
      if (check.delta) {
        checkMetricCells(check.delta.added, entry.columns);
        checkMetricCells(check.delta.removed, entry.columns);
      }
    }
    if (outcome === "incomplete") {
      expect(reason === "baseline_mismatch" && !variant && rehearsal.outcome === "counterexample");
    } else {
      expect(reason === null && variant?.name === "One permitted field edit" && baseline.missing.length === 0 &&
        baseline.unexpected.length === 0 && variant.retry_after_restart === "not_requested" && variant.delta &&
        canonicalMetric(variant.delta.added) === canonicalMetric(variant.unexpected) &&
        canonicalMetric(variant.delta.removed) === canonicalMetric(variant.missing) &&
        (outcome === "equal") === (rehearsal.outcome === "matched"));
    }
  }
  const payload = { format, outcome, reason, proposal_sha256, table_count, choice, target: selected, rehearsal } as const;
  expect(await metricDigest(canonicalMetric(payload)) === binding_sha256);
  const result: MetricInvariant = { ...payload, binding_sha256 };
  const canonical = canonicalMetric(result);
  expect(canonicalMetric(raw) === canonical && metricFieldCount(text) === metricFieldCount(canonical));
  return result;
}

function reconciliationScale(kind: DataType): number {
  if (kind === "int128") return 0;
  const match = /^decimal\(38,([0-9])\)$/.exec(kind);
  expect(match);
  return Number(match[1]);
}

function reconciliationTotal(rows: Row[], position: number, scale: number): string | null {
  const groups = new Set<string>();
  let units = 0n;
  let nonnull = false;
  for (const row of rows) {
    const group = JSON.stringify(row.values.filter((_, index) => index !== position));
    expect(row.multiplicity === "1" && !groups.has(group));
    groups.add(group);
    const value = row.values[position];
    if (value === null) continue;
    expect(typeof value === "string");
    units += BigInt(value.replace(".", ""));
    nonnull = true;
  }
  if (!nonnull) return null;
  if (scale === 0) return units.toString();
  const digits = (units < 0n ? -units : units).toString().padStart(scale + 1, "0");
  return (units < 0n ? "-" : "") + digits.slice(0, -scale) + "." + digits.slice(-scale);
}

async function parseMetricReconciliation(raw: unknown, text: string): Promise<MetricReconciliation> {
  const { format, outcome, reason, proposal_sha256, table_count, history_case_count, choice,
    label, measure_column, cases: rawCases, binding_sha256 } = exactObject(raw,
    "format outcome reason proposal_sha256 table_count history_case_count choice label measure_column cases binding_sha256");
  expect(format === "rowvane-metric-reconciliation-result-v1" && hash(proposal_sha256) && hash(binding_sha256) &&
    typeof table_count === "number" && Number.isInteger(table_count) && table_count >= 1 && table_count <= 8 &&
    typeof history_case_count === "number" && Number.isInteger(history_case_count) && history_case_count >= 1 && history_case_count <= 4 &&
    typeof choice === "string" && /^(?:[1-9]|1[0-6])$/.exec(choice)?.[0] === choice);
  const measure = metricIdentifier(measure_column);
  const title = metricText(label, 100);
  expect(outcome === "equal" || outcome === "different" || outcome === "incomplete");
  expect(reason === null || reason === "incompatible_reports" || reason === "native_refusal" ||
    reason === "native_validation_failed" || reason === "evidence_limit");
  let different = false;
  const cases = list(rawCases, 0, history_case_count).map((entry): ReconciliationCase => {
    expect(!different);
    const { name, seed_present, step_count, scalar_columns, grouped_columns, checks: rawChecks } = exactObject(entry,
      "name seed_present step_count scalar_columns grouped_columns checks");
    expect(typeof seed_present === "boolean" && typeof step_count === "number" && Number.isInteger(step_count) &&
      step_count >= 0 && step_count <= 4);
    const scalar = parseColumns(scalar_columns);
    const grouped = parseColumns(grouped_columns);
    [...scalar, ...grouped].forEach((column) => metricIdentifier(column.name));
    expect(scalar.length === 1 && grouped.length >= 2 && new Set(grouped.map((column) => column.name)).size === grouped.length);
    const position = grouped.findIndex((column) => column.name === measure);
    expect(position >= 0 && grouped[position]!.type === scalar[0]!.type &&
      scalar[0]!.nullable && grouped[position]!.nullable);
    const scale = reconciliationScale(scalar[0]!.type);
    const checks = list(rawChecks, 1, step_count + 1).map((rawCheck, index): ReconciliationCheck => {
      expect(!different);
      const { name, commit, outcome, scalar_total, grouped_total, grouped_rows, retry_after_restart } = exactObject(rawCheck,
        "name commit outcome scalar_total grouped_total grouped_rows" + (index ? " retry_after_restart" : ""));
      const nameText = metricText(name, 100);
      expect(commit === String(table_count + 3 + Number(seed_present) + index));
      expect(index === 0 ? nameText === "Seed" : retry_after_restart === "not_requested" ||
        retry_after_restart === "receipt_and_both_results_matched");
      const [[scalarRow]] = disjointBags([{ values: [scalar_total], multiplicity: "1" }], [], scalar);
      const [rows] = disjointBags(grouped_rows, [], grouped);
      checkMetricCells(rows, grouped);
      expect(scalarRow && (scalar_total === null || typeof scalar_total === "string"));
      const calculated = reconciliationTotal(rows, position, scale);
      expect(grouped_total === calculated);
      if (index === 0 && !seed_present) expect(scalar_total === null && rows.length === 0);
      different = scalar_total !== calculated;
      expect(outcome === (different ? "different" : "matched"));
      const checked: ReconciliationCheck = { name: nameText, commit, outcome: different ? "different" : "matched", scalar_total, grouped_total: calculated,
        grouped_rows: rows };
      if (retry_after_restart === "not_requested" || retry_after_restart === "receipt_and_both_results_matched")
        checked.retry_after_restart = retry_after_restart;
      return checked;
    });
    expect(different || checks.length === step_count + 1);
    expect(new Set(checks.slice(1).map((check) => check.name)).size === checks.length - 1);
    return { name: metricText(name, 100), seed_present, step_count, scalar_columns: scalar, grouped_columns: grouped, checks };
  });
  expect(new Set(cases.map((entry) => entry.name)).size === cases.length);
  for (const field of ["scalar_columns", "grouped_columns"] as const) {
    expect(cases.every((entry) => canonicalMetric(entry[field]) === canonicalMetric(cases[0]![field])));
  }
  if (outcome === "incomplete") expect(reason !== null && cases.length === 0);
  else expect(reason === null && cases.length > 0 && (outcome === "different" ? different :
    !different && cases.length === history_case_count));
  const payload = { format, outcome, reason, proposal_sha256, table_count, history_case_count, choice,
    label: title, measure_column: measure, cases } as const;
  expect(await metricDigest(canonicalMetric(payload)) === binding_sha256);
  const result: MetricReconciliation = { ...payload, binding_sha256 };
  expect(canonicalMetric(raw) === canonicalMetric(result) && metricFieldCount(text) === metricFieldCount(canonicalMetric(result)));
  return result;
}

function thresholdOperator(value: unknown): value is ThresholdOperator {
  return value === ">" || value === ">=" || value === "<" || value === "<=";
}

function thresholdCount(rows: Row[]): string {
  expect(rows.length === 1 && rows[0]!.multiplicity === "1" && rows[0]!.values.length === 1);
  const count = rows[0]!.values[0];
  expect(typeof count === "string" && BigInt(count) >= 0n);
  return count;
}

function validateThresholdCase(entry: RehearsalCase, index: number, operator: ThresholdOperator, tableCount: number) {
  const boundary = index === 0;
  const names = boundary ? ["Seed", "At threshold", "Across threshold", "Return across threshold", "Delete row"]
    : ["Seed", "Qualifying value", "Clear to NULL", "Restore qualifying value", "Delete row"];
  const expected = boundary ? ["1", operator.length === 2 ? "1" : "0", "0", "1", "0"] : ["0", "1", "0", "1", "0"];
  expect(entry.name === (boundary ? "Threshold boundary" : "Nullable threshold") &&
    entry.columns.length === 1 && entry.columns[0]!.type === "int128" && entry.columns[0]!.nullable === false);
  metricIdentifier(entry.columns[0]!.name);
  expect(entry.outcome === "counterexample" || entry.checks.length === names.length);
  let previous: string | undefined;
  entry.checks.forEach((check, i) => {
    expect(check.name === names[i] && check.commit === String(tableCount + 3 + i) && check.fresh_calculation === "matched");
    const count = expected[i]!;
    let actual = count;
    if (check.missing.length || check.unexpected.length) {
      expect(thresholdCount(check.missing) === count);
      actual = thresholdCount(check.unexpected);
      expect(actual !== count);
    }
    if (previous !== undefined) {
      expect(check.retry_after_restart === "not_requested" && check.delta);
      if (previous === actual) expect(check.delta.added.length === 0 && check.delta.removed.length === 0);
      else expect(thresholdCount(check.delta.added) === actual && thresholdCount(check.delta.removed) === previous);
    }
    previous = actual;
  });
}

async function parseThreshold(raw: unknown, text: string): Promise<ThresholdRehearsal> {
  const { format, outcome, reason, proposal_sha256, table_count, operator, native_operator, pivot, target, nullable,
    witness_sha256, rehearsal: report, binding_sha256 } = exactObject(raw,
    "format outcome reason proposal_sha256 table_count operator native_operator pivot target nullable witness_sha256 rehearsal binding_sha256");
  expect(format === "rowvane-threshold-result-v1" && hash(proposal_sha256) && hash(binding_sha256) &&
    typeof table_count === "number" && Number.isInteger(table_count) && table_count >= 1 && table_count <= 8 &&
    thresholdOperator(operator) && validInt64(pivot) && BigInt(pivot) > -(1n << 63n) && BigInt(pivot) < (1n << 63n) - 1n &&
    typeof nullable === "boolean");
  expect(outcome === "matched" || outcome === "different" || outcome === "incomplete");
  expect(reason === null || reason === "incompatible_report" || reason === "native_refusal" || reason === "native_validation_failed" || reason === "evidence_limit");
  const fields = exactObject(target, "table column");
  const selected = { table: metricIdentifier(fields.table), column: metricIdentifier(fields.column) };
  const rehearsal = report === null ? null : parseReportRehearsal(report);
  expect(native_operator === null || thresholdOperator(native_operator));
  expect(witness_sha256 === null || hash(witness_sha256));
  if (outcome === "incomplete") {
    expect(reason !== null && rehearsal === null && native_operator === null && witness_sha256 === null);
  } else {
    expect(reason === null && rehearsal?.expectations === "reviewed" && native_operator !== null);
    const expectedCases = nullable ? 2 : 1;
    expect(rehearsal.cases.length <= expectedCases && rehearsal.cases.every((entry, i) =>
      canonicalMetric(entry.columns) === canonicalMetric(rehearsal.cases[0]!.columns) &&
      (entry.outcome === "matched" || i === rehearsal.cases.length - 1)));
    rehearsal.cases.forEach((entry, index) => validateThresholdCase(entry, index, operator, table_count));
    if (outcome === "matched") expect(native_operator === operator && witness_sha256 === null &&
      rehearsal.outcome === "matched" && rehearsal.cases.length === expectedCases);
    else expect(witness_sha256 !== null && rehearsal.outcome === "counterexample");
  }
  const payload = { format, outcome, reason, proposal_sha256, table_count, operator, native_operator, pivot,
    target: selected, nullable, witness_sha256, rehearsal } as const;
  expect(await metricDigest(canonicalMetric(payload)) === binding_sha256);
  const result: ThresholdRehearsal = { ...payload, binding_sha256 };
  expect(canonicalMetric(raw) === canonicalMetric(result) && metricFieldCount(text) === metricFieldCount(canonicalMetric(result)));
  return result;
}

export async function readReportEvidence(file: Pick<File, "size" | "arrayBuffer">): Promise<ReportEvidence> {
  const { raw, text } = await readEvidenceFile(file, "Choose a valid RowVane report evidence file.");
  switch (object(raw).format) {
    case "rowvane-metric-decision-v1":
      if (file.size > METRIC_DECISION_BYTES) throw new Error("The metric decision file exceeds 1 MiB.");
      return parseMetricDecision(raw, text);
    case "rowvane-metric-invariant-result-v1": return parseMetricInvariant(raw, text);
    case "rowvane-threshold-result-v1": return parseThreshold(raw, text);
    case "rowvane-metric-reconciliation-result-v1": return parseMetricReconciliation(raw, text);
    case "rowvane-report-change-review-v1": return parseReportChangeReview(raw);
    case "rowvane-source-delivery-rehearsal-result-v1": return parseSourceDeliveryRehearsal(raw);
    case "rowvane-source-delivery-orders-v1": return parseDeliveryOrders(raw, text);
    case "rowvane-event-time-rehearsal-result-v1": return parseEventTimeRehearsal(raw);
    default: return parseReportRehearsal(raw);
  }
}
