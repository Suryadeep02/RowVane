import { checkResultRow, resultColumns, validInt64 } from "./client.ts";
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
export type ReportEvidence = RehearsalReport | ReportChangeReview | SourceDeliveryRehearsal | EventTimeRehearsal;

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

function sourceOutcomes(value: unknown): SourceOutcome[] {
  return list(value, 0, 16).map((item) => {
    expect(item === "applied" || item === "duplicate" || item === "stale");
    return item;
  });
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
  switch (object(raw).format) {
    case "rowvane-report-change-review-v1": return parseReportChangeReview(raw);
    case "rowvane-source-delivery-rehearsal-result-v1": return parseSourceDeliveryRehearsal(raw);
    case "rowvane-event-time-rehearsal-result-v1": return parseEventTimeRehearsal(raw);
    default: return parseReportRehearsal(raw);
  }
}
