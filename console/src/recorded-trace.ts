import type { Cell } from "./client.ts";
import { REVENUE_FIXTURE_SHA256, revenueSample } from "./sample.ts";

type Record =
  | { phase: "source_change"; table_id: string; key: Cell; before: Cell[] | null; after: Cell[] | null }
  | { phase: "join_probe"; view_id: string; arrangement: "old_left" | "old_right" | "delta_right";
      key: Cell; matched_distinct_rows: string }
  | { phase: "row_delta"; view_id: string; operator: "join" | "filter" | "aggregate" | "project";
      row: Cell[]; weight: string };

export type RecordedTrace = {
  schema: "1";
  mode: "recorded_synthetic_memory";
  scenario: "revenue";
  fixture_sha256: string;
  daemon_sha256: string | null;
  view_id: string;
  view_generation: "1";
  tables: { table_id: string; name: string }[];
  steps: {
    label: string;
    commit: string;
    work_units: string;
    observation: { base_commit: string; omitted_records: string; records: Record[] };
    result_rows: { values: Cell[]; multiplicity: string }[];
  }[];
};

export const RECORDED_TRACE_BYTES = 512 * 1024;
const U64 = (1n << 64n) - 1n;
const I128 = (1n << 127n) - 1n;
const SHA256 = /^[a-f0-9]{64}$/;

function require(condition: unknown): asserts condition {
  if (!condition) throw new Error("The file does not match the supported recorded trace.");
}

function object(value: unknown, ...keys: string[]): { [key: string]: unknown } {
  require(typeof value === "object" && value !== null && !Array.isArray(value));
  require(Object.keys(value).length === keys.length && keys.every((key) => Object.hasOwn(value, key)));
  return value as { [key: string]: unknown };
}

function integer(value: unknown, min: bigint, max: bigint): boolean {
  return typeof value === "string" && /^(0|-?[1-9][0-9]{0,38})$/.test(value) &&
    BigInt(value) >= min && BigInt(value) <= max;
}

function cell(value: unknown) {
  const item = object(value, "type", "value");
  require(
    (item.type === "bool" && (item.value === null || typeof item.value === "boolean")) ||
    (item.type === "text" && (item.value === null || typeof item.value === "string")) ||
    (item.type === "int64" && (item.value === null || integer(item.value, -(1n << 63n), (1n << 63n) - 1n))) ||
    (item.type === "int128" && (item.value === null || integer(item.value, -I128 - 1n, I128)))
  );
}

function row(input: unknown) {
  require(Array.isArray(input) && input.length > 0 && input.length <= 128);
  input.forEach(cell);
}

export function parseRecordedTrace(text: string): RecordedTrace {
  require(text.length <= RECORDED_TRACE_BYTES && new TextEncoder().encode(text).byteLength <= RECORDED_TRACE_BYTES);
  let raw: unknown;
  try {
    raw = JSON.parse(text);
  } catch {
    throw new Error("The file is not valid JSON for a recorded trace.");
  }
  const trace = object(raw, "schema", "mode", "scenario", "fixture_sha256", "daemon_sha256",
    "view_id", "view_generation", "tables", "steps");
  require(
    trace.schema === "1" && trace.mode === "recorded_synthetic_memory" && trace.scenario === "revenue" &&
    trace.view_id === revenueSample.view.view_id && trace.view_generation === "1" &&
    trace.fixture_sha256 === REVENUE_FIXTURE_SHA256 &&
    (trace.daemon_sha256 === null || (typeof trace.daemon_sha256 === "string" && SHA256.test(trace.daemon_sha256))) &&
    Array.isArray(trace.tables) && trace.tables.length === revenueSample.tables.length &&
    Array.isArray(trace.steps) && trace.steps.length === revenueSample.batches.length
  );
  const tableIds = new Set();
  for (const table of trace.tables) {
    const item = object(table, "table_id", "name");
    require(revenueSample.tables.some((fixture) =>
      item.table_id === fixture.table_id && item.name === fixture.definition.name) && !tableIds.has(item.table_id));
    tableIds.add(item.table_id);
  }
  trace.steps.forEach((rawStep, index) => {
    const step = object(rawStep, "label", "commit", "work_units", "observation", "result_rows");
    const observation = object(step.observation, "base_commit", "omitted_records", "records");
    require(
      step.label === revenueSample.batches[index]?.label && step.commit === String(4 + index) &&
      integer(step.work_units, 0n, U64) && observation.base_commit === String(3 + index) &&
      integer(observation.omitted_records, 0n, U64) &&
      Array.isArray(observation.records) && observation.records.length <= 48 &&
      Array.isArray(step.result_rows) && step.result_rows.length <= 64
    );
    for (const rawRecord of observation.records) {
      require(typeof rawRecord === "object" && rawRecord !== null);
      if (rawRecord.phase === "source_change") {
        const item = object(rawRecord, "phase", "table_id", "key", "before", "after");
        require(tableIds.has(item.table_id) && (item.before !== null || item.after !== null));
        cell(item.key);
        if (item.before !== null) row(item.before);
        if (item.after !== null) row(item.after);
      } else if (rawRecord.phase === "join_probe") {
        const item = object(rawRecord, "phase", "view_id", "arrangement", "key", "matched_distinct_rows");
        require(item.view_id === trace.view_id && (item.arrangement === "old_left" ||
          item.arrangement === "old_right" || item.arrangement === "delta_right") &&
          integer(item.matched_distinct_rows, 0n, U64));
        cell(item.key);
      } else {
        const item = object(rawRecord, "phase", "view_id", "operator", "row", "weight");
        require(item.phase === "row_delta" && item.view_id === trace.view_id &&
          (item.operator === "join" || item.operator === "filter" ||
           item.operator === "aggregate" || item.operator === "project") &&
          item.weight !== "0" && integer(item.weight, -I128 - 1n, I128));
        row(item.row);
      }
    }
    for (const rawRow of step.result_rows) {
      const result = object(rawRow, "values", "multiplicity");
      require(integer(result.multiplicity, 1n, I128));
      row(result.values);
    }
  });
  return trace as unknown as RecordedTrace;
}
