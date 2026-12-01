import type { Receipt } from "./write-resolution.ts";
import { REVENUE_FIXTURE_SHA256, revenueSample } from "./sample.ts";

type RevenueRow = {
  values: [
    { type: "text"; value: string },
    { type: "int128"; value: string },
    { type: "int128"; value: string },
    { type: "int128"; value: string },
  ];
  multiplicity: string;
};

export type RecoveryReport = {
  schema: "1";
  scenario: "revenue";
  mode: "native_process_kill";
  failure_point: "after_acknowledgment";
  daemon_sha256: string;
  fixture_sha256: string;
  instance_id: string;
  platform: { os: string; machine: string; filesystem: string };
  child_exit_status: -9;
  before: { run_id: string; acknowledged_commit: string; checkpoint_cut: string; request_sha256: string; receipt: Receipt };
  after: { run_id: string; recovered_commit: string; replayed_frames: string; repaired_tail_bytes: string;
    receipt_replayed: true; capability_rotated: true };
  comparison: { kind: "canonical_fixture"; outcome: "matched"; commit: string; view_id: string;
    generation: string; expected_rows: RevenueRow[]; observed_rows: RevenueRow[] };
};

const FAILURE_PHASES = [
  "sample_initialization", "initial_readiness", "prepare_and_acknowledge", "process_kill",
  "reopen_readiness", "verify_recovered_cut", "verify_exact_retry", "record_report",
] as const;

export type RecoveryFailure = {
  schema: "1";
  scenario: "revenue";
  mode: "recorded_recovery_failure";
  phase: typeof FAILURE_PHASES[number];
  code: string;
  child_exit_status: -9 | null;
};

export const RECOVERY_REPORT_BYTES = 32_768;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const SHA256 = /^[0-9a-f]{64}$/;
const I128 = (1n << 127n) - 1n;
const EXPECTED_S1 = [
  ["Business", "20000", "2", "1"],
  ["Retail", "21500", "3", "3"],
].map(([segment, ...values]) => JSON.stringify([
  [["text", segment], ...values.map((value) => ["int128", value])], "1",
])).sort();

function require(condition: unknown): asserts condition {
  if (!condition) throw new Error("The file does not match the supported recovery report.");
}

function object(value: unknown, ...keys: string[]): Record<string, unknown> {
  require(typeof value === "object" && value !== null && !Array.isArray(value));
  require(Object.keys(value).length === keys.length && keys.every((key) => Object.hasOwn(value, key)));
  return value as Record<string, unknown>;
}

function matches(value: unknown, pattern: RegExp): value is string {
  return typeof value === "string" && pattern.test(value);
}

function number(value: unknown, min: bigint, max: bigint): value is string {
  return matches(value, /^(0|-?[1-9][0-9]{0,38})$/) && BigInt(value) >= min && BigInt(value) <= max;
}

function canonicalRows(input: unknown) {
  require(Array.isArray(input) && input.length > 0 && input.length <= 32);
  return input.map((item) => {
    const row = object(item, "multiplicity", "values");
    require(number(row.multiplicity, 1n, I128) && Array.isArray(row.values) && row.values.length === 4);
    const values = row.values.map((value, index) => {
      const cell = object(value, "type", "value");
      require(index === 0
        ? cell.type === "text" && typeof cell.value === "string"
        : cell.type === "int128" && number(cell.value, -I128 - 1n, I128));
      return [cell.type, cell.value];
    });
    return JSON.stringify([values, row.multiplicity]);
  }).sort();
}

export function parseRecoveryReport(text: string): RecoveryReport | RecoveryFailure {
  require(text.length <= RECOVERY_REPORT_BYTES && new TextEncoder().encode(text).byteLength <= RECOVERY_REPORT_BYTES);
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("The file is not valid JSON for a recovery report.");
  }
  require(typeof parsed === "object" && parsed !== null && "mode" in parsed);
  if (parsed.mode === "recorded_recovery_failure") {
    const failure = object(parsed, "schema", "scenario", "mode", "phase", "code", "child_exit_status");
    require(failure.schema === "1" && failure.scenario === "revenue" &&
      FAILURE_PHASES.some((phase) => phase === failure.phase) && matches(failure.code, /^LAB_[A-Z0-9_]{1,64}$/) &&
      (failure.child_exit_status === null || failure.child_exit_status === -9));
    return failure as RecoveryFailure;
  }
  const report = object(parsed, "schema", "scenario", "mode", "failure_point", "daemon_sha256", "fixture_sha256",
    "instance_id", "platform", "child_exit_status", "before", "after", "comparison");
  const before = object(report.before, "run_id", "acknowledged_commit", "checkpoint_cut", "request_sha256", "receipt");
  const after = object(report.after, "run_id", "recovered_commit", "replayed_frames", "repaired_tail_bytes",
    "receipt_replayed", "capability_rotated");
  const comparison = object(report.comparison, "kind", "outcome", "commit", "view_id", "generation",
    "expected_rows", "observed_rows");
  const receipt = object(before.receipt, "commit", "operation_count", "changed_key_count");
  const platform = object(report.platform, "os", "machine", "filesystem");
  const checkpoint = before.checkpoint_cut;
  const cut = before.acknowledged_commit;
  require(
    report.schema === "1" && report.scenario === "revenue" && report.mode === "native_process_kill" &&
    report.failure_point === "after_acknowledgment" && report.child_exit_status === -9 &&
    matches(report.daemon_sha256, SHA256) && report.fixture_sha256 === REVENUE_FIXTURE_SHA256 &&
    matches(report.instance_id, UUID) &&
    matches(platform.os, /^[A-Za-z0-9_-]{1,32}$/) && matches(platform.machine, /^[A-Za-z0-9_-]{1,32}$/) &&
    matches(platform.filesystem, /^[A-Za-z0-9_.+-]{1,32}$/) &&
    matches(before.run_id, UUID) && matches(after.run_id, UUID) && before.run_id !== after.run_id &&
    checkpoint === "5" && cut === "6" &&
    after.recovered_commit === cut && after.receipt_replayed === true && after.capability_rotated === true &&
    after.replayed_frames === "1" && after.repaired_tail_bytes === "0" &&
    matches(before.request_sha256, SHA256) && receipt.commit === cut &&
    receipt.operation_count === "1" && receipt.changed_key_count === "1" &&
    comparison.kind === "canonical_fixture" && comparison.outcome === "matched" && comparison.commit === cut &&
    comparison.view_id === revenueSample.view.view_id && comparison.generation === "1"
  );
  const expected = JSON.stringify(EXPECTED_S1);
  require(JSON.stringify(canonicalRows(comparison.expected_rows)) === expected &&
          JSON.stringify(canonicalRows(comparison.observed_rows)) === expected);
  return report as RecoveryReport;
}
