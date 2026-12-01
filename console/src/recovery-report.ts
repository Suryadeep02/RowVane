import type { Receipt } from "./write-resolution.ts";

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
  platform: { os: string; machine: string };
  child_exit_status: -9;
  before: { run_id: string; acknowledged_commit: string; checkpoint_cut: string; request_sha256: string; receipt: Receipt };
  after: { run_id: string; recovered_commit: string; replayed_frames: string; repaired_tail_bytes: string;
    receipt_replayed: true; capability_rotated: true };
  comparison: { kind: "canonical_fixture"; outcome: "matched"; commit: string; view_id: string;
    generation: string; expected_rows: RevenueRow[]; observed_rows: RevenueRow[] };
};

export const RECOVERY_REPORT_BYTES = 32_768;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const SHA256 = /^[0-9a-f]{64}$/;
const U64 = (1n << 64n) - 1n;
const I128 = (1n << 127n) - 1n;

function require(condition: unknown): asserts condition {
  if (!condition) throw new Error("The file does not match the supported recovery report.");
}

function object(value: unknown): Record<string, unknown> {
  require(typeof value === "object" && value !== null && !Array.isArray(value));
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
    const row = object(item);
    require(number(row.multiplicity, 1n, I128) && Array.isArray(row.values) && row.values.length === 4);
    const values = row.values.map((value, index) => {
      const cell = object(value);
      require(index === 0
        ? cell.type === "text" && typeof cell.value === "string"
        : cell.type === "int128" && number(cell.value, -I128 - 1n, I128));
      return [cell.type, cell.value];
    });
    return JSON.stringify([values, row.multiplicity]);
  }).sort();
}

export function parseRecoveryReport(text: string): RecoveryReport {
  require(text.length <= RECOVERY_REPORT_BYTES && new TextEncoder().encode(text).byteLength <= RECOVERY_REPORT_BYTES);
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("The file is not valid JSON for a recovery report.");
  }
  const report = object(parsed);
  const before = object(report.before);
  const after = object(report.after);
  const comparison = object(report.comparison);
  const receipt = object(before.receipt);
  const platform = object(report.platform);
  const checkpoint = before.checkpoint_cut;
  const cut = before.acknowledged_commit;
  require(
    report.schema === "1" && report.scenario === "revenue" && report.mode === "native_process_kill" &&
    report.failure_point === "after_acknowledgment" && report.child_exit_status === -9 &&
    matches(report.daemon_sha256, SHA256) && matches(report.fixture_sha256, SHA256) && matches(report.instance_id, UUID) &&
    matches(platform.os, /^[A-Za-z0-9_-]{1,32}$/) && matches(platform.machine, /^[A-Za-z0-9_-]{1,32}$/) &&
    matches(before.run_id, UUID) && matches(after.run_id, UUID) && before.run_id !== after.run_id &&
    number(checkpoint, 0n, U64) && number(cut, BigInt(checkpoint) + 1n, U64) &&
    after.recovered_commit === cut && after.receipt_replayed === true && after.capability_rotated === true &&
    number(after.replayed_frames, 1n, U64) && number(after.repaired_tail_bytes, 0n, U64) &&
    matches(before.request_sha256, SHA256) && receipt.commit === cut &&
    number(receipt.operation_count, 1n, U64) && number(receipt.changed_key_count, 0n, BigInt(receipt.operation_count)) &&
    comparison.kind === "canonical_fixture" && comparison.outcome === "matched" && comparison.commit === cut &&
    matches(comparison.view_id, UUID) && number(comparison.generation, 1n, U64)
  );
  require(JSON.stringify(canonicalRows(comparison.expected_rows)) === JSON.stringify(canonicalRows(comparison.observed_rows)));
  return report as RecoveryReport;
}
