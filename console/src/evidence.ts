import type { Cut, Snapshot } from "./client.ts";
import { REVENUE_FIXTURE_SHA256, REVENUE_S1_BAG_KEY, revenueSample } from "./sample.ts";

type ViewCut = Pick<Snapshot, "instance_id" | "run_id" | "published_commit" | "view_id" | "generation">;
type Rows = Snapshot["rows"];

export type IndependentReport = {
  schema: "1";
  mode: "recorded_native_recovery";
  scenario: "revenue";
  checker: "DuckDB";
  fixture_sha256: string;
  daemon_sha256: string;
  source_report_sha256: string;
  checker_sha256: string;
  checker_input_json: string;
  cut: ViewCut;
  comparison:
    | { status: "checker_failed"; code: string }
    | { status: "matched" | "mismatch"; checker_version: "2.0.0"; expected_rows: Rows; observed_rows: Rows };
};

export type EvidenceState = "unavailable" | "unchecked" | "stale" | "unverified" | IndependentReport["comparison"]["status"];
export const INDEPENDENT_REPORT_BYTES = 32_768;
const CHECKER_INPUT_SHA256 = "4a0f02f5de873197074eae39578aaa9da52db77fb532d92b75eb309b6f16bf61";
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const SHA256 = /^[0-9a-f]{64}$/;
const I128 = 1n << 127n;

function require(condition: unknown): asserts condition {
  if (!condition) throw new Error("The file does not match the supported independent comparison.");
}

function object(value: unknown, ...keys: string[]): Record<string, unknown> {
  require(typeof value === "object" && value !== null && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every((key) => Object.hasOwn(value, key)));
  return value as Record<string, unknown>;
}

function matches(value: unknown, pattern: RegExp): value is string {
  return typeof value === "string" && pattern.test(value);
}

function int128(value: unknown, min: bigint): boolean {
  return matches(value, /^(0|-?[1-9][0-9]{0,38})$/) && BigInt(value) >= min && BigInt(value) < I128;
}

function bagKey(rows: Rows): string {
  return JSON.stringify(rows.map((row) =>
    JSON.stringify([row.values.map((cell) => [cell.type, cell.value]), row.multiplicity])).sort());
}

function recordedRows(input: unknown): Rows {
  require(Array.isArray(input) && input.length <= 32);
  for (const item of input) {
    const row = object(item, "values", "multiplicity");
    require(int128(row.multiplicity, 1n) && Array.isArray(row.values) && row.values.length === 4);
    for (const [index, value] of row.values.entries()) {
      const cell = object(value, "type", "value");
      require(index === 0
        ? cell.type === "text" && (cell.value === "Business" || cell.value === "Retail")
        : cell.type === "int128" && ((index === 1 && cell.value === null) || int128(cell.value, -I128)));
    }
  }
  return input as Rows;
}

export async function parseIndependentReport(text: string): Promise<IndependentReport> {
  const encoder = new TextEncoder();
  require(text.length <= INDEPENDENT_REPORT_BYTES && encoder.encode(text).byteLength <= INDEPENDENT_REPORT_BYTES);
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("The file is not valid JSON for an independent comparison.");
  }
  const report = object(parsed, "schema", "mode", "scenario", "checker", "fixture_sha256", "daemon_sha256",
    "source_report_sha256", "checker_sha256", "checker_input_json", "cut", "comparison");
  const cut = object(report.cut, "instance_id", "run_id", "published_commit", "view_id", "generation");
  require(report.schema === "1" && report.mode === "recorded_native_recovery" && report.scenario === "revenue" &&
    report.checker === "DuckDB" && report.fixture_sha256 === REVENUE_FIXTURE_SHA256 &&
    matches(report.daemon_sha256, SHA256) && matches(report.source_report_sha256, SHA256) &&
    matches(report.checker_sha256, SHA256) && typeof report.checker_input_json === "string" &&
    matches(cut.instance_id, UUID) && matches(cut.run_id, UUID) && cut.published_commit === "6" &&
    cut.view_id === revenueSample.view.view_id && cut.generation === "1");
  const hash = await crypto.subtle.digest("SHA-256", encoder.encode(report.checker_input_json));
  const digest = Array.from(new Uint8Array(hash), (byte) => byte.toString(16).padStart(2, "0")).join("");
  require(digest === CHECKER_INPUT_SHA256);
  const raw = report.comparison;
  require(typeof raw === "object" && raw !== null && "status" in raw);
  if (raw.status === "checker_failed") {
    const failed = object(raw, "status", "code");
    require(matches(failed.code, /^[A-Z][A-Z0-9_]{0,63}$/));
  } else {
    const comparison = object(raw, "status", "checker_version", "expected_rows", "observed_rows");
    require((raw.status === "matched" || raw.status === "mismatch") && comparison.checker_version === "2.0.0");
    const expected = bagKey(recordedRows(comparison.expected_rows));
    const observed = bagKey(recordedRows(comparison.observed_rows));
    require(expected === REVENUE_S1_BAG_KEY);
    require((raw.status === "matched") === (expected === observed));
  }
  return report as IndependentReport;
}

function sameCut(left: Cut, right: Cut): boolean {
  return left.instance_id === right.instance_id && left.run_id === right.run_id &&
    left.published_commit === right.published_commit;
}

export function evidenceState(
  snapshot: Snapshot | undefined, latest: Cut, connected: boolean, report: IndependentReport | null,
): EvidenceState {
  if (!snapshot) return "unavailable";
  if (!connected || !sameCut(snapshot, latest)) return "stale";
  if (!report) return "unchecked";
  if (!sameCut(report.cut, snapshot) || report.cut.view_id !== snapshot.view_id ||
      report.cut.generation !== snapshot.generation) return "stale";
  if (report.comparison.status === "checker_failed") return "checker_failed";
  return bagKey(snapshot.rows) === bagKey(report.comparison.observed_rows) ? report.comparison.status : "unverified";
}

export function liveEvidence(snapshot: Snapshot, status: EvidenceState) {
  return {
    schema: "1",
    mode: "live_snapshot_metadata",
    cut: {
      instance_id: snapshot.instance_id, run_id: snapshot.run_id, published_commit: snapshot.published_commit,
      view_id: snapshot.view_id, generation: snapshot.generation,
    },
    comparison: { status },
  };
}
