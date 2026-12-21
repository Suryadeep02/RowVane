import { CAPACITY_REPORT_BYTES, parseCapacityReport } from "./capacity-report.ts";
import type { CapacityReport } from "./capacity-report.ts";

const MANIFEST_BYTES = 16_384;
const FORMAT = "rowvane-capacity-trial-series-v1";
const FAILURE_CODES = ["no_report", "report_too_large", "invalid_report", "report_mismatch", "exit_mismatch", "timeout", "local_io", "interrupted"] as const;
type TrialFailure = typeof FAILURE_CODES[number];
type Mode = "single" | "grouped";

type Workload = { rows: number; writers: number; batches_per_writer: number; changes_per_batch: number; arrivals_per_second: number | null };
type Reference = { file: string; sha256: string };
type Trial = { pair: number; mode: Mode } & (
  { status: "planned" | "running"; failure: null; report: null } |
  { status: "failed"; failure: TrialFailure; report: null } |
  { status: "completed" | "refused"; failure: null; report: Reference }
);
type Manifest = { format: typeof FORMAT; series_id: string; daemon_sha256: string; workload: Workload; trials: Trial[] };
export type TrialFile = { trial: Trial; availability: "missing" | "mismatch" | "recorded" } |
  { trial: Trial; availability: "verified"; report: CapacityReport };
export type InterleavedSeries = { manifest: Manifest; trials: TrialFile[] };
type NamedFile = Pick<File, "name" | "size" | "arrayBuffer">;

function require(condition: unknown, field: string): asserts condition {
  if (!condition) throw new Error(`The trial manifest has invalid ${field}.`);
}

function fields(value: unknown, label: string, ...names: string[]): Record<string, unknown> {
  require(typeof value === "object" && value !== null && !Array.isArray(value), label);
  require(Object.keys(value).length === names.length && names.every((name) => Object.hasOwn(value, name)), label);
  return value as Record<string, unknown>;
}

function count(value: unknown, min: number, max: number): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= min && value <= max;
}

function digest(value: unknown): value is string {
  return typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
}

async function bytes(file: NamedFile, maximum: number): Promise<ArrayBuffer> {
  if (file.size > maximum) throw new Error("A selected trial file exceeds its size limit.");
  const content = await file.arrayBuffer();
  if (content.byteLength > maximum) throw new Error("A selected trial file exceeds its size limit.");
  return content;
}

function parseManifest(raw: ArrayBuffer): Manifest {
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(raw));
  } catch {
    throw new Error("The trial manifest must contain valid UTF-8 JSON.");
  }
  const manifest = fields(value, "fields", "format", "series_id", "daemon_sha256", "workload", "trials");
  require(manifest.format === FORMAT && typeof manifest.series_id === "string" && /^[a-f0-9]{32}$/.test(manifest.series_id) &&
    digest(manifest.daemon_sha256), "identity or format");
  const workload = fields(manifest.workload, "workload fields", "rows", "writers", "batches_per_writer", "changes_per_batch", "arrivals_per_second");
  const { rows, writers, batches_per_writer, changes_per_batch, arrivals_per_second } = workload;
  require(count(writers, 1, 8) && count(batches_per_writer, 2, 128) && count(changes_per_batch, 1, 64) &&
    count(rows, writers * changes_per_batch, 100_000) &&
    (arrivals_per_second === null || (count(arrivals_per_second, 1, 2_000) && writers * batches_per_writer <= 60 * arrivals_per_second)), "workload");
  require(Array.isArray(manifest.trials) && count(manifest.trials.length, 4, 10) && manifest.trials.length % 2 === 0, "trial count");
  let pending = false;
  const hashes = new Set<string>();
  for (const [index, entry] of manifest.trials.entries()) {
    const trial = fields(entry, "trial fields", "pair", "mode", "status", "failure", "report");
    const pair = Math.floor(index / 2) + 1;
    const mode = pair % 2 !== index % 2 ? "single" : "grouped";
    require(trial.pair === pair && trial.mode === mode && (!pending || trial.status === "planned"), "trial order");
    if (trial.status === "planned" || trial.status === "running") {
      pending = true;
      require(trial.failure === null && trial.report === null, "unresolved trial");
    } else if (trial.status === "failed") {
      require(FAILURE_CODES.some((code) => trial.failure === code) && trial.report === null, "failed trial");
    } else {
      require((trial.status === "completed" || trial.status === "refused") && trial.failure === null, "trial status");
      const reference = fields(trial.report, "report reference", "file", "sha256");
      require(reference.file === `trial-${String(pair).padStart(2, "0")}-${mode}.json` && digest(reference.sha256) &&
        !hashes.has(reference.sha256), "report reference");
      hashes.add(reference.sha256);
    }
  }
  return manifest as Manifest;
}

async function readEvidence(file: NamedFile, trial: Trial & { report: Reference }, workload: Workload): Promise<CapacityReport | undefined> {
  try {
    const content = await bytes(file, CAPACITY_REPORT_BYTES);
    const hash = Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", content)))
      .map((byte) => byte.toString(16).padStart(2, "0")).join("");
    if (hash !== trial.report.sha256) return;
    const report = parseCapacityReport(new TextDecoder("utf-8", { fatal: true }).decode(content));
    const profile = report.profile;
    const rate = report.pacing ? report.profile.arrivals_per_second : null;
    if (!report.checkpoint_profile || profile.rows !== workload.rows || profile.writers !== workload.writers ||
        profile.batches_per_writer !== workload.batches_per_writer || profile.changes_per_batch !== workload.changes_per_batch ||
        rate !== workload.arrivals_per_second || profile.group_commit !== (trial.mode === "grouped") ||
        (report.traffic.refused > 0) !== (trial.status === "refused")) return;
    return report;
  } catch {
    return;
  }
}

export async function readInterleavedTrials(files: NamedFile[]): Promise<InterleavedSeries> {
  if (files.length < 1 || files.length > 11) throw new Error("Select series.json and up to ten trial reports.");
  const selected = new Map(files.map((file) => [file.name, file]));
  if (selected.size !== files.length) throw new Error("Two selected files have the same filename.");
  const manifestFile = selected.get("series.json");
  if (!manifestFile) throw new Error("Select the series.json file created by the trial runner.");
  const manifest = parseManifest(await bytes(manifestFile, MANIFEST_BYTES));
  const expected = new Set(manifest.trials.flatMap((trial) => trial.report ? [trial.report.file] :
    trial.status === "running" ? [`trial-${String(trial.pair).padStart(2, "0")}-${trial.mode}.json`] : []));
  selected.delete("series.json");
  if ([...selected.keys()].some((name) => !expected.has(name))) throw new Error("The selection contains an unlisted report file.");
  const trials = await Promise.all(manifest.trials.map(async (trial): Promise<TrialFile> => {
    if (!trial.report) return { trial, availability: "recorded" };
    const file = selected.get(trial.report.file);
    if (!file) return { trial, availability: "missing" };
    const report = await readEvidence(file, trial, manifest.workload);
    return report ? { trial, availability: "verified", report } : { trial, availability: "mismatch" };
  }));
  return { manifest, trials };
}

export type TrialTargets = {
  p99Ms: number;
  acceptedPercentThousandths: number;
  restartReadyMs?: number;
};
type TargetReason = "unverified" | "no_accepted_latency" | "p99" | "acceptance" | "restart";

function thousandths(value: string): number {
  if (!/^[0-9]{1,9}(?:\.[0-9]{1,3})?$/.test(value)) {
    throw new Error("Use non-negative numbers with up to three decimal places.");
  }
  const [whole, fraction = ""] = value.split(".");
  return Number(whole) * 1_000 + Number(fraction.padEnd(3, "0"));
}

export function parseTrialTargets(p99Ms: string, acceptedPercent: string, restartReadyMs: string): TrialTargets | undefined {
  if (!p99Ms && !acceptedPercent && !restartReadyMs) return;
  if (!p99Ms || !acceptedPercent) throw new Error("Enter a maximum accepted p99 and a minimum accepted percentage.");
  const p99 = thousandths(p99Ms) / 1_000;
  const percentage = thousandths(acceptedPercent);
  if (percentage > 100_000) throw new Error("The minimum accepted percentage must be between 0 and 100.");
  return { p99Ms: p99, acceptedPercentThousandths: percentage,
    restartReadyMs: restartReadyMs ? thousandths(restartReadyMs) / 1_000 : undefined };
}

export function evaluateTrialTargets(entry: TrialFile, target: TrialTargets): { status: "pass" | "miss" | "incomplete"; reasons: TargetReason[] } {
  if (entry.availability !== "verified" || (entry.trial.status !== "completed" && entry.trial.status !== "refused")) {
    return { status: "incomplete", reasons: ["unverified"] };
  }
  const { traffic, milliseconds } = entry.report;
  if (traffic.accepted === 0 || !traffic.accepted_latency_ms) {
    return { status: "incomplete", reasons: ["no_accepted_latency"] };
  }
  const reasons: TargetReason[] = [];
  if (traffic.accepted_latency_ms.p99 > target.p99Ms) reasons.push("p99");
  // Percentage in thousandths and the bounded admission counts yield exact integer products.
  if (traffic.accepted * 100_000 < traffic.scheduled * target.acceptedPercentThousandths) reasons.push("acceptance");
  if (target.restartReadyMs !== undefined && milliseconds.restart_ready > target.restartReadyMs) reasons.push("restart");
  return { status: reasons.length ? "miss" : "pass", reasons };
}
