import { capacityMismatch, readCapacityReport } from "./capacity-report.ts";
import type { CapacityReport } from "./capacity-report.ts";

type ReadableFile = Pick<File, "size" | "arrayBuffer">;
type Series = [CapacityReport, CapacityReport, ...CapacityReport[]];
type Range = { n: number; min: number; median: number; max: number };
type SeriesMismatch = "format" | "workload" | "platform";

export type TrialSummary = {
  n: number;
  admission: { accepted: number; offered: number; scheduled: number; refused: number; missed: number | null };
  p99: Range | null;
  checkpoint: Range | null;
  writerCheckpoint: Range | null;
  restart: Range | null;
  producerSyncs: { frames: number; syncs: number; framesPerSync: number | null } | null;
};

export const trialMismatchMessages: Record<SeriesMismatch, string> = {
  format: "Choose reports with the same report format.",
  workload: "Choose reports with the same workload and arrival schedule.",
  platform: "Choose reports with the same recorded operating system and architecture.",
};

function comparableRun(first: CapacityReport, second: CapacityReport): SeriesMismatch | undefined {
  if (first.format !== second.format) return "format";
  return capacityMismatch(first, second);
}

function sortedFields(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortedFields);
  if (value === null || typeof value !== "object") return value;
  return Object.fromEntries(Object.entries(value).sort(([left], [right]) => left.localeCompare(right))
    .map(([key, child]) => [key, sortedFields(child)]));
}

export async function readTrialSeries(files: ReadableFile[], grouped: boolean): Promise<Series> {
  if (files.length < 2 || files.length > 5) throw new Error("Select two to five reports for this sync mode.");
  const reports = await Promise.all(files.map(readCapacityReport));
  const [first, second, ...rest] = reports;
  // The selected file count is checked before reads begin.
  if (!first || !second) throw new Error("Select at least two reports for this sync mode.");
  for (const report of reports) {
    if (report.profile.group_commit !== grouped) {
      throw new Error(`Choose only ${grouped ? "group-sync" : "single-sync"} reports for this selection.`);
    }
    const mismatch = comparableRun(first, report);
    if (mismatch) throw new Error(trialMismatchMessages[mismatch]);
  }
  const identities = new Set(reports.map((report) => JSON.stringify(sortedFields(report))));
  if (identities.size !== reports.length) throw new Error("The selection contains duplicate report contents.");
  return [first, second, ...rest];
}

export function compareTrialSeries(left: Series, right: Series): SeriesMismatch | undefined {
  return comparableRun(left[0], right[0]);
}

function range(values: (number | undefined)[]): Range | null {
  const sorted = values.filter((value): value is number => value !== undefined).sort((left, right) => left - right);
  const min = sorted[0];
  const max = sorted.at(-1);
  if (min === undefined || max === undefined) return null;
  const n = sorted.length;
  const lower = sorted[Math.floor((n - 1) / 2)] ?? min;
  const upper = sorted[Math.floor(n / 2)] ?? max;
  return { n, min, median: lower + (upper - lower) / 2, max };
}

export function summarizeTrials(reports: Series): TrialSummary {
  const totals = { accepted: 0, offered: 0, scheduled: 0, refused: 0, missed: reports[0].pacing ? 0 : null };
  let frames = 0;
  let syncs = 0;
  for (const report of reports) {
    totals.accepted += report.traffic.accepted;
    totals.offered += report.traffic.offered;
    totals.scheduled += report.traffic.scheduled;
    totals.refused += report.traffic.refused;
    if (report.pacing && totals.missed !== null) {
      totals.missed += report.pacing.missed_windows;
      report.pacing.writer_pressure.wal_data_syncs_by_width.forEach((count, index) => {
        frames += count * (index + 1);
        syncs += count;
      });
    }
  }
  return {
    n: reports.length,
    admission: totals,
    p99: range(reports.map((report) => report.traffic.accepted_latency_ms?.p99)),
    checkpoint: range(reports.map((report) => report.milliseconds.checkpoint)),
    writerCheckpoint: range(reports.map((report) => report.checkpoint_profile ? Number(report.checkpoint_profile.elapsed_nanos) / 1e6 : undefined)),
    restart: range(reports.map((report) => report.milliseconds.restart_ready)),
    producerSyncs: totals.missed === null ? null : { frames, syncs, framesPerSync: syncs > 0 ? frames / syncs : null },
  };
}

export type CapacityTrialSeries = Series;
