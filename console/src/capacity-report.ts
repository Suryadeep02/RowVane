import { parseCheckpointProfile } from "./checkpoint-profile.ts";
import type { CheckpointProfile } from "./checkpoint-profile.ts";

export const CAPACITY_REPORT_BYTES = 65_536;
const FORMAT_V1 = "rowvane-capacity-rehearsal-v1";
const FORMAT_V2 = "rowvane-capacity-rehearsal-v2";
const MAX_U64 = (1n << 64n) - 1n;
const FIXTURE_BUCKETS = 137;

export type CapacityReport = {
  platform: { system: "Darwin" | "Linux"; architecture: string };
  profile: { rows: number; writers: number; batches_per_writer: number; changes_per_batch: number; group_commit: boolean };
  traffic: {
    scheduled: number; offered: number; accepted: number; refused: number; unattempted: number;
    refusals: { http_status: number; code: string }[];
    accepted_latency_ms: { p50: number; p95: number; p99: number } | null;
  };
  cuts: { pinned: string; checkpoint: string; final: string; recovered: string };
  verified: { seed_groups: number; final_groups: number; recovered_receipts: number; old_lease_retired: true;
    post_checkpoint_commits: number; replayed_frames: number };
  milliseconds: { seed: number; traffic_with_reader_and_checkpoint: number; checkpoint: number; restart_ready: number };
  native_child_peak_rss_bytes: number;
  storage: { pinned_active_wal_bytes: number; final_active_wal_bytes: number; engine_bytes: number };
} & ({ format: typeof FORMAT_V1; checkpoint_profile?: never } |
     { format: typeof FORMAT_V2; checkpoint_profile: CheckpointProfile });

type Comparison = "comparable" | "incomplete" | "workload" | "platform" | "same_mode";

function require(condition: unknown, field: string): asserts condition {
  if (!condition) throw new Error(`The capacity rehearsal report has invalid ${field}.`);
}

function object(value: unknown, field: string, ...keys: string[]): Record<string, unknown> {
  require(typeof value === "object" && value !== null && !Array.isArray(value), field);
  require(Object.keys(value).length === keys.length && keys.every((key) => Object.hasOwn(value, key)), field);
  return value as Record<string, unknown>;
}

function count(value: unknown, min = 0, max = Number.MAX_SAFE_INTEGER): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= min && value <= max;
}

function duration(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0;
}

function cut(value: unknown): bigint {
  require(typeof value === "string" && /^(0|[1-9][0-9]{0,19})$/.test(value), "commit cuts");
  const commit = BigInt(value);
  require(commit <= MAX_U64, "commit cuts");
  return commit;
}

function checkSize(size: number) {
  if (size > CAPACITY_REPORT_BYTES) throw new Error("The capacity rehearsal report exceeds 64 KiB.");
}

export async function readCapacityReport(file: Pick<File, "size" | "arrayBuffer">): Promise<CapacityReport> {
  checkSize(file.size);
  const bytes = await file.arrayBuffer();
  checkSize(bytes.byteLength);
  let text: string;
  try {
    text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    throw new Error("The capacity rehearsal report must use UTF-8.");
  }
  return parseCapacityReport(text);
}

export function parseCapacityReport(text: string): CapacityReport {
  checkSize(text.length);
  checkSize(new TextEncoder().encode(text).byteLength);
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("The capacity rehearsal report is not valid JSON.");
  }
  const profiled = typeof parsed === "object" && parsed !== null && "format" in parsed && parsed.format === FORMAT_V2;
  const report = object(parsed, "report fields", "format", "platform", "profile", "traffic", "cuts", "verified",
    "milliseconds", "native_child_peak_rss_bytes", "storage", ...(profiled ? ["checkpoint_profile"] : []));
  require(profiled || report.format === FORMAT_V1, "format");
  const platform = object(report.platform, "platform fields", "system", "architecture");
  require((platform.system === "Darwin" || platform.system === "Linux") &&
    typeof platform.architecture === "string" && /^[a-zA-Z0-9_+-]{1,32}$/.test(platform.architecture), "platform");
  const profile = object(report.profile, "workload fields", "rows", "writers", "batches_per_writer", "changes_per_batch", "group_commit");
  require(count(profile.writers, 1, 8) && count(profile.batches_per_writer, 2, 128) && count(profile.changes_per_batch, 1, 64) &&
    count(profile.rows, profile.writers * profile.changes_per_batch, 100_000) && typeof profile.group_commit === "boolean", "workload");

  const times = object(report.milliseconds, "timing fields", "seed", "traffic_with_reader_and_checkpoint", "checkpoint", "restart_ready");
  require(duration(times.seed) && duration(times.traffic_with_reader_and_checkpoint) && duration(times.checkpoint) &&
    duration(times.restart_ready) && times.checkpoint <= times.traffic_with_reader_and_checkpoint, "timings");
  const traffic = object(report.traffic, "traffic fields", "scheduled", "offered", "accepted", "refused", "unattempted", "refusals",
    "accepted_latency_ms");
  const scheduled = profile.writers * profile.batches_per_writer;
  require(traffic.scheduled === scheduled && count(traffic.accepted, 0, scheduled) && count(traffic.refused, 0, profile.writers) &&
    traffic.offered === traffic.accepted + traffic.refused && traffic.offered <= scheduled &&
    traffic.unattempted === scheduled - traffic.offered, "admission counts");
  require(Array.isArray(traffic.refusals) && traffic.refusals.length === traffic.refused, "refusal records");
  for (const item of traffic.refusals) {
    const refusal = object(item, "refusal fields", "http_status", "code");
    require(count(refusal.http_status, 100, 599) && refusal.http_status !== 200 && typeof refusal.code === "string" &&
      /^[A-Z][A-Z0-9_]{0,63}$/.test(refusal.code) && !["UNKNOWN_ERROR", "OUTCOME_UNKNOWN"].includes(refusal.code), "refusal record");
  }
  if (traffic.accepted === 0) {
    require(traffic.accepted_latency_ms === null, "accepted latency");
  } else {
    const latency = object(traffic.accepted_latency_ms, "accepted latency fields", "p50", "p95", "p99");
    require(duration(latency.p50) && duration(latency.p95) && duration(latency.p99) && latency.p50 <= latency.p95 &&
      latency.p95 <= latency.p99 && latency.p99 <= times.traffic_with_reader_and_checkpoint, "accepted latency");
  }

  const cuts = object(report.cuts, "commit cut fields", "pinned", "checkpoint", "final", "recovered");
  const pinned = cut(cuts.pinned);
  const checkpoint = cut(cuts.checkpoint);
  const final = cut(cuts.final);
  require(pinned <= checkpoint && checkpoint <= final && final - pinned === BigInt(traffic.accepted) &&
    cut(cuts.recovered) === final, "commit accounting");
  if (profiled) {
    const measured = parseCheckpointProfile(report.checkpoint_profile);
    // The client duration is rounded to the nearest microsecond by the rehearsal.
    require(measured && measured.trigger === "manual" && measured.cut === cuts.checkpoint &&
      Number(measured.elapsed_nanos) / 1e6 <= times.checkpoint + 0.0005, "writer checkpoint profile");
  }

  const verified = object(report.verified, "recovery fields", "seed_groups", "final_groups", "recovered_receipts", "old_lease_retired",
    "post_checkpoint_commits", "replayed_frames");
  const suffix = Number(final - checkpoint);
  const completedWriters = profile.writers - traffic.refused;
  require(verified.old_lease_retired === true && verified.post_checkpoint_commits === suffix && verified.replayed_frames === suffix &&
    suffix >= completedWriters, "checkpoint and replay accounting");
  const refusedWriterBatches = traffic.accepted - completedWriters * profile.batches_per_writer;
  const batchesBeforeRefusal = profile.batches_per_writer - 1;
  require(count(refusedWriterBatches, 0, traffic.refused * batchesBeforeRefusal) && count(verified.recovered_receipts,
    completedWriters + Math.ceil(refusedWriterBatches / batchesBeforeRefusal),
    completedWriters + Math.min(refusedWriterBatches, traffic.refused)), "recovered receipts");
  const beforeCheckpoint = Number(checkpoint - pinned);
  require(beforeCheckpoint >= verified.recovered_receipts &&
    (profile.batches_per_writer !== 2 || beforeCheckpoint === verified.recovered_receipts), "opening writer batches");
  const maxGroups = Math.min(profile.rows, FIXTURE_BUCKETS);
  const untouchedGroups = traffic.accepted === 0 ? maxGroups :
    Math.min(profile.rows - profile.writers * profile.changes_per_batch, FIXTURE_BUCKETS);
  require(verified.seed_groups === maxGroups && count(verified.final_groups, untouchedGroups, maxGroups), "fixture group counts");

  const storage = object(report.storage, "storage fields", "pinned_active_wal_bytes", "final_active_wal_bytes", "engine_bytes");
  require(count(storage.pinned_active_wal_bytes) && count(storage.final_active_wal_bytes) &&
    count(storage.engine_bytes, storage.final_active_wal_bytes) && count(report.native_child_peak_rss_bytes), "byte counts");
  return report as CapacityReport;
}

export function capacityComparison(first: CapacityReport, second: CapacityReport): Comparison {
  const a = first.profile;
  const b = second.profile;
  if (first.traffic.refused || second.traffic.refused) return "incomplete";
  if (a.rows !== b.rows || a.writers !== b.writers || a.batches_per_writer !== b.batches_per_writer ||
    a.changes_per_batch !== b.changes_per_batch) return "workload";
  if (first.platform.system !== second.platform.system || first.platform.architecture !== second.platform.architecture) return "platform";
  return a.group_commit === b.group_commit ? "same_mode" : "comparable";
}
