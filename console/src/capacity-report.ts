import { parseCheckpointProfile } from "./checkpoint-profile.ts";
import type { CheckpointProfile } from "./checkpoint-profile.ts";
import { WRITER_WAIT_BOUNDS } from "./writer-wait.ts";

export const CAPACITY_REPORT_BYTES = 65_536;
const FORMAT_V1 = "rowvane-capacity-rehearsal-v1";
const FORMAT_V2 = "rowvane-capacity-rehearsal-v2";
const FORMAT_V3 = "rowvane-capacity-rehearsal-v3";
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
} & ({ format: typeof FORMAT_V1; checkpoint_profile?: never; pacing?: never } |
     { format: typeof FORMAT_V2; checkpoint_profile: CheckpointProfile; pacing?: never } |
     { format: typeof FORMAT_V3; checkpoint_profile: CheckpointProfile;
       profile: { arrivals_per_second: number }; cuts: { paced_end: string }; verified: { recovery_probe_replayed: true };
       pacing: {
         missed_windows: number; unattempted_after_refusal: number;
         max_offer_lateness_ns: number | null; checkpoint_call_lateness_ns: number;
         writer_pressure: { admitted: number; refused_full: number; waits: { upper_micros: number | null; count: number }[];
           wal_data_syncs_by_width: number[] };
       } });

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

function checkPacing(value: unknown, profile: { rate: number; writers: number; batches: number; grouped: boolean },
  traffic: Pick<CapacityReport["traffic"], "scheduled" | "offered" | "accepted" | "unattempted" | "refused">, checkpointMs: number, trafficMs: number) {
  const pacing = object(value, "pacing fields", "missed_windows", "unattempted_after_refusal", "max_offer_lateness_ns",
    "checkpoint_call_lateness_ns", "writer_pressure");
  const window = Math.ceil(profile.writers * 1e9 / profile.rate);
  require(count(pacing.missed_windows, 0, traffic.unattempted) &&
    count(pacing.unattempted_after_refusal, 0, traffic.refused * (profile.batches - 1)) &&
    pacing.missed_windows + pacing.unattempted_after_refusal === traffic.unattempted &&
    (traffic.offered === 0 ? pacing.max_offer_lateness_ns === null : count(pacing.max_offer_lateness_ns, 0, window - 1)) &&
    count(pacing.checkpoint_call_lateness_ns, 0, (trafficMs + 0.0005) * 1e6), "paced arrival windows");
  const midpointNs = Math.floor(Math.floor(traffic.scheduled / 2) * 1e9 / profile.rate);
  require(50 + (midpointNs + pacing.checkpoint_call_lateness_ns) / 1e6 + checkpointMs <= trafficMs + 0.001,
    "paced checkpoint timing");
  if (traffic.refused < profile.writers) {
    const lastRequiredWindowNs = Math.floor((traffic.scheduled - traffic.refused - 1) * 1e9 / profile.rate);
    require(50 + lastRequiredWindowNs / 1e6 <= trafficMs + 0.0005, "paced schedule timing");
  }
  const pressure = object(pacing.writer_pressure, "writer pressure fields", "admitted", "refused_full", "waits", "wal_data_syncs_by_width");
  require(count(pressure.admitted, traffic.accepted, traffic.offered) &&
    count(pressure.refused_full, 0, traffic.offered - pressure.admitted), "writer pressure counts");
  const widths = pressure.wal_data_syncs_by_width;
  require(Array.isArray(widths) && widths.length === 16 && widths.every((value, index) =>
    count(value, 0, index < (profile.grouped ? profile.writers : 1) ? traffic.accepted : 0)) &&
    widths.reduce((sum, occurrences, index) => sum + (index + 1) * occurrences, 0) === traffic.accepted, "synchronized frame counts");
  const waits = pressure.waits;
  require(Array.isArray(waits) && waits.length === WRITER_WAIT_BOUNDS.length, "writer wait bucket count");
  let sampled = 0;
  for (const [index, item] of waits.entries()) {
    const bucket = object(item, "writer wait bucket", "upper_micros", "count");
    require(bucket.upper_micros === WRITER_WAIT_BOUNDS[index] && count(bucket.count, 0, pressure.admitted), "writer wait bucket");
    sampled += bucket.count;
  }
  require(sampled === pressure.admitted, "writer wait totals");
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
  const format = typeof parsed === "object" && parsed !== null && "format" in parsed ? parsed.format : undefined;
  const paced = format === FORMAT_V3;
  const profiled = format === FORMAT_V2 || paced;
  const report = object(parsed, "report fields", "format", "platform", "profile", "traffic", "cuts", "verified",
    "milliseconds", "native_child_peak_rss_bytes", "storage", ...(profiled ? ["checkpoint_profile"] : []), ...(paced ? ["pacing"] : []));
  require(profiled || report.format === FORMAT_V1, "format");
  const platform = object(report.platform, "platform fields", "system", "architecture");
  require((platform.system === "Darwin" || platform.system === "Linux") &&
    typeof platform.architecture === "string" && /^[a-zA-Z0-9_+-]{1,32}$/.test(platform.architecture), "platform");
  const profile = object(report.profile, "workload fields", "rows", "writers", "batches_per_writer", "changes_per_batch", "group_commit",
    ...(paced ? ["arrivals_per_second"] : []));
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

  const cuts = object(report.cuts, "commit cut fields", "pinned", "checkpoint", "final", "recovered", ...(paced ? ["paced_end"] : []));
  const pinned = cut(cuts.pinned);
  const checkpoint = cut(cuts.checkpoint);
  const final = cut(cuts.final);
  const pacedEnd = paced ? cut(cuts.paced_end) : final;
  require(pinned <= checkpoint && checkpoint <= pacedEnd && final - pacedEnd === (paced ? 1n : 0n) && pacedEnd - pinned === BigInt(traffic.accepted) &&
    cut(cuts.recovered) === final, "commit accounting");
  if (profiled) {
    const measured = parseCheckpointProfile(report.checkpoint_profile);
    // The client duration is rounded to the nearest microsecond by the rehearsal.
    require(measured && measured.trigger === "manual" && measured.cut === cuts.checkpoint &&
      Number(measured.elapsed_nanos) / 1e6 <= times.checkpoint + 0.0005, "writer checkpoint profile");
  }

  const verified = object(report.verified, "recovery fields", "seed_groups", "final_groups", "recovered_receipts", "old_lease_retired",
    "post_checkpoint_commits", "replayed_frames", ...(paced ? ["recovery_probe_replayed"] : []));
  const suffix = Number(final - checkpoint);
  require(verified.old_lease_retired === true && verified.post_checkpoint_commits === suffix && verified.replayed_frames === suffix,
    "checkpoint and replay accounting");
  if (paced) {
    const rate = profile.arrivals_per_second;
    require(count(rate, 1, 2_000) && scheduled <= rate * 60, "paced arrival rate");
    require(verified.recovery_probe_replayed === true && count(verified.recovered_receipts,
      Math.ceil(traffic.accepted / profile.batches_per_writer), Math.min(profile.writers, traffic.accepted)), "paced recovered receipts");
    checkPacing(report.pacing, { rate, writers: profile.writers, batches: profile.batches_per_writer, grouped: profile.group_commit },
      { scheduled, offered: traffic.offered, accepted: traffic.accepted, refused: traffic.refused, unattempted: traffic.unattempted },
      times.checkpoint, times.traffic_with_reader_and_checkpoint);
  } else {
    const completedWriters = profile.writers - traffic.refused;
    const refusedWriterBatches = traffic.accepted - completedWriters * profile.batches_per_writer;
    const batchesBeforeRefusal = profile.batches_per_writer - 1;
    require(suffix >= completedWriters, "checkpoint and replay accounting");
    require(count(refusedWriterBatches, 0, traffic.refused * batchesBeforeRefusal) && count(verified.recovered_receipts,
      completedWriters + Math.ceil(refusedWriterBatches / batchesBeforeRefusal),
      completedWriters + Math.min(refusedWriterBatches, traffic.refused)), "recovered receipts");
    const beforeCheckpoint = Number(checkpoint - pinned);
    require(beforeCheckpoint >= verified.recovered_receipts &&
      (profile.batches_per_writer !== 2 || beforeCheckpoint === verified.recovered_receipts), "opening writer batches");
  }
  const maxGroups = Math.min(profile.rows, FIXTURE_BUCKETS);
  const touched = traffic.accepted > 0 ? profile.writers * profile.changes_per_batch : Number(paced);
  const untouchedGroups = Math.min(profile.rows - touched, FIXTURE_BUCKETS);
  require(verified.seed_groups === maxGroups && count(verified.final_groups, untouchedGroups, maxGroups), "fixture group counts");

  const storage = object(report.storage, "storage fields", "pinned_active_wal_bytes", "final_active_wal_bytes", "engine_bytes");
  require(count(storage.pinned_active_wal_bytes) && count(storage.final_active_wal_bytes) &&
    count(storage.engine_bytes, storage.final_active_wal_bytes) && count(report.native_child_peak_rss_bytes), "byte counts");
  return report as CapacityReport;
}

export function capacityComparison(first: CapacityReport, second: CapacityReport): Comparison {
  if (first.traffic.refused || second.traffic.refused) return "incomplete";
  return capacityMismatch(first, second) ?? (first.profile.group_commit === second.profile.group_commit ? "same_mode" : "comparable");
}

export function capacityMismatch(first: CapacityReport, second: CapacityReport): "workload" | "platform" | undefined {
  const a = first.profile;
  const b = second.profile;
  if (a.rows !== b.rows || a.writers !== b.writers || a.batches_per_writer !== b.batches_per_writer ||
    a.changes_per_batch !== b.changes_per_batch ||
    (first.pacing ? first.profile.arrivals_per_second : undefined) !== (second.pacing ? second.profile.arrivals_per_second : undefined)) return "workload";
  if (first.platform.system !== second.platform.system || first.platform.architecture !== second.platform.architecture) return "platform";
}
