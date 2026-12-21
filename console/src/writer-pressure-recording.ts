import { checkWriterPressure, validId } from "./client.ts";
import type { WriterPressure, WriterQueue } from "./client.ts";
import { WRITER_WAIT_BOUNDS, writerWaitP95 } from "./writer-wait.ts";

const MAX_FRAMES = 3_600;
const MAX_FRAME_BYTES = 8_192;
const MAX_BYTES = MAX_FRAMES * MAX_FRAME_BYTES;
const MAX_U64 = (1n << 64n) - 1n;
const QUEUE_FIELDS = ["admitted", "refused_full", "waiting", "peak_waiting", "max_wait_micros", "waits"];
const INTERVAL_FIELDS = ["admitted", "refused_full", "started", "waiting_before", "waiting_after", "waits", "p95_bucket"];

type Bucket = WriterQueue["waits"][number];
type QueueInterval = {
  admitted: string; refused_full: string; started: string; waiting_before: string; waiting_after: string;
  waits: Bucket[]; p95: number | null | undefined;
};
type RecordedInterval = {
  fromCommit: string; toCommit: string; elapsedMillis: string;
  direct: QueueInterval; sources?: QueueInterval; widths: string[];
};
type QueueSummary = {
  admitted: string; refused: string; started: string; waitingBefore: string; waitingAfter: string;
  p95: number | null | undefined; worstRefusals: number | undefined; worstWait: number | undefined;
};
type RunRecording = {
  runId: string; fromCommit: string; toCommit: string; elapsedMillis: string;
  direct: QueueSummary; sources?: QueueSummary; intervals: RecordedInterval[];
};
export type WriterPressureRecording = { frameCount: number; instanceId: string; runs: RunRecording[] };

function invalid(): never {
  throw new Error("The writer pressure recording is incomplete or inconsistent.");
}

function fields(value: unknown, expected: string[]): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value) ||
      Object.keys(value).length !== expected.length || !expected.every((name) => Object.hasOwn(value, name))) invalid();
  return value as Record<string, unknown>;
}

function counter(value: unknown, limit = MAX_U64): string {
  if (typeof value !== "string" || value.length > 21 || /^(0|[1-9][0-9]*)$/.exec(value)?.[0] !== value || BigInt(value) > limit) invalid();
  return value;
}

function memberCount(text: string) {
  let count = 0, quoted = false;
  for (let index = 0; index < text.length; index++) {
    if (quoted && text[index] === "\\") index++;
    else if (text[index] === '"') quoted = !quoted;
    else if (!quoted && text[index] === ":") count++;
    else if (!quoted && (text[index] === "-" || /[0-9]/.test(text[index]!))) {
      const start = index;
      while (index + 1 < text.length && /[0-9eE+.-]/.test(text[index + 1]!)) index++;
      // Only integer bucket boundaries are JSON numbers. Reject rounded decimal/exponent aliases.
      if (!/^(0|[1-9][0-9]*)$/.test(text.slice(start, index + 1))) invalid();
    }
  }
  return count;
}

function parseFrame(bytes: Uint8Array) {
  if (!bytes.length || bytes.length > MAX_FRAME_BYTES) invalid();
  try {
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    const value = JSON.parse(text);
    // Every allowed shape is checked below. Extra member separators catch duplicate keys before JSON.parse collapses them.
    if (memberCount(text) !== memberCount(JSON.stringify(value))) invalid();
    return value;
  } catch {
    return invalid();
  }
}

function buckets(value: unknown): Bucket[] {
  if (!Array.isArray(value) || value.length !== WRITER_WAIT_BOUNDS.length) invalid();
  return value.map((entry, index) => {
    const bucket = fields(entry, ["upper_micros", "count"]);
    const upper_micros = WRITER_WAIT_BOUNDS[index]!;
    if (bucket.upper_micros !== upper_micros) invalid();
    return { upper_micros, count: counter(bucket.count) };
  });
}

function observation(value: unknown): WriterPressure {
  const includeSources = !!value && typeof value === "object" && Object.hasOwn(value, "source_queue");
  const raw = fields(value, ["instance_id", "run_id", "published_commit", "direct_queue", "wal_data_syncs_by_width",
    ...(includeSources ? ["source_queue"] : [])]);
  buckets(fields(raw.direct_queue, QUEUE_FIELDS).waits);
  if (includeSources) buckets(fields(raw.source_queue, [...QUEUE_FIELDS, "attempted", "began"]).waits);
  try {
    return checkWriterPressure(raw, undefined, includeSources);
  } catch {
    return invalid();
  }
}

function queueInterval(value: unknown, sources = false): QueueInterval {
  const raw = fields(value, [...INTERVAL_FIELDS, ...(sources ? ["attempted"] : [])]);
  const admitted = counter(raw.admitted), refused_full = counter(raw.refused_full), started = counter(raw.started);
  const waiting_before = counter(raw.waiting_before), waiting_after = counter(raw.waiting_after);
  const waits = buckets(raw.waits);
  if (waits.reduce((sum, bucket) => sum + BigInt(bucket.count), 0n) !== BigInt(started) ||
      BigInt(started) + BigInt(waiting_after) !== BigInt(admitted) + BigInt(waiting_before)) invalid();
  if (sources && BigInt(counter(raw.attempted, MAX_U64 * 2n)) !== BigInt(admitted) + BigInt(refused_full)) invalid();
  const p95 = writerWaitP95(waits);
  if (p95 === undefined) {
    if (raw.p95_bucket !== null) invalid();
  } else {
    const reported = fields(raw.p95_bucket, ["upper_micros", "count"]);
    if (reported.upper_micros !== p95 || reported.count !== waits.find((bucket) => bucket.upper_micros === p95)?.count) invalid();
  }
  return { admitted, refused_full, started, waiting_before, waiting_after, waits, p95 };
}

function interval(value: unknown, start: WriterPressure, fromCommit: string): RecordedInterval {
  const includeSources = Boolean(start.source_queue);
  const raw = fields(value, ["kind", "instance_id", "run_id", "from_commit", "to_commit", "elapsed_millis", "direct_queue",
    "wal_data_syncs_by_width", ...(includeSources ? ["source_queue"] : [])]);
  const toCommit = counter(raw.to_commit), elapsedMillis = counter(raw.elapsed_millis);
  if (raw.instance_id !== start.instance_id || raw.run_id !== start.run_id || raw.from_commit !== fromCommit ||
      BigInt(toCommit) < BigInt(fromCommit) || elapsedMillis === "0") invalid();
  const widths = raw.wal_data_syncs_by_width;
  if (!Array.isArray(widths) || widths.length !== 16) invalid();
  return { fromCommit, toCommit, elapsedMillis, direct: queueInterval(raw.direct_queue),
    ...(includeSources ? { sources: queueInterval(raw.source_queue, true) } : {}), widths: widths.map((value) => counter(value)) };
}

function summarize(baseline: WriterQueue, intervals: QueueInterval[]): QueueSummary {
  let admitted = 0n, refused = 0n, started = 0n, waiting = baseline.waiting;
  const totals = WRITER_WAIT_BOUNDS.map(() => 0n);
  let worstRefusals: number | undefined, worstWait: number | undefined;
  let highestRefusals = 0n, highestWait = -1;
  intervals.forEach((entry, index) => {
    if (entry.waiting_before !== waiting) invalid();
    waiting = entry.waiting_after;
    admitted += BigInt(entry.admitted);
    refused += BigInt(entry.refused_full);
    started += BigInt(entry.started);
    if (admitted + BigInt(baseline.admitted) > MAX_U64 || refused + BigInt(baseline.refused_full) > MAX_U64) invalid();
    entry.waits.forEach((bucket, position) => { totals[position]! += BigInt(bucket.count); });
    const rank = entry.p95 === undefined ? -1 : WRITER_WAIT_BOUNDS.indexOf(entry.p95);
    if (rank > highestWait) { highestWait = rank; worstWait = index; }
    if (BigInt(entry.refused_full) > highestRefusals) { highestRefusals = BigInt(entry.refused_full); worstRefusals = index; }
  });
  const p95 = writerWaitP95(WRITER_WAIT_BOUNDS.map((upper_micros, index) => ({ upper_micros, count: totals[index]!.toString() })));
  return { admitted: admitted.toString(), refused: refused.toString(), started: started.toString(),
    waitingBefore: baseline.waiting, waitingAfter: waiting, p95, worstRefusals, worstWait };
}

function finishRun(baseline: WriterPressure, intervals: RecordedInterval[]): RunRecording {
  const widths = baseline.wal_data_syncs_by_width.map(BigInt);
  for (const frame of intervals) frame.widths.forEach((count, index) => {
    widths[index]! += BigInt(count);
    if (widths[index]! > MAX_U64) invalid();
  });
  return { runId: baseline.run_id, fromCommit: baseline.published_commit,
    toCommit: intervals.at(-1)?.toCommit ?? baseline.published_commit,
    elapsedMillis: intervals.reduce((sum, frame) => sum + BigInt(frame.elapsedMillis), 0n).toString(),
    direct: summarize(baseline.direct_queue, intervals.map((value) => value.direct)),
    ...(baseline.source_queue ? { sources: summarize(baseline.source_queue, intervals.map((value) => value.sources!)) } : {}), intervals };
}

export function parseWriterPressureRecording(bytes: Uint8Array): WriterPressureRecording {
  if (!bytes.length || bytes.length > MAX_BYTES || bytes.at(-1) !== 10) invalid();
  let frameCount = 0, baseline: WriterPressure | undefined;
  const runs: RunRecording[] = [];
  const seenRuns = new Set<string>();
  let intervals: RecordedInterval[] = [];
  for (let start = 0; start < bytes.length;) {
    if (++frameCount > MAX_FRAMES) invalid();
    const end = bytes.indexOf(10, start);
    const frame = parseFrame(bytes.subarray(start, end));
    start = end + 1;
    if (!baseline) {
      const first = fields(frame, ["kind", "observation"]);
      if (first.kind !== "baseline") invalid();
      baseline = observation(first.observation);
      seenRuns.add(baseline.run_id);
      continue;
    }
    const previousCommit = intervals.at(-1)?.toCommit ?? baseline.published_commit;
    if (frame?.kind === "interval") {
      intervals.push(interval(frame, baseline, previousCommit));
    } else if (frame?.kind === "reset") {
      const reset = fields(frame, ["kind", "previous_run_id", "observation"]);
      const next = observation(reset.observation);
      if (reset.previous_run_id !== baseline.run_id || next.instance_id !== baseline.instance_id ||
          seenRuns.has(next.run_id) || BigInt(next.published_commit) < BigInt(previousCommit) ||
          Boolean(next.source_queue) !== Boolean(baseline.source_queue)) invalid();
      runs.push(finishRun(baseline, intervals));
      seenRuns.add(next.run_id);
      baseline = next;
      intervals = [];
    } else invalid();
  }
  if (!baseline || !validId(baseline.instance_id)) invalid();
  runs.push(finishRun(baseline, intervals));
  return { frameCount, instanceId: baseline.instance_id, runs };
}

export async function readWriterPressureRecording(file: Blob, signal?: AbortSignal) {
  signal?.throwIfAborted();
  if (file.size > MAX_BYTES) invalid();
  const bytes = new Uint8Array(await file.arrayBuffer());
  signal?.throwIfAborted();
  return parseWriterPressureRecording(bytes);
}
