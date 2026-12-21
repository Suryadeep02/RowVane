import type { WriterPressure, WriterQueue } from "./client.ts";

export const WRITER_WAIT_BOUNDS = [100, 250, 500, 1_000, 2_000, 5_000, 10_000, 50_000, 100_000, 500_000, 2_000_000, null];

type Bucket = { upper_micros: number | null; count: number | string };

export function writerWaitP95(waits: Bucket[]): number | null | undefined {
  const samples = waits.reduce((sum, bucket) => sum + BigInt(bucket.count), 0n);
  if (samples === 0n) return;
  const target = (samples * 95n + 99n) / 100n;
  let cumulative = 0n;
  for (const bucket of waits) {
    cumulative += BigInt(bucket.count);
    if (cumulative >= target) return bucket.upper_micros;
  }
}

export function compareWriterPressure(before: WriterPressure, after: WriterPressure) {
  const invalid = () => new Error("Writer pressure observations do not form a continuous interval.");
  if (before.instance_id !== after.instance_id || before.run_id !== after.run_id ||
      BigInt(before.published_commit) > BigInt(after.published_commit) ||
      Boolean(before.source_queue) !== Boolean(after.source_queue) ||
      before.wal_data_syncs_by_width.length !== after.wal_data_syncs_by_width.length) throw invalid();

  function difference(start: string, end: string) {
    const delta = BigInt(end) - BigInt(start);
    if (delta < 0n) throw invalid();
    return delta.toString();
  }

  function queueInterval(previous: WriterQueue, current: WriterQueue) {
    if (BigInt(previous.peak_waiting) > BigInt(current.peak_waiting) ||
        (previous.max_wait_micros !== null && (current.max_wait_micros === null ||
          BigInt(previous.max_wait_micros) > BigInt(current.max_wait_micros))) ||
        previous.waits.length !== current.waits.length) throw invalid();
    const admitted = difference(previous.admitted, current.admitted);
    if (BigInt(current.peak_waiting) > BigInt(previous.peak_waiting) &&
        BigInt(current.peak_waiting) > BigInt(previous.waiting) + BigInt(admitted)) throw invalid();
    const waits = current.waits.map((bucket, index) => {
      const earlier = previous.waits[index];
      if (!earlier || earlier.upper_micros !== bucket.upper_micros) throw invalid();
      return { upper_micros: bucket.upper_micros, count: difference(earlier.count, bucket.count) };
    });
    if (current.max_wait_micros !== null && (previous.max_wait_micros === null ||
        BigInt(current.max_wait_micros) > BigInt(previous.max_wait_micros))) {
      const maximum = BigInt(current.max_wait_micros);
      const bucket = waits.find(({ upper_micros }) => upper_micros === null || maximum <= BigInt(upper_micros));
      if (!bucket || bucket.count === "0") throw invalid();
    }
    const started = waits.reduce((total, bucket) => total + BigInt(bucket.count), 0n);
    if (started !== BigInt(admitted) + BigInt(previous.waiting) - BigInt(current.waiting)) throw invalid();
    return { admitted, refused_full: difference(previous.refused_full, current.refused_full),
      waiting_before: previous.waiting, waiting_after: current.waiting, started: started.toString(), waits };
  }

  const direct = queueInterval(before.direct_queue, after.direct_queue);
  let sources;
  if (before.source_queue && after.source_queue) {
    for (const sample of [before.source_queue, after.source_queue]) {
      if (BigInt(sample.attempted) !== BigInt(sample.admitted) + BigInt(sample.refused_full) ||
          BigInt(sample.began) !== BigInt(sample.admitted) - BigInt(sample.waiting)) throw invalid();
    }
    const queue = queueInterval(before.source_queue, after.source_queue);
    const attempted = difference(before.source_queue.attempted, after.source_queue.attempted);
    if (BigInt(attempted) !== BigInt(queue.admitted) + BigInt(queue.refused_full) ||
        difference(before.source_queue.began, after.source_queue.began) !== queue.started) throw invalid();
    sources = { ...queue, attempted };
  }
  const widths = after.wal_data_syncs_by_width.map((count, index) => {
    const earlier = before.wal_data_syncs_by_width[index];
    if (earlier === undefined) throw invalid();
    return difference(earlier, count);
  });
  return {
    from_commit: before.published_commit, to_commit: after.published_commit,
    ...direct, wal_data_syncs_by_width: widths, ...(sources ? { source_queue: sources } : {}),
  };
}
