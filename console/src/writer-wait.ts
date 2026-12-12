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
