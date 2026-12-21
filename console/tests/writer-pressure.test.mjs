import test from "node:test";
import assert from "node:assert/strict";
import { WRITER_WAIT_BOUNDS, compareWriterPressure, writerWaitP95 } from "../src/writer-wait.ts";

const session = { instance_id: "a", run_id: "b", published_commit: "17" };
const large = 9007199254740993n;

function observation({ admitted, refused, waiting, peak = 4n, fast, slow = 0n, max = "100", single = 0n, grouped = 0n }) {
  return {
    ...session,
    direct_queue: {
      admitted: admitted.toString(), refused_full: refused.toString(), waiting: waiting.toString(),
      peak_waiting: peak.toString(), max_wait_micros: max,
      waits: WRITER_WAIT_BOUNDS.map((upper_micros, index) => ({
        upper_micros, count: (index === 0 ? fast : index === 6 ? slow : 0n).toString(),
      })),
    },
    wal_data_syncs_by_width: [single.toString(), grouped.toString(), ...Array(14).fill("0")],
  };
}

const baseline = observation({ admitted: large, refused: large, waiting: 3n, fast: large - 3n, single: large });
const latest = observation({ admitted: large + 2n, refused: large + 4n, waiting: 1n,
  fast: large - 3n, slow: 4n, max: "9000", single: large + 1n, grouped: 2n });

test("a writer-pressure interval accounts for queued attempts that start at the same commit", () => {
  const interval = compareWriterPressure(baseline, latest);
  assert.deepEqual({ ...interval, waits: interval.waits.map(({ count }) => count) }, {
    from_commit: "17", to_commit: "17", admitted: "2", refused_full: "4", waiting_before: "3", waiting_after: "1", started: "4",
    waits: WRITER_WAIT_BOUNDS.map((_, index) => index === 6 ? "4" : "0"),
    wal_data_syncs_by_width: ["1", "2", ...Array(14).fill("0")],
  });
  assert.equal(writerWaitP95(interval.waits), 10_000);
  assert.equal(writerWaitP95(compareWriterPressure(baseline, baseline).waits), undefined);
});

test("interval totals retain exact large differences, and invalid continuity is rejected", () => {
  const zero = observation({ admitted: 0n, refused: 0n, waiting: 0n, peak: 0n, fast: 0n, max: null });
  const interval = compareWriterPressure(zero, latest);
  assert.equal(interval.admitted, (large + 2n).toString());
  assert.equal(interval.started, (large + 1n).toString());
  for (const bad of [
    { ...latest, instance_id: "different" }, { ...latest, run_id: "new" }, { ...latest, published_commit: "16" },
    { ...latest, direct_queue: { ...latest.direct_queue, refused_full: "0" } },
    { ...latest, direct_queue: { ...latest.direct_queue, peak_waiting: "3" } },
    { ...latest, direct_queue: { ...latest.direct_queue, max_wait_micros: null } },
    { ...latest, direct_queue: { ...latest.direct_queue, waits: latest.direct_queue.waits.map((entry, index) =>
      index === 0 ? { ...entry, count: (large - 4n).toString() } : entry) } },
    { ...latest, direct_queue: { ...latest.direct_queue, waiting: "2" } },
    { ...latest, wal_data_syncs_by_width: ["0", ...latest.wal_data_syncs_by_width.slice(1)] },
    { ...latest, wal_data_syncs_by_width: latest.wal_data_syncs_by_width.slice(1) },
  ]) assert.throws(() => compareWriterPressure(baseline, bad));
});
