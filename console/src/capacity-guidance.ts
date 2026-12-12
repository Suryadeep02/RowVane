import { capacityComparison } from "./capacity-report.ts";
import type { CapacityReport } from "./capacity-report.ts";

const millis = (value: string | null | undefined) => value == null ? null : Number(value) / 1e6;

export function buildCapacityGuidance(first: CapacityReport, second?: CapacityReport) {
  if (second && capacityComparison(first, second) !== "comparable") {
    throw new Error("Choose two completed runs with the same workload and platform and different sync modes.");
  }
  const { rows, writers, batches_per_writer, changes_per_batch } = first.profile;
  return {
    format: "rowvane-capacity-guidance-v1",
    workload: { rows, writers, batches_per_writer, changes_per_batch },
    runs: (second ? [first, second] : [first]).map((report) => ({
      group_commit: report.profile.group_commit,
      accepted: report.traffic.accepted,
      refused: report.traffic.refused,
      unattempted: report.traffic.unattempted,
      accepted_p99_ms: report.traffic.accepted_latency_ms?.p99 ?? null,
      checkpoint_command_ms: report.milliseconds.checkpoint,
      writer_checkpoint_ms: millis(report.checkpoint_profile?.elapsed_nanos),
      candidate_write_ms: millis(report.checkpoint_profile?.phases.candidate?.write_nanos),
      restart_ready_ms: report.milliseconds.restart_ready,
      replayed_frames: report.verified.replayed_frames,
    })),
  };
}
