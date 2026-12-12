import { ApiFailure, sourceReadinessContinues } from "./client.ts";
import type { SourceReadinessDetails, SourceReadiness } from "./client.ts";

type Movement = "first_observation" | "new_value" | "unchanged" | "advanced";
type Observation = {
  source_id: string;
  table_id: string;
  observed: string | null;
  minimum: string;
  movement: Movement;
  change: string | null;
};
export type Diagnosis = {
  status: SourceReadiness["status"];
  commit: string;
  previous_commit: string | null;
  offsets: (Observation & { partition: number; ended: boolean })[];
  watermarks: (Observation & { partition: number; ended: boolean })[];
  rolling: Observation[];
};

const sourceKey = ({ source_id, table_id, epoch }: { source_id: string; table_id: string; epoch: string }) =>
  `${source_id}:${table_id}:${epoch}`;

function signature(report: SourceReadiness): string {
  return JSON.stringify([
    report.instance_id, report.run_id, report.lineage, report.requirements_version,
    report.positions.map((item) => `${sourceKey(item)}:${item.partition}:${item.min_offset}`).sort(),
    report.watermarks?.map((item) => `${sourceKey(item)}:${item.min_watermark.value}`).sort(),
    report.rolling_clocks?.map((item) => `${sourceKey(item)}:${item.min_rolling_time.value}`).sort(),
  ]);
}

function difference(previous: string | null | undefined, observed: string | null): Pick<Observation, "movement" | "change"> {
  if (previous === undefined) return { movement: "first_observation", change: null };
  if (previous === observed) return { movement: "unchanged", change: observed === null ? null : "0" };
  if (previous === null) return { movement: "new_value", change: null };
  if (observed === null || BigInt(observed) < BigInt(previous)) throw new ApiFailure("SOURCE_DIAGNOSIS_MISMATCH");
  return { movement: "advanced", change: String(BigInt(observed) - BigInt(previous)) };
}

export function diagnoseReadiness(current: SourceReadinessDetails, baseline?: SourceReadinessDetails): Diagnosis {
  const { report, partition_details } = current;
  const prior = baseline && signature(report) === signature(baseline.report) ? baseline : undefined;
  if (prior && !sourceReadinessContinues(prior.report, report)) throw new ApiFailure("SOURCE_DIAGNOSIS_MISMATCH");
  const earlierOffsets = new Map(prior?.report.positions.map((item) => [`${sourceKey(item)}:${item.partition}`, item.high_water]));
  if (prior) {
    // Each committed batch advances one partition by one offset.
    const advances = report.positions.reduce((count, item) =>
      count + BigInt(item.high_water) - BigInt(earlierOffsets.get(`${sourceKey(item)}:${item.partition}`)!), 0n);
    if (advances > BigInt(report.published_commit) - BigInt(prior.report.published_commit)) {
      throw new ApiFailure("SOURCE_DIAGNOSIS_MISMATCH");
    }
  }
  const earlierRolling = new Map(prior?.report.rolling_clocks?.map((item) => [sourceKey(item), item.observed_clock?.time.value ?? null]));
  const earlierDetails = new Map(prior?.partition_details.map((item) => [sourceKey(item), item.partitions]));
  const details = new Map(partition_details.map((item) => [sourceKey(item), item]));
  const offsets = report.positions.filter((item) => item.state !== "reached").map((item) => ({
    source_id: item.source_id, table_id: item.table_id, partition: item.partition, ended: item.partition_ended,
    minimum: item.min_offset, observed: item.high_water,
    ...difference(earlierOffsets.get(`${sourceKey(item)}:${item.partition}`), item.high_water),
  }));
  const rolling = (report.rolling_clocks ?? []).filter((item) => item.state !== "reached").map((item) => {
    const observed = item.observed_clock?.time.value ?? null;
    return { source_id: item.source_id, table_id: item.table_id, minimum: item.min_rolling_time.value,
      observed, ...difference(earlierRolling.get(sourceKey(item)), observed) };
  });
  const watermarks: Diagnosis["watermarks"] = [];
  for (const requirement of report.watermarks ?? []) {
    const key = sourceKey(requirement);
    const source = details.get(key);
    const earlier = earlierDetails.get(key);
    if (!source || (prior && earlier?.length !== source.partitions.length)) throw new ApiFailure("SOURCE_DIAGNOSIS_MISMATCH");
    for (const partition of source.partitions) {
      const previous = earlier?.[partition.partition];
      const observed = partition.watermark?.value ?? null;
      const movement = difference(previous ? previous.watermark?.value ?? null : undefined, observed);
      if (earlier && (!previous || (previous.ended && (!partition.ended || movement.movement !== "unchanged")) ||
          (prior?.report.published_commit === report.published_commit &&
            (previous.ended !== partition.ended || movement.movement !== "unchanged")))) {
        throw new ApiFailure("SOURCE_DIAGNOSIS_MISMATCH");
      }
      const minimum = requirement.min_watermark.value;
      if (requirement.state !== "reached" && (!partition.ended || requirement.source_complete) &&
          (observed === null || BigInt(observed) < BigInt(minimum))) {
        watermarks.push({ source_id: requirement.source_id, table_id: requirement.table_id,
          partition: partition.partition, ended: partition.ended, minimum, observed, ...movement });
      }
    }
  }
  return { status: report.status, commit: report.published_commit, previous_commit: prior?.report.published_commit ?? null,
    offsets, watermarks, rolling };
}
