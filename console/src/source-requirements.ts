import { ApiFailure, validInt64 } from "./client.ts";
import type { SourceLineage, SourceProgressInventory, SourceRequirementsDocument, SourceSummary, ViewDependencies } from "./client.ts";
import { utcMicroseconds } from "./utc-time.ts";

const MAX_OFFSET = (1n << 64n) - 1n;
const MAX_POSITIONS = 32 * 32;
const MAX_CLOCKS = 32;
const MAX_REQUIREMENTS_BYTES = 256 * 1024;

export type OffsetTarget = { sourceId: string; partition: number; minimum: string };
type ClockTarget = { sourceId: string; minimum: string };
export type RequirementsDraft = { offsets: OffsetTarget[]; watermarks: ClockTarget[]; rolling?: ClockTarget[] };

export function validSourceOffset(value: string): boolean {
  return /^(0|[1-9][0-9]{0,19})$/.test(value) && BigInt(value) <= MAX_OFFSET;
}

function invalid(): never {
  throw new ApiFailure("SOURCE_REQUIREMENTS_INPUT");
}

function bindingKey(lineage: SourceLineage): string {
  switch (lineage.kind) {
    case "original": return "original";
    case "guarded": return "guarded:" + lineage.backup_index_sha256;
    case "released": return "released:" + lineage.authority_epoch;
  }
}

function sourceById(inventory: SourceProgressInventory, id: string): SourceSummary | undefined {
  return inventory.sources.find((source) => source.source_id === id);
}

export function makeSourceRequirements(inventory: SourceProgressInventory, draft: RequirementsDraft): SourceRequirementsDocument {
  const rolling = draft.rolling ?? [];
  if ((!draft.offsets.length && !draft.watermarks.length && !rolling.length) ||
      draft.offsets.length > MAX_POSITIONS || draft.watermarks.length > MAX_CLOCKS ||
      rolling.length > MAX_CLOCKS) return invalid();
  const offsets = new Set<string>();
  const positions = draft.offsets.map((target) => {
    const source = sourceById(inventory, target.sourceId);
    const key = target.sourceId + ":" + target.partition;
    if (!source || source.partitions[target.partition]?.partition !== target.partition ||
        !validSourceOffset(target.minimum) || offsets.has(key)) return invalid();
    offsets.add(key);
    return { source_id: source.source_id, epoch: source.epoch, partition: target.partition, min_offset: target.minimum };
  });
  const common = { instance_id: inventory.instance_id, lineage: inventory.lineage, positions };
  function clocks(targets: ClockTarget[], rollingOnly = false) {
    const sources = new Set<string>();
    return targets.map((target) => {
      const source = sourceById(inventory, target.sourceId);
      const micros = utcMicroseconds(target.minimum);
      if (!source || micros === undefined || sources.has(target.sourceId)) return invalid();
      if (rollingOnly && (source.retention !== "keep_rows" ||
          !inventory.rolling_clocks?.some((clock) => clock.source_id === source.source_id))) return invalid();
      sources.add(target.sourceId);
      return { source_id: source.source_id, epoch: source.epoch,
        minimum: { type: "timestamp_utc" as const, value: micros } };
    });
  }
  const watermarks = clocks(draft.watermarks).map(({ minimum, ...source }) => ({
    ...source, min_watermark: minimum,
  }));
  if (rolling.length) {
    const rolling_clocks = clocks(rolling, true).map(({ minimum, ...source }) => ({
      ...source, min_rolling_time: minimum,
    }));
    return { format_version: "3", ...common, rolling_clocks, ...(watermarks.length && { watermarks }) };
  }
  return watermarks.length ? { format_version: "2", ...common, watermarks } : { format_version: "1", ...common };
}

function hasFields(value: unknown, keys: string[]): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every((key) => Object.hasOwn(value, key));
}

export async function readSourceRequirementsFile(file: Pick<File, "size" | "arrayBuffer">): Promise<unknown> {
  if (file.size > MAX_REQUIREMENTS_BYTES) return invalid();
  try {
    const bytes = await file.arrayBuffer();
    if (bytes.byteLength > MAX_REQUIREMENTS_BYTES) return invalid();
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    const value: unknown = JSON.parse(text);

    // Count keys in the original text to detect properties that JSON.parse collapses.
    // The only unquoted numeric fields in the file are partition numbers.
    let lexicalKeys = 0;
    for (const token of text.matchAll(/"(?:[^"\\]|\\.)*"[ \t\r\n]*(:)?|(-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)/gs)) {
      if (token[1]) lexicalKeys++;
      if (token[2] !== undefined && !/^(0|[1-9][0-9]?)$/.test(token[2])) return invalid();
    }
    let parsedKeys = 0;
    const pending = [value];
    while (pending.length) {
      const item = pending.pop();
      if (Array.isArray(item)) {
        for (const element of item) pending.push(element);
      } else if (item !== null && typeof item === "object") {
        const fields = Object.values(item);
        parsedKeys += fields.length;
        for (const field of fields) pending.push(field);
      }
    }
    if (lexicalKeys !== parsedKeys) return invalid();
    return value;
  } catch {
    return invalid();
  }
}

export function draftFromSourceRequirements(inventory: SourceProgressInventory, value: unknown): RequirementsDraft {
  const common = ["format_version", "instance_id", "lineage", "positions"];
  if (value === null || typeof value !== "object" || Array.isArray(value)) return invalid();
  const document = value as Record<string, unknown>;
  const version = document.format_version;
  const hasRolling = version === "3";
  const hasWatermarks = version === "2" || (hasRolling && Object.hasOwn(document, "watermarks"));
  if (version !== "1" && version !== "2" && !hasRolling) return invalid();
  const keys = [...common, ...(hasWatermarks ? ["watermarks"] : []), ...(hasRolling ? ["rolling_clocks"] : [])];
  const validClocks = (list: unknown) => Array.isArray(list) && list.length > 0 && list.length <= MAX_CLOCKS;
  if (!hasFields(document, keys) || !Array.isArray(document.positions) || document.positions.length > MAX_POSITIONS ||
      (hasWatermarks && !validClocks(document.watermarks)) ||
      (hasRolling && !validClocks(document.rolling_clocks))) return invalid();

  const moved = (): never => { throw new ApiFailure("SOURCE_REQUIREMENTS_BINDING_CHANGED"); };
  const lineage = document.lineage;
  if (!hasFields(lineage, Object.keys(inventory.lineage)) || document.instance_id !== inventory.instance_id ||
      Object.entries(inventory.lineage).some(([key, expected]) => lineage[key] !== expected)) {
    return moved();
  }
  const bound = (id: unknown, epoch: unknown): SourceSummary => {
    if (typeof id !== "string" || typeof epoch !== "string") return invalid();
    const source = sourceById(inventory, id);
    return source?.epoch === epoch ? source : moved();
  };
  const offsets = document.positions.map((raw) => {
    if (!hasFields(raw, ["source_id", "epoch", "partition", "min_offset"]) ||
        typeof raw.partition !== "number" || !Number.isInteger(raw.partition) || raw.partition < 0 || raw.partition > 31 ||
        typeof raw.min_offset !== "string") return invalid();
    const source = bound(raw.source_id, raw.epoch);
    if (source.partitions[raw.partition]?.partition !== raw.partition) return moved();
    return { sourceId: source.source_id, partition: raw.partition, minimum: raw.min_offset };
  });
  const clocks = (list: unknown, minimum: "min_watermark" | "min_rolling_time") => Array.isArray(list) ? list.map((raw) => {
    if (!hasFields(raw, ["source_id", "epoch", minimum])) return invalid();
    const time = raw[minimum];
    if (!hasFields(time, ["type", "value"]) || time.type !== "timestamp_utc" || !validInt64(time.value)) return invalid();
    return { sourceId: bound(raw.source_id, raw.epoch).source_id, minimum: time.value };
  }) : [];
  const watermarks = clocks(document.watermarks, "min_watermark");
  const draft = { offsets, watermarks, ...(hasRolling && { rolling: clocks(document.rolling_clocks, "min_rolling_time") }) };
  makeSourceRequirements(inventory, draft);
  return draft;
}

export function requirementsBindingMatches(
  original: SourceProgressInventory, current: SourceProgressInventory, draft: RequirementsDraft,
): boolean {
  if (original.instance_id !== current.instance_id || original.run_id !== current.run_id ||
      BigInt(original.published_commit) > BigInt(current.published_commit) ||
      bindingKey(original.lineage) !== bindingKey(current.lineage)) return false;

  function boundSource(id: string): SourceSummary | undefined {
    const prior = sourceById(original, id);
    const latest = sourceById(current, id);
    if (prior && latest && prior.table_id === latest.table_id && prior.epoch === latest.epoch &&
        prior.partitions.length === latest.partitions.length) return latest;
  }
  return draft.offsets.every((target) => boundSource(target.sourceId)?.partitions[target.partition]?.partition === target.partition) &&
    draft.watermarks.every((target) => boundSource(target.sourceId) !== undefined) &&
    (draft.rolling ?? []).every((target) => boundSource(target.sourceId)?.retention === "keep_rows" &&
      current.rolling_clocks?.some((clock) => clock.source_id === target.sourceId));
}

export function reportRequirementCoverage(dependencies: ViewDependencies, inventory: SourceProgressInventory, draft: RequirementsDraft) {
  if (dependencies.instance_id !== inventory.instance_id || dependencies.run_id !== inventory.run_id ||
      dependencies.published_commit !== inventory.published_commit) throw new ApiFailure("SOURCE_REQUIREMENTS_STALE");
  const related = new Set<string>();
  const inputs = dependencies.tables.map((table) => {
    const owner = inventory.sources.find((source) => source.table_id === table.table_id);
    if (!table.source) {
      if (owner) throw new ApiFailure("PROTOCOL_ERROR");
      return { tableId: table.table_id, name: table.name, sourceId: undefined, selectedOffsets: [] as number[],
        uncoveredPartitions: [] as number[], watermark: false, rolling: false };
    }
    if (!owner || owner.source_id !== table.source.source_id || owner.mode !== table.source.mode ||
        owner.schema_version !== table.schema_version || owner.partitions.length !== table.source.partitions) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    related.add(owner.source_id);
    const partitionNumbers = owner.partitions.map(({ partition }) => partition);
    const selectedOffsets = partitionNumbers.filter((partition) => draft.offsets.some((target) =>
      target.sourceId === owner.source_id && target.partition === partition && validSourceOffset(target.minimum)));
    const uncoveredPartitions = partitionNumbers.filter((partition) => !selectedOffsets.includes(partition));
    const watermark = draft.watermarks.some((target) => target.sourceId === owner.source_id && utcMicroseconds(target.minimum) !== undefined);
    const rolling = !!inventory.rolling_clocks?.some((clock) => clock.source_id === owner.source_id) &&
      (draft.rolling ?? []).some((target) => target.sourceId === owner.source_id && utcMicroseconds(target.minimum) !== undefined);
    return { tableId: table.table_id, name: table.name, sourceId: owner.source_id,
      selectedOffsets, uncoveredPartitions, watermark, rolling };
  });
  const unrelatedSources = [...new Set([...draft.offsets, ...draft.watermarks, ...(draft.rolling ?? [])].map((target) => target.sourceId))]
    .filter((id) => !related.has(id)).sort();
  return { inputs, unrelatedSources };
}
