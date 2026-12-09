import { ApiFailure, validInt64 } from "./client.ts";
import type { SourceLineage, SourceProgressInventory, SourceRequirementsDocument, SourceSummary } from "./client.ts";

const MAX_OFFSET = (1n << 64n) - 1n;
const MAX_POSITIONS = 32 * 32;
const MAX_WATERMARKS = 32;
const MAX_REQUIREMENTS_BYTES = 256 * 1024;

export type OffsetTarget = { sourceId: string; partition: number; minimum: string };
export type WatermarkTarget = { sourceId: string; minimum: string };
export type RequirementsDraft = { offsets: OffsetTarget[]; watermarks: WatermarkTarget[] };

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
  if ((!draft.offsets.length && !draft.watermarks.length) ||
      draft.offsets.length > MAX_POSITIONS || draft.watermarks.length > MAX_WATERMARKS) return invalid();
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
  if (!draft.watermarks.length) return { format_version: "1", ...common };

  const sources = new Set<string>();
  const watermarks = draft.watermarks.map((target) => {
    const source = sourceById(inventory, target.sourceId);
    if (!source || !validInt64(target.minimum) || sources.has(target.sourceId)) return invalid();
    sources.add(target.sourceId);
    return { source_id: source.source_id, epoch: source.epoch,
      min_watermark: { type: "timestamp_utc" as const, value: target.minimum } };
  });
  return { format_version: "2", ...common, watermarks };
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
  const v2 = hasFields(value, [...common, "watermarks"]) && value.format_version === "2";
  if (!hasFields(value, v2 ? [...common, "watermarks"] : common) ||
      (!v2 && value.format_version !== "1") || !Array.isArray(value.positions) ||
      value.positions.length > MAX_POSITIONS || (v2 && (!Array.isArray(value.watermarks) ||
        !value.watermarks.length || value.watermarks.length > MAX_WATERMARKS))) return invalid();

  const moved = (): never => { throw new ApiFailure("SOURCE_REQUIREMENTS_BINDING_CHANGED"); };
  const lineage = value.lineage;
  if (!hasFields(lineage, Object.keys(inventory.lineage)) || value.instance_id !== inventory.instance_id ||
      Object.entries(inventory.lineage).some(([key, expected]) => lineage[key] !== expected)) {
    return moved();
  }
  const bound = (id: unknown, epoch: unknown): SourceSummary => {
    if (typeof id !== "string" || typeof epoch !== "string") return invalid();
    const source = sourceById(inventory, id);
    return source?.epoch === epoch ? source : moved();
  };
  const offsets = value.positions.map((raw) => {
    if (!hasFields(raw, ["source_id", "epoch", "partition", "min_offset"]) ||
        typeof raw.partition !== "number" || !Number.isInteger(raw.partition) || raw.partition < 0 || raw.partition > 31 ||
        typeof raw.min_offset !== "string") return invalid();
    const source = bound(raw.source_id, raw.epoch);
    if (source.partitions[raw.partition]?.partition !== raw.partition) return moved();
    return { sourceId: source.source_id, partition: raw.partition, minimum: raw.min_offset };
  });
  const rawWatermarks = Array.isArray(value.watermarks) ? value.watermarks : [];
  const watermarks = rawWatermarks.map((raw) => {
    if (!hasFields(raw, ["source_id", "epoch", "min_watermark"]) ||
        !hasFields(raw.min_watermark, ["type", "value"]) || raw.min_watermark.type !== "timestamp_utc" ||
        !validInt64(raw.min_watermark.value)) return invalid();
    const source = bound(raw.source_id, raw.epoch);
    return { sourceId: source.source_id, minimum: raw.min_watermark.value };
  });
  const draft = { offsets, watermarks };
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
    draft.watermarks.every((target) => boundSource(target.sourceId) !== undefined);
}
