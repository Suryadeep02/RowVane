import { ApiFailure } from "./client.ts";
import type { Cell, Cut, LocalClient, SnapshotPage } from "./client.ts";
import { collectSnapshotRows } from "./snapshot-export.ts";
import { cellSortKey, compareCellKeys, compareTuple } from "./cell-order.ts";

const MAX_COMPARE_ROWS = 1_000n;
const MAX_COMPARE_BYTES = 4 * 1024 * 1024;
const LEASE_RELEASE_TIMEOUT = 5_000;

type BagChange = { values: Cell[]; before: string; after: string };

export type KeyedChange = {
  op: "added" | "removed" | "updated";
  key: Cell;
  before: Cell[] | null;
  after: Cell[] | null;
};

export type ComparisonRows =
  | { primaryKey?: undefined; rows: BagChange[] }
  | { primaryKey: string; rows: KeyedChange[] };

export type SnapshotComparison = ComparisonRows & {
  beforeCommit: string;
  afterCommit: string;
  generation: string;
  requiresPlaintextDownloadConsent: boolean;
  columns: SnapshotPage["columns"];
};

export function comparisonKey(columns: SnapshotPage["columns"]): string | undefined {
  const first = columns[0];
  if (first && !first.nullable && (first.data_type === "int64" || first.data_type === "text")) return first.name;
}

export async function comparePinnedSnapshot(
  client: Pick<LocalClient, "openSnapshot" | "snapshotExportStream" | "releaseSnapshot">,
  pinned: SnapshotPage, currentCut: Cut, confirmPlaintext: () => boolean, signal?: AbortSignal,
  primaryKey?: string,
): Promise<SnapshotComparison | undefined> {
  if (pinned.instance_id !== currentCut.instance_id || pinned.run_id !== currentCut.run_id) {
    throw new ApiFailure("COMPARE_INCOMPATIBLE");
  }
  if (primaryKey !== undefined && comparisonKey(pinned.columns) !== primaryKey) {
    throw new ApiFailure("COMPARE_KEY_SCHEMA");
  }
  if (BigInt(pinned.total_rows) > MAX_COMPARE_ROWS) throw new ApiFailure("COMPARE_LIMIT");
  signal?.throwIfAborted();
  // Let an admitted open return its handle for cleanup even if the view unmounts.
  const current = await client.openSnapshot(pinned.view_id, currentCut, 1);
  if (current.handle === pinned.handle) throw new ApiFailure("PROTOCOL_ERROR");
  let plaintextConfirmed = false;
  async function read(page: SnapshotPage) {
    try {
      const stream = await client.snapshotExportStream(page, signal, plaintextConfirmed).catch((error: unknown) => {
        if (!(error instanceof ApiFailure) || error.code !== "PLAINTEXT_EXPORT_CONFIRMATION") throw error;
        signal?.throwIfAborted();
        if (plaintextConfirmed) throw error;
        if (!confirmPlaintext()) return;
        plaintextConfirmed = true;
        return client.snapshotExportStream(page, signal, true);
      });
      if (stream) return await collectSnapshotRows(stream, page, MAX_COMPARE_BYTES);
    } catch (error) {
      if (error instanceof ApiFailure && error.code === "EXPORT_LIMIT") throw new ApiFailure("COMPARE_LIMIT");
      if (page === pinned && error instanceof ApiFailure && error.code === "SNAPSHOT_EXPIRED") {
        throw new ApiFailure("PINNED_SNAPSHOT_EXPIRED");
      }
      throw error;
    }
  }

  try {
    signal?.throwIfAborted();
    if (current.instance_id !== pinned.instance_id || current.run_id !== pinned.run_id || current.view_id !== pinned.view_id ||
        current.generation !== pinned.generation || BigInt(current.published_commit) < BigInt(pinned.published_commit) ||
        current.columns.length !== pinned.columns.length || current.columns.some((column, index) => {
          const prior = pinned.columns[index]!;
          return column.name !== prior.name || column.data_type !== prior.data_type || column.nullable !== prior.nullable;
        })) throw new ApiFailure("COMPARE_INCOMPATIBLE");
    if (BigInt(current.total_rows) > MAX_COMPARE_ROWS) throw new ApiFailure("COMPARE_LIMIT");
    const before = await read(pinned);
    if (!before) return;
    const after = await read(current);
    if (!after) return;
    signal?.throwIfAborted();
    const changes: ComparisonRows = primaryKey === undefined
      ? { rows: changedRows(before, after) }
      : { primaryKey, rows: keyedChanges(before, after) };
    if (changes.rows.length && pinned.published_commit === current.published_commit) {
      throw new ApiFailure("COMPARE_CUT_MISMATCH");
    }
    return {
      beforeCommit: pinned.published_commit, afterCommit: current.published_commit,
      generation: pinned.generation, requiresPlaintextDownloadConsent: plaintextConfirmed,
      columns: pinned.columns, ...changes,
    };
  } finally {
    await client.releaseSnapshot(current, AbortSignal.timeout(LEASE_RELEASE_TIMEOUT)).catch(() => {});
  }
}

function changedRows(before: SnapshotPage["rows"], after: SnapshotPage["rows"]): BagChange[] {
  const changes: BagChange[] = [];
  const encoder = new TextEncoder();
  let left = 0;
  let right = 0;
  while (left < before.length || right < after.length) {
    const prior = before[left];
    const current = after[right];
    const order = prior && current ? compareTuple(prior.values, current.values, encoder) : prior ? -1 : 1;
    const oldCount = order <= 0 ? before[left++]!.multiplicity : "0";
    const newCount = order >= 0 ? after[right++]!.multiplicity : "0";
    if (oldCount !== newCount) changes.push({ values: (order <= 0 ? prior : current)!.values, before: oldCount, after: newCount });
  }
  return changes;
}

function keyedChanges(before: SnapshotPage["rows"], after: SnapshotPage["rows"]): KeyedChange[] {
  // The verified tuple order places every occurrence of a key next to its neighbors.
  for (const rows of [before, after]) {
    if (rows.some((row, index) => row.multiplicity !== "1" ||
        (index > 0 && row.values[0]!.value === rows[index - 1]!.values[0]!.value))) {
      throw new ApiFailure("COMPARE_KEY_ROWS");
    }
  }
  const changes: KeyedChange[] = [];
  const encoder = new TextEncoder();
  let left = 0;
  let right = 0;
  while (left < before.length || right < after.length) {
    const prior = before[left]?.values;
    const current = after[right]?.values;
    if (!current || (prior && compareCellKeys(cellSortKey(prior[0]!, encoder), cellSortKey(current[0]!, encoder)) < 0)) {
      changes.push({ op: "removed", key: prior![0]!, before: prior!, after: null });
      left++;
    } else if (!prior || prior[0]!.value !== current[0]!.value) {
      changes.push({ op: "added", key: current[0]!, before: null, after: current });
      right++;
    } else {
      if (compareTuple(prior, current, encoder) !== 0) {
        changes.push({ op: "updated", key: current[0]!, before: prior, after: current });
      }
      left++;
      right++;
    }
  }
  return changes;
}
