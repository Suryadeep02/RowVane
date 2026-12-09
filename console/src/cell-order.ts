import type { Cell } from "./client.ts";

type CellSortKey = bigint | boolean | Uint8Array | null;

export function cellSortKey(cell: Cell, encoder: TextEncoder): CellSortKey {
  const value = cell.value;
  if (typeof value !== "string") return value;
  // Validated decimals in the same column use the same scale.
  return cell.type === "text" ? encoder.encode(value) : BigInt(value.replace(".", ""));
}

export function compareCellKeys(left: CellSortKey, right: CellSortKey): number {
  if (left === right) return 0;
  if (left === null) return -1;
  if (right === null) return 1;
  if (typeof left === "boolean") return left ? 1 : -1;
  if (typeof left === "bigint") return left < (right as bigint) ? -1 : 1;
  const bytes = right as Uint8Array;
  const limit = Math.min(left.length, bytes.length);
  for (let i = 0; i < limit; i++) {
    if (left[i] !== bytes[i]) return left[i]! - bytes[i]!;
  }
  return left.length - bytes.length;
}

export function compareTuple(left: Cell[], right: Cell[], encoder: TextEncoder): number {
  for (const [index, cell] of left.entries()) {
    const other = right[index]!;
    if (cell.value === other.value) continue;
    const order = compareCellKeys(cellSortKey(cell, encoder), cellSortKey(other, encoder));
    if (order) return order;
  }
  return 0;
}
