import type { Cell } from "./client.ts";

export function CellValue({ cell }: { cell: Cell }) {
  if (cell.value === null) return <span className="null">NULL</span>;
  if (cell.type === "text") return <span className="text-cell">{JSON.stringify(cell.value)}</span>;
  return <span className={cell.type === "bool" ? undefined : "numeric"}>{String(cell.value)}</span>;
}
