import { useLayoutEffect, useRef, useState } from "react";
import { CellValue } from "./cell-value.tsx";
import { inspectSnapshotExtremes } from "./snapshot-export.ts";
import type { collectSnapshotExport } from "./snapshot-export.ts";

type VerifiedExport = Awaited<ReturnType<typeof collectSnapshotExport>>;
type ExtremeResult = Awaited<ReturnType<typeof inspectSnapshotExtremes>>;

export function SnapshotExtremes({ verified }: { verified: VerifiedExport }) {
  const [column, setColumn] = useState(0);
  const [direction, setDirection] = useState<"largest" | "smallest">("largest");
  const [result, setResult] = useState<{ verified: VerifiedExport; column: number; direction: "largest" | "smallest"; value: ExtremeResult }>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string>();
  const active = useRef<AbortController | undefined>(undefined);
  const selected = verified.columns[column];

  function clear() {
    active.current?.abort();
    active.current = undefined;
    setPending(false);
    setResult(undefined);
    setError(undefined);
  }

  useLayoutEffect(() => {
    clear();
    setColumn(0);
    setDirection("largest");
    return () => {
      active.current?.abort();
      active.current = undefined;
    };
  }, [verified]);

  async function inspect() {
    if (active.current || !selected) return;
    clear();
    const request = new AbortController();
    active.current = request;
    setPending(true);
    try {
      const value = await inspectSnapshotExtremes(verified, column, direction, request.signal);
      if (active.current === request && !request.signal.aborted) setResult({ verified, column, direction, value });
    } catch {
      if (active.current === request && !request.signal.aborted) setError("Could not inspect the prepared export.");
    } finally {
      if (active.current === request) {
        active.current = undefined;
        setPending(false);
      }
    }
  }

  const shown = result?.verified === verified && result.column === column && result.direction === direction ? result.value : undefined;
  return <details>
    <summary>Inspect highest or lowest rows</summary>
    <section className="editor" aria-label="Inspect prepared export">
      <p>Inspect up to 20 distinct rows from the verified export, ordered by the chosen column. Equal values keep their original tuple order. NULL values are skipped.</p>
      <div className="editor-actions">
        <label htmlFor="snapshot-extreme-column">Rank by column</label>
        <select id="snapshot-extreme-column" value={column} onChange={(event) => {
          clear();
          setColumn(Number(event.target.value));
        }}>
          {verified.columns.map((entry, index) => <option key={index} value={index}>{entry.name} ({entry.data_type})</option>)}
        </select>
        <label htmlFor="snapshot-extreme-order">Order</label>
        <select id="snapshot-extreme-order" value={direction} onChange={(event) => {
          clear();
          setDirection(event.target.value === "smallest" ? "smallest" : "largest");
        }}>
          <option value="largest">Largest values first</option>
          <option value="smallest">Smallest values first</option>
        </select>
        <button type="button" aria-disabled={pending || !selected} onClick={() => { void inspect(); }}>Inspect complete export</button>
      </div>
      {pending && <p role="status">Inspecting the complete prepared export…</p>}
      {error && <p role="alert">{error}</p>}
      {shown && <>
        <p role="status">Scanned {shown.scannedRows} distinct rows at commit {String(verified.manifest.published_commit)}, generation {String(verified.manifest.generation)}. Skipped {shown.nullRows} NULL {shown.nullRows === "1" ? "row" : "rows"} (multiplicity {shown.nullMultiplicity}).</p>
        {shown.rows.length > 0 ? <div className="table-scroll" tabIndex={0} role="region" aria-label="Ranked result rows">
          <table>
            <caption>{direction === "largest" ? "Highest" : "Lowest"} rows by {selected!.name}</caption>
            <thead><tr>{verified.columns.map((entry, index) => <th key={index} scope="col">{entry.name}<span>{entry.data_type}</span></th>)}
              <th scope="col">Multiplicity</th></tr></thead>
            <tbody>{shown.rows.map((row, index) => <tr key={index}>
              {row.values.map((cell, cellIndex) => <td key={cellIndex}><CellValue cell={cell} /></td>)}
              <td className="numeric">{row.multiplicity}</td>
            </tr>)}</tbody>
          </table>
        </div> : <p>No non-NULL rows in this column.</p>}
      </>}
    </section>
  </details>;
}
