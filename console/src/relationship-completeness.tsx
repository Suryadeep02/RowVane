import { useEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { CatalogTable, Cut, LocalClient, Relationship, RelationshipColumn, RelationshipCompleteness } from "./client.ts";

const empty: RelationshipColumn = { table_id: "", column_id: "" };

function Columns({ role, tables, value, onChange }: {
  role: "Fact" | "Dimension";
  tables: CatalogTable[];
  value: RelationshipColumn;
  onChange: (selection: RelationshipColumn) => void;
}) {
  const definition = tables.find((table) => table.catalog_id === value.table_id)?.definition;
  const tableId = `relationship-${role.toLowerCase()}-table`;
  const columnId = `relationship-${role.toLowerCase()}-column`;
  return (
    <fieldset>
      <legend>{role}</legend>
      <label htmlFor={tableId}>{role} table</label>
      <select id={tableId} value={value.table_id}
        onChange={(event) => onChange({ table_id: event.target.value, column_id: "" })}>
        <option value="">Select a table</option>
        {tables.map((table) => <option key={table.catalog_id} value={table.catalog_id}>{table.definition.name}</option>)}
      </select>
      <label htmlFor={columnId}>{role} key</label>
      <select id={columnId} value={value.column_id} disabled={!definition}
        onChange={(event) => onChange({ ...value, column_id: event.target.value })}>
        <option value="">Select a column</option>
        {definition?.columns.map((column) => <option key={column.column_id} value={column.column_id}>
          {column.name} ({column.type.toUpperCase()})
        </option>)}
      </select>
    </fieldset>
  );
}

export function RelationshipPanel({ client, cut, tables, traceUncertain }: {
  client: LocalClient; cut: Cut; tables: CatalogTable[]; traceUncertain: boolean;
}) {
  const [relationship, setRelationship] = useState<Relationship>({ fact: empty, dimension: empty });
  const [result, setResult] = useState<RelationshipCompleteness>();
  const [problem, setProblem] = useState("");
  const [pending, setPending] = useState(false);
  const active = useRef<AbortController | undefined>(undefined);
  useEffect(() => () => active.current?.abort(), []);

  function change(side: keyof Relationship, selection: RelationshipColumn) {
    active.current?.abort();
    active.current = undefined;
    setPending(false);
    setResult(undefined);
    setProblem("");
    const other = side === "fact" ? "dimension" : "fact";
    setRelationship((prior) => ({
      ...prior,
      [side]: selection,
      [other]: prior[other].table_id === selection.table_id ? empty : prior[other],
    }));
  }

  const { fact, dimension } = relationship;
  const selectedType = ({ table_id, column_id }: RelationshipColumn) =>
    tables.find((table) => table.catalog_id === table_id)?.definition.columns.find((column) => column.column_id === column_id)?.type;
  const factType = selectedType(fact);
  const dimensionType = selectedType(dimension);
  const compatible = factType !== undefined && factType === dimensionType;
  async function check() {
    if (active.current || !compatible) return;
    const controller = new AbortController();
    active.current = controller;
    setPending(true);
    setProblem("");
    try {
      const checked = await client.relationshipCompleteness(relationship, cut, controller.signal);
      if (active.current === controller) {
        if (checked.key_type !== factType) throw new ApiFailure("PROTOCOL_ERROR");
        setResult(checked);
      }
    } catch (error) {
      if (active.current === controller) {
        setResult(undefined);
        setProblem(error instanceof ApiFailure && error.code === "COMPLETENESS_LIMIT"
          ? "This relationship exceeds the check’s scan limit."
          : "Could not check this relationship.");
      }
    } finally {
      if (active.current === controller) {
        active.current = undefined;
        setPending(false);
      }
    }
  }

  return (
    <section className="panel editor relationship-panel" aria-labelledby="completeness-title">
      <h2 id="completeness-title">Relationship completeness</h2>
      <div className="editable-grid relationship-picker">
        <Columns role="Fact" value={fact} tables={tables.filter((table) => table.catalog_id !== dimension.table_id)}
          onChange={(value) => change("fact", value)} />
        <Columns role="Dimension" value={dimension} tables={tables.filter((table) => table.catalog_id !== fact.table_id)}
          onChange={(value) => change("dimension", value)} />
      </div>
      {factType && dimensionType && !compatible && <p>Choose keys with the same type.</p>}
      <button type="button" disabled={!compatible || pending} onClick={() => void check()}>
        {pending ? "Checking…" : "Check relationship"}
      </button>
      {problem && <p role="alert">{problem}</p>}
      {result && (
        <>
          <p role="status">Commit {result.published_commit}
            {BigInt(cut.published_commit) > BigInt(result.published_commit) ? " · A newer commit is available."
              : traceUncertain ? " · Current commit unconfirmed." : ""}
          </p>
          <dl>
            <dt>Total facts</dt><dd>{result.total_facts}</dd>
            <dt>Matched facts</dt><dd>{result.matched_facts}</dd>
            <dt>Unmatched facts</dt><dd>{result.unmatched_facts}</dd>
          </dl>
          {result.missing_keys.length > 0 && (
            <>
              <h3>Sample missing keys</h3>
              <ul>{result.missing_keys.map((cell) => <li key={JSON.stringify(cell)}>
                <code tabIndex={typeof cell.value === "string" && cell.value.length > 256 ? 0 : undefined}>
                  {cell.value === null ? "NULL" : cell.type === "text" ? JSON.stringify(cell.value) : String(cell.value)}
                </code>
              </li>)}</ul>
            </>
          )}
        </>
      )}
    </section>
  );
}
