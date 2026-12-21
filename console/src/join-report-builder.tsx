import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { CatalogTable, Cut, InputColumn, LocalClient, Relationship, RelationshipFanout } from "./client.ts";
import { isReportMeasure, joinedFilterColumn, joinedReportSql } from "./report-query.ts";
import type { JoinedReportQuery, JoinField, ReportRelationship, ReportSide } from "./report-query.ts";
import { ReportFilters } from "./report-filters.tsx";
import type { DraftReportFilter } from "./report-filters.tsx";

const sides = ["left", "right"] as const;
const sideLabels = { left: "Left table", right: "Right table" };

function fieldValue(field: JoinField): string {
  return field.side + ":" + field.id;
}

function JoinSumCheck({ client, cut, relationship, keyType, join }: {
  client: LocalClient; cut: Cut; relationship: Relationship; keyType: InputColumn["type"]; join: ReportRelationship["join"];
}) {
  const [result, setResult] = useState<RelationshipFanout>();
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");
  const active = useRef<AbortController | undefined>(undefined);
  const latest = useRef(cut);
  latest.current = cut;
  useLayoutEffect(() => {
    setResult(undefined);
    setPending(false);
    setProblem("");
    return () => { active.current?.abort(); active.current = undefined; };
  }, [client]);
  useLayoutEffect(() => {
    setResult((previous) => previous && BigInt(previous.published_commit) >= BigInt(cut.published_commit) ? previous : undefined);
  }, [cut.published_commit]);

  async function check() {
    if (active.current) return;
    const controller = new AbortController();
    active.current = controller;
    setPending(true);
    setResult(undefined);
    setProblem("");
    try {
      const observed = await client.relationshipFanout(relationship, cut, controller.signal);
      if (active.current !== controller) return;
      if (observed.key_type !== keyType) throw new ApiFailure("PROTOCOL_ERROR");
      if (BigInt(observed.published_commit) < BigInt(latest.current.published_commit)) {
        setProblem("Data advanced while checking. Check the selected join again.");
        return;
      }
      setResult(observed);
    } catch (error) {
      if (active.current !== controller) return;
      setProblem(error instanceof ApiFailure && error.code === "COMPLETENESS_LIMIT"
        ? "This join exceeds the check’s scan limit." : "Could not check the selected join.");
    } finally {
      if (active.current === controller) {
        active.current = undefined;
        setPending(false);
      }
    }
  }

  const shown = result && BigInt(result.published_commit) >= BigInt(cut.published_commit) ? result : undefined;
  return <section className="joined-sum-check" aria-label="Joined total check">
    <button type="button" disabled={pending} onClick={() => void check()}>{pending ? "Checking join…" : "Check selected join"}</button>
    {problem && <p role="alert">{problem}</p>}
    {shown && <div role="status">
      <p>Checked at commit {shown.published_commit}, before filters.</p>
      {shown.multiply_matched_facts === "0" ? <p>No left rows have multiple matches.</p> :
        <p>{shown.multiply_matched_facts} left {shown.multiply_matched_facts === "1" ? "row has" : "rows have"} multiple matches, contributing {shown.excess_copies} extra {shown.excess_copies === "1" ? "copy" : "copies"}. This can multiply the total.</p>}
      {shown.unmatched_facts === "0" ? <p>No left rows are unmatched.</p> : <p>{shown.unmatched_facts} left {shown.unmatched_facts === "1" ? "row has" : "rows have"} no match. {join === "inner" ? "An inner join excludes unmatched rows." : "A left join keeps unmatched rows with NULL right-table values."}</p>}
    </div>}
  </section>;
}

export function JoinReportBuilder({ tables, leftJoin, fixedDecimal, fanout, onDraft }: {
  tables: CatalogTable[];
  leftJoin: boolean;
  fixedDecimal: boolean;
  fanout?: { client: LocalClient; cut: Cut };
  onDraft: (sql: string) => void;
}) {
  const [leftId, setLeftId] = useState("");
  const [rightId, setRightId] = useState("");
  const [leftKeyId, setLeftKeyId] = useState("");
  const [rightKeyId, setRightKeyId] = useState("");
  const [join, setJoin] = useState<ReportRelationship["join"]>("inner");
  const [result, setResult] = useState<JoinedReportQuery["kind"]>("rows");
  const [projection, setProjection] = useState<JoinField[] | null>(null);
  const [group, setGroup] = useState("");
  const [measureId, setMeasureId] = useState("");
  const [filters, setFilters] = useState<DraftReportFilter[]>([]);

  const left = leftId ? tables.find((table) => table.catalog_id === leftId) : tables[0];
  const offered = tables.filter((table) => table.catalog_id !== left?.catalog_id);
  const right = rightId ? offered.find((table) => table.catalog_id === rightId) : offered[0];
  const columns = { left: left?.definition.columns ?? [], right: right?.definition.columns ?? [] };
  const rightTypes = new Set(columns.right.map((column) => column.type));
  const leftKeys = columns.left.filter((column) => rightTypes.has(column.type));
  const leftKey = leftKeys.find((column) => column.column_id === (leftKeyId || leftKeys[0]?.column_id));
  const rightKeys = columns.right.filter((column) => column.type === leftKey?.type);
  const rightKey = rightKeys.find((column) => column.column_id === (rightKeyId || rightKeys[0]?.column_id));
  const choices = sides.flatMap((side) => columns[side].map((column) => ({ side, id: column.column_id, column })));
  const filterColumns = choices.map(({ side, column }) => ({
    ...joinedFilterColumn(column, side, join), name: sideLabels[side] + " · " + column.name,
  }));
  const projected = projection ?? choices;
  const projectedKeys = new Set(projected.map(fieldValue));
  const current = choices.filter((field) => projectedKeys.has(fieldValue(field)));
  const dimension = choices.find((field) => fieldValue(field) === group);
  const measures = columns.left.filter((column) => isReportMeasure(column) && (fixedDecimal || column.type === "int64"));
  const measure = measures.find((column) => column.column_id === (measureId || measures[0]?.column_id));
  const query: JoinedReportQuery = result === "count" ? { kind: "count", group: dimension } :
    result === "sum" ? { kind: "sum", column: measure?.column_id ?? "", group: dimension } : { kind: "rows", columns: projected };
  const sql = left && right && leftKey && rightKey && (join !== "left" || leftJoin) && (!group || dimension || result === "rows")
    ? joinedReportSql(left, right, { join, leftKey: leftKey.column_id, rightKey: rightKey.column_id }, query, filters)
    : undefined;

  function resetColumns() {
    setLeftKeyId("");
    setRightKeyId("");
    setProjection(null);
    setGroup("");
    setMeasureId("");
    setFilters([]);
  }

  function tableOptions(side: ReportSide, selected: CatalogTable | undefined,
    candidates: CatalogTable[], saved: string, update: (id: string) => void) {
    return <div className="typed-field">
      <label htmlFor={`report-join-${side}-table`}>{sideLabels[side]}</label>
      <select id={`report-join-${side}-table`} value={selected?.catalog_id ?? saved} onChange={(event) => {
        update(event.target.value);
        resetColumns();
      }}>
        {!selected && <option value={saved} disabled>Choose a table</option>}
        {candidates.map((table) => <option key={table.catalog_id} value={table.catalog_id}>{table.definition.name}</option>)}
      </select>
    </div>;
  }

  function keyOptions(side: ReportSide, key: InputColumn | undefined, selected: string,
    candidates: InputColumn[], update: (id: string) => void) {
    return <div className="typed-field">
      <label htmlFor={`report-join-${side}-key`}>{sideLabels[side]} key</label>
      <select id={`report-join-${side}-key`} value={key?.column_id ?? selected}
        disabled={!candidates.length} onChange={(event) => update(event.target.value)}>
        {!key && <option value={selected} disabled>{candidates.length ? "Choose a column" : "No matching type"}</option>}
        {candidates.map((column) => <option key={column.column_id} value={column.column_id}>{column.name} · {column.type}</option>)}
      </select>
    </div>;
  }

  if (tables.length < 2) return <p>A two-table report needs two tables.</p>;
  return <>
    <div className="editable-grid">
      {tableOptions("left", left, tables, leftId, (id) => {
        setLeftId(id);
        if (id === right?.catalog_id) setRightId("");
      })}
      {tableOptions("right", right, offered, rightId, setRightId)}
      {keyOptions("left", leftKey, leftKeyId, leftKeys, (id) => {
        setLeftKeyId(id);
        setRightKeyId("");
      })}
      {keyOptions("right", rightKey, rightKeyId, rightKeys, setRightKeyId)}
      <div className="typed-field">
        <label htmlFor="report-join-match">Rows to keep</label>
        <select id="report-join-match" value={join} onChange={(event) => setJoin(event.target.value === "left" ? "left" : "inner")}>
          <option value="inner">Only matching rows</option>
          {leftJoin && <option value="left">All left-table rows</option>}
          {!leftJoin && join === "left" && <option value="left" disabled>Left join unavailable</option>}
        </select>
      </div>
      <div className="typed-field">
        <label htmlFor="report-join-result">Joined report calculation</label>
        <select id="report-join-result" value={result} onChange={(event) =>
          setResult(event.target.value === "count" || event.target.value === "sum" ? event.target.value : "rows")}>
          <option value="rows">Show joined rows</option>
          <option value="count">Count joined rows</option>
          <option value="sum">Sum a left-table column</option>
        </select>
      </div>
    </div>
    {result !== "rows" ? <div className="editable-grid">
      {result === "sum" && <div className="typed-field">
        <label htmlFor="report-join-measure">Left table sum column</label>
        <select id="report-join-measure" value={measure?.column_id ?? measureId} disabled={!measures.length}
          onChange={(event) => setMeasureId(event.target.value)}>
          {!measure && <option value={measureId} disabled>{measures.length ? "Column unavailable" : "No numeric columns"}</option>}
          {measures.map((column) => <option key={column.column_id} value={column.column_id}>{column.name} · {column.type}</option>)}
        </select>
      </div>}
      <div className="typed-field">
        <label htmlFor="report-join-group">Group by joined column</label>
        <select id="report-join-group" value={group} onChange={(event) => setGroup(event.target.value)}>
          <option value="">All rows together</option>
          {!!group && !dimension && <option value={group} disabled>Column unavailable</option>}
          {choices.map((field) => <option key={fieldValue(field)} value={fieldValue(field)}>
            {sideLabels[field.side]} · {field.column.name}
          </option>)}
        </select>
      </div>
    </div> : <>
      {sides.map((side) => <fieldset className="report-columns" key={side}>
        <legend>{sideLabels[side]} columns to show</legend>
        {choices.filter((field) => field.side === side).map((field) => <label className="checkbox" key={fieldValue(field)}>
          <input type="checkbox" checked={projectedKeys.has(fieldValue(field))} onChange={(event) =>
            setProjection(event.target.checked ? [...current, field] : current.filter((item) => fieldValue(item) !== fieldValue(field)))} />
          {field.column.name}
        </label>)}
      </fieldset>)}
      {projected.length !== current.length && <button type="button" onClick={() => setProjection(null)}>Select current joined columns</button>}
    </>}
    <ReportFilters columns={filterColumns} filters={filters} onChange={setFilters} />
    {result === "sum" && <>
      <p>Each matching right-table row contributes a copy of the left value. Right-table rows without a matching left row contribute nothing.</p>
      {fanout && left && right && leftKey && rightKey && sql && <JoinSumCheck
        key={JSON.stringify([fanout.cut.instance_id, fanout.cut.run_id,
          left.catalog_id, left.schema_version, right.catalog_id, right.schema_version, leftKey.column_id, rightKey.column_id, sql])}
        client={fanout.client} cut={fanout.cut} relationship={{ fact: { table_id: left.catalog_id, column_id: leftKey.column_id },
          dimension: { table_id: right.catalog_id, column_id: rightKey.column_id } }} keyType={leftKey.type} join={join} />}
    </>}
    <button type="button" disabled={!sql} onClick={() => { if (sql) onDraft(sql); }}>Use SQL draft</button>
  </>;
}
