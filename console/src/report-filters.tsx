import { useEffect, useId, useRef } from "react";
import type { InputColumn } from "./client.ts";
import { MAX_REPORT_FILTERS, reportFilterOptions, reportFilterSql } from "./report-query.ts";
import type { ReportFilter } from "./report-query.ts";

export type DraftReportFilter = ReportFilter & { id: number };

export function ReportFilters({ columns, filters, onChange }: {
  columns: InputColumn[];
  filters: DraftReportFilter[];
  onChange: (filters: DraftReportFilter[]) => void;
}) {
  const prefix = useId();
  const focus = useRef<string | undefined>(undefined);
  const available = columns.filter((column) => reportFilterOptions(column).length > 0);
  useEffect(() => {
    if (focus.current) {
      document.getElementById(focus.current)?.focus();
      focus.current = undefined;
    }
  }, [filters]);
  if (!available.length && !filters.length) return null;

  function change(id: number, patch: Partial<ReportFilter>) {
    onChange(filters.map((filter) => filter.id === id ? { ...filter, ...patch } : filter));
  }

  function setColumn(id: number, columnId: string) {
    const column = available.find((candidate) => candidate.column_id === columnId);
    const option = column && reportFilterOptions(column)[0];
    if (column && option) change(id, {
      column: columnId, operator: option.operator, value: column.type === "bool" ? "true" : "",
    });
  }

  function add() {
    const column = available[0];
    const option = column && reportFilterOptions(column)[0];
    if (!option || filters.length >= MAX_REPORT_FILTERS) return;
    const id = 1 + filters.reduce((highest, filter) => Math.max(highest, filter.id), 0);
    focus.current = `${prefix}-${id}-column`;
    onChange([...filters, { id, column: column.column_id, operator: option.operator, value: column.type === "bool" ? "true" : "" }]);
  }

  function remove(index: number) {
    const next = filters[index + 1] ?? filters[index - 1];
    focus.current = next ? `${prefix}-${next.id}-column` : prefix + "-add";
    onChange(filters.filter((_, position) => position !== index));
  }

  return <fieldset className="report-filters">
    <legend>Filter rows</legend>
    {filters.length > 1 && <p>Rows must match every filter.</p>}
    {filters.map((filter, index) => {
      const column = available.find((item) => item.column_id === filter.column);
      const options = column ? reportFilterOptions(column) : [];
      const selected = options.find((option) => option.operator === filter.operator);
      const invalid = !!column && !!selected?.takesValue && !reportFilterSql(column, filter);
      const inputId = `${prefix}-${filter.id}`;
      return <fieldset className="report-filter" key={filter.id}>
        <legend>Filter {index + 1}</legend>
        <div className="editable-grid">
          <div className="typed-field">
            <label htmlFor={inputId + "-column"}>Column</label>
            <select id={inputId + "-column"} value={filter.column} onChange={(event) => setColumn(filter.id, event.target.value)}>
              {!column && <option value={filter.column} disabled>Column unavailable</option>}
              {available.map((item) => <option key={item.column_id} value={item.column_id}>{item.name}</option>)}
            </select>
          </div>
          <div className="typed-field">
            <label htmlFor={inputId + "-operator"}>Condition</label>
            <select id={inputId + "-operator"} value={filter.operator} disabled={!options.length} onChange={(event) => {
              const chosen = options.find((option) => option.operator === event.target.value);
              if (chosen) change(filter.id, { operator: chosen.operator });
            }}>
              {!selected && <option value={filter.operator} disabled>Condition unavailable</option>}
              {options.map((option) => <option key={option.operator} value={option.operator}>{option.label}</option>)}
            </select>
          </div>
          {selected?.takesValue && <div className="typed-field">
            <label htmlFor={inputId + "-value"}>Value</label>
            {column?.type === "bool"
              ? <select id={inputId + "-value"} value={filter.value ?? ""} onChange={(event) => change(filter.id, { value: event.target.value })}>
                <option value="true">True</option><option value="false">False</option>
              </select>
              : column?.type === "text"
                ? <textarea id={inputId + "-value"} rows={2} value={filter.value ?? ""}
                  aria-invalid={invalid || undefined} aria-describedby={invalid ? inputId + "-hint" : undefined}
                  onChange={(event) => change(filter.id, { value: event.target.value })} />
                : <input id={inputId + "-value"} value={filter.value ?? ""}
                  aria-invalid={invalid || undefined} aria-describedby={invalid ? inputId + "-hint" : undefined}
                  onChange={(event) => change(filter.id, { value: event.target.value })} />}
            {invalid && <small id={inputId + "-hint"}>
              {column?.type === "int64" ? "Enter a signed 64-bit integer." : "Enter valid text."}
            </small>}
          </div>}
        </div>
        <button type="button" onClick={() => remove(index)}>Remove filter {index + 1}</button>
      </fieldset>;
    })}
    <button id={prefix + "-add"} type="button" disabled={!available.length || filters.length >= MAX_REPORT_FILTERS} onClick={add}>Add filter</button>
  </fieldset>;
}
