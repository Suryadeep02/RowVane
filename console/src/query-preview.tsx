import { CellValue } from "./cell-value.tsx";
import type { QueryPreview } from "./client.ts";

export function DraftRows({ result }: { result: QueryPreview }) {
  const { rows, columns, total_rows, total_multiplicity, published_commit, truncated } = result;
  if (rows.length === 0) return <p role="status">No rows at commit {published_commit}.</p>;
  return <>
    <p role="status">
      {truncated ? `Showing the first ${rows.length} of ${total_rows} distinct rows.` : `${total_rows} distinct rows.`}
      {" "}Total multiplicity {total_multiplicity}.
    </p>
    <div className="table-scroll query-preview" tabIndex={0} role="region" aria-label="Query preview rows">
      <table>
        <caption>Draft rows at commit {published_commit}</caption>
        <thead><tr>
          {columns.map((column) => <th key={column.name} scope="col">
            {column.name}<span>{column.data_type.toUpperCase()}</span>
          </th>)}
          <th scope="col">Multiplicity</th>
        </tr></thead>
        <tbody>{rows.map((row, index) => <tr key={index}>
          {row.values.map((cell, column) => <td key={columns[column]!.name}><CellValue cell={cell} /></td>)}
          <td className="numeric">{row.multiplicity}</td>
        </tr>)}</tbody>
      </table>
    </div>
  </>;
}
