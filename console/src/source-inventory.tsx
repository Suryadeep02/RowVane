import { useEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { CatalogTable, Cut, LocalClient, SourceInventory, SourceSummary } from "./client.ts";

function SourceDetails({ source, name }: { source: SourceSummary; name?: string }) {
  const label = name ?? "Source " + source.source_id;
  return <details className="panel source-details">
    <summary>{label}</summary>
    <dl className="metrics">
      <div><dt>Source ID</dt><dd className="numeric">{source.source_id}</dd></div>
      <div><dt>Table ID</dt><dd className="numeric">{source.table_id}</dd></div>
      <div><dt>Schema version</dt><dd className="numeric">{source.schema_version}</dd></div>
      <div><dt>Epoch</dt><dd className="numeric">{source.epoch}</dd></div>
      <div><dt>Mode</dt><dd>{source.mode === "arrival_order" ? "Arrival order" : "Versioned"}</dd></div>
      <div><dt>Retention</dt><dd>{source.retention === "keep_rows" ? "Keep rows" : "Window only"}</dd></div>
    </dl>
    <div className="table-scroll" tabIndex={0} role="region" aria-label={label + " partitions"}>
      <table>
        <caption>Partitions</caption>
        <thead><tr>
          <th scope="col">Partition</th><th scope="col">Offset</th><th scope="col">Control sequence</th><th scope="col">State</th>
        </tr></thead>
        <tbody>{source.partitions.map((partition) => <tr key={partition.partition}>
          <th scope="row" className="numeric">{partition.partition}</th>
          <td className="numeric">{partition.high_water}</td>
          <td className="numeric">{partition.control_sequence}</td>
          <td>{partition.partition_ended ? "Ended" : "Open"}</td>
        </tr>)}</tbody>
      </table>
    </div>
  </details>;
}

export function SourcesPanel({ client, cut, tables, refresh }: {
  client: LocalClient;
  cut: Cut;
  tables: CatalogTable[];
  refresh: number;
}) {
  const [inventory, setInventory] = useState<SourceInventory>();
  const [pending, setPending] = useState(true);
  const [error, setError] = useState("");
  const latestCut = useRef(cut);
  const latestInventory = useRef<SourceInventory | undefined>(undefined);
  latestCut.current = cut;

  useEffect(() => {
    const controller = new AbortController();
    setPending(true);
    setError("");
    const current = latestCut.current;
    const previous = latestInventory.current;
    const expected = previous?.run_id === current.run_id && previous.instance_id === current.instance_id &&
      BigInt(previous.published_commit) > BigInt(current.published_commit) ? previous : current;
    void client.sourceInventory(expected, controller.signal).then((reply) => {
      if (!controller.signal.aborted) {
        latestInventory.current = reply;
        setInventory(reply);
      }
    }).catch((problem: unknown) => {
      if (!controller.signal.aborted) {
        setError(problem instanceof ApiFailure && problem.code === "UNAUTHORIZED"
          ? "Reconnect using the current session capability." : "Could not read the source inventory.");
      }
    }).finally(() => {
      if (!controller.signal.aborted) setPending(false);
    });
    return () => controller.abort();
  }, [client, cut.instance_id, cut.run_id, refresh]);

  const visible = inventory?.instance_id === cut.instance_id && inventory.run_id === cut.run_id ? inventory : undefined;
  const names = new Map(tables.map((table) => [table.catalog_id, table.definition.name]));
  return <>
    <section className="panel source-inventory" aria-label="Source inventory">
      {visible && <p role="status">Source inventory at commit <span className="numeric">{visible.published_commit}</span>.</p>}
      {pending && <p role="status">{visible ? "Refreshing source inventory…" : "Loading source inventory…"}</p>}
      {error && <p role="alert" className="error">{error}{visible && " Showing the last checked inventory."}</p>}
      {visible?.sources.length === 0 && <p>No sources registered.</p>}
    </section>
    {visible?.sources.map((source) => <SourceDetails key={source.source_id} source={source} name={names.get(source.table_id)} />)}
  </>;
}
