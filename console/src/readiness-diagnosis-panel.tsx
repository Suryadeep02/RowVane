import type { Diagnosis } from "./readiness-diagnosis.ts";

function movement(item: Diagnosis["rolling"][number], unit: string) {
  if (item.movement === "advanced") return `Advanced by ${item.change}${unit}`;
  if (item.movement === "new_value") return "Reported since the last check";
  if (item.movement === "unchanged") return "Unchanged between checks";
  return "First observation";
}

export function ReadinessDiagnosisPanel({ diagnosis, names }: { diagnosis: Diagnosis; names: ReadonlyMap<string, string> }) {
  const partitions = new Set([...diagnosis.offsets, ...diagnosis.watermarks]
    .map((entry) => `${entry.source_id}:${entry.partition}`));
  const clocks = diagnosis.rolling.length;
  const status = diagnosis.status === "blocked" ? "Blocked" : diagnosis.status === "ready" ? "Ready" : "Waiting";
  const name = (table: string, source: string) => names.get(table) ?? source;
  return <section className="readiness-diagnosis" aria-label="Why the report is waiting">
    <p role="status"><strong>{status} at commit {diagnosis.commit}.</strong>
      {diagnosis.previous_commit && ` Compared with commit ${diagnosis.previous_commit}.`}</p>
    {partitions.size > 0 && <p>{partitions.size} {partitions.size === 1 ? "partition is" : "partitions are"} below a required offset or watermark.</p>}
    {clocks > 0 && <p>{clocks} rolling {clocks === 1 ? "clock is" : "clocks are"} below target. The report clock advances separately from delivery.</p>}
    {diagnosis.status !== "ready" && <details>
      <summary>Show waiting requirements</summary>
      <div className="table-scroll" role="region" aria-label="Waiting source requirements" tabIndex={0}>
        <table>
          <caption>Requirements below target</caption>
          <thead><tr><th scope="col">Requirement</th><th scope="col">Observed</th><th scope="col">Target</th><th scope="col">What changed</th></tr></thead>
          <tbody>
            {diagnosis.offsets.map((item) => <tr key={item.source_id + ":offset:" + item.partition}>
              <th scope="row">{name(item.table_id, item.source_id)} partition {item.partition} offset</th>
              <td className="numeric">{item.observed}</td><td className="numeric">{item.minimum}</td>
              <td>{item.ended ? "Partition ended below target" : movement(item, "")}</td>
            </tr>)}
            {diagnosis.watermarks.map((item) => <tr key={item.source_id + ":watermark:" + item.partition}>
              <th scope="row">{name(item.table_id, item.source_id)} partition {item.partition} watermark (UTC µs)</th>
              <td className="numeric">{item.observed ?? "Not reported"}</td><td className="numeric">{item.minimum}</td>
              <td>{item.ended ? "Partition ended below target" : movement(item, " µs")}</td>
            </tr>)}
            {diagnosis.rolling.map((item) => <tr key={item.source_id + ":rolling"}>
              <th scope="row">{name(item.table_id, item.source_id)} rolling clock (UTC µs)</th>
              <td className="numeric">{item.observed ?? "Not set"}</td><td className="numeric">{item.minimum}</td>
              <td>{movement(item, " µs")}</td>
            </tr>)}
          </tbody>
        </table>
      </div>
    </details>}
  </section>;
}
