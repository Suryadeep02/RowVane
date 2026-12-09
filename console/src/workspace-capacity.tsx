import type { Status } from "./client.ts";

const counts = new Intl.NumberFormat("en-US");

function Budget({ label, used, limit }: { label: string; used: string; limit: string }) {
  const bytes = BigInt(used);
  const ceiling = BigInt(limit);
  const remaining = ceiling > bytes ? ceiling - bytes : 0n;
  const filled = bytes < ceiling ? bytes : ceiling;
  const description = `${counts.format(bytes)} of ${counts.format(ceiling)} bytes`;
  const headroom = bytes > ceiling
    ? `${counts.format(bytes - ceiling)} bytes over limit`
    : `${counts.format(remaining)} bytes remaining`;
  return (
    <div>
      <dt>{label}</dt>
      <dd>
        <meter min={0} max={1000} value={ceiling === 0n ? 1000 : Number(filled * 1000n / ceiling)}
          aria-label={label} aria-valuetext={description} />
        <span>{description}</span>
        <small>{headroom}</small>
      </dd>
    </div>
  );
}

export function WorkspaceCapacity({ status }: { status: Status }) {
  const { usage, limits, checkpoint } = status;
  if (!status.capabilities.includes("workspace_capacity") || !checkpoint ||
      usage?.estimated_state_bytes === undefined || usage.active_wal_bytes === undefined ||
      limits?.max_state_bytes === undefined || limits.max_wal_bytes === undefined) return null;
  return (
    <section className="panel" aria-labelledby="capacity-heading">
      <h2 id="capacity-heading">Workspace capacity</h2>
      <p>Published commit {status.published_commit} · WAL generation {checkpoint.generation}</p>
      <dl className="capacity-metrics">
        <Budget label="Estimated state" used={usage.estimated_state_bytes} limit={limits.max_state_bytes} />
        <Budget label="Active WAL" used={usage.active_wal_bytes} limit={limits.max_wal_bytes} />
      </dl>
    </section>
  );
}
