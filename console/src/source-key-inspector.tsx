import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, SourceKeyInspection, SourceSummary, TableKey } from "./client.ts";
import { ExactKeyForm } from "./exact-key-form.tsx";

const labels: Record<SourceKeyInspection["state"], string> = {
  unseen: "Unseen in this source",
  live: "Live",
  deleted: "Deleted",
  retired: "Retired from window retention",
};

export function SourceKeyInspector({ client, cut, source, keyType }: {
  client: LocalClient;
  cut: Cut;
  source: SourceSummary;
  keyType: TableKey["type"];
}) {
  const [result, setResult] = useState<SourceKeyInspection>();
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");
  const active = useRef<AbortController | undefined>(undefined);

  function cancel() {
    active.current?.abort();
    active.current = undefined;
  }

  function clear() {
    cancel();
    setResult(undefined);
    setPending(false);
    setProblem("");
  }

  useLayoutEffect(() => {
    clear();
    return cancel;
  }, [client, cut.instance_id, cut.run_id, cut.published_commit, source.source_id, source.epoch]);

  async function check(key: TableKey) {
    if (active.current) return;
    const request = new AbortController();
    active.current = request;
    setResult(undefined);
    setProblem("");
    setPending(true);
    try {
      const marker = await client.inspectSourceKey(source, key, cut, request.signal);
      if (active.current === request) setResult(marker);
    } catch (error) {
      if (active.current === request) {
        setProblem(error instanceof ApiFailure && error.code === "SOURCE_KEY_CUT_CHANGED"
          ? "The published cut changed. Refresh the workspace and check the key again."
          : "Could not check the source key.");
      }
    } finally {
      if (active.current === request) {
        active.current = undefined;
        setPending(false);
      }
    }
  }

  return <section className="source-key-inspector" aria-label="Source key revision">
    <ExactKeyForm type={keyType} pending={pending} action="Check key" onEdit={clear} onKey={(key) => void check(key)} />
    {pending && <p role="status">Checking source key…</p>}
    {problem && <p role="alert">{problem}</p>}
    {result && <section aria-label="Checked key metadata">
      <p role="status">{labels[result.state]}</p>
      <dl className="metrics">
        <div><dt>Checked commit</dt><dd className="numeric">{result.published_commit}</dd></div>
        {result.revision !== null && <>
          <div><dt>Accepted revision</dt><dd className="numeric">{result.revision}</dd></div>
          <div><dt>Revision schema version</dt><dd className="numeric">{result.revision_schema_version}</dd></div>
        </>}
        {result.retirement && <>
          <div><dt>Retirement commit</dt><dd className="numeric">{result.retirement.commit}</dd></div>
          <div><dt>Retirement partition</dt><dd className="numeric">{result.retirement.partition}</dd></div>
          <div><dt>Retirement sequence</dt><dd className="numeric">{result.retirement.control_sequence}</dd></div>
        </>}
      </dl>
    </section>}
  </section>;
}
