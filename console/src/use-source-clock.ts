import { useEffect, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, SourceClocks, SourceSummary } from "./client.ts";

export function useSourceClock(client: LocalClient, cut: Cut, source?: SourceSummary) {
  const [refresh, setRefresh] = useState(0);
  const [read, setRead] = useState<{
    client: LocalClient;
    query: string;
    result: { clocks: SourceClocks } | { error: string };
  }>();
  const query = source && [cut.instance_id, cut.run_id, cut.published_commit,
    source.source_id, source.epoch, source.table_id, source.schema_version, refresh].join(":");

  useEffect(() => {
    if (!source || !query) return;
    const controller = new AbortController();
    void client.sourceClocks(cut, source, controller.signal).then((clocks) => {
      if (!controller.signal.aborted) setRead({ client, query, result: { clocks } });
    }).catch((problem: unknown) => {
      if (controller.signal.aborted) return;
      setRead({ client, query, result: { error: problem instanceof ApiFailure && problem.code === "UNAUTHORIZED"
        ? "Reconnect using the current session capability." : "Could not check the selected source clock." } });
    });
    return () => controller.abort();
  }, [client, query]);

  const result = read?.client === client && read.query === query ? read.result : undefined;
  return {
    clocks: result && "clocks" in result ? result.clocks : undefined,
    error: result && "error" in result ? result.error : undefined,
    refresh: () => setRefresh((previous) => previous + 1),
  };
}
