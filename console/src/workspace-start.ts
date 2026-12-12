import { catalogTables, catalogViews } from "./client.ts";
import type { Catalog, Cut, Snapshot, Status } from "./client.ts";
import { matchesRevenueSample, REVENUE_S0_BAG_KEY, REVENUE_S1_BAG_KEY, revenueBagKey, revenueSample } from "./sample.ts";

export type WorkspaceStart = {
  kind: "recovery" | "create-table" | "draft-report" | "sample-query" | "sample-load" | "sample-report";
} | { kind: "sample-correct" | "sample-result"; commit: string };

function atCut(value: Cut | undefined, latest: Cut) {
  return value?.instance_id === latest.instance_id && value.run_id === latest.run_id &&
    value.published_commit === latest.published_commit;
}

export function workspaceStart({ latest, lifecycle, catalog, snapshot, stale }: {
  latest: Cut; lifecycle: Status["lifecycle"]; catalog?: Catalog; snapshot?: Snapshot; stale?: boolean;
}): WorkspaceStart | undefined {
  if (lifecycle !== "ready") return { kind: "recovery" };
  if (stale || !atCut(catalog, latest)) return;
  const tables = catalogTables(catalog);
  const views = catalogViews(catalog);
  const sample = tables.length === revenueSample.tables.length && matchesRevenueSample(tables);
  if (!sample) {
    if (!tables.length) return { kind: "create-table" };
    return views.length ? undefined : { kind: "draft-report" };
  }
  const definition = revenueSample.view;
  const view = views.find((candidate) => candidate.view_id === definition.view_id);
  if (!view) return { kind: "sample-query" };
  if (view.name !== definition.name || view.sql !== definition.sql) return;
  if (view.generation !== "1" || !snapshot || !atCut(snapshot, latest) || snapshot.view_id !== view.view_id ||
      snapshot.generation !== view.generation) {
    return { kind: "sample-report" };
  }
  if (!snapshot.rows.length) return { kind: "sample-load" };
  if (snapshot.rows.length === 2) {
    const actual = revenueBagKey(snapshot.rows);
    if (actual === REVENUE_S0_BAG_KEY) return { kind: "sample-correct", commit: snapshot.published_commit };
    if (actual === REVENUE_S1_BAG_KEY) return { kind: "sample-result", commit: snapshot.published_commit };
  }
  return { kind: "sample-report" };
}
