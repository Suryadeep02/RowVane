import { cellSortKey, compareCellKeys } from "./cell-order.ts";
import type { Snapshot, SnapshotPage } from "./client.ts";
import { chartNumber, chartPosition, chartResult, makeResultChart, MAX_CHART_ROWS, MAX_CHART_SERIES } from "./result-chart.ts";
import type { ChartError } from "./result-chart.ts";

export type ChartCuts = { before: SnapshotPage; after: Snapshot };

export function compareChartCuts(before?: SnapshotPage, after?: Snapshot, wholeLimit = false, expired = false): ChartCuts | undefined {
  if (expired || wholeLimit || !before || !after || chartResult(undefined, before).state !== "ready" ||
      before.instance_id !== after.instance_id || before.run_id !== after.run_id || before.view_id !== after.view_id ||
      before.generation !== after.generation || BigInt(before.published_commit) >= BigInt(after.published_commit)) return;
  if (before.columns.length !== after.columns.length || before.columns.some((column, index) => {
    const current = after.columns[index]!;
    return column.name !== current.name || column.nullable !== current.nullable || column.data_type !== current.data_type;
  })) return;
  return { before, after };
}

type Order = ReturnType<typeof cellSortKey>;
type ExactValue = { value: string; exact: bigint };
type ExactPair = {
  id: string;
  label: string;
  series?: string;
  dimensionOrder: Order;
  seriesOrder: Order;
  pinned?: ExactValue;
  preview?: ExactValue;
};

export type ChartComparisonValue = { value: string; position: number };
type ComparedPoint = {
  id: string; label: string; series?: string; before?: ChartComparisonValue; after?: ChartComparisonValue; delta?: string;
};
export type ChartDifference = { zero: number; points: ComparedPoint[] };
type ChartComparisonError = { error: ChartError; side?: "pinned" | "preview" };

function exactDelta(value: bigint, scale: number) {
  if (!scale) return String(value);
  const sign = value < 0n ? "-" : "";
  const digits = String(value < 0n ? -value : value).padStart(scale + 1, "0");
  return `${sign}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

export function makeChartComparison(cuts: ChartCuts, dimension: number, metric: number, series?: number): ChartDifference | ChartComparisonError {
  const rows = new Map<string, ExactPair>();
  const seriesValues = new Set<string>();
  const encoder = new TextEncoder();
  let minimum = 0n;
  let maximum = 0n;
  for (const [side, result] of [["pinned", cuts.before], ["preview", cuts.after]] as const) {
    const chart = makeResultChart(result, dimension, metric, series);
    if ("error" in chart) {
      if (chart.error === "empty") continue;
      return { error: chart.error, side };
    }
    const dimensionType = result.columns[dimension]!.data_type;
    const seriesType = series === undefined ? undefined : result.columns[series]!.data_type;
    for (const item of chart.legend) seriesValues.add(item.value);
    if (seriesValues.size > MAX_CHART_SERIES) return { error: "series_limit" };
    for (const point of chart.points) {
      let pair = rows.get(point.id);
      if (!pair) {
        if (rows.size === MAX_CHART_ROWS) return { error: "rows" };
        const split = point.series === undefined ? undefined : chart.legend[point.series];
        pair = { id: point.id, label: point.label, series: split?.label,
          dimensionOrder: cellSortKey({ type: dimensionType, value: point.dimension }, encoder),
          seriesOrder: split && seriesType ? cellSortKey({ type: seriesType, value: split.value }, encoder) : null };
        rows.set(point.id, pair);
      }
      const exact = chartNumber(point.value);
      pair[side] = { value: point.value, exact };
      if (exact < minimum) minimum = exact;
      if (exact > maximum) maximum = exact;
    }
  }
  if (!rows.size) return { error: "empty" };
  const metricType = cuts.before.columns[metric]!.data_type;
  const scale = metricType.startsWith("decimal(") ? Number(metricType.slice(metricType.indexOf(",") + 1, -1)) : 0;
  const sorted = [...rows.values()].sort((a, b) => compareCellKeys(a.dimensionOrder, b.dimensionOrder) ||
    compareCellKeys(a.seriesOrder, b.seriesOrder));
  const plotted = (entry?: ExactValue) => entry && ({ value: entry.value, position: chartPosition(entry.exact, minimum, maximum) });
  return { zero: chartPosition(0n, minimum, maximum), points: sorted.map(({ id, label, series, pinned, preview }) => ({
    id, label, series, before: plotted(pinned), after: plotted(preview),
    delta: pinned && preview ? exactDelta(preview.exact - pinned.exact, scale) : undefined,
  })) };
}
