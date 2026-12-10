import { cellSortKey, compareCellKeys } from "./cell-order.ts";
import type { DataType, MaterializedResult, Snapshot, SnapshotPage } from "./client.ts";

export const MAX_CHART_ROWS = 48;
export const MAX_CHART_LABEL_LENGTH = 256;
export const MAX_CHART_SERIES = 4;

export type ChartResultSelection =
  | { state: "ready"; source: "current" | "pinned"; result: MaterializedResult }
  | { state: "limited" | "partial" | "unavailable" };

export function chartResult(snapshot?: Snapshot, page?: SnapshotPage, wholeLimit = false): ChartResultSelection {
  if (page) {
    if (page.offset !== "0" || page.next_cursor !== null || page.total_rows !== String(page.rows.length)) {
      return { state: "partial" };
    }
    return { state: "ready", source: "pinned", result: page };
  }
  if (wholeLimit) return { state: "limited" };
  if (!snapshot) return { state: "unavailable" };
  return { state: "ready", source: "current", result: snapshot };
}

function integer(type: DataType) {
  return type === "int64" || type === "int128";
}

export function chartAxes(columns: MaterializedResult["columns"]) {
  const dimensions: number[] = [];
  const metrics: number[] = [];
  const series: number[] = [];
  columns.forEach(({ data_type: type }, index) => {
    const categorical = integer(type) || type === "text";
    if (categorical) series.push(index);
    if (categorical || type === "timestamp_utc") dimensions.push(index);
    if (integer(type) || type.startsWith("decimal(")) metrics.push(index);
  });
  return { dimensions, metrics, series };
}

export type ChartPoint = { id: string; dimension: string; label: string; value: string; position: number; series?: number };
type LegendItem = { label: string; value: string };
type ExactPoint = {
  id: string;
  dimension: string;
  label: string;
  value: string;
  splitValue?: string;
  order: ReturnType<typeof cellSortKey>;
  exact: bigint;
};
export type ChartError = "axes" | "empty" | "rows" | "multiplicity" | "dimension" | "metric" | "duplicate" | "label" |
  "series_null" | "series_limit";
export type ChartData = { legend: LegendItem[] } & (
  | { kind: "bars"; points: ChartPoint[]; zero: number }
  | { kind: "time"; points: (ChartPoint & { time: number })[]; minimum: string; maximum: string }
);

export function chartPalette(legend: LegendItem[], previous?: ReadonlyMap<string, number>) {
  const palette = new Map<string, number>();
  const occupied = new Set<number>();
  for (const { value } of legend) {
    const slot = previous?.get(value);
    if (slot !== undefined) {
      palette.set(value, slot);
      occupied.add(slot);
    }
  }
  let slot = 0;
  for (const { value } of legend) {
    if (palette.has(value)) continue;
    while (occupied.has(slot)) slot++;
    palette.set(value, slot++);
  }
  return palette;
}

export function chartPosition(value: bigint, minimum: bigint, maximum: bigint): number {
  if (maximum === minimum) return 50;
  return Number((value - minimum) * 100_000_000n / (maximum - minimum)) / 1_000_000;
}

export function chartNumber(value: string) {
  return BigInt(value.replace(".", ""));
}

function utcLabel(microseconds: string) {
  const value = BigInt(microseconds);
  const fraction = (value % 1_000_000n + 1_000_000n) % 1_000_000n;
  // Floor negative timestamps to a whole second, keeping the exact fractional part separately.
  const seconds = new Date(Number((value - fraction) / 1_000n));
  if (!Number.isFinite(seconds.getTime())) return `${microseconds} µs since Unix epoch`;
  return `${seconds.toISOString().slice(0, -5)}.${String(fraction).padStart(6, "0")}Z`;
}

export function makeResultChart(result: MaterializedResult, dimension: number, metric: number,
  series?: number): ChartData | { error: ChartError } {
  const { columns, rows } = result;
  const { dimensions, metrics, series: seriesColumns } = chartAxes(columns);
  if (dimension === metric || !dimensions.includes(dimension) || !metrics.includes(metric)) return { error: "axes" };
  if (series !== undefined && (series === dimension || series === metric || !seriesColumns.includes(series))) {
    return { error: "axes" };
  }
  if (!rows.length) return { error: "empty" };
  if (rows.length > MAX_CHART_ROWS) return { error: "rows" };

  const dimensionType = columns[dimension]!.data_type;
  const encoder = new TextEncoder();
  const keys = new Set<string>();
  const seriesValues = new Map<string, LegendItem & { order: ReturnType<typeof cellSortKey> }>();
  const values: ExactPoint[] = [];
  for (const row of rows) {
    if (row.multiplicity !== "1") return { error: "multiplicity" };
    const key = row.values[dimension]!;
    const amount = row.values[metric]!;
    if (typeof key.value !== "string") return { error: "dimension" };
    if (typeof amount.value !== "string") return { error: "metric" };
    if (key.value.length > MAX_CHART_LABEL_LENGTH) return { error: "label" };
    let splitValue: string | undefined;
    if (series !== undefined) {
      const split = row.values[series]!;
      if (typeof split.value !== "string") return { error: "series_null" };
      if (split.value.length > MAX_CHART_LABEL_LENGTH) return { error: "label" };
      splitValue = split.value;
      if (!seriesValues.has(splitValue)) {
        if (seriesValues.size === MAX_CHART_SERIES) return { error: "series_limit" };
        seriesValues.set(splitValue, { value: splitValue, order: cellSortKey(split, encoder),
          label: split.type === "text" ? JSON.stringify(splitValue) : splitValue });
      }
    }
    const id = splitValue === undefined ? key.value : JSON.stringify([key.value, splitValue]);
    if (keys.has(id)) return { error: "duplicate" };
    keys.add(id);
    const label = dimensionType === "text" ? JSON.stringify(key.value)
      : dimensionType === "timestamp_utc" ? utcLabel(key.value) : key.value;
    values.push({ id, dimension: key.value, label, value: amount.value, splitValue,
      order: cellSortKey(key, encoder), exact: chartNumber(amount.value) });
  }
  const legend = [...seriesValues.values()].sort((a, b) => compareCellKeys(a.order, b.order))
    .map(({ value, label }) => ({ value, label }));
  const seriesOrder = new Map(legend.map(({ value }, index) => [value, index]));
  const seriesIndex = (value: string | undefined) => value === undefined ? undefined : seriesOrder.get(value);
  values.sort((a, b) => compareCellKeys(a.order, b.order) ||
    (seriesIndex(a.splitValue) ?? 0) - (seriesIndex(b.splitValue) ?? 0));
  let minimum = values[0]!;
  let maximum = minimum;
  for (const entry of values) {
    if (entry.exact < minimum.exact) minimum = entry;
    if (entry.exact > maximum.exact) maximum = entry;
  }

  function pointsAt(bottom: bigint, top: bigint): ChartPoint[] {
    return values.map(({ id, dimension, label, value, exact, splitValue }) => ({ id, dimension, label, value,
      series: seriesIndex(splitValue), position: chartPosition(exact, bottom, top) }));
  }

  if (dimensionType === "timestamp_utc") {
    const first = BigInt(values[0]!.dimension);
    const last = BigInt(values.at(-1)!.dimension);
    return { kind: "time", legend, minimum: minimum.value, maximum: maximum.value,
      points: pointsAt(minimum.exact, maximum.exact).map((point) => ({ ...point,
        time: chartPosition(BigInt(point.dimension), first, last) })) };
  }
  const bottom = minimum.exact < 0n ? minimum.exact : 0n;
  const top = maximum.exact > 0n ? maximum.exact : 0n;
  return { kind: "bars", legend, zero: chartPosition(0n, bottom, top), points: pointsAt(bottom, top) };
}
