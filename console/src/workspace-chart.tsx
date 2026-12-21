import { useId, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { MaterializedResult } from "./client.ts";
import { chartAxes, chartPalette, makeResultChart, MAX_CHART_LABEL_LENGTH, MAX_CHART_ROWS, MAX_CHART_SERIES } from "./result-chart.ts";
import type { ChartData, ChartPoint, ChartResultSelection } from "./result-chart.ts";
import { makeChartComparison } from "./result-chart-comparison.ts";
import type { ChartComparisonValue, ChartCuts, ChartDifference } from "./result-chart-comparison.ts";

const unavailable = {
  limited: "The current result exceeds the whole snapshot limit.",
  partial: "This page does not contain the whole pinned result.",
  unavailable: "Read a complete result to chart it.",
};

const problem = {
  axes: "Choose a dimension and a different numeric metric.",
  empty: "There are no result rows to chart.",
  rows: `The chart can show up to ${MAX_CHART_ROWS} rows.`,
  multiplicity: "Each charted row must have a multiplicity of one.",
  dimension: "The dimension contains NULL.",
  metric: "The metric contains NULL.",
  duplicate: "The dimension contains repeated values.",
  label: `A chart label exceeds ${MAX_CHART_LABEL_LENGTH} UTF-16 code units.`,
  series_null: "The series contains NULL.",
  series_limit: `The chart can show up to ${MAX_CHART_SERIES} series.`,
};

export function WorkspaceChart({ selection, expired, pin, cuts }: {
  selection: ChartResultSelection; expired: boolean; pin?: string; cuts?: ChartCuts;
}) {
  const [open, setOpen] = useState(false);
  return <details className="panel result-chart" onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>Chart result</summary>
    {open && (selection.state === "ready" ? <>
      <p className="chart-cut">{selection.source === "current" ? "Current preview" : expired ? "Last complete snapshot" : "Pinned snapshot"}
        {" · Commit "}{selection.result.published_commit}{" · Generation "}{selection.result.generation}</p>
      <ChartForResult result={selection.result} pin={pin} cuts={cuts} expired={expired} />
    </> : <p className="chart-cut" role="status">{unavailable[selection.state]}</p>)}
  </details>;
}

function ChartForResult({ result, pin, cuts, expired }: {
  result: MaterializedResult; pin?: string; cuts?: ChartCuts; expired: boolean;
}) {
  const comparisonHelp = useId();
  const [chosenDimension, setChosenDimension] = useState<number>();
  const [chosenMetric, setChosenMetric] = useState<number>();
  const [chosenSeries, setChosenSeries] = useState<number>();
  const [chosenPoint, setChosenPoint] = useState<string>();
  const [comparedPin, setComparedPin] = useState<string>();
  const shownPalette = useRef<{ split?: number; palette: ReadonlyMap<string, number> }>(undefined);
  const { dimensions, metrics, series } = useMemo(() => chartAxes(result.columns), [result.columns]);
  const dimensionsWithMetric = dimensions.filter((candidate) => metrics.some((metric) => metric !== candidate));
  const dimension = chosenDimension ?? dimensionsWithMetric[0] ?? -1;
  const chartMetrics = metrics.filter((candidate) => candidate !== dimension);
  function resolveMetric(axis: number, requested?: number) {
    if (requested !== axis && requested !== undefined && metrics.includes(requested)) return requested;
    return metrics.find((candidate) => candidate !== axis) ?? -1;
  }
  const metric = resolveMetric(dimension, chosenMetric);
  const seriesChoices = series.filter((candidate) => candidate !== dimension && candidate !== metric);
  const split = chosenSeries !== undefined && seriesChoices.includes(chosenSeries) ? chosenSeries : undefined;
  const chart = useMemo(() => makeResultChart(result, dimension, metric, split), [result, dimension, metric, split]);
  const comparing = cuts !== undefined && cuts.before.handle === comparedPin;
  const comparison = useMemo(() => comparing && cuts ? makeChartComparison(cuts, dimension, metric, split) : undefined,
    [comparing, cuts, dimension, metric, split]);
  const legend = "legend" in chart ? chart.legend : undefined;
  const slots = legend && chartPalette(legend, shownPalette.current?.split === split ? shownPalette.current?.palette : undefined);
  const palette = legend?.map(({ value }) => slots!.get(value)!) ?? [];
  useLayoutEffect(() => {
    if (slots) shownPalette.current = { split, palette: slots };
    else if (shownPalette.current?.split !== split) shownPalette.current = undefined;
  }, [slots, split]);
  const selected = "error" in chart ? undefined
    : (chart.points.find((point) => point.id === chosenPoint) ?? chart.points[0]);
  const utcMicros = selected && "kind" in chart && chart.kind === "time" ? `${selected.dimension} µs since Unix epoch` : undefined;

  function option(index: number) {
    const column = result.columns[index]!;
    return <option key={index} value={index}>{column.name} ({column.data_type})</option>;
  }

  function pointLabel(point: ChartPoint) {
    if (!("legend" in chart) || point.series === undefined) return point.label;
    return `${point.label} · ${chart.legend[point.series]!.label}`;
  }

  function chooseAxes(axis: number, requestedMetric?: number) {
    setChosenDimension(axis);
    setChosenMetric(requestedMetric === axis ? undefined : requestedMetric);
    if (chosenSeries === axis || chosenSeries === resolveMetric(axis, requestedMetric)) setChosenSeries(undefined);
    setChosenPoint(undefined);
  }

  const chartError = comparison && "error" in comparison ? comparison : !comparison && "error" in chart ? chart : undefined;
  const errorSide = comparison && "error" in comparison ? comparison.side : undefined;

  if (dimension < 0 || metric < 0) return <p role="status">This result needs a dimension and a separate numeric column.</p>;
  return <>
    <div className="chart-fields">
      <label>Chart dimension<select value={dimension}
        onChange={(event) => chooseAxes(Number(event.currentTarget.value), chosenMetric)}>
        {dimensionsWithMetric.map(option)}
      </select></label>
      <label>Chart metric<select value={metric}
        onChange={(event) => chooseAxes(dimension, Number(event.currentTarget.value))}>
        {chartMetrics.map(option)}
      </select></label>
      {!!seriesChoices.length && <label>Split by<select value={split ?? ""} onChange={(event) => {
        const value = event.currentTarget.value;
        setChosenSeries(value === "" ? undefined : Number(value));
        setChosenPoint(undefined);
      }}><option value="">No split</option>{seriesChoices.map(option)}</select></label>}
    </div>
    {pin && <div className="chart-comparison-action">
      <button type="button" aria-pressed={comparing} aria-disabled={!cuts} aria-describedby={cuts ? undefined : comparisonHelp}
        onClick={() => { if (cuts) setComparedPin(comparing ? undefined : cuts.before.handle); }}>
        Compare chart with current preview
      </button>
      {!cuts && <p id={comparisonHelp} className="chart-message" role="status">
        {expired ? "Open a fresh snapshot to compare." : "Comparison needs a newer complete preview of this generation."}
      </p>}
    </div>}
    {chartError && <p className="chart-message" role="status">
      {errorSide && (errorSide === "pinned" ? "Pinned snapshot. " : "Current preview. ")}
      {chartError.error === "duplicate" && split !== undefined ? "The dimension and series pair repeats." : problem[chartError.error]}
    </p>}
    {cuts && comparison && "points" in comparison && <ChartComparisonFigure comparison={comparison} cuts={cuts} />}
    {!comparison && "kind" in chart && <>
      <figure className="chart-figure">
        <figcaption>{chart.kind === "bars" ? "Category bars" : "UTC time series"} · {chart.points.length} {chart.points.length === 1 ? "row" : "rows"}</figcaption>
        {!!chart.legend.length && <ul className="chart-legend" role="list" aria-label="Chart series">
          {chart.legend.map(({ value, label }, index) => <li key={value}>
            <SeriesSymbol index={palette[index]} /><span>{label}</span>
          </li>)}
        </ul>}
        {chart.kind === "bars" ? <CategoryBars chart={chart} palette={palette} selected={selected} />
          : <TimePlot chart={chart} palette={palette} selected={selected} />}
      </figure>
      {selected && <div className="chart-fields chart-inspect">
        <label>Inspect chart point<select value={selected.id} onChange={(event) => setChosenPoint(event.currentTarget.value)}>
          {chart.points.map((point) => <option key={point.id} value={point.id}>{pointLabel(point)}</option>)}
        </select></label>
        <output className="numeric">
          <span>{pointLabel(selected)} · {selected.value}</span>
          {utcMicros && utcMicros !== selected.label && <small>{utcMicros}</small>}
        </output>
      </div>}
    </>}
  </>;
}

function SeriesSymbol({ index }: { index?: number }) {
  return <span className="chart-symbol" data-series={index} aria-hidden="true" />;
}

function BarTrack({ zero, position, series, side }: { zero: number; position: number; series?: number; side?: "pinned" | "preview" }) {
  return <span aria-hidden="true" className="chart-bar-track">
    <span className="chart-zero" style={{ left: `${zero}%` }} />
    <span className={position < zero ? "chart-bar negative" : "chart-bar"} data-series={series} data-side={side}
      style={{ left: `${Math.min(position, zero)}%`, width: `${Math.abs(position - zero)}%` }} />
  </span>;
}

function CategoryBars({ chart, palette, selected }: {
  chart: Extract<ChartData, { kind: "bars" }>; palette: number[]; selected?: ChartPoint;
}) {
  function bar(point: ChartPoint) {
    const name = point.series === undefined ? point.label : chart.legend[point.series]!.label;
    const slot = point.series === undefined ? undefined : palette[point.series];
    return <li key={point.id} data-selected={point === selected || undefined}>
      <span className="chart-category">{slot !== undefined && <SeriesSymbol index={slot} />}{name}</span>
      <BarTrack zero={chart.zero} position={point.position} series={slot} />
      <span className="numeric chart-value">{point.value}</span>
    </li>;
  }

  if (!chart.legend.length) return <ul className="chart-bars" role="list">{chart.points.map(bar)}</ul>;
  const groups = new Map<string, ChartPoint[]>();
  for (const point of chart.points) {
    const group = groups.get(point.dimension);
    if (group) group.push(point);
    else groups.set(point.dimension, [point]);
  }
  return <ul className="chart-bar-groups" role="list">
    {[...groups].map(([dimension, points]) => <li key={dimension} className="chart-bar-group">
      <p className="chart-group-label">{points[0]!.label}</p>
      <ul className="chart-bars" role="list">{points.map(bar)}</ul>
    </li>)}
  </ul>;
}

export function TimePlot({ chart, palette, selected }: {
  chart: Extract<ChartData, { kind: "time" }>; palette: number[]; selected?: ChartPoint;
}) {
  const first = chart.points[0]!;
  const last = chart.points.at(-1)!;
  const oneTime = first.dimension === last.dimension;
  return <>
    <p className="numeric chart-axis">{chart.minimum === chart.maximum ? "Constant metric · " : ""}{chart.maximum}</p>
    <div className="chart-time-frame" aria-hidden="true"><div className="chart-time">
      {chart.points.map((point) => <span key={point.id} className="chart-time-point"
        data-selected={point === selected || undefined} style={{ left: `${point.time}%`, bottom: `${point.position}%` }}>
        <SeriesSymbol index={point.series === undefined ? undefined : palette[point.series]} />
      </span>)}
    </div></div>
    {chart.minimum !== chart.maximum && <p className="numeric chart-axis">{chart.minimum}</p>}
    <p className="numeric chart-time-range" data-single={oneTime || undefined}>
      <span>{first.label}</span>
      {!oneTime && <span>{last.label}</span>}
    </p>
  </>;
}

function ChartComparisonFigure({ comparison, cuts }: { comparison: ChartDifference; cuts: ChartCuts }) {
  const title = useId();

  function comparisonBar(side: "pinned" | "preview", point?: ChartComparisonValue) {
    return <li>
      <span>{side === "pinned" ? "Pinned" : "Preview"}</span>
      {point ? <BarTrack zero={comparison.zero} position={point.position} side={side} />
        : <span aria-hidden="true" className="chart-bar-track chart-missing" />}
      <span className={point ? "numeric chart-value" : "chart-value"}>{point?.value ?? "Missing"}</span>
    </li>;
  }

  return <figure className="chart-figure chart-difference" aria-labelledby={title}>
    <figcaption id={title}>Before and after · {comparison.points.length} {comparison.points.length === 1 ? "pair" : "pairs"}</figcaption>
    <p className="chart-comparison-cuts">
      Pinned commit {cuts.before.published_commit} · Current preview commit {cuts.after.published_commit}
    </p>
    <ul className="chart-bar-groups" role="list">
      {comparison.points.map((point) => <li key={point.id} className="chart-bar-group chart-difference-row">
        <p className="chart-group-label"><span>{point.label}</span>{point.series !== undefined && <> · <span>{point.series}</span></>}</p>
        <ul className="chart-bars" role="list">
          {comparisonBar("pinned", point.before)}
          {comparisonBar("preview", point.after)}
        </ul>
        <p className="chart-delta">{point.delta !== undefined ? <>Change <span className="numeric">{point.delta}</span></>
          : point.before ? "Removed" : "Added"}</p>
      </li>)}
    </ul>
  </figure>;
}
