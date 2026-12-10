async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "24599a63-e1f4-4db1-879d-" + String(number).padStart(12, "0");
  const table = id(1), source = id(2), timeReport = id(3), barsReport = id(4), rawReport = id(5), axesReport = id(6);
  const auth = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const authorization = await (await auth).headerValue("authorization");
  async function post(route, data) {
    const reply = await page.request.post(origin + "/api/v1/" + route, { headers: { Authorization: authorization }, data });
    const result = await reply.json();
    if (!reply.ok()) throw new Error("Fixture " + route + " failed: " + JSON.stringify(result));
    return result;
  }

  const amount = "decimal(25,4)";
  const types = ["int64", "text", "text", amount, "timestamp_utc"];
  const columns = ["id", "category", "region", "amount", "seen_at"].map((name, index) => ({
    column_id: id(index + 11), name, type: types[index], nullable: name === "region",
  }));
  await post("catalog/tables", { table_id: table, definition: {
    name: "readings", primary_key_column_id: columns[0].column_id, columns,
  } });
  await post("sources", { source_id: source, definition: { table_id: table, mode: "versioned", partitions: 1 } });
  const bucket = "TUMBLE_START(seen_at, 10, 0, 0, 1000000)";
  const views = [
    [timeReport, "Revenue by window and region",
      `SELECT ${bucket} AS bucket, region, SUM(amount) AS revenue FROM readings GROUP BY ${bucket}, region`],
    [barsReport, "Revenue by category and region",
      "SELECT category, region, SUM(amount) AS revenue FROM readings GROUP BY category, region"],
    [rawReport, "Original readings", "SELECT seen_at, region, amount FROM readings"],
    [axesReport, "Reading identifiers", "SELECT category, id AS reading_id, id AS series_id, amount FROM readings"],
  ];
  for (const [view_id, name, sql] of views) await post("catalog/views", { view_id, name, sql });

  const debit = "-9007199254740993.0001";
  const changedDebit = "-9007199254740992.0001";
  const credit = "9007199254740997.0004";
  function write(offset, rows) {
    return post("source-batches", { source_id: source, epoch: "1", partition: 0, offset: String(offset),
      events: rows.map((values) => ({ revision: String(offset), change: { op: "upsert", row:
        values.map((value, index) => ({ type: types[index], value })) } })) });
  }
  const initial = await write(1, [["1", "Retail", "East", debit, "1"], ["2", "Retail", "West", debit, "2"],
    ["3", "Business", "West", credit, "31"]]);
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  const view = page.getByLabel("Materialized view");
  const chart = page.locator(".result-chart");
  const summary = chart.getByText("Chart result", { exact: true });
  const split = chart.getByLabel("Split by");
  const point = chart.getByLabel("Inspect chart point");
  const tableResult = page.locator(".result");
  const labelAt = (commit, generation = 1) => `Commit ${commit} · Generation ${generation}`;
  const tableAt = (commit, generation) => tableResult.getByText(labelAt(commit, generation), { exact: true }).waitFor();
  const chartAt = (commit, source = "Current preview", generation) =>
    chart.getByText(`${source} · ${labelAt(commit, generation)}`, { exact: true }).waitFor();
  const selectView = async (viewId, commit) => {
    await view.selectOption(viewId);
    await tableAt(commit);
    await summary.press("Enter");
    await chartAt(commit);
  };
  const splitByRegion = () => split.selectOption({ label: "region (text)" });
  const firstTime = "1970-01-01T00:00:00.000000Z";
  const lastTime = "1970-01-01T00:00:00.000030Z";
  const choice = (time, region) => `${time} · "${region}"`;
  const showPoint = async (time, region, value) => {
    await point.selectOption({ label: choice(time, region) });
    await chart.getByText(`${choice(time, region)} · ${value}`, { exact: true }).waitFor();
  };

  await selectView(timeReport, initial.published_commit);
  await chart.getByText("The dimension contains repeated values.", { exact: true }).waitFor();
  await splitByRegion();
  await chart.getByText("UTC time series · 3 rows", { exact: true }).waitFor();
  const legend = chart.getByRole("list", { name: "Chart series" });
  if ((await legend.getByRole("listitem").allTextContents()).join("|") !== '"East"|"West"') {
    throw new Error("The legend did not name both report series.");
  }
  const markers = await chart.locator(".chart-time-point").evaluateAll((dots) => dots.map((dot) => {
    const mark = dot.querySelector(".chart-symbol");
    const style = getComputedStyle(mark);
    return [dot.style.left, dot.style.bottom, mark.dataset.series, style.borderRadius, style.backgroundColor];
  }));
  if (markers.length !== 3 || markers[0][0] !== "0%" || markers[1][0] !== "0%" || markers[2][0] !== "100%" ||
      markers[0][1] !== markers[1][1] || markers[0][2] === markers[1][2] || markers[0][3] === markers[1][3] ||
      markers[0][4] === markers[1][4]) {
    throw new Error("Coincident values moved, did not show distinct shapes, or filled a missing bucket.");
  }
  if (await point.locator("option").count() !== 3) throw new Error("The chart invented a point for the sparse bucket.");
  await showPoint(firstTime, "East", debit);
  await showPoint(firstTime, "West", debit);
  const marker = chart.locator(".chart-time-point[data-selected] .chart-symbol");
  if (await marker.getAttribute("data-series") !== "1") throw new Error("Inspection did not highlight the selected coincident mark.");
  await showPoint(lastTime, "West", credit);

  await button("Follow updates").press("Enter");
  await button("Open paged snapshot").press("Enter");
  await chartAt(initial.published_commit, "Pinned snapshot");
  const pending = page.waitForResponse((response) => response.url().endsWith(`/views/${timeReport}/snapshot`) && response.ok());
  const correction = await write(2, [["1", "Retail", "East", changedDebit, "1"]]);
  await pending;
  await chartAt(initial.published_commit, "Pinned snapshot");
  await showPoint(firstTime, "East", debit);
  await button("Close snapshot").press("Enter");
  await chartAt(correction.published_commit);
  await showPoint(firstTime, "East", changedDebit);
  await showPoint(firstTime, "West", debit);

  const newLast = await write(3, [["1", "Retail", "Zenith", changedDebit, "1"]]);
  await chartAt(newLast.published_commit);
  if (await marker.getAttribute("data-series") !== "1" ||
      await point.locator("option:checked").textContent() !== choice(firstTime, "West")) {
    throw new Error("The selected series changed its style or identity as a prior series left.");
  }
  const newFirst = await write(4, [["1", "Retail", "Central", changedDebit, "1"]]);
  await chartAt(newFirst.published_commit);
  if (await marker.getAttribute("data-series") !== "1") throw new Error("Adding an earlier series recolored the retained one.");

  await selectView(barsReport, newFirst.published_commit);
  await splitByRegion();
  await chart.getByText("Category bars · 3 rows", { exact: true }).waitFor();
  const retail = chart.locator(".chart-bar-group").filter({ has: page.getByText('"Retail"', { exact: true }) });
  await retail.locator(".chart-bar").last().waitFor();
  if (await retail.locator(".chart-bar").count() !== 2 || await chart.locator(".chart-bar-group").count() !== 2) {
    throw new Error("Missing bars were added to a sparse category or the rows were not grouped.");
  }
  if (!await chart.evaluate((panel) => panel.scrollWidth <= panel.clientWidth)) throw new Error("Series controls overflowed.");

  await selectView(axesReport, newFirst.published_commit);
  await split.selectOption({ label: "series_id (int64)" });
  const dimensions = chart.getByLabel("Chart dimension");
  await dimensions.selectOption({ label: "reading_id (int64)" });
  await dimensions.selectOption({ label: "category (text)" });
  if (await split.inputValue() !== "") throw new Error("Changing axes brought back an ineligible split.");

  const duplicate = await write(5, [["4", "Retail", "Central", "1.0000", "1"]]);
  await selectView(rawReport, duplicate.published_commit);
  await splitByRegion();
  await chart.getByText("The dimension and series pair repeats.", { exact: true }).waitFor();
  const nullSeries = await write(6, [["4", "Retail", null, "1.0000", "3"]]);
  await button("Refresh").press("Enter");
  await tableAt(nullSeries.published_commit);
  await chart.getByText("The series contains NULL.", { exact: true }).waitFor();
  const fifth = await write(7, [["4", "Retail", "North", "1.0000", "3"], ["5", "Retail", "South", "2.0000", "4"],
    ["6", "Retail", "East", "3.0000", "5"]]);
  await button("Refresh").press("Enter");
  await tableAt(fifth.published_commit);
  await chart.getByText("The chart can show up to 4 series.", { exact: true }).waitFor();
  if (await chart.locator("figure").count()) throw new Error("The chart showed a subset of a refused result.");

  const replacement = await post("catalog/view-replacements", { view_id: rawReport, operation_id: id(70), expected_generation: "1",
    expected_commit: fifth.published_commit, sql: "SELECT id, amount FROM readings" });
  await button("Refresh").press("Enter");
  await tableAt(replacement.published_commit, 2);
  await summary.press("Enter");
  await chartAt(replacement.published_commit, "Current preview", 2);
  await chart.getByText("Category bars · 6 rows", { exact: true }).waitFor();
  if (await split.count()) throw new Error("Replacement inherited an unavailable series setting.");
  return "Verified split UTC and category charts, coincident and sparse buckets, exact decimal corrections, pin stability, refusals and generation reset.";
}
