async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "b71cec12-f195-4da5-83a4-" + String(number).padStart(12, "0");
  const table = id(1), report = id(2), source = id(3);
  const statusPath = origin + "/api/v1/status";
  const authentication = page.waitForRequest((request) => request.url() === statusPath);
  await button("Refresh").press("Enter");
  const authorization = await (await authentication).headerValue("authorization");

  async function post(route, data) {
    const response = await page.request.post(origin + "/api/v1/" + route, { headers: { Authorization: authorization }, data });
    const result = await response.json();
    if (!response.ok()) throw new Error("Fixture " + route + " failed: " + JSON.stringify(result));
    return result;
  }

  const decimal = "decimal(25,4)";
  await post("catalog/tables", { table_id: table, definition: { name: "readings", primary_key_column_id: id(4), columns: [
    { column_id: id(4), name: "id", type: "int64", nullable: false },
    { column_id: id(5), name: "category", type: "text", nullable: true },
    { column_id: id(6), name: "amount", type: decimal, nullable: true },
    { column_id: id(7), name: "observed_at", type: "timestamp_utc", nullable: false },
  ] } });
  await post("catalog/views", { view_id: report, name: "Readings by category", sql: "SELECT category, amount FROM readings" });
  await post("sources", { source_id: source, definition: { table_id: table, partitions: 1, mode: "versioned" } });

  function row(key, category, amount, time) {
    return [{ type: "int64", value: String(key) }, { type: "text", value: category }, { type: decimal, value: amount },
      { type: "timestamp_utc", value: time }];
  }

  function write(offset, rows) {
    return post("source-batches", { source_id: source, epoch: "1", partition: 0, offset: String(offset),
      events: rows.map((row) => ({ revision: String(offset), change: { op: "upsert", row } })) });
  }

  const before = await write(1, [row(1, "Retail", "-9007199254740993.0001", "-1"),
    row(2, "Business", "9007199254740993.0001", "0"), row(3, "Other", "0.0000", "9")]);
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  const result = page.locator(".result");
  const chart = page.locator(".result-chart");
  const summary = page.getByText("Chart result", { exact: true });
  const at = (commit, generation = 1) => result.getByText(`Commit ${commit} · Generation ${generation}`, { exact: true }).waitFor();
  const chartAt = (commit, source, generation = 1) => chart.getByText(
    `${source} · Commit ${commit} · Generation ${generation}`, { exact: true }).waitFor();
  const point = chart.getByLabel("Inspect chart point");
  await at(before.published_commit);
  let requests = 0;
  const countRequest = (request) => {
    if (request.url().startsWith(origin + "/api/v1/")) requests++;
  };
  page.on("request", countRequest);
  await summary.press("Enter");
  await chartAt(before.published_commit, "Current preview");
  for (const control of [chart.getByLabel("Chart dimension"), chart.getByLabel("Chart metric"), point]) {
    await page.keyboard.press("Tab");
    if (!await control.evaluate((element) => element === document.activeElement)) {
      throw new Error("The chart controls were not reachable in keyboard order.");
    }
  }
  await point.selectOption("Retail");
  await chart.getByText("-9007199254740993.0001", { exact: true }).first().waitFor();
  await chart.getByText('"Retail" · -9007199254740993.0001', { exact: true }).waitFor();
  page.off("request", countRequest);
  if (requests !== 0) throw new Error("Chart controls issued an API request.");
  const fits = await chart.evaluate((element) => element.scrollWidth <= element.clientWidth &&
    document.documentElement.scrollWidth <= window.innerWidth);
  if (!fits) throw new Error("The chart overflowed a 390px viewport.");

  await button("Follow updates").press("Enter");
  await button("Open paged snapshot").press("Enter");
  await chartAt(before.published_commit, "Pinned snapshot");
  const following = page.waitForResponse((response) => response.url() === origin + `/api/v1/views/${report}/snapshot` && response.ok());
  const corrected = await write(2, [row(1, "Retail", "-9007199254740992.0001", "-1")]);
  await following;
  await chartAt(before.published_commit, "Pinned snapshot");
  await at(before.published_commit);
  await chart.getByText('"Retail" · -9007199254740993.0001', { exact: true }).waitFor();
  await button("Close snapshot").press("Enter");
  await at(corrected.published_commit);
  await chartAt(corrected.published_commit, "Current preview");
  await chart.getByText('"Retail" · -9007199254740992.0001', { exact: true }).waitFor();

  const repeated = await write(3, [row(2, "Retail", "9007199254740993.0001", "0")]);
  await at(repeated.published_commit);
  await chart.getByText("The dimension contains repeated values.", { exact: true }).waitFor();
  if (await chart.locator("figure").count()) throw new Error("A duplicate dimension still showed a chart.");
  const nullDimension = await write(4, [row(2, null, "9007199254740993.0001", "0")]);
  await at(nullDimension.published_commit);
  await chart.getByText("The dimension contains NULL.", { exact: true }).waitFor();

  const revised = await post("catalog/view-replacements", { view_id: report, operation_id: id(8), expected_generation: "1",
    expected_commit: nullDimension.published_commit, sql: "SELECT observed_at, amount FROM readings" });
  await button("Refresh").press("Enter");
  await at(revised.published_commit, 2);
  await summary.press("Enter");
  await chartAt(revised.published_commit, "Current preview", 2);
  await chart.getByText("UTC time series · 3 rows", { exact: true }).waitFor();
  await chart.getByText("1969-12-31T23:59:59.999999Z", { exact: true }).first().waitFor();
  const timeCoordinates = await chart.locator(".chart-time-point").evaluateAll((dots) => dots.map((dot) => dot.style.left));
  if (timeCoordinates.join(",") !== "0%,10%,100%") throw new Error("The UTC plot did not use actual elapsed time.");

  const longYear = await write(5, [row(3, "Other", "0.0000", "8640000000000000000")]);
  await button("Refresh").press("Enter");
  await at(longYear.published_commit, 2);
  await chartAt(longYear.published_commit, "Current preview", 2);
  await page.setViewportSize({ width: 320, height: 844 });
  const endpoints = chart.locator(".chart-time-range");
  await endpoints.getByText("+275760-09-13T00:00:00.000000Z", { exact: true }).waitFor();
  const endpointsAligned = await endpoints.evaluate((range) => {
    const [start, end] = [...range.children].map((label) => label.getBoundingClientRect());
    return end.top > start.top && Math.abs(end.right - range.getBoundingClientRect().right) < 2;
  });
  if (!endpointsAligned) throw new Error("The wrapped UTC endpoint did not stay aligned to the end of the time axis.");
  await page.setViewportSize({ width: 390, height: 844 });

  const large = await write(6, Array.from({ length: 100 }, (_, index) => row(index + 4, "Other", "1.0000", String(index + 10))));
  await button("Refresh").press("Enter");
  await at(large.published_commit, 2);
  await chart.getByText("The chart can show up to 48 rows.", { exact: true }).waitFor();
  await button("Open paged snapshot").press("Enter");
  await chart.getByText("This page does not contain the whole pinned result.", { exact: true }).waitFor();
  await button("Next page").press("Enter");
  await result.getByText(/Rows 101–103 of 103 distinct rows/).waitFor();
  await chart.getByText("This page does not contain the whole pinned result.", { exact: true }).waitFor();
  if (await chart.locator("figure").count()) throw new Error("A partial page was charted.");
  return "Verified exact signed chart values, keyboard inspection at 390px, a live correction and stable pin, UTC spacing, generation reset, and partial-page refusal.";
}
