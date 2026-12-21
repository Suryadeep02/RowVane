async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an empty disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "082500be-15ce-40b1-b7de-" + String(number).padStart(12, "0");
  const inventory = origin + "/api/v1/sources";
  const authenticated = page.waitForRequest((request) => request.url() === inventory + "?key-capacity=yes");
  await button("Sources").click();
  const headers = { Authorization: await (await authenticated).headerValue("authorization") };
  const readStatus = async () => {
    const reply = await page.request.get(origin + "/api/v1/status", { headers });
    if (!reply.ok()) throw new Error("Could not verify the fixture cut.");
    return reply.json();
  };
  const post = async (route, data, expected) => {
    const reply = await page.request.post(origin + "/api/v1/" + route, { headers, data });
    const body = await reply.json();
    if (expected ? reply.ok() || body.error?.code !== expected : !reply.ok())
      throw new Error(route + " returned " + reply.status() + " " + JSON.stringify(body));
    return body;
  };
  const tableName = 'Events "UTC"';
  const timestampName = 'Recorded "at"';
  const amountName = 'Amount "USD"';
  const amountType = "decimal(25,4)";
  const debit = "-9007199254740993.0001";
  const credit = "9007199254740997.0004";
  const correctedCredit = "9007199254740995.0003";
  const define = async (tableId, name, firstColumn, nullable) => post("catalog/tables", {
    table_id: id(tableId),
    definition: { name, primary_key_column_id: id(firstColumn), columns: [
      { column_id: id(firstColumn), name: "id", type: "int64", nullable: false },
      { column_id: id(firstColumn + 1), name: timestampName, type: "timestamp_utc", nullable },
      { column_id: id(firstColumn + 2), name: "Optional time", type: "timestamp_utc", nullable: true },
      { column_id: id(firstColumn + 3), name: "Region", type: "text", nullable: true },
      { column_id: id(firstColumn + 4), name: amountName, type: amountType, nullable: true },
    ] },
  });
  const source = id(4);
  await define(1, tableName, 11, false);
  await define(2, "Unbound events", 21, false);
  await define(3, "Optional events", 31, true);
  await post("sources", { source_id: source, definition: { table_id: id(1), mode: "versioned", partitions: 1 } });
  await post("sources", { source_id: id(5), definition: { table_id: id(3), mode: "versioned", partitions: 1 } });
  const time = (value) => ({ type: "timestamp_utc", value });
  const event = (key, revision, at, region, amount) => ({
    revision,
    change: { op: "upsert", row: [{ type: "int64", value: key }, time(at), time(null),
      { type: "text", value: region }, { type: amountType, value: amount }] },
  });
  const submit = (offset, events, expected) => post("source-batches",
    { source_id: source, epoch: "1", partition: 0, offset, events }, expected);
  const watermark = (sequence, value) => post("source-controls", {
    source_id: source, epoch: "1", partition: 0, sequence, expected_offset: "3",
    action: { op: "advance_watermark", watermark: time(value) },
  });
  await submit("1", [event("1", "1", "1000000", "East", debit), event("2", "1", "2000000", "West", credit)]);
  await button("Workspace").click();
  await button("Refresh").click();
  await button("Enable writes in this tab").click();
  await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();

  const report = page.locator(".report-builder");
  const calculation = report.getByLabel("Report calculation");
  const draft = page.getByLabel("SQL draft");
  const useDraft = button("Use SQL draft");
  let reads = 0;
  page.on("request", (request) => { if (request.url() === inventory && request.method() === "GET") reads++; });
  await report.locator("summary").press("Enter");
  await calculation.selectOption("count");
  if (reads !== 0) throw new Error("Ordinary reports requested source inventory.");
  await page.route(inventory, async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    const body = await reply.json();
    await route.fulfill({ response: reply, json: { ...body, run_id: id(90) } });
  }, { times: 1 });
  await calculation.selectOption("window_count");
  await report.getByRole("alert").getByText("Could not check registered sources.").waitFor();
  if (reads !== 1 || await useDraft.count()) throw new Error("A mismatched inventory enabled a draft.");
  await button("Retry source check").press("Enter");
  const tables = report.getByLabel("Report table");
  const timestamps = report.getByLabel("UTC timestamp column");
  await tables.waitFor();
  if ((await tables.locator("option").allTextContents()).join("|") !== tableName ||
      (await timestamps.locator("option").allTextContents()).join("|") !== timestampName)
    throw new Error("The window form offered an unbound, nullable or non-timestamp field.");
  if (!await report.evaluate((panel) => panel.scrollWidth <= panel.clientWidth + 1))
    throw new Error("The window report form overflows at 390 px.");

  const beforeDraft = (await readStatus()).published_commit;
  await report.getByLabel("Window width (seconds)").fill("0");
  if (await useDraft.isEnabled()) throw new Error("A zero window width enabled drafting.");
  await report.getByLabel("Window width (seconds)").fill("60");
  await report.getByLabel("Allowed lateness (seconds)").fill("5");
  await report.getByLabel("Retention (seconds)").fill("4");
  if (await useDraft.isEnabled()) throw new Error("Retention shorter than lateness enabled drafting.");
  await report.getByLabel("Retention (seconds)").fill("120");
  const readsBeforeCollapse = reads;
  await report.locator("summary").press("Enter");
  await report.locator("button").filter({ hasText: /^Use SQL draft$/ }).waitFor({ state: "detached" });
  await readStatus();
  if (reads !== readsBeforeCollapse) throw new Error("A collapsed report requested source inventory.");
  await report.locator("summary").press("Enter");
  await useDraft.waitFor();
  if (await report.getByLabel("Allowed lateness (seconds)").inputValue() !== "5" ||
      await report.getByLabel("Retention (seconds)").inputValue() !== "120")
    throw new Error("Collapsing the report reset its window settings.");
  await useDraft.press("Enter");
  const key = 'TUMBLE_START("Recorded ""at""", 60000000, 0, 5000000, 120000000)';
  const sql = 'SELECT ' + key + ' AS "window_start", COUNT(*) AS "row_count" FROM "Events ""UTC""" GROUP BY ' + key;
  if (await draft.inputValue() !== sql || !await draft.evaluate((input) => document.activeElement === input))
    throw new Error("Window controls did not produce the exact editable SQL.");
  if ((await readStatus()).published_commit !== beforeDraft) throw new Error("Drafting advanced the published cut.");

  await page.getByLabel("View name").fill("Event count by minute");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit " + beforeDraft, { exact: true }).waitFor();
  await button("Build view from loaded data").press("Enter");
  const result = page.locator(".result");
  const checkRows = async (commit, expected) => {
    await result.getByText("Commit " + commit + " · Generation 1", { exact: true }).waitFor();
    const rows = await result.locator("tbody tr").evaluateAll((row) =>
      row.map((item) => Array.from(item.querySelectorAll("td"), (cell) => cell.innerText).join(",")));
    if (rows.join("|") !== expected) throw new Error("Wrong window result at " + commit + ": " + rows.join("|"));
  };
  const countCommit = String(BigInt(beforeDraft) + 1n);
  await checkRows(countCommit, "0,2,1");
  const views = page.getByLabel("Materialized view");
  const countView = await views.inputValue();
  const group = report.getByLabel("Group by", { exact: true });
  await group.selectOption({ label: "Region" });
  await useDraft.press("Enter");
  if (await draft.inputValue() !== 'SELECT ' + key + ' AS "window_start", "Region", COUNT(*) AS "row_count" FROM "Events ""UTC""" GROUP BY ' + key + ', "Region"')
    throw new Error("Grouped window count draft lost its category.");

  await calculation.selectOption("window_sum");
  const measure = report.getByLabel("Sum column", { exact: true });
  await measure.waitFor();
  if ((await measure.locator("option").allTextContents()).join("|") !== "id|" + amountName)
    throw new Error("The window SUM did not restrict measures to numeric columns.");
  await measure.selectOption({ label: amountName });
  await report.getByLabel("Allowed lateness (seconds)").fill("5");
  await report.getByLabel("Retention (seconds)").fill("120");

  const statusPath = origin + "/api/v1/status";
  const maskDecimal = async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    const status = await reply.json();
    status.capabilities = status.capabilities.filter((capability) => capability !== "fixed_decimal");
    await route.fulfill({ response: reply, json: status });
  };
  await page.route(statusPath, maskDecimal);
  await button("Refresh").click();
  await measure.getByRole("option", { name: "Column unavailable", exact: true }).waitFor({ state: "attached" });
  if (await useDraft.isEnabled()) throw new Error("An unavailable decimal measure silently changed the draft.");
  await page.unroute(statusPath, maskDecimal);
  await button("Refresh").click();
  await measure.getByRole("option", { name: amountName, exact: true }).waitFor({ state: "attached" });
  await useDraft.press("Enter");
  const sum = 'SUM("Amount ""USD""") AS "total" FROM "Events ""UTC""" GROUP BY ' + key;
  if (await draft.inputValue() !== 'SELECT ' + key + ' AS "window_start", ' + sum)
    throw new Error("Window SUM was not available without a category.");
  await group.selectOption({ label: "Region" });
  await useDraft.press("Enter");
  if (await draft.inputValue() !== 'SELECT ' + key + ' AS "window_start", "Region", ' + sum + ', "Region"' ||
      (await readStatus()).published_commit !== countCommit)
    throw new Error("Grouped SUM draft was incorrect or advanced the cut.");
  await page.getByLabel("View name").fill("Revenue by minute and region");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit " + countCommit, { exact: true }).waitFor();
  await button("Build view from loaded data").press("Enter");
  await checkRows(String(BigInt(countCommit) + 1n), `0,"East",${debit},1|0,"West",${credit},1`);
  const sumView = await views.inputValue();
  const chart = page.locator(".result-chart");
  await chart.getByText("Chart result", { exact: true }).press("Enter");
  await chart.getByLabel("Split by").selectOption({ label: "Region (text)" });
  await chart.getByText("UTC time series · 2 rows", { exact: true }).waitFor();
  const westPoint = '1970-01-01T00:00:00.000000Z · "West"';
  await chart.getByLabel("Inspect chart point").selectOption({ label: westPoint });
  await chart.getByText(westPoint + " · " + credit, { exact: true }).waitFor();

  const correction = await submit("2", [event("2", "2", "61000000", "West", correctedCredit)]);
  await button("Refresh").click();
  await checkRows(correction.published_commit, `0,"East",${debit},1|60000000,"West",${correctedCredit},1`);
  const movedPoint = '1970-01-01T00:01:00.000000Z · "West"';
  await chart.getByLabel("Inspect chart point").selectOption({ label: movedPoint });
  await chart.getByText(movedPoint + " · " + correctedCredit, { exact: true }).waitFor();
  await views.selectOption(countView);
  await checkRows(correction.published_commit, "0,1,1|60000000,1,1");
  await views.selectOption(sumView);
  await checkRows(correction.published_commit, `0,"East",${debit},1|60000000,"West",${correctedCredit},1`);
  const nullGroup = await submit("3", [event("3", "1", "4000000", "No revenue", null)]);
  await button("Refresh").click();
  await checkRows(nullGroup.published_commit, `0,"East",${debit},1|0,"No revenue",NULL,1|60000000,"West",${correctedCredit},1`);
  await chart.getByText("Chart result", { exact: true }).press("Enter");
  await chart.getByLabel("Split by").selectOption({ label: "Region (text)" });
  await chart.getByText("The metric contains NULL.", { exact: true }).waitFor();
  if (await chart.locator("figure").count()) throw new Error("The chart omitted a NULL-only sum group.");
  const final = await watermark("1", "65000000");
  await submit("4", [event("1", "2", "3000000", "East", "0.0000")], "WINDOW_FINAL");
  if ((await readStatus()).published_commit !== final.published_commit)
    throw new Error("A late correction advanced the committed cut.");
  const expired = await watermark("2", "180000000");
  await button("Refresh").click();
  await checkRows(expired.published_commit, `60000000,"West",${correctedCredit},1`);
  await chart.getByText("UTC time series · 1 row", { exact: true }).waitFor();
  await chart.getByText(movedPoint + " · " + correctedCredit, { exact: true }).waitFor();
  await views.selectOption(countView);
  await checkRows(expired.published_commit, "60000000,1,1");
  return "Drafted and built quoted COUNT and SUM window reports, checked source and decimal eligibility, exact grouped totals and chart points, NULL, correction, finality, and expiry.";
}
