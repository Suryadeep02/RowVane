async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (index) => "8216e279-d785-43f3-b89f-" + String(index).padStart(12, "0");
  const authentication = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const authorization = await (await authentication).headerValue("authorization");
  const http = async (route, data) => {
    const url = origin + "/api/v1/" + route;
    const headers = { Authorization: authorization };
    const reply = data === undefined ? await page.request.get(url, { headers }) : await page.request.post(url, { headers, data });
    const document = await reply.json();
    if (!reply.ok()) throw new Error(route + ": " + JSON.stringify(document));
    return document;
  };
  const table = id(1), source = id(2), first = "9007199254740993.0001", last = "9007199254740995.0003";
  const shape = [["Sample", "int64", false], ["Sector", "text", true], ["Amount", "decimal(28,4)", true]];
  await http("catalog/tables", { table_id: table, definition: {
    name: 'Meter "Readings"', primary_key_column_id: id(3),
    columns: shape.map(([name, type, nullable], index) => ({ column_id: id(index + 3), name, type, nullable })),
  } });
  await http("sources", { source_id: source, definition: { table_id: table, partitions: 1, mode: "versioned" } });
  const batch = (offset, changes) => http("source-batches", {
    source_id: source, epoch: "1", partition: 0, offset, events: changes.map((change) => ({ revision: offset, change })),
  });
  const upsert = (values) => ({ op: "upsert", row: values.map((value, index) => ({ type: shape[index][1], value })) });
  const remove = (value) => ({ op: "delete", key: { type: "int64", value } });
  await batch("1", [
    upsert(["1", "Retail", first]), upsert(["2", "Retail", first]), upsert(["3", "Retail", last]),
    upsert(["4", "Retail", null]), upsert(["5", null, null]), upsert(["6", "Other", "0.0000"]),
  ]);
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  await button("Enable writes in this tab").press("Enter");
  await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();

  const report = page.locator(".report-builder");
  const calculation = report.getByLabel("Report calculation");
  const sql = page.getByLabel("SQL draft");
  const output = page.getByRole("region", { name: "Validated output columns" });
  const recorded = [];
  page.on("request", (request) => {
    if (request.method() !== "GET") recorded.push(request.url());
  });
  await report.locator("summary").press("Enter");
  await report.getByLabel("Report table").selectOption({ label: 'Meter "Readings"' });
  await report.getByRole("group", { name: "Columns to show", exact: true }).getByLabel("Sample").uncheck();
  await report.getByLabel("Show each combination once").check();

  const waitReady = async () => {
    await page.waitForFunction(() => [...document.querySelectorAll("button")].some((element) =>
      element.textContent === "Build view from loaded data" && !element.disabled));
  };
  const build = async (name, expectedSql, columns, editBeforeBuild = false) => {
    const started = recorded.length;
    await button("Use SQL draft").press("Enter");
    if (await sql.inputValue() !== expectedSql || recorded.length !== started) throw new Error("Unexpected draft or draft write for " + name);
    await page.getByLabel("View name").fill(name);
    await button("Validate SQL").press("Enter");
    await output.waitFor();
    await waitReady();
    const fields = await output.locator("tbody tr").evaluateAll((rows) => rows.map((row) => [...row.cells].map((cell) => cell.textContent)));
    if (JSON.stringify(fields) !== JSON.stringify(columns)) throw new Error("Wrong bound result types: " + JSON.stringify(fields));
    const caption = await output.locator("caption").textContent();
    if (!/^Output columns at commit [1-9][0-9]*$/.test(caption)) throw new Error("Output schema is missing the validated commit.");
    if (editBeforeBuild) {
      await sql.fill(expectedSql + "\n");
      await output.waitFor({ state: "detached" });
      if (!(await button("Build view from loaded data").isDisabled())) throw new Error("Edited SQL could build with a stale schema.");
      await button("Use SQL draft").press("Enter");
      await button("Validate SQL").press("Enter");
      await output.waitFor();
      await waitReady();
    }
    const building = page.waitForResponse((reply) => reply.request().method() === "POST" && reply.url().endsWith("/catalog/view-builds"));
    await button("Build view from loaded data").press("Enter");
    const result = await building;
    if (!result.ok()) throw new Error("Failed to build " + name + ": " + (await result.text()));
    await page.getByLabel("Materialized view").locator("option").filter({ hasText: name }).waitFor({ state: "attached" });
    return (await result.json()).view_id;
  };
  const sector = ["Sector", "text", "Yes"];
  const pair = await build("Unique readings", 'SELECT DISTINCT "Sector", "Amount" FROM "Meter ""Readings"""',
    [sector, ["Amount", "decimal(28,4)", "Yes"]], true);
  const views = {};
  for (const [mode, field, expression, alias, kind, nullable] of [
    ["count_distinct", "Count distinct column", 'COUNT(DISTINCT "Amount")', "distinct_count", "int128", "No"],
    ["min", "Minimum column", 'MIN("Amount")', "minimum", "decimal(28,4)", "Yes"],
    ["max", "Maximum column", 'MAX("Amount")', "maximum", "decimal(28,4)", "Yes"],
    ["avg", "Average column", 'AVG("Amount")', "average", "decimal(38,6)", "Yes"],
  ]) {
    await calculation.selectOption(mode);
    const measure = report.getByLabel(field, { exact: true });
    const offered = await measure.locator("option").allTextContents();
    if (offered.join("|") !== (mode === "avg" ? "Sample|Amount" : "Sample|Sector|Amount")) {
      throw new Error("Unexpected aggregate inputs for " + mode + ": " + offered.join("|"));
    }
    await measure.selectOption({ label: "Amount" });
    await report.getByLabel("Group by", { exact: true }).selectOption({ label: "Sector" });
    views[mode] = await build("Readings " + alias, 'SELECT "Sector", ' + expression + ' AS "' + alias
      + '" FROM "Meter ""Readings""" GROUP BY "Sector"', [sector, [alias, kind, nullable]]);
  }

  const exactRows = async (view, expected) => {
    const actual = (await http(`views/${view}/snapshot`)).rows.map((row) =>
      [row.values.map((cell) => cell.value), row.multiplicity]);
    if (JSON.stringify(actual) !== JSON.stringify(expected)) throw new Error("Aggregate rows differed: " + JSON.stringify(actual));
  };
  const grouped = (empty, other, retail) => [[[null, empty], "1"], [["Other", other], "1"], [["Retail", retail], "1"]];
  const expected = async (count, min, max, avg, distinctReadings) => {
    await exactRows(pair, [[[null, null], "1"], [["Other", "0.0000"], "1"],
      ...distinctReadings.map((value) => [["Retail", value], "1"])]);
    await exactRows(views.count_distinct, grouped("0", "1", count));
    await exactRows(views.min, grouped(null, "0.0000", min));
    await exactRows(views.max, grouped(null, "0.0000", max));
    await exactRows(views.avg, grouped(null, "0.000000", avg));
  };
  await expected("2", first, last, "9007199254740993.666833", [null, first, last]);
  await batch("2", [remove("1")]);
  await expected("2", first, last, "9007199254740994.000200", [null, first, last]);
  await batch("3", [remove("2")]);
  await expected("1", last, last, "9007199254740995.000300", [null, last]);
  await batch("4", [remove("3")]);
  await expected("0", null, null, null, [null]);

  const statusPath = origin + "/api/v1/status";
  const mask = async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    const status = await reply.json();
    status.capabilities = status.capabilities.filter((capability) => capability !== "fixed_decimal" && capability !== "counted_aggregates");
    await route.fulfill({ response: reply, json: status });
  };
  await page.route(statusPath, mask);
  await button("Refresh").press("Enter");
  await calculation.getByRole("option", { name: "Average a column unavailable" }).waitFor({ state: "attached" });
  if (!(await button("Use SQL draft").isDisabled())) throw new Error("The unavailable aggregate silently changed the draft.");
  await calculation.selectOption("rows");
  if (!(await button("Use SQL draft").isDisabled())) throw new Error("Distinct rows silently became ordinary rows.");
  const unavailable = report.getByLabel("Distinct rows are unavailable. Clear this option to use the draft.");
  await unavailable.press("Space");
  await unavailable.waitFor({ state: "detached" });
  if (await button("Use SQL draft").isDisabled()) throw new Error("Ordinary rows remained unavailable.");
  await page.unroute(statusPath, mask);
  return "Validated output schema and guided DISTINCT, COUNT DISTINCT, MIN, MAX and exact AVG survived native retractions.";
}
