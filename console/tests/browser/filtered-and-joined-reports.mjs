async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (index) => "62a4acd1-3df3-41c9-aa99-" + String(index).padStart(12, "0");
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
  const salesName = 'Sales "Live"', labelName = 'Labels "Current"';
  const sales = id(1), labels = id(2), salesSource = id(3), labelSource = id(4);
  const salesColumns = [
    ["Record", "int64", false], ["Client", "text", true], ["Units", "int64", true],
    ["Label", "text", true], ["Active", "bool", true],
  ];
  const labelColumns = [["Client", "text", false], ["Label", "text", true]];
  for (const [table, source, name, columns, first] of [
    [sales, salesSource, salesName, salesColumns, 10],
    [labels, labelSource, labelName, labelColumns, 20],
  ]) {
    await http("catalog/tables", { table_id: table, definition: {
      name, primary_key_column_id: id(first),
      columns: columns.map(([name, type, nullable], index) => ({ column_id: id(first + index), name, type, nullable })),
    } });
    await http("sources", { source_id: source, definition: { table_id: table, partitions: 1, mode: "versioned" } });
  }
  const batch = (source, offset, changes) => http("source-batches", {
    source_id: source, epoch: "1", partition: 0, offset, events: changes.map((change) => ({ revision: offset, change })),
  });
  const typed = (columns, values) => ({
    op: "upsert", row: values.map((value, index) => ({ type: columns[index][1], value })),
  });
  const exact = "O'Reilly\nNorth";
  const sold = (record, client, units, label, active) => typed(salesColumns, [record, client, units, label, active]);
  await batch(salesSource, "1", [
    sold("1", "Z", "9007199254740993", exact, true),
    sold("2", "A", "9007199254740992", exact, false),
    sold("3", null, "9223372036854775807", null, true),
    sold("4", "A", "8", "", true),
  ]);
  await batch(labelSource, "1", [typed(labelColumns, ["A", "Alpha"])]);
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  await button("Enable writes in this tab").press("Enter");
  await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();

  const report = page.locator(".report-builder");
  const sql = page.getByLabel("SQL draft");
  const picked = page.getByLabel("Materialized view");
  const writes = [];
  page.on("request", (request) => {
    if (request.method() !== "GET" && !request.url().includes("/queries/validate")) writes.push(request.url());
  });
  const build = async (name, expectedSql) => {
    const before = writes.length;
    await button("Use SQL draft").press("Enter");
    if (await sql.inputValue() !== expectedSql || !(await sql.evaluate((element) => document.activeElement === element))) {
      throw new Error("The draft syntax or keyboard focus differed for " + name);
    }
    if (writes.length !== before) throw new Error("Loading the SQL draft submitted a write.");
    await page.getByLabel("View name").fill(name);
    await button("Validate SQL").press("Enter");
    await page.waitForFunction(() => [...document.querySelectorAll("button")].some((element) =>
      element.textContent === "Build view from loaded data" && !element.disabled));
    const response = page.waitForResponse((reply) =>
      reply.request().method() === "POST" && reply.url().endsWith("/catalog/view-builds"));
    await button("Build view from loaded data").press("Enter");
    const reply = await response;
    if (!reply.ok()) throw new Error("View build failed for " + name + ": " + (await reply.text()));
    const view = await reply.json();
    await picked.locator("option").filter({ hasText: name }).waitFor({ state: "attached" });
    return view.view_id;
  };
  const rows = async (view, expected) => {
    const actual = (await http(`views/${view}/snapshot`)).rows.map((row) =>
      [row.values.map((cell) => cell.value), row.multiplicity]);
    if (JSON.stringify(actual) !== JSON.stringify(expected)) throw new Error("Unexpected exact report rows " + JSON.stringify(actual));
  };

  await report.locator("summary").press("Enter");
  await report.getByLabel("Report table").selectOption({ label: salesName });
  const projection = report.getByRole("group", { name: "Columns to show", exact: true });
  for (const name of ["Client", "Units", "Active"]) await projection.getByLabel(name, { exact: true }).uncheck();
  const add = report.getByRole("button", { name: "Add filter", exact: true });
  const filter = (number) => report.getByRole("group", { name: "Filter " + number, exact: true });
  await add.press("Enter");
  await filter(1).getByLabel("Column", { exact: true }).and(page.locator(":focus")).waitFor();
  await page.keyboard.press("Tab");
  await filter(1).getByLabel("Condition", { exact: true }).and(page.locator(":focus")).waitFor();
  await filter(1).getByLabel("Column", { exact: true }).selectOption({ label: "Units" });
  await filter(1).getByLabel("Condition", { exact: true }).selectOption("ge");
  await filter(1).getByLabel("Value", { exact: true }).fill("9223372036854775808");
  if (!(await button("Use SQL draft").isDisabled())) throw new Error("The filter accepted an overflowing integer.");
  await filter(1).getByLabel("Value", { exact: true }).fill("9007199254740993");
  await add.press("Enter");
  await filter(2).getByLabel("Column", { exact: true }).and(page.locator(":focus")).waitFor();
  await filter(2).getByLabel("Column", { exact: true }).selectOption({ label: "Label" });
  await filter(2).getByLabel("Value", { exact: true }).fill(exact);
  await add.press("Enter");
  await filter(3).getByLabel("Column", { exact: true }).and(page.locator(":focus")).waitFor();
  await filter(3).getByLabel("Column", { exact: true }).selectOption({ label: "Active" });
  const choices = await filter(3).getByLabel("Condition", { exact: true }).locator("option").allTextContents();
  if (choices.join("|") !== "Equals|Does not equal|Is NULL|Is not NULL") throw new Error("BOOL offered incompatible ordering.");
  const fits = () => report.evaluate((field) => field.scrollWidth <= field.clientWidth + 1 &&
    document.documentElement.scrollWidth <= innerWidth + 1);
  if (!(await fits())) throw new Error("The filters overflow a 390px viewport.");
  const filtered = await build("Filtered sales", 'SELECT "Record", "Label" FROM "Sales ""Live""" '
    + 'WHERE "Units" >= 9007199254740993 AND "Label" = \'O\'\'Reilly\nNorth\' AND "Active" = TRUE');
  await rows(filtered, [[["1", exact], "1"]]);
  await batch(salesSource, "2", [
    sold("1", "Z", "9007199254740993", exact, false), sold("2", "A", "9007199254740993", exact, true),
  ]);
  await rows(filtered, [[["2", exact], "1"]]);
  await button("Refresh").press("Enter");

  await filter(1).getByRole("button", { name: "Remove filter 1", exact: true }).press("Enter");
  await filter(1).getByLabel("Column", { exact: true }).and(page.locator(":focus")).waitFor();
  await filter(2).getByRole("button", { name: "Remove filter 2", exact: true }).press("Enter");
  await filter(1).getByLabel("Column", { exact: true }).and(page.locator(":focus")).waitFor();
  await filter(1).getByLabel("Condition", { exact: true }).selectOption("is_null");
  if (await filter(1).getByLabel("Value", { exact: true }).count()) throw new Error("A NULL test still asks for a literal.");
  await report.getByLabel("Report calculation").selectOption("count");
  const nullCount = await build("Missing labels", 'SELECT COUNT(*) AS "row_count" FROM "Sales ""Live""" WHERE "Label" IS NULL');
  await rows(nullCount, [[["1"], "1"]]);
  await filter(1).getByRole("button", { name: "Remove filter 1", exact: true }).press("Enter");
  await add.and(page.locator(":focus")).waitFor();
  await add.press("Enter");
  await filter(1).getByLabel("Column", { exact: true }).and(page.locator(":focus")).waitFor();
  await report.getByLabel("Report table").selectOption({ label: labelName });
  if (await filter(1).count()) throw new Error("Changing tables kept a filter for the previous schema.");

  await report.getByLabel("Report calculation").selectOption("join");
  await report.getByLabel("Left table", { exact: true }).selectOption({ label: salesName });
  await report.getByLabel("Right table", { exact: true }).selectOption({ label: labelName });
  const leftKey = report.getByLabel("Left table key", { exact: true });
  const rightKey = report.getByLabel("Right table key", { exact: true });
  const leftKeys = await leftKey.locator("option").allTextContents();
  if (leftKeys.join("|") !== "Client · text|Label · text") throw new Error("The builder offered an incompatible join key.");
  await leftKey.selectOption({ label: "Client · text" });
  await rightKey.selectOption({ label: "Client · text" });
  const leftProjection = report.getByRole("group", { name: "Left table columns to show", exact: true });
  const rightProjection = report.getByRole("group", { name: "Right table columns to show", exact: true });
  for (const name of ["Client", "Units", "Active"]) await leftProjection.getByLabel(name, { exact: true }).uncheck();
  await rightProjection.getByLabel("Client", { exact: true }).uncheck();
  if (!(await fits())) throw new Error("The join controls overflow a 390px viewport.");
  const selection = 'SELECT left_table."Record" AS "Record", left_table."Label" AS "left_Label", right_table."Label" AS "right_Label"';
  const from = (join) => ' FROM "Sales ""Live""" AS left_table ' + join
    + ' JOIN "Labels ""Current""" AS right_table ON left_table."Client" = right_table."Client"';
  await report.getByLabel("Rows to keep").selectOption("left");
  const left = await build("Sales with optional labels", selection + from("LEFT"));
  await rows(left, [[["1", exact, null], "1"], [["2", exact, "Alpha"], "1"], [["3", null, null], "1"], [["4", "", "Alpha"], "1"]]);
  await report.getByLabel("Rows to keep").selectOption("inner");
  const inner = await build("Matched sales", selection + from("INNER"));
  await rows(inner, [[["2", exact, "Alpha"], "1"], [["4", "", "Alpha"], "1"]]);
  await report.getByLabel("Rows to keep").selectOption("left");
  await add.press("Enter");
  await filter(1).getByLabel("Column", { exact: true }).selectOption({ label: "Right table · Client" });
  await filter(1).getByLabel("Condition", { exact: true }).selectOption("is_null");
  const unmatched = await build("Unmatched sales", selection + from("LEFT") + ' WHERE right_table."Client" IS NULL');
  await rows(unmatched, [[["1", exact, null], "1"], [["3", null, null], "1"]]);
  await filter(1).getByRole("button", { name: "Remove filter 1", exact: true }).press("Enter");
  await report.getByLabel("Joined report calculation").selectOption("count");
  await report.getByLabel("Group by joined column").selectOption({ label: "Right table · Label" });
  const grouped = await build("Counts by current label",
    'SELECT right_table."Label" AS "Label", COUNT(*) AS "row_count"' + from("LEFT") + ' GROUP BY right_table."Label"');
  await rows(grouped, [[[null, "2"], "1"], [["Alpha", "2"], "1"]]);
  const changed = await batch(labelSource, "2", [
    typed(labelColumns, ["Z", "Zeta"]), { op: "delete", key: { type: "text", value: "A" } },
  ]);
  await rows(left, [[["1", exact, "Zeta"], "1"], [["2", exact, null], "1"], [["3", null, null], "1"], [["4", "", null], "1"]]);
  await rows(inner, [[["1", exact, "Zeta"], "1"]]);
  await rows(unmatched, [[["2", exact, null], "1"], [["3", null, null], "1"], [["4", "", null], "1"]]);
  await rows(grouped, [[[null, "3"], "1"], [["Zeta", "1"], "1"]]);
  await button("Refresh").press("Enter");
  await page.locator(".result").getByText(`Commit ${changed.published_commit} · Generation 1`, { exact: true }).waitFor();
  return "Exact filtered, left, inner and grouped join reports followed corrections and NULL transitions.";
}
