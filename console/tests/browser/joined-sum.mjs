async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 320, height: 840 });
  const id = (index) => "e876f2ce-67a3-4e76-b76b-" + String(index).padStart(12, "0");
  const button = (name) => page.getByRole("button", { name, exact: true });
  const authenticated = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const authorization = await (await authenticated).headerValue("authorization");
  async function http(route, data) {
    const headers = { Authorization: authorization };
    const url = origin + "/api/v1/" + route;
    const reply = data === undefined ? await page.request.get(url, { headers }) : await page.request.post(url, { headers, data });
    if (!reply.ok()) throw new Error(`Synthetic fixture ${route} returned ${reply.status()}.`);
    return reply.json();
  }
  const facts = id(1), dimensions = id(2), factSource = id(3), dimensionSource = id(4);
  const factColumns = [["id", "int64", false], ["client", "text", true], ["amount", "decimal(28,2)", true], ["units", "int64", true]];
  const dimensionColumns = [["id", "int64", false], ["client", "text", true], ["label", "text", false]];
  for (const [table, source, name, columns, first] of [
    [facts, factSource, "Sales totals", factColumns, 10], [dimensions, dimensionSource, "Current labels", dimensionColumns, 20],
  ]) {
    await http("catalog/tables", { table_id: table, definition: { name, primary_key_column_id: id(first),
      columns: columns.map(([name, type, nullable], index) => ({ column_id: id(first + index), name, type, nullable })) } });
    await http("sources", { source_id: source, definition: { table_id: table, partitions: 1, mode: "versioned" } });
  }
  const batch = (source, offset, columns, rows) => http("source-batches", { source_id: source, epoch: "1", partition: 0, offset,
    events: rows.map((values) => ({ revision: offset, change: { op: "upsert", row: values.map((value, index) => ({ type: columns[index][1], value })) } })) });
  await batch(factSource, "1", factColumns, [
    ["1", "A", "12345678901234567890.34", "9007199254740993"], ["2", "A", "0.66", "-1"], ["3", "B", null, null],
    ["4", "C", "2.00", "8"], ["5", null, "3.50", "11"],
  ]);
  await batch(dimensionSource, "1", dimensionColumns, [
    ["1", "A", "Alpha"], ["2", "A", "Alpha"], ["3", "B", "Beta"], ["4", "Z", "Zeta"],
  ]);
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  await button("Enable writes in this tab").press("Enter");
  await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
  const report = page.locator(".report-builder");
  await report.locator("summary").press("Enter");
  await report.getByLabel("Report calculation").selectOption("join");
  await report.getByLabel("Left table", { exact: true }).selectOption({ label: "Sales totals" });
  await report.getByLabel("Right table", { exact: true }).selectOption({ label: "Current labels" });
  const leftKey = report.getByLabel("Left table key", { exact: true });
  const rightKey = report.getByLabel("Right table key", { exact: true });
  await leftKey.selectOption({ label: "client · text" });
  await rightKey.selectOption({ label: "client · text" });
  await report.getByLabel("Joined report calculation").selectOption("sum");
  const measure = report.getByLabel("Left table sum column");
  if ((await measure.locator("option").allTextContents()).join("|") !== "id · int64|amount · decimal(28,2)|units · int64")
    throw new Error("SUM offered a non-numeric or right-side field.");
  await measure.selectOption({ label: "amount · decimal(28,2)" });
  await report.getByLabel("Rows to keep").selectOption("left");
  await report.getByLabel("Group by joined column").selectOption({ label: "Right table · label" });
  const inline = report.getByRole("region", { name: "Joined total check" });
  const multiplication = inline.getByText(/2 left rows have multiple matches, contributing 2 extra copies/);
  const route = origin + "/api/v1/relationships/check?fanout=yes";
  const check = inline.getByRole("button", { name: "Check selected join", exact: true });
  const waitMultiplication = async (stage) => {
    try { await multiplication.waitFor(); }
    catch { throw new Error(`${stage}: ${await inline.innerText()}`); }
  };
  const before = (await http("status")).published_commit;
  await check.press("Enter");
  await waitMultiplication("Initial join check");
  await inline.getByText(/2 left rows have no match.*left join keeps/).waitFor();
  if ((await http("status")).published_commit !== before) throw new Error("A join check published a commit.");
  if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1)) throw new Error("Joined SUM overflows a narrow layout.");

  // Hold a real read reply while changing the key. A late response must not regain the old scope.
  let release;
  const delayed = new Promise((resolve) => { release = resolve; });
  let captured;
  const received = new Promise((resolve) => { captured = resolve; });
  await page.route(route, async (intercepted) => {
    const reply = await intercepted.fetch();
    captured();
    await delayed;
    await intercepted.fulfill({ response: reply }).catch(() => {});
  }, { times: 1 });
  await check.press("Enter");
  await received;
  await rightKey.selectOption({ label: "label · text" });
  release();
  await check.waitFor();
  if (await multiplication.count()) throw new Error("A stale join check survived key editing.");
  await rightKey.selectOption({ label: "client · text" });
  await check.press("Enter");
  await waitMultiplication("Rechecked selected key");
  const sum = 'SELECT right_table."label" AS "label", SUM(left_table."amount") AS "total" FROM "Sales totals" AS left_table LEFT JOIN "Current labels" AS right_table ON left_table."client" = right_table."client" GROUP BY right_table."label"';
  await button("Use SQL draft").press("Enter");
  const sql = page.getByLabel("SQL draft");
  if (await sql.inputValue() !== sum || !await sql.evaluate((element) => document.activeElement === element))
    throw new Error("Joined SUM SQL or keyboard focus changed.");
  await page.getByLabel("View name").fill("Exact joined sales total");
  await button("Validate SQL").press("Enter");
  const build = button("Build view from loaded data");
  await build.waitFor();
  await page.waitForFunction(() => [...document.querySelectorAll("button")].some((element) => element.textContent === "Build view from loaded data" && !element.disabled));
  const registered = page.waitForResponse((reply) => reply.url().endsWith("/catalog/view-builds") && reply.ok());
  await build.press("Enter");
  const view = (await (await registered).json()).view_id;
  const readRows = async () => (await http(`views/${view}/snapshot`)).rows.map((row) => [row.values.map((cell) => cell.value), row.multiplicity]);
  const expected = [[[null, "5.50"], "1"], [["Alpha", "24691357802469135782.00"], "1"], [["Beta", null], "1"]];
  if (JSON.stringify(await readRows()) !== JSON.stringify(expected)) throw new Error("Native grouped decimal sum did not preserve exact values and NULLs.");

  // A new dimension row changes the cut and the materialized result. The prior counts must disappear.
  const oldCut = (await http("status")).published_commit;
  await page.locator(".result").getByText(`Commit ${oldCut} · Generation 1`, { exact: true }).waitFor();
  await check.press("Enter");
  await waitMultiplication("Rechecked after building report");
  let releaseOldCut;
  const delayedOldCut = new Promise((resolve) => { releaseOldCut = resolve; });
  let capturedOldCut;
  const receivedOldCut = new Promise((resolve) => { capturedOldCut = resolve; });
  await page.route(route, async (intercepted) => {
    const reply = await intercepted.fetch();
    capturedOldCut();
    await delayedOldCut;
    await intercepted.fulfill({ response: reply }).catch(() => {});
  }, { times: 1 });
  await check.press("Enter");
  await receivedOldCut;
  const changed = await batch(dimensionSource, "2", dimensionColumns, [["5", "C", "Gamma"]]);
  // The observed trace advances even while the manually displayed result is still pinned to the previous cut.
  const observed = (commit) => page.locator("#trace-live .trace-list button").filter({ hasText: new RegExp(`^Commit ${commit} ·`) }).first();
  await observed(changed.published_commit).waitFor({ state: "attached" });
  releaseOldCut();
  await multiplication.waitFor({ state: "detached" });
  await inline.getByRole("alert").getByText(/Data advanced while checking/).waitFor();
  await check.press("Enter");
  await waitMultiplication("Rechecked after new commit");
  await inline.getByText(/1 left row has no match/).waitFor();
  const next = [[[null, "3.50"], "1"], [["Alpha", "24691357802469135782.00"], "1"], [["Beta", null], "1"], [["Gamma", "2.00"], "1"]];
  if (JSON.stringify(await readRows()) !== JSON.stringify(next)) throw new Error("Joined SUM failed to follow a source correction.");
  const more = await batch(dimensionSource, "3", dimensionColumns, [["6", "A", "Alpha"]]);
  await observed(more.published_commit).waitFor({ state: "attached" });
  await multiplication.waitFor({ state: "detached" });
  await check.press("Enter");
  await inline.getByText(/2 left rows have multiple matches, contributing 4 extra copies/).waitFor();
  return "Joined SUM generated exact decimal SQL, checked duplicate and missing matches, discarded stale reads, and preserved native NULL and correction results.";
}
