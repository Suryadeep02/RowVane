async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "97e85d81-b898-4ec2-9553-" + String(number).padStart(12, "0");
  const table = id(1), source = id(2), view = id(3);
  const auth = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const authorization = await (await auth).headerValue("authorization");
  async function post(route, data) {
    const response = await page.request.post(origin + "/api/v1/" + route, { headers: { Authorization: authorization }, data });
    const result = await response.json();
    if (!response.ok()) throw new Error("Fixture " + route + " failed: " + JSON.stringify(result));
    return result;
  }

  const decimal = "decimal(25,4)";
  await post("catalog/tables", { table_id: table, definition: { name: "sales", primary_key_column_id: id(10), columns: [
    { column_id: id(10), name: "id", type: "int64", nullable: false },
    { column_id: id(11), name: "category", type: "text", nullable: false },
    { column_id: id(12), name: "amount", type: decimal, nullable: false },
  ] } });
  await post("sources", { source_id: source, definition: { table_id: table, mode: "versioned", partitions: 1 } });
  await post("catalog/views", { view_id: view, name: "Sales by category", sql: "SELECT category, amount FROM sales" });
  const key = (value) => ({ type: "int64", value });
  const upsert = (id, name, value) => ({ op: "upsert", row: [key(id), { type: "text", value: name }, { type: decimal, value }] });
  const write = (offset, changes) => post("source-batches", { source_id: source, epoch: "1", partition: 0, offset,
    events: changes.map((change) => ({ revision: offset, change })) });
  const debit = "-9007199254740993.0001", credit = "9007199254740993.0001";
  const initial = await write("1", [upsert("1", "Changed", debit), upsert("2", "Removed", "0.0000"), upsert("3", "Equal", "1.0000")]);
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  const chart = page.locator(".result-chart");
  const result = page.locator(".result");
  const summary = chart.getByText("Chart result", { exact: true });
  const compare = button("Compare chart with current preview");
  const cut = (commit, generation = 1) => `Commit ${commit} · Generation ${generation}`;
  const at = (commit, generation) => result.getByText(cut(commit, generation), { exact: true }).waitFor();
  const snapshot = origin + `/api/v1/views/${view}/snapshot`;
  await at(initial.published_commit);
  await summary.press("Enter");
  await button("Follow updates").press("Enter");
  await button("Open paged snapshot").press("Enter");
  await chart.getByText(`Pinned snapshot · ${cut(initial.published_commit)}`, { exact: true }).waitFor();
  if (await compare.count() && !await compare.isDisabled()) throw new Error("The same cut enabled a before/after comparison.");

  const reading = page.waitForResponse((response) => response.url() === snapshot && response.ok());
  const changed = await write("2", [upsert("1", "Changed", credit), { op: "delete", key: key("2") }, upsert("4", "Added", "0.0000")]);
  await reading;
  await compare.waitFor();
  let reads = 0;
  const observe = (request) => { if (request.url().startsWith(origin + "/api/v1/")) reads++; };
  page.on("request", observe);
  await compare.press("Enter");
  const difference = chart.getByRole("figure", { name: "Before and after · 4 pairs" });
  await difference.getByText(`Pinned commit ${initial.published_commit} · Current preview commit ${changed.published_commit}`, { exact: true }).waitFor();
  const changedRow = difference.locator(".chart-difference-row").filter({ has: page.getByText('"Changed"', { exact: true }) });
  await changedRow.getByText(debit, { exact: true }).waitFor();
  await changedRow.getByText(credit, { exact: true }).waitFor();
  await changedRow.getByText("Change 18014398509481986.0002", { exact: true }).waitFor();
  const sharedScale = await changedRow.locator(".chart-zero").evaluateAll((marks) => marks.every((mark) => mark.style.left === "50%"));
  if (!sharedScale) throw new Error("The pinned and current bars did not share their zero baseline.");
  for (const [label, side] of [["Added", "pinned"], ["Removed", "preview"]]) {
    const row = difference.locator(".chart-difference-row").filter({ has: page.getByText(`"${label}"`, { exact: true }) });
    await row.getByText("0.0000", { exact: true }).waitFor();
    await row.getByText("Missing", { exact: true }).waitFor();
    if (await row.locator(`.chart-bar[data-side="${side}"]`).count()) throw new Error("A missing side showed a zero bar.");
  }
  await at(initial.published_commit);
  await result.getByText('"Removed"', { exact: true }).waitFor();
  page.off("request", observe);
  if (reads) throw new Error("Comparing already checked chart results issued an API request.");
  if (!await chart.evaluate((panel) => panel.scrollWidth <= panel.clientWidth && document.documentElement.scrollWidth <= innerWidth)) {
    throw new Error("The comparison overflowed at 390px.");
  }

  await page.route(snapshot, (route) => route.fulfill({ status: 413, contentType: "application/json",
    json: { error: { code: "SNAPSHOT_LIMIT" } } }), { times: 1 });
  const limited = await write("3", [upsert("1", "Changed", "1.0000")]);
  await page.getByText("This result exceeds the whole snapshot limit.", { exact: true }).waitFor();
  await difference.waitFor({ state: "detached" });
  await at(initial.published_commit);
  if (!await compare.count() || !await compare.isDisabled() || !await compare.evaluate((el) => el === document.activeElement)) {
    throw new Error("Losing a complete preview removed keyboard focus from the comparison control.");
  }
  await compare.press("Enter");
  if (await difference.count()) throw new Error("The disabled comparison control could still be activated.");
  await button("Refresh").press("Enter");
  await difference.getByText(`Pinned commit ${initial.published_commit} · Current preview commit ${limited.published_commit}`, { exact: true }).waitFor();
  const replacement = await post("catalog/view-replacements", { view_id: view, operation_id: id(30), expected_generation: "1",
    expected_commit: limited.published_commit, sql: "SELECT id, amount FROM sales" });
  await button("Refresh").press("Enter");
  await difference.waitFor({ state: "detached" });
  if (!await compare.isDisabled()) throw new Error("A replacement generation could still be compared against the pin.");
  await at(initial.published_commit);
  await button("Close snapshot").press("Enter");
  await at(replacement.published_commit, 2);
  return "Verified before/after chart cuts, exact signed changes, missing versus zero, a stable pin, and refusal of limited or changed-generation previews.";
}
