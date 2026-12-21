async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8000);
  await page.setViewportSize({ width: 320, height: 780 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const requests = [];
  page.on("request", (request) => {
    if (request.method() !== "GET" || new URL(request.url()).origin !== origin) requests.push(request.url());
  });
  await button("Help").press("Enter");
  const question = page.getByLabel("What are you trying to do?");
  await question.fill("Which columns differ in a PostgreSQL audit?");
  await question.press("Enter");
  await button("Open audit evidence").press("Enter");
  await page.waitForFunction(() => document.activeElement === document.querySelector("#postgres-audit > summary"));

  const id = (value) => "69ee5ed2-06ca-47d9-9a68-" + String(value).padStart(12, "0");
  const cut = { instance_id: id(1), run_id: id(2), published_commit: "9007199254740993" };
  const identity = { ...cut, feed_id: id(3), table_id: id(4), schema: "inventory_feed",
    outbox_head: "20", confirmed_position: "20", rowvane_offset: "20" };
  const difference = { ...identity, state: "different", postgres_rows: "4", rowvane_rows: "4",
    rows: { equal: "1", changed: "2", postgres_only: "1", rowvane_only: "1" },
    column_differences: [{ column: "quantity", changed_rows: "2" }, { column: "note", changed_rows: "1" }] };
  const pending = { ...identity, feed_id: id(5), table_id: id(6), schema: "delivery_feed", state: "delivery_pending",
    outbox_head: "21" };
  const evidence = page.locator("#postgres-audit");
  const load = (value) => evidence.getByLabel("PostgreSQL audit report file").setInputFiles({
    name: "audit.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(value)),
  });
  await load({ format_version: "1", ...cut, state: "delivery_pending", feeds: [difference, pending] });
  await evidence.getByRole("heading", { name: "Waiting for delivery", exact: true }).waitFor();
  await page.waitForFunction(() => document.activeElement?.textContent === "Waiting for delivery");
  await evidence.getByText(`Recorded at commit ${cut.published_commit}.`, { exact: true }).waitFor();
  const inventory = evidence.getByRole("region", { name: "inventory_feed" });
  await inventory.getByText("PostgreSQL only", { exact: true }).waitFor();
  await inventory.getByText("RowVane only", { exact: true }).waitFor();
  const columns = inventory.getByRole("table", { name: "Differences by column", exact: true });
  if (await columns.isVisible()) throw new Error("Column counts crowded the initial audit summary.");
  await inventory.getByText("Show changed columns", { exact: true }).press("Enter");
  const quantity = columns.getByRole("row", { name: "quantity 2", exact: true });
  await quantity.waitFor();
  await columns.getByRole("row", { name: "note 1", exact: true }).waitFor();
  await evidence.getByRole("region", { name: "delivery_feed" })
    .getByText(/Check source delivery/).waitFor();

  const old = { ...difference };
  delete old.column_differences;
  await load(old);
  await evidence.getByText(/see which mapped columns differed/).waitFor();
  if (await columns.isVisible()) throw new Error("An older audit reused stale column counts.");
  await load({ ...difference, rows: { ...difference.rows, equal: "10" } });
  await evidence.getByRole("alert").getByText(/valid RowVane PostgreSQL audit report/).waitFor();
  if (await evidence.getByRole("heading", { name: "Differences found" }).count()) {
    throw new Error("An invalid audit retained the prior result.");
  }
  const matched = { ...identity, schema: "w".repeat(63), scope: "key_range", state: "matched", postgres_rows: "4", rowvane_rows: "4",
    rows: { equal: "4", changed: "0", postgres_only: "0", rowvane_only: "0" } };
  const nextCommit = (BigInt(cut.published_commit) + 1n).toString();
  const ranges = { format_version: "1", scope: "adjacent_key_ranges", state: "cuts_differ", single_cut: false,
    same_observed_positions: false, range_count: 2, completed_ranges: 2, ranges: [
      { ...matched, range_number: 1, open_start: true, open_end: false },
      { ...matched, range_number: 2, open_start: false, open_end: true, published_commit: nextCommit },
    ] };
  await load(ranges);
  await evidence.getByRole("heading", { name: "Ranges matched at different positions", exact: true }).waitFor();
  await evidence.getByText(/Each range was read at its own PostgreSQL snapshot/).waitFor();
  if (await evidence.getByText("Recorded commit", { exact: true }).first().isVisible()) throw new Error("Range details crowded the initial summary.");
  await evidence.getByText("Range 2 · Rows matched", { exact: true }).press("Enter");
  await evidence.getByText(nextCommit, { exact: true }).waitFor();
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth))
    throw new Error("A range with a long schema or wide position overflowed the viewport.");
  if (await evidence.getByText(cut.published_commit, { exact: true }).isVisible()) throw new Error("The unopened range showed details.");
  if (await evidence.getByText(/Recorded at commit/).count()) throw new Error("Independent range reports claimed a single cut.");
  await load({ ...ranges, single_cut: true });
  await evidence.getByRole("alert").getByText(/valid RowVane PostgreSQL audit report/).waitFor();
  if (await evidence.getByRole("heading", { name: "Ranges matched at different positions" }).count())
    throw new Error("A forged single-cut report retained previous evidence.");
  await button("Clear audit report").press("Enter");
  await page.waitForFunction(() => document.activeElement?.id === "postgres-audit-file");
  if (requests.length || await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("The audit report wrote to the workspace, contacted a service, or overflowed the viewport.");
  }
  return "Grouped and adjacent range audits stayed local, opened from Help by keyboard, and showed independent range details only on request.";
}
