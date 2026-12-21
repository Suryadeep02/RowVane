async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback sample.");
  page.setDefaultTimeout(8_000);
  const id = (n) => `98eb5642-6047-43a9-ad15-${String(n).padStart(12, "0")}`;
  const [table, source, key, note, notesView, countView] = [1, 2, 3, 4, 5, 6].map(id);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const authRequest = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const authorization = await (await authRequest).headerValue("authorization");
  const headers = { authorization };
  async function request(path, data) {
    const url = `${origin}/api/v1/${path}`;
    const response = data === undefined ? await page.request.get(url, { headers })
      : await page.request.post(url, { headers, data });
    if (!response.ok()) throw new Error(`${path} returned ${response.status()}.`);
    return response.json();
  }
  await request("catalog/tables", { table_id: table, definition: { name: "Checked source", primary_key_column_id: key,
    columns: [{ column_id: key, name: "id", type: "int64", nullable: false },
      { column_id: note, name: "note", type: "text", nullable: false }] } });
  await request("sources", { source_id: source, definition: { mode: "versioned", table_id: table, partitions: 1 } });
  await request("catalog/views", { view_id: notesView, name: "Order notes", sql: 'SELECT id, note FROM "Checked source"' });
  await request("catalog/views", { view_id: countView, name: "Order count", sql: 'SELECT COUNT(*) AS n FROM "Checked source"' });
  const event = (id, revision, value) => ({ revision, change: { op: "upsert", row: [
    { type: "int64", value: id }, { type: "text", value },
  ] } });
  const batch = (offset, events) => ({ source_id: source, epoch: "1", partition: 0, offset, events });
  await request("source-batches", batch("1", [event("1", "4", "first"), event("2", "6", "newer")]));
  const opaque = "Private proposed value \r\n stays out of the result";
  const proposed = batch("2", [event("1", "4", "first"), event("2", "5", "older"), event("3", "8", opaque)]);
  const before = await request("status");
  const path = `${origin}/api/v1/source-batches/check`;
  const sent = [];
  page.on("request", (request) => {
    if (request.url() === path) sent.push(request);
  });
  await button("Workspace").click();
  await button("Refresh").click();
  await page.getByLabel("Materialized view").getByRole("option", { name: "Order notes" }).waitFor({ state: "attached" });
  await button("Sources").click();
  await button("Refresh").click();
  const summary = page.locator(".source-details > summary")
    .filter({ hasText: new RegExp(`^Checked source$|^Source ${source}$`) });
  await summary.click();
  await button("Check a source batch").click();
  const panel = page.getByRole("region", { name: "Check a source batch", exact: true });
  const file = panel.getByLabel("Batch JSON file");
  const action = panel.getByRole("button", { name: "Check batch", exact: true });
  const report = panel.getByLabel("Report for this check");
  const choose = (value) => file.setInputFiles({ name: "batch.json", mimeType: "application/json",
    buffer: Buffer.from(JSON.stringify(value)) });
  await choose({ ...proposed, source_id: id(7) });
  await action.click();
  await panel.getByRole("alert").getByText("The file names a different source.").waitFor();
  if (sent.length) throw new Error("A file for another source left the tab.");

  await choose(proposed);
  await report.selectOption(notesView);
  await action.focus();
  await page.keyboard.press("Enter");
  await panel.getByText(`Proposed batch · Checked commit ${before.published_commit}`, { exact: true }).waitFor();
  const list = panel.getByRole("region", { name: "Event outcomes" });
  const checked = await list.locator("tbody td").allTextContents();
  if (checked.join(",") !== "Duplicate,Stale,Applied") throw new Error("The browser reordered outcomes.");
  if ((await panel.textContent())?.includes(opaque)) throw new Error("The result exposed a row value.");
  if (sent.length !== 1 || await sent[0].headerValue("x-rowvane-write-epoch")) throw new Error("The browser used write authority.");
  await panel.getByText("1 distinct result row changed. 1 row added and 0 rows removed, counting duplicates.", { exact: true }).waitFor();
  const checkedBody = sent[0].postDataJSON();
  if (checkedBody.report_impact.view_id !== notesView || checkedBody.report_impact.generation !== "1" || "report_impact" in checkedBody.request) {
    throw new Error("The report selector was not scoped to the read-only check.");
  }
  const still = await request(`sources/${source}/partitions/0`);
  if (still.high_water !== "1" || still.published_commit !== before.published_commit) {
    throw new Error("Checking the batch advanced the source.");
  }

  let heldResponse, releaseResponse, finishResponse;
  const held = new Promise((resolve) => { heldResponse = resolve; });
  const release = new Promise((resolve) => { releaseResponse = resolve; });
  const finished = new Promise((resolve) => { finishResponse = resolve; });
  await page.route(path, async (route) => {
    const response = await route.fetch();
    heldResponse(response.status());
    await release;
    await route.fulfill({ response }).catch(() => {});
    finishResponse();
  }, { times: 1 });
  await action.click();
  if (await held !== 200) throw new Error("Could not hold a genuine source check.");
  try {
    await choose(batch("8", proposed.events));
  } finally {
    releaseResponse();
  }
  await finished;
  await action.click();
  await panel.getByRole("alert").getByText("The offset must follow the last accepted offset for this partition.").waitFor();
  if (await list.count()) throw new Error("The previous file's held response replaced the current check.");

  await choose(proposed);
  await report.selectOption(countView);
  await action.click();
  await panel.getByText("2 distinct result rows changed. 1 row added and 1 row removed, counting duplicates.", { exact: true }).waitFor();
  await report.selectOption(notesView);
  await panel.getByText(/distinct result rows changed/).waitFor({ state: "hidden" });
  await action.click();
  await panel.getByText("1 distinct result row changed. 1 row added and 0 rows removed, counting duplicates.", { exact: true }).waitFor();

  const published = await request("source-batches", proposed);
  await button("Refresh").click();
  await panel.getByText("A newer commit is available.", { exact: true }).waitFor();
  await panel.getByText(/distinct result row/).waitFor({ state: "hidden" });
  await choose(proposed);
  await action.click();
  await panel.getByText(`Already committed at ${published.receipt.commit} · Checked commit ${published.published_commit}`,
    { exact: true }).waitFor();
  if ((await list.locator("tbody td").allTextContents()).join(",") !== checked.join(",")) {
    throw new Error("The retained receipt differed from the proposed outcomes.");
  }
  if (await panel.getByText(/distinct result row/).count()) throw new Error("A retained receipt produced a new report impact.");
  return "Checked a saved batch and its selected report before publication, discarded a held reply, and verified the exact retained receipt.";
}
