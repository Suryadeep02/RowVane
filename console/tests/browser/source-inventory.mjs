async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an empty disposable loopback RowVane workspace.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const read = "**/api/v1/sources?key-capacity=yes";
  const summary = page.getByRole("region", { name: "Source inventory" });
  const at = (commit) => summary.getByText("Source inventory at commit " + commit + ".", { exact: true }).waitFor();
  const fixtureId = (index) => "48900000-0000-4000-8000-" + String(index).padStart(12, "0");
  const firstRead = page.waitForRequest((request) => request.method() === "GET" && request.url() === origin + "/api/v1/sources?key-capacity=yes");
  await button("Sources").press("Enter");
  await page.setViewportSize({ width: 390, height: 844 });
  await at("0");
  await summary.getByText("No sources registered.", { exact: true }).waitFor();
  const authorization = await (await firstRead).headerValue("authorization");
  if (!authorization?.startsWith("Bearer ")) throw new Error("The source read did not use the local capability.");
  const post = async (path, data) => {
    const response = await page.request.post(origin + "/api/v1/" + path, { headers: { Authorization: authorization }, data });
    const reply = await response.json();
    if (!response.ok()) throw new Error("Fixture request failed: " + path + " " + JSON.stringify(reply));
    return reply;
  };
  for (const [index, name, mode, retention] of [
    [1, "Orders", "arrival_order", "keep_rows"], [2, "Devices", "versioned", "window_only"],
  ]) {
    const tableId = fixtureId(index + 2);
    const columnId = fixtureId(index + 4);
    await post("catalog/tables", {
      table_id: tableId,
      definition: { name, primary_key_column_id: columnId,
        columns: [{ column_id: columnId, name: "id", type: "int64", nullable: false }] },
    });
    await post("sources", {
      source_id: fixtureId(index), definition: { table_id: tableId, partitions: 2, mode, retention },
    });
  }

  await button("Workspace").click();
  await button("Refresh").click();
  await page.getByRole("combobox", { name: "Source table", exact: true }).getByRole("option", { name: "Devices" })
    .waitFor({ state: "attached" });
  await button("Sources").press("Enter");
  await at("4");
  const details = (name) => page.locator(".source-details").filter({
    has: page.locator("summary").filter({ hasText: new RegExp("^" + name + "$") }),
  });
  const orders = details("Orders");
  const devices = details("Devices");
  await orders.locator("summary").press("Enter");
  await devices.locator("summary").press("Enter");
  await page.getByRole("region", { name: "Orders partitions", exact: true }).waitFor();
  await page.getByRole("region", { name: "Devices partitions", exact: true }).waitFor();
  await orders.getByText("Arrival order", { exact: true }).waitFor();
  await devices.getByText("Versioned", { exact: true }).waitFor();
  await devices.getByText("Window only", { exact: true }).waitFor();
  await devices.getByText("0 / 100,000", { exact: true }).waitFor();
  await devices.getByText("100,000", { exact: true }).waitFor();
  if (await orders.getByRole("region", { name: "Source key capacity" }).count()) throw new Error("Arrival-order source reported a key capacity.");
  const rows = async (panel) => panel.locator("tbody tr").evaluateAll((elements) =>
    elements.map((element) => Array.from(element.cells, (cell) => cell.innerText).join(",")));
  if ((await rows(orders)).join("|") !== "0,0,0,Open|1,0,0,Open") throw new Error("Unexpected empty source positions.");
  if (!await orders.evaluate((panel) => panel.scrollWidth <= panel.clientWidth + 1))
    throw new Error("Source details overflow the 390 px layout.");

  const source = fixtureId(1);
  const batch = (offset) => post("source-batches", {
    source_id: source, epoch: "1", partition: 0, offset: String(offset),
    events: [{ revision: null, change: { op: "upsert", row: [{ type: "int64", value: String(offset) }] } }],
  });
  await batch(1);
  let noteHeld;
  const held = new Promise((resolve) => { noteHeld = resolve; });
  let releaseOld;
  const allowed = new Promise((resolve) => { releaseOld = resolve; });
  let noteDone;
  const done = new Promise((resolve) => { noteDone = resolve; });
  let captured = false;
  let earlier;
  const delayed = async (route) => {
    if (captured) return route.continue();
    captured = true;
    const reply = await route.fetch({ maxRedirects: 0 });
    const body = await reply.json();
    noteHeld(body);
    await allowed;
    try {
      await route.fulfill({ status: reply.status(), contentType: "application/json", json: body });
    } catch (error) {
      if (!String(error).includes("Route is already handled")) throw error;
    } finally {
      noteDone();
    }
  };
  await page.route(read, delayed);
  await button("Refresh").press("Enter");
  try {
    const first = await held;
    earlier = first;
    if (first.published_commit !== "5" || first.sources[0].partitions[0].high_water !== "1")
      throw new Error("The held response did not represent the expected older cut.");
    await batch(2);
    for (const [sequence, action] of [
      ["1", { op: "advance_watermark", watermark: { type: "timestamp_utc", value: "10" } }],
      ["2", { op: "end_partition" }],
    ]) {
      await post("source-controls", { source_id: source, epoch: "1", partition: 1, sequence, expected_offset: "0", action });
    }
    await button("Refresh").press("Enter");
    await at("8");
  } finally {
    releaseOld();
  }
  await done;
  await page.unroute(read, delayed);
  await at("8");
  if ((await rows(orders)).join("|") !== "0,2,0,Open|1,0,2,Ended")
    throw new Error("The source inventory mixed partition positions from different cuts.");

  await page.route(read, (route) => route.fulfill({
    contentType: "application/json", json: earlier,
  }), { times: 1 });
  await button("Refresh").press("Enter");
  await summary.getByRole("alert").getByText(/Showing the last checked inventory/).waitFor();
  await at("8");

  await page.route(read, (route) => route.fulfill({
    status: 503, contentType: "application/json", json: { error: { code: "NOT_READY" } },
  }), { times: 1 });
  const failed = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/sources?key-capacity=yes" && reply.status() === 503);
  await button("Refresh").press("Enter");
  await failed;
  await summary.getByRole("alert").getByText(/Showing the last checked inventory/).waitFor();
  await at("8");
  return "Verified an empty inventory, mixed source modes, exact live positions, cancellation, and a stale error fallback in the installed console.";
}
