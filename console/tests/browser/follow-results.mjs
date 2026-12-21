async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "c4cb51cb-6e34-4ea3-952a-" + String(number).padStart(12, "0");
  const statusPath = origin + "/api/v1/status";
  const authenticated = page.waitForRequest((request) => request.url() === statusPath);
  await button("Refresh").press("Enter");
  const authorization = await (await authenticated).headerValue("authorization");
  const post = async (route, data) => {
    const reply = await page.request.post(origin + "/api/v1/" + route, { headers: { Authorization: authorization }, data });
    const result = await reply.json();
    if (!reply.ok()) throw new Error("Fixture " + route + " failed: " + JSON.stringify(result));
    return result;
  };
  const table = id(1), key = id(2), amount = id(3), source = id(4), view = id(5);
  await post("catalog/tables", { table_id: table, definition: {
    name: "items", primary_key_column_id: key, columns: [
      { column_id: key, name: "id", type: "int64", nullable: false },
      { column_id: amount, name: "amount", type: "int64", nullable: false },
    ],
  } });
  await post("catalog/views", { view_id: view, name: "Amounts", sql: "SELECT id, amount FROM items" });
  await post("catalog/views", { view_id: id(6), name: "Total", sql: "SELECT SUM(amount) AS total FROM items" });
  await post("sources", { source_id: source, definition: { table_id: table, partitions: 1, mode: "versioned" } });
  const update = (offset, value) => post("source-batches", {
    source_id: source, epoch: "1", partition: 0, offset,
    events: [{ revision: offset, change: { op: "upsert", row: [
      { type: "int64", value: "1" }, { type: "int64", value },
    ] } }],
  });
  const initial = await update("1", "5");
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  const views = page.getByLabel("Materialized view");
  await views.selectOption({ label: "Amounts" });
  const result = page.locator(".result");
  const checkRows = async (commit, expected) => {
    await result.getByText("Commit " + commit + " · Generation 1", { exact: true }).waitFor();
    const cells = await result.locator("tbody td").allTextContents();
    if (cells.join(",") !== expected) throw new Error("Unexpected rows at " + commit + ": " + cells.join(","));
  };
  await checkRows(initial.published_commit, "1,5,1");
  const follow = button("Follow updates");
  await follow.press("Enter");
  if (await follow.getAttribute("aria-pressed") !== "true") throw new Error("The follow option did not enable.");
  const snapshot = origin + "/api/v1/views/" + view + "/snapshot";
  const stream = (url) => url.pathname === "/api/v1/events";
  let reads = 0, streams = 0, writes = 0;
  page.on("request", (request) => {
    if (request.url() === snapshot) reads++;
    if (stream(new URL(request.url()))) streams++;
    if (request.method() === "POST" && /\/api\/v1\/(source-batches|transactions|catalog\/)/.test(request.url())) writes++;
  });
  const seen = (receipt) => page.locator(".trace-list button").filter({
    hasText: "Commit " + receipt.commit_id + " · Data batch committed",
  }).waitFor({ state: "attached" });
  function holdSnapshot() {
    let receive;
    let send;
    const held = new Promise((resolve) => { receive = resolve; });
    const ready = new Promise((resolve) => { send = resolve; });
    return { held, send, intercept: async (route) => {
      const reply = await route.fetch({ maxRedirects: 0 });
      receive(await reply.json());
      await ready;
      await route.fulfill({ response: reply }).catch(() => {});
    } };
  }
  const burst = holdSnapshot();
  await page.route(snapshot, burst.intercept, { times: 1 });
  const first = await update("2", "15");
  if ((await burst.held).published_commit !== first.published_commit)
    throw new Error("The fixture did not hold the first completed read.");
  await update("3", "25");
  const latest = await update("4", "35");
  try {
    await seen(latest);
    if (reads !== 1) throw new Error("Follow started overlapping snapshot reads.");
  } finally {
    burst.send();
  }
  await checkRows(latest.published_commit, "1,35,1");
  if (reads !== 2 || streams || writes) throw new Error("Follow did not coalesce the burst on the existing stream.");

  await button("Open paged snapshot").press("Enter");
  await page.getByText("Pinned snapshot at commit " + latest.published_commit + ", generation 1.", { exact: true }).waitFor();
  const caughtUp = page.waitForResponse((response) => response.url() === snapshot && response.ok());
  const withPin = await update("5", "45");
  await caughtUp;
  await checkRows(latest.published_commit, "1,35,1");
  await button("Prepare export").press("Enter");
  await button("Prepare CSV").press("Enter");
  const downloading = page.waitForEvent("download");
  await page.getByRole("link", { name: "Download CSV", exact: true }).press("Enter");
  const download = await downloading;
  const parts = [];
  for await (const chunk of await download.createReadStream()) parts.push(chunk);
  const csv = Buffer.concat(parts).toString("utf8");
  await download.delete();
  if (csv !== "id,amount,rowvane_multiplicity\r\n1,35,1\r\n") throw new Error("The pinned export used a newer cut.");
  await button("Close snapshot").press("Enter");
  await checkRows(withPin.published_commit, "1,45,1");

  await follow.press("Enter");
  const beforeOff = reads;
  const afterOff = await update("6", "55");
  await seen(afterOff);
  await checkRows(withPin.published_commit, "1,45,1");
  if (reads !== beforeOff) throw new Error("Disabling follow still fetched a snapshot.");
  await button("Refresh").press("Enter");
  await checkRows(afterOff.published_commit, "1,55,1");
  await follow.press("Enter");

  await page.route(snapshot, async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    const body = await reply.json();
    await route.fulfill({ response: reply, json: { ...body, run_id: id(7) } });
  }, { times: 1 });
  const wrong = await update("7", "65");
  await page.getByText("Could not refresh this report. Refresh to continue following.", { exact: true }).waitFor();
  await checkRows(afterOff.published_commit, "1,55,1");
  await button("Refresh").press("Enter");
  await checkRows(wrong.published_commit, "1,65,1");
  const stalled = holdSnapshot();
  await page.route(snapshot, stalled.intercept, { times: 1 });
  const afterTimeout = await update("8", "75");
  await stalled.held;
  try {
    await page.getByText("Could not refresh this report. Refresh to continue following.", { exact: true })
      .waitFor({ timeout: 15_000 });
    await checkRows(wrong.published_commit, "1,65,1");
  } finally {
    stalled.send();
  }
  await button("Refresh").press("Enter");
  await checkRows(afterTimeout.published_commit, "1,75,1");

  const heldSelection = holdSnapshot();
  await page.route(snapshot, heldSelection.intercept, { times: 1 });
  const beforeSwitch = await update("9", "85");
  await heldSelection.held;
  try {
    await views.selectOption({ label: "Total" });
    await checkRows(beforeSwitch.published_commit, "85,1");
  } finally {
    heldSelection.send();
  }
  if (await follow.getAttribute("aria-pressed") !== "false") throw new Error("The other report inherited the opt-in.");

  await page.route(origin + "/api/v1/views/" + id(6) + "/snapshot", (route) => route.fulfill({
    status: 413, contentType: "application/json", json: { error: { code: "SNAPSHOT_LIMIT" } },
  }), { times: 1 });
  await follow.press("Enter");
  const limited = await update("10", "95");
  await page.getByText("This result exceeds the whole snapshot limit.", { exact: true }).waitFor();
  await page.getByRole("region", { name: "Live report summary", exact: true }).waitFor();
  if (await follow.isVisible()) throw new Error("A paused complete-result follower looked active beside the summary.");
  await page.getByText("Last complete result at commit " + beforeSwitch.published_commit + ", generation 1.", { exact: true }).waitFor();
  await checkRows(beforeSwitch.published_commit, "85,1");
  await button("Open paged snapshot").waitFor();
  await button("Refresh").press("Enter");
  await checkRows(limited.published_commit, "95,1");
  if (await follow.getAttribute("aria-pressed") !== "true") throw new Error("A refreshed complete result lost its existing follow preference.");

  await page.route(stream, (route) => route.fulfill({ status: 409, contentType: "application/json",
    json: { error: { code: "RESNAPSHOT_REQUIRED" } } }), { times: 1 });
  await button("Reconnect session").press("Enter");
  await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
  await button("Connect").press("Enter");
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" });
  await follow.press("Enter");
  await page.getByText("Live updates need a checked restart.", { exact: true }).waitFor();
  const duringGap = await update("11", "105");
  await checkRows(limited.published_commit, "95,1");
  await button("Open Trace").press("Enter");
  await page.waitForFunction(() => document.activeElement?.id === "content");
  const restart = button("Restart trace at current commit");
  for (let step = 0; step < 6 && !await restart.evaluate((element) => element === document.activeElement); step++) {
    await page.keyboard.press("Tab");
  }
  if (!await restart.evaluate((element) => element === document.activeElement))
    throw new Error("Keyboard focus did not reach the trace restart action.");
  await page.keyboard.press("Enter");
  await page.getByText("Receiving live commits", { exact: true }).waitFor();
  await button("Workspace").press("Enter");
  await checkRows(duringGap.published_commit, "105,1");
  await follow.press("Enter");
  const afterGap = await update("12", "115");
  await checkRows(afterGap.published_commit, "115,1");
  return "Followed external batches, preserved the pinned export, and verified opt-out, stale and stalled replies, snapshot limits, selection and keyboard restart.";
}
