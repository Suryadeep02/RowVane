async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an empty disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const table = "2bed3533-31d8-4596-964c-000000000001";
  const column = "2bed3533-31d8-4596-964c-000000000002";
  const source = "2bed3533-31d8-4596-964c-000000000003";
  const endpoint = origin + "/api/v1/sources/" + source + "/clocks";
  const readInventory = page.waitForRequest((request) => request.url() === origin + "/api/v1/sources?key-capacity=yes");
  let reads = 0;
  const countClockReads = (request) => { if (request.url() === endpoint) reads++; };
  page.on("request", countClockReads);
  await button("Sources").press("Enter");
  const authorization = await (await readInventory).headerValue("authorization");
  const post = async (route, data) => {
    const response = await page.request.post(origin + "/api/v1/" + route, { headers: { Authorization: authorization }, data });
    if (!response.ok()) throw new Error("Source fixture refused " + route + " with " + response.status());
  };
  await post("catalog/tables", { table_id: table, definition: { name: "Readings", primary_key_column_id: column,
    columns: [{ column_id: column, name: "id", type: "int64", nullable: false }],
  } });
  await post("sources", { source_id: source, definition: { table_id: table, mode: "versioned", partitions: 2 } });
  await button("Workspace").click();
  await button("Refresh").click();
  await page.getByRole("combobox", { name: "Source table", exact: true }).getByRole("option", { name: "Readings" })
    .waitFor({ state: "attached" });
  await button("Sources").press("Enter");
  await page.locator("summary").filter({ hasText: /^Readings$/ }).press("Enter");
  if (reads !== 0) throw new Error("Opening a source requested its clocks without a user action.");
  await button("Clock details").press("Enter");
  const details = page.getByRole("region", { name: "Readings clock details", exact: true });
  const at = (commit) => details.getByText("Source clocks at commit " + commit + ".", { exact: true }).waitFor();
  const metric = (name) => details.locator("dl > div").filter({ has: page.getByText(name, { exact: true }) }).locator("dd");
  const watermark = metric("Effective watermark (UTC µs)");
  const partitions = details.getByRole("table", { name: "Partition watermarks" });
  const time = (value) => ({ type: "timestamp_utc", value });
  const advance = (partition, sequence, value) => post("source-controls", {
    source_id: source, epoch: "1", partition, sequence, expected_offset: "0",
    action: value === null ? { op: "end_partition" } : { op: "advance_watermark", watermark: time(value) },
  });
  await at("2");
  if (reads !== 1) throw new Error("Clock details did not issue exactly one source request.");
  await advance(0, "1", "30");
  await button("Refresh").press("Enter");
  await at("3");
  if (await watermark.innerText() !== "Waiting for open partitions") throw new Error("Expected a missing effective watermark.");
  await partitions.getByRole("row", { name: /1.*Waiting for watermark/ }).waitFor();
  let allowInventory;
  let releaseClock;
  const afterAdvance = new Promise((resolve) => { allowInventory = resolve; });
  const afterInventory = new Promise((resolve) => { releaseClock = resolve; });
  let earlier;
  const clockRead = page.waitForResponse((reply) => reply.url() === endpoint && reply.ok());
  await page.route(origin + "/api/v1/sources?key-capacity=yes", async (route) => {
    await afterAdvance;
    await route.continue();
  }, { times: 1 });
  const holdClock = async (route) => {
    if (earlier) { await route.continue(); return; }
    const response = await route.fetch({ maxRedirects: 0 });
    earlier = await response.json();
    await advance(1, "1", "10");
    allowInventory();
    await afterInventory;
    await route.fulfill({ status: response.status(), contentType: "application/json", json: earlier });
  };
  await page.route(endpoint, holdClock);
  await button("Refresh").press("Enter");
  try {
    await page.getByText("Source inventory at commit 4.", { exact: true }).waitFor();
    if (earlier?.published_commit !== "3") throw new Error("The clock read did not capture the earlier valid cut.");
  } finally {
    allowInventory();
    releaseClock();
  }
  const concurrent = await (await clockRead).json();
  if (concurrent.published_commit !== "3") throw new Error("The expected clock reply did not reach the browser.");
  await page.unroute(endpoint, holdClock);
  await details.getByText("Refreshing source clocks…", { exact: true }).waitFor({ state: "hidden" });
  if (await details.getByRole("alert").count()) throw new Error("A valid clock read failed when inventory saw a newer cut.");
  await at("3");
  await button("Refresh").press("Enter");
  await at("4");
  if (await watermark.innerText() !== "10") throw new Error("Expected the minimum active watermark.");
  await advance(1, "2", null);
  await button("Refresh").press("Enter");
  await at("5");
  if (await watermark.innerText() !== "30") throw new Error("An ended partition still held back the source.");
  await partitions.getByRole("row", { name: /1.*10.*Ended/ }).waitFor();
  await advance(0, "2", null);
  await post("source-clocks", { source_id: source, epoch: "1", sequence: "1", time: time("31") });
  await button("Refresh").press("Enter");
  await at("7");
  await details.getByText("All partitions ended", { exact: true }).waitFor();
  if (await metric("Rolling evaluation time (UTC µs)").innerText() !== "31") throw new Error("The rolling time was missing.");
  if (!await details.evaluate((panel) => panel.scrollWidth <= panel.clientWidth + 1)) throw new Error("Clocks overflow at 390 px.");

  await page.route(endpoint, (route) => route.fulfill({ contentType: "application/json", json: earlier }), { times: 1 });
  await button("Refresh").press("Enter");
  await details.getByRole("alert").getByText(/Showing the last checked clocks/).waitFor();
  await at("7");
  await button("Hide clock details").press("Enter");
  await details.waitFor({ state: "hidden" });
  page.off("request", countClockReads);
  return "Verified lazy clock reads, partition and rolling state, valid concurrent cuts, stale cut refusal, and keyboard access at 390 px.";
}
