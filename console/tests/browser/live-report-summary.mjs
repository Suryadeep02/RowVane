async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable local workspace.");
  page.setDefaultTimeout(12_000);
  await page.setViewportSize({ width: 1440, height: 900 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const statusReply = page.waitForResponse((response) => response.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const status = await statusReply;
  const auth = await status.request().headerValue("authorization");
  const limits = (await status.json()).limits;
  const id = (number) => "a1c4e7f3-0312-49d2-955b-" + String(number).padStart(12, "0");
  const table = id(1), source = id(2), view = id(3);
  const post = async (route, body) => {
    const reply = await page.request.post(origin + "/api/v1/" + route, { headers: { Authorization: auth }, data: body });
    if (!reply.ok()) throw new Error("Fixture request failed: " + route + " " + reply.status());
    return reply.json();
  };
  await post("catalog/tables", { table_id: table, definition: { name: "items", primary_key_column_id: id(4), columns: [
    { column_id: id(4), name: "id", type: "int64", nullable: false },
    { column_id: id(5), name: "amount", type: "int64", nullable: false },
  ] } });
  await post("catalog/views", { view_id: view, name: "Large report", sql: "SELECT amount FROM items" });
  await post("catalog/views", { view_id: id(6), name: "Small total", sql: "SELECT SUM(amount) AS total FROM items" });
  await post("sources", { source_id: source, definition: { table_id: table, partitions: 1, mode: "versioned" } });
  let offset = 0;
  const upsert = (key, amount, revision = "1") => ({ revision, change: { op: "upsert", row: [
    { type: "int64", value: String(key) }, { type: "int64", value: String(amount) },
  ] } });
  const deliver = (events) => post("source-batches", { source_id: source, epoch: "1", partition: 0,
    offset: String(++offset), events });
  const batchSize = Math.min(1000, Number(limits.max_batch_ops));
  let seeded;
  for (let start = 1; start <= 10001; start += batchSize) {
    seeded = await deliver(Array.from({ length: Math.min(batchSize, 10002 - start) }, (_, index) =>
      upsert(start + index, start + index)));
  }
  const summaryPath = origin + "/api/v1/views/" + view + "/summary/10";
  const sizes = [];
  let summaryReads = 0;
  let writes = 0;
  page.on("request", (request) => {
    if (request.url() === summaryPath) summaryReads++;
    if (request.method() === "POST" && /\/api\/v1\/(source-batches|transactions|catalog\/)/.test(request.url())) writes++;
  });
  page.on("response", (response) => {
    if (response.url() === summaryPath && response.ok()) {
      void response.body().then((body) => sizes.push(body.length)).catch(() => {});
    }
  });
  await button("Workspace").click();
  await button("Refresh").click();
  const views = page.getByLabel("Materialized view");
  await views.selectOption({ label: "Large report" });
  const panel = page.getByRole("region", { name: "Live report summary", exact: true });
  const at = async (commit, distinct, total) => {
    await panel.getByText("Commit " + commit + " · Generation 1", { exact: true }).waitFor();
    await panel.getByText("Distinct rows", { exact: true }).locator("..").getByText(distinct.toLocaleString("en-US"), { exact: true }).waitFor();
    await panel.getByText("Total multiplicity", { exact: true }).locator("..").getByText(total.toLocaleString("en-US"), { exact: true }).waitFor();
  };
  const prefix = async () => {
    await panel.getByText("First 10 distinct rows in engine order", { exact: true }).waitFor();
    const rows = await panel.locator("tbody tr").evaluateAll((entries) =>
      entries.map((entry) => Array.from(entry.querySelectorAll("td"), (cell) => cell.textContent)));
    if (rows.length !== 10 || rows[0].join(",") !== "1,1" || rows[9].join(",") !== "10,1") {
      throw new Error("The bounded row preview changed unexpectedly.");
    }
  };
  await at(seeded.published_commit, 10001, 10001);
  await prefix();

  await page.route(summaryPath, (route) => route.fulfill({
    status: 413, contentType: "application/json", json: { error: { code: "RESPONSE_LIMIT" } },
  }), { times: 1 });
  await panel.getByRole("button", { name: "Refresh summary", exact: true }).click();
  await panel.getByText("Row preview exceeded its response limit. Totals are available; open a paged snapshot for rows.", { exact: true }).waitFor();
  await at(seeded.published_commit, 10001, 10001);
  if (await panel.locator("tbody tr").count()) throw new Error("Counts-only mode displayed old preview rows.");
  const follow = panel.getByRole("button", { name: "Follow live summary", exact: true });
  await follow.click();
  const beforeCountsOnly = summaryReads;
  const countsOnlyChange = await deliver([upsert(10002, 10001)]);
  await at(countsOnlyChange.published_commit, 10001, 10002);
  if (summaryReads !== beforeCountsOnly || await panel.locator("tbody tr").count()) {
    throw new Error("Counts-only following retried the oversized preview automatically.");
  }
  await follow.click();
  await panel.getByRole("button", { name: "Refresh summary", exact: true }).click();
  await prefix();

  await page.route(summaryPath, async (route) => {
    const response = await route.fetch();
    const document = await response.json();
    document.total_multiplicity = String(BigInt(document.total_multiplicity) + 1n);
    await route.fulfill({ response, json: document });
  }, { times: 1 });
  await panel.getByRole("button", { name: "Refresh summary", exact: true }).click();
  await panel.getByRole("alert").waitFor();
  await at(countsOnlyChange.published_commit, 10001, 10002);
  await panel.getByRole("button", { name: "Refresh summary", exact: true }).click();
  await panel.getByRole("alert").waitFor({ state: "hidden" });
  await page.waitForFunction(() => document.querySelector(".live-report-summary")?.getAttribute("aria-busy") === "false");

  await follow.click();
  let resolveHeld, releaseHeld;
  const held = new Promise((resolve) => { resolveHeld = resolve; });
  const released = new Promise((resolve) => { releaseHeld = resolve; });
  const beforeBurst = summaryReads;
  await page.route(summaryPath, async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    resolveHeld(await reply.json());
    await released;
    await route.fulfill({ response: reply }).catch(() => {});
  }, { times: 1 });
  let outside;
  try {
    const duplicate = await deliver([upsert(10003, 10001)]);
    if ((await held).published_commit !== duplicate.published_commit) throw new Error("Fixture did not hold the first checked summary.");
    outside = await deliver([upsert(10001, 20000, "2")]);
    await page.locator(".trace-list button").filter({
      hasText: "Commit " + outside.commit_id + " · Data batch committed",
    }).waitFor({ state: "attached" });
    if (summaryReads !== beforeBurst + 1) throw new Error("Live summary started overlapping reads.");
  } finally {
    releaseHeld();
  }
  await at(outside.published_commit, 10002, 10003);
  await prefix();
  if (summaryReads !== beforeBurst + 2) throw new Error("The live summary did not coalesce the burst.");

  await button("Open paged snapshot").click();
  await page.getByText("Pinned snapshot at commit " + outside.published_commit + ", generation 1.", { exact: true }).waitFor();
  const pinnedChange = await deliver([upsert(10004, 20000)]);
  await at(pinnedChange.published_commit, 10002, 10004);
  await page.getByText("Pinned snapshot at commit " + outside.published_commit + ", generation 1.", { exact: true }).waitFor();
  await button("Close snapshot").click();
  await page.route(origin + "/api/v1/status", (route) => route.fulfill({
    status: 503, contentType: "application/json", json: { error: { code: "UNAVAILABLE" } },
  }), { times: 1 });
  await button("Refresh").click();
  const stale = panel.getByText("Live summary following is paused. Refresh the workspace before continuing.", { exact: true });
  await stale.waitFor();
  if (await panel.getByRole("button", { name: "Review trace", exact: true }).count()) throw new Error("A refresh failure offered an unrelated trace restart.");
  await button("Refresh").click();
  await stale.waitFor({ state: "hidden" });
  await follow.click();
  const beforeOff = summaryReads;
  const paused = await deliver([upsert(10005, 20001)]);
  await page.locator(".trace-list button").filter({
    hasText: "Commit " + paused.commit_id + " · Data batch committed",
  }).waitFor({ state: "attached" });
  await at(pinnedChange.published_commit, 10002, 10004);
  if (summaryReads !== beforeOff) throw new Error("A disabled live summary continued reading.");
  await panel.getByRole("button", { name: "Refresh summary", exact: true }).click();
  await at(paused.published_commit, 10003, 10005);

  await views.selectOption({ label: "Small total" });
  await panel.waitFor({ state: "hidden" });
  await page.locator(".result").getByText("Commit " + paused.published_commit + " · Generation 1", { exact: true }).waitFor();
  await views.selectOption({ label: "Large report" });
  await at(paused.published_commit, 10003, 10005);
  if (await follow.getAttribute("aria-pressed") !== "false") throw new Error("Switching views preserved follow opt-in.");
  await page.setViewportSize({ width: 320, height: 780 });
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("The large-report summary overflowed the narrow console.");
  }
  await page.route(origin + "/api/v1/status", async (route) => {
    const reply = await route.fetch();
    const document = await reply.json();
    document.capabilities = document.capabilities.filter((capability) => capability !== "view_summary");
    await route.fulfill({ response: reply, json: document });
  }, { times: 1 });
  await button("Refresh").click();
  await panel.waitFor({ state: "hidden" });
  await button("Open paged snapshot").waitFor();
  if (writes || !sizes.length || sizes.some((size) => size > 1_048_576)) throw new Error("Summary wrote data or exceeded its byte budget.");
  return "Live totals and a ten-row prefix followed a real 10,001-row report, including outside-prefix and multiplicity changes, coalescing, counts-only fallback, pin isolation and older capability fallback. Largest observed summary JSON: " + Math.max(...sizes) + " bytes.";
}
