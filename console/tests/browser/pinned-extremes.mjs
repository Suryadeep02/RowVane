async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable local workspace.");
  page.setDefaultTimeout(12_000);
  await page.setViewportSize({ width: 320, height: 800 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const statusReply = page.waitForResponse((response) => response.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const status = await statusReply;
  const authorization = await status.request().headerValue("authorization");
  const limits = (await status.json()).limits;
  const id = (number) => "1a7e94d0-0238-49a0-a80c-" + String(number).padStart(12, "0");
  const table = id(1), source = id(2), view = id(3), series = id(9);
  const post = async (path, data) => {
    const reply = await page.request.post(origin + "/api/v1/" + path, { headers: { authorization }, data });
    if (!reply.ok()) throw new Error("Fixture request failed: " + path + " " + reply.status());
    return reply.json();
  };
  await post("catalog/tables", { table_id: table, definition: { name: "extreme_readings", primary_key_column_id: id(4), columns: [
    { column_id: id(4), name: "id", type: "int64", nullable: false },
    { column_id: id(5), name: "bucket", type: "int64", nullable: false },
    { column_id: id(6), name: "amount", type: "decimal(28,4)", nullable: true },
    { column_id: id(7), name: "points", type: "int64", nullable: false },
    { column_id: id(8), name: "moment", type: "timestamp_utc", nullable: false },
  ] } });
  await post("catalog/views", { view_id: view, name: "Extreme readings", sql: "SELECT bucket, amount, points FROM extreme_readings" });
  await post("catalog/views", { view_id: series, name: "Long time series", sql: "SELECT moment, points, amount FROM extreme_readings" });
  await post("catalog/views", { view_id: id(10), name: "Timestamps only", sql: "SELECT moment FROM extreme_readings" });
  await post("sources", { source_id: source, definition: { table_id: table, partitions: 1, mode: "versioned" } });
  let offset = 0;
  const upsert = (physical, bucket, amount, points, revision = "1") => ({ revision, change: { op: "upsert", row: [
    { type: "int64", value: String(physical) }, { type: "int64", value: String(bucket) },
    { type: "decimal(28,4)", value: amount }, { type: "int64", value: String(points) },
    { type: "timestamp_utc", value: String(physical - 5001) },
  ] } });
  const deliver = (events) => post("source-batches", { source_id: source, epoch: "1", partition: 0, offset: String(++offset), events });
  const high = "9007199254740993.0001", low = "-9007199254740993.0001";
  const fixture = (physical) => {
    const bucket = physical === 10002 ? 10000 : physical;
    if (bucket === 5000) return upsert(physical, bucket, null, bucket);
    if (bucket === 9998 || bucket === 9999) return upsert(physical, bucket, low, "-9007199254740993");
    if (bucket === 10000 || bucket === 10001) return upsert(physical, bucket, high,
      bucket === 10000 ? "9007199254740992" : "9007199254740993");
    return upsert(physical, bucket, `${bucket}.0000`, bucket);
  };
  const size = Math.min(1_000, Number(limits.max_batch_ops));
  let seeded;
  for (let start = 1; start <= 10002; start += size) {
    seeded = await deliver(Array.from({ length: Math.min(size, 10003 - start) }, (_, index) => fixture(start + index)));
  }
  await button("Workspace").click();
  await button("Refresh").click();
  await page.getByLabel("Materialized view").selectOption({ label: "Extreme readings" });
  await button("Open paged snapshot").press("Enter");
  await page.getByText(`Pinned snapshot at commit ${seeded.published_commit}, generation 1.`, { exact: true }).waitFor();
  await page.getByText("Rows 1–100 of 10001 distinct rows · Total multiplicity 10002", { exact: true }).waitFor();
  const route = origin + "/api/v1/snapshot-handles/*/export";
  const summary = page.getByText("Inspect highest or lowest rows", { exact: true });
  let intercepted;
  await page.route(route, async (request) => {
    const reply = await request.fetch();
    const body = await reply.body();
    intercepted = true;
    await request.fulfill({ response: reply, body: body.subarray(0, -1) });
  }, { times: 1 });
  await button("Prepare export").press("Enter");
  const tools = page.getByRole("region", { name: "Snapshot paging" });
  await tools.getByRole("alert").waitFor();
  if (!intercepted || await summary.count()) throw new Error("A truncated export unlocked inspection.");

  await page.route(route, async (request) => {
    const reply = await request.fetch();
    const text = (await reply.body()).toString("utf8").replace(high, "9007199254740993.0002");
    await request.fulfill({ response: reply, body: Buffer.from(text) });
  }, { times: 1 });
  await button("Prepare export").press("Enter");
  await tools.getByRole("alert").waitFor();
  if (await summary.count()) throw new Error("A tampered export unlocked inspection.");

  await page.route(route, async (request) => {
    const reply = await request.fetch();
    const text = (await reply.body()).toString("utf8");
    const end = text.lastIndexOf("\n", text.length - 2) + 1;
    const payload = text.slice(0, end).replace('"value":"1.0000"', '"value":"8.0000"');
    if (payload === text.slice(0, end)) throw new Error("Fixture had no visible row to change.");
    const manifest = JSON.parse(text.slice(end));
    const bytes = Buffer.from(payload);
    manifest.sha256 = [...new Uint8Array(await crypto.subtle.digest("SHA-256", bytes))]
      .map((value) => value.toString(16).padStart(2, "0")).join("");
    await request.fulfill({ response: reply, body: Buffer.from(payload + JSON.stringify(manifest) + "\n") });
  }, { times: 1 });
  await button("Prepare export").press("Enter");
  await tools.getByRole("alert").waitFor();
  if (await summary.count()) throw new Error("A rehashed export conflicting with the visible page unlocked inspection.");

  await button("Prepare export").press("Enter");
  const download = page.getByRole("link", { name: "Download result rows", exact: true });
  await download.waitFor();
  const href = await download.getAttribute("href");
  const manifestLink = page.getByRole("link", { name: "Download completion manifest" });
  const manifestHref = await manifestLink.getAttribute("href");
  const bytesFrom = async (link) => {
    const waiting = page.waitForEvent("download");
    await link.press("Enter");
    const received = await waiting;
    const parts = [];
    for await (const chunk of await received.createReadStream()) parts.push(chunk);
    await received.delete();
    return Buffer.concat(parts);
  };
  const compareDigest = async () => {
    const body = await bytesFrom(download);
    const hash = [...new Uint8Array(await crypto.subtle.digest("SHA-256", body))].map((value) => value.toString(16).padStart(2, "0")).join("");
    const complete = JSON.parse((await bytesFrom(manifestLink)).toString("utf8"));
    return [hash, complete.sha256, complete.published_commit];
  };
  const original = await compareDigest();
  if (original[0] !== original[1] || original[2] !== seeded.published_commit) throw new Error("Fixture export was not verified.");
  // Move the live report beyond the saved cut. The immutable download still describes its own pinned commit.
  const changed = await deliver([upsert(10001, 10001, "10000000000000000.0000", "9223372036854775807", "2")]);
  if (BigInt(changed.published_commit) <= BigInt(seeded.published_commit)) throw new Error("Fixture commit did not advance.");
  let newReads = 0;
  const monitor = (request) => { if (request.url().includes("/snapshot-handles")) newReads++; };
  page.on("request", monitor);
  await summary.press("Enter");
  const inspector = page.getByRole("region", { name: "Inspect prepared export" });
  const column = inspector.getByLabel("Rank by column", { exact: true });
  const direction = inspector.getByLabel("Order", { exact: true });
  const scan = inspector.getByRole("button", { name: "Inspect complete export", exact: true });
  await column.selectOption({ label: "amount (decimal(28,4))" });
  await direction.selectOption("largest");
  await scan.press("Enter");
  const results = inspector.getByRole("table", { name: "Highest rows by amount" });
  await results.waitFor();
  const rows = async (table) => table.locator("tbody tr").evaluateAll((entries) => entries.map((entry) => [...entry.querySelectorAll("td")].map((cell) => cell.textContent)));
  const top = await rows(results);
  if (top.length !== 20 || top[0].join(",") !== `10000,${high},9007199254740992,2` ||
      top[1].join(",") !== `10001,${high},9007199254740993,1` || top[2][0] !== "9997") throw new Error("Highest values or tie order changed.");
  await inspector.getByText(`Scanned 10001 distinct rows at commit ${seeded.published_commit}, generation 1. Skipped 1 NULL row (multiplicity 1).`, { exact: true }).waitFor();
  await direction.selectOption("smallest");
  if (await results.count()) throw new Error("Old extremes survived an order change.");
  await scan.press("Enter");
  const lowest = inspector.getByRole("table", { name: "Lowest rows by amount" });
  await lowest.waitFor();
  const bottom = await rows(lowest);
  if (bottom.length !== 20 || bottom[0].join(",") !== `9998,${low},-9007199254740993,1` ||
      bottom[1][0] !== "9999" || bottom[2][0] !== "1") throw new Error("Lowest decimal values changed.");

  // Delay a local Blob read, change the selection, and release the older read.
  await page.evaluate(() => {
    const original = Blob.prototype.stream;
    Blob.prototype.stream = function () {
      const source = original.call(this);
      if (this.type !== "application/x-ndjson") return source;
      Blob.prototype.stream = original;
      const reader = source.getReader();
      let cancelled = false;
      const release = new Promise((resolve) => { window.releaseExtremeRead = resolve; });
      return new ReadableStream({ async pull(controller) {
        await release;
        if (cancelled) return;
        const next = await reader.read();
        if (next.done) controller.close();
        else controller.enqueue(next.value);
      }, cancel() { cancelled = true; return reader.cancel(); } });
    };
  });
  await scan.press("Enter");
  await page.waitForFunction(() => Boolean(window.releaseExtremeRead));
  await column.selectOption({ label: "points (int64)" });
  await direction.selectOption("largest");
  await page.evaluate(() => { window.releaseExtremeRead(); delete window.releaseExtremeRead; });
  if (await inspector.getByRole("table").count()) throw new Error("Old scan survived a changed column.");
  await scan.press("Enter");
  const points = inspector.getByRole("table", { name: "Highest rows by points" });
  await points.waitFor();
  const rankedPoints = await rows(points);
  if (rankedPoints[0][0] !== "10001" || rankedPoints[0][2] !== "9007199254740993" || rankedPoints[1][0] !== "10000")
    throw new Error("Wide integer rank lost precision.");
  if (newReads || await download.getAttribute("href") !== href || await manifestLink.getAttribute("href") !== manifestHref ||
      JSON.stringify(await compareDigest()) !== JSON.stringify(original)) throw new Error("Inspection changed or reread the pinned export.");
  page.off("request", monitor);
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) throw new Error("Inspection overflows narrow workspace.");
  await button("Close snapshot").press("Enter");
  await inspector.waitFor({ state: "detached" });

  await button("Refresh").click();
  await page.getByLabel("Materialized view").selectOption({ label: "Long time series" });
  await button("Open paged snapshot").press("Enter");
  await page.getByText(`Pinned snapshot at commit ${changed.published_commit}, generation 1.`, { exact: true }).waitFor();
  await button("Prepare export").press("Enter");
  await download.waitFor();
  const seriesOriginal = await compareDigest();
  const seriesHref = await download.getAttribute("href");
  const overview = page.getByRole("region", { name: "Inspect prepared time series" });
  await page.getByText("Inspect a time series overview", { exact: true }).press("Enter");
  const metric = overview.getByLabel("Time series metric");
  const inspect = overview.getByRole("button", { name: "Build complete export overview" });
  const selectedPoint = overview.getByLabel("Inspect overview point");
  newReads = 0;
  page.on("request", monitor);
  await deliver([upsert(10001, 10001, "10000000000000001.0000", "1", "3")]);
  await inspect.press("Enter");
  await overview.locator("figcaption").waitFor();
  if (!/Sampled UTC time series · [1-9][0-9]? of 10002 original observations/.test(await overview.locator("figcaption").textContent()))
    throw new Error("The overview did not identify the complete pinned source.");
  const sampleCount = await selectedPoint.locator("option").count();
  if (sampleCount > 48 || sampleCount < 20) throw new Error("Unexpected overview point count.");
  await selectedPoint.selectOption("5000");
  await overview.locator("output").getByText(/9223372036854775807/).waitFor();
  await selectedPoint.selectOption("4997");
  await overview.locator("output").getByText(/-9007199254740993/).waitFor();
  await selectedPoint.selectOption("-5000");
  await overview.locator("output").getByText(/-5000 µs since Unix epoch/).waitFor();

  // Interrupt the second local pass and ensure a newly selected NULL-bearing metric does not display the old plot.
  await page.evaluate(() => {
    const original = Blob.prototype.stream;
    let scans = 0;
    Blob.prototype.stream = function () {
      const source = original.call(this);
      if (this.type !== "application/x-ndjson" || ++scans !== 2) return source;
      Blob.prototype.stream = original;
      const reader = source.getReader();
      let canceled = false;
      const release = new Promise((resolve) => { window.releaseOverviewRead = resolve; });
      return new ReadableStream({ async pull(controller) {
        await release;
        if (canceled) return;
        const value = await reader.read();
        if (value.done) controller.close(); else controller.enqueue(value.value);
      }, cancel() { canceled = true; return reader.cancel(); } });
    };
  });
  await inspect.press("Enter");
  await page.waitForFunction(() => Boolean(window.releaseOverviewRead));
  await metric.selectOption({ label: "amount (decimal(28,4))" });
  await page.evaluate(() => { window.releaseOverviewRead(); delete window.releaseOverviewRead; });
  await inspect.press("Enter");
  await overview.getByText("The selected metric contains NULL. Choose a complete numeric series.").waitFor();
  if (await overview.locator("figure").count()) throw new Error("A stale overview survived a selection change.");
  if (newReads || await download.getAttribute("href") !== seriesHref || JSON.stringify(await compareDigest()) !== JSON.stringify(seriesOriginal))
    throw new Error("Overview changed or reread the pinned export.");
  page.off("request", monitor);
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) throw new Error("Overview overflows narrow workspace.");
  await button("Close snapshot").press("Enter");
  await button("Refresh").click();
  await page.getByLabel("Materialized view").selectOption({ label: "Timestamps only" });
  await button("Open paged snapshot").press("Enter");
  await button("Prepare export").press("Enter");
  await download.waitFor();
  await page.getByText("Inspect a time series overview", { exact: true }).press("Enter");
  await overview.getByText("This report needs a separate numeric column for a time series overview.", { exact: true }).waitFor();
  await button("Close snapshot").press("Enter");
  return "Verified 10,001 pinned tuples and 10,002 time-series observations, exact extrema and spikes beyond the first page, cancellation, NULL refusal, narrow layout and unchanged exports.";
}
