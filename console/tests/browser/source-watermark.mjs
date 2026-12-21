async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback RowVane workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "b1083ac6-3440-43a6-ab50-" + String(number).padStart(12, "0");
  const inventory = origin + "/api/v1/sources?key-capacity=yes";
  const controls = origin + "/api/v1/source-controls";
  const authenticated = page.waitForRequest((request) => request.url() === inventory);
  await button("Sources").press("Enter");
  const authorization = await (await authenticated).headerValue("authorization");
  const headers = { Authorization: authorization };
  const post = async (route, data, expectedError) => {
    const reply = await page.request.post(origin + "/api/v1/" + route, { headers, data });
    const body = await reply.json();
    if (expectedError ? reply.ok() || body.error?.code !== expectedError : !reply.ok())
      throw new Error("Fixture " + route + " returned " + reply.status() + " " + JSON.stringify(body));
    return body;
  };
  const status = async () => {
    const reply = await page.request.get(origin + "/api/v1/status", { headers });
    if (!reply.ok()) throw new Error("Could not check the published cut.");
    return reply.json();
  };
  const source = id(4);
  const view = id(5);
  await post("catalog/tables", { table_id: id(1), definition: {
    name: "Signals", primary_key_column_id: id(2), columns: [
      { column_id: id(2), name: "id", type: "int64", nullable: false },
      { column_id: id(3), name: "occurred", type: "timestamp_utc", nullable: false },
    ],
  } });
  await post("sources", { source_id: source, definition: { table_id: id(1), mode: "versioned", partitions: 2 } });
  await post("catalog/views", { view_id: view, name: "Signal windows",
    sql: 'SELECT TUMBLE_START(occurred, 10, 0, 0, 100) AS bucket, COUNT(*) AS n FROM "Signals" GROUP BY TUMBLE_START(occurred, 10, 0, 0, 100)',
  });
  const submit = (partition, offset, key, revision, time, expectedError) => post("source-batches", {
    source_id: source, epoch: "1", partition, offset,
    events: [{ revision, change: { op: "upsert", row: [
      { type: "int64", value: key }, { type: "timestamp_utc", value: time },
    ] } }],
  }, expectedError);
  await submit(0, "1", "1", "1", "5");
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  await button("Enable writes in this tab").press("Enter");
  await page.getByText(/Confirmed sequence 0(?:\.|$)/).waitFor();

  const panel = page.locator(".source-partition-control");
  const show = () => panel.locator("summary").press("Enter");
  const sourceChoice = panel.getByLabel("Source", { exact: true });
  const partition = panel.getByLabel("Partition", { exact: true });
  const time = panel.getByLabel("Watermark (UTC microseconds)", { exact: true });
  const advance = button("Advance watermark");
  const retry = button("Retry exact watermark request");
  await button("Sources").press("Enter");
  await show();
  await sourceChoice.selectOption({ label: "Signals" });
  await partition.selectOption("0");
  await time.fill("1e3");
  if (await advance.isEnabled()) throw new Error("Non-integer input enabled watermark advancement.");
  await time.fill("2026-02-30T00:00:00Z");
  if (await advance.isEnabled()) throw new Error("An invalid calendar date enabled watermark advancement.");
  await time.fill("1970-01-01T00:00:00.000012Z");
  await panel.getByText("UTC microseconds 12", { exact: true }).waitFor();
  await panel.getByText("Data offset 1. Next control sequence 1.", { exact: true }).waitFor();
  if (!await panel.evaluate((element) => element.scrollWidth <= element.clientWidth + 1))
    throw new Error("The watermark form overflows at 390 px.");

  const attempted = [];
  page.on("request", (request) => {
    if (request.url() === controls && request.method() === "POST") attempted.push(request.postData());
  });
  let committed;
  await page.route(controls, async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    if (!reply.ok()) throw new Error("The first watermark did not commit.");
    committed = await reply.json();
    await route.abort("connectionreset");
  }, { times: 1 });
  await advance.press("Enter");
  await panel.getByRole("alert").getByText(/outcome is unknown/).waitFor();
  if (attempted.length !== 1 || !committed || await time.count())
    throw new Error("A lost reply did not freeze the original request.");
  if (JSON.parse(attempted[0]).action.watermark.value !== "12") throw new Error("A UTC date reached the wire without canonicalization.");

  await button("Workspace").press("Enter");
  await button("Reconnect session").press("Enter");
  await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
  await button("Connect").press("Enter");
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" });
  await button("Sources").press("Enter");
  await retry.waitFor();
  if (attempted.length !== 1) throw new Error("Reconnect automatically submitted a watermark.");
  const reply = page.waitForResponse((response) => response.url() === controls && response.ok());
  await retry.press("Enter");
  const replay = await (await reply).json();
  if (attempted.length !== 2 || attempted[0] !== attempted[1] || !replay.replayed_receipt ||
      replay.commit_id !== committed.commit_id)
    throw new Error("Reconnect did not replay the byte-identical retained request.");
  await panel.getByText("Partition 0 watermark confirmed at commit " + replay.commit_id + ".", { exact: true }).waitFor();

  await sourceChoice.selectOption({ label: "Signals" });
  await partition.selectOption("1");
  await time.fill("10");
  await panel.getByText("1970-01-01T00:00:00.000010Z", { exact: true }).waitFor();
  await advance.press("Enter");
  await panel.getByText(/Partition 1 watermark confirmed at commit/).waitFor();
  const details = page.locator(".source-details").filter({ has: page.locator("summary").filter({ hasText: /^Signals$/ }) });
  await details.locator("summary").press("Enter");
  await details.getByRole("button", { name: "Clock details", exact: true }).press("Enter");
  const clock = details.getByRole("region", { name: "Signals clock details" });
  const metric = clock.locator("dl > div").filter({ has: page.getByText("Effective watermark (UTC µs)", { exact: true }) });
  await metric.locator("dd").filter({ hasText: /^10$/ }).waitFor();
  await submit(0, "2", "1", "2", "6", "WINDOW_FINAL");

  await panel.getByText("Data offset 0. Next control sequence 2.", { exact: true }).waitFor();
  await time.fill("20");
  const external = await submit(1, "1", "2", "1", "250");
  const before = (await status()).published_commit;
  if (before !== external.published_commit) throw new Error("The fixture cut changed before submitting the stale offset.");
  await advance.press("Enter");
  await panel.getByRole("alert").getByText(/source offset changed/).waitFor();
  await panel.getByText("Data offset 1. Next control sequence 2.", { exact: true }).waitFor();
  if ((await status()).published_commit !== before || await retry.count())
    throw new Error("A stale data offset advanced the watermark or kept it pending.");

  await time.fill("120");
  await advance.press("Enter");
  await panel.getByText(/Partition 1 watermark confirmed at commit/).waitFor();
  await partition.selectOption("0");
  await time.fill("110");
  let retain;
  let held;
  const keepWaiting = new Promise((resolve) => { retain = resolve; });
  const committedWhileHeld = new Promise((resolve) => { held = resolve; });
  await page.route(controls, async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    held(await response.json());
    await keepWaiting;
    await route.fulfill({ response }).catch(() => {});
  }, { times: 1 });
  try {
    await advance.press("Enter");
    const retained = await committedWhileHeld;
    const beforeReconnect = attempted.length;
    await button("Reconnect session").press("Enter");
    await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
    await button("Connect").press("Enter");
    await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" });
    await panel.getByRole("alert").getByText(/outcome is unknown/).waitFor();
    if (attempted.length !== beforeReconnect) throw new Error("Reconnecting retried the held request automatically.");
    await retry.press("Enter");
    await panel.getByText("Partition 0 watermark confirmed at commit " + retained.commit_id + ".", { exact: true }).waitFor();
    if (attempted.at(-1) !== attempted.at(-2)) throw new Error("The held request changed when retried.");
    await button("Workspace").press("Enter");
    const result = page.locator(".result");
    await result.getByText("Commit " + retained.commit_id + " · Generation 1", { exact: true }).waitFor();
    const rows = await result.locator("tbody tr").evaluateAll((items) =>
      items.map((item) => Array.from(item.querySelectorAll("td"), (cell) => cell.innerText).join(",")));
    if (rows.join("|") !== "250,1,1") throw new Error("The visible report did not reflect final expiry.");
  } finally {
    retain();
  }
  return "Advanced both partitions, verified finality and expiry, recovered exact lost and held replies after reconnect, and refreshed a refused stale offset.";
}
