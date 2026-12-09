async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "1c6b5376-4ca4-4ac6-a7bd-" + String(number).padStart(12, "0");
  const authentication = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const Authorization = await (await authentication).headerValue("authorization");
  const http = async (route, data) => {
    const reply = await page.request.post(origin + "/api/v1/" + route, { headers: { Authorization }, data });
    if (!reply.ok()) throw new Error(route + " returned status " + reply.status());
    return reply.json();
  };
  const table = id(1), source = id(2);
  await http("catalog/tables", { table_id: table, definition: {
    name: "Recorded events", primary_key_column_id: id(3), columns: [
      { column_id: id(3), name: "Key", type: "text", nullable: false },
      { column_id: id(4), name: "Observed", type: "timestamp_utc", nullable: false },
    ],
  } });
  await http("sources", {
    source_id: source, definition: { table_id: table, mode: "versioned", partitions: 1, retention: "window_only" },
  });
  await http("catalog/views", {
    view_id: id(5), name: "Event windows",
    sql: 'SELECT TUMBLE_START("Observed",10,0,0,20) AS bucket, COUNT(*) AS total FROM "Recorded events" GROUP BY TUMBLE_START("Observed",10,0,0,20)',
  });
  const cell = (type, value) => ({ type, value });
  const upsert = (key, time, revision) => ({ revision, change: {
    op: "upsert", row: [cell("text", key), cell("timestamp_utc", time)],
  } });
  const batch = (offset, events) => http("source-batches", {
    source_id: source, epoch: "1", partition: 0, offset, events,
  });
  const sameLf = "sensor\nkey";
  const exact = "sensor\r\nkey";
  const high = "9007199254740993";
  const loaded = await batch("1", [upsert(exact, "2", high), upsert(sameLf, "42", "9")]);
  const path = origin + "/api/v1/sources/" + source + "/keys/inspect";
  const posts = [];
  page.on("request", (request) => {
    if (request.method() === "POST") posts.push(request.url());
  });
  const checkedCommit = (commit) => page.locator("header.bar .connection .numeric")
    .filter({ hasText: new RegExp("^" + commit + "$") }).waitFor();
  await button("Refresh").press("Enter");
  await checkedCommit(loaded.published_commit);
  await button("Sources").press("Enter");
  await page.locator(".source-details > summary").filter({ hasText: /^Recorded events$/ }).press("Enter");
  await button("Inspect a source key").press("Enter");
  const panel = page.getByRole("region", { name: "Source key revision", exact: true });
  const input = panel.getByLabel("Exact primary key", { exact: true });
  const mode = panel.getByRole("checkbox", { name: "Enter a JSON string" });
  const check = panel.getByRole("button", { name: "Check key", exact: true });
  const report = panel.getByRole("region", { name: "Checked key metadata", exact: true });
  if (posts.length) throw new Error("Opening the inspector submitted a request.");

  await check.press("Enter");
  await report.getByText("Unseen in this source", { exact: true }).waitFor();
  await mode.check();
  await input.fill(JSON.stringify(exact));
  const reading = page.waitForResponse((reply) => reply.url() === path);
  await check.press("Enter");
  const reply = await (await reading).json();
  for (const field of ["key", "row", "sha256"]) {
    if (Object.hasOwn(reply, field)) throw new Error("The source endpoint exposed " + field);
  }
  await report.getByText(high, { exact: true }).waitFor();
  await report.getByText("Live", { exact: true }).waitFor();

  let ready;
  const held = new Promise((resolve) => { ready = resolve; });
  let release;
  const wait = new Promise((resolve) => { release = resolve; });
  const trap = async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    ready(response.ok());
    await wait;
    await route.fulfill({ response }).catch(() => {});
  };
  await page.route(path, trap);
  await check.press("Enter");
  if (!await held) throw new Error("Did not hold a genuine source key response.");
  await input.fill(JSON.stringify(sameLf));
  release();
  await page.unroute(path, trap);
  await check.press("Enter");
  await report.getByText("9", { exact: true }).waitFor();
  if (await report.getByText(high, { exact: true }).count()) throw new Error("An old key response replaced the current marker.");

  await batch("2", [{ revision: "10", change: { op: "delete", key: cell("text", sameLf) } }]);
  const advanced = await http("source-controls", {
    source_id: source, epoch: "1", partition: 0, sequence: "1", expected_offset: "2",
    action: { op: "advance_watermark", watermark: cell("timestamp_utc", "30") },
  });
  await button("Refresh").press("Enter");
  await page.getByRole("region", { name: "Source inventory" })
    .getByText(advanced.published_commit, { exact: true }).waitFor();
  await report.waitFor({ state: "detached" });
  await check.press("Enter");
  await report.getByText("Deleted", { exact: true }).waitFor();
  await report.getByText("10", { exact: true }).waitFor();
  await input.fill(JSON.stringify(exact));
  await check.press("Enter");
  await report.getByText("Retired from window retention", { exact: true }).waitFor();
  await report.getByText(high, { exact: true }).waitFor();
  await report.getByText("Retirement commit", { exact: true }).waitFor();
  if (posts.length !== 6 || posts.some((url) => url !== path)) throw new Error("Unexpected source inspection request.");
  if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) {
    throw new Error("Source key metadata overflows the mobile viewport.");
  }
  return "Distinguished unseen, live, deleted and retired source keys and kept exact CRLF and wide revision values after a held reply.";
}
