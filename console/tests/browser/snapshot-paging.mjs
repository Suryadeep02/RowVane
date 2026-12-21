async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback sample.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const table = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4e0";
  const key = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4e1";
  const producer = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4e2";
  const view = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4e3";
  const creation = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4e4";
  const replacement = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4e5";
  await button("Workspace").click();
  await page.getByRole("heading", { name: "Workspace", exact: true }).waitFor();
  await page.getByText("Connected", { exact: true }).waitFor();
  const captured = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const authorization = await (await captured).headerValue("authorization");
  async function write(path, data) {
    const response = await page.request.post(`${origin}/api/v1/${path}`, { headers: { authorization }, data });
    if (!response.ok()) throw new Error(path + " " + await response.text());
    return response.json();
  }
  await write("catalog/tables", { table_id: table, definition: { name: "readings", primary_key_column_id: key,
    columns: [{ column_id: key, name: "reading", type: "int64", nullable: false }] } });
  await write("producers", { producer_id: producer, definition: { label: "Paging fixture" } });
  await write("transactions", { producer_id: producer, sequence: "1", expected_commit: null,
    mutations: Array.from({ length: 205 }, (_, index) => ({ op: "insert", table_id: table,
      row: [{ type: "int64", value: String(index + 1) }] })) });
  const original = await write("catalog/view-builds", { view_id: view, operation_id: creation, name: "Readings",
    sql: "SELECT reading FROM readings", expected_commit: null });
  const whole = `${origin}/api/v1/views/${view}/snapshot`;
  await page.route(whole, (route) => route.fulfill({ status: 413, json: { error: { code: "SNAPSHOT_LIMIT" } } }));
  await button("Refresh").click();
  await page.getByText("This result exceeds the whole snapshot limit.", { exact: true }).waitFor();
  await button("Open paged snapshot").focus();
  await page.keyboard.press("Enter");
  const result = page.locator(".result");
  const range = (from, to, total = 205) => result.getByText(`Rows ${from}–${to} of ${total} distinct rows`, { exact: false });
  await range(1, 100).waitFor();
  const pinned = `Pinned snapshot at commit ${original.commit_id}, generation 1.`;
  await page.getByText(pinned, { exact: true }).waitFor();
  await page.getByText("Find rows in pinned snapshot", { exact: true }).click();
  const lookupInput = page.getByLabel("Exact reading value");
  const matches = page.getByRole("region", { name: "Pinned result lookup matches" });
  await lookupInput.fill("205");
  await button("Find matching rows").press("Enter");
  await matches.getByRole("cell", { name: "205", exact: true }).waitFor();
  await matches.getByRole("cell", { name: "1", exact: true }).waitFor();
  await range(1, 100).waitFor();
  await lookupInput.fill("206");
  await button("Find matching rows").press("Enter");
  await page.getByText("No matching rows.", { exact: true }).waitFor();
  await button("Clear matches").click();
  await page.getByText("No matching rows.", { exact: true }).waitFor({ state: "hidden" });

  let holdLookup;
  const lookupReceived = new Promise((resolve) => { holdLookup = resolve; });
  let sendLookup;
  const lookupResume = new Promise((resolve) => { sendLookup = resolve; });
  await page.route(`${origin}/api/v1/snapshot-handles/*/lookup`, async (route) => {
    holdLookup();
    await lookupResume;
    await route.fulfill({ status: 413, json: { error: { code: "RESPONSE_LIMIT" } } });
  }, { times: 1 });
  await lookupInput.fill("205");
  await button("Find matching rows").click();
  await lookupReceived;
  await lookupInput.fill("204");
  sendLookup();
  await page.waitForFunction(() => Array.from(document.querySelectorAll("button")).some((entry) =>
    entry.textContent === "Find matching rows" && !entry.disabled));
  if (await page.getByText(/exceeds the lookup byte limit/).count()) throw new Error("An error for an edited lookup key remained visible.");
  await button("Find matching rows").click();
  await matches.getByRole("cell", { name: "204", exact: true }).waitFor();

  const nextPage = `${origin}/api/v1/snapshot-handles/*/pages/*`;
  await page.route(nextPage, (route) => route.abort(), { times: 1 });
  await button("Next page").click();
  await page.getByRole("alert").getByText(/local engine is unavailable/).waitFor();
  await range(1, 100).waitFor();
  let receivedNext;
  const received = new Promise((resolve) => { receivedNext = resolve; });
  let sendNext;
  const resume = new Promise((resolve) => { sendNext = resolve; });
  await page.route(nextPage, async (route) => {
    const response = await route.fetch();
    receivedNext();
    await resume;
    await route.fulfill({ response });
  }, { times: 1 });
  await button("Next page").click();
  await received;
  try {
    await button("Reconnect session").click();
    await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
    await button("Connect").click();
    await button("Workspace").click();
    await button("Open paged snapshot").waitFor();
  } finally {
    sendNext();
  }
  const opened = page.waitForResponse((response) => response.request().method() === "POST" &&
    response.url() === `${origin}/api/v1/views/${view}/snapshot-handles`);
  await button("Open paged snapshot").click();
  const oldLease = await (await opened).json();
  await range(1, 100).waitFor();
  const revised = await write("catalog/view-replacements", { view_id: view, operation_id: replacement,
    expected_commit: original.commit_id, expected_generation: "1", sql: "SELECT COUNT(*) AS n FROM readings" });
  await page.unroute(whole);

  await page.getByText("Find rows in pinned snapshot", { exact: true }).click();
  await lookupInput.fill("205");
  await button("Find matching rows").press("Enter");
  await matches.getByRole("cell", { name: "205", exact: true }).waitFor();
  await matches.getByText(`Rows matched at commit ${original.commit_id}, generation 1`, { exact: true }).waitFor();

  await button("Next page").click();
  await range(101, 200).waitFor();
  await page.getByText(pinned, { exact: true }).waitFor();
  await button("Next page").click();
  await range(201, 205).waitFor();
  await page.route(`${origin}/api/v1/snapshot-handles/*/export`, (route) => route.fulfill({
    contentType: "application/x-ndjson", body: '{"kind":"header"}\n',
  }), { times: 1 });
  await button("Prepare export").click();
  await page.getByRole("alert").getByText(/Export incomplete/).waitFor();
  if (await page.getByRole("link", { name: "Download completion manifest" }).count()) {
    throw new Error("Interrupted export offered a completion manifest.");
  }
  await button("Prepare export").click();
  const links = [page.getByRole("link", { name: "Download result rows" }),
    page.getByRole("link", { name: "Download completion manifest" })];
  for (const link of links) {
    await link.waitFor();
    const pending = page.waitForEvent("download");
    await link.click();
    const download = await pending;
    if (download.suggestedFilename() !== await link.getAttribute("download")) {
      throw new Error("The download did not use the pinned result filename.");
    }
    await download.saveAs(`output/playwright/${download.suggestedFilename()}`);
  }
  const invalidated = await page.request.delete(`${origin}/api/v1/snapshot-handles/${oldLease.handle}`, { headers: { authorization } });
  if (!invalidated.ok()) throw new Error("Could not retire the disposable pinned lookup lease.");
  await button("Find matching rows").press("Enter");
  await page.getByRole("alert").getByText("This snapshot expired. Open a fresh result to continue.", { exact: true }).waitFor();
  await page.getByText(`Last complete page at commit ${original.commit_id}, generation 1.`, { exact: true }).waitFor();
  await range(201, 205).waitFor();
  await button("Open fresh snapshot").click();
  await page.getByText(`Pinned snapshot at commit ${revised.commit_id}, generation 2.`, { exact: true }).waitFor();
  await range(1, 1, 1).waitFor();
  await matches.waitFor({ state: "hidden" });
  await page.getByText("Find rows in pinned snapshot", { exact: true }).waitFor({ state: "hidden" });

  const release = page.waitForResponse((response) => response.request().method() === "DELETE" &&
    response.url().startsWith(origin + "/api/v1/snapshot-handles/"));
  await button("Close snapshot").click();
  if (!(await release).ok()) throw new Error("Close did not release the snapshot.");
  await button("Open paged snapshot").waitFor();
  return "Exact pinned lookup outside the page, replacement, expiry, keyboard paging, failed request, immutable export, interrupted export, refresh and close passed";
}
