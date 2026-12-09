async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback sample.");
  page.setDefaultTimeout(6_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (n) => `763a652c-69df-4f05-9912-${String(n).padStart(12, "0")}`;
  const [table, source, key, amount, view] = [1, 2, 3, 4, 5].map(id);
  const authenticated = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const headers = { Authorization: await (await authenticated).headerValue("authorization") };
  async function api(path, data) {
    const url = origin + "/api/v1/" + path;
    const reply = data === undefined ? await page.request.get(url, { headers })
      : await page.request.post(url, { headers, data });
    if (!reply.ok()) throw new Error(path + " returned " + reply.status());
    return reply.json();
  }
  await api("catalog/tables", { table_id: table, definition: {
    name: "Saved orders", primary_key_column_id: key, columns: [
      { column_id: key, name: "id", type: "int64", nullable: false },
      { column_id: amount, name: "amount", type: "int64", nullable: false },
    ],
  } });
  await api("sources", { source_id: source, definition: { table_id: table, partitions: 2, mode: "versioned" } });
  await api("catalog/views", { view_id: view, name: "Saved amounts", sql: 'SELECT id, amount FROM "Saved orders"' });
  const file = (value) => JSON.stringify({ source_id: source, epoch: "1", partition: 0, offset: "1",
    events: [{ revision: "1", change: { op: "upsert",
      row: [{ type: "int64", value: "2" }, { type: "int64", value }] } }],
  }, null, 2);
  await button("Workspace").press("Enter");
  await button("Refresh").click();
  await button("Enable writes in this tab").press("Enter");
  await page.getByText(/Confirmed sequence 0(?:\.|$)/).waitFor();
  await button("Sources").press("Enter");
  await page.locator(".source-details > summary").filter({ hasText: /^(Saved orders|Source 763a652c)/ }).press("Enter");
  await button("Check a source batch").press("Enter");
  const panel = page.getByRole("region", { name: "Check a source batch", exact: true });
  const input = panel.getByLabel("Batch JSON file");
  const choose = (value) => input.setInputFiles({ name: "batch.json", mimeType: "application/json",
    buffer: Buffer.from(file(value)) });
  const check = panel.getByRole("button", { name: "Check batch", exact: true });
  const submit = panel.getByRole("button", { name: "Submit checked batch", exact: true });
  const checkRoute = origin + "/api/v1/source-batches/check";
  let holdStarted, resumeCheck, holdFinished;
  const held = new Promise((resolve) => { holdStarted = resolve; });
  const resume = new Promise((resolve) => { resumeCheck = resolve; });
  const finished = new Promise((resolve) => { holdFinished = resolve; });
  await page.route(checkRoute, async (route) => {
    const response = await route.fetch();
    holdStarted(response.status());
    await resume;
    await route.fulfill({ response }).catch(() => {});
    holdFinished();
  }, { times: 1 });
  await choose("5813");
  await check.press("Enter");
  if (await held !== 200) throw new Error("Could not hold a genuine preview.");
  try {
    await choose("6281");
  } finally {
    resumeCheck();
  }
  await finished;
  if (await submit.count()) throw new Error("A held check authorized a different file.");
  await check.press("Enter");
  await panel.getByText(/Proposed batch · Checked commit/).waitFor();
  await submit.waitFor();
  if (!await panel.evaluate((element) => element.scrollWidth <= element.clientWidth + 1)) {
    throw new Error("The source batch panel overflows on a narrow screen.");
  }
  const writeRoute = origin + "/api/v1/source-batches";
  const sent = [];
  page.on("request", (request) => {
    if (request.method() === "POST" && request.url() === writeRoute) sent.push(request.postData());
  });
  let committed;
  await page.route(writeRoute, async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    if (!response.ok()) throw new Error("The explicitly submitted batch did not commit.");
    committed = await response.json();
    await route.abort("connectionreset");
  }, { times: 1 });
  await submit.press("Enter");
  await panel.getByRole("alert").getByText(/outcome is unknown/).waitFor();
  if (sent.length !== 1 || sent[0] !== file("6281") || committed?.receipt.offset !== "1") {
    throw new Error("The console did not send only the exact checked file.");
  }
  const persisted = await page.evaluate(() => Object.entries(sessionStorage)
    .find(([key]) => key.startsWith("rowvane.source-batch.v1:"))?.[1]);
  const tracking = JSON.parse(persisted);
  if (tracking.source_id !== source || tracking.offset !== "1" ||
      !/^[a-f0-9]{64}$/.test(tracking.request_sha256) || "events" in tracking || "bearer_token" in tracking) {
    throw new Error("The tab did not retain only the pending receipt identity.");
  }
  const position = await api(`sources/${source}/partitions/0`);
  if (position.latest_receipt.commit !== committed.receipt.commit || position.high_water !== "1") {
    throw new Error("The dropped reply did not leave a durable source receipt.");
  }
  return "Submitted only the latest checked file and lost the real reply after publication.";
}
