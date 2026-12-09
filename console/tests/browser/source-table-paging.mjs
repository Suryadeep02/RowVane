async (page, phase) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback sample.");
  page.setDefaultTimeout(8_000);
  const id = (suffix) => `6dd6e3ec-1d26-4890-9ffc-${String(suffix).padStart(12, "0")}`;
  const table = id(1), key = id(2), label = id(3), producer = id(4), textTable = id(5), textKey = id(6);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const cell = (type, value) => ({ type, value });
  const int = (index) => cell("int64", (9_007_199_254_740_993n + BigInt(index) * 2n).toString());
  const text = (value) => cell("text", value);
  const inspectPath = `${origin}/api/v1/tables/${table}/inspect`;
  const rows = page.getByRole("region", { name: "Source table rows" }).locator("tbody tr");
  const firstLabel = (label) => rows.first().getByText(JSON.stringify(label), { exact: true });
  const read = page.getByLabel("Browse table");
  if (phase === "after-restart") {
    await button("Workspace").click();
    const statusReply = page.waitForResponse((response) => response.url() === origin + "/api/v1/status");
    await button("Refresh").click();
    const status = await (await statusReply).json();
    const old = await page.evaluate(() => ({ run: document.body.dataset.pagingRun, cut: document.body.dataset.pagingCut }));
    if (status.run_id === old.run || status.published_commit !== old.cut) throw new Error("Expected a same-cut restart.");
    await read.selectOption(table);
    await page.evaluate(() => { document.body.dataset.releasePage = "yes"; });
    await page.waitForFunction(() => document.body.dataset.releasedPage === "yes");
    if (await rows.count()) throw new Error("A held page from the old run appeared after restart.");
    await button("Read first rows").click();
    await firstLabel("Part 0").waitFor();
    const pageReply = page.waitForResponse((response) => response.url() === inspectPath);
    await button("Next rows").click();
    const fresh = await (await pageReply).json();
    if (fresh.run_id !== status.run_id || fresh.published_commit !== old.cut) {
      throw new Error("The new continuation did not use the restarted run and original commit.");
    }
    await firstLabel("Part 20").waitFor();
    return "Discarded a held source page across a same-cut restart and resumed on the new run.";
  }
  await page.getByText("Connected", { exact: true }).waitFor();
  const captured = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const authorization = await (await captured).headerValue("authorization");
  async function post(path, data) {
    const response = await page.request.post(`${origin}/api/v1/${path}`, { headers: { authorization }, data });
    if (!response.ok()) throw new Error(`${path} returned ${response.status()}`);
    return response.json();
  }
  const insert = (index, title) => ({ op: "insert", table_id: table, row: [text(title), int(index)] });
  async function submit(sequence, mutations) {
    return post("transactions", { producer_id: producer, sequence: String(sequence), expected_commit: null, mutations });
  }
  await post("catalog/tables", { table_id: table, definition: { name: "Inventory pages", primary_key_column_id: key,
    columns: [{ column_id: label, name: "Label", type: "text", nullable: false },
      { column_id: key, name: "ID", type: "int64", nullable: false }] } });
  await post("catalog/tables", { table_id: textTable, definition: { name: "Text pages", primary_key_column_id: textKey,
    columns: [{ column_id: textKey, name: "SKU", type: "text", nullable: false }] } });
  await post("producers", { producer_id: producer, definition: { label: "Source table paging fixture" } });
  await submit(1, [
    ...Array.from({ length: 45 }, (_, index) => insert(index, `Part ${index}`)),
    ...["A\r", "A\r\n", "A\r\nB", "A\n", "\uE000", "\u{10000}"].map((key) =>
      ({ op: "insert", table_id: textTable, row: [text(key)] })),
  ]);
  await button("Workspace").click();
  await button("Refresh").click();
  await read.locator(`option[value="${table}"]`).waitFor({ state: "attached" });
  await read.selectOption(table);
  const firstResponse = page.waitForResponse((response) => response.url() === inspectPath);
  await button("Read first rows").click();
  const initial = await firstResponse;
  if (!initial.ok()) throw new Error(`First page returned ${initial.status()}.`);
  await firstLabel("Part 0").waitFor();

  let staleStatus;
  await page.route(inspectPath, async (route) => {
    const request = route.request();
    const { query, expected } = request.postDataJSON();
    if (query.after?.value !== int(19).value) throw new Error("Wrong first continuation key.");
    if (await request.headerValue("authorization") !== authorization || await request.headerValue("x-rowvane-write-epoch")) {
      throw new Error("Paging did not use the regular session capability.");
    }
    await submit(2, [insert(45, "New part")]);
    const response = await route.fetch();
    staleStatus = response.status();
    const first = await initial.json();
    if (expected.run_id !== first.run_id || expected.published_commit !== first.published_commit) {
      throw new Error("The continuation did not use the first page's checked cut.");
    }
    await route.fulfill({ response });
  }, { times: 1 });
  const next = button("Next rows");
  await next.focus();
  await page.keyboard.press("Enter");
  await page.getByRole("alert").getByText(/published cut changed/i).waitFor();
  if (staleStatus !== 409 || !(await next.isDisabled())) throw new Error("The stale continuation can be retried.");
  await button("Start over").click();
  await page.getByText("Showing the first 20 of 46 rows by primary key.", { exact: true }).waitFor();

  await next.focus();
  await page.keyboard.press("Enter");
  await firstLabel("Part 20").waitFor();
  if (!(await next.evaluate((element) => document.activeElement === element))) throw new Error("Next lost keyboard focus.");
  await page.keyboard.press("Enter");
  await firstLabel("Part 40").waitFor();
  if (await rows.count() !== 6 || !(await next.isDisabled())) throw new Error("Final page bounds are wrong.");

  await button("Start over").click();
  await firstLabel("Part 0").waitFor();
  let resolveHeld, releaseHeld, finishHeld;
  const held = new Promise((resolve) => { resolveHeld = resolve; });
  const release = new Promise((resolve) => { releaseHeld = resolve; });
  const finished = new Promise((resolve) => { finishHeld = resolve; });
  await page.route(inspectPath, async (route) => {
    const response = await route.fetch();
    resolveHeld(response.status());
    await release;
    await route.fulfill({ response }).catch(() => {});
    finishHeld();
  }, { times: 1 });
  await next.click();
  if (await held !== 200) throw new Error("Could not hold a real next-page reply.");
  try {
    await submit(3, [insert(46, "Another part")]);
    await button("Refresh").click();
    await page.getByText("A newer commit is available.", { exact: true }).waitFor();
  } finally {
    releaseHeld();
  }
  await finished;
  await firstLabel("Part 0").waitFor();
  await button("Start over").click();
  await page.getByText("Showing the first 20 of 47 rows by primary key.", { exact: true }).waitFor();

  const input = page.getByLabel("Exact primary key");
  await input.fill((BigInt(int(24).value) + 1n).toString());
  await button("Browse after key").click();
  await firstLabel("Part 25").waitFor();
  await input.fill(int(46).value);
  await button("Find row").click();
  await firstLabel("Another part").waitFor();

  await read.selectOption(textTable);
  await page.getByLabel("Enter a JSON string").check();
  await input.fill(JSON.stringify("A\r\n"));
  await button("Browse after key").click();
  await rows.first().waitFor();
  const remainingKeys = ["A\r\nB", "\uE000", "\u{10000}"].map((key) => JSON.stringify(key));
  if (JSON.stringify(await rows.allTextContents()) !== JSON.stringify(remainingKeys)) {
    throw new Error("TEXT seek lost its exact CRLF boundary.");
  }
  await input.fill(JSON.stringify("\u{10000}"));
  await button("Browse after key").click();
  await page.getByText("No rows follow that key.", { exact: true }).waitFor();
  if (await rows.count()) throw new Error("An exclusive seek returned its last key.");
  if (phase === "hold-for-restart") {
    await read.selectOption(table);
    await button("Read first rows").click();
    await firstLabel("Part 0").waitFor();
    await page.route(inspectPath, async (route) => {
      const reply = await route.fetch();
      if (!reply.ok()) throw new Error("Could not hold a page for the restart check.");
      const { run_id: run, published_commit: cut } = await reply.json();
      await page.evaluate(({ run, cut }) => {
        document.body.dataset.pagingRun = run;
        document.body.dataset.pagingCut = cut;
      }, { run, cut });
      await page.waitForFunction(() => document.body.dataset.releasePage === "yes", undefined, { timeout: 45_000 });
      await route.fulfill({ response: reply }).catch(() => {});
      await page.evaluate(() => { document.body.dataset.releasedPage = "yes"; });
    }, { times: 1 });
    await next.click();
    await page.waitForFunction(() => document.body.dataset.pagingRun !== undefined);
    await button("Reconnect session").click();
    await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor();
  }
  return "Source paging verified stale rejection, fresh restart, keyboard focus, held replies and exact seeks.";
}
