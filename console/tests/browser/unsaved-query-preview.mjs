async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const checkedCommit = (commit) => page.locator("header.bar .connection .numeric")
    .filter({ hasText: new RegExp("^" + commit + "$") }).waitFor();
  const id = (suffix) => "b48dc72d-d152-45ce-8c75-" + String(suffix).padStart(12, "0");
  const request = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const Authorization = await (await request).headerValue("authorization");
  const http = async (route, data) => {
    const url = origin + "/api/v1/" + route;
    const headers = { Authorization };
    const reply = data === undefined ? await page.request.get(url, { headers }) : await page.request.post(url, { headers, data });
    if (!reply.ok()) throw new Error(route + " returned " + reply.status());
    return reply.json();
  };
  const orders = id(1), customers = id(2), producer = id(3);
  for (const [table, name, first, label, type] of [
    [orders, "orders", 11, "customer", "int64"],
    [customers, "customers", 21, "label", "text"],
  ]) {
    await http("catalog/tables", {
      table_id: table, definition: {
        name, primary_key_column_id: id(first), columns: [
          { column_id: id(first), name: "id", type: "int64", nullable: false },
          { column_id: id(first + 1), name: label, type, nullable: false },
        ],
      },
    });
  }
  await http("producers", { producer_id: producer, definition: { label: "draft preview fixture" } });
  const int = (value) => ({ type: "int64", value });
  const text = (value) => ({ type: "text", value });
  const key = "9007199254740993";
  const apply = (sequence, mutations) => http("transactions", {
    producer_id: producer, sequence, expected_commit: null, mutations,
  });
  const seed = await apply("1", [
    { table_id: orders, op: "insert", row: [int("1"), int("9")] },
    { table_id: orders, op: "insert", row: [int("2"), int("9")] },
    { table_id: orders, op: "insert", row: [int("3"), int(key)] },
    { table_id: customers, op: "insert", row: [int("9"), text("matched")] },
  ]);
  const previewPath = origin + "/api/v1/queries/preview";
  const posts = [];
  page.on("request", (request) => {
    if (request.method() === "POST") posts.push(request.url());
  });
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  await checkedCommit(seed.published_commit);
  const draft = page.getByLabel("SQL draft");
  const results = page.getByRole("region", { name: "Query preview rows", exact: true });
  const preview = button("Preview rows");
  const sql = "SELECT o.customer, c.label FROM orders o LEFT JOIN customers c ON o.customer = c.id";
  await page.getByLabel("View name").fill("Before saving");
  await draft.fill(sql);
  const savedCatalog = await http("catalog");
  const attempted = page.waitForResponse((reply) => reply.url() === previewPath);
  await preview.press("Enter");
  const first = await attempted;
  if (!first.ok()) throw new Error("Preview refused the prepared draft with " + (await first.json()).error.code);
  await results.getByText(key, { exact: true }).waitFor().catch(async (error) => {
    const notice = await page.getByRole("alert").allTextContents();
    throw new Error("The successful preview did not render. " + notice.join(" ") + " " + error.message);
  });
  const table = () => results.locator("tbody tr").evaluateAll((rows) =>
    rows.map((row) => Array.from(row.cells).map((cell) => cell.textContent)));
  const expectRows = async (expected) => {
    if (JSON.stringify(await table()) !== JSON.stringify(expected)) throw new Error("Unexpected query preview rows.");
  };
  await expectRows([["9", '"matched"', "2"], [key, "NULL", "1"]]);
  await results.getByText("Draft rows at commit " + seed.published_commit, { exact: true }).waitFor();
  if (!(await button("Build view from loaded data").isDisabled())) throw new Error("Preview enabled a write.");
  const afterPreview = await http("catalog");
  if (afterPreview.published_commit !== savedCatalog.published_commit ||
      JSON.stringify(afterPreview.views) !== JSON.stringify(savedCatalog.views)) {
    throw new Error("Preview advanced the catalog.");
  }

  let observed;
  const gotOldRows = new Promise((resolve) => { observed = resolve; });
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const handler = async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    observed(response.ok());
    await held;
    await route.fulfill({ response }).catch(() => {});
  };
  await page.route(previewPath, handler);
  await preview.press("Enter");
  if (!await gotOldRows) throw new Error("Could not hold an authenticated preview.");
  await draft.fill("SELECT COUNT(*) AS count_orders FROM orders");
  await results.waitFor({ state: "detached" });
  release();
  await page.unroute(previewPath, handler);
  await preview.press("Enter");
  await results.getByRole("columnheader", { name: "count_orders" }).waitFor();
  await expectRows([["3", "1"]]);
  await button("Overview").press("Enter");
  await button("Workspace").press("Enter");
  await results.waitFor({ state: "detached" });

  const corrected = await apply("2", [
    { table_id: customers, op: "insert", row: [int(key), text("joined later")] },
  ]);
  await button("Refresh").press("Enter");
  await checkedCommit(corrected.published_commit);
  await draft.fill(sql);
  await preview.press("Enter");
  await results.getByText("Draft rows at commit " + corrected.published_commit, { exact: true }).waitFor();
  await expectRows([["9", '"matched"', "2"], [key, '"joined later"', "1"]]);
  if (posts.length !== 4 || posts.some((url) => url !== previewPath)) throw new Error("Unexpected browser POST.");
  const previewed = await http("queries/preview", { expected: {
    instance_id: corrected.instance_id, run_id: corrected.run_id, published_commit: corrected.published_commit,
  }, sql });
  const view = id(4);
  await http("catalog/view-builds", {
    view_id: view, operation_id: id(5), name: "checked draft", expected_commit: corrected.published_commit, sql,
  });
  const saved = await http("views/" + view + "/snapshot");
  if (JSON.stringify(saved.rows) !== JSON.stringify(previewed.rows)) throw new Error("The normal build differed from the displayed draft.");
  if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) {
    throw new Error("The preview exceeds the mobile viewport.");
  }
  return "Previewed exact joined rows and multiplicities before saving, dropped a held response after editing SQL, and matched the normal build after a correction.";
}
