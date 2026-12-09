async (page) => {
  const origin = new URL(page.url());
  if (origin.hostname !== "127.0.0.1") throw new Error("Use an empty disposable loopback RowVane workspace.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const editor = page.locator(".table-creation");
  const column = (index) => editor.getByRole("group", { name: "Column " + index, exact: true });
  const field = (index, name) => column(index).getByLabel(name, { exact: true });
  const endpoint = "**/api/v1/catalog/tables";
  const creatingTable = (request) => request.method() === "POST" && request.url().endsWith("/api/v1/catalog/tables");
  const unauthenticated = await page.request.post(new URL("/api/v1/catalog/tables", origin).href, { data: {} });
  if (unauthenticated.status() !== 401) throw new Error("An unauthenticated table request was admitted.");

  await button("Workspace").click();
  await page.setViewportSize({ width: 390, height: 844 });
  await editor.locator("summary").press("Enter");
  if (await button("Create table").isEnabled()) throw new Error("Table creation was enabled before writes.");
  await button("Enable writes in this tab").click();
  await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
  await editor.getByLabel("Table name").fill("inventory");
  await field(1, "Allow NULL").check();
  await button("Create table").press("Enter");
  await editor.getByRole("alert").getByText("Choose a non-null INT64 or TEXT primary key.").waitFor();
  await field(1, "Allow NULL").uncheck();
  await button("Add column").press("Enter");
  if (!await field(2, "Name").evaluate((input) => input === document.activeElement))
    throw new Error("Keyboard focus did not reach the new column.");
  await field(2, "Name").fill("id");
  await button("Create table").press("Enter");
  await editor.getByRole("alert").getByText("Column names must be unique.").waitFor();
  await field(2, "Name").fill("units");
  await button("Add column").press("Enter");
  await field(3, "Name").fill("unit_cost");
  await column(3).getByRole("combobox", { name: "Type", exact: true }).selectOption("decimal");
  await field(3, "Allow NULL").check();
  await field(3, "Scale").fill("10");
  await button("Create table").press("Enter");
  await editor.getByRole("alert").getByText(/^DECIMAL precision must be/).waitFor();
  await field(3, "Scale").fill("2");
  if (!await editor.evaluate((panel) => panel.scrollWidth <= panel.clientWidth + 1))
    throw new Error("The table form overflows its 390 px layout.");

  let original;
  let originalBody;
  let authorization;
  let noteFirstRequest;
  const firstRequest = new Promise((resolve) => { noteFirstRequest = resolve; });
  let releaseFirstRequest;
  const allowFirstRequest = new Promise((resolve) => { releaseFirstRequest = resolve; });
  await page.route(endpoint, async (route) => {
    originalBody = route.request().postData();
    authorization = await route.request().headerValue("authorization");
    noteFirstRequest();
    await allowFirstRequest;
    const reply = await route.fetch({ maxRedirects: 0 });
    original = await reply.json();
    await route.abort("connectionreset");
  }, { times: 1 });
  await button("Create table").press("Enter");
  await firstRequest;
  try {
    await button("Disconnect").click();
    await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
    await button("Connect").press("Enter");
    await button("Workspace").click();
    await editor.locator("summary").press("Enter");
    await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
    if (await editor.getByLabel("Table name").inputValue() !== "inventory" || await editor.getByLabel("Table name").isEnabled())
      throw new Error("Disconnecting this tab released the exact pending table definition.");
    if (await button("Retry exact table creation").isEnabled() || await button("Check catalog").isEnabled())
      throw new Error("A remounted editor can race the original table request.");
  } finally {
    releaseFirstRequest();
  }
  await button("Retry exact table creation").click({ trial: true });
  const resent = page.waitForRequest(creatingTable);
  const result = page.waitForResponse((response) => creatingTable(response.request()));
  await button("Retry exact table creation").press("Enter");
  const receipt = await (await result).json();
  if (original?.commit_id !== "2" || original.replayed_receipt)
    throw new Error("The first table request did not commit exactly once.");
  if ((await resent).postData() !== originalBody || receipt.table_id !== original.table_id ||
      receipt.commit_id !== original.commit_id || receipt.published_commit !== original.published_commit ||
      receipt.replayed_receipt !== true) throw new Error("The retry did not retrieve the exact creation receipt.");
  await editor.getByText("Table created at commit 2.", { exact: true }).waitFor();
  await page.getByLabel("View name").fill("inventory_report");
  await page.getByLabel("SQL draft").fill("SELECT id, units FROM inventory");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 2", { exact: true }).waitFor();
  await button("Register view").click();
  await page.locator(".result").getByText("Commit 3 · Generation 1", { exact: true }).waitFor();

  await page.getByLabel("id int64", { exact: true }).fill("1");
  await page.getByLabel("units int64", { exact: true }).fill("9");
  await page.getByLabel("Set unit_cost to NULL", { exact: true }).check();
  for (const [operation, units, commit] of [["insert", "9", "4"], ["upsert", "12", "5"]]) {
    await page.getByRole("combobox", { name: "Operation", exact: true }).selectOption(operation);
    await page.getByLabel("units int64", { exact: true }).fill(units);
    await button("Add operation to preview").click();
    await button("Submit batch").click();
    const view = page.locator(".result");
    await view.getByText("Commit " + commit + " · Generation 1", { exact: true }).waitFor();
    const values = await view.locator("tbody tr td").allTextContents();
    if (values.join(",") !== "1," + units + ",1") throw new Error("The report has the wrong inventory: " + values.join(","));
    await page.getByRole("heading", { name: "Batch preview", exact: true }).waitFor({ state: "hidden" });
  }

  await editor.getByLabel("Table name").fill("inventory");
  await button("Create table").press("Enter");
  await editor.getByRole("alert").getByText("This table name or identifier is already in use.").waitFor();
  await editor.getByLabel("Table name").fill(" bins ");
  let holdCatalog;
  const catalogHeld = new Promise((resolve) => { holdCatalog = resolve; });
  let releaseCatalog;
  const catalogReleased = new Promise((resolve) => { releaseCatalog = resolve; });
  // Hold an older catalog that has been read but has not reached the console yet.
  let catalogCaptured = false;
  const oldCatalog = async (route) => {
    if (catalogCaptured) return route.continue();
    catalogCaptured = true;
    const reply = await route.fetch({ maxRedirects: 0 });
    const catalog = await reply.json();
    holdCatalog(catalog);
    await catalogReleased;
    await route.fulfill({ status: reply.status(), contentType: "application/json", json: catalog });
  };
  await page.route("**/api/v1/catalog", oldCatalog);
  await button("Refresh").click();
  if ((await catalogHeld).published_commit !== "5") throw new Error("The held catalog was read after creation.");
  try {
    await page.route(endpoint, async (route) => {
      const reply = await route.fetch({ maxRedirects: 0 });
      if (!reply.ok()) throw new Error("The second table was not committed.");
      await route.abort("connectionreset");
    }, { times: 1 });
    await button("Create table").press("Enter");
    await editor.getByRole("alert").getByText(/^Table creation outcome is unknown/).waitFor();
    await button("Check catalog").press("Enter");
    await editor.getByText("Table confirmed in the catalog at commit 6.", { exact: true }).waitFor();
  } finally {
    releaseCatalog();
  }
  await page.waitForFunction(() => Array.from(document.querySelectorAll("option")).some((option) => option.textContent === " bins "));
  await page.unroute("**/api/v1/catalog", oldCatalog);
  return "Created and retried inventory through the console, verified a correction, and confirmed a second table from the catalog.";
}
