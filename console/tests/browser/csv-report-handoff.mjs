async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(12_000);
  await page.setViewportSize({ width: 320, height: 820 });
  const { fixture, phase } = await page.evaluate(() => ({ fixture: JSON.parse(document.body.dataset.viewRecovery),
    phase: document.body.dataset.csvHandoffPhase ?? "empty" }));
  const review = JSON.parse(fixture.review);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const panel = page.locator("#workspace-csv-review");
  const choose = (label, name, contents) => panel.getByLabel(label, { exact: true }).setInputFiles({
    name, mimeType: name.endsWith(".csv") ? "text/csv" : "application/json", buffer: Buffer.from(contents),
  });
  const check = panel.getByRole("button", { name: "Check live destination", exact: true });
  const checkNow = async (stage) => {
    try { await check.press("Enter"); }
    catch { throw new Error(`${stage}: destination control unavailable; ${await page.locator(".state").first().innerText()}; ${await panel.locator('summary').allTextContents()}`); }
  };
  const open = panel.getByRole("button", { name: "Open draft in Query editor", exact: true });
  const editor = page.locator("#workspace-query-editor");
  const draft = editor.getByLabel("SQL draft", { exact: true });
  const offer = editor.getByRole("region", { name: "CSV report draft", exact: true });
  const reportSql = 'SELECT "category", SUM("quantity") AS "total" FROM "inventory_handoff" GROUP BY "category"';
  const unsaved = 'SELECT COUNT(*) AS n FROM "inventory_handoff"';
  if (phase === "empty") {
    await button("Workspace").press("Enter");
    await button("Import a CSV").press("Enter");
    await panel.getByText("Prepare a CSV import", { exact: true }).and(page.locator(":focus")).waitFor();
    await choose("CSV review file", "forged.review.json", JSON.stringify({ ...review, source_id: "68d26070-31a0-44be-8efe-000000000099" }));
    await panel.getByRole("heading", { name: "Import into inventory_handoff", exact: true }).waitFor();
    await choose("Original CSV to verify", "inventory.csv", fixture.csv);
    await panel.getByText("The selected CSV matches the reviewed file.", { exact: true }).waitFor();
    await choose("Prepared CSV plan to verify", "inventory.plan.json", fixture.plan);
    await panel.getByText(/Use a native prepared snapshot plan with matching table, source and column IDs/).waitFor();
    if (await check.count()) throw new Error("A forged review with a valid plan digest exposed direct handoff.");
    await choose("CSV review file", "inventory.review.json", fixture.review);
    await panel.getByRole("heading", { name: "Import into inventory_handoff", exact: true }).waitFor();
    await choose("Original CSV to verify", "inventory.csv", fixture.csv);
    await panel.getByText("The selected CSV matches the reviewed file.", { exact: true }).waitFor();
    await choose("Prepared CSV plan to verify", "inventory.plan.json", fixture.plan);
    await panel.getByText("The prepared plan matches this review.", { exact: true }).waitFor();
    await panel.getByText("Draft your first report", { exact: true }).press("Enter");
    await panel.getByLabel("Group rows by", { exact: true }).selectOption("category");
    await panel.getByLabel("Measure", { exact: true }).selectOption("quantity");
    if (await open.isEnabled()) throw new Error("A bound file review alone unlocked draft handoff.");
    await checkNow("Empty destination");
    await panel.getByRole("alert").getByText(/reviewed table ID or schema does not match/).waitFor();
    if (await open.isEnabled() || await draft.inputValue()) throw new Error("An absent destination opened a draft.");
    return "Empty workspace CSV shortcut focused the wizard and refused a missing live destination.";
  }

  if (phase === "table-only") {
    await button("Refresh").press("Enter");
    await checkNow("Table without source");
    await panel.getByRole("alert").getByText(/reviewed ordered source does not match/).waitFor();
    if (await open.isEnabled()) throw new Error("A created table without the reviewed source unlocked the draft.");
    return "The actual catalog plan created a table, but the missing source binding correctly prevented handoff.";
  }

  if (phase === "registered") {
    await button("Refresh").press("Enter");
    await checkNow("Registered source");
    await panel.getByText(/Source offset 0; planned batches 2.*confirm completion/).waitFor();

    // A different table ID with the same visible table name must never be treated as the reviewed destination.
    await page.route(origin + "/api/v1/catalog", async (route) => {
      const reply = await route.fetch();
      const catalog = await reply.json();
      catalog.operations = catalog.operations.map((operation) => operation.catalog_id === review.table_id ?
        { ...operation, catalog_id: "5ce33900-9b27-4a8f-a606-000000000099" } : operation);
      await route.fulfill({ response: reply, json: catalog });
    }, { times: 1 });
    await checkNow("Conflicting table ID");
    await panel.getByRole("alert").getByText(/reviewed table ID or schema does not match/).waitFor();
    if (await open.isEnabled()) throw new Error("A same-name different-ID table unlocked the draft.");

    await page.route(origin + "/api/v1/catalog", async (route) => {
      const reply = await route.fetch();
      const catalog = await reply.json();
      const altered = (definition) => ({ ...definition, columns: definition.columns.map((column) => column.name === "quantity"
        ? { ...column, column_id: "5ce33900-9b27-4a8f-a606-000000000098" } : column) });
      catalog.operations = catalog.operations.map((operation) => operation.catalog_id === review.table_id ?
        { ...operation, definition: altered(operation.definition) } : operation);
      if (catalog.tables) catalog.tables = catalog.tables.map((table) => table.table_id === review.table_id ?
        { ...table, definition: altered(table.definition) } : table);
      await route.fulfill({ response: reply, json: catalog });
    }, { times: 1 });
    await checkNow("Conflicting column ID");
    await panel.getByRole("alert").getByText(/reviewed table ID or schema does not match/).waitFor();
    if (await open.isEnabled()) throw new Error("A same-name different-ID column unlocked the draft.");

    let release;
    const held = new Promise((resolve) => { release = resolve; });
    let captured;
    const arrived = new Promise((resolve) => { captured = resolve; });
    await page.route(origin + "/api/v1/catalog", async (route) => {
      const reply = await route.fetch();
      captured();
      await held;
      await route.fulfill({ response: reply }).catch(() => {});
    }, { times: 1 });
    await checkNow("Held destination request");
    await arrived;
    await choose("Original CSV to verify", "inventory.csv", fixture.csv.replace("0012", "0099"));
    await panel.getByText(/This CSV differs from the reviewed file/).waitFor();
    release();
    if (await open.count()) throw new Error("A changed original file left the destination handoff available.");
    await choose("Original CSV to verify", "inventory.csv", fixture.csv);
    await panel.getByText("The selected CSV matches the reviewed file.", { exact: true }).waitFor();
    await panel.getByText("Draft your first report", { exact: true }).press("Enter");
    await panel.getByLabel("Group rows by", { exact: true }).selectOption("category");
    await panel.getByLabel("Measure", { exact: true }).selectOption("quantity");
    if (await open.isEnabled()) throw new Error("A late destination check revived a stale file review.");
    await checkNow("Reopened original files");
    await panel.getByText(/Source offset 0; planned batches 2/).waitFor();
    await open.press("Enter");
    await draft.and(page.locator(":focus")).waitFor();
    if (await draft.inputValue() !== reportSql) throw new Error("The empty editor did not open the checked CSV draft.");
    await draft.fill(unsaved);
    await open.press("Enter");
    await offer.waitFor();
    if (await draft.inputValue() !== unsaved) throw new Error("An offer overwrote an unsaved SQL draft.");
    await offer.getByRole("button", { name: "Dismiss CSV draft" }).press("Enter");
    if (await draft.inputValue() !== unsaved) throw new Error("Dismissal altered a draft.");
    await open.press("Enter");
    await offer.getByRole("button", { name: "Replace current SQL draft" }).waitFor();
    await panel.getByLabel("Measure", { exact: true }).selectOption("");
    await offer.waitFor({ state: "detached" });
    if (await draft.inputValue() !== unsaved) throw new Error("Changing the CSV measure changed unsaved SQL.");
    await panel.getByLabel("Measure", { exact: true }).selectOption("quantity");
    await open.press("Enter");
    await offer.waitFor();
    await page.route(origin + "/api/v1/catalog", async (route) => {
      await route.fulfill({ status: 503, contentType: "application/json", body: JSON.stringify({ error: { code: "UNAVAILABLE" } }) });
    }, { times: 1 });
    await checkNow("Refused recheck");
    await panel.getByRole("alert").waitFor();
    await offer.waitFor({ state: "detached" });
    if (await draft.inputValue() !== unsaved || await open.isEnabled()) throw new Error("A failed destination recheck retained an old offer.");
    await checkNow("Recovery from refused check");
    await panel.getByText(/Source offset 0; planned batches 2/).waitFor();
    await open.press("Enter");
    await offer.waitFor();
    await page.route(origin + "/api/v1/status", async (route) => {
      await route.fulfill({ status: 503, contentType: "application/json", body: JSON.stringify({ error: { code: "UNAVAILABLE" } }) });
    }, { times: 1 });
    await button("Refresh").press("Enter");
    await page.getByText("Stale", { exact: true }).waitFor();
    await offer.waitFor({ state: "detached" });
    if (await draft.inputValue() !== unsaved) throw new Error("A failed refresh changed unsaved SQL.");
    await button("Refresh").click();
    await page.getByText("Connected", { exact: true }).waitFor();
    await checkNow("Recovery from failed refresh");
    await panel.getByText(/Source offset 0; planned batches 2/).waitFor();
    await open.press("Enter");
    await offer.getByRole("button", { name: "Replace current SQL draft" }).waitFor();
    return "A matching unimported source can open a draft, but file races and unconfirmed replacement preserve the editor.";
  }

  if (phase !== "imported") throw new Error("Unknown disposable fixture phase.");
  const auth = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const authorization = await (await auth).headerValue("authorization");
  await offer.waitFor({ state: "detached" });
  if (await draft.inputValue() !== unsaved) throw new Error("An imported source changed unsaved SQL.");
  await checkNow("Completed native import");
  await panel.getByText(/Source offset 2; planned batches 2.*confirm completion/).waitFor();
  await open.press("Enter");
  await offer.getByRole("button", { name: "Replace current SQL draft" }).press("Enter");
  await draft.and(page.locator(":focus")).waitFor();
  if (await draft.inputValue() !== reportSql) throw new Error("Explicit replacement did not open exact reviewed SQL.");
  await button("Enable writes in this tab").press("Enter");
  await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
  await editor.getByLabel("View name").fill("Imported inventory totals");
  await button("Validate SQL").press("Enter");
  await button("Preview rows").press("Enter");
  const preview = editor.getByRole("region", { name: "Query preview rows" });
  await preview.getByRole("row", { name: /A.*11/ }).waitFor();
  const build = button("Build view from loaded data");
  await page.waitForFunction(() => [...document.querySelectorAll("button")].some((element) => element.textContent === "Build view from loaded data" && !element.disabled));
  const registered = page.waitForResponse((response) => response.url().endsWith("/catalog/view-builds") && response.ok());
  await build.press("Enter");
  const view = (await (await registered).json()).view_id;
  const snapshot = await page.request.get(`${origin}/api/v1/views/${view}/snapshot`, { headers: { Authorization: authorization } });
  if (!snapshot.ok()) throw new Error("Could not read the native imported report.");
  const rows = (await snapshot.json()).rows.map((row) => [row.values.map((cell) => cell.value), row.multiplicity]);
  if (JSON.stringify(rows) !== JSON.stringify([[[null, "3"], "1"], [["A", "11"], "1"]]))
    throw new Error("The saved native grouped report differs from the imported CSV.");
  if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1)) throw new Error("CSV handoff overflows at 320px.");
  return "The real completed CLI import invalidated the previous offer, then checked and opened a draft, previewed and built exact native grouped sums.";
}
