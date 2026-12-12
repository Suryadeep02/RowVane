async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an isolated revenue sample.");
  page.setDefaultTimeout(8000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const status = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const encrypted = (await (await status).json()).capabilities.includes("encrypted_storage");
  await button("Workspace").click();
  const editor = page.getByRole("heading", { name: "Query editor", exact: true }).locator("..");
  const draftPanel = editor.locator(".ai-report-draft");
  await editor.getByText("Draft SQL with AI", { exact: true }).press("Enter");
  const orders = draftPanel.getByRole("checkbox", { name: "orders", exact: true });
  const customers = draftPanel.getByRole("checkbox", { name: "customers", exact: true });
  const downloadButton = button("Download table schemas");
  if (await downloadButton.isEnabled()) throw new Error("The schema selector included tables before selection.");
  await orders.focus();
  await orders.press("Space");
  if (!await orders.isChecked() || await customers.isChecked()) throw new Error("The table selection is incorrect.");
  const columns = draftPanel.getByRole("group", { name: "Columns in orders", exact: true });
  const key = columns.getByRole("checkbox", { name: "id (primary key)", exact: true });
  const customerKey = columns.getByRole("checkbox", { name: "customer_id", exact: true });
  const amount = columns.getByRole("checkbox", { name: "amount_minor", exact: true });
  if (!await key.isChecked() || await key.isEnabled() || await customerKey.isChecked() || await amount.isChecked()) {
    throw new Error("Selecting a table should include only its primary key.");
  }
  await amount.press("Space");

  const remote = [];
  const observe = (request) => {
    if (!request.url().startsWith(origin + "/")) remote.push(request.url());
  };
  page.on("request", observe);
  let downloads = 0;
  page.on("download", () => { downloads++; });
  if (encrypted) {
    await page.evaluate(() => {
      window.schemaPrompts = [];
      window.confirm = (message) => window.schemaPrompts.push(message) >= 2;
    });
    await downloadButton.press("Enter");
    if (downloads) throw new Error("Declining plaintext consent downloaded a schema.");
  }
  const downloadSchema = async () => {
    const download = page.waitForEvent("download");
    await downloadButton.press("Enter");
    const schemaFile = await download;
    if (schemaFile.suggestedFilename() !== "rowvane-report-schema.json") throw new Error("Unexpected schema filename.");
    const chunks = [];
    for await (const chunk of await schemaFile.createReadStream()) chunks.push(chunk);
    await schemaFile.delete();
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  };
  const schema = await downloadSchema();
  const expected = {
    format: "rowvane-report-schema-v1",
    tables: [{ name: "orders", primary_key: "id", columns: [
      { name: "id", type: "int64", nullable: false },
      { name: "amount_minor", type: "int64", nullable: true },
    ] }],
  };
  if (JSON.stringify(schema) !== JSON.stringify(expected) || remote.length || downloads !== 1) {
    throw new Error("The console sent a remote request or downloaded unexpected metadata.");
  }
  if (encrypted) {
    const prompts = await page.evaluate(() => window.schemaPrompts);
    if (prompts.length !== 2 || prompts.some((message) =>
      message !== "Download the selected table schemas as an unencrypted file?")) {
      throw new Error("The encrypted schema download did not confirm both requests.");
    }
  }
  await customers.press("Space");
  await customerKey.press("Space");
  const customerColumns = draftPanel.getByRole("group", { name: "Columns in customers", exact: true });
  await customerColumns.getByRole("checkbox", { name: "segment", exact: true }).press("Space");
  const joined = await downloadSchema();
  const included = Object.fromEntries(joined.tables.map(({ name, columns }) => [name, columns.map((column) => column.name)]));
  if (included.orders.join(",") !== "id,customer_id,amount_minor" || included.customers.join(",") !== "id,segment" ||
      remote.length || downloads !== 2) {
    throw new Error("The join download omitted a selected field or included other data.");
  }
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("The report schema selector overflows a narrow viewport.");
  }

  const sql = "SELECT c.segment, SUM(o.amount_minor) AS total FROM orders AS o JOIN customers AS c " +
    "ON o.customer_id = c.id GROUP BY c.segment\n";
  await editor.locator('input[type="file"]').setInputFiles({
    name: "draft.sql", mimeType: "application/sql", buffer: Buffer.from(sql),
  });
  await editor.getByText("Opened SQL draft.", { exact: true }).waitFor();
  const validated = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/queries/validate");
  await button("Validate SQL").press("Enter");
  const response = await validated;
  if (!response.ok() || response.request().postDataJSON().sql !== sql) {
    throw new Error("The reopened draft did not validate at the running workspace.");
  }
  page.off("request", observe);
  return (encrypted ? "Encrypted" : "Plain") + " schema workflow passed keyboard selection, narrow layout, and SQL draft validation.";
}
