async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1") throw new Error("Use an empty disposable loopback RowVane workspace.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const writeHeading = page.getByRole("heading", { name: "Batch composer", exact: true });
  const createTable = page.locator("summary").filter({ hasText: /^Create a table$/ });
  const editor = page.locator(".table-creation").filter({ has: createTable });
  const report = page.locator(".report-builder");
  const draft = page.getByLabel("SQL draft");
  const column = (index) => editor.getByRole("group", { name: "Column " + index, exact: true });

  await button("Workspace").click();
  await page.setViewportSize({ width: 390, height: 844 });
  await button("Enable writes in this tab").click();
  await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
  await createTable.press("Enter");
  await editor.getByLabel("Table name").fill('Warehouse "Stock"');
  await column(1).getByLabel("Name", { exact: true }).fill("Item ID");
  for (const [index, name, type] of [[2, 'On "Hand"', "int64"], [3, "total", "text"], [4, "active", "bool"]]) {
    await button("Add column").press("Enter");
    await column(index).getByLabel("Name", { exact: true }).fill(name);
    await column(index).getByRole("combobox", { name: "Type", exact: true }).selectOption(type);
  }
  await column(3).getByLabel("Allow NULL", { exact: true }).check();
  await button("Create table").press("Enter");
  await editor.getByText("Table created at commit 2.", { exact: true }).waitFor();
  await createTable.press("Enter");
  await report.locator("summary").press("Enter");
  if (!await report.evaluate((panel) => panel.scrollWidth <= panel.clientWidth + 1))
    throw new Error("The report builder overflows at 390 px.");
  await report.getByRole("checkbox", { name: "total", exact: true }).uncheck();
  await report.getByRole("checkbox", { name: "active", exact: true }).uncheck();
  await button("Use SQL draft").press("Enter");
  if (await draft.inputValue() !== 'SELECT "Item ID", "On ""Hand""" FROM "Warehouse ""Stock"""' ||
      !await draft.evaluate((input) => input === document.activeElement))
    throw new Error("The projection draft has the wrong columns or did not receive keyboard focus.");

  await report.getByLabel("Report calculation").selectOption("sum");
  const sumColumn = report.getByLabel("Sum column");
  const choices = await sumColumn.locator("option").allTextContents();
  if (choices.join("|") !== 'Item ID|On "Hand"') throw new Error("SUM offered a nonnumeric source column.");
  await sumColumn.selectOption({ label: 'On "Hand"' });
  await report.getByLabel("Group by").selectOption({ label: "total" });
  await button("Use SQL draft").press("Enter");
  const generated = 'SELECT "total", SUM("On ""Hand""") AS "total_value" FROM "Warehouse ""Stock""" GROUP BY "total"';
  if (await draft.inputValue() !== generated) throw new Error("The grouped draft did not quote names or avoid the alias collision.");
  await page.getByLabel("View name").fill("inventory_summary");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 2", { exact: true }).waitFor();
  await button("Register view").click();
  const result = page.locator(".result");
  await result.getByText("Commit 3 · Generation 1", { exact: true }).waitFor();

  await writeHeading.waitFor();
  const id = page.getByLabel("Item ID int64", { exact: true });
  const amount = page.getByLabel('On "Hand" int64', { exact: true });
  const category = page.getByLabel("total text", { exact: true });
  const nullCategory = page.getByLabel("Set total to NULL", { exact: true });
  const active = page.getByLabel("active bool", { exact: true });
  await id.fill("1");
  await amount.fill("9");
  await category.fill("North");
  await active.selectOption("true");
  await button("Add operation to preview").click();
  await id.fill("2");
  await amount.fill("4");
  await nullCategory.check();
  await active.selectOption("false");
  await button("Add operation to preview").click();
  await button("Submit batch").click();
  async function check(commit, north) {
    await result.getByText("Commit " + commit + " · Generation 1", { exact: true }).waitFor();
    const rows = await result.locator("tbody tr").evaluateAll((elements) => elements.map((element) =>
      Array.from(element.querySelectorAll("td"), (cell) => cell.innerText).join(",")));
    if (rows.sort().join("|") !== '"North",' + north + ',1|NULL,4,1')
      throw new Error("Wrong grouped totals after commit " + commit + ": " + rows.join("|"));
    await page.getByRole("heading", { name: "Batch preview", exact: true }).waitFor({ state: "hidden" });
  }
  await check("4", "9");
  await page.getByRole("combobox", { name: "Operation", exact: true }).selectOption("upsert");
  await id.fill("1");
  await amount.fill("12");
  await nullCategory.uncheck();
  await category.fill("North");
  await active.selectOption("true");
  await button("Add operation to preview").click();
  await button("Submit batch").click();
  await check("5", "12");

  await page.getByLabel("View name").fill("inventory_copy");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 5", { exact: true }).waitFor();
  await page.route("**/api/v1/catalog/view-builds", async (route) => {
    const committed = await route.fetch({ maxRedirects: 0 });
    if (!committed.ok()) throw new Error("The loaded view build did not commit.");
    await route.abort("connectionreset");
  }, { times: 1 });
  await button("Build view from loaded data").click();
  await button("Retry exact view operation").waitFor();
  if (await button("Use SQL draft").isEnabled() || await report.getByLabel("Report calculation").isEnabled() ||
      await draft.inputValue() !== generated)
    throw new Error("The report builder can overwrite an unconfirmed view build.");
  await button("Retry exact view operation").click();
  await page.getByText("Generation 1 committed at 6.", { exact: true }).waitFor();

  await page.route("**/api/v1/catalog", async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    const catalog = await reply.json();
    const definition = catalog.operations.find((entry) => entry.operation === "create_table").definition;
    definition.columns = definition.columns.filter((item) => item.name !== 'On "Hand"' && item.name !== "total");
    await route.fulfill({ response: reply, json: catalog });
  }, { times: 1 });
  await button("Refresh").click();
  await page.waitForFunction(() => !Array.from(document.querySelector("#report-measure").options)
    .some((option) => option.textContent === 'On "Hand"'));
  if (await button("Use SQL draft").isEnabled())
    throw new Error("Removing selected catalog columns silently changed the report.");
  await report.getByLabel("Sum column").selectOption({ label: "Item ID" });
  if (await button("Use SQL draft").isEnabled())
    throw new Error("The stale grouping choice was silently dropped.");
  await report.getByLabel("Group by").selectOption({ label: "All rows together" });
  await button("Use SQL draft").press("Enter");
  if (await draft.inputValue() !== 'SELECT SUM("Item ID") AS "total" FROM "Warehouse ""Stock"""')
    throw new Error("Selecting new columns did not replace the stale choices.");
  return "Built a grouped report for quoted names, verified a live correction and pending view protection, and required explicit reselection after catalog drift.";
}
