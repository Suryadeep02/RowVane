async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  const browse = page.getByLabel("Browse table", { exact: true });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const details = page.locator("details").filter({ has: page.locator("summary", { hasText: /^Report dependencies$/ }) });
  const update = (path, authorization, data) => page.request.post(origin + "/api/v1/" + path, { headers: { authorization }, data });
  const get = (path, authorization) => page.request.get(origin + "/api/v1/" + path, { headers: { authorization } });
  const describe = async () => {
    if (await details.getAttribute("open") === null) await details.locator("summary").click();
    await details.getByRole("button", { name: "Read dependencies", exact: true }).click();
  };
  await button("Open workspace").click();
  await browse.selectOption({ label: "items" });
  const request = page.waitForRequest((request) => request.url() === origin + "/api/v1/catalog/dependencies");
  await describe();
  const authorization = await (await request).headerValue("authorization");
  await details.getByText("Items · Generation 1", { exact: true }).waitFor();
  await details.getByText("App writes", { exact: true }).waitFor();

  let obtained;
  const held = new Promise((resolve) => { obtained = resolve; });
  let release;
  const returnOld = new Promise((resolve) => { release = resolve; });
  let returned;
  const drained = new Promise((resolve) => { returned = resolve; });
  await page.route("**/api/v1/catalog/dependencies", async (route) => {
    const genuine = await route.fetch({ maxRedirects: 0 });
    obtained(await genuine.json());
    await returnOld;
    try {
      await route.fulfill({ response: genuine });
    } catch {
      // Switching table aborts the detached request.
    } finally {
      returned();
    }
  }, { times: 1 });
  await describe();
  const retired = await held;
  const nextTable = "6c574d76-6204-4d38-8a41-265caafd4181";
  const key = "6c574d76-6204-4d38-8a41-265caafd4182";
  const nextSource = "6c574d76-6204-4d38-8a41-265caafd4183";
  try {
    if (retired.views[0]?.generation !== "1") throw new Error("No old dependency reply was held.");
    const table = await update("catalog/tables", authorization, {
      table_id: nextTable, definition: {
        name: "New inventory", primary_key_column_id: key, columns: [
          { column_id: key, name: "id", type: "int64", nullable: false },
        ],
      },
    });
    if (!table.ok()) throw new Error("Could not register the dependency fixture table.");
    const source = await update("sources", authorization, {
      source_id: nextSource, definition: { table_id: nextTable, mode: "versioned", partitions: 2 },
    });
    if (!source.ok()) throw new Error("Could not register the dependency fixture source.");
    const sourceCut = await source.json();
    const replaced = await update("catalog/view-replacements", authorization, {
      operation_id: "6c574d76-6204-4d38-8a41-265caafd4184",
      view_id: retired.views[0].view_id,
      expected_generation: "1", expected_commit: sourceCut.published_commit,
      sql: 'SELECT id FROM "New inventory"',
    });
    if (!replaced.ok()) throw new Error("The live replacement fixture was refused.");
    const changed = await replaced.json();
    await button("Refresh").click();
    await browse.locator('option[value="' + nextTable + '"]').waitFor({ state: "attached" });
    await browse.selectOption(nextTable);
    await describe();
    await details.getByText("Items · Generation 2", { exact: true }).waitFor();
    await details.getByText(nextSource, { exact: true }).waitFor();
    await details.getByText(`Commit ${changed.published_commit} · Schema version 1`, { exact: true }).waitFor();
    const after = await get("status", authorization);
    if (!after.ok() || (await after.json()).published_commit !== changed.published_commit) {
      throw new Error("The browser inspection advanced the workspace cut.");
    }
  } finally {
    release();
  }
  await drained;
  if (await details.getByText("Items · Generation 1", { exact: true }).isVisible()) {
    throw new Error("An old dependency reply replaced the current selection.");
  }
  await page.setViewportSize({ width: 390, height: 844 });
  const bounds = await details.boundingBox();
  if (!bounds || bounds.x < 0 || bounds.x + bounds.width > 391) {
    throw new Error("The dependency inspection did not fit at narrow width.");
  }
  await browse.selectOption({ label: "items" });
  await describe();
  await details.getByText("No saved reports use this table at this commit.", { exact: true }).waitFor();
  await details.getByText("App writes", { exact: true }).waitFor();
  return "Current source ownership and replacement generation were visible, and a held old reply did not overwrite the selected table";
}
