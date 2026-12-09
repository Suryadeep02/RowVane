async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1") throw new Error("Use a disposable RowVane workspace.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const retry = button("Retry exact view operation");
  const saved = await page.evaluate(() => JSON.parse(document.body.dataset.lostViewOperation ?? "null"));
  await button("Workspace").click();
  if (saved && await page.evaluate(() => document.body.dataset.differentWorkspace === "true")) {
    if (await retry.count() || await page.getByText(saved.receipt.operation_id, { exact: true }).count() ||
        await page.getByLabel("SQL draft").inputValue())
      throw new Error("A pending view operation was exposed in a different workspace or authority.");
    await button("Disconnect").click();
    return "The other workspace could not see or retry the pending operation.";
  }

  if (!saved) {
    await page.setViewportSize({ width: 390, height: 844 });
    if (await button("Enable writes in this tab").isVisible()) await button("Enable writes in this tab").click();
    await page.getByText(/Confirmed sequence 0/).waitFor();
    const replace = await page.evaluate(() => document.body.dataset.replaceView === "true");
    await page.getByLabel("Materialized view").selectOption({ label: "Sales queue report" });
    const sql = 'SELECT SUM(units) AS total FROM "Sales Queue"';
    if (!replace) await page.getByLabel("View name").fill("Loaded sales total");
    await page.getByLabel("SQL draft").fill(sql);
    await button("Validate SQL").press("Enter");
    await page.getByText(/^Bound plan at commit /).waitFor();
    const path = replace ? "/api/v1/catalog/view-replacements" : "/api/v1/catalog/view-builds";
    await page.route("**" + path, async (route) => {
      const response = await route.fetch({ maxRedirects: 0 });
      const receipt = await response.json();
      if (!response.ok() || receipt.outcome !== "committed" || receipt.replayed_receipt) throw new Error("The view change did not commit once.");
      const body = route.request().postData();
      await page.evaluate((value) => { document.body.dataset.lostViewOperation = value; }, JSON.stringify({ path, body, receipt }));
      await route.abort("connectionreset");
    }, { times: 1 });
    await (replace ? button("Replace Sales queue report generation 1") : button("Build view from loaded data")).press("Enter");
    await retry.waitFor();
    if (await page.evaluate((draft) => [...Object.values(localStorage), ...Object.values(sessionStorage)]
      .some((entry) => entry.includes(draft) || entry.includes("SUM(units)")), sql))
      throw new Error("The pending SQL was saved in browser storage.");
    await button("Disconnect").click();
    await page.getByRole("heading", { name: "Connect to your local engine" }).waitFor();
    return "The daemon committed a view change. Its browser reply was lost before Disconnect.";
  }

  const recovery = await page.evaluate(() => document.body.dataset.viewRecovery);
  if (recovery === "retired") {
    await page.getByText("Manage client slots", { exact: true }).press("Enter");
    await button("Activate next generation").press("Enter");
    await page.getByText(/Confirmed sequence 0/).waitFor();
  }
  await retry.click({ trial: true });
  if (await button("Register view").isEnabled() || await button("Build view from loaded data").count())
    throw new Error("Another write can start while the view outcome is unresolved.");
  if (await page.getByLabel("SQL draft").inputValue() !== JSON.parse(saved.body).sql)
    throw new Error("The restored editor did not show the pending SQL.");
  const matches = (request) => request.method() === "POST" && request.url().endsWith(saved.path);
  if (recovery === "superseded") {
    const response = page.waitForResponse((reply) => matches(reply.request()));
    await retry.press("Enter");
    if ((await response).status() !== 409) throw new Error("The stale replacement did not conflict.");
    await button("Release pending replacement").press("Enter");
    const draft = page.getByLabel("SQL draft");
    if (!await draft.isEditable() || await draft.inputValue() !== JSON.parse(saved.body).sql)
      throw new Error("Releasing the replacement discarded its editable draft.");
    await button("Validate SQL").press("Enter");
    await page.getByText(/^Bound plan at commit /).waitFor();
    return "A superseded replacement kept its SQL for editing after explicit release.";
  }
  const catalog = "**/api/v1/catalog";
  await page.route(catalog, (route) => route.abort("connectionreset"));
  const sent = page.waitForRequest(matches);
  const response = page.waitForResponse((reply) => matches(reply.request()));
  await retry.press("Enter");
  const replay = await (await response).json();
  if ((await sent).postData() !== saved.body || !replay.replayed_receipt ||
      replay.commit_id !== saved.receipt.commit_id || replay.published_commit !== saved.receipt.published_commit ||
      replay.view_id !== saved.receipt.view_id || replay.operation_id !== saved.receipt.operation_id ||
      replay.generation !== saved.receipt.generation || replay.run_id === saved.receipt.run_id)
    throw new Error("The new daemon run did not return the exact view operation receipt.");
  await page.getByText("The view change committed. Refresh the catalog to continue.", { exact: true }).waitFor();
  if (await button("Register view").isEnabled()) throw new Error("Writes unlocked before the catalog was verified.");
  await page.unroute(catalog);
  let resent = false;
  await page.route("**" + saved.path, async (route) => {
    resent = true;
    await route.abort("connectionreset");
  });
  await page.route("**/api/v1/producers/*/status", (route) => route.abort("connectionreset"));
  await button("Refresh committed view").press("Enter");
  await page.getByText(`Generation ${replay.generation} committed at ${replay.commit_id}.`, { exact: true }).waitFor();
  await retry.waitFor({ state: "hidden" });
  if (resent || await page.getByLabel("Materialized view").inputValue() !== replay.view_id)
    throw new Error("The console did not refresh and select the verified view.");
  await page.evaluate(() => { delete document.body.dataset.lostViewOperation; });
  return "The rotated session resent the same bytes and selected the committed view without advancing the cut.";
}
