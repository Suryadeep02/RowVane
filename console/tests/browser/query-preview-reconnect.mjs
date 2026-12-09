async (page, phase) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const region = page.getByRole("region", { name: "Query preview rows" });
  const draft = page.getByLabel("SQL draft");
  const previewPath = origin + "/api/v1/queries/preview";
  const sql = "SELECT COUNT(*) AS checked_orders FROM orders";

  if (phase === "before") {
    await button("Workspace").press("Enter");
    await draft.fill(sql);
    const completed = page.waitForResponse((reply) => reply.url() === previewPath);
    await button("Preview rows").press("Enter");
    const old = await (await completed).json();
    await region.getByRole("columnheader", { name: "checked_orders" }).waitFor();
    await page.evaluate(({ run, cut }) => {
      document.body.dataset.previewOldRun = run;
      document.body.dataset.previewOldCut = cut;
    }, { run: old.run_id, cut: old.published_commit });
    await page.route(previewPath, async (route) => {
      const reply = await route.fetch({ maxRedirects: 0 });
      if (!reply.ok()) throw new Error("The old preview did not reach the engine.");
      await page.evaluate(() => { document.body.dataset.previewHeld = "yes"; });
      await page.waitForFunction(() => document.body.dataset.previewRelease === "yes", undefined, { timeout: 45_000 });
      await route.fulfill({ response: reply }).catch(() => {});
      await page.evaluate(() => { document.body.dataset.previewReleased = "yes"; });
    }, { times: 1 });
    await button("Preview rows").press("Enter");
    await page.waitForFunction(() => document.body.dataset.previewHeld === "yes");
    await button("Reconnect session").press("Enter");
    await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor();
    return "Held a real preview at the original run and cut.";
  }

  const refreshed = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const current = await (await refreshed).json();
  const old = await page.evaluate(() => [document.body.dataset.previewOldRun, document.body.dataset.previewOldCut]);
  if (current.run_id === old[0] || current.published_commit !== old[1]) {
    throw new Error("The fixture requires a new run at the original commit.");
  }
  if (await draft.inputValue() !== sql) throw new Error("Reconnect lost the unsaved draft.");
  await region.waitFor({ state: "detached" });
  await page.evaluate(() => { document.body.dataset.previewRelease = "yes"; });
  await page.waitForFunction(() => document.body.dataset.previewReleased === "yes");
  if (await region.count()) throw new Error("A late response from the earlier run restored old rows.");
  const fresh = page.waitForResponse((reply) => reply.url() === previewPath);
  await button("Preview rows").press("Enter");
  const newRows = await (await fresh).json();
  if (newRows.run_id !== current.run_id) throw new Error("Preview did not use the active engine run.");
  await region.getByRole("columnheader", { name: "checked_orders" }).waitFor();
  return "The restarted run kept the SQL draft and required a fresh row preview.";
}
