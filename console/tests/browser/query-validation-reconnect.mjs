async (page, phase) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const preview = page.getByRole("region", { name: "Validated output columns" });
  const validation = origin + "/api/v1/queries/validate";
  const sql = page.getByLabel("SQL draft");
  const statement = 'SELECT COUNT(*) AS "Order count" FROM orders';

  if (phase === "before") {
    await button("Workspace").press("Enter");
    await button("Enable writes in this tab").press("Enter");
    await page.getByText("1 of 64 producer slots in use.", { exact: true }).waitFor();
    await page.getByLabel("View name").fill("Validation reconnect fixture");
    await sql.fill(statement);
    const initial = page.waitForResponse((reply) => reply.url() === validation);
    await button("Validate SQL").press("Enter");
    const old = await (await initial).json();
    await preview.getByRole("rowheader", { name: "Order count" }).waitFor();
    await page.evaluate(({ run, commit }) => {
      document.body.dataset.draftOldRun = run;
      document.body.dataset.draftOldCommit = commit;
    }, { run: old.run_id, commit: old.published_commit });

    await page.route(validation, async (route) => {
      const reply = await route.fetch({ maxRedirects: 0 });
      const body = await reply.json();
      if (!reply.ok() || body.run_id !== old.run_id || body.published_commit !== old.published_commit) {
        throw new Error("The held validation did not use the original run and cut.");
      }
      await page.evaluate(() => { document.body.dataset.draftHeld = "yes"; });
      await page.waitForFunction(() => document.body.dataset.draftRelease === "yes", undefined, { timeout: 45_000 });
      await route.fulfill({ response: reply, json: body }).catch(() => {});
      await page.evaluate(() => { document.body.dataset.draftReleased = "yes"; });
    }, { times: 1 });
    await button("Validate SQL").press("Enter");
    await page.waitForFunction(() => document.body.dataset.draftHeld === "yes");
    await button("Reconnect session").press("Enter");
    await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor();
    return "Held real validation response at the original run and cut.";
  }

  const status = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const current = await (await status).json();
  const previous = await page.evaluate(() => [document.body.dataset.draftOldRun, document.body.dataset.draftOldCommit]);
  if (current.run_id === previous[0] || current.published_commit !== previous[1]) {
    throw new Error("The fixture requires a real same-cut restart.");
  }
  if (await sql.inputValue() !== statement) throw new Error("The reconnect discarded the user's SQL draft.");
  await preview.waitFor({ state: "detached" });
  if (!(await button("Build view from loaded data").isDisabled())) throw new Error("An old validation still enabled building.");
  await button("Validate SQL").waitFor();
  if (await button("Validate SQL").isDisabled()) throw new Error("The previous run still holds validation.");
  await page.evaluate(() => { document.body.dataset.draftRelease = "yes"; });
  await page.waitForFunction(() => document.body.dataset.draftReleased === "yes");
  if (await preview.count()) throw new Error("A late old-run response restored the output preview.");
  const fresh = page.waitForResponse((reply) => reply.url() === validation);
  await button("Validate SQL").press("Enter");
  const response = await (await fresh).json();
  if (response.run_id !== current.run_id) throw new Error("Validation did not reach the new run.");
  await preview.getByRole("rowheader", { name: "Order count" }).waitFor();
  return "A rotated run retained the draft and required fresh validation before enabling a view build.";
}
