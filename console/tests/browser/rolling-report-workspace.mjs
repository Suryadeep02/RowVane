async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable RowVane workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const fixture = await page.evaluate(() => JSON.parse(document.body.dataset.viewRecovery));
  const button = (name) => page.getByRole("button", { name, exact: true });
  const controlled = origin + "/api/v1/source-clocks";
  const previewRoute = controlled + "/check";
  const clockDetails = origin + `/api/v1/sources/${fixture.source}/clocks`;
  const writes = [];
  const observe = (request) => {
    if (request.url() === controlled && request.method() === "POST") writes.push(request.postDataJSON());
  };
  page.on("request", observe);
  await button("Open workspace").click();
  await button("Enable writes in this tab").click();
  await page.getByText(/^Confirmed sequence 0\./).waitFor();
  const draft = page.getByRole("group", { name: "Report draft" });
  const rollingDraft = async () => {
    if (!(await draft.isVisible())) await page.getByText("Draft a report", { exact: true }).click();
    await draft.getByLabel("Report calculation").selectOption({ label: "Count rows in a rolling window" });
  };
  await rollingDraft();
  await page.getByText("Set the rolling clock for this source in Sources.", { exact: true }).waitFor();
  if (!(await button("Use SQL draft").isDisabled())) throw new Error("An uninitialized source could draft a rolling report.");

  const settings = page.locator("details").filter({ has: page.getByText("Set the rolling clock", { exact: true }) });
  const source = settings.getByLabel("Rolling clock source");
  const time = settings.getByLabel("Rolling time (UTC microseconds)");
  const scopeButton = (name) => settings.getByRole("button", { name, exact: true });
  const openClock = async () => {
    await button("Sources").click();
    if (!(await source.isVisible())) await settings.getByText("Set the rolling clock", { exact: true }).click();
    await source.selectOption(fixture.source);
  };
  await openClock();
  if (await source.locator(`option[value="${fixture.window_only}"]`).count()) {
    throw new Error("A window-only source was offered for the rolling clock.");
  }
  await settings.getByText(/Current time: Not set/).waitFor();
  await time.fill("01");
  if (!(await scopeButton("Initialize rolling clock").isDisabled()) || writes.length) throw new Error("The clock accepted a malformed time.");
  await time.fill("1970-01-01T00:00:20Z");
  await settings.getByText("UTC microseconds 20000000", { exact: true }).waitFor();
  const initializing = page.waitForResponse((response) => response.url() === controlled && response.ok());
  await scopeButton("Initialize rolling clock").click();
  const initialized = await initializing;
  const initialReceipt = await initialized.json();
  if (writes[0]?.time.value !== "20000000") throw new Error("A rolling UTC date reached the wire without canonicalization.");
  await settings.getByText(`Rolling clock confirmed at commit ${initialReceipt.commit_id}.`, { exact: true }).waitFor();
  const authorization = await initialized.request().headerValue("authorization");
  const headers = { authorization };
  const send = async (path, data) => {
    const reply = await page.request.post(origin + "/api/v1/" + path, { headers, data });
    if (!reply.ok()) throw new Error(`${path} refused the fixture request (${reply.status()})`);
    return await reply.json();
  };
  const read = async (path) => {
    const reply = await page.request.get(origin + "/api/v1/" + path, { headers });
    if (!reply.ok()) throw new Error(`${path} refused the fixture read (${reply.status()})`);
    return await reply.json();
  };
  await button("Workspace").click();
  await rollingDraft();
  await draft.getByText("Rolling time: 20000000 UTC microseconds.", { exact: true }).waitFor();
  await draft.getByLabel("Rolling horizon (seconds)").fill("10");
  await draft.getByLabel("Future buffer (seconds)").fill("5");
  await button("Use SQL draft").click();
  const sql = 'SELECT COUNT(*) AS "row_count" FROM "rolling_events" WHERE ROLLING_LAST("seen_at", 10000000, 5000000)';
  if (await page.getByLabel("SQL draft").inputValue() !== sql) throw new Error("The draft changed the exact requested geometry.");
  await page.getByLabel("View name").fill("Rolling count");
  await button("Validate SQL").click();
  const registerRoute = origin + "/api/v1/catalog/views";
  const registration = page.waitForResponse((response) => response.url() === registerRoute && response.ok());
  await button("Register view").click();
  const registered = await (await registration).json();
  const projection = await send("catalog/views", { view_id: fixture.projection, name: "Rolling rows",
    sql: "SELECT id FROM rolling_events WHERE ROLLING_LAST(seen_at, 10000000, 5000000)" });
  await send("source-batches", {
    source_id: fixture.source, epoch: "1", partition: 0, offset: "1", events: [
      ["1", "11500000"], ["2", "19000000"], ["3", "22000000"], ["4", "24000000"],
    ].map(([id, observed]) => ({ revision: "1", change: { op: "upsert", row: [
      { type: "int64", value: id }, { type: "timestamp_utc", value: observed },
    ] } })),
  });
  const members = async () => (await read(`views/${projection.view_id}/snapshot`)).rows.map((row) => row.values[0].value).join(",");
  const count = async () => (await read(`views/${registered.view_id}/snapshot`)).rows[0].values[0].value;
  if (await members() !== "1,2" || await count() !== "2") throw new Error("The initial rolling result did not buffer future rows.");

  await openClock();
  await settings.getByText(/Next sequence 2\./).waitFor();
  const advance = scopeButton("Advance rolling clock");
  await time.fill("19999999");
  if (!(await advance.isDisabled())) throw new Error("The browser offered to move the clock backwards.");
  await time.fill("22000000");
  const report = settings.getByLabel("Report for this check");
  const preview = scopeButton("Check report impact");
  const previewCut = (await read("status")).published_commit;
  await report.selectOption(registered.view_id);
  await preview.click();
  await settings.getByText("The report would stay the same.", { exact: true }).waitFor();
  let holdReply;
  let releaseReply;
  const held = new Promise((resolve) => { holdReply = resolve; });
  const released = new Promise((resolve) => { releaseReply = resolve; });
  await page.route(previewRoute, async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    holdReply(await reply.json());
    await released;
    await route.fulfill({ response: reply });
  }, { times: 1 });
  await preview.click();
  const obsolete = await held;
  if (obsolete.report_impact.view_id !== registered.view_id) throw new Error("The held reply checked the wrong report.");
  await report.selectOption(projection.view_id);
  releaseReply();
  await preview.click();
  const checked = settings.getByText(`Checked at commit ${previewCut}. Advance the clock separately to apply the change.`, { exact: true });
  await checked.waitFor();
  await settings.getByText("2 distinct result rows changed. 1 row added and 1 row removed, counting duplicates.", { exact: true }).waitFor();
  if (await settings.getByText("The report would stay the same.", { exact: true }).count() ||
      writes.length !== 1 || (await read("status")).published_commit !== previewCut ||
      await members() !== "1,2") throw new Error("Checking displayed obsolete impact or changed the workspace.");
  await time.fill("21000000");
  await checked.waitFor({ state: "hidden" });
  await time.fill("22000000");
  let otherClock;
  await page.route(clockDetails, async (route) => {
    otherClock = await send("source-clocks", {
      source_id: fixture.source, epoch: "1", sequence: "2", time: { type: "timestamp_utc", value: "21000000" },
    });
    const response = await route.fetch({ maxRedirects: 0 });
    await route.fulfill({ response });
  }, { times: 1 });
  await advance.click();
  await settings.getByText("The clock advanced while you were editing. Review the current time and try again.", { exact: true }).waitFor();
  await settings.getByText(/Next sequence 3\./).waitFor();
  if (!otherClock || writes.length !== 1 || await members() !== "1,2") throw new Error("An obsolete clock check sent a write or changed active rows.");

  let resolveCommitted;
  const committed = new Promise((resolve) => { resolveCommitted = resolve; });
  await page.route(controlled, async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    resolveCommitted(await reply.json());
    await route.abort("failed");
  }, { times: 1 });
  await advance.click();
  const accepted = await committed;
  if (!accepted.commit_id || accepted.replayed_receipt) throw new Error("The dropped response was not a fresh commit.");
  await settings.getByText(/The clock outcome is unknown/).waitFor();
  await settings.getByText(/Saved clock request.*sequence 3.*22000000/).waitFor();

  await button("Reconnect session").click();
  await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
  await button("Connect").click();
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" });
  const replaying = page.waitForResponse((response) => response.url() === controlled && response.ok());
  await scopeButton("Retry exact clock request").click();
  const replay = await (await replaying).json();
  await settings.getByText(`Rolling clock confirmed at commit ${accepted.commit_id}.`, { exact: true }).waitFor();
  const workspace = await read("status");
  if (writes.length !== 3 || JSON.stringify(writes[1]) !== JSON.stringify(writes[2]) ||
      !replay.replayed_receipt || replay.commit_id !== accepted.commit_id || workspace.published_commit !== accepted.published_commit) {
    throw new Error("The exact clock retry failed to recover its retained commit.");
  }
  if (await members() !== "2,3" || await count() !== "2") throw new Error("The new cut must expire one row and admit one buffered row.");
  if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) throw new Error("The source clock panel overflowed the narrow layout.");
  page.off("request", observe);

  const timestamp = (value) => ({ type: "timestamp_utc", value });
  const control = (sequence, action) => send("source-controls", {
    source_id: fixture.source, epoch: "1", partition: 0, sequence, expected_offset: "1", action,
  });
  await control("1", { op: "advance_watermark", watermark: timestamp("30000000") });
  const ended = await control("2", { op: "end_partition" });
  await button("Build report requirements").click();
  const requirements = page.getByRole("region", { name: "Report requirements", exact: true });
  const sourceForRequirements = requirements.getByLabel("Source for requirements");
  const includeTime = requirements.getByLabel("Include rolling time");
  await sourceForRequirements.selectOption(fixture.window_only);
  if (await includeTime.count()) throw new Error("The requirements offered a rolling clock for a window-only source.");
  await sourceForRequirements.selectOption(fixture.source);
  await requirements.getByLabel("Include watermark").check();
  await includeTime.check();
  const minimum = requirements.getByLabel("Minimum rolling time (UTC microseconds)");
  if (await minimum.inputValue() !== "22000000") throw new Error("The rolling target ignored the checked source time.");
  await minimum.fill("1970-01-01T00:00:23Z");
  await requirements.getByText("UTC microseconds 23000000", { exact: true }).waitFor();
  const readiness = requirements.getByRole("region", { name: "Checked source readiness" });
  await button("Check readiness").click();
  await readiness.getByText(`Waiting at commit ${ended.published_commit}`, { exact: true }).waitFor();
  await readiness.getByRole("row", { name: /rolling time.*23000000.*22000000.*Waiting/ }).waitFor();
  await readiness.getByRole("row", { name: /watermark.*30000000.*30000000.*Reached/ }).waitFor();
  const download = page.waitForEvent("download");
  await button("Download source requirements").click();
  const saved = await download;
  const parts = [];
  for await (const part of await saved.createReadStream()) parts.push(part);
  const bytes = Buffer.concat(parts);
  await saved.delete();
  const savedRequirements = JSON.parse(bytes);
  if (savedRequirements.format_version !== "3" || savedRequirements.positions.length || savedRequirements.watermarks.length !== 1 ||
      savedRequirements.rolling_clocks.length !== 1 || savedRequirements.rolling_clocks[0].source_id !== fixture.source ||
      savedRequirements.rolling_clocks[0].min_rolling_time.value !== "23000000") throw new Error("The downloaded file changed the targets.");
  await requirements.locator('input[type="file"]').setInputFiles({
    name: "rolling.json", mimeType: "application/json", buffer: bytes,
  });
  await requirements.getByText("Opened source requirements.", { exact: true }).waitFor();
  if (await minimum.inputValue() !== "23000000") throw new Error("Reopening changed the exact rolling time.");
  const finalClock = await send("source-clocks", {
    source_id: fixture.source, epoch: "1", sequence: "4", time: timestamp("23000000"),
  });
  await button("Check readiness").click();
  await readiness.getByText(`Ready at commit ${finalClock.published_commit}`, { exact: true }).waitFor();
  await readiness.getByRole("row", { name: /rolling time.*23000000.*23000000.*Reached/ }).waitFor();
  if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) throw new Error("The rolling requirements overflowed the narrow layout.");
  return "Verified rolling report impact and exact retry, version 3 requirements download and reopen, and readiness after ended input at 390px";
}
