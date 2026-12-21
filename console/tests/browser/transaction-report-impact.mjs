async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable RowVane workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const fixture = await page.evaluate(() => JSON.parse(document.body.dataset.viewRecovery));
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Open workspace").click();
  await button("Enable writes in this tab").click();
  await page.getByText(/^Confirmed sequence 0\./).waitFor();
  const writes = [];
  const submitRoute = origin + "/api/v1/transactions";
  const checkRoute = submitRoute + "/check";
  const observe = (request) => {
    if (request.method() === "POST" && request.url() === submitRoute) writes.push(request.postDataJSON());
  };
  page.on("request", observe);
  const composer = page.locator("section").filter({ has: page.getByRole("heading", { name: "Batch composer", exact: true }) });
  await composer.getByLabel("Operation").selectOption("upsert");
  await composer.getByLabel(/^id /).fill("1");
  await composer.getByLabel(/^note /).fill("corrected note");
  await button("Add operation to preview").click();
  const composerSelection = composer.getByLabel("Report for this check");

  async function check(action, viewId, changedRows, generation = "1") {
    const waiting = page.waitForResponse((response) => response.url() === checkRoute && response.ok());
    await action.click();
    const response = await waiting;
    const result = await response.json();
    const target = response.request().postDataJSON().report_impact;
    if (target?.view_id !== viewId || target.generation !== generation || result.report_impact.generation !== generation ||
        result.report_impact.changed_distinct_rows !== changedRows ||
        result.report_impact.added_multiplicity !== (changedRows === "0" ? "0" : "1") ||
        result.report_impact.removed_multiplicity !== (changedRows === "0" ? "0" : "1")) {
      throw new Error("The selected report received unexpected impact counts.");
    }
    return { result, authorization: await response.request().headerValue("authorization") };
  }

  await composerSelection.selectOption(fixture.aggregate);
  const proposal = await check(button("Check batch"), fixture.aggregate, "2");
  await composer.getByText("2 distinct result rows changed. 1 row added and 1 row removed, counting duplicates.", { exact: true }).waitFor();
  if (proposal.result.report_rows !== undefined) throw new Error("The summary included report values without permission.");
  await composer.getByLabel("Preview changed report rows").check();
  const typed = await check(button("Check batch"), fixture.aggregate, "2");
  const changes = composer.getByRole("region", { name: "Proposed report row changes" });
  await changes.getByRole("row", { name: "Removed 1 0" }).waitFor();
  await changes.getByRole("row", { name: "Added 1 1" }).waitFor();
  if (typed.result.request_sha256 !== proposal.result.request_sha256 || typed.result.report_rows.truncated || writes.length) {
    throw new Error("The typed report preview changed the request or wrote data.");
  }
  await composerSelection.selectOption(fixture.unchanged);
  await composer.getByText(/2 distinct result rows changed/).waitFor({ state: "hidden" });
  await changes.waitFor({ state: "hidden" });
  await check(button("Check batch"), fixture.unchanged, "0");
  await composer.getByText("The report would stay the same.", { exact: true }).waitFor();
  const headers = { authorization: proposal.authorization };
  const read = async (path) => {
    const response = await page.request.get(origin + "/api/v1/" + path, { headers });
    if (!response.ok()) throw new Error(`Could not read ${path}.`);
    return await response.json();
  };
  const reportPath = `views/${fixture.aggregate}/snapshot`;
  const before = await read(reportPath);
  if (before.rows.length !== 1 || before.rows[0].values[0].value !== "0") throw new Error("The fixture must have one zero-count result row.");

  const file = page.getByRole("region", { name: "Prepared transaction file", exact: true });
  await file.getByLabel("Transaction JSON file").setInputFiles({
    name: "correction.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(fixture.request)),
  });
  const selection = file.getByLabel("Report for this check");
  await selection.selectOption(fixture.aggregate);
  let previewArrived;
  const staged = new Promise((resolve) => { previewArrived = resolve; });
  let releasePreview;
  const hold = new Promise((resolve) => { releasePreview = resolve; });
  await page.route(checkRoute, async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    previewArrived(await response.json());
    await hold;
    await route.fulfill({ response }).catch(() => {});
  }, { times: 1 });
  const fileCheck = button("Check transaction file");
  const fileSubmit = button("Submit checked file");
  await fileCheck.click();
  try {
    if ((await staged).report_impact?.view_id !== fixture.aggregate) throw new Error("The delayed check did not use the first report.");
    await selection.selectOption(fixture.unchanged);
  } finally {
    releasePreview();
  }
  if (!(await fileSubmit.isDisabled())) throw new Error("A report selection change kept the old proof enabled.");
  await check(fileCheck, fixture.unchanged, "0");
  await file.getByText("The report would stay the same.", { exact: true }).waitFor();
  await selection.selectOption(fixture.aggregate);
  const oldGeneration = await check(fileCheck, fixture.aggregate, "2");
  await file.getByText("2 distinct result rows changed. 1 row added and 1 row removed, counting duplicates.", { exact: true }).waitFor();
  if (oldGeneration.result.request_sha256 !== fixture.request_sha256 || writes.length ||
      (await read("status")).published_commit !== proposal.result.published_commit) {
    throw new Error("Checking changed the native request or advanced the workspace.");
  }

  await composerSelection.selectOption(fixture.aggregate);
  await composer.getByLabel("Preview changed report rows").check();

  const replaced = await page.request.post(origin + "/api/v1/catalog/view-replacements", { headers, data: {
    operation_id: "15b7f101-281d-43a5-a857-651d00000029", view_id: fixture.aggregate,
    expected_generation: "1", expected_commit: oldGeneration.result.published_commit,
    sql: "SELECT COUNT(DISTINCT note) AS written FROM items",
  } });
  if (!replaced.ok() || (await replaced.json()).generation !== "2") throw new Error("Could not replace the selected report.");
  await button("Refresh").click();
  await file.getByText(/2 distinct result rows changed/).waitFor({ state: "hidden" });
  if (!(await fileSubmit.isDisabled())) throw new Error("The superseded report kept its proof enabled.");
  const prepared = await check(fileCheck, fixture.aggregate, "2", "2");
  if (await composer.getByLabel("Preview changed report rows").isChecked()) {
    throw new Error("A different report generation kept the old row-value preview opt-in.");
  }
  if (prepared.result.request_sha256 !== oldGeneration.result.request_sha256 ||
      BigInt(prepared.result.published_commit) <= BigInt(oldGeneration.result.published_commit)) {
    throw new Error("Rechecking the new report generation altered the request or used the superseded cut.");
  }

  const committed = page.waitForResponse((response) => response.url() === submitRoute && response.ok());
  await fileSubmit.click();
  const receipt = await (await committed).json();
  await page.getByText(/^Confirmed sequence 1\./).waitFor();
  const after = await read(reportPath);
  if (after.generation !== "2" || after.rows[0]?.multiplicity !== before.rows[0].multiplicity) {
    throw new Error("The committed result did not preserve the reported bag size in the replacement generation.");
  }
  const producer = await read(`producers/${prepared.result.producer_id}/status`);
  if (producer.high_water_sequence !== prepared.result.sequence) throw new Error("The producer advanced past the checked sequence.");
  if (writes.length !== 1 || "report_impact" in writes[0] || producer.latest_request_sha256 !== fixture.request_sha256 ||
      receipt.receipt.commit !== producer.latest_receipt.commit || after.rows.length !== before.rows.length ||
      after.rows[0].values[0].value !== "1") {
    throw new Error("The checked correction did not commit exactly once with the previewed result replacement.");
  }
  if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) {
    throw new Error("Transaction report impact overflowed a narrow Workspace.");
  }

  const statusRoute = origin + "/api/v1/status";
  const legacy = async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    const status = await response.json();
    status.capabilities = status.capabilities.filter((capability) => capability !== "transaction_report_impact");
    await route.fulfill({ response, json: status });
  };
  await page.route(statusRoute, legacy);
  try {
    await button("Refresh").click();
    await selection.waitFor({ state: "hidden" });
    const ordinary = page.waitForResponse((response) => response.url() === checkRoute && response.ok());
    await fileCheck.click();
    const response = await ordinary;
    if ("report_impact" in response.request().postDataJSON() || "report_impact" in await response.json() || writes.length !== 1) {
      throw new Error("The legacy capability path sent or published an unexpected proposal.");
    }
  } finally {
    await page.unroute(statusRoute, legacy);
  }
  page.off("request", observe);
  return "Verified composer and prepared-file report impact, selection and generation changes, legacy checks, and one exact write at 390px";
}
