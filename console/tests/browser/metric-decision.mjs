async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const calls = [];
  page.on("request", (request) => { if (request.method() !== "GET" || new URL(request.url()).origin !== origin) calls.push(request.url()); });
  await button("Evidence").press("Enter");
  await button("Try the metric decision example").press("Enter");
  const heading = page.getByRole("heading", { name: "Which interpretation should the report use?", exact: true });
  await heading.waitFor();
  const region = heading.locator("..");
  await region.getByText("Remove quantity", { exact: true }).waitFor();
  await region.getByRole("table", { name: "Result for Every shipment" }).getByText("2", { exact: true }).waitFor();
  await region.getByRole("table", { name: "Result for Measured shipments" }).getByText("1", { exact: true }).first().waitFor();
  const download = region.getByRole("button", { name: "Download selected SQL draft", exact: true });
  const regression = region.getByRole("button", { name: "Download metric regression", exact: true });
  const first = region.getByRole("radio", { name: "First: Every shipment", exact: true });
  const second = region.getByRole("radio", { name: "Second: Measured shipments", exact: true });
  const reject = region.getByRole("radio", { name: "Neither interpretation", exact: true });
  if (await first.isChecked() || await second.isChecked() || await reject.isChecked() || !await download.isDisabled() || !await regression.isDisabled()) {
    throw new Error("There must be no default metric decision.");
  }
  await reject.focus();
  await page.keyboard.press("Space");
  await region.getByText("Neither interpretation selected.", { exact: true }).waitFor();
  if (!await download.isDisabled() || !await regression.isDisabled()) throw new Error("Rejecting both enabled a download.");
  for (const [radio, choice, count] of [[first, "first", "2"], [second, "second", "1"]]) {
    await radio.focus();
    await page.keyboard.press("Space");
    const next = page.waitForEvent("download");
    await regression.press("Enter");
    const fixture = await next;
    const parts = [];
    for await (const chunk of await fixture.createReadStream()) parts.push(chunk);
    const artifact = JSON.parse(Buffer.concat(parts).toString("utf8"));
    if (fixture.suggestedFilename() !== "rowvane-metric-regression.json" ||
        artifact.format !== "rowvane-metric-regression-v1" || artifact.choice !== choice ||
        artifact.expected.rows[0].values[1] !== count || artifact.expected.rows[0].multiplicity !== "1" ||
        artifact.decision.observation[choice][0].values[1] !== count || !/^[a-f0-9]{64}$/.test(artifact.binding_sha256)) {
      throw new Error("Downloaded regression did not preserve the selected native expectation.");
    }
    await fixture.delete();
  }
  await second.focus();
  await page.keyboard.press("Space");
  const downloaded = page.waitForEvent("download");
  await download.press("Enter");
  const file = await downloaded;
  const chunks = [];
  for await (const chunk of await file.createReadStream()) chunks.push(chunk);
  if (file.suggestedFilename() !== "rowvane-metric-draft.sql" || Buffer.concat(chunks).toString("utf8") !==
      "SELECT warehouse, COUNT(quantity) AS shipments FROM shipments GROUP BY warehouse") {
    throw new Error("A different SQL draft was downloaded.");
  }
  await file.delete();
  await button("Clear report evidence").press("Enter");
  await heading.waitFor({ state: "hidden" });
  const baseline = { name: "Seed", commit: "4", fresh_calculation: "matched", missing: [], unexpected: [] };
  const missing = { values: ["30"], multiplicity: "2" };
  const unexpected = { values: ["54"], multiplicity: "2" };
  const variant = { name: "One permitted field edit", commit: "5", fresh_calculation: "matched",
    missing: [missing], unexpected: [unexpected], delta: { added: [unexpected], removed: [missing] }, retry_after_restart: "not_requested" };
  const evidence = { format: "rowvane-metric-invariant-result-v1", outcome: "different", reason: null,
    proposal_sha256: "d".repeat(64), table_count: 1, choice: "2", target: { table: "shipments".repeat(20), column: "quantity" },
    rehearsal: { format: "rowvane-report-rehearsal-result-v1", outcome: "counterexample", expectations: "reviewed",
      schema_sha256: "a".repeat(64), suite_sha256: "b".repeat(64), sql_sha256: "c".repeat(64),
      cases: [{ name: "Synthetic amount", outcome: "counterexample", columns: [{ name: "total", type: "int64", nullable: false }],
        checks: [baseline, variant] }] } };
  const canonical = (value) => Array.isArray(value) ? `[${value.map(canonical).join(",")}]`
    : value !== null && typeof value === "object"
      ? `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`
      : JSON.stringify(value);
  const open = async (record) => {
    const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(canonical(record)));
    const binding_sha256 = Buffer.from(digest).toString("hex");
    await page.getByLabel("Open report evidence").setInputFiles({ name: "invariant.json", mimeType: "application/json",
      buffer: Buffer.from(JSON.stringify({ ...record, binding_sha256 })) });
  };
  await page.setViewportSize({ width: 320, height: 844 });
  await open(evidence);
  const invariant = page.getByRole("heading", { name: "Metric invariant", exact: true });
  await invariant.waitFor();
  await page.getByText("The selected synthetic edit changed the report result.", { exact: true }).waitFor();
  await page.getByRole("table", { name: "Missing from observed result" }).getByText("30", { exact: true }).waitFor();
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("Invariant evidence overflowed the narrow viewport.");
  }
  await open({ ...evidence, outcome: "incomplete", reason: "native_refusal", rehearsal: null });
  await page.getByText("The check did not complete with verified evidence. No equality conclusion is available.", { exact: true }).waitFor();
  if (await page.getByRole("table", { name: "Missing from observed result" }).count()) throw new Error("Incomplete evidence retained old results.");
  await open({ ...evidence, outcome: "equal" });
  await page.getByRole("alert").getByText(/valid RowVane report rehearsal result/).waitFor();
  await invariant.waitFor({ state: "hidden" });
  const measure = { name: "total", type: "decimal(38,2)", nullable: true };
  const reconciliation = {
    format: "rowvane-metric-reconciliation-result-v1", outcome: "different", reason: null,
    proposal_sha256: "e".repeat(64), table_count: 1, history_case_count: 1, choice: "1",
    label: "Synthetic revenue by region", measure_column: "total",
    cases: [{
      name: "Repeated dimension group", seed_present: true, step_count: 0,
      scalar_columns: [measure], grouped_columns: [{ name: "region", type: "text", nullable: true }, measure],
      checks: [{
        name: "Seed", commit: "5", outcome: "different",
        scalar_total: "12345678901234567890.34", grouped_total: "24691357802469135780.68",
        grouped_rows: [{ values: ["east", "12345678901234567890.34"], multiplicity: "1" },
          { values: ["west", "12345678901234567890.34"], multiplicity: "1" }],
      }],
    }],
  };
  await open(reconciliation);
  const reconciled = page.getByRole("heading", { name: "Metric reconciliation", exact: true });
  await reconciled.waitFor();
  await page.getByText("The headline and grouped totals differ.", { exact: true }).waitFor();
  await page.getByText("24691357802469135780.68", { exact: true }).waitFor();
  await page.getByRole("table", { name: "Grouped measures" }).getByText('"west"', { exact: true }).waitFor();
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("Reconciliation evidence overflowed the narrow viewport.");
  }
  await open({ ...reconciliation, outcome: "incomplete", reason: "native_refusal", cases: [] });
  await page.getByText("The reconciliation did not complete with verified evidence.", { exact: true }).waitFor();
  if (await page.getByRole("table", { name: "Grouped measures" }).count()) throw new Error("Incomplete reconciliation retained grouped data.");
  const forged = structuredClone(reconciliation);
  forged.cases[0].checks[0].grouped_total = "0.00";
  await open(forged);
  await page.getByRole("alert").getByText(/valid RowVane report rehearsal result/).waitFor();
  await reconciled.waitFor({ state: "hidden" });
  const threshold = {
    format: "rowvane-threshold-result-v1", outcome: "different", reason: null,
    proposal_sha256: "e".repeat(64), table_count: 1, operator: ">", native_operator: ">=", pivot: "10",
    target: { table: "shipments", column: "quantity" }, nullable: true, witness_sha256: "f".repeat(64),
    rehearsal: { format: "rowvane-report-rehearsal-result-v1", outcome: "counterexample", expectations: "reviewed",
      schema_sha256: "a".repeat(64), suite_sha256: "b".repeat(64), sql_sha256: "c".repeat(64),
      cases: [{ name: "Threshold boundary", outcome: "counterexample", columns: [{ name: "item_count", type: "int128", nullable: false }],
        checks: [baseline, { name: "At threshold", commit: "5", fresh_calculation: "matched",
          missing: [{ values: ["0"], multiplicity: "1" }], unexpected: [{ values: ["1"], multiplicity: "1" }],
          delta: { added: [], removed: [] }, retry_after_restart: "not_requested" }] }] },
  };
  await open(threshold);
  const thresholdHeading = page.getByRole("heading", { name: "Threshold rehearsal", exact: true });
  await thresholdHeading.waitFor();
  await page.getByText("The native report differed at the first recorded threshold failure.", { exact: true }).waitFor();
  await page.getByText("At threshold · Commit 5 · Result differed", { exact: true }).waitFor();
  await page.getByRole("table", { name: "Missing from observed result" }).getByText("0", { exact: true }).waitFor();
  await page.getByRole("table", { name: "Unexpected in observed result" }).getByText("1", { exact: true }).first().waitFor();
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("Threshold evidence overflowed the narrow viewport.");
  }
  await open({ ...threshold, outcome: "incomplete", reason: "incompatible_report", native_operator: null,
    witness_sha256: null, rehearsal: null });
  await page.getByText("The native report must be one ungrouped COUNT(*) with the reviewed integer threshold.", { exact: true }).waitFor();
  if (await page.getByRole("table", { name: "Missing from observed result" }).count()) throw new Error("Incomplete threshold retained old results.");
  await open({ ...threshold, pivot: "9223372036854775807" });
  await page.getByRole("alert").getByText(/valid RowVane report rehearsal result/).waitFor();
  await thresholdHeading.waitFor({ state: "hidden" });
  if (calls.length) throw new Error("Metric review sent a write or external request.");
  return "Reviewed native synthetic choices, downloaded both frozen regressions, and inspected invariant, reconciliation, and threshold evidence without writes or external requests.";
}
