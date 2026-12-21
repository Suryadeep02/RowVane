async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8000);
  await page.setViewportSize({ width: 320, height: 780 });
  const requests = [];
  page.on("request", (request) => {
    if (request.method() !== "GET" || (request.url().startsWith("http") && new URL(request.url()).origin !== origin)) requests.push(request.url());
  });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Help").press("Enter");
  const question = page.getByLabel("What are you trying to do?");
  await question.fill("How do I import a CSV from Excel?");
  await question.press("Enter");
  await button("Review a CSV plan").press("Enter");
  const panel = page.locator("#workspace-csv-review");
  await panel.getByText("Prepare a CSV import", { exact: true }).press("Enter");
  await panel.getByText("Diagnose cells against your chosen schema", { exact: true }).press("Enter");
  const diagnostic = panel.getByRole("region", { name: "CSV cell diagnostics", exact: true });
  const csv = "sku,qty\r\n001,private-value\r\n002,8\r\n";
  const schema = JSON.stringify({ name: "Stock", primary_key: "sku", columns: [
    { name: "sku", type: "text", nullable: false }, { name: "qty", type: "int64", nullable: false },
  ] });
  const digest = async (data) => Buffer.from(await crypto.subtle.digest("SHA-256", Buffer.from(data))).toString("hex");
  const report = {
    kind: "rowvane-csv-snapshot-diagnostics-v1", table_name: "Stock", primary_key: "sku",
    file_sha256: await digest(csv), file_bytes: String(Buffer.byteLength(csv)),
    schema_sha256: await digest(schema), schema_bytes: String(Buffer.byteLength(schema)),
    total_rows: "2", invalid_rows: "1", invalid_cells: "1", issues_truncated: false,
    columns: [{ name: "sku", type: "text", nullable: false, invalid_cells: "0" },
      { name: "qty", type: "int64", nullable: false, invalid_cells: "1" }],
    issues: [{ line: "2", byte_offset: "9", column: "qty", kind: "invalid_type" }],
  };
  const select = (label, name, contents) => diagnostic.getByLabel(label, { exact: true }).setInputFiles({
    name, mimeType: name.endsWith(".csv") ? "text/csv" : "application/json", buffer: Buffer.from(contents),
  });
  const verify = diagnostic.getByRole("button", { name: "Verify diagnostic files", exact: true });
  const locations = diagnostic.getByRole("region", { name: "Invalid cell locations", exact: true });
  await select("CSV diagnostic report", "diagnostic.json", JSON.stringify(report));
  await select("Chosen schema to verify", "schema.json", schema);
  if (await verify.isEnabled()) throw new Error("The diagnostic was actionable without the exact CSV.");
  await select("Diagnostic CSV to verify", "sheet.csv", csv.replace("001", "003"));
  await verify.press("Enter");
  await diagnostic.getByRole("alert").getByText(/do not match the diagnostic/).waitFor();
  if (await locations.count()) throw new Error("Mismatched CSV showed repair locations.");
  await select("Diagnostic CSV to verify", "sheet.csv", csv);
  await verify.press("Enter");
  await locations.getByRole("row", { name: /qty.*2.*9.*Invalid int64 value/ }).waitFor();
  if (await diagnostic.getByText("private-value", { exact: true }).count()) throw new Error("Raw cell value shown.");
  await select("Chosen schema to verify", "schema.json", schema.replace("Stock", "Other"));
  if (await locations.count()) throw new Error("Stale repair locations survived a changed schema.");
  await verify.press("Enter");
  await diagnostic.getByRole("alert").getByText(/do not match the diagnostic/).waitFor();
  await select("Chosen schema to verify", "schema.json", schema);
  await verify.press("Enter");
  await locations.waitFor();
  const profile = {
    kind: "rowvane-csv-snapshot-profile-v1", table_name: "Stock", total_rows: "2",
    primary_key: { column: "sku", null_rows: "0", empty_rows: "0", duplicate_rows: "0" },
    columns: ["sku", "qty"].map((name) => ({ name, suggested_type: "text", nullable: false, null_rows: "0", empty_rows: "0" })),
  };
  const openProfile = (value) => panel.getByLabel("CSV profile file", { exact: true }).setInputFiles({
    name: "sheet.profile.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(value)),
  });
  const expectHidden = async (reason) => {
    if (await locations.count() || await diagnostic.getByText(/Both files match/).count()) {
      throw new Error("Stale CSV diagnostics survived " + reason + ".");
    }
  };
  const type = panel.getByLabel("Type for qty", { exact: true });
  const key = panel.getByLabel("Primary key column", { exact: true });
  await openProfile(profile);
  await type.waitFor();
  await expectHidden("a different schema draft");
  await type.fill("int64");
  await verify.press("Enter");
  await locations.waitFor();
  await key.selectOption("qty");
  await expectHidden("a changed key");
  await key.selectOption("sku");
  await locations.waitFor();
  await panel.getByLabel("Allow NULL for qty", { exact: true }).check();
  await expectHidden("a changed NULL policy");
  await panel.getByLabel("Allow NULL for qty", { exact: true }).uncheck();
  await locations.waitFor();
  await page.evaluate(() => {
    const read = File.prototype.arrayBuffer;
    File.prototype.arrayBuffer = async function () {
      if (this.name === "diagnostic.json") {
        File.prototype.arrayBuffer = read;
        await new Promise((resolve) => { window.releaseDiagnosticRead = resolve; });
      }
      return read.call(this);
    };
  });
  await verify.press("Enter");
  await page.waitForFunction(() => Boolean(window.releaseDiagnosticRead));
  await type.fill("bool");
  await page.evaluate(() => { window.releaseDiagnosticRead(); delete window.releaseDiagnosticRead; });
  const mismatch = diagnostic.getByText(/match the current CSV profile/);
  await mismatch.waitFor();
  await expectHidden("a changed type during verification");
  await type.fill("int64");
  await locations.waitFor();
  await openProfile(profile);
  await mismatch.waitFor();
  await type.fill("int64");
  await expectHidden("a replacement profile with the same shape");
  await verify.press("Enter");
  await locations.waitFor();
  await openProfile({ ...profile, total_rows: "3" });
  await panel.getByText(/3 rows\./).waitFor();
  await type.fill("int64");
  await verify.press("Enter");
  await mismatch.waitFor();
  await expectHidden("a different row count");
  await button("Clear CSV profile").press("Enter");
  await verify.press("Enter");
  await locations.waitFor();
  if (requests.length || await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("The viewer performed a write, contacted another origin, or overflowed the narrow layout.");
  }
  return "Verified CSV and chosen schema digests before displaying cell repair locations, with stale result suppression at 320px.";
}
