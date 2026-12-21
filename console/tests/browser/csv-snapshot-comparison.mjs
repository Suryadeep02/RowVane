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
  await panel.getByText("Compare recurring CSV exports", { exact: true }).press("Enter");
  const comparison = panel.getByRole("region", { name: "CSV snapshot comparison", exact: true });
  const before = "sku,qty\r\nsecret-key,1\r\nold-key,2\r\n";
  const after = "sku,qty\r\nsecret-key,3\r\nnew-key,4\r\n";
  const schema = JSON.stringify({ name: "Stock", primary_key: "sku", columns: [
    { name: "sku", type: "text", nullable: false }, { name: "qty", type: "int64", nullable: false },
  ] });
  const digest = async (data) => Buffer.from(await crypto.subtle.digest("SHA-256", Buffer.from(data))).toString("hex");
  const report = {
    kind: "rowvane-csv-snapshot-comparison-v1", table_name: "Stock", primary_key: "sku",
    schema_sha256: await digest(schema), schema_bytes: String(Buffer.byteLength(schema)),
    before_sha256: await digest(before), before_bytes: String(Buffer.byteLength(before)), before_rows: "2",
    after_sha256: await digest(after), after_bytes: String(Buffer.byteLength(after)), after_rows: "2",
    added_rows: "1", absent_rows: "1", changed_rows: "1", unchanged_rows: "0", changes_truncated: false,
    columns: [{ name: "sku", type: "text", nullable: false, changed_rows: "0" },
      { name: "qty", type: "int64", nullable: false, changed_rows: "1" }],
    changes: [
      { kind: "added", before: null, after: { line: "3", byte_offset: "23" } },
      { kind: "absent", before: { line: "3", byte_offset: "23" }, after: null },
      { kind: "changed", before: { line: "2", byte_offset: "9" }, after: { line: "2", byte_offset: "9" } },
    ],
  };
  const choose = (label, name, contents) => comparison.getByLabel(label, { exact: true }).setInputFiles({
    name, mimeType: name.endsWith(".csv") ? "text/csv" : "application/json", buffer: Buffer.from(contents),
  });
  const select = async () => {
    await choose("CSV comparison report", "comparison.json", JSON.stringify(report));
    await choose("Earlier complete CSV", "before.csv", before);
    await choose("Later complete CSV", "after.csv", after);
    await choose("Reviewed schema to verify", "schema.json", schema);
  };
  const verify = comparison.getByRole("button", { name: "Verify comparison files", exact: true });
  const results = comparison.getByRole("region", { name: "CSV comparison locations", exact: true });
  await choose("CSV comparison report", "comparison.json", JSON.stringify(report));
  if (await verify.isEnabled()) throw new Error("Comparison unlocked without the selected source files.");
  await select();
  await verify.press("Enter");
  await comparison.getByText(/All three files match/).waitFor();
  await results.getByRole("row", { name: /Absent.*Line 3, byte 23/ }).waitFor();
  for (const privateValue of ["secret-key", "old-key", "new-key"]) {
    if (await comparison.getByText(privateValue, { exact: true }).count()) throw new Error("Raw key value shown.");
  }
  await choose("Earlier complete CSV", "before.csv", before.replace("secret-key", "hidden-key"));
  if (await results.count()) throw new Error("Changed file did not clear comparison.");
  await verify.press("Enter");
  await comparison.getByRole("alert").getByText(/do not match/).waitFor();
  await select();
  await verify.press("Enter");
  await results.waitFor();
  const profile = {
    kind: "rowvane-csv-snapshot-profile-v1", table_name: "Stock", total_rows: "2",
    primary_key: { column: "sku", null_rows: "0", empty_rows: "0", duplicate_rows: "0" },
    columns: [{ name: "sku", suggested_type: "text", nullable: false, null_rows: "0", empty_rows: "0" },
      { name: "qty", suggested_type: "int64", nullable: false, null_rows: "0", empty_rows: "0" }],
  };
  await panel.getByLabel("CSV profile file", { exact: true }).setInputFiles({
    name: "sheet.profile.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(profile)),
  });
  const type = panel.getByLabel("Type for qty", { exact: true });
  await type.waitFor();
  if (await results.count() || await verify.isEnabled()) throw new Error("Replacement profile kept stale comparison files.");
  await select();
  await page.evaluate(() => {
    const read = File.prototype.arrayBuffer;
    File.prototype.arrayBuffer = async function () {
      if (this.name === "comparison.json") {
        File.prototype.arrayBuffer = read;
        await new Promise((resolve) => { window.releaseComparisonRead = resolve; });
      }
      return read.call(this);
    };
  });
  await verify.press("Enter");
  await page.waitForFunction(() => Boolean(window.releaseComparisonRead));
  await type.fill("bool");
  await page.evaluate(() => { window.releaseComparisonRead(); delete window.releaseComparisonRead; });
  await type.fill("int64");
  if (await results.count() || await verify.isEnabled()) throw new Error("Restored schema revived stale comparison.");
  await select();
  await verify.press("Enter");
  await results.waitFor();
  if (requests.length || await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("The viewer performed a write, contacted another origin, or overflowed the narrow layout.");
  }
  return "Verified both complete CSVs, schema and bounded native locations locally; file and active draft changes clear evidence at 320px.";
}
