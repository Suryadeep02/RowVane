async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8000);
  await page.setViewportSize({ width: 320, height: 780 });
  const writes = [];
  page.on("request", (request) => {
    if (request.method() !== "GET" || (request.url().startsWith("http") && new URL(request.url()).origin !== origin)) writes.push(request.url());
  });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Help").press("Enter");
  const question = page.getByLabel("What are you trying to do?");
  await question.fill("How do I import a CSV from Excel?");
  await question.press("Enter");
  await button("Review a CSV plan").press("Enter");
  const panel = page.locator("#workspace-csv-review");
  await panel.getByText("Prepare a CSV import", { exact: true }).press("Enter");
  const csv = "sku,category,quantity\r\n0012,A,4\r\n0013,A,7\r\n0014,null,3\r\n";
  const profile = {
    kind: "rowvane-csv-snapshot-profile-v1", total_rows: "3", table_name: "inventory",
    primary_key: { column: "sku", null_rows: "0", empty_rows: "0", duplicate_rows: "0" },
    columns: [
      { name: "sku", suggested_type: "text", nullable: false, null_rows: "0", empty_rows: "0" },
      { name: "category", suggested_type: "text", nullable: true, null_rows: "1", empty_rows: "0" },
      { name: "quantity", suggested_type: "int64", nullable: false, null_rows: "0", empty_rows: "0" },
    ],
  };
  const choose = (label, name, contents) => panel.getByLabel(label, { exact: true }).setInputFiles({
    name, mimeType: name.endsWith(".csv") ? "text/csv" : "application/json", buffer: Buffer.from(contents),
  });
  const uploadProfile = (value) => choose("CSV profile file", "inventory.profile.json", JSON.stringify(value));
  const duplicateProfile = { ...profile, kind: "rowvane-csv-snapshot-profile-v2", total_rows: "4",
    primary_key: { ...profile.primary_key, empty_rows: "2", duplicate_rows: "1" },
    columns: [{ ...profile.columns[0], empty_rows: "2" }, ...profile.columns.slice(1)],
    key_issues: [
      { kind: "empty", line: "4", byte_offset: "45" },
      { kind: "empty_duplicate", line: "6", byte_offset: "63", first_occurrence: { line: "4", byte_offset: "45" } },
    ], key_issues_truncated: false,
  };
  await uploadProfile(duplicateProfile);
  const locations = panel.getByRole("region", { name: "Key issue locations", exact: true });
  await locations.getByRole("row", { name: /Empty and repeated key.*6.*63.*4.*45/ }).waitFor();
  if (await button("Download schema").isEnabled()) throw new Error("An invalid key could be downloaded.");
  await uploadProfile(profile);
  const saveSchema = button("Download schema");
  await saveSchema.waitFor();
  if (await locations.count()) throw new Error("A legacy profile retained stale repair locations.");
  const key = panel.getByLabel("Primary key column", { exact: true });
  const skuType = panel.getByLabel("Type for sku", { exact: true });
  if (await skuType.inputValue() !== "text" || !(await saveSchema.isEnabled())) throw new Error("The native key suggestion was not preserved.");
  await key.selectOption("category");
  await panel.getByText("Run profile-csv-snapshot again for the selected key.", { exact: true }).waitFor();
  if (await saveSchema.isEnabled()) throw new Error("An unprofiled key was trusted.");
  await key.selectOption("sku");
  await panel.getByLabel("Type for quantity", { exact: true }).fill("int128");
  await panel.getByText(/Choose a supported column type for quantity/).waitFor();
  if (await saveSchema.isEnabled()) throw new Error("An invalid column type could be downloaded.");
  await panel.getByLabel("Type for quantity", { exact: true }).fill("int64");
  const download = async (control) => {
    const event = page.waitForEvent("download");
    await control.press("Enter");
    const file = await event;
    const chunks = [];
    for await (const chunk of await file.createReadStream()) chunks.push(chunk);
    const contents = Buffer.concat(chunks).toString("utf8");
    await file.delete();
    return contents;
  };
  const schema = JSON.parse(await download(saveSchema));
  const expected = { name: "inventory", primary_key: "sku", columns: [
    { name: "sku", type: "text", nullable: false }, { name: "category", type: "text", nullable: true },
    { name: "quantity", type: "int64", nullable: false },
  ] };
  if (JSON.stringify(schema) !== JSON.stringify(expected)) throw new Error("The downloaded schema was incorrect.");
  await uploadProfile({ ...profile, rows: [["private"]] });
  await panel.getByRole("alert").waitFor();
  if (await saveSchema.count()) throw new Error("An invalid profile retained the prior schema.");
  await uploadProfile(profile);
  const quantity = panel.getByLabel("Type for quantity", { exact: true });
  await quantity.fill("decimal(8,2)");

  const sha256 = (value) => page.evaluate(async (value) => [...new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(value)))].map((byte) => byte.toString(16).padStart(2, "0")).join(""), value);
  const plan = JSON.stringify({ kind: "synthetic prepared plan fixture" });
  const review = {
    kind: "rowvane-csv-snapshot-review-v2", table_name: schema.name,
    table_id: "e7c4fbd5-9416-410a-8877-000000000001", source_id: "e7c4fbd5-9416-410a-8877-000000000002",
    file_sha256: await sha256(csv), file_bytes: String(Buffer.byteLength(csv)), plan_sha256: await sha256(plan),
    total_rows: "3", transactions: "2", largest_transaction_rows: "2", primary_key: schema.primary_key, columns: schema.columns,
  };
  await choose("CSV review file", "inventory.review.json", JSON.stringify(review));
  await panel.getByRole("heading", { name: "Import into inventory", exact: true }).waitFor();
  await choose("Original CSV to verify", "inventory.csv", csv);
  await panel.getByText("The selected CSV matches the reviewed file.", { exact: true }).waitFor();
  const start = panel.getByText("Run your checked import", { exact: true });
  if (await start.count()) throw new Error("An unchecked plan offered the import handoff.");
  await choose("Prepared CSV plan to verify", "inventory.plan.json", plan + "\n");
  await panel.getByText(/The prepared plan differs from this review/).waitFor();
  if (await start.count()) throw new Error("A mismatched plan offered the import handoff.");
  await choose("Prepared CSV plan to verify", "inventory.plan.json", plan);
  await panel.getByText("The prepared plan matches this review.", { exact: true }).waitFor();
  const report = panel.getByText("Draft your first report", { exact: true });
  const expectBlocked = async (reason) => {
    if (await start.count() || await report.count()) throw new Error("A stale handoff survived " + reason + ".");
  };
  await expectBlocked("a review with different schema choices");
  await quantity.fill("int64");
  await start.press("Enter");
  await panel.getByText(/rowvane-daemon ingest-live-file --runtime-dir/).first().waitFor();
  await report.press("Enter");
  await panel.getByLabel("Group rows by", { exact: true }).selectOption("category");
  await panel.getByLabel("Measure", { exact: true }).selectOption("quantity");
  const sql = await download(panel.getByRole("button", { name: "Download SQL draft", exact: true }));
  if (sql !== 'SELECT "category", SUM("quantity") AS "total" FROM "inventory" GROUP BY "category"') throw new Error("The downloaded SQL draft did not match the reviewed schema.");
  await button("Refresh").press("Enter");
  await page.getByRole("link", { name: "Query editor", exact: true }).press("Enter");
  await button("Open SQL draft").waitFor();
  await page.locator('#workspace-query-editor input[type="file"]').setInputFiles({
    name: "rowvane-first-report.sql", mimeType: "text/plain", buffer: Buffer.from(sql),
  });
  await page.getByText("Opened SQL draft.", { exact: true }).waitFor();
  if (await page.getByLabel("SQL draft", { exact: true }).inputValue() !== sql) throw new Error("The query editor changed the draft.");
  await key.selectOption("category");
  await expectBlocked("an unprofiled key change");
  await key.selectOption("sku");
  await start.waitFor();
  await panel.getByLabel("Allow NULL for quantity", { exact: true }).check();
  await expectBlocked("a change in nullability");
  await uploadProfile({ ...profile, table_name: "different_table" });
  await panel.getByText("different_table", { exact: true }).waitFor();
  await expectBlocked("a different profile");
  await uploadProfile({ ...profile, total_rows: "4" });
  await panel.getByText(/4 rows\./).waitFor();
  await expectBlocked("a different row count");
  await uploadProfile({ ...profile, columns: [...profile.columns].reverse() });
  await panel.getByRole("rowheader").first().filter({ hasText: /^quantity$/ }).waitFor();
  await expectBlocked("a different column order");
  await uploadProfile({ ...profile, primary_key: { ...profile.primary_key, column: "quantity" } });
  await panel.getByRole("checkbox", { name: "Allow NULL for quantity", disabled: true }).waitFor();
  await expectBlocked("a different profiled key");
  await uploadProfile({ ...profile, columns: [] });
  await panel.getByRole("alert").waitFor();
  await expectBlocked("an unreadable replacement profile");
  await button("Clear CSV profile").press("Enter");
  await start.waitFor();
  await choose("Original CSV to verify", "inventory.csv", csv.replace("0012", "0099"));
  await panel.getByText(/This CSV differs from the reviewed file/).waitFor();
  await expectBlocked("a changed CSV");
  if (writes.length || await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("The wizard performed a write or overflowed the narrow viewport.");
  }
  return "Checked schema choices, file digests, standalone review and the first SQL draft in Query editor at 320 px without a write.";
}
