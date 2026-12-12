async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8000);
  await page.setViewportSize({ width: 320, height: 780 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const statusReply = page.waitForResponse((response) => response.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const status = await statusReply;
  const { instance_id, run_id } = await status.json();
  const Authorization = await status.request().headerValue("authorization");
  const id = (suffix) => "e7c4fbd5-9416-410a-8877-" + suffix.padStart(12, "0");
  const fixture = await page.request.post(origin + "/api/v1/catalog/tables", { headers: { Authorization },
    data: { table_id: id("6"), definition: { name: "workspace fixture", primary_key_column_id: id("7"),
      columns: [{ column_id: id("7"), name: "id", type: "int64", nullable: false }] } },
  });
  if (!fixture.ok()) throw new Error("Could not register the disposable workspace fixture.");
  const { published_commit } = await fixture.json();
  const updated = page.waitForResponse((response) => response.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  await updated;
  const changed = [];
  page.on("request", (request) => {
    if (request.method() !== "GET" || new URL(request.url()).origin !== origin) changed.push(request.url());
  });
  await button("Help").press("Enter");
  const question = page.getByLabel("What are you trying to do?");
  await question.fill("How do I import a CSV from Excel?");
  await question.press("Enter");
  await button("Review a CSV plan").press("Enter");
  await page.waitForFunction(() => document.activeElement === document.querySelector("#workspace-csv-review > summary"))
    .catch(async () => {
      const state = await page.evaluate(() => ({
        page: document.querySelector("h1")?.textContent, active: document.activeElement?.tagName,
        open: document.querySelector("#workspace-csv-review")?.hasAttribute("open"),
      }));
      throw new Error("CSV review did not receive focus. " + JSON.stringify(state));
    });

  const panel = page.locator("#workspace-csv-review");
  const csv = "sku,note\r\n001,\"first\r\nsecond\"\r\n002,\"null\"\r\n003,null\r\n";
  const sha256 = (value) => page.evaluate(async (text) => {
    const bytes = new TextEncoder().encode(text);
    const hash = await crypto.subtle.digest("SHA-256", bytes);
    return Array.from(new Uint8Array(hash), (byte) => byte.toString(16).padStart(2, "0")).join("");
  }, value);
  const file_sha256 = await sha256(csv);
  const preparedPlan = JSON.stringify({ kind: "synthetic local plan", table_id: id("1") });
  const plan_sha256 = await sha256(preparedPlan);
  const review = {
    kind: "rowvane-csv-snapshot-review-v2", table_name: "Stock from sheet", table_id: id("1"), source_id: id("2"),
    file_sha256, plan_sha256, file_bytes: String(Buffer.byteLength(csv)), total_rows: "3", transactions: "2", largest_transaction_rows: "2",
    primary_key: "sku", columns: [{ name: "sku", type: "text", nullable: false }, { name: "note", type: "text", nullable: true }],
  };
  const chooseReview = (value) => panel.getByLabel("CSV review file", { exact: true }).setInputFiles({
    name: "review.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(value)),
  });
  await chooseReview(review);
  await panel.getByRole("heading", { name: "Import into Stock from sheet", exact: true }).waitFor();
  await panel.getByText("sku (text)", { exact: true }).waitFor();
  await panel.getByText("Select the original CSV to verify its fingerprint in this browser.", { exact: true }).waitFor();
  const columns = panel.getByRole("table", { name: "Reviewed column types", exact: true });
  if (await columns.isVisible()) throw new Error("Column details were opened automatically.");
  await panel.getByText("Show columns and plan details", { exact: true }).press("Enter");
  await columns.getByRole("rowheader", { name: "note", exact: true }).waitFor();
  const chooseCsv = (value) => panel.getByLabel("Original CSV to verify", { exact: true }).setInputFiles({
    name: "snapshot.csv", mimeType: "text/csv", buffer: Buffer.from(value),
  });
  await chooseCsv(csv);
  await panel.getByText("The selected CSV matches the reviewed file.", { exact: true }).waitFor();
  await chooseCsv(csv.replace("002", "099"));
  await panel.getByText(/This CSV differs from the reviewed file/).waitFor();
  if (await panel.getByText("The selected CSV matches the reviewed file.", { exact: true }).count()) {
    throw new Error("The previous success remained after selecting a different file.");
  }
  const recovery = panel.getByText("Resume an interrupted import", { exact: true });
  const checkInput = panel.getByLabel("CSV import check file");
  if (await checkInput.isVisible()) throw new Error("Recovery tools were opened automatically.");
  await recovery.press("Enter");
  const check = {
    kind: "rowvane-csv-import-check-v1", table_id: review.table_id, file_sha256,
    plan_sha256, retained_receipt: { offset: "1", commit: published_commit },
    progress: { instance_id, run_id, published_commit, source_id: review.source_id, partition: 0,
      state: "committed_pending", partition_ended: false, confirmed_offset: "0", pending_offset: "1", source_offset: "1",
      planned_offset: "2", remaining_transactions: 1, remaining_records: 1 },
  };
  const select = (input, name, contents) => input.setInputFiles({
    name, mimeType: "application/json", buffer: Buffer.from(contents),
  });
  await select(checkInput, "resume.json", JSON.stringify(check));
  await panel.getByText("The pending batch already committed.", { exact: true }).waitFor();
  await panel.getByText(`Batch 1 committed at ${published_commit}.`, { exact: true }).waitFor();
  const planInput = panel.getByLabel("Prepared plan to verify");
  const next = panel.getByText(/Use the same plan and CSV/);
  if (await next.isVisible()) throw new Error("The recovery advice trusted an unchecked plan.");
  await select(planInput, "plan.json", preparedPlan + "\n");
  await panel.getByText(/The prepared plan differs from this check/).waitFor();
  await select(planInput, "plan.json", preparedPlan);
  await next.waitFor();
  await select(checkInput, "wrong-run.json", JSON.stringify({
    ...check, progress: { ...check.progress, run_id: id("4") },
  }));
  await panel.getByRole("alert").waitFor();
  if (await next.isVisible()) throw new Error("Recovery from another run retained the previous suggestion.");
  await chooseReview({ ...review, transactions: "1" });
  await panel.getByRole("alert").waitFor();
  if (await panel.getByRole("heading", { name: "Import into Stock from sheet" }).count()) {
    throw new Error("An invalid plan left the previous result visible.");
  }
  await button("Clear CSV review").press("Enter");
  await panel.getByRole("alert").waitFor({ state: "hidden" });
  await page.waitForFunction(() => document.activeElement?.id === "csv-review-file");
  if (changed.length || await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("Review sent a request or overflowed the narrow viewport.");
  }
  return "The optional CSV review and interrupted import walkthrough worked by keyboard at 320 px without a write.";
}
