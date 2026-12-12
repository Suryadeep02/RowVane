async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8000);
  await page.setViewportSize({ width: 320, height: 780 });
  const button = (name) => page.getByRole("button", { name, exact: true });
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
  const file_sha256 = await page.evaluate(async (text) => {
    const bytes = new TextEncoder().encode(text);
    const hash = await crypto.subtle.digest("SHA-256", bytes);
    return Array.from(new Uint8Array(hash), (byte) => byte.toString(16).padStart(2, "0")).join("");
  }, csv);
  const id = (suffix) => "e7c4fbd5-9416-410a-8877-" + suffix.padStart(12, "0");
  const review = {
    kind: "rowvane-csv-snapshot-review-v1", table_name: "Stock from sheet", table_id: id("1"), source_id: id("2"),
    file_sha256, file_bytes: String(Buffer.byteLength(csv)), total_rows: "3", transactions: "2", largest_transaction_rows: "2",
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
  return "The CSV Help action opened the optional review. A file match, a one-byte change and an invalid plan stayed local at 320 px.";
}
