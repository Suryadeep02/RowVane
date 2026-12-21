async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback sample.");
  page.setDefaultTimeout(6_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const source = "763a652c-69df-4f05-9912-000000000002";
  const view = "763a652c-69df-4f05-9912-000000000005";
  await button("Workspace").click();
  const authenticated = page.waitForRequest((request) => request.url().startsWith(origin + "/api/v1/"));
  await button("Refresh").click();
  const authorization = await (await authenticated).headerValue("authorization");
  await page.reload();
  await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
  await button("Connect").press("Enter");
  await button("Workspace").waitFor();
  const reads = [];
  const sent = [];
  page.on("request", (request) => {
    if (request.url() === origin + "/api/v1/source-batches" && request.method() === "POST") sent.push(request);
    if (request.url() === origin + `/api/v1/sources/${source}/partitions/0` && request.method() === "GET") reads.push(request);
  });
  await page.route(origin + "/api/v1/sources?key-capacity=yes", async (route) => {
    const response = await route.fetch();
    const inventory = await response.json();
    inventory.sources = inventory.sources.filter((item) => item.source_id !== source);
    inventory.key_capacity = inventory.key_capacity.filter((item) => item.source_id !== source);
    await route.fulfill({ response, json: inventory });
  });
  await button("Sources").press("Enter");
  await page.getByText("No sources registered.", { exact: true }).waitFor();
  const panel = page.getByRole("region", { name: "Pending source batch", exact: true });
  await panel.getByText("Pending batch for partition 0 at offset 1.", { exact: true }).waitFor();
  const read = page.waitForResponse((response) => response.url() === origin + `/api/v1/sources/${source}/partitions/0` && response.ok());
  await button("Check batch receipt").press("Enter");
  const position = await (await read).json();
  await panel.getByText(`Batch offset 1 confirmed at commit ${position.latest_receipt.commit}.`, { exact: true }).waitFor();
  if (await button("Check batch receipt").count() || sent.length !== 0 || reads.length !== 1) {
    throw new Error("The console did not settle the exact receipt with a single read.");
  }
  const outcomes = panel.getByRole("region", { name: "Committed event outcomes" });
  if ((await outcomes.locator("tbody td").allTextContents()).join(",") !== "Applied") {
    throw new Error("The recovered receipt did not display its actual event outcomes.");
  }
  const download = page.waitForEvent("download");
  await panel.getByRole("button", { name: "Download batch receipt" }).click();
  const file = await download;
  if (file.suggestedFilename() !== `source-receipt-${source}-0-1.json`) throw new Error("Unexpected receipt filename.");
  const bytes = [];
  for await (const chunk of await file.createReadStream()) bytes.push(chunk);
  const document = JSON.parse(Buffer.concat(bytes).toString("utf8"));
  if (document.source_id !== source || document.request_sha256 !== position.latest_request_sha256 ||
      document.commit_id !== position.latest_receipt.commit || document.receipt.outcomes[0] !== "applied" ||
      "events" in document || "bearer_token" in document) {
    throw new Error("The downloaded receipt did not preserve exact metadata.");
  }
  if (await page.evaluate(() => Object.keys(sessionStorage).some((key) => key.startsWith("rowvane.source-batch.v1:")))) {
    throw new Error("Resolved pending metadata remained in session storage.");
  }
  const headers = { Authorization: await reads[0].headerValue("authorization") };
  const reply = await page.request.get(origin + `/api/v1/views/${view}/snapshot`, { headers });
  if (!reply.ok()) throw new Error("Could not read the retained report.");
  const report = await reply.json();
  if (report.published_commit !== position.latest_receipt.commit || report.rows.length !== 1 ||
      report.rows[0].values[1].value !== "6281" || report.rows[0].multiplicity !== "1") {
    throw new Error("The saved report did not keep the exact checked row once.");
  }
  await page.unroute(origin + "/api/v1/sources?key-capacity=yes");
  return "Recovered the exact receipt after a real restart and tab reload without another POST, with one committed row.";
}
