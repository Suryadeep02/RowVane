async (page, phase) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const sourceId = "729cdf63-8f0f-4139-abe4-000000000001";
  const tableId = "729cdf63-8f0f-4139-abe4-000000000002";
  const columnId = "729cdf63-8f0f-4139-abe4-000000000003";
  const inspectPath = origin + "/api/v1/sources/" + sourceId + "/keys/inspect";
  const summary = page.locator(".source-details > summary").filter({ hasText: /^Restart source$/ });
  const inspector = page.getByRole("region", { name: "Source key revision" });
  const metadata = inspector.getByRole("region", { name: "Checked key metadata" });
  const key = inspector.getByLabel("Exact primary key", { exact: true });

  async function openInspector() {
    await summary.waitFor();
    if (!(await summary.evaluate((entry) => entry.parentElement.open))) await summary.press("Enter");
    if (!await inspector.isVisible()) await button("Inspect a source key").press("Enter");
    await key.fill("retained");
  }

  if (phase === "before") {
    const authentication = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
    await button("Refresh").press("Enter");
    const Authorization = await (await authentication).headerValue("authorization");
    const post = async (route, data) => {
      const result = await page.request.post(origin + "/api/v1/" + route, { headers: { Authorization }, data });
      if (!result.ok()) throw new Error(route + " failed at status " + result.status());
      return result.json();
    };
    await post("catalog/tables", {
      table_id: tableId,
      definition: { name: "Restart source", primary_key_column_id: columnId,
        columns: [{ column_id: columnId, name: "id", type: "text", nullable: false }] },
    });
    await post("sources", {
      source_id: sourceId, definition: { table_id: tableId, mode: "versioned", partitions: 1 },
    });
    const loaded = await post("source-batches", {
      source_id: sourceId, epoch: "1", partition: 0, offset: "1", events: [
        { revision: "14", change: { op: "upsert", row: [{ type: "text", value: "retained" }] } },
      ],
    });
    await button("Refresh").press("Enter");
    await page.locator("header.bar .connection .numeric")
      .filter({ hasText: new RegExp("^" + loaded.published_commit + "$") }).waitFor();
    await button("Sources").press("Enter");
    await openInspector();
    await button("Check key").press("Enter");
    await metadata.getByText("14", { exact: true }).waitFor();
    await page.evaluate(({ run, commit }) => {
      document.body.dataset.markerOldRun = run;
      document.body.dataset.markerOldCommit = commit;
    }, { run: loaded.run_id, commit: loaded.published_commit });
    await page.route(inspectPath, async (route) => {
      const response = await route.fetch({ maxRedirects: 0 });
      if (!response.ok()) throw new Error("Could not hold an authenticated source marker.");
      await page.evaluate(() => { document.body.dataset.markerHeld = "yes"; });
      await page.waitForFunction(() => document.body.dataset.markerRelease === "yes", undefined, { timeout: 45_000 });
      await route.fulfill({ response }).catch(() => {});
      await page.evaluate(() => { document.body.dataset.markerReleased = "yes"; });
    }, { times: 1 });
    await button("Check key").press("Enter");
    await page.waitForFunction(() => document.body.dataset.markerHeld === "yes");
    await button("Reconnect session").press("Enter");
    await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor();
    return "Held an exact source marker at the previous run.";
  }

  await button("Sources").press("Enter");
  const response = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/sources?key-capacity=yes");
  await button("Refresh").press("Enter");
  const status = await (await response).json();
  const old = await page.evaluate(() => [document.body.dataset.markerOldRun, document.body.dataset.markerOldCommit]);
  if (status.run_id === old[0] || status.published_commit !== old[1]) throw new Error("Expected a same-cut restart.");
  await openInspector();
  await page.evaluate(() => { document.body.dataset.markerRelease = "yes"; });
  await page.waitForFunction(() => document.body.dataset.markerReleased === "yes");
  if (await metadata.count()) throw new Error("An old-run source marker came back after reconnect.");

  const received = page.waitForResponse((reply) => reply.url() === inspectPath);
  await button("Check key").press("Enter");
  const fresh = await (await received).json();
  if (fresh.run_id !== status.run_id || fresh.revision !== "14") throw new Error("Source marker did not match the restarted run.");
  await metadata.getByText("14", { exact: true }).waitFor();
  return "Discarded a held source-key response across a same-cut restart and checked the retained marker again.";
}
