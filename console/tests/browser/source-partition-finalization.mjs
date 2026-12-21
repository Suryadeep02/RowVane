async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const authenticated = page.waitForRequest((request) => request.url() === origin + "/api/v1/sources?key-capacity=yes");
  await button("Sources").press("Enter");
  const authorization = await (await authenticated).headerValue("authorization");
  const headers = { Authorization: authorization };
  const controlUrl = origin + "/api/v1/source-controls/finalize";
  const id = (n) => "9e2c86a8-d94d-4e09-bbba-" + String(n).padStart(12, "0");
  const [table, source, view, key, seen] = [1, 2, 3, 4, 5].map(id);
  const time = (value) => ({ type: "timestamp_utc", value });
  async function request(path, data, refused) {
    const url = origin + "/api/v1/" + path;
    const reply = data === undefined ? await page.request.get(url, { headers }) : await page.request.post(url, { headers, data });
    const body = await reply.json();
    if (refused ? reply.ok() || body.error?.code !== refused : !reply.ok()) {
      throw new Error(`${path} returned ${reply.status()} ${body.error?.code ?? ""}`);
    }
    return body;
  }
  await request("catalog/tables", { table_id: table, definition: { name: "finished_signals", primary_key_column_id: key, columns: [
    { column_id: key, name: "id", type: "int64", nullable: false },
    { column_id: seen, name: "seen_at", type: "timestamp_utc", nullable: false },
  ] } });
  await request("sources", { source_id: source, definition: { table_id: table, mode: "versioned", partitions: 2 } });
  await request("catalog/views", { view_id: view, name: "Finished signal windows",
    sql: "SELECT TUMBLE_START(seen_at, 10, 0, 0, 100) AS bucket, COUNT(*) AS n FROM finished_signals GROUP BY TUMBLE_START(seen_at, 10, 0, 0, 100)" });
  for (const [partition, watermark] of [[0, "120"], [1, "140"]]) {
    await request("source-controls", { source_id: source, epoch: "1", partition, sequence: "1",
      expected_offset: "0", action: { op: "advance_watermark", watermark: time(watermark) } });
  }
  await request("source-clocks", { source_id: source, epoch: "1", sequence: "1", time: time("100") });
  await button("Workspace").click();
  await button("Refresh").click();
  await button("Enable writes in this tab").click();
  await page.getByText(/^Confirmed sequence 0\./).waitFor();

  const panel = page.locator(".source-partition-control");
  const selection = panel.getByLabel("Source", { exact: true });
  const partition = panel.getByLabel("Partition", { exact: true });
  const action = panel.getByLabel("Partition action");
  const end = button("End partition");
  const preview = button("Check end partition");
  const choose = async (part) => {
    if (!(await selection.isVisible())) await panel.locator("summary").press("Enter");
    await selection.selectOption(source);
    await partition.selectOption(part);
    await action.selectOption("end");
  };
  await button("Sources").click();
  await choose("0");
  if (!(await end.isDisabled())) throw new Error("Finalization was offered before its preview.");
  const writes = [];
  page.on("request", (entry) => {
    if (entry.url() === controlUrl && entry.method() === "POST") writes.push(entry.postData());
  });
  const before = await request("status");
  await preview.press("Enter");
  await panel.getByText("Effective watermark (UTC µs) 140. Other partitions would remain open.", { exact: true }).waitFor();
  if ((await request("status")).published_commit !== before.published_commit || writes.length) {
    throw new Error("Checking the end request published a commit.");
  }

  const batch = (offset, id) => ({ source_id: source, epoch: "1", partition: 0, offset, events: [
    { revision: "1", change: { op: "upsert", row: [{ type: "int64", value: id }, time("152")] } },
  ] });
  await page.route(controlUrl, async (route) => {
    await request("source-batches", batch("1", "1"));
    const reply = await route.fetch({ maxRedirects: 0 });
    if ((await reply.json()).error?.code !== "SOURCE_CONTROL_CHECK_CUT_CHANGED") throw new Error("An intervening batch did not fence finalization.");
    await route.fulfill({ response: reply });
  }, { times: 1 });
  await end.press("Enter");
  const moved = panel.getByRole("alert").getByText(/The workspace changed after the check/);
  await moved.waitFor();
  await panel.getByText("Data offset 1. Next control sequence 2.", { exact: true }).waitFor();
  if (!(await end.isDisabled())) throw new Error("A refused stale request stayed authorized.");
  await preview.click();
  await panel.getByText("Effective watermark (UTC µs) 140. Other partitions would remain open.", { exact: true }).waitFor();
  await page.route(controlUrl, async (route) => {
    await request("source-controls", { source_id: source, epoch: "1", partition: 1, sequence: "2",
      expected_offset: "0", action: { op: "advance_watermark", watermark: time("150") } });
    const reply = await route.fetch({ maxRedirects: 0 });
    if ((await reply.json()).error?.code !== "SOURCE_CONTROL_CHECK_CUT_CHANGED") {
      throw new Error("An intervening sibling watermark did not fence finalization.");
    }
    await route.fulfill({ response: reply });
  }, { times: 1 });
  await end.click();
  await moved.waitFor();
  await preview.click();
  await panel.getByText("Effective watermark (UTC µs) 150. Other partitions would remain open.", { exact: true }).waitFor();

  let committed;
  await page.route(controlUrl, async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    if (!reply.ok()) throw new Error("The fresh finalization did not commit.");
    committed = await reply.json();
    await route.abort("connectionreset");
  }, { times: 1 });
  await end.click();
  await panel.getByRole("alert").getByText(/The partition control outcome is unknown/).waitFor();
  await button("Reconnect session").click();
  await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
  await button("Connect").click();
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" });
  const replaying = page.waitForResponse((reply) => reply.url() === controlUrl && reply.ok());
  await button("Retry exact end request").click();
  const replay = await (await replaying).json();
  await panel.getByText(`Partition 0 ended at commit ${committed.commit_id}.`, { exact: true }).waitFor();
  if (writes.length !== 4 || writes[2] !== writes[3] || replay.commit_id !== committed.commit_id || !replay.replayed_receipt) {
    throw new Error("Reconnect did not restore the exact finalization receipt.");
  }
  await request("source-batches", batch("2", "2"), "SOURCE_PARTITION_ENDED");
  await choose("1");
  if (!(await partition.locator('option[value="0"]').isDisabled())) throw new Error("The ended partition was offered again.");
  await preview.click();
  await panel.getByText("Effective watermark (UTC µs) 150. The source would finish.", { exact: true }).waitFor();
  await end.click();
  await panel.getByText(/^Partition 1 ended at commit /).waitFor();
  const clocks = await request(`sources/${source}/clocks`);
  if (!clocks.clock.complete || clocks.clock.watermark.value !== "150" || clocks.rolling_clock.time.value !== "100") {
    throw new Error("Finalization changed logical rolling time or reported the wrong watermark.");
  }
  if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) throw new Error("The partition controls overflow at 390px.");
  return "Verified partition preview, guarded offset and sibling races, exact lost-reply retry, and final watermark at 390px";
}
