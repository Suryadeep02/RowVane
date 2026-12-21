async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const authenticating = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const Authorization = await (await authenticating).headerValue("authorization");
  const http = async (route, data) => {
    const path = origin + "/api/v1/" + route;
    const headers = { Authorization };
    const reply = data === undefined ? await page.request.get(path, { headers }) : await page.request.post(path, { headers, data });
    if (!reply.ok()) throw new Error(route + " returned " + reply.status());
    return reply.json();
  };
  const id = (n) => "5f5b2b10-e3e1-41e6-b733-" + String(n).padStart(12, "0");
  const sources = [
    { table: id(1), key: id(2), clock: id(3), source: id(4), name: "reports", time: "-9007199254740993" },
    { table: id(5), key: id(6), clock: id(7), source: id(8), name: "regions", time: "9007199254740993" },
  ];
  for (const entry of sources) {
    await http("catalog/tables", { table_id: entry.table, definition: {
      name: entry.name, primary_key_column_id: entry.key, columns: [
        { column_id: entry.key, name: "id", type: "int64", nullable: false },
        { column_id: entry.clock, name: "recorded_at", type: "timestamp_utc", nullable: false },
      ],
    } });
    await http("sources", { source_id: entry.source, definition: { table_id: entry.table, mode: "versioned", partitions: 1 } });
  }
  await http("catalog/views", {
    view_id: id(9), name: "Source requirements report",
    sql: "SELECT reports.id FROM reports INNER JOIN regions ON reports.id = regions.id",
  });
  const timestamp = (value) => ({ type: "timestamp_utc", value });
  for (const entry of sources) {
    await http("source-batches", { source_id: entry.source, epoch: "1", partition: 0, offset: "1",
      events: [{ revision: "1", change: { op: "upsert", row: [{ type: "int64", value: "7" }, timestamp(entry.time)] } }] });
    await http("source-controls", { source_id: entry.source, epoch: "1", partition: 0, sequence: "1", expected_offset: "1",
      action: { op: "advance_watermark", watermark: timestamp(entry.time) } });
  }
  const read = await http("source-progress");
  const writes = [];
  const requests = [];
  const checks = [];
  page.on("request", (request) => {
    if (request.url() === origin + "/api/v1/source-progress/check") checks.push(request.method());
    else if (request.method() !== "GET") writes.push(request.method());
    if (request.url() === origin + "/api/v1/source-progress") requests.push(request.method());
  });
  await button("Sources").press("Enter");
  await page.getByText("Source inventory at commit", { exact: false }).waitFor();
  if (requests.length) throw new Error("Clock-aware metadata downloaded before opening the builder.");

  let resume;
  let arrived;
  const waiting = new Promise((resolve) => { arrived = resolve; });
  const blocked = new Promise((resolve) => { resume = resolve; });
  const progressUrl = (url) => url.pathname === "/api/v1/source-progress";
  await page.route(progressUrl, async (route) => {
    const old = await route.fetch();
    arrived();
    await blocked;
    await route.fulfill({ response: old }).catch(() => {});
  }, { times: 1 });
  await button("Build report requirements").press("Enter");
  await waiting;
  await button("Hide report requirements").press("Enter");
  const advanced = await http("producers", { producer_id: id(10), definition: { label: "Requirements fixture progress" } });
  await button("Build report requirements").press("Enter");
  const panel = page.getByRole("region", { name: "Report requirements", exact: true });
  const observed = panel.getByText(`Source inventory at commit ${advanced.published_commit}.`, { exact: true });
  await observed.waitFor();
  resume();

  const select = panel.getByLabel("Source for requirements");
  const partition = panel.getByRole("checkbox", { name: "Include partition 0", exact: true });
  const includeClock = panel.getByRole("checkbox", { name: "Include watermark", exact: true });
  const minOffset = panel.getByLabel("Minimum offset for partition 0");
  const minClock = panel.getByLabel("Minimum watermark (UTC microseconds)");
  const save = button("Download source requirements");
  const downloadJson = async () => {
    const requested = page.waitForEvent("download");
    await save.press("Enter");
    const download = await requested;
    if (download.suggestedFilename() !== "rowvane-source-requirements.json") throw new Error("Unexpected requirement filename.");
    const chunks = [];
    for await (const part of await download.createReadStream()) chunks.push(part);
    await download.delete();
    const bytes = Buffer.concat(chunks);
    return { json: JSON.parse(bytes.toString("utf8")), bytes };
  };

  await select.selectOption(sources[0].source);
  await partition.press("Space");
  if (await minOffset.inputValue() !== "1") throw new Error("The checked current offset did not initialize the selection.");
  await minOffset.fill("01");
  if (!await save.isDisabled()) throw new Error("A noncanonical offset enabled the download.");
  await minOffset.fill("184467440737095516150");
  if (!await save.isDisabled()) throw new Error("The offset input turned an overlong value into a valid boundary.");
  await minOffset.fill("1");
  const v1 = await downloadJson();
  if (v1.json.format_version !== "1" || "watermarks" in v1.json) throw new Error("Offset-only requirements changed the v1 file.");
  await includeClock.press("Space");
  if (await minClock.inputValue() !== sources[0].time) throw new Error("The signed watermark was rounded.");
  await minClock.fill("-92233720368547758080");
  if (!await save.isDisabled()) throw new Error("The watermark input turned an overlong value into a valid boundary.");
  await minClock.fill("1969-12-31T23:59:59.999999Z");
  await panel.getByText("UTC microseconds -1", { exact: true }).waitFor();
  const dated = await downloadJson();
  if (dated.json.watermarks[0].min_watermark.value !== "-1") throw new Error("The UTC date was not saved as signed microseconds.");
  await minClock.fill(sources[0].time);
  await minOffset.fill("18446744073709551615");
  await select.selectOption(sources[1].source);
  await partition.press("Space");
  await includeClock.press("Space");
  if (await minClock.inputValue() !== sources[1].time) throw new Error("The large watermark was rounded.");
  const wide = await downloadJson();
  if (wide.json.positions[0].min_offset !== "18446744073709551615") throw new Error("The large unsigned offset changed.");
  const checked = panel.getByRole("region", { name: "Checked source readiness" });
  await button("Check readiness").press("Enter");
  await checked.getByText(`Waiting at commit ${advanced.published_commit}`, { exact: true }).waitFor();
  await checked.getByText("18446744073709551615", { exact: true }).waitFor();

  await select.selectOption(sources[0].source);
  await minOffset.fill("1");
  await checked.waitFor({ state: "detached" });
  await button("Check readiness").press("Enter");
  await checked.getByText(`Ready at commit ${advanced.published_commit}`, { exact: true }).waitFor();
  const ready = await downloadJson();
  const expected = {
    format_version: "2", instance_id: read.instance_id, lineage: read.lineage,
    positions: sources.map((entry) => ({ source_id: entry.source, epoch: "1", partition: 0, min_offset: "1" })),
    watermarks: sources.map((entry) => ({ source_id: entry.source, epoch: "1", min_watermark: timestamp(entry.time) })),
  };
  const normalized = { ...ready.json,
    positions: [...ready.json.positions].sort((left, right) => left.source_id.localeCompare(right.source_id)),
  };
  if (JSON.stringify(normalized) !== JSON.stringify(expected)) throw new Error("The downloaded file is not the expected CLI input.");

  const openExisting = async (bytes) => {
    await button("Open source requirements").waitFor();
    await panel.locator('input[type="file"]').setInputFiles({ name: "feeds.json", mimeType: "application/json", buffer: bytes });
  };
  await openExisting(v1.bytes);
  await panel.getByText("Opened source requirements.", { exact: true }).waitFor();
  await panel.getByText("1 offset targets · 0 watermark targets", { exact: true }).waitFor();
  await openExisting(ready.bytes);
  await panel.getByText("2 offset targets · 2 watermark targets", { exact: true }).waitFor();
  await openExisting(Buffer.from(ready.bytes.toString("utf8").replace('"partition": 0', '"partition": 0e0')));
  await panel.getByRole("alert").getByText("Choose a valid RowVane source requirements JSON file within 256 KiB.").waitFor();
  await openExisting(Buffer.from(JSON.stringify({ ...ready.json, lineage: { kind: "released", authority_epoch: id(11) } })));
  await panel.getByRole("alert").getByText("This file's workspace, lineage or source binding differs from the current inventory.").waitFor();
  const reopened = await downloadJson();
  if (!reopened.bytes.equals(ready.bytes)) throw new Error("Reopening did not preserve the requirements or a refusal replaced the draft.");

  let releaseReadiness;
  let readinessArrived;
  const readinessWaiting = new Promise((resolve) => { readinessArrived = resolve; });
  const readinessHeld = new Promise((resolve) => { releaseReadiness = resolve; });
  await page.route((url) => url.pathname === "/api/v1/source-progress/check", async (route) => {
    const reply = await route.fetch();
    readinessArrived();
    await readinessHeld;
    await route.fulfill({ response: reply }).catch(() => {});
  }, { times: 1 });
  await button("Check readiness").press("Enter");
  await readinessWaiting;
  await button("Hide report requirements").press("Enter");
  await button("Build report requirements").press("Enter");
  await panel.getByText("2 offset targets · 2 watermark targets", { exact: true }).waitFor();
  releaseReadiness();
  await page.evaluate(() => new Promise(requestAnimationFrame));
  if (await checked.count()) throw new Error("A delayed readiness reply survived closing its panel.");

  const laterCut = String(BigInt(advanced.published_commit) + 1n);
  await page.route((url) => url.pathname === "/api/v1/source-progress/check", async (route) => {
    const response = await route.fetch();
    const reply = await response.json();
    reply.published_commit = laterCut;
    reply.report.published_commit = laterCut;
    await route.fulfill({ response, json: reply });
  }, { times: 1 });
  await button("Check readiness").press("Enter");
  await checked.getByText(`Ready at commit ${laterCut}`, { exact: true }).waitFor();
  await page.route((url) => url.pathname === "/api/v1/source-progress/check", async (route) => {
    const response = await route.fetch();
    const reply = await response.json();
    reply.published_commit = laterCut;
    reply.report.published_commit = laterCut;
    reply.report.positions[0].high_water = "2";
    await route.fulfill({ response, json: reply });
  }, { times: 1 });
  await button("Check readiness").press("Enter");
  await panel.getByRole("alert").getByText("The observed source values disagree with the last readiness check.").waitFor();
  await button("Check readiness").press("Enter");
  await panel.getByRole("alert").getByText("This result is older than the latest checked cut. Try again.").waitFor();
  if (await checked.count()) throw new Error("A later check accepted a regression from its highest observed cut.");
  await observed.waitFor();
  if (writes.length || !requests.every((method) => method === "GET") || checks.length !== 6 ||
      checks.some((method) => method !== "POST") ||
      (await http("source-progress")).published_commit !== advanced.published_commit) {
    throw new Error("Preparing the requirements advanced the workspace or fetched more than read metadata.");
  }
  return { ready: ready.bytes.toString("base64"), wide: wide.bytes.toString("base64"), v1: v1.bytes.toString("base64") };
}
