async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8000);
  await page.setViewportSize({ width: 320, height: 780 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const firstStatus = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const Authorization = await (await firstStatus).headerValue("authorization");
  const api = async (path, data) => {
    const headers = { Authorization };
    const url = origin + "/api/v1/" + path;
    const response = data === undefined ? await page.request.get(url, { headers }) : await page.request.post(url, { headers, data });
    if (!response.ok()) throw new Error(path + " returned " + response.status());
    return response.json();
  };
  const id = (number) => "ae0964f1-2f70-4756-a1cc-" + String(number).padStart(12, "0");
  const source = id(3);
  await api("catalog/tables", { table_id: id(1), definition: { name: "deliveries", primary_key_column_id: id(2),
    columns: [{ column_id: id(2), name: "id", type: "int64", nullable: false }] } });
  await api("sources", { source_id: source, definition: { table_id: id(1), partitions: 3, mode: "versioned" } });
  const time = (value) => ({ type: "timestamp_utc", value });
  const advance = (partition, sequence, watermark) => api("source-controls", {
    source_id: source, epoch: "1", partition, sequence, expected_offset: "0",
    action: { op: "advance_watermark", watermark: time(watermark) },
  });
  await advance(0, "1", "120");
  await advance(1, "1", "90");
  await api("source-clocks", { source_id: source, epoch: "1", sequence: "1", time: time("80") });

  const posts = [];
  const external = [];
  page.on("request", (request) => {
    if (new URL(request.url()).origin !== origin) external.push(request.url());
    if (request.method() !== "GET") posts.push(new URL(request.url()).pathname + new URL(request.url()).search);
  });

  await button("Help").press("Enter");
  await page.getByRole("heading", { name: "Ask RowVane", exact: true }).waitFor();
  const question = page.getByLabel("What are you trying to do?", { exact: true });
  await question.fill("How do I connect a cloud PostgreSQL database to RowVane?");
  await question.press("Enter");
  const answer = page.getByRole("heading", { name: "Can I read from a hosted PostgreSQL database?", exact: true });
  await answer.waitFor();
  await page.getByRole("link", { name: "Connect live PostgreSQL", exact: true }).waitFor();
  if (!(await answer.evaluate((heading) => heading === document.activeElement))) throw new Error("Help answer did not receive focus.");
  await question.fill("Can I use a hosted MySQL database?");
  await question.press("Enter");
  await page.getByText(/No close match/).waitFor();
  await page.getByText("Open an AI help match", { exact: true }).press("Enter");
  await page.getByLabel("AI help match file", { exact: true }).setInputFiles({
    name: "help-answer.json", mimeType: "application/json",
    buffer: Buffer.from(JSON.stringify({ format: "rowvane-help-match-v1", topic_id: "readiness" })),
  });
  await page.getByRole("heading", { name: "Why is a report waiting even though some feeds caught up?", exact: true }).waitFor();
  if (posts.length || external.length) throw new Error("Asking in Help sent a request.");
  await button("Open Sources").press("Enter");
  await button("Build report requirements").press("Enter");

  const panel = page.getByRole("region", { name: "Report requirements", exact: true });
  await panel.getByLabel("Source for requirements").waitFor().catch(async () => {
    throw new Error("The requirements form did not open. " + await panel.innerText());
  });
  await panel.getByLabel("Source for requirements").selectOption(source);
  await panel.getByRole("checkbox", { name: "Include watermark", exact: true }).press("Space");
  await panel.getByLabel("Minimum watermark (UTC microseconds)").fill("100");
  await panel.getByRole("checkbox", { name: "Include rolling time", exact: true }).press("Space");
  await panel.getByLabel("Minimum rolling time (UTC microseconds)").fill("110");
  const before = await api("status");
  await button("Explain what’s waiting").press("Enter");
  const diagnosis = panel.getByRole("region", { name: "Why the report is waiting", exact: true });
  await diagnosis.getByText("2 partitions are below a required offset or watermark.", { exact: true }).waitFor();
  const rows = diagnosis.getByRole("table", { name: "Requirements below target", exact: true });
  if (await rows.isVisible()) throw new Error("Detailed diagnostics crowded the initial result.");
  await diagnosis.getByText("Show waiting requirements", { exact: true }).press("Enter");
  await rows.getByRole("rowheader", { name: "deliveries partition 1 watermark (UTC µs)", exact: true }).waitFor();
  await rows.getByRole("rowheader", { name: "deliveries partition 2 watermark (UTC µs)", exact: true }).waitFor();
  await rows.getByText("Not reported", { exact: true }).waitFor();
  if ((await api("status")).published_commit !== before.published_commit) throw new Error("Diagnosis advanced the workspace.");

  const after = await advance(1, "2", "95");
  await button("Check progress again").press("Enter");
  await diagnosis.getByText(`Compared with commit ${before.published_commit}.`, { exact: false }).waitFor();
  await diagnosis.getByText("Show waiting requirements", { exact: true }).press("Enter");
  await rows.getByText("Advanced by 5 µs", { exact: true }).waitFor();
  if ((await api("status")).published_commit !== after.published_commit ||
      posts.some((path) => path !== "/api/v1/source-progress/check?details=yes") || external.length) {
    throw new Error("Checking progress wrote data or contacted a service.");
  }
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("Help and diagnosis overflowed at 320 px.");
  }
  await page.route(origin + "/api/v1/source-progress/check?details=yes", (route) => route.fulfill({
    status: 409, json: { error: { code: "SOURCE_WAIT_LINEAGE_CHANGED" } },
  }), { times: 1 });
  await button("Check progress again").press("Enter");
  await button("Start new requirements").waitFor();
  return "Help opened a known answer locally. The report named two delayed partitions and tracked an exact watermark change at 320 px without a write.";
}
