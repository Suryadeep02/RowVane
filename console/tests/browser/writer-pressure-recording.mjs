async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable local workspace.");
  page.setDefaultTimeout(10_000);
  await page.setViewportSize({ width: 320, height: 800 });
  await page.getByRole("button", { name: "Evidence", exact: true }).click();
  const panel = page.locator("section.panel").filter({ has: page.getByRole("heading", { name: "Recorded writer pressure", exact: true }) });
  const file = panel.getByLabel("Writer pressure NDJSON");
  // The disposable CLI capture includes a normal write, same-cut retries, and a daemon restart.
  const path = "output/playwright/writer-pressure-recording.ndjson";
  await file.setInputFiles(path);
  await panel.getByText("5 recorded frames across 2 daemon runs.", { exact: true }).waitFor();
  const direct = panel.getByRole("region", { name: "Producer queue" });
  const sources = panel.getByRole("region", { name: "Ordered source queue" });
  const expectMetric = async (queue, label, value) => {
    const text = await queue.locator("dl > div").filter({ has: page.getByText(label, { exact: true }) }).locator("dd").innerText();
    if (text !== value) throw new Error(`Unexpected ${label}: ${text}`);
  };
  for (const queue of [direct, sources]) {
    await expectMetric(queue, "Admissions", "2");
    await expectMetric(queue, "Attempts started", "2");
    await expectMetric(queue, "Mailbox refusals", "0");
    await expectMetric(queue, "Waiting first / last", "0 / 0");
    await queue.getByRole("button", { name: "Inspect highest p95 wait bucket" }).click();
  }
  const run = panel.getByLabel("Daemon run"), interval = panel.getByLabel("Inspect interval");
  await interval.selectOption("1");
  const selected = await interval.locator("option:checked").textContent();
  const commits = /commits (\d+)–(\d+)/.exec(selected);
  if (!commits || commits[1] !== commits[2]) throw new Error("Same-cut retry was not shown as its own interval.");
  await panel.getByRole("region", { name: "Recorded interval" }).getByText(/0 producer WAL synchronizations/).waitFor();
  await run.selectOption("1");
  for (const queue of [direct, sources]) await expectMetric(queue, "Admissions", "1");
  if (await interval.locator("option").count() !== 1) throw new Error("A prior-run interval survived a reset.");

  // Hold a local file read, replace it with an invalid file, then let the old read finish.
  await file.setInputFiles([]);
  await page.evaluate(() => {
    const original = Blob.prototype.arrayBuffer;
    Blob.prototype.arrayBuffer = async function () {
      if (!(this instanceof File) || this.name !== "writer-pressure-recording.ndjson") return original.call(this);
      Blob.prototype.arrayBuffer = original;
      await new Promise((resolve) => { window.releasePressureRead = resolve; });
      return original.call(this);
    };
  });
  await file.setInputFiles(path);
  await page.waitForFunction(() => Boolean(window.releasePressureRead));
  await file.setInputFiles({ name: "partial.ndjson", mimeType: "application/x-ndjson", buffer: Buffer.from('{"kind":"baseline"}') });
  await panel.getByRole("alert").waitFor();
  await page.evaluate(() => { window.releasePressureRead(); delete window.releasePressureRead; });
  if (await direct.count() || await run.count()) throw new Error("Stale file restored old evidence.");
  await file.setInputFiles(path);
  await panel.getByText("5 recorded frames across 2 daemon runs.", { exact: true }).waitFor();
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) throw new Error("Recording extends beyond the narrow viewport.");
  return "Inspected native writer-pressure capture with exact same-cut retries, separate sources and daemon resets, and rejected stale and incomplete local file reads.";
}
