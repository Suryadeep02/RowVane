async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable comparison workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const downloadLink = page.getByRole("link", { name: "Download comparison CSV", exact: true });
  const matchKey = page.getByRole("checkbox", { name: "Match rows by SKU", exact: true });
  const compare = button("Compare with current");
  const readDownload = async (filename) => {
    await downloadLink.waitFor();
    if (await page.locator(":focus").getAttribute("download") !== filename) throw new Error("Download keyboard focus was lost.");
    const waiting = page.waitForEvent("download");
    await downloadLink.press("Enter");
    const download = await waiting;
    if (download.suggestedFilename() !== filename) throw new Error("Download name does not match the selected comparison.");
    const chunks = [];
    for await (const chunk of await download.createReadStream()) chunks.push(chunk);
    await download.delete();
    return Buffer.concat(chunks);
  };
  const pin = async (name) => {
    await page.getByLabel("Materialized view").selectOption({ label: name });
    const opening = page.waitForResponse((reply) => reply.request().method() === "POST" && reply.url().endsWith("/snapshot-handles"));
    await button("Open paged snapshot").press("Enter");
    const snapshot = await (await opening).json();
    await page.getByText(`Pinned snapshot at commit ${snapshot.published_commit}, generation 1.`, { exact: true }).waitFor();
    return snapshot;
  };

  const authenticating = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const authorization = await (await authenticating).headerValue("authorization");
  await button("Workspace").press("Enter");
  const before = await pin("Inventory comparison");
  if (await matchKey.isChecked()) throw new Error("Whole-row comparison must be the default.");

  const sku = (value) => ({ type: "text", value });
  const row = (key, label, amount) => [sku(key), { type: "text", value: label },
    { type: "decimal(28,4)", value: amount }, { type: "int64", value: "7" }];
  const reply = await page.request.post(origin + "/api/v1/source-batches", {
    headers: { Authorization: authorization },
    data: { source_id: "e07d1122-6372-4810-97a7-9b64193d5b01", epoch: "1", partition: 0, offset: "2", events: [
      { revision: "2", change: { op: "delete", key: sku("") } },
      { revision: "2", change: { op: "upsert", row: row("\ue000", '\\N,"quoted"\r\nbox', "9007199254740994.0001") } },
      { revision: "2", change: { op: "upsert", row: row("\u{10000}", "", "-2.0000") } },
    ] },
  });
  if (!reply.ok()) throw new Error("Fixture correction was refused: " + reply.status());
  const after = await reply.json();
  const comparisonCut = page.getByText(
    `Pinned commit ${before.published_commit} · Current commit ${after.published_commit} · Generation 1`, { exact: true },
  );

  await page.evaluate(() => {
    window.keyedFixturePrompts = [];
    window.keyedFixtureRevoked = [];
    const revoke = URL.revokeObjectURL.bind(URL);
    URL.revokeObjectURL = (href) => { window.keyedFixtureRevoked.push(href); revoke(href); };
    window.confirm = (message) => {
      const previous = window.keyedFixturePrompts.includes(message);
      window.keyedFixturePrompts.push(message);
      return !message.includes("unencrypted CSV") || previous;
    };
  });
  const prompts = () => page.evaluate(() => window.keyedFixturePrompts);
  await compare.press("Enter");
  await comparisonCut.waitFor();
  const firstPrompts = await prompts();
  const encrypted = firstPrompts.length === 1 && firstPrompts[0].includes("plaintext in this tab");
  if (!encrypted && firstPrompts.length) throw new Error("Unexpected consent for a plain workspace.");
  await page.getByText("4 changed result rows", { exact: true }).waitFor();
  await matchKey.press("Space");
  await comparisonCut.waitFor({ state: "detached" });

  let resume;
  let arrived;
  const held = new Promise((resolve) => { arrived = resolve; });
  const holding = new Promise((resolve) => { resume = resolve; });
  const stream = (url) => url.pathname.includes("/snapshot-handles/") && url.pathname.endsWith("/export");
  const hold = async (route) => { arrived(); await holding; await route.continue(); };
  await page.route(stream, hold, { times: 1 });
  try {
    await compare.press("Enter");
    await Promise.race([held, compare.waitFor({ state: "detached" })]);
    if (!await matchKey.isDisabled()) throw new Error("The comparison mode can change while a result is being read.");
  } finally {
    resume();
  }
  await comparisonCut.waitFor();
  const changes = page.getByRole("region", { name: "Changed result rows" });
  const counts = page.getByText("1 added · 1 removed · 1 updated", { exact: true });
  await counts.waitFor();
  const corrected = changes.getByRole("row").filter({ hasText: "Updated" });
  for (const value of [JSON.stringify("\ue000"), "9007199254740993.0001", "9007199254740994.0001"]) {
    await corrected.getByText(value, { exact: true }).waitFor();
  }

  const prepare = button("Prepare comparison CSV");
  if (encrypted) {
    await prepare.press("Enter");
    if (await downloadLink.count() || !(await prompts()).at(-1).includes("unencrypted CSV")) {
      throw new Error("The plaintext file was offered without separate consent.");
    }
  }
  await prepare.press("Enter");
  const filename = `rowvane-comparison-${before.published_commit}-${after.published_commit}-g1`;
  const csv = await readDownload(`${filename}.csv`);
  const href = await downloadLink.getAttribute("href");
  const header = "change,key.SKU,before.label,before.amount,after.label,after.amount\r\n";
  const update = 'updated,\ue000,\\N,9007199254740993.0001,"\\\\N,""quoted""\r\nbox",9007199254740994.0001\r\n';
  const expected = header
    + "removed,,gone,1.0000,,\r\n"
    + update
    + "added,\u{10000},,,,-2.0000\r\n";
  if (csv.toString("utf8") !== expected) throw new Error("The downloaded keyed rows did not match the exact expected CSV.");
  if ((await prompts()).length !== (encrypted ? 4 : 0)) throw new Error("Unexpected prompt count for comparison and download.");

  const calls = [];
  const watchSnapshots = (request) => { if (request.url().includes("/snapshot-handles")) calls.push(request.method()); };
  page.on("request", watchSnapshots);
  const filter = page.getByLabel("Show changes", { exact: true });
  await filter.selectOption("updated");
  await downloadLink.waitFor({ state: "detached" });
  await page.waitForFunction((url) => window.keyedFixtureRevoked.includes(url), href);
  await counts.waitFor();
  await changes.getByText("Showing 1 of 3 changed result rows", { exact: true }).waitFor();
  if (await changes.getByRole("row").count() !== 2 || !await corrected.isVisible()) {
    throw new Error("The filtered comparison displayed a change outside the selected operation.");
  }
  await prepare.press("Enter");
  const filteredCsv = await readDownload(`${filename}-updated.csv`);
  if (filteredCsv.toString("utf8") !== header + update || (await prompts()).length !== (encrypted ? 5 : 0)) {
    throw new Error("Filtered download did not use the selected rows or the expected consent.");
  }
  const filteredHref = await downloadLink.getAttribute("href");
  await filter.selectOption("all");
  await downloadLink.waitFor({ state: "detached" });
  await page.waitForFunction((url) => window.keyedFixtureRevoked.includes(url), filteredHref);
  await changes.getByText("Showing 3 of 3 changed result rows", { exact: true }).waitFor();
  page.off("request", watchSnapshots);
  if (calls.length) throw new Error("Changing the filter or preparing a filtered file read a new snapshot.");

  await matchKey.press("Space");
  await filter.waitFor({ state: "detached" });
  await page.getByText(`Pinned snapshot at commit ${before.published_commit}, generation 1.`, { exact: true }).waitFor();
  await compare.press("Enter");
  await page.getByText("4 changed result rows", { exact: true }).waitFor();

  await button("Close snapshot").press("Enter");
  await pin("Repeated comparison keys");
  const repeatedKey = page.getByRole("checkbox", { name: "Match rows by bucket", exact: true });
  await repeatedKey.press("Space");
  await compare.press("Enter");
  await page.getByRole("alert").getByText("Key matching needs one row per key in both results.", { exact: false }).waitFor();
  if (await prepare.count()) throw new Error("A rejected comparison offered an export.");
  await repeatedKey.press("Space");
  await compare.press("Enter");
  await page.getByText("No result changes at these commits.", { exact: true }).waitFor();

  const digest = async (data) => Buffer.from(await crypto.subtle.digest("SHA-256", data)).toString("hex");
  return `${encrypted ? "Encrypted" : "Plain"} keyed comparison CSV ${await digest(csv)}, updated ${await digest(filteredCsv)}`;
}
