async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable comparison workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const downloadLink = () => page.getByRole("link", { name: "Download comparison CSV", exact: true });
  const source = "e07d1122-6372-4810-97a7-9b64193d5b01";
  const authenticating = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const authorization = await (await authenticating).headerValue("authorization");
  await button("Workspace").press("Enter");
  await page.getByLabel("Materialized view").selectOption({ label: "Comparison CSV" });
  const pinned = page.waitForResponse((reply) => reply.request().method() === "POST" && reply.url().endsWith("/snapshot-handles"));
  await button("Open paged snapshot").press("Enter");
  const before = await (await pinned).json();
  await page.getByText(`Pinned snapshot at commit ${before.published_commit}, generation 1.`, { exact: true }).waitFor();

  const batch = async (offset, rows) => {
    const answer = await page.request.post(origin + "/api/v1/source-batches", {
      headers: { Authorization: authorization },
      data: { source_id: source, epoch: "1", partition: 0, offset, events: rows.map(([id, label, price]) => ({
        revision: offset, change: { op: "upsert", row: [
          { type: "int64", value: id }, { type: "text", value: label }, { type: "decimal(28,4)", value: price },
        ] },
      })) },
    });
    if (!answer.ok()) throw new Error("Fixture correction was refused: " + answer.status());
    return answer.json();
  };
  const changed = await batch("2", [["2", "new", "10.0000"], ["3", null, "-1.0000"]]);
  await page.evaluate(() => {
    window.comparisonFixturePrompts = [];
    window.comparisonFixtureRevoked = [];
    const revoke = URL.revokeObjectURL.bind(URL);
    URL.revokeObjectURL = (href) => {
      window.comparisonFixtureRevoked.push(href);
      revoke(href);
    };
    window.confirm = (message) => {
      const previous = window.comparisonFixturePrompts.includes(message);
      window.comparisonFixturePrompts.push(message);
      return !message.includes("unencrypted CSV") || previous;
    };
  });
  const prompts = () => page.evaluate(() => window.comparisonFixturePrompts);
  await button("Compare with current").press("Enter");
  await page.getByText(`Pinned commit ${before.published_commit} · Current commit ${changed.published_commit} · Generation 1`, { exact: true }).waitFor();
  const compared = await prompts();
  const encrypted = compared.length === 1 && compared[0].includes("plaintext in this tab");
  if (!encrypted && compared.length) throw new Error("Unexpected prompts during comparison.");
  await batch("3", [["1", "later", "200.0000"]]);

  const calls = [];
  const countRequests = (request) => { if (request.url().includes("/snapshot-handles")) calls.push(request.method()); };
  page.on("request", countRequests);
  const prepare = button("Prepare comparison CSV");
  if (encrypted) {
    await prepare.press("Enter");
    const declined = await prompts();
    if (declined.length !== 2 || !declined[1].includes("unencrypted CSV") || (await downloadLink().count()) !== 0) {
      throw new Error("The tab consent also allowed a plaintext file.");
    }
  }
  await prepare.press("Enter");
  const link = downloadLink();
  await link.waitFor();
  const focused = page.locator(":focus").getAttribute("download");
  const filename = `rowvane-comparison-${before.published_commit}-${changed.published_commit}-g1.csv`;
  if ((await focused) !== filename) throw new Error("Keyboard focus did not move to the named download.");
  if ((await prompts()).length !== (encrypted ? 3 : 0)) throw new Error("Unexpected plaintext delivery consent count.");
  const blob = await link.getAttribute("href");
  const waiting = page.waitForEvent("download");
  await link.press("Enter");
  const download = await waiting;
  if (download.suggestedFilename() !== filename) throw new Error("File name changed after another commit.");
  const parts = [];
  for await (const chunk of await download.createReadStream()) parts.push(chunk);
  await download.delete();
  const csv = Buffer.concat(parts);
  const expected = "rowvane_before_multiplicity,rowvane_after_multiplicity,rowvane_before_multiplicity_,rowvane_after_multiplicity_\r\n"
    + '\\N,-1.0000,0,1\r\nA,2.0000,2,1\r\n"\\\\N,""quoted""\r\nline",9007199254740993.0001,1,0\r\nnew,10.0000,0,1\r\n';
  if (csv.toString("utf8") !== expected) throw new Error("Comparison CSV did not retain the original exact changes.");
  if (calls.length) throw new Error("Preparing the CSV opened or read another snapshot.");
  page.off("request", countRequests);

  if (await page.evaluate((href) => window.comparisonFixtureRevoked.includes(href), blob)) {
    throw new Error("The comparison URL was revoked before closing the snapshot.");
  }
  await button("Close snapshot").press("Enter");
  await link.waitFor({ state: "detached" });
  await page.waitForFunction((href) => window.comparisonFixtureRevoked.includes(href), blob);
  await batch("4", [["1", "A", "2.0000"]]);
  const sha = Buffer.from(await crypto.subtle.digest("SHA-256", csv)).toString("hex");
  return `${encrypted ? "Encrypted" : "Plain"} pinned comparison CSV ${sha}`;
}
