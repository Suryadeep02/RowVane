async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable RowVane workspace.");
  page.setDefaultTimeout(8_000);
  const fixture = await page.evaluate(() => JSON.parse(document.body.dataset.viewRecovery));
  const button = (name) => page.getByRole("button", { name, exact: true });
  const panel = page.getByRole("region", { name: "Prepared transaction file", exact: true });
  const choose = (contents) => panel.getByLabel("Transaction JSON file")
    .setInputFiles({ name: "prepared.json", mimeType: "application/json", buffer: Buffer.from(contents) });
  const route = origin + "/api/v1/transactions";
  const retry = button("Retry exact batch");
  const pending = page.getByText(/^Outcome unknown for sequence 1\./);
  let posts = 0;
  const observe = (request) => {
    if (request.url() === route && request.method() === "POST") posts++;
  };
  page.on("request", observe);
  await button("Open workspace").click();
  await button("Enable writes in this tab").click();
  await page.getByText(/^Confirmed sequence 0\./).waitFor();

  if (fixture.encrypted) {
    await page.evaluate(() => {
      window.confirm = (message) => {
        document.body.dataset.transactionPrompt = message;
        return document.body.dataset.plaintextConsent === "given";
      };
    });
  }

  const composer = page.locator(".panel").filter({ has: page.getByRole("heading", { name: "Batch composer" }) });
  await composer.getByLabel("id int64", { exact: true }).fill("9007199254740993");
  await composer.getByLabel("note text", { exact: true }).fill("native prepared note");
  await composer.getByLabel("price decimal(18,4)", { exact: true }).fill("700719925474.0993");
  await composer.getByLabel("recorded_at timestamp_utc", { exact: true }).fill("1700000000123456");
  await composer.getByLabel("Set reviewed to NULL", { exact: true }).check();
  await button("Add operation to preview").click();
  const action = button("Download checked transaction");
  if (await action.isVisible()) throw new Error("An unchecked batch could be downloaded as checked.");
  const checkComposer = async () => {
    const response = page.waitForResponse((reply) => reply.url() === route + "/check" && reply.ok());
    await button("Check batch").click();
    return (await response).json();
  };
  const downloadChecked = async () => {
    const pendingDownload = page.waitForEvent("download");
    if (fixture.encrypted) await page.evaluate(() => { document.body.dataset.plaintextConsent = "given"; });
    await action.click();
    const download = await pendingDownload;
    const contents = [];
    for await (const part of await download.createReadStream()) contents.push(part);
    return Buffer.concat(contents).toString("utf-8");
  };
  const guarded = await checkComposer();
  const guardFile = JSON.parse(await downloadChecked());
  if (guardFile.expected_commit !== guarded.published_commit || guardFile.expected_commit === null) {
    throw new Error("The checked download omitted the explicit commit guard.");
  }
  await composer.getByLabel(/^Require expected commit/).uncheck();
  await action.waitFor({ state: "hidden" });
  const composed = await checkComposer();
  if (composed.request_sha256 !== fixture.request_sha256) throw new Error("The composed transaction does not match the native fixture.");
  if (fixture.encrypted) {
    let downloads = 0;
    const count = () => { downloads++; };
    page.on("download", count);
    await page.evaluate(() => {
      document.body.dataset.plaintextConsent = "declined";
      delete document.body.dataset.transactionPrompt;
    });
    await action.click();
    const prompt = await page.evaluate(() => document.body.dataset.transactionPrompt);
    if (prompt !== "Download this transaction as an unencrypted file?" || downloads) {
      throw new Error("Declining plaintext consent did not cancel the download.");
    }
    page.off("download", count);
  }
  const body = await downloadChecked();
  const batch = JSON.parse(body);
  if (Object.keys(batch).sort().join() !== "expected_commit,mutations,schema_versions" ||
      batch.expected_commit !== null || JSON.stringify(batch.mutations) !== JSON.stringify(fixture.request.mutations) ||
      JSON.stringify(batch.schema_versions) !== JSON.stringify(fixture.request.schema_versions)) {
    throw new Error("The downloaded file did not preserve the exact native request.");
  }
  await button("Clear preview").click();

  await choose(body);
  const checkReply = page.waitForResponse((reply) => reply.url() === route + "/check" && reply.ok());
  await button("Check transaction file").click();
  const checkedReply = await checkReply;
  const authorization = await checkedReply.request().headerValue("authorization");
  const check = await checkedReply.json();
  if (check.request_sha256 !== fixture.request_sha256) throw new Error("The prepared fixture has a different fingerprint.");
  await panel.getByText(/^Checked at commit/).waitFor();

  let dropped;
  const intercepted = new Promise((resolve) => { dropped = resolve; });
  await page.route(route, async (first) => {
    dropped(first.request().postData());
    await first.abort("connectionreset");
  }, { times: 1 });
  await button("Submit checked file").click();
  const original = await intercepted;
  await pending.waitFor();
  await retry.waitFor();
  const current = () => page.request.get(origin + "/api/v1/status", { headers: { authorization } }).then((reply) => reply.json());
  const afterDrop = await current();
  if (afterDrop.capabilities.includes("encrypted_storage") !== !!fixture.encrypted) throw new Error("The checked file used the wrong storage mode.");
  if (afterDrop.published_commit !== check.published_commit) throw new Error("The intercepted request reached the daemon.");

  await page.reload();
  await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
  await button("Connect").click();
  await button("Open workspace").click();
  await pending.waitFor();
  await retry.waitFor({ state: "hidden" });
  if (posts !== 1) throw new Error("The workspace re-sent its pending file on reload.");

  const attach = button("Attach original file");
  const wrong = structuredClone(fixture.request);
  wrong.mutations[0].row[1].value = "different protected value";
  await choose(JSON.stringify(wrong));
  await attach.click();
  await panel.getByText("That file does not match the pending batch. Choose the original request file.", { exact: true }).waitFor();
  if (await retry.isVisible() || posts !== 1) throw new Error("A different file enabled delivery.");

  await choose('{"mutations":[],' + body.slice(1));
  await attach.click();
  await panel.getByText("Choose a UTF-8 JSON file containing one typed transaction batch.", { exact: true }).waitFor();
  if (await retry.isVisible() || posts !== 1) throw new Error("A duplicate-field file enabled delivery.");

  await choose(body);
  await attach.click();
  await panel.getByText("Original file attached. Use Retry exact batch to send it.", { exact: true }).waitFor();
  await retry.waitFor();
  if (posts !== 1 || (await current()).published_commit !== check.published_commit) throw new Error("Attaching a request wrote the batch.");
  if (await page.evaluate(() => [...Object.values(localStorage), ...Object.values(sessionStorage)]
    .some((entry) => entry.includes("native prepared note") || entry.includes("schema_versions")))) {
    throw new Error("Attaching a request persisted its rows.");
  }

  const reply = page.waitForResponse((candidate) => candidate.url() === route && candidate.ok());
  await retry.click();
  const delivered = await reply;
  const receipt = await delivered.json();
  if (delivered.request().postData() !== original || receipt.commit_id !== (BigInt(check.published_commit) + 1n).toString() ||
      receipt.receipt.changed_key_count !== "1" || posts !== 2) {
    throw new Error("The explicit retry did not send the exact original request for one commit.");
  }
  await page.getByText(`Last confirmed write committed at ${receipt.commit_id} and changed 1 source keys.`, { exact: true }).waitFor();
  await pending.waitFor({ state: "hidden" });
  await retry.waitFor({ state: "hidden" });
  page.off("request", observe);
  return "Downloaded a checked batch, refused changed or duplicate files after a pre-delivery drop and reload, and applied its exact retry once";
}
