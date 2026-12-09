async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable gateway.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const fixture = await page.evaluate(() => JSON.parse(document.body.dataset.viewRecovery));
  const button = (name) => page.getByRole("button", { name, exact: true });
  const panel = page.getByRole("region", { name: "Prepared transaction file", exact: true });
  const submissionPath = origin + "/api/v1/clients/1/submissions";
  const saveReceipt = async (expected) => {
    const download = page.waitForEvent("download");
    await button("Download gateway receipt").click();
    const downloaded = await download;
    const parts = [];
    for await (const part of await downloaded.createReadStream()) parts.push(part);
    const bytes = Buffer.concat(parts).toString("utf-8");
    const file = JSON.parse(bytes);
    if (file.format_version !== "1" || file.instance_id !== expected.instance || file.slot !== "1" ||
        file.generation !== expected.generation || file.sequence !== expected.sequence || file.authority_epoch !== null ||
        file.submission_id !== expected.submission || file.sha256 !== expected.digest || file.receipt.commit !== expected.commit ||
        file.receipt.changed_key_count !== "1" || bytes.includes("native prepared note")) {
      throw new Error("The portable receipt does not match the committed delivery.");
    }
    if (fixture.receipt_path) await downloaded.saveAs(fixture.receipt_path);
  };
  if (fixture.stage === "after-restart") {
    const saved = await page.evaluate(() => JSON.parse(document.body.dataset.gatewayFileDelivery));
    if (saved.digest !== fixture.request_sha256) throw new Error("The restarted fixture does not match the pending file.");
    let submissions = 0;
    const observe = (request) => { if (request.url() === submissionPath && request.method() === "POST") submissions++; };
    page.on("request", observe);
    await page.getByText(`Submission 1 committed at ${saved.commit}.`, { exact: true }).waitFor();
    const lookup = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/clients/1/lookup" && reply.ok());
    await button("Check outcome").click();
    const observed = await lookup;
    const delivery = await observed.json();
    if (delivery.instance_id !== saved.instance || delivery.run_id === saved.run || delivery.submission_id !== saved.submission ||
        delivery.sha256 !== saved.digest || delivery.generation !== saved.generation || delivery.sequence !== saved.sequence ||
        delivery.receipt?.commit !== saved.commit || delivery.receipt.changed_key_count !== "1") {
      throw new Error("The restarted gateway did not return the exact engine receipt.");
    }
    await saveReceipt(saved);
    await button("Acknowledge result").click();
    await page.getByText(/Confirmed sequence 1$/).waitFor();
    if (submissions) throw new Error("Recovering the durable identity sent another transaction.");
    const authorization = await observed.request().headerValue("authorization");
    const row = fixture.request.mutations[0];
    const response = await page.request.post(origin + `/api/v1/tables/${row.table_id}/inspect`, {
      headers: { authorization },
      data: {
        expected: { instance_id: delivery.instance_id, run_id: delivery.run_id, published_commit: delivery.published_commit },
        query: { kind: "lookup", key: row.row[0] },
      },
    });
    const result = await response.json();
    if (result.schema_version !== "2" || JSON.stringify(result.rows) !== JSON.stringify([row.row])) {
      throw new Error("The restarted gateway did not preserve the native typed row.");
    }
    page.off("request", observe);
    return "Recovered the exact gateway identity after a daemon restart, acknowledged one receipt, and verified the migrated row";
  }
  await button("Open workspace").click();
  await button("Enable writes in this tab").click();
  await page.getByText(/Confirmed sequence 0$/).waitFor();
  const body = JSON.stringify(fixture.request);
  const choose = (contents) => panel.getByLabel("Transaction JSON file").setInputFiles({
    name: "prepared.json", mimeType: "application/json", buffer: Buffer.from(contents),
  });
  await choose(body);
  const check = panel.getByRole("button", { name: "Check transaction file", exact: true });
  const send = panel.getByRole("button", { name: "Deliver checked file", exact: true });
  if (!(await send.isDisabled())) throw new Error("An unchecked gateway file could be delivered.");

  let observedSlot;
  const heldSlot = new Promise((resolve) => { observedSlot = resolve; });
  let releaseSlot;
  const slotReply = new Promise((resolve) => { releaseSlot = resolve; });
  await page.route(origin + "/api/v1/clients/1", async (intercepted) => {
    const response = await intercepted.fetch({ maxRedirects: 0 });
    observedSlot(response.ok());
    await slotReply;
    await intercepted.fulfill({ response }).catch(() => {});
  }, { times: 1 });
  await check.click();
  try {
    if (!await heldSlot) throw new Error("The first check did not reach its attached slot read.");
    await choose(body);
  } finally {
    releaseSlot();
  }
  if (!(await send.isDisabled())) throw new Error("The replacement file could use an older slot observation.");

  const fingerprintPath = origin + "/api/v1/transactions/fingerprint";
  const checked = page.waitForResponse((reply) => reply.url() === fingerprintPath && reply.ok());
  await check.click();
  const observation = await (await checked).json();
  if (observation.request_sha256 !== fixture.request_sha256) throw new Error("The gateway checked a different request digest.");
  await panel.getByText(/^File verified at commit/).waitFor();

  let requests = 0;
  const observe = (request) => {
    if (request.url() === submissionPath && request.method() === "POST") requests++;
  };
  page.on("request", observe);
  let admitted;
  const accepted = new Promise((resolve) => { admitted = resolve; });
  await page.route(submissionPath, async (intercepted) => {
    const reply = await intercepted.fetch({ maxRedirects: 0 });
    admitted({ reply: await reply.json(), body: intercepted.request().postDataJSON() });
    await intercepted.abort("connectionreset");
  }, { times: 1 });
  await send.click();
  const lost = await accepted;
  if (lost.reply.state !== "accepted" || lost.body.sha256 !== fixture.request_sha256 || lost.body.sequence !== "1" ||
      lost.body.generation !== "1" || lost.body.expected_commit !== (fixture.request.expected_commit ?? null) ||
      JSON.stringify(lost.body.mutations) !== JSON.stringify(fixture.request.mutations) ||
      JSON.stringify(lost.body.schema_versions) !== JSON.stringify(fixture.request.schema_versions)) {
    throw new Error("The enqueued batch differs from the checked native transaction.");
  }
  await page.getByText("The outcome of submission 1 is unknown.", { exact: true }).waitFor();
  if (requests !== 1 || await page.evaluate(() => [...Object.values(localStorage), ...Object.values(sessionStorage)]
    .some((value) => value.includes("native prepared note") || value.includes("schema_versions")))) {
    throw new Error("The browser resent delivery or stored the request body.");
  }
  if (fixture.stage === "before-restart") {
    await page.evaluate((saved) => { document.body.dataset.gatewayFileDelivery = JSON.stringify(saved); }, {
      instance: observation.instance_id, run: observation.run_id,
      commit: (BigInt(observation.published_commit) + 1n).toString(), submission: lost.body.submission_id,
      digest: lost.body.sha256, sequence: lost.body.sequence, generation: lost.body.generation,
    });
    page.off("request", observe);
    return "Lost the accepted gateway response before inspecting its durable receipt";
  }
  await button("Check outcome").click();
  await page.getByText(/^Submission 1 committed at /).waitFor();
  await saveReceipt({
    instance: observation.instance_id, generation: lost.body.generation, sequence: lost.body.sequence,
    submission: lost.body.submission_id, digest: lost.body.sha256, commit: (BigInt(observation.published_commit) + 1n).toString(),
  });
  await button("Acknowledge result").click();
  await page.getByText(/Confirmed sequence 1$/).waitFor();
  if (requests !== 1) throw new Error("Recovery resent the batch.");
  page.off("request", observe);
  return "Verified a native file, delivered it once to the gateway, and acknowledged the recovered engine receipt";
}
