async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable RowVane workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const fixture = await page.evaluate(() => JSON.parse(document.body.dataset.viewRecovery));
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Open workspace").click();
  await button("Enable writes in this tab").click();
  await page.getByText(/^Confirmed sequence 0\./).waitFor();
  const panel = page.getByRole("region", { name: "Prepared transaction file", exact: true });
  const picker = panel.getByLabel("Transaction JSON file");
  const check = panel.getByRole("button", { name: "Check transaction file", exact: true });
  const send = panel.getByRole("button", { name: "Submit checked file", exact: true });
  const route = origin + "/api/v1/transactions";
  const checkedRoute = route + "/check";
  const fingerprintRoute = route + "/fingerprint";
  const body = JSON.stringify(fixture.request);
  const choose = (contents) => picker.setInputFiles({ name: "prepared.json", mimeType: "application/json", buffer: Buffer.from(contents) });
  const awaitCheck = async () => {
    const response = page.waitForResponse((candidate) => candidate.url() === checkedRoute && candidate.ok());
    await check.click();
    const reply = await response;
    const report = await reply.json();
    await panel.getByRole("status").getByText(`Checked at commit ${report.published_commit}.`, { exact: false }).waitFor();
    if (report.request_sha256 !== fixture.request_sha256 || report.operation_count !== "1" || report.changed_key_count !== "1") {
      throw new Error("The browser check does not match the native prepared file.");
    }
    return { report, authorization: await reply.request().headerValue("authorization") };
  };
  let writes = 0;
  const observe = (request) => {
    if (request.method() === "POST" && request.url() === route) writes++;
  };
  page.on("request", observe);

  await choose('{"mutations":[],' + body.slice(1));
  const duplicate = page.waitForResponse((candidate) => candidate.url() === fingerprintRoute && !candidate.ok());
  await check.click();
  if ((await duplicate).status() !== 400) throw new Error("The daemon did not refuse the duplicate field.");
  await panel.getByRole("alert").waitFor();
  if (!(await send.isDisabled()) || writes) throw new Error("A duplicate request could be sent.");

  let previewReady;
  const heldPreview = new Promise((resolve) => { previewReady = resolve; });
  let releasePreview;
  const waitForReplacement = new Promise((resolve) => { releasePreview = resolve; });
  await page.route(checkedRoute, async (intercepted) => {
    const reply = await intercepted.fetch({ maxRedirects: 0 });
    previewReady(await reply.json());
    await waitForReplacement;
    await intercepted.fulfill({ response: reply }).catch(() => {});
  }, { times: 1 });
  await choose(body);
  await check.click();
  try {
    if ((await heldPreview).request_sha256 !== fixture.request_sha256) throw new Error("The held preview did not use the original file.");
    const changed = structuredClone(fixture.request);
    changed.mutations[0].row[1].value = "replacement draft";
    await choose(JSON.stringify(changed));
  } finally {
    releasePreview();
  }
  if (await panel.getByText(/^Checked at commit/).isVisible() || !(await send.isDisabled())) {
    throw new Error("Replacing an in-flight file accepted its delayed preview.");
  }

  await choose(body);
  const first = await awaitCheck();
  if (writes) throw new Error("Checking a transaction file sent a write.");

  const reconnect = async () => {
    await button("Reconnect session").click();
    await page.getByLabel("Session capability").fill(first.authorization.slice("Bearer ".length));
    await button("Connect").click();
    await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" });
  };
  await page.evaluate(() => {
    const fetcher = window.fetch.bind(window);
    window.fetch = async (input, options) => {
      try {
        return await fetcher(input, options);
      } catch (error) {
        if (input === "/api/v1/transactions/check" && options?.signal?.aborted) {
          document.body.dataset.fileRejection = "held";
          await new Promise((release) => document.addEventListener("release-file-rejection", release, { once: true }));
        }
        throw error;
      }
    };
  });
  await reconnect();
  await choose(body);
  let checkReached;
  const heldCheck = new Promise((resolve) => { checkReached = resolve; });
  let releaseCheck;
  const waitForReconnect = new Promise((resolve) => { releaseCheck = resolve; });
  await page.route(checkedRoute, async (intercepted) => {
    const reply = await intercepted.fetch({ maxRedirects: 0 });
    checkReached(reply.ok());
    await waitForReconnect;
    await intercepted.fulfill({ response: reply }).catch(() => {});
  }, { times: 1 });
  await check.click();
  try {
    if (!await heldCheck) throw new Error("The old client did not reach the held file check.");
    await page.evaluate(() => {
      const fetcher = window.fetch.bind(window);
      window.fetch = (input, options) => {
        if (typeof input === "string" && /^\/api\/v1\/producers\/[^/]+\/status$/.test(input)) {
          document.body.dataset.newWriterObserved = "yes";
        }
        return fetcher(input, options);
      };
    });
    await reconnect();
    await page.waitForFunction(() => document.body.dataset.fileRejection === "held");
  } finally {
    releaseCheck();
    await page.evaluate(() => document.dispatchEvent(new Event("release-file-rejection")));
  }
  await page.waitForFunction(() => document.body.dataset.newWriterObserved === "yes");
  if (writes || !(await send.isDisabled())) throw new Error("The old session's check stayed available after reconnect.");

  await choose(body);
  if (!(await send.isDisabled())) throw new Error("Replacing a file kept the earlier preview authorized.");
  const replaced = await awaitCheck();
  if (replaced.report.published_commit !== first.report.published_commit) throw new Error("Reading the file moved the workspace cut.");

  let fingerprinted;
  const beforeAdvance = new Promise((resolve) => { fingerprinted = resolve; });
  let releaseFingerprint;
  const holdFingerprint = new Promise((resolve) => { releaseFingerprint = resolve; });
  await page.route(fingerprintRoute, async (intercepted) => {
    const reply = await intercepted.fetch({ maxRedirects: 0 });
    fingerprinted(await reply.json());
    await holdFingerprint;
    await intercepted.fulfill({ response: reply }).catch(() => {});
  }, { times: 1 });
  await send.click();
  const read = await beforeAdvance;
  try {
    if (read.published_commit !== replaced.report.published_commit) throw new Error("The held fingerprint is already stale.");
    const statusReply = await page.request.get(origin + "/api/v1/status", { headers: { authorization: first.authorization } });
    const status = await statusReply.json();
    const advance = await page.request.post(origin + "/api/v1/producers", {
      headers: { authorization: first.authorization, ...(status.authority_epoch ? { "X-RowVane-Write-Epoch": status.authority_epoch } : {}) },
      data: { producer_id: "c61278d1-0d4c-4780-9621-e459e70d9273", definition: { label: "Concurrent test producer" } },
    });
    if (!advance.ok()) throw new Error("The independent producer registration did not advance the cut.");
    const bump = await advance.json();
    await button("Trace").click();
    await button(`Commit ${bump.commit_id} · Producer registered`).waitFor();
    await button("Workspace").click();
  } finally {
    releaseFingerprint();
  }
  await page.getByRole("alert").getByText("The published commit changed. Refresh and review the batch again.", { exact: true }).waitFor();
  if (writes || !(await send.isDisabled())) throw new Error("The delayed fingerprint authorized a stale write.");

  const current = await awaitCheck();
  if (BigInt(current.report.published_commit) <= BigInt(first.report.published_commit)) throw new Error("Recheck did not reach the observed cut.");

  let receive;
  const committed = new Promise((resolve) => { receive = resolve; });
  await page.route(route, async (intercepted) => {
    const reply = await intercepted.fetch({ maxRedirects: 0 });
    const receipt = await reply.json();
    receive({ receipt, input: intercepted.request().postDataJSON() });
    await intercepted.abort("connectionreset");
  }, { times: 1 });
  await send.click();
  const outcome = await committed;
  const { producer_id, sequence, ...submitted } = outcome.input;
  if (producer_id !== current.report.producer_id || sequence !== current.report.sequence ||
      submitted.expected_commit !== (fixture.request.expected_commit ?? null) ||
      JSON.stringify(submitted.mutations) !== JSON.stringify(fixture.request.mutations) ||
      JSON.stringify(submitted.schema_versions) !== JSON.stringify(fixture.request.schema_versions) ||
      outcome.receipt.outcome !== "committed") {
    throw new Error("The submitted producer, sequence or request differs from the checked file.");
  }
  await page.getByText("Outcome unknown for sequence 1.", { exact: false }).waitFor();
  if (await page.evaluate(() => [...Object.values(localStorage), ...Object.values(sessionStorage)]
    .some((value) => value.includes("native prepared note") || value.includes("schema_versions")))) {
    throw new Error("Browser storage contains transaction file data.");
  }
  await button("Check outcome").click();
  await page.getByText(`Last confirmed write committed at ${outcome.receipt.commit_id} and changed 1 source keys.`, { exact: true }).waitFor();
  if (writes !== 1) throw new Error("Receipt recovery re-sent the prepared transaction.");

  const { instance_id, run_id, published_commit } = outcome.receipt;
  const item = fixture.request.mutations[0];
  const tableReply = await page.request.post(origin + `/api/v1/tables/${item.table_id}/inspect`, {
    headers: { authorization: current.authorization },
    data: { expected: { instance_id, run_id, published_commit }, query: { kind: "lookup", key: item.row[0] } },
  });
  const table = await tableReply.json();
  if (table.schema_version !== "2" || table.rows?.[0]?.[0]?.value !== "9007199254740993" ||
      table.rows?.[0]?.[1]?.value !== "native prepared note" || table.rows?.[0]?.[2]?.value !== "700719925474.0993" ||
      table.rows?.[0]?.[3]?.value !== "1700000000123456" || table.rows?.[0]?.[4]?.value !== null) {
    throw new Error("The decoded typed row differs from the prepared file.");
  }
  if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw new Error("The prepared file panel overflowed.");
  page.off("request", observe);
  return "Checked the native file at schema version 2, refused duplicate, replaced, and stale input, and recovered one receipt after a lost reply at 390px";
}
