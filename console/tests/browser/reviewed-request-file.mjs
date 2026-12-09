async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback gateway.");
  page.setDefaultTimeout(8_000);
  const fixture = await page.locator("body").getAttribute("data-view-recovery");
  const { view, archived, other, request, inspect: hasReviewInspection, receipt_path } = JSON.parse(fixture);
  const existing = page.getByRole("button", { name: "Open workspace", exact: true });
  if (await existing.isVisible()) await existing.click();
  const button = (name) => page.getByRole("button", { name, exact: true });
  const writer = page.getByRole("region", { name: "Browser writer" });
  await button("Enable writes in this tab").click();
  await writer.getByText("Client Browser · Slot 1 · Confirmed sequence 0", { exact: true }).waitFor();
  const intent = page.getByLabel("Submission intent");
  const panel = page.getByRole("region", { name: "Reviewed request file" });
  const chooser = panel.getByLabel("Replacement JSON file");
  const submit = panel.getByRole("button", { name: "Submit reviewed request" });
  const check = panel.getByRole("button", { name: "Check request file" });
  const set = (text) => chooser.setInputFiles({ name: "replacement.json", mimeType: "application/json", buffer: Buffer.from(text) });
  const text = JSON.stringify(request, null, 2).replaceAll("\n", "\r\n");
  const changed = structuredClone(request);
  changed.mutations[0].row[1].value = changed.mutations[0].row[1].value.replace("\r\n", "\n");
  let writes = 0;
  let ordinary = 0;
  const observe = (exchange) => {
    if (exchange.method() !== "POST") return;
    if (/\/clients\/\d+\/reapply$/.test(exchange.url())) writes++;
    if (/\/clients\/\d+\/submissions$/.test(exchange.url())) ordinary++;
  };
  page.on("request", observe);

  const ordinaryPanel = page.getByRole("region", { name: "Prepared transaction file", exact: true });
  let ordinaryChecked;
  const heldOrdinary = new Promise((resolve) => { ordinaryChecked = resolve; });
  let releaseOrdinary;
  const waitForReview = new Promise((resolve) => { releaseOrdinary = resolve; });
  await page.route("**/api/v1/transactions/fingerprint", async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    ordinaryChecked(response.ok());
    await waitForReview;
    await route.fulfill({ response }).catch(() => {});
  }, { times: 1 });
  await ordinaryPanel.getByLabel("Transaction JSON file").setInputFiles({
    name: "ordinary.json", mimeType: "application/json", buffer: Buffer.from(text),
  });
  await ordinaryPanel.getByRole("button", { name: "Check transaction file", exact: true }).click();
  try {
    if (!await heldOrdinary) throw new Error("The ordinary file did not reach its checked gateway authority.");
    await intent.selectOption({ label: `Reapply ${archived}` });
    await ordinaryPanel.waitFor({ state: "hidden" });
  } finally {
    releaseOrdinary();
  }
  if (await submit.isEnabled() || ordinary || writes) throw new Error("Changing the review intent transferred a prepared file into a write.");

  const authenticated = page.waitForRequest((req) => req.url() === origin + "/api/v1/status");
  await set(JSON.stringify(changed));
  await check.click();
  const authorization = await (await authenticated).headerValue("authorization");
  await panel.getByRole("alert").getByText(/match the reviewed request/).waitFor();
  if (await submit.isEnabled() || writes || ordinary) throw new Error("Edited file could submit a replacement");

  const duplicate = text.replace('"expected_commit":', '"expected_commit": null,\r\n"expected_commit":');
  await set(duplicate);
  await check.click();
  await panel.getByRole("alert").getByText(/typed transaction batch/).waitFor();
  if (await submit.isEnabled() || writes || ordinary) throw new Error("Duplicate field could submit a replacement");

  let received;
  const paused = new Promise((resolve) => { received = resolve; });
  let release;
  const defer = new Promise((resolve) => { release = resolve; });
  await page.route("**/api/v1/transactions/fingerprint", async (route) => {
    const result = await route.fetch({ maxRedirects: 0 });
    received();
    await defer;
    await route.fulfill({ response: result }).catch(() => {});
  }, { times: 1 });
  await set(text);
  await check.click();
  try {
    await paused;
    await set(JSON.stringify(changed));
  } finally {
    release();
  }
  if (await submit.isEnabled()) throw new Error("File replacement kept an old successful check");
  await set(text);
  await check.click();
  await panel.getByRole("status").getByText(/File matches the review. 1 operation checked/).waitFor();
  if (!await submit.isEnabled() || writes || ordinary) throw new Error("Exact check sent a write or did not permit submission");

  let accepted;
  const acknowledged = new Promise((resolve) => { accepted = resolve; });
  await page.route("**/api/v1/clients/*/reapply", async (route) => {
    const sent = route.request().postDataJSON();
    const result = await route.fetch({ maxRedirects: 0 });
    accepted({ sent, reply: await result.json() });
    await route.abort();
  }, { times: 1 });
  await submit.click();
  const delivery = await acknowledged;
  if (delivery.reply.state !== "accepted" || delivery.sent.review !== 1 || delivery.sent.submission.submission_id === archived ||
      delivery.sent.submission.expected_commit !== request.expected_commit ||
      JSON.stringify(delivery.sent.submission.schema_versions) !== JSON.stringify(request.schema_versions) ||
      JSON.stringify(delivery.sent.submission.mutations) !== JSON.stringify(request.mutations)) {
    throw new Error("The gateway did not receive the exact reviewed file");
  }
  await writer.getByText("The outcome of submission 1 is unknown.", { exact: true }).waitFor();
  const saved = await page.evaluate(() => Object.entries(localStorage).filter(([key]) => key.startsWith("rowvane.delivery.v1:")));
  if (saved.length !== 1 || !JSON.parse(saved[0][1]).pending || /reviewed body|mutations|bearer_token/.test(saved[0][1])) {
    throw new Error("The browser persisted reviewed request data rather than delivery identity");
  }
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
  await button("Connect").click();
  await existing.click();
  const cut = (BigInt(request.expected_commit) + 1n).toString();
  await writer.getByText(`Submission 1 committed at ${cut}.`, { exact: true }).waitFor();
  const receiptDownload = page.waitForEvent("download");
  await button("Download gateway receipt").click();
  const receiptFile = await receiptDownload;
  const receiptParts = [];
  for await (const part of await receiptFile.createReadStream()) receiptParts.push(part);
  const receiptBytes = Buffer.concat(receiptParts).toString("utf-8");
  const portable = JSON.parse(receiptBytes);
  if (typeof portable.authority_epoch !== "string" || portable.submission_id !== delivery.sent.submission.submission_id ||
      portable.receipt.commit !== cut || portable.sha256 !== delivery.sent.submission.sha256 || receiptBytes.includes("reviewed body")) {
    throw new Error("The committed receipt did not bind the released authority and exact replacement delivery.");
  }
  if (receipt_path) await receiptFile.saveAs(receipt_path);
  await button("Acknowledge result").click();
  await writer.getByText("Client Browser · Slot 1 · Confirmed sequence 1", { exact: true }).waitFor();
  const snapshot = await page.request.get(`${origin}/api/v1/views/${view}/snapshot`, { headers: { authorization } });
  const result = await snapshot.json();
  if (!snapshot.ok() || result.published_commit !== cut || result.rows.length !== 1 ||
      result.rows[0].values[1].value !== request.mutations[0].row[1].value || writes !== 1 || ordinary !== 0) {
    throw new Error("The released workspace did not publish one exact reviewed result");
  }
  if (!hasReviewInspection) {
    if (await page.getByText("Review outcomes", { exact: true }).count()) {
      throw new Error("An older gateway displayed unsupported delivery inspection");
    }
    page.off("request", observe);
    return "Reviewed files replayed on the previous daemon with the unsupported outcome control hidden";
  }
  const browser = page.context().browser();
  if (!browser) throw new Error("A fresh browser context is required to verify independent recovery");
  const observerContext = await browser.newContext({ viewport: { width: 390, height: 844 } });
  try {
    const observer = await observerContext.newPage();
    let observerWrites = 0;
    observer.on("request", (exchange) => {
      if (exchange.method() === "POST" && /\/api\/v1\/clients(?:\/|$)/.test(new URL(exchange.url()).pathname)) observerWrites++;
    });
    await observer.goto(origin);
    await observer.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
    await observer.getByRole("button", { name: "Connect", exact: true }).click();
    await observer.getByRole("button", { name: "Open workspace", exact: true }).click();
    await observer.getByText("Review outcomes", { exact: true }).click();
    const selector = observer.getByLabel("Review number");
    const inspect = observer.getByRole("button", { name: "Inspect outcome", exact: true });
    await selector.selectOption("1");
    await inspect.click();
    await observer.getByText(`Replacement committed at ${cut}. Receipt acknowledged.`, { exact: true }).waitFor();
    await observer.getByText(delivery.sent.submission.submission_id, { exact: true }).waitFor();
    await selector.selectOption("2");
    await observer.getByText(other, { exact: true }).waitFor();
    await inspect.click();
    await observer.getByText("Awaiting a replacement submission.", { exact: true }).waitFor();
    if (await observer.getByText(delivery.sent.submission.submission_id, { exact: true }).isVisible() || observerWrites ||
        await observer.evaluate(() => Object.keys(localStorage).some((key) => key.startsWith("rowvane.delivery.v1:")))) {
      throw new Error("The independent observer showed the wrong receipt or enrolled a writer");
    }
    const overflow = await observer.evaluate(() => {
      const width = document.documentElement.clientWidth;
      if (document.documentElement.scrollWidth <= width) return null;
      return Array.from(document.querySelectorAll("main *")).filter((node) =>
        node.getBoundingClientRect().right > width && !node.closest(".table-scroll"))
        .slice(0, 8).map((node) => node.id || node.className || node.tagName);
    });
    if (overflow) {
      throw new Error(`Review outcomes overflow the narrow browser viewport at ${overflow.join(", ")}`);
    }
  } finally {
    await observerContext.close();
  }
  page.off("request", observe);
  return "Canceled an ordinary check on review selection, recovered one reviewed acceptance loss, and distinguished equal-digest reviews";
}
