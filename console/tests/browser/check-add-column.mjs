async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole("button", { name: "Open workspace", exact: true }).click();
  const editor = page.locator("details").filter({ has: page.getByText("Add a column", { exact: true }) });
  await editor.locator("summary").click();
  const button = (name) => editor.getByRole("button", { name, exact: true });
  const check = button("Check column addition");
  const apply = button("Add column to table");
  const checked = editor.getByRole("status").getByText(/Checked at commit/);
  const route = origin + "/api/v1/catalog/migrations";
  const checkedRoute = route + "/check";
  const table = await editor.getByLabel("Target table").selectOption({ label: "items" });
  await editor.getByLabel("Column name").fill("canceled_note");
  await editor.getByLabel("Column type").selectOption("text");
  await editor.getByLabel("Allow NULL").uncheck();
  await editor.getByLabel("Default value").fill("existing item");

  let writes = 0;
  const observe = (request) => {
    if (request.method() === "POST" && request.url() === route) writes++;
  };
  page.on("request", observe);
  let receive;
  const staged = new Promise((resolve) => { receive = resolve; });
  let release;
  const hold = new Promise((resolve) => { release = resolve; });
  await page.route(checkedRoute, async (intercepted) => {
    const response = await intercepted.fetch({ maxRedirects: 0 });
    receive(await response.json());
    await hold;
    await intercepted.fulfill({ response }).catch(() => {});
  }, { times: 1 });
  const authRequest = page.waitForRequest((request) => request.url() === checkedRoute);
  await check.click();
  const authorization = await (await authRequest).headerValue("authorization");
  try {
    if ((await staged).state !== "would_commit") throw new Error("The held request did not reach a successful check.");
    await editor.getByLabel("Column name").fill("review_note");
  } finally {
    release();
  }
  await checked.waitFor({ state: "hidden" });

  const preview = async (version = 2) => {
    const response = page.waitForResponse((reply) => reply.url() === checkedRoute && reply.ok());
    await check.click();
    const checkedResponse = await response;
    const result = await checkedResponse.json();
    await editor.getByRole("status").getByText(`Checked at commit ${result.published_commit}. Schema version ${version}.`, { exact: true }).waitFor();
    return { result, request: checkedResponse.request().postDataJSON().request };
  };
  const first = await preview();
  await editor.getByText("Rows in target at checked cut: 1.", { exact: true }).waitFor();
  await editor.getByRole("list", { name: "Dependent reports" }).getByText("Items (generation 1)", { exact: true }).waitFor();
  const statusResponse = await page.request.get(origin + "/api/v1/status", { headers: { authorization } });
  const status = await statusResponse.json();
  if (status.published_commit !== first.result.published_commit || writes || !(await apply.isDisabled())) {
    throw new Error("A read-only check changed the workspace or enabled writes.");
  }

  await page.getByRole("button", { name: "Enable writes in this tab", exact: true }).click();
  await page.getByText("Confirmed sequence", { exact: false }).waitFor();
  await editor.getByText("The published cut changed. Check the column addition again.", { exact: true }).waitFor();
  if (!(await apply.isDisabled())) throw new Error("The stale preview still authorized a write.");
  const current = await preview();
  if (BigInt(current.result.published_commit) <= BigInt(first.result.published_commit) ||
      current.request.column.name !== "review_note" || current.request.default.value !== "existing item") {
    throw new Error("The recheck did not use the current cut and edited draft.");
  }
  const write = page.waitForResponse((reply) => reply.url() === route && reply.ok());
  await apply.click();
  const committedReply = await write;
  const committed = await committedReply.json();
  if (JSON.stringify(committedReply.request().postDataJSON()) !== JSON.stringify(current.request) ||
      committed.receipt.operation_id !== current.result.operation_id || committed.receipt.schema_version !== "2") {
    throw new Error("The applied request differs from the one that was checked.");
  }
  await editor.getByText(`Column added at commit ${committed.commit_id}. Schema version 2.`, { exact: true }).waitFor();
  const { instance_id, run_id, published_commit } = committed;
  const rowsReply = await page.request.post(origin + `/api/v1/tables/${table[0]}/inspect`, {
    headers: { authorization }, data: { expected: { instance_id, run_id, published_commit }, query: { kind: "preview" } },
  });
  const rows = await rowsReply.json();
  if (writes !== 1 || rows.rows?.[0]?.[2]?.value !== "existing item") throw new Error("The checked default did not apply once.");
  if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) throw new Error("The narrow column editor overflowed.");

  await editor.getByLabel("Column name").fill("never_sent");
  await editor.getByLabel("Allow NULL").check();
  await preview(3);
  let reachedCatalog;
  const heldCatalog = new Promise((resolve) => { reachedCatalog = resolve; });
  let releaseCatalog;
  const waitForDisconnect = new Promise((resolve) => { releaseCatalog = resolve; });
  await page.route(origin + "/api/v1/catalog", async (intercepted) => {
    const response = await intercepted.fetch({ maxRedirects: 0 });
    reachedCatalog(response.ok());
    await waitForDisconnect;
    await intercepted.fulfill({ response }).catch(() => {});
  }, { times: 1 });
  await apply.click();
  const disconnect = () => page.getByRole("button", { name: "Disconnect", exact: true }).click();
  try {
    if (!await heldCatalog) throw new Error("The apply did not reach the authenticated catalog read.");
    await disconnect();
    await page.getByRole("heading", { name: "Connect to your local engine" }).waitFor();
  } finally {
    releaseCatalog();
  }
  try {
    await page.waitForRequest((request) => request.url() === route, { timeout: 1_500 });
    throw new Error("A disconnected writer still submitted the checked column.");
  } catch (error) {
    if (error.name !== "TimeoutError") throw error;
  }
  const afterDisconnect = await page.request.get(origin + "/api/v1/status", { headers: { authorization } });
  if (writes !== 1 || (await afterDisconnect.json()).published_commit !== committed.published_commit) {
    throw new Error("Disconnecting an unsent migration changed the workspace.");
  }
  const reconnect = async () => {
    await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
    await page.getByRole("button", { name: "Connect", exact: true }).click();
    await page.getByRole("button", { name: "Open workspace", exact: true }).click();
    await page.getByText("Confirmed sequence", { exact: false }).waitFor();
  };
  await reconnect();
  const retry = button("Retry exact column addition");
  if (await retry.count()) throw new Error("An unsent column kept a pending retry.");

  await editor.locator("summary").click();
  await editor.getByLabel("Target table").selectOption({ label: "items" });
  await editor.getByLabel("Column name").fill("lost_reply");
  await editor.getByLabel("Allow NULL").check();
  const checkedBeforeLoss = await preview(3);
  let delivered;
  const accepted = new Promise((resolve) => { delivered = resolve; });
  let releaseWrite;
  const heldWrite = new Promise((resolve) => { releaseWrite = resolve; });
  await page.route(route, async (intercepted) => {
    const response = await intercepted.fetch({ maxRedirects: 0 });
    delivered({ body: intercepted.request().postData(), reply: await response.json() });
    await heldWrite;
    await intercepted.fulfill({ response }).catch(() => {});
  }, { times: 1 });
  await apply.click();
  const lost = await accepted;
  try {
    if (lost.reply.receipt?.operation_id !== checkedBeforeLoss.result.operation_id) {
      throw new Error("The held write did not commit the checked request.");
    }
    await disconnect();
  } finally {
    releaseWrite();
  }
  await reconnect();
  const replayed = page.waitForResponse((reply) => reply.url() === route && reply.ok());
  await retry.click();
  const replayedReply = await replayed;
  const replay = await replayedReply.json();
  if (replayedReply.request().postData() !== lost.body || !replay.replayed_receipt ||
      replay.commit_id !== lost.reply.commit_id || replay.published_commit !== lost.reply.published_commit || writes !== 3) {
    throw new Error("The retry did not recover the exact committed request without advancing the cut.");
  }
  await retry.waitFor({ state: "hidden" });
  page.off("request", observe);
  return "Verified the checked default, stale previews, cancellation before send, and exact receipt recovery after disconnect at 390px";
}
