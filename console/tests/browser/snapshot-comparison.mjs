async (page) => {
  const origin = new URL(page.url());
  if (origin.hostname !== "127.0.0.1") throw new Error("Use the disposable comparison workspace.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const compare = button("Compare with current");
  const isOpen = (reply) => reply.request().method() === "POST" && reply.url().endsWith("/snapshot-handles");
  const isRelease = (reply) => reply.request().method() === "DELETE" && reply.url().includes("/snapshot-handles/");
  const table = "fff5233e-5890-49fe-8ac2-7ba5c22a0091";
  const producer = "5130522f-5374-4c38-b15d-6ded5fa07a79";
  const header = page.getByRole("heading", { name: "Result changes", exact: true });
  const panel = header.locator("..");
  await page.setViewportSize({ width: 390, height: 844 });
  await button("Workspace").click();
  await page.getByLabel("Materialized view").selectOption({ label: "Comparison labels" });
  const initial = page.waitForResponse(isOpen);
  await button("Open paged snapshot").press("Enter");
  const pinReply = await initial;
  const pin = await pinReply.json();
  if (!pin.next_cursor) throw new Error("The fixture needs a second pinned page.");
  await compare.waitFor();
  const authorization = await pinReply.request().headerValue("authorization");
  if (!authorization?.startsWith("Bearer ")) throw new Error("The local request was unauthenticated.");
  const headers = { Authorization: authorization, "X-RowVane-API-Major": "1" };
  const post = async (route, data) => {
    const response = await page.request.post(new URL(`/api/v1/${route}`, origin).href, { headers, data });
    if (!response.ok()) throw new Error(`Fixture ${route} failed with ${response.status()}.`);
    return response.json();
  };
  await post("producers", { producer_id: producer, definition: { label: "Comparison fixture" } });
  const key = (value) => ({ type: "int64", value });
  const correction = await post("transactions", { producer_id: producer, sequence: "1", expected_commit: null, mutations: [
    { op: "upsert", table_id: table, row: [key("2"), { type: "text", value: "added" }] },
    { op: "delete", table_id: table, key: key("3") },
  ] });

  const later = page.waitForResponse(isOpen);
  const released = page.waitForResponse(isRelease);
  await compare.press("Enter");
  const candidate = await (await later).json();
  const removal = await released;
  if (!removal.ok() || !removal.url().endsWith(candidate.handle) || candidate.handle === pin.handle)
    throw new Error("The comparison did not release only its temporary lease.");
  await header.waitFor();
  if (!await panel.evaluate((element) => element.scrollWidth <= element.clientWidth + 1))
    throw new Error("The comparison panel overflows a 390px viewport.");
  await panel.getByText(`Pinned commit ${pin.published_commit} · Current commit ${correction.commit_id} · Generation 1`, { exact: true }).waitFor();
  const changed = await panel.locator("tbody tr").evaluateAll((rows) => rows.map((row) => [...row.cells].map((cell) => cell.textContent)));
  if (JSON.stringify(changed) !== JSON.stringify([
    ['"added"', "Added", "0", "1"], ['"gone"', "Removed", "1", "0"], ['"kept"', "Multiplicity changed", "2", "1"],
  ])) throw new Error(`The displayed bag changes differ from the owned fixture. ${JSON.stringify(changed)}`);
  await page.getByText(`Pinned snapshot at commit ${pin.published_commit}, generation 1.`, { exact: true }).waitFor();
  const next = page.waitForResponse((reply) => reply.url().endsWith(`/pages/${pin.next_cursor}`));
  await button("Next page").click();
  if (!(await next).ok()) throw new Error("Comparison consumed the original page cursor.");

  await post("catalog/view-replacements", { operation_id: "f5add8af-102d-4222-be68-4c53020ef083", view_id: pin.view_id,
    expected_generation: "1", expected_commit: correction.published_commit,
    sql: 'SELECT label FROM "Comparison Items" WHERE id > 0',
  });
  await compare.press("Enter");
  await page.getByRole("alert").filter({ hasText: "The view generation or columns changed. Open a new snapshot to compare that result." }).waitFor();
  await header.waitFor({ state: "hidden" });
  await page.getByText(`Pinned snapshot at commit ${pin.published_commit}, generation 1.`, { exact: true }).waitFor();
  const renewed = page.waitForResponse(isOpen);
  await button("Open fresh snapshot").click();
  const latest = await (await renewed).json();
  const expired = await page.request.delete(new URL(`/api/v1/snapshot-handles/${latest.handle}`, origin).href, { headers });
  if (!expired.ok()) throw new Error("The owned pin could not be invalidated for the expiry fixture.");
  await compare.press("Enter");
  await page.getByText(`Last complete page at commit ${latest.published_commit}, generation 2.`, { exact: true }).waitFor();
  await header.waitFor({ state: "hidden" });

  const opened = page.waitForResponse(isOpen);
  await button("Open fresh snapshot").click();
  const beforeLeaving = await (await opened).json();
  await page.getByText(`Pinned snapshot at commit ${beforeLeaving.published_commit}, generation 2.`, { exact: true }).waitFor();
  let recordHandle;
  let sendReply;
  const created = new Promise((resolve) => { recordHandle = resolve; });
  const heldReply = new Promise((resolve) => { sendReply = resolve; });
  await page.route(`**/views/${latest.view_id}/snapshot-handles`, async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    recordHandle((await response.json()).handle);
    await heldReply;
    await route.fulfill({ response });
  }, { times: 1 });
  const streams = [];
  const observeStream = (request) => {
    if (request.url().includes("/snapshot-handles/") && request.url().endsWith("/export")) streams.push(request.url());
  };
  page.on("request", observeStream);
  await compare.press("Enter");
  const temporary = await created;
  const cleanup = page.waitForResponse((reply) => isRelease(reply) && reply.url().endsWith(temporary));
  await button("Overview").click();
  await page.getByRole("heading", { name: "Overview", exact: true }).waitFor();
  sendReply();
  if (!(await cleanup).ok() || streams.length !== 0) throw new Error("Navigation did not release the pending lease without exporting.");
  page.off("request", observeStream);
  return "Exact bag changes, preserved cursor, replaced and expired refusal, and navigation cleanup all passed.";
}
