async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  const open = page.getByRole("button", { name: "Open workspace", exact: true });
  await open.click();
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Enable writes in this tab").click();
  await page.getByText("Confirmed sequence", { exact: false }).waitFor();

  const composer = page.locator(".panel").filter({ has: page.getByRole("heading", { name: "Batch composer" }) });
  const field = (name) => composer.getByLabel(name, { exact: false });
  const check = () => button("Check batch").click();
  const add = async (id, note) => {
    await field("id int64").fill(id);
    await field("note text").fill(note);
    await button("Add operation to preview").click();
  };
  let inspections = 0;
  let writes = 0;
  const observe = (request) => {
    if (request.method() !== "POST") return;
    const path = new URL(request.url()).pathname;
    if (path === "/api/v1/transactions") writes++;
    if (path === "/api/v1/transactions/check") inspections++;
  };
  page.on("request", observe);

  await add("17", "duplicate private input");
  const authenticated = page.waitForRequest((request) => request.url() === origin + "/api/v1/transactions/check");
  await check();
  const authorization = await (await authenticated).headerValue("authorization");
  await composer.getByRole("alert").getByText(/insert repeats a primary key/).waitFor();
  if (writes) throw new Error("The duplicate preview sent a write.");
  await button("Clear preview").click();

  let observed;
  const staged = new Promise((resolve) => { observed = resolve; });
  let release;
  const hold = new Promise((resolve) => { release = resolve; });
  await page.route("**/api/v1/transactions/check", async (route) => {
    const reply = await route.fetch({ maxRedirects: 0 });
    observed(await reply.json());
    await hold;
    await route.fulfill({ response: reply }).catch(() => {});
  }, { times: 1 });
  await add("9007199254740993", "ignored canceled check");
  await check();
  try {
    const reply = await staged;
    if (reply.state !== "would_commit") throw new Error("The canceled fixture did not reach a valid check.");
    await button("Clear preview").click();
  } finally {
    release();
  }
  if (await composer.getByText(/Check passed at commit/).isVisible()) throw new Error("The canceled batch showed a stale check.");

  await add("9007199254740993", "first proposed note");
  await add("9007199254740995", "second proposed note");
  const checkedReply = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/transactions/check");
  await check();
  const checked = await (await checkedReply).json();
  await composer.getByRole("status").getByText(/2 operations would change 2 keys/).waitFor();
  const current = await page.request.get(origin + "/api/v1/status", { headers: { authorization } });
  const status = await current.json();
  if (status.published_commit !== checked.published_commit || writes || inspections !== 3) {
    throw new Error("Checking changed the cut or submitted a batch.");
  }

  await button("Submit batch").click();
  const commit = (BigInt(checked.published_commit) + 1n).toString();
  await page.getByText(`Last confirmed write committed at ${commit} and changed 2 source keys.`, { exact: true }).waitFor();
  await composer.getByRole("heading", { name: "Batch preview" }).waitFor({ state: "hidden" });
  if (writes !== 1) throw new Error("The browser did not submit exactly once.");
  page.off("request", observe);
  return "Refused a duplicate, discarded a canceled check, and matched two checked key changes to one actual commit";
}
