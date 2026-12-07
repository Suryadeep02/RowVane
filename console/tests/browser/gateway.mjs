async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback gateway.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const writer = page.getByRole("region", { name: "Browser writer" });
  const clientSummary = (sequence) => writer.getByText(`Client Browser · Slot 1 · Confirmed sequence ${sequence}`, { exact: true });
  await button("Enable writes in this tab").click();
  await clientSummary(0).waitFor();
  const authorized = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const authorization = await (await authorized).headerValue("authorization");
  const capability = authorization.slice("Bearer ".length);
  async function reconnect(tab = page) {
    await tab.getByLabel("Session capability").fill(capability);
    await tab.getByRole("button", { name: "Connect", exact: true }).press("Enter");
    await tab.getByRole("button", { name: "Open workspace", exact: true }).press("Enter");
  }
  await button("Use revenue query").click();
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 3", { exact: true }).waitFor();
  await button("Register view").click();
  await page.locator(".result").getByText("Commit 4 · Generation 1", { exact: true }).waitFor();

  const submissions = "**/api/v1/clients/1/submissions";
  let admitted;
  const durable = new Promise((resolve) => { admitted = resolve; });
  let resume;
  const holdReply = new Promise((resolve) => { resume = resolve; });
  await page.route(submissions, async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    admitted(await response.json());
    await holdReply;
    await route.abort().catch(() => {});
  }, { times: 1 });
  await page.getByLabel("Revenue sample batch").selectOption("0");
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  try {
    if ((await durable).state !== "accepted") throw new Error("Gateway did not persist the sample batch.");
    await writer.getByRole("button", { name: "Stop waiting", exact: true }).click();
    await writer.getByText("The outcome of submission 1 is unknown.", { exact: true }).waitFor();
  } finally {
    resume();
  }
  const ephemeral = await page.evaluate(() => Object.entries(localStorage).filter(([key]) => key.startsWith("rowvane.delivery.v1:")));
  if (ephemeral.length !== 1 || !JSON.parse(ephemeral[0][1]).pending || /mutations|bearer_token/.test(ephemeral[0][1]) ||
      ephemeral[0][1].includes(capability)) throw new Error("Unexpected browser delivery metadata.");

  await page.reload({ waitUntil: "domcontentloaded" });
  await reconnect();
  await writer.getByText("Submission 1 committed at 5.", { exact: true }).waitFor();
  await button("Acknowledge result").click();
  await clientSummary(1).waitFor();
  await page.locator(".result").getByText("Commit 5 · Generation 1", { exact: true }).waitFor();

  const secondTab = await page.context().newPage();
  try {
    await secondTab.goto(origin);
    await reconnect(secondTab);
    await secondTab.getByRole("alert").getByText(/Another tab holds this writer/).waitFor();
  } finally {
    await secondTab.close();
  }

  let delayedBody;
  await page.route(submissions, async (route) => {
    delayedBody = route.request().postDataJSON();
    await route.abort();
  }, { times: 1 });
  await page.getByLabel("Revenue sample batch").selectOption("1");
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  await writer.getByText("The outcome of submission 2 is unknown.", { exact: true }).waitFor();
  await button("Check outcome").click();
  await writer.getByText(/The gateway had no record of submission 2/).waitFor();
  await button("Resolve or fence submission").click();
  await writer.getByText("Submission 2 was fenced before acceptance.", { exact: true }).waitFor();
  const late = await page.request.post(origin + "/api/v1/clients/1/submissions", { headers: { authorization }, data: delayedBody });
  if (!late.ok() || (await late.json()).state !== "not_accepted_fenced") throw new Error("Delayed submission escaped its fence.");
  await page.locator(".result").getByText("Commit 5 · Generation 1", { exact: true }).waitFor();
  await page.getByRole("heading", { name: "Batch preview", exact: true }).waitFor();

  const countView = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4d1";
  const build = await page.request.post(origin + "/api/v1/catalog/view-builds", { headers: { authorization }, data: {
    view_id: countView, operation_id: "2d933afa-55d6-4ed0-a1ee-d5d3364dd4d2", name: "Current order count",
    sql: "SELECT COUNT(*) AS n FROM orders", expected_commit: "5",
  } });
  if (!build.ok()) throw new Error("Second result could not be registered.");
  await page.getByLabel("Materialized view").selectOption(countView);
  const result = page.locator(".result");
  await result.getByText("Commit 6 · Generation 1", { exact: true }).waitFor();
  await button("Use current commit 6").click();
  await page.route(origin + "/api/v1/status", (route) => route.abort(), { times: 1 });
  await button("Submit batch").click();
  await writer.getByRole("alert").getByText("The local engine is unavailable.", { exact: true }).waitFor();
  await button("Check writer").click();
  await button("Submit batch").waitFor();
  let caughtSnapshot;
  const firstRead = new Promise((resolve) => { caughtSnapshot = resolve; });
  let releaseSnapshot;
  const pinned = new Promise((resolve) => { releaseSnapshot = resolve; });
  await page.route((url) => url.pathname === `/api/v1/views/${countView}/snapshot`, async (route) => {
    const response = await route.fetch();
    caughtSnapshot(await response.json());
    await pinned;
    await route.fulfill({ response });
  }, { times: 1 });
  await button("Refresh").click();
  try {
    if ((await firstRead).published_commit !== "6") throw new Error("Expected an older captured snapshot.");
    await button("Submit batch").click();
    await writer.getByText("Submission 3 committed at 7.", { exact: true }).waitFor();
  } finally {
    releaseSnapshot();
  }
  await result.getByText("Commit 7 · Generation 1", { exact: true }).waitFor();
  if (await page.getByLabel("Materialized view").inputValue() !== countView) throw new Error("Receipt refresh lost the selected view.");
  await button("Acknowledge result").click();
  await clientSummary(3).waitFor();

  await page.evaluate(() => {
    for (const key of Object.keys(localStorage)) if (key.startsWith("rowvane.delivery.v1:")) localStorage.removeItem(key);
  });
  await page.reload({ waitUntil: "domcontentloaded" });
  await reconnect();
  await page.getByLabel("Saved gateway client").waitFor();
  await button("Connect gateway client").click();
  await clientSummary(3).waitFor();
  await writer.getByText(/This browser lost its submission history/).waitFor();
  if (await button("Enable writes in this tab").count()) throw new Error("Missing metadata allowed a new client to bypass recovery.");

  let registrations = 0;
  const observed = (request) => {
    if (request.method() === "POST" && request.url() === origin + "/api/v1/clients") registrations++;
  };
  page.on("request", observed);
  try {
    for (let reload = 0; reload < 100; reload++) {
      await page.reload({ waitUntil: "domcontentloaded" });
      await reconnect();
      await clientSummary(3).waitFor();
    }
  } finally {
    page.off("request", observed);
  }
  const inventory = await page.request.get(origin + "/api/v1/clients", { headers: { authorization } });
  if (!inventory.ok() || (await inventory.json()).clients.length !== 1 || registrations) {
    throw new Error("Repeated reloads grew the gateway client inventory.");
  }
  return "Stopped waiting after acceptance, recovered a receipt, fenced a late request, and reused one client across 100 reloads";
}
