async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an isolated loopback workspace.");
  page.setDefaultTimeout(8000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const totals = page.getByText(/Retail totals.*cents at commit/);
  const nav = (name) => page.getByRole("navigation", { name: "Workspace" }).getByRole("button", { name, exact: true });
  const pendingStatus = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const statusReply = await pendingStatus;
  const status = await statusReply.json();
  const changes = [];
  page.on("request", (request) => {
    const path = new URL(request.url()).pathname;
    if (request.method() === "POST" && /^\/api\/v1\/(catalog\/|clients|producers|transactions|source-batches)/.test(path)) {
      changes.push(path);
    }
  });

  const open = async (name, target) => {
    const before = changes.length;
    await button(name).press("Enter");
    await page.waitForFunction((selector) => document.activeElement?.matches(selector), target);
    if (changes.length !== before) throw new Error("A guide action wrote to the workspace.");
    if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
      throw new Error("The guide destination overflows the narrow viewport.");
    }
  };

  if (status.lifecycle === "reconciliation_required") {
    await open("Review recovery status", "#content");
    await page.getByRole("heading", { name: "Restored workspace", exact: true }).waitFor();
    await page.getByText("Writes and queued delivery are paused for reconciliation.", { exact: true }).waitFor();
    if (changes.length) throw new Error("The recovery guide sent writes before release.");
    return "Guarded workspace guided safely to recovery status.";
  }

  if (status.published_commit === "0") {
    const overview = page.getByRole("heading", { name: "Overview", exact: true });
    await overview.waitFor();
    if (await page.getByRole("heading", { name: "Revenue sample", exact: true }).count()) {
      throw new Error("A real empty workspace offered the revenue sample.");
    }
    await open("Create your first table", "#workspace-table-create summary");
    await page.getByLabel("Table name", { exact: true }).waitFor();
    const catalog = await page.request.post(origin + "/api/v1/catalog/tables", {
      headers: { Authorization: await statusReply.request().headerValue("authorization") },
      data: { table_id: "a8056d82-6a37-42bb-becd-000000000001", definition: {
        name: "inventory", primary_key_column_id: "a8056d82-6a37-42bb-becd-000000000002", columns: [
          { column_id: "a8056d82-6a37-42bb-becd-000000000002", name: "sku", type: "text", nullable: false },
        ],
      } },
    });
    if (!catalog.ok()) throw new Error("Could not create the disposable table for the draft guide.");
    await nav("Overview").press("Enter");
    await button("Refresh").press("Enter");
    await open("Draft your first report", "#query-draft");
    if (changes.length) throw new Error("An onboarding action wrote to the workspace.");
    return "Empty and populated real workspaces reached their respective controls.";
  }

  await open("Open the revenue query", "#workspace-revenue-query");
  await button("Use revenue query").press("Enter");
  await button("Validate SQL").press("Enter");
  await page.getByText("Bound plan at commit 2", { exact: true }).waitFor();
  await button("Enable writes in this tab").press("Enter");
  await page.locator(".writer-panel").getByText("Confirmed sequence 0.", { exact: true }).waitFor();
  await button("Register view").press("Enter");
  await page.locator(".result").getByText("Commit 4 · Generation 1", { exact: true }).waitFor();
  await nav("Overview").press("Enter");
  await open("Open the sample batches", "#sample-step");
  await button("Preview sample batch").press("Enter");
  await button("Submit batch").press("Enter");
  await page.locator(".result").getByText("Commit 5 · Generation 1", { exact: true }).waitFor();
  await nav("Overview").press("Enter");
  await totals.filter({ hasText: "20,000 cents at commit 5" }).waitFor();
  await open("Review the sample correction", "#sample-step");
  await page.getByLabel("Revenue sample batch").selectOption("1");
  await button("Preview sample batch").press("Enter");
  await button("Submit batch").press("Enter");
  await page.locator(".result").getByText("Commit 6 · Generation 1", { exact: true }).waitFor();
  await nav("Overview").press("Enter");
  await totals.filter({ hasText: "21,500 cents at commit 6" }).waitFor();
  await open("Open the corrected report", "#view");
  return "Keyboard walkthrough checked the loaded and corrected sample at commits 5 and 6.";
}
