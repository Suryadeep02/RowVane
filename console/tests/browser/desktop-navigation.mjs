async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1") throw new Error("Use a disposable local workspace.");
  page.setDefaultTimeout(8000);
  await page.setViewportSize({ width: 1440, height: 900 });
  const origin = new URL(page.url()).origin;
  const writes = [];
  const external = [];
  page.on("request", (request) => {
    if (new URL(request.url()).origin !== origin) external.push(request.url());
    if (request.method() !== "GET") writes.push(request.method());
  });
  const navigation = page.getByRole("navigation", { name: "Workspace", exact: true });
  const nav = (name) => navigation.getByRole("button", { name, exact: true });
  const jumps = page.getByRole("navigation", { name: "On this page", exact: true });
  await navigation.getByRole("group", { name: "Data workspace", exact: true }).waitFor();
  await navigation.getByRole("group", { name: "Operations", exact: true }).waitFor();
  await page.getByRole("heading", { name: "Your workspace", exact: true }).waitFor();
  const checkWidth = async () => {
    if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
      throw new Error("The console has horizontal page overflow.");
    }
  };
  const checkPageTitle = () => page.waitForFunction(() => {
    const title = document.getElementById("page-title").getBoundingClientRect();
    const header = document.querySelector(".bar").getBoundingClientRect();
    return title.top >= Math.max(0, header.bottom) && title.bottom <= window.innerHeight;
  });
  const open = async (name) => {
    await nav(name).press("Enter");
    await page.getByRole("heading", { name, exact: true, level: 1 }).waitFor();
    if (await nav(name).getAttribute("aria-current") !== "page") throw new Error("The active page is not indicated.");
    await page.waitForFunction(() => document.activeElement?.id === "content");
    await checkPageTitle();
    await checkWidth();
  };
  const jump = async (name, id) => {
    await jumps.getByRole("link", { name, exact: true }).press("Enter");
    await page.waitForFunction((target) => document.activeElement?.id === target, id);
    if (!(await page.locator("#" + id).isVisible())) throw new Error("Section link did not reach its target.");
    await checkWidth();
  };
  await checkWidth();
  await open("Workspace");
  await jump("Source tables", "workspace-tables");
  await jumps.getByRole("link", { name: "CSV import", exact: true }).press("Enter");
  await page.waitForFunction(() => document.activeElement?.matches("#workspace-csv-review summary"));
  if (await page.locator("#workspace-csv-review").getAttribute("open") === null) throw new Error("The import review did not open.");
  await jump("Build and write", "workspace-actions");
  await jumps.getByRole("link", { name: "Create table", exact: true }).press("Enter");
  await page.waitForFunction(() => document.activeElement?.matches("#workspace-table-create summary"));
  if (await page.locator("#workspace-table-create").getAttribute("open") === null) throw new Error("The table form did not open.");
  await jump("Query editor", "workspace-query-editor");
  await jump("Batch composer", "workspace-batch-composer");
  await nav("Workspace").press("Enter");
  await page.waitForFunction(() => document.activeElement?.id === "content");
  await checkPageTitle();
  await open("Sources");
  await page.getByRole("button", { name: "Find a connection guide", exact: true }).press("Enter");
  await page.getByRole("heading", { name: "Help", exact: true, level: 1 }).waitFor();
  await page.getByRole("button", { name: "Hosted PostgreSQL", exact: true }).press("Enter");
  const answer = page.getByRole("heading", { name: "Can I read from a hosted PostgreSQL database?", exact: true });
  await answer.waitFor();
  await page.waitForFunction(() => document.activeElement?.id === "help-answer-title");
  await open("Trace");
  await open("Recovery lab");
  await open("Evidence");
  await jump("Report rehearsal", "evidence-rehearsal");
  await jumps.getByRole("link", { name: "PostgreSQL audit", exact: true }).press("Enter");
  await page.waitForFunction(() => document.activeElement?.matches("#postgres-audit summary"));
  if (await page.locator("#postgres-audit").getAttribute("open") === null) throw new Error("The audit review did not open.");
  await jump("Capacity", "evidence-capacity");
  await open("Help");
  await page.getByRole("heading", { name: "Ask RowVane", exact: true }).waitFor();
  await page.setViewportSize({ width: 320, height: 780 });
  for (const name of ["Overview", "Workspace", "Sources", "Trace", "Recovery lab", "Evidence", "Help"]) {
    await open(name);
  }
  await open("Overview");
  await page.getByRole("heading", { name: "Engine health", exact: true }).waitFor();
  await page.route(origin + "/api/v1/status", async (route) => {
    const reply = await route.fetch();
    const status = await reply.json();
    status.capabilities = status.capabilities.filter((capability) =>
      !["workspace_capacity", "checkpoint_profile", "writer_pressure"].includes(capability));
    await route.fulfill({ response: reply, json: status });
  }, { times: 1 });
  await page.getByRole("button", { name: "Refresh", exact: true }).press("Enter");
  await page.getByRole("heading", { name: "Engine health", exact: true }).waitFor({ state: "hidden" });
  if (writes.length || external.length) throw new Error("Navigation wrote data or contacted an external service.");
  return "All seven pages, grouped navigation and section links worked with keyboard focus at desktop and narrow widths.";
}
