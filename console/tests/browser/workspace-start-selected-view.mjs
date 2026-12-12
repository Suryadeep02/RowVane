async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable revenue sample.");
  page.setDefaultTimeout(8000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const nav = page.getByRole("navigation", { name: "Workspace" });
  const status = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const auth = await (await status).request().headerValue("authorization");
  const register = async (view_id, name, sql) => {
    const reply = await page.request.post(origin + "/api/v1/catalog/views", {
      headers: { Authorization: auth }, data: { view_id, name, sql },
    });
    if (!reply.ok()) throw new Error("The disposable workspace did not register the fixture view.");
  };
  const changes = [];
  page.on("request", (request) => {
    if (request.method() === "POST") changes.push(new URL(request.url()).pathname);
  });

  const unrelated = "0181df15-23ef-402e-8f9b-606627d07201";
  const sample = "33333333-3333-4333-8333-333333333333";
  const sql = "SELECT c.segment, SUM(o.amount_minor) AS total_minor,\n" +
    "       COUNT(*) AS order_count, COUNT(o.amount_minor) AS priced_count\n" +
    "FROM orders AS o\nJOIN customers AS c ON o.customer_id = c.id\nGROUP BY c.segment";
  await register(unrelated, "Order IDs", "SELECT id FROM orders");
  await button("Refresh").click();
  await button("Open the revenue query").press("Enter");
  await page.waitForFunction(() => document.activeElement?.id === "workspace-revenue-query");
  await page.locator(".registered-sql").getByText("Registered SQL", { exact: true }).press("Enter");
  await page.getByText("SELECT id FROM orders", { exact: true }).waitFor();

  await register(sample, "revenue", sql);
  await nav.getByRole("button", { name: "Overview", exact: true }).press("Enter");
  await button("Refresh").click();
  await button("Open the sample report").press("Enter");
  await page.waitForFunction((view) => document.querySelector("#view")?.value === view, sample);
  const registered = page.locator(".registered-sql");
  const definition = registered.getByText(/GROUP BY c.segment/);
  if (await definition.isVisible()) throw new Error("Registered SQL crowded the result before it was requested.");
  await registered.getByText("Registered SQL", { exact: true }).press("Enter");
  await definition.waitFor();
  await page.locator(".result").getByText("No rows.", { exact: true }).waitFor();
  if (changes.length) throw new Error("Navigating to the sample submitted a POST request.");
  return "Guide offered the canonical query and selected the real sample from two saved views.";
}
