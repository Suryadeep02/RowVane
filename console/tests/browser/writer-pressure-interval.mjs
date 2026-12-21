async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const panel = page.locator("section.panel").filter({ has: page.getByRole("heading", { name: "Writer pressure", exact: true }) });
  const interval = panel.getByRole("region", { name: "Writer pressure interval" });
  const endpoint = origin + "/api/v1/admin/writer-pressure";
  await button("Overview").click();
  async function read() {
    const response = page.waitForResponse((reply) => reply.url() === endpoint && reply.ok());
    await panel.getByRole("button", { name: "Read writer pressure" }).click();
    const reply = await response;
    return { value: await reply.json(), authorization: await reply.request().headerValue("authorization") };
  }
  const baseline = await read();
  await interval.getByRole("button", { name: "Mark baseline" }).click();
  await button("Workspace").click();
  await panel.waitFor({ state: "hidden" });
  const post = async (path, data) => {
    const response = await page.request.post(origin + "/api/v1/" + path, { headers: { Authorization: baseline.authorization }, data });
    if (!response.ok()) throw new Error(`Fixture rejected ${path}: ${response.status()}`);
    return response.json();
  };
  const id = (n) => "c01d0000-fff1-4000-8000-" + String(n).padStart(12, "0");
  const table = id(1), column = id(2), producer = id(3);
  await post("catalog/tables", { table_id: table, definition: { name: "Burst", primary_key_column_id: column,
    columns: [{ column_id: column, name: "id", type: "int64", nullable: false }] } });
  await post("producers", { producer_id: producer, definition: { label: "Traffic interval fixture" } });
  const request = (sequence) => ({ producer_id: producer, sequence, expected_commit: null,
    mutations: [{ op: "insert", table_id: table, row: [{ type: "int64", value: sequence }] }] });
  await post("transactions", request("1"));
  await post("transactions", request("2"));
  await post("transactions", request("2"));
  await button("Overview").click();
  await interval.getByText(`Baseline at commit ${baseline.value.published_commit}. Read again after the workload.`, { exact: true }).waitFor();
  const after = await read();
  const metric = (name) => interval.locator("dl > div").filter({ has: page.getByText(name, { exact: true }) }).locator("dd");
  const expect = async (name, value) => { if (await metric(name).innerText() !== value) throw new Error(`Unexpected interval ${name}`); };
  await interval.getByText(`Measured between reads at commits ${baseline.value.published_commit} and ${after.value.published_commit}.`, { exact: true }).waitFor();
  await expect("New admissions", "3");
  await expect("Attempts started", "3");
  await expect("Waiting before / after", "0 / 0");
  await expect("Producer frames synchronized during interval", "2");
  await expect("Producer synchronizations during interval", "2");
  await interval.getByText("Interval wait distribution", { exact: true }).click();
  await interval.getByRole("region", { name: "Interval wait distribution" }).waitFor();
  await interval.getByRole("button", { name: "Replace baseline" }).click();
  await post("transactions", request("2"));
  const retry = await read();
  if (retry.value.published_commit !== after.value.published_commit) throw new Error("An exact retry advanced the commit.");
  await interval.getByText(`Measured between reads at commits ${after.value.published_commit} and ${retry.value.published_commit}.`, { exact: true }).waitFor();
  await expect("New admissions", "1");
  await expect("Producer synchronizations during interval", "0");
  await page.route(endpoint, (route) => route.fulfill({ contentType: "application/json", json: { ...after.value, published_commit: retry.value.published_commit } }), { times: 1 });
  await read();
  await panel.getByRole("alert").getByText(/continuous interval/).waitFor();
  if (await metric("New admissions").count()) throw new Error("Regressing counters left interval results visible.");
  await interval.getByRole("button", { name: "Clear baseline" }).click();
  await interval.waitFor({ state: "hidden" });
  return "Measured native producer admissions and synchronizations, an exact replay at the same commit, and refusal of regressing counters.";
}
