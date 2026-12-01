async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an owned recovery lab.");
  await page.locator(".result").getByText("Commit 6 · Generation 1", { exact: true }).waitFor();
  await page.route(origin + "/api/v1/status", async (route) => {
    const authorization = await route.request().headerValue("authorization");
    if (!authorization) throw new Error("The owned fixture did not authenticate");
    const response = await page.request.post(origin + "/api/v1/transactions", {
      headers: { Authorization: authorization, "X-RowVane-API-Major": "1" },
      data: { producer_id: "260e7ee4-bd42-4a8f-bd95-60690adda150", sequence: "3", expected_commit: "6", mutations: [] },
    });
    if (response.status() !== 200 || (await response.json()).published_commit !== "7") throw new Error("Fixture write failed");
    await route.continue();
  }, { times: 1 });
  return "Scheduled a real owned commit to change the cut during the next refresh";
}
