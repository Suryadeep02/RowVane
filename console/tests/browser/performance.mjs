async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1") {
    throw new Error("Use an owned numeric-loopback Revenue lab.");
  }
  const workspace = page.getByRole("navigation", { name: "Workspace" });
  await workspace.getByRole("button", { name: "Workspace", exact: true }).press("Enter");
  await page.getByRole("heading", { name: "Materialized result" }).waitFor();
  await page.locator(".result").getByText("Commit 6 · Generation 1", { exact: true }).waitFor();
  const refresh = page.getByRole("button", { name: "Refresh", exact: true });
  await refresh.and(page.locator('[aria-disabled="false"]')).waitFor();
  const assetDigests = await page.evaluate(async () => {
    const entries = await Promise.all(["/", "/rowvane.js", "/rowvane.css"].map(async (path) => {
      const resource = await fetch(path, { cache: "no-store", credentials: "omit" });
      if (resource.status !== 200) throw new Error("Could not verify a served console asset");
      const hash = await crypto.subtle.digest("SHA-256", await resource.arrayBuffer());
      return [path, Array.from(new Uint8Array(hash), (byte) => byte.toString(16).padStart(2, "0")).join("")];
    }));
    return Object.fromEntries(entries);
  });

  const result = await page.evaluate(async () => {
    const warmup = 3;
    const trials = 21;
    const button = document.querySelector(".page-header button");
    if (!(button instanceof HTMLButtonElement)) throw new Error("Missing Refresh control");
    const expectedRows = JSON.stringify([
      ['"Business"', "20000", "2", "1", "1"], ['"Retail"', "21500", "3", "3", "1"],
    ]);
    function verifyCut() {
      const state = document.querySelector(".connection .state")?.textContent;
      const cut = document.querySelector(".result .result-meta")?.textContent?.trim();
      const rows = [...document.querySelectorAll(".result tbody tr")].map((row) => [...row.cells]
        .map((cell) => cell.textContent)).sort();
      if (state !== "Connected" || cut !== "Commit 6 · Generation 1" || JSON.stringify(rows) !== expectedRows)
        throw new Error("Refresh did not render a fresh, exact commit-6 result");
    }
    verifyCut();
    const paths = [
      "/api/v1/status",
      "/api/v1/catalog",
      "/api/v1/views/33333333-3333-4333-8333-333333333333/snapshot",
    ];
    const samples = [];
    for (let step = 0; step < warmup + trials; step++) {
      performance.clearResourceTimings();
      const start = performance.now();
      const ready = await new Promise((resolve, reject) => {
        const observer = new MutationObserver(() => {
          if (button.getAttribute("aria-disabled") !== "false") return;
          observer.disconnect();
          clearTimeout(timeout);
          resolve(performance.now());
        });
        const timeout = setTimeout(() => {
          observer.disconnect();
          reject(new Error("Refresh did not finish"));
        }, 5_000);
        observer.observe(button, { attributes: true, attributeFilter: ["aria-disabled"] });
        button.click();
      });
      const nextFrame = await new Promise((resolve) => requestAnimationFrame(() => resolve(performance.now())));
      const entries = performance.getEntriesByType("resource");
      const requests = paths.map((path) => {
        const matches = entries.filter((entry) => entry.startTime >= start && entry.name === location.origin + path);
        if (matches.length !== 1 || matches[0].responseStatus !== 200)
          throw new Error("Refresh did not receive one successful response for " + path);
        return matches[0];
      });
      verifyCut();
      if (step >= warmup) samples.push({
        status_codes: requests.map((request) => request.responseStatus),
        status_resource_ms: requests[0].duration,
        catalog_resource_ms: requests[1].duration,
        snapshot_resource_ms: requests[2].duration,
        click_to_dom_ready_ms: ready - start,
        snapshot_response_to_dom_ready_ms: ready - requests[2].responseEnd,
        click_to_next_animation_frame_ms: nextFrame - start,
      });
    }
    return { schema: 1, warmup, trials, rows: 2, width_css_px: window.innerWidth, samples };
  });
  return "ROWVANE_CONSOLE_BENCH " + JSON.stringify({
    ...result, browser: page.context().browser().version(), published_commit: "6", view_generation: "1",
    served_assets_sha256: assetDigests,
  });
}
