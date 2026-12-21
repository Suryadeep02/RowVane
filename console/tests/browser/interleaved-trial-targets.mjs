async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an isolated loopback workspace.");
  await page.setViewportSize({ width: 390, height: 844 });
  await page.setDefaultTimeout(8_000);
  await page.getByRole("navigation", { name: "Workspace" }).getByRole("button", { name: "Evidence", exact: true }).press("Enter");
  const panel = page.getByRole("heading", { name: "Interleaved trial series", exact: true }).locator("..");
  const picker = panel.getByLabel("Open series.json and trial reports", { exact: true });

  function trial(grouped, accepted, refused, p99) {
    const afterRefusal = refused ? 2 : 0;
    const offered = accepted + refused;
    const checkpoint = 10 + Math.min(2, accepted);
    const final = 11 + accepted;
    const suffix = final - checkpoint;
    const pairs = grouped ? Math.floor(accepted / 2) : 0;
    return {
      format: "rowvane-capacity-rehearsal-v3",
      platform: { system: "Darwin", architecture: "arm64" },
      profile: { rows: 1_000, writers: 2, batches_per_writer: 4, changes_per_batch: 16, group_commit: grouped, arrivals_per_second: 20 },
      traffic: { scheduled: 8, offered, accepted, refused, unattempted: 8 - offered,
        refusals: Array.from({ length: refused }, () => ({ http_status: 503, code: "ADMISSION_LIMIT" })),
        accepted_latency_ms: accepted ? { p50: p99 / 4, p95: p99 / 2, p99 } : null },
      cuts: { pinned: "10", checkpoint: String(checkpoint), paced_end: String(10 + accepted), final: String(final), recovered: String(final) },
      verified: { seed_groups: 137, final_groups: 137, recovered_receipts: Math.min(2, accepted), old_lease_retired: true,
        post_checkpoint_commits: suffix, replayed_frames: suffix, recovery_probe_replayed: true },
      milliseconds: { seed: 125, traffic_with_reader_and_checkpoint: 600, checkpoint: 13, restart_ready: 110 },
      native_child_peak_rss_bytes: 36_864_000,
      storage: { pinned_active_wal_bytes: 10_599, final_active_wal_bytes: 20_388, engine_bytes: 70_000 },
      checkpoint_profile: { cut: String(checkpoint), generation: "2", trigger: "manual", already_current: false, elapsed_nanos: "7000000",
        phases: { prepare_nanos: "1200000", pending_retirement_nanos: null, retained_verify_nanos: "1000000",
          candidate: { write_nanos: "1000000", verify_nanos: "200000", verification: "digest" },
          publish_nanos: "1000000", retire_nanos: null } },
      pacing: { missed_windows: 8 - offered - afterRefusal, unattempted_after_refusal: afterRefusal,
        max_offer_lateness_ns: offered ? 40_000 : null, checkpoint_call_lateness_ns: 100_000,
        writer_pressure: { admitted: accepted, refused_full: refused, wal_data_syncs_by_width: [accepted - 2 * pairs, pairs, ...Array(14).fill(0)],
          waits: [100, 250, 500, 1_000, 2_000, 5_000, 10_000, 50_000, 100_000, 500_000, 2_000_000, null]
            .map((upper_micros, index) => ({ upper_micros, count: index === 1 ? accepted : 0 })) } },
    };
  }

  const file = (name, document) => ({ name, mimeType: "application/json", buffer: Buffer.from(JSON.stringify(document)) });
  const reports = [file("trial-01-single.json", trial(false, 8, 0, 20)), file("trial-01-grouped.json", trial(true, 4, 0, 1)),
    file("trial-02-grouped.json", trial(true, 4, 1, 1)), file("trial-02-single.json", trial(false, 0, 0, null))];
  const references = await Promise.all(reports.map(async (report) => ({ file: report.name,
    sha256: Buffer.from(await crypto.subtle.digest("SHA-256", report.buffer)).toString("hex") })));
  const manifest = file("series.json", {
    format: "rowvane-capacity-trial-series-v1", series_id: "1".repeat(32), daemon_sha256: "a".repeat(64),
    workload: { rows: 1_000, writers: 2, batches_per_writer: 4, changes_per_batch: 16, arrivals_per_second: 20 },
    trials: [
      { pair: 1, mode: "single", status: "completed", failure: null, report: references[0] },
      { pair: 1, mode: "grouped", status: "completed", failure: null, report: references[1] },
      { pair: 2, mode: "grouped", status: "refused", failure: null, report: references[2] },
      { pair: 2, mode: "single", status: "completed", failure: null, report: references[3] },
      { pair: 3, mode: "single", status: "failed", failure: "timeout", report: null },
      { pair: 3, mode: "grouped", status: "planned", failure: null, report: null },
    ],
  });
  const outgoing = [];
  page.on("request", (request) => { if (new URL(request.url()).origin !== origin || request.method() !== "GET") outgoing.push(request.method()); });
  const table = panel.getByRole("table", { name: "Paired admission and run-level p99" });
  const result = (pair, mode) => table.getByRole("row").filter({ has: page.getByRole("rowheader", { name: String(pair), exact: true }) })
    .getByRole("cell").nth(mode === "single" ? 0 : 1);
  async function setTargets() {
    await panel.getByText("Check recorded traffic targets", { exact: true }).press("Enter");
    await panel.getByLabel("Maximum accepted p99 (ms)", { exact: true }).fill("20");
    await panel.getByLabel("Minimum accepted / scheduled (%)", { exact: true }).fill("75");
    await panel.getByLabel("Maximum restart ready (ms, optional)", { exact: true }).fill("110");
  }
  await picker.setInputFiles([manifest, ...reports]);
  await panel.getByText("Verified 4 of 6 trial reports against the manifest.", { exact: true }).waitFor();
  await setTargets();
  await result(1, "single").getByText("Targets · Pass", { exact: true }).waitFor();
  await result(1, "grouped").getByText("Targets · Miss", { exact: true }).waitFor();
  await result(1, "grouped").getByText("Accepted / scheduled is below the target.", { exact: true }).waitFor();
  await result(1, "grouped").getByText("8 scheduled · 4 missed windows", { exact: true }).waitFor();
  await result(2, "grouped").getByText("1 refused", { exact: true }).waitFor();
  await result(2, "grouped").getByText("2 unattempted after refusal", { exact: true }).waitFor();
  await result(2, "grouped").getByText("Targets · Miss", { exact: true }).waitFor();
  await result(2, "single").getByText("Targets · Incomplete", { exact: true }).waitFor();
  await result(3, "single").getByText("Targets · Incomplete", { exact: true }).waitFor();
  await result(3, "grouped").getByText("Targets · Incomplete", { exact: true }).waitFor();
  await panel.getByLabel("Minimum accepted / scheduled (%)", { exact: true }).fill("100.001");
  await panel.getByRole("alert").getByText(/between 0 and 100/).waitFor();
  if (await table.getByText("Targets · Pass", { exact: true }).count()) throw new Error("Invalid goals retained a passing target result.");
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) throw new Error("Goals overflowed at phone width.");
  await picker.setInputFiles([manifest, ...reports.slice(0, 2), file(reports[2].name, trial(true, 4, 0, 2))]);
  await panel.getByText("Verified 2 of 6 trial reports against the manifest.", { exact: true }).waitFor();
  await setTargets();
  await result(2, "grouped").getByText("Report checksum or settings did not match.", { exact: true }).waitFor();
  await result(2, "grouped").getByText("Targets · Incomplete", { exact: true }).waitFor();
  await result(2, "single").getByText("Report file missing.", { exact: true }).waitFor();
  await result(2, "single").getByText("Targets · Incomplete", { exact: true }).waitFor();
  await panel.getByRole("button", { name: "Clear trial series", exact: true }).press("Enter");
  if (await table.count() || outgoing.length) throw new Error("Targets retained evidence or sent a request.");
  return "Verified trial targets, exact threshold ties, partial and missing evidence, and narrow local UI.";
}
