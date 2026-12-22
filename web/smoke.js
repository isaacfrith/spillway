import { chromium } from "playwright-core";
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
await mkdir("../.spillway/screenshots", { recursive: true });

const browser = await chromium.launch({ channel: "chrome" });
try {
  const page = await browser.newPage();
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.setDefaultTimeout(12000);
  await page.goto("http://127.0.0.1:8766/dashboard/");
  await page.getByText("Live", { exact: true }).waitFor();
  const click = (name) => page.getByRole("button", { name }).click();
  for (const width of [1360, 390]) {
    await page.setViewportSize({ width, height: 900 });
    if (process.env.SPILLWAY_JOIN_VARIANT) {
      await page.goto(
        `http://127.0.0.1:8766/dashboard/#Experiments/${process.env.SPILLWAY_JOIN_VARIANT}`,
      );
      await click("Graph");
      const graph = page.locator(".graphPanel");
      await graph
        .getByText("Broadcast join", { exact: true })
        .first()
        .waitFor();
      assert.equal(await page.evaluate(() => document.body.scrollWidth), width);
      await graph.screenshot({
        path: `../.spillway/screenshots/graph-${width}.png`,
      });
      await graph
        .getByRole("button", { name: "Baseline", exact: true })
        .click();
      await graph
        .getByText("Sort-merge join", { exact: true })
        .first()
        .waitFor();
      await graph.getByLabel("Expand SQL paths").check();
      await graph.getByLabel("Rank stages by").selectOption("read");
      await graph.locator(".hotspots button").first().click();
      await graph.locator(".op.linked").first().waitFor();
      await graph.getByLabel("Rank stages by").selectOption("spill");
      await graph.getByText(/All reported values are zero/).waitFor();
      await click("All experiments");
    }
    await click(/Calibration archive/);
    await click(/Session baseline/);
    await page.getByText("Stage 3", { exact: true }).waitFor();
    assert.equal(await page.evaluate(() => document.body.scrollWidth), width);
    await page.screenshot({
      path: `../.spillway/screenshots/board-${width}.png`,
      fullPage: true,
    });
    await click(/Early session cap/);
    await click("Compare");
    await page.getByText("Comparison withheld").waitFor();
    await click("View parent");
    await click("Diagnosis");
    await page.getByText(/session summaries matched/).waitFor();
    await click("Overview");
    await click("All experiments");
    await click("New experiment");
    await page.getByLabel("Spark job").selectOption("join");
    await click("Close");
    await click("Datasets");
    await click(/events-v1-tiny-42-128/);
    await click("Column profile");
    await page.getByText("Largest group").waitFor();
    assert.equal(await page.evaluate(() => document.body.scrollWidth), width);
    await page.screenshot({
      path: `../.spillway/screenshots/datasets-${width}.png`,
      fullPage: true,
    });
    await page.getByLabel("Group by column").selectOption("country");
    await click("Create job");
    assert.match(
      await page.getByLabel("PySpark source").innerText(),
      /groupBy\("country"\)/,
    );
    await click("Validate job");
    await page.getByText(/DuckDB preview on/).waitFor();
    await page.getByText(/Data flow · DuckDB/).waitFor();
    await click("Jobs");
    await click("Validate job");
    await page.getByText("Supported transformation").waitFor();
    assert.equal(await page.evaluate(() => document.body.scrollWidth), width);
    await page.screenshot({
      path: `../.spillway/screenshots/jobs-${width}.png`,
      fullPage: true,
    });
    await page.getByRole("button", { name: /^country VARCHAR/ }).click();
    assert.ok(
      (await page.getByLabel("PySpark source").innerText()).startsWith(
        '"country"',
      ),
    );
    assert.equal(await page.getByText("Register version").count(), 0);
    await click("Experiments");
    await click("Jobs");
    await page.getByText(/Unsaved draft · kept/).waitFor();
    assert.match(
      await page.getByLabel("PySpark source").innerText(),
      /^"country"/,
    );
    page.once("dialog", (d) => d.accept());
    await page.locator('input[type="file"]').setInputFiles({
      name: "sample.py",
      mimeType: "text/x-python",
      buffer: Buffer.from("print('review only')"),
    });
    await click("Validate job");
    await page.getByRole("button", { name: "Save for review" }).waitFor();
    assert.equal(await page.getByLabel("Job name").inputValue(), "sample");
    await click("Notebook");
    await page.getByRole("heading", { name: "Experiment log" }).waitFor();
    assert.equal(await page.evaluate(() => document.body.scrollWidth), width);
    await click("Jobs");
    page.once("dialog", (d) => d.accept());
    await click("Load example");
    await page.getByText(/Unsaved draft · kept/).waitFor({ state: "hidden" });
    await click("Experiments");
  }
  const run = {
    id: "fixture1",
    experiment_id: "example",
    created_at: "2026-12-22T01:00:00Z",
    name: "Comparison fixture",
    source_revision: "0000000",
    parent_id: "fixture2",
    benchmark: "files",
    settings: { "output.partitions": 8 },
    snapshot: { name: "fixture" },
    correctness: "passed",
    execution: "succeeded",
    metrics: "complete",
  };
  const reference = (reference_id, original) => ({
    reference_id,
    metrics: {
      output_files: {
        observed: 8,
        reference: original,
        delta: 8 - original,
        percent: (100 * (8 - original)) / original,
        quality: "comparable",
      },
    },
  });
  await page.route("**/board/events", (route) =>
    route.fulfill({
      contentType: "text/event-stream",
      body: `data: ${JSON.stringify({ runs: [run], occupied: 0 })}\n\n`,
    }),
  );
  await page.route("**/runs/fixture1", (route) => route.fulfill({ json: run }));
  await page.route("**/runs/fixture1/compare", (route) =>
    route.fulfill({
      json: {
        verdict: "supported",
        summary: {
          metrics: { output_files: 8 },
          graphs: [
            {
              execution: 1,
              nodes: [
                { id: 1, name: "Scan", metrics: [], stages: [] },
                { id: 2, name: "WriteFiles", metrics: [], stages: ["2.0"] },
              ],
              edges: [[1, 2]],
            },
          ],
          timeline: {
            duration: 100,
            parts: { before: 10, active: 70, between: 0, after: 20 },
            stages: [
              {
                stage: 2,
                attempt: 0,
                start: 10,
                end: 80,
                numTasks: 12,
                outputRecords: 10,
                status: "COMPLETE",
              },
            ],
          },
        },
        parent: reference("fixture2", 16),
        original_baseline: reference("fixture3", 32),
      },
    }),
  );
  await page.route("**/runs/fixture1/diagnosis", (route) =>
    route.fulfill({ json: { findings: [] } }),
  );
  await page.reload();
  await click(/Comparison fixture/);
  await page.getByRole("heading", { name: run.name }).waitFor();
  await click("Explore stage timings");
  await page.getByText(/12 tasks/).waitFor();
  await page.getByText(/Comparable timings are unavailable/).waitFor();
  await click("Open execution graph");
  await page.locator(".hotspots button").first().click();
  await page.locator(".op.linked").getByText("Write files").waitFor();
  await page.getByLabel("Rank stages by").selectOption("read");
  await page.getByText("No measurements available.").waitFor();
  await click("Compare");
  await page.getByText("-8 (-50.0%)").waitFor();
  await page.getByLabel("Compare with").selectOption("original_baseline");
  await page.getByText("-24 (-75.0%)").waitFor();
  await click("New variant");
  await page.getByText(/New value \(currently 8\)/).waitFor();
  assert.deepEqual(errors, []);
  console.log("Desktop and mobile checks passed");
} finally {
  await browser.close();
}
