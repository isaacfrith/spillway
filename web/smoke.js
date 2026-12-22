import { chromium } from "playwright-core";
import assert from "node:assert/strict";

const browser = await chromium.launch({ channel: "chrome" });
try {
  const page = await browser.newPage();
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.setDefaultTimeout(6000);
  await page.goto("http://127.0.0.1:8766/dashboard/");
  await page.getByText("Live", { exact: true }).waitFor();
  const click = (name) => page.getByRole("button", { name }).click();
  for (const width of [1360, 390]) {
    await page.setViewportSize({ width, height: 900 });
    await click(/Calibration archive/);
    await click(/Session baseline/);
    await page.getByText("Stage 3", { exact: true }).waitFor();
    assert.equal(await page.evaluate(() => document.body.scrollWidth), width);
    await page.screenshot({
      path: `../.spillway/board-${width}.png`,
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
      path: `../.spillway/datasets-${width}.png`,
      fullPage: true,
    });
    await page.getByLabel("Group by column").selectOption("country");
    await click("Create job");
    assert.match(
      await page.getByLabel("PySpark source").inputValue(),
      /groupBy\("country"\)/,
    );
    await click("Validate job");
    await page.getByText(/DuckDB preview on/).waitFor();
    await click("Jobs");
    await click("Validate job");
    await page.getByText("Supported transformation").waitFor();
    assert.equal(await page.evaluate(() => document.body.scrollWidth), width);
    await page.screenshot({
      path: `../.spillway/jobs-${width}.png`,
      fullPage: true,
    });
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
        summary: { metrics: { output_files: 8 } },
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
