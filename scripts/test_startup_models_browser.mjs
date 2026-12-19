/** Check the production popup and dock against simulated startup transitions. */
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const { chromium } = await import(process.env.TATER_PLAYWRIGHT_MODULE || "playwright");
const assets = new URL("../tateros_static/ui/", import.meta.url);
const browser = await chromium.launch({ headless: true });
const page = await browser.newPage({ viewport: { width: 1200, height: 900 }, reducedMotion: "reduce" });
page.setDefaultTimeout(5500);
const errors = [];
page.on("pageerror", error => errors.push(error.message));
const row = (group, role, model, status = "loaded", progress = null) =>
  ({ key: role, group, role, model, status, progress });
const items = [
  row("intelligence", "Base", "Qwen4-35B-A3B-Q4_K_M.gguf"),
  row("intelligence", "Decision Router", "Tater Dual", "downloading", 51),
  row("voice", "Voice activity detection", "Silero VAD"),
  row("voice", "Speech-to-text", "Voxtral Realtime"),
  row("voice", "Text-to-speech", "Pocket TTS"),
  row("voice", "Speaker identification", "w2v-BERT 2.0 SV", "loading"),
  row("voice", "Emotion detection", "Emotion2vec+ Base", "pending"),
  row("voice", "Face ID", "SFace"),
  row("media", "Music generation", "ACE Music V1 Flash", "downloading", 44),
  row("media", "Image generation · Image editing", "FLUX.2 Klein 4B", "downloaded"),
  row("media", "Video generation", "FastWan 2.2 5B", "pending"),
];
const snapshot = { reason: "startup", startup_bootstrap_pending: true, running: true, items, errors: [] };
const preview = process.env.TATER_STARTUP_PREVIEW;
try {
  await page.route("**/*", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path === "/progress") return route.fulfill({ json: snapshot });
    if (path === "/tater-ui.css" || path === "/tater-ui.js") return route.fulfill({
      contentType: path.endsWith(".css") ? "text/css" : "application/javascript",
      body: await readFile(new URL(path.slice(1), assets)),
    });
    if (path !== "/") return route.fulfill({ json: {} });
    return route.fulfill({ contentType: "text/html", body: `<!doctype html>
      <html data-theme="tater"><link rel="stylesheet" href="/tater-ui.css"><div id="app"></div>
      <script type="module">
        import {mountAppShell} from '/tater-ui.js';
        mountAppShell(document.querySelector("#app"), {
          initialView:"verbas", initialAuthState:{ authenticated:true, required:false, isAdmin:true },
          runtimeOptions:{ endpoints:{} }, modelWarmupEndpoint:"/progress",
          loadView:async () => ({ state:{payload:{runtime:{items:[]}, shop:{installed:[]}}}, options:{endpoints:{}} })
        });
      </script></html>` });
  });
  await page.goto("http://tater.test/");
  const modal = page.locator(".tm-model-queue");
  await modal.waitFor();
  assert.deepEqual(await modal.locator("h3").allTextContents(), ["Intelligence", "Voice & recognition", "Media generation"]);
  assert.match(await modal.innerText(), /6 of 11 models ready/);
  assert.match(await modal.innerText(), /Ready on demand/);
  const percent = async name => modal.getByRole("progressbar", { name }).getAttribute("aria-valuenow");
  assert.equal(await percent("Tater Dual progress"), "51");
  assert.equal(await percent("ACE Music V1 Flash progress"), "44");
  assert.equal(await percent("w2v-BERT 2.0 SV progress"), null);
  assert.ok(Number(await percent("Startup progress")) > 60);
  for (const [width, height] of [[1200, 900], [360, 690]]) {
    await page.setViewportSize({ width, height });
    assert.ok(await modal.evaluate(m => {
      const body = m.querySelector(".mq-body");
      const footer = m.querySelector(".mq-footer").getBoundingClientRect();
      return body.scrollWidth <= body.clientWidth && footer.bottom <= innerHeight && footer.right <= innerWidth;
    }), "All rows should fit the width and the footer should be reachable");
    if (preview) await page.screenshot({ path: preview + "/startup-" + width + ".png" });
  }
  await modal.getByRole("button", { name:"Continue in background" }).click();
  await modal.waitFor({ state:"hidden" });
  await page.locator(".tm-model-loader-dock progress").waitFor();
  snapshot.startup_bootstrap_pending = false;
  items[8].progress = 82;
  await page.getByRole("button", { name:"View progress" }).click();
  await modal.locator(".mq-model-state").getByText("82%", { exact: true }).waitFor();
  items[1].status = "loaded";
  items[5].status = "loaded";
  await modal.locator(".mq-progress-heading").getByText("Downloading ACE Music V1 Flash").waitFor();
  const body = modal.locator(".mq-body");
  assert.ok(await body.evaluate(el => el.querySelector(".mq-model.active").getBoundingClientRect().bottom
    <= el.getBoundingClientRect().bottom + 1), "Keep the current download visible on phones");
  await body.dispatchEvent("wheel");
  await body.evaluate(el => { el.scrollTop = 0; });
  items[8].status = "loaded";
  items[10].status = "verifying";
  await modal.locator(".mq-progress-heading").getByText("Verifying FastWan 2.2 5B").waitFor();
  assert.equal(await body.evaluate(el => el.scrollTop), 0, "Leave the list alone after a manual scroll");
  snapshot.running = false;
  for (const item of items) item.status = item.group === "media" && item.key !== "Music generation" ? "downloaded" : "loaded";
  await modal.getByText("11 of 11 models ready").waitFor();
  assert.equal(await percent("Startup progress"), "100");
  await modal.waitFor({ state:"hidden" });
  assert.deepEqual(errors, []);
  console.log("Desktop, mobile, byte progress, indeterminate progress, dock, reopen, and completion passed.");
} finally {
  await browser.close();
}
