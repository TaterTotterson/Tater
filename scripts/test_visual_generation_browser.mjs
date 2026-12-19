/** Exercise the checked-in UI bundle against in-memory settings responses. */
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const { chromium } = await import(process.env.TATER_PLAYWRIGHT_MODULE || "playwright");
const assets = new URL("../tateros_static/ui/", import.meta.url);
const browser = await chromium.launch({ headless: true });
const page = await browser.newPage({ viewport: { width: 1260, height: 900 } });
page.setDefaultTimeout(6000);
const errors = [];
page.on("pageerror", err => errors.push(err.message));
const model = (id, name, size, audio) => ({
  id, name, total_bytes: size, modes: ["generate"], license_url: "#", audio,
  width: audio ? 768 : 832, height: audio ? 512 : 480, fps: audio ? 24 : 16,
  description: audio ? "Create video with synchronized sound from text or a photo." : "Silent clips from text or a photo. The smaller download.",
  phase: "idle", downloaded_bytes: 0,
});
const models = [model("fastwan-2.2-5b", "FastWan 2.2 5B", 9_697_088_640, false), model("ltx", "LTX-2.3 Distilled 1.1", 27.95e9, true)];
const status = { conflicting_verbas: { generate: ["ComfyUI Video", "ComfyUI Animate Image"] }, supported: true, backend: "Apple Metal", selected: {}, defaults: {}, models };
const images = { ...status, selected: {generate: "flux", edit: "flux"}, models: [
  {...model("flux", "Flux", 5e9, false), modes: ["generate", "edit"], phase: "ready"},
], conflicting_verbas: { generate: [], edit: ["ComfyUI Image Edit"] } };
const music = { enabled: false, supported: true, phase: "idle", conflicting_verbas: { generate: ["ComfyUI Audio Ace"] } };
const gallery = { items: [{ id: "abc", title: "Sailing at sunset", filename: "Sailing.mp4", model: models[1].name,
  width: 768, height: 512, duration_seconds: 3, audio: true, created_at: "2026-12-14T10:00:00Z" }], more: false };

const alternatives = ["video generation"];
let verba = { id: "comfyui_video_plugin", name: "ComfyUI Video", enabled: false, built_in_alternatives: alternatives };
try {
  await page.route("**/*", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path === "/verbas") return route.fulfill({ json: { items: [verba] } });
    if (path === "/shop") return route.fulfill({ json: { installed: [verba] } });
    if (path === "/shell") return route.fulfill({ contentType: "text/html", body: `<!doctype html>
      <html data-theme="tater"><link rel="stylesheet" href="/tater-ui.css"><div id="app"></div>
      <script type="module">
        import {mountAppShell} from '/tater-ui.js';
        document.cookie = 'tater_webui_csrf=test';
        const payload = { runtime: { items: [${JSON.stringify(verba)}] }, shop: { installed: [${JSON.stringify(verba)}] } };
        window.shell = mountAppShell(document.querySelector("#app"), {
          initialView: "verbas", initialAuthState: { authenticated: true, required: false, isAdmin: true },
          runtimeOptions: { endpoints: {} },
          loadView: async () => ({ state: { payload }, options: { endpoints: { runtime: "/verbas", shop: "/shop" } } })
        });
      </script></html>` });
    if (path === "/") return route.fulfill({ contentType: "text/html", body: `<!doctype html>
      <html data-theme="tater"><link rel="stylesheet" href="/tater-ui.css"><div id="app"></div>
      <script type="module">
        import {mountSettings} from '/tater-ui.js';
        document.cookie = 'tater_webui_csrf=test';
        mountSettings(document.querySelector('#app'), { initialPage: "video-generation", initialSummary: {redisConnected:true},
          endpoints: {modelsMusicGeneration:"/music", modelsImageGeneration:"/images", modelsVideoGeneration:"/videos", modelsHfWarmup:"/warmup"} });
      </script></html>` });
    if (path === "/tater-ui.css" || path === "/tater-ui.js") return route.fulfill({
      contentType: path.endsWith(".css") ? "text/css" : "application/javascript", body: await readFile(new URL(path.slice(1), assets)),
    });
    if (route.request().method() === "POST") {
      if (route.request().headers()["x-tater-csrf"] !== "test") errors.push("Missing CSRF header");
      const request = route.request().postDataJSON();
      if (path === `/verbas/${verba.id}/enabled`) {
        verba.enabled = request.enabled;
        return route.fulfill({ json: { id: verba.id, enabled: verba.enabled } });
      } else if (path === "/music") {
        Object.assign(music, request, {phase: request.keep_loaded ? "ready" : "downloaded"});
      } else if (["/videos", "/images"].includes(path) && "keep_loaded" in request) {
        const data = path === "/videos" ? status : images;
        assert.equal(request.model_id, data.selected[request.mode]);
        const current = data.models.find(m => m.id === request.model_id);
        current.keep_loaded = request.keep_loaded;
        current.residency = request.keep_loaded ? "loaded" : "on_demand";
      } else if (path === "/videos") {
        status.selected.generate = route.request().postDataJSON().model_id;
        models[1].phase = "downloading";
        models[1].downloaded_bytes = models[1].total_bytes / 2;
      }
      if (path === "/videos/jobs/123/cancel") status.job.phase = "cancelled";
      if (path === "/videos/gallery/abc/delete") gallery.items = [];
    }
    if (path === "/videos/gallery") return route.fulfill({ json: gallery });
    if (path === "/videos/gallery/abc/video") return route.fulfill({ status: 204 });
    if (path === "/videos" || path.endsWith("/cancel")) return route.fulfill({ json: status });
    if (path === "/images") return route.fulfill({ json: images });
    if (path === "/music") return route.fulfill({ json: music });
    if (path === "/music/tracks") return route.fulfill({ json: { tracks: [], more: false } });
    return route.fulfill({ json: {} });
  });
  await page.goto("http://tater.test/");
  const button = name => page.getByRole("button", { name, exact: true });
  const keep = page.getByRole("switch", { name: "Keep loaded" });
  await page.getByText("FastWan 2.2 5B", { exact: true }).waitFor();
  await page.getByText("9.7 GB of model files", { exact: true }).waitFor();
  const notice = page.locator(".tool-overlap-notice");
  assert.match(await notice.innerText(), /Before you enable this model/);
  assert.match(await notice.innerText(), /ComfyUI Video and ComfyUI Animate Image are already enabled/);
  for (const width of [1260, 760, 390]) {
    await page.setViewportSize({ width, height: 900 });
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), `Overflow at ${width}px`);
    if (process.env.TATER_WORKSPACE_SCREENSHOTS) await page.screenshot({ path: `${process.env.TATER_WORKSPACE_SCREENSHOTS}/video-${width}.png`, fullPage: true });
  }
  await button("Enable and download").last().click();
  await page.getByText("50% ·", { exact: false }).waitFor();
  assert.equal(status.selected.generate, "ltx");
  assert.match(await notice.innerText(), /Use one tool for this task/);
  assert.match(await notice.innerText(), /Verba → Installed/);
  status.conflicting_verbas.generate = [];
  await notice.waitFor({ state: "detached" });
  models[1].phase = "ready";
  await page.getByText("Ready on demand").waitFor();
  await keep.click();
  await page.getByText("Loaded in memory").waitFor();
  assert.equal(models[1].keep_loaded, true);
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1));
  status.job = { id: "123", model: models[1].name, phase: "rendering", step: 2, steps: 8 };
  await button("Cancel render").waitFor();
  assert.ok(await button("Disable").isDisabled());
  assert.ok(await keep.isDisabled());
  assert.equal(await page.getByLabel("Video render progress").getAttribute("value"), "2");
  await button("Cancel render").click();
  await page.getByText("Render cancelled").waitFor();
  await button("Gallery").click();
  await button("Preview Sailing at sunset").click();
  assert.equal(await page.locator("dialog video[controls]").getAttribute("src"), "/videos/gallery/abc/video");
  assert.equal(await page.getByRole("link", { name: "Download" }).getAttribute("href"), "/videos/gallery/abc/video?download=1");
  await button("Delete").click();
  await button("Confirm delete").click();
  await page.getByText("Your finished clips will appear here.").waitFor();
  await button("Images").click();
  await button("Generate").waitFor();
  assert.equal(await notice.count(), 0);
  await button("Edit").click();
  await page.getByText("Edit images", { exact: true }).waitFor();
  assert.match(await notice.innerText(), /ComfyUI Image Edit is already enabled/);
  await keep.click();
  await page.getByText("Loaded in memory").waitFor();
  await button("Generate").click();
  assert.ok(await keep.isChecked());
  await keep.click();
  await page.getByText("Ready on demand").waitFor();
  assert.equal(images.models[0].keep_loaded, false);
  await button("Music generation").click();
  assert.match(await notice.innerText(), /ComfyUI Audio Ace is already enabled/);
  assert.ok(await button("Enable ACE Music").isEnabled());
  await button("Enable ACE Music").click();
  await keep.click();
  await page.getByText("Loaded in memory").waitFor();
  assert.equal(music.keep_loaded, true);
  await button("Video generation").click();
  await button("Disable").click();
  await page.waitForFunction(() => ![...document.querySelectorAll("button")].some(b => b.textContent === "Disable"));
  assert.equal(status.selected.generate, null);
  await page.setViewportSize({ width: 1260, height: 900 });
  await page.goto("http://tater.test/shell");
  assert.match(await notice.innerText(), /built-in video generation enabled/);
  assert.ok(await button("Enable").isEnabled());
  await button("Manage").click();
  assert.match(await notice.innerText(), /Models & intelligence/);
  await page.evaluate(() => window.shell.navigate("portals"));
  alternatives.length = 0;
  await page.evaluate(() => window.shell.navigate("verbas"));
  await button("Enable").waitFor();
  await notice.waitFor({ state: "detached" });
  verba = { id: "weather_forecast", name: "Weather Forecast", enabled: true, core_alternative: "environment_core" };
  await page.reload();
  assert.match(await notice.innerText(), /Use one tool for this task/);
  const checkWeatherNotice = async () => {
    const text = await notice.innerText();
    assert.match(text, /Weather Forecast and Environment Core can both answer weather questions/);
    assert.match(text, verba.enabled ? /questions\.\s+Tater may use either tool/ : /If you enable this Verba, Tater may use either tool/);
    assert.doesNotMatch(text, /WeatherAPI|Weather Underground|Disable this Verba|Leave this Verba off|Models & intelligence/i);
  };
  await checkWeatherNotice();
  await button("Manage").click();
  await checkWeatherNotice();
  await button("Disable").click();
  await button("Enable").waitFor();
  assert.match(await notice.innerText(), /Before you enable this Verba/);
  await checkWeatherNotice();
  await button("Installed").click();
  await button("Enable").click();
  await button("Disable").waitFor();
  assert.match(await notice.innerText(), /Use one tool for this task/);
  await checkWeatherNotice();
  await page.evaluate(() => window.shell.navigate("portals"));
  verba.core_alternative = "";
  await page.evaluate(() => window.shell.navigate("verbas"));
  await button("Disable").waitFor();
  await notice.waitFor({ state: "detached" });
  await button("Disable").click();
  await button("Enable").waitFor();
  assert.equal(await notice.count(), 0);
  assert.deepEqual(errors, []);
  console.log("PASS visual generation settings, responsive layouts, download and render state, cancel, gallery, image editing navigation, model and weather Verba warnings");
} finally {
  await browser.close();
}
