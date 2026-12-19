/** Test the actual compiled settings UI with no live Tater data. */
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const { chromium } = await import(process.env.TATER_PLAYWRIGHT_MODULE || "playwright");
const assets = new URL("../tateros_static/ui/", import.meta.url);
const browser = await chromium.launch({headless: true});
try {
  for (const width of [1200, 360]) {
    const page = await browser.newPage({viewport:{width, height: 900}});
    page.setDefaultTimeout(5000);
    const errors = [];
    page.on("pageerror", e => errors.push(e.message));
    let ready = false;
    let enabled = true;
    const changes = [];
    await page.route("**/*", async route => {
      const {pathname, search} = new URL(route.request().url());
      if (route.request().method() === "POST" && pathname === "/toggle") {
        const payload = route.request().postDataJSON();
        changes.push(payload);
        enabled = payload.enabled;
        return route.fulfill({json: enabled ? {enabled, phase: "loading"} : {enabled, phase:"disabled"}});
      }
      if (route.request().method() !== "GET") errors.push("Unexpected settings change");
      if (pathname === "/") return route.fulfill({contentType: "text/html", body: `<!doctype html>
      <html data-theme="tater"><meta name="viewport" content="width=device-width"><link rel="stylesheet" href="/tater-ui.css">
      <div id="app"></div><script type="module">
        import {mountSettings} from '/tater-ui.js';
        mountSettings(document.querySelector('#app'), {initialPage: "${search === '?library' ? 'models' : 'routing'}",
          initialSummary: {redisConnected:true},
          endpoints: {models:"/models", modelsLocalLlm:"/local", modelsHfWarmup:"/warmup",
            modelsHuggingFaceStatus:"/status", modelsHuggingFaceSearch:"/search", modelsDecisionStatus:"/dual", modelsDecisionEnabled:"/toggle"}});
      </script></html>`});
      if (["/tater-ui.css", "/tater-ui.js"].includes(pathname)) return route.fulfill({
        contentType: pathname.endsWith(".css") ? "text/css" : "application/javascript",
        body: await readFile(new URL(pathname.slice(1), assets)),
      });
      if (pathname === "/dual") return route.fulfill({json: !enabled ? {enabled, phase:"disabled"} :
        ready ? {enabled, phase:"loaded", backend:"CPU", size_bytes:143832983} : {enabled, phase:"downloading", progress:37, message:"Downloading Tater Dual"}});
      return route.fulfill({json: {models:[], items:[], local_llm_models:{models:[]}}});
    });
    await page.goto("http://tater.test/");
    const panel = page.locator(".tm-native-models");
    await panel.getByRole("button", {name:"Decision Router", exact:true}).click();
    const card = panel.locator(".tm-dual-card");
    await card.getByText("Downloading Tater Dual").waitFor();
    assert.equal(await card.locator("progress").getAttribute("value"), "37");
    ready = true;
    await card.getByText("Ready", {exact:true}).waitFor();
    assert.match(await card.innerText(), /CPU/);
    assert.match(await card.innerText(), /144 MB/);
    assert.equal(await panel.locator("input,select,textarea,button:not(nav button)").count(), 1);
    const toggle = card.getByRole("switch", {name: "Use Tater Dual"});
    assert.ok(await toggle.isChecked());
    assert.match(await card.innerText(), /English only/);
    await toggle.click();
    await card.locator('[role=status]').filter({hasText:"Off"}).waitFor();
    assert.equal(await toggle.isChecked(), false);
    assert.match(await card.innerText(), /full planning for every request/);
    await page.reload();
    await panel.getByRole("button", {name:"Decision Router", exact:true}).click();
    await card.locator('[role=status]').filter({hasText:"Off"}).waitFor();
    assert.equal(await toggle.isChecked(), false);
    await toggle.click();
    await card.getByText("Ready", {exact:true}).waitFor();
    assert.ok(await toggle.isChecked());
    assert.deepEqual(changes, [{enabled:false}, {enabled:true}]);
    assert.equal(await card.locator("a").getAttribute("href"), "https://huggingface.co/TaterTotterson/Tater-Dual-v1");
    await page.goto("http://tater.test/?library");
    const capability = panel.locator("label").filter({hasText:"Capability"}).locator("select");
    await capability.waitFor();
    assert.doesNotMatch(await capability.textContent(), /decision|system one/i);
    assert.deepEqual(errors, []);
    await page.close();
    console.log("Decision Router toggle and model library passed at", width);
  }
} finally {
  await browser.close();
}
