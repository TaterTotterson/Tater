/** Check the compiled Shop views with synthetic releases and no real repository traffic. */
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
const { chromium } = await import(process.env.TATER_PLAYWRIGHT_MODULE || "playwright");
const browser = await chromium.launch({ headless: true });
const page = await browser.newPage({ viewport: { width: 1440, height: 960 } });
page.setDefaultTimeout(5000);
const failures = [];
const calls = [];
const kinds = ["cores", "verbas", "portals", "integrations"];
const versions = Object.fromEntries(kinds.map(kind => [kind, 0]));
let revision = 10;
let fail = false;
let partial = false;
let cached = { groups: [] };
page.on("pageerror", error => failures.push(String(error)));
function shop(kind) {
  const version = versions[kind];
  const installed = [{ id: "example", name: "Example", installed_ver: "1.0.0",
    store_ver: "1.0." + version, update_available: version > 0, enabled: true }];
  const errors = partial ? ["Test custom repository is offline"] : [];
  return { catalog: [{ id: "example", installed: true }], installed, errors, repos: {}, updates_available: Number(version > 0),
    update_group: { kind, label: kind, checked_at: ++revision, count: Number(version > 0), items: [], errors } };
}
const select = (kind, tab, child) => page.evaluate(([k, t, c]) => window.shell.selectViewTab(k, t, c), [kind, tab, child]);
const badge = kind => page.locator('.nav-btn[data-view="' + kind + '"] .nav-update-count');
const signal = event => page.evaluate(name => window.dispatchEvent(new Event(name)), event);
const visible = hidden => page.evaluate(value => {
  Object.defineProperty(document, "hidden", { configurable: true, value });
  document.dispatchEvent(new Event("visibilitychange"));
}, hidden);
try {
  await page.clock.install();
  await page.route("**/*", async route => {
    const url = new URL(route.request().url());
    if (url.pathname === "/") return route.fulfill({ contentType: "text/html", body: `<!doctype html>
      <html data-theme="tater"><link rel="stylesheet" href="/tater-ui.css"><body><div id="app"></div>
      <script type="module">
        import { mountAppShell } from "/tater-ui.js";
        window.shell = mountAppShell(document.querySelector("#app"), {
          initialView: "cores", initialAuthState: { authenticated: true, required: false, isAdmin: true },
          runtimeOptions: { endpoints: {} }, updatesEndpoint: "/updates",
          loadView: async kind => {
            if (kind === "dashboard") return { state: { payload: {} }, options: { dashboardEndpoint: "/dashboard" } };
            const shop = await fetch("/initial/" + kind).then(response => response.json());
            return { state: kind === "integrations" ? { settings: { integration_shop: shop, integrations: [] } }
              : { payload: { runtime: { items: [] }, shop, tabs: { tabs: [] } } },
              options: { endpoints: { shop: "/shop/" + kind, runtime: "/runtime", tabs: "/tabs" } } };
          },
        });
      </script></body></html>` });
    if (["/tater-ui.css", "/tater-ui.js"].includes(url.pathname)) return route.fulfill({
      contentType: url.pathname.endsWith("css") ? "text/css" : "application/javascript",
      body: await readFile(new URL("../tateros_static/ui" + url.pathname, import.meta.url)),
    });
    if (route.request().method() !== "GET") failures.push("Unexpected write " + url.pathname);
    calls.push(url.pathname);
    if (url.pathname === "/updates" || url.pathname === "/dashboard") {
      return route.fulfill({ json: { updates: cached, settings: { refresh: { refresh_interval_seconds: 0 } } } });
    }
    if (url.pathname.startsWith("/shop/") && fail) return route.fulfill({ status: 503 });
    if (/^\/(initial|shop)\//.test(url.pathname)) return route.fulfill({ json: shop(url.pathname.split("/").pop()) });
    return route.fulfill({ json: { items: [], tabs: [] } });
  });
  await page.goto("http://tater.test/");
  await page.locator(".tcx-cores").waitFor();
  await page.waitForTimeout(300);
  assert.equal(calls.filter(url => url.startsWith("/shop/")).length, 0, "initial catalog already loaded");
  await select("cores", "updates");
  await page.getByText("All installed Cores are up to date.").waitFor();
  await select("portals", "manage");
  versions.cores = 1;
  await select("cores", "updates");
  await badge("cores").waitFor();
  await page.locator(".tcx-manage-row").getByText("1.0.1").waitFor();
  assert.equal(calls.filter(url => url === "/initial/cores").length, 1);

  await select("cores", "repos");
  await page.getByRole("button", { name: "Custom repositories" }).click();
  const input = page.getByPlaceholder("My Core Repo");
  await input.fill("Unsaved repo");
  const before = calls.length;
  await visible(true);
  await page.clock.fastForward(310_000);
  assert.equal(calls.length, before, "hidden pages do not check for updates");
  versions.cores = 0;
  await visible(false);
  await signal("focus");
  await badge("cores").waitFor({ state: "hidden" });
  assert.equal(await input.inputValue(), "Unsaved repo");
  assert.equal(calls.slice(before).filter(url => url === "/shop/cores").length, 1);

  for (const kind of ["portals", "verbas", "integrations"]) {
    await select(kind, kind === "integrations" ? "manager" : "manage", "manage");
    await page.waitForTimeout(300);
    versions[kind] = 1;
    const start = calls.length;
    await page.clock.fastForward(310_000);
    await badge(kind).waitFor();
    await page.locator("#view-root").getByRole("button", { name: "Update", exact: true }).waitFor();
    assert.deepEqual(calls.slice(start).filter(url => url.startsWith("/shop/")), ["/shop/" + kind]);
  }
  partial = true;
  versions.integrations = 2;
  await signal("focus");
  await page.getByText(/1\.0\.2 available/).waitFor();
  await page.getByText("Test custom repository is offline").waitFor();
  partial = false;
  for (const width of [360, 550, 1440]) {
    await page.setViewportSize({ width, height: 900 });
    const overflow = await page.locator(".nav-btn").evaluateAll(rows => rows
      .filter(row => row.scrollWidth > row.clientWidth + 1).map(row => row.dataset.view));
    assert.deepEqual(overflow, [], "Sidebar counts must fit at " + width);
  }
  fail = true;
  await signal("focus");
  await page.getByText(/retrying automatically/).waitFor();
  await badge("integrations").waitFor();
  fail = false;
  versions.integrations = 0;
  await page.clock.fastForward(61_000);
  await badge("integrations").waitFor({ state: "hidden" });
  await page.getByText(/retrying automatically/).waitFor({ state: "hidden" });

  // An older dashboard snapshot cannot undo a direct check or revive an installed update.
  cached = { groups: [{ kind: "integrations", count: 1, checked_at: 1 },
    { kind: "firmware", count: 2, checked_at: 2, label: "Firmware" }] };
  await select("dashboard", "");
  await badge("settings").waitFor();
  assert.equal(await badge("integrations").count(), 0);
  await page.getByText("4 updates available").waitFor();
  await page.evaluate(() => window.shell.requireAuth({ authenticated: false, required: true }));
  const locked = calls.length;
  await page.clock.fastForward(310_000);
  assert.equal(calls.length, locked);
  assert.deepEqual(failures, []);
  console.log("Shop navigation, idle checks, drafts, resume, retries, dashboard, and session lock passed.");
} finally {
  await browser.close();
}
