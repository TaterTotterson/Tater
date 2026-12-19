/** Exercise the compiled dashboard with local, synthetic Core activity. */
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
const { chromium } = await import(process.env.TATER_PLAYWRIGHT_MODULE || "playwright");
const browser = await chromium.launch({ headless: true });
const page = await browser.newPage({ viewport: { width: 1420, height: 960 } });
page.setDefaultTimeout(5500);
const errors = [];
let starting = true;
page.on("pageerror", e => errors.push(String(e)));
const samples = [
  ["voice","Voice","Nine satellites are connected. The kitchen display just came online.","Connected",9],
  ["environment","Environment","Clear skies this morning. Expect a high of 73°F with light winds.","Outside","64°F"],
  ["awareness","Awareness","A package arrived at the front door this morning. The rest of the house is quiet.","Events",3],
  ["personal","Personal","You have a haircut this afternoon and two more plans later this week.","This week",3],
  ["guardian","Guardian","No unusual device activity overnight.","Devices",32],
  ["automation","Automation","The porch lights failed to turn off on the last run.","Enabled",12],
  ["ai_task","AI Task Scheduler","Two tasks scheduled for later today.","Scheduled",2],
  ["memory","Memory","12 saved facts and 3 experiences. Latest memory — Plan the picnic.","Saved facts",12],
  ["meshtastic","Meshtastic","Radio connected. 5 known nodes and 12 recent messages.","Nodes",5],
  ["music","Music","Playing Blue Sky by The Allman Brothers Band on Kitchen and Office. 7 plays today.","Plays today",7],
  ["rss","RSS","Today’s local stories cover the library reopening and a new park.","Stories today",5],
  ["tater_tube","Tater Tube","Paired. 9 recent events and 3 recommendations.","Picks",3],
  ["reachy","Reachy","1 connected, 1 ready.","Ready",1],
  ["custom","Studio","The studio is quiet.","Sessions",2],
];
const available = samples.map(([id,title])=>({id,title}));
const settings = {hidden_sections:[],sections:available,personal:{people_options:[{value:"a",label:"Avery"}]},refresh:{refresh_interval_seconds:0,brief_refresh_interval_seconds:3600}};
const requests = [];
let generating = false;
function payload(){
  const sections = samples.filter(([id])=>!settings.hidden_sections.includes(id)).map(([id,title,summary,label,value])=>({
    id,title,summary,tone:id==="automation"?"warning":"normal",subtitle:"Core activity",
    stats:[{label,value}],items:id==="rss"?[{title:"Local library reopens",subtitle:"This morning"}]:id==="music"?[
      {group:"Now playing",title:"Blue Sky",subtitle:"The Allman Brothers Band · Kitchen and Office"},
      {group:"Recently played",title:"Melissa",subtitle:"The Allman Brothers Band · 9:06 AM"},
      {group:"Recently played",title:"Magnolia",subtitle:"J.J. Cale · 8:59 AM"},
      {group:"Tater Picks",title:"Front Porch Radio",subtitle:"Acoustic songs for a quiet morning."},
    ]:[]
  }));
  return {settings,sections,generated_at:Date.now()/1000,brief_refresh:{running:generating},
    briefs:[{id:"overview",title:"Home Brief",text:"Good morning. The porch light automation needs a look, and a package arrived at the front door. It’s 64°F outside with clear skies ahead."},
      {id:"system",title:"Tater status",text:"Tater is online with 13 Cores and 4 portals running."},
      ...sections.map(row=>({id:row.id,text:row.summary}))],
    cards:[{id:"tater",label:"Tater",value:"Online",detail:"Redis connected",tone:"good"},{id:"hydra",label:"Hydra",value:"1 active"},{id:"surfaces",label:"Surfaces",value:"13 cores"}],
    updates:{total:1,summary:"1 Core update",groups:[{kind:"cores",label:"Cores",count:1}]}};
}
async function capture(name){
  if(process.env.TATER_WORKSPACE_SCREENSHOTS) await page.screenshot({path:process.env.TATER_WORKSPACE_SCREENSHOTS+"/"+name+".png"});
}
try {
  await page.route("**/*", async route=>{
    const url = new URL(route.request().url());
    if(url.pathname==="/") return route.fulfill({contentType:"text/html",body:`<!doctype html>
      <html data-theme="tater"><meta name="viewport" content="width=device-width, initial-scale=1"><link rel="stylesheet" href="/tater-ui.css"><body><div id="tater-app-root"></div>
      <script type="module">
        import {mountAppShell} from "/tater-ui.js";
        document.cookie="tater_webui_csrf=test";
        window.shell = mountAppShell(document.querySelector("#tater-app-root"), {
          initialView:"dashboard", initialAuthState:{authenticated:true,required:false,isAdmin:true},
          runtimeOptions:{endpoints:{}},
          loadView:async()=>({state:{payload:${JSON.stringify(starting ? {starting:true} : payload())}},options:{
            dashboardEndpoint:"/dashboard",settingsEndpoint:"/save",refreshBriefsEndpoint:"/generate"
          }})
        });
      </script></body></html>`});
    if(["/tater-ui.css","/tater-ui.js"].includes(url.pathname)) return route.fulfill({
      contentType:url.pathname.endsWith("css")?"text/css":"application/javascript",
      body:await readFile(new URL("../tateros_static/ui"+url.pathname,import.meta.url))
    });
    if(route.request().method()==="POST"){
      const body=route.request().postDataJSON();
      if(route.request().headers()["x-tater-csrf"]!=="test") errors.push("Missing CSRF");
      requests.push(body);
      if(url.pathname==="/save") Object.assign(settings,body);
      if(url.pathname==="/generate") generating=true;
    }
    const next=starting ? {starting:true} : payload();
    if(url.pathname==="/generate") generating=false;
    return route.fulfill({json:next});
  });
  const button=name=>page.getByRole("button",{name,exact:true});
  const check=name=>page.getByRole("checkbox",{name,exact:true});
  const tab=name=>page.getByRole("tab",{name,exact:true});
  const cards=page.locator(".td-core-card");
  await page.goto("http://tater.test/");
  await page.getByText(/Tater is starting up/).waitFor();
  assert.equal(await cards.count(),0);
  starting = false;
  await cards.first().waitFor();
  assert.equal(await cards.count(),samples.length);
  assert.match(await cards.first().innerText(),/Automation/);
  await capture("desktop");
  await button("View Music").click();
  await page.getByText("Front Porch Radio").waitFor();
  assert.deepEqual(await page.locator(".td-music-heading").allTextContents(), ["Now playing","Recently played","Tater Picks"]);
  await capture("music");
  await button("All sections").click();
  await button("View RSS").click();
  await page.getByText("Local library reopens").waitFor();
  await tab("RSS").press("Home");
  await button("View Studio").waitFor();
  await button("Choose sections").click();
  await check("Memory").uncheck();
  await button("Save sections").click();
  await page.waitForFunction(()=>document.querySelectorAll(".td-core-card").length===13);
  assert.deepEqual(requests[0].hidden_sections,["memory"]);
  assert.equal(await tab("Memory").count(),0);
  await button("Close").click();
  await page.reload();
  await cards.first().waitFor();
  assert.equal(await cards.count(),13);
  for (const width of [1024,760,390,320]){
    await page.setViewportSize({width,height:844});
    assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1),"Page overflow at "+width);
    if(width===390) await capture("mobile");
    await button("Controls").click();
    await check("Memory").waitFor();
    await page.waitForTimeout(300);
    assert.ok(await page.locator(".td-dashboard-controls").evaluate(el=>el.scrollWidth<=el.clientWidth+1),"Controls overflow at "+width);
    if(width===390) await capture("controls");
    if(width===320){
      await button("Show all").click();
      await button("Save sections").click();
      await page.waitForFunction(()=>document.querySelectorAll(".td-core-card").length===14);
      await page.getByRole("checkbox",{name:/Metric pills/}).uncheck();
      assert.equal(await page.locator(".td-card-stats").count(),0);
    }
    await button("Close").click();
    await page.getByRole("dialog").waitFor({state:"detached"});
  }
  await page.getByLabel("Dashboard section",{exact:true}).selectOption("music");
  await page.getByText("Front Porch Radio").waitFor();
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1),"Music overflow on mobile");
  await page.getByLabel("Dashboard section",{exact:true}).selectOption("custom");
  await button("All sections").click();
  await button("Refresh brief").click();
  await page.getByText("Updating brief…").waitFor();
  await page.getByText("Updating brief…").waitFor({state:"detached"});
  assert.deepEqual(errors,[]);
  console.log("Dashboard overview, details, visibility, polling and mobile layout passed.");
} finally {
  if(errors.length)console.error(errors);
  await browser.close();
}
