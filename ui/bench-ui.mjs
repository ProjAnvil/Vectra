import { chromium } from "playwright";

const URL = "http://127.0.0.1:18081/";
const browser = await chromium.connectOverCDP("http://127.0.0.1:9223");
const ctx = browser.contexts()[0];
const page = await ctx.newPage();
const cdp = await ctx.newCDPSession(page);
await cdp.send("Performance.enable");
await page.setViewportSize({ width: 1440, height: 900 });

const getMetrics = async () => {
  const { metrics } = await cdp.send("Performance.getMetrics");
  return Object.fromEntries(metrics.map((m) => [m.name, m.value]));
};

const rafFps = (ms) => page.evaluate((duration) => new Promise((resolve) => {
  let frames = 0;
  const t0 = performance.now();
  const step = () => {
    frames++;
    const dt = performance.now() - t0;
    if (dt < duration) requestAnimationFrame(step);
    else resolve(Math.round((frames / dt) * 1000));
  };
  requestAnimationFrame(step);
}), ms);

const reloadAndMeasure = () => page.evaluate(() => new Promise((resolve) => {
  const btn = [...document.querySelectorAll("button")].find((b) => b.textContent.includes("Reload"));
  const t0 = performance.now();
  btn.click();
  const timeout = setTimeout(() => resolve(-1), 20000);
  const mo = new MutationObserver(() => {
    if (!btn.disabled && performance.now() - t0 > 50) {
      clearTimeout(timeout);
      mo.disconnect();
      resolve(Math.round(performance.now() - t0));
    }
  });
  mo.observe(btn, { attributes: true, attributeFilter: ["disabled"] });
}));

function cpuPct(a, b, wallSec) {
  return (((b.TaskDuration - a.TaskDuration) / wallSec) * 100).toFixed(1);
}
function scriptPct(a, b, wallSec) {
  return (((b.ScriptDuration - a.ScriptDuration) / wallSec) * 100).toFixed(1);
}
function mb(a, b) {
  return ((b.JSHeapUsedSize - a.JSHeapUsedSize) / 1048576).toFixed(1);
}

const results = [];
for (const limit of [500, 2000, 5000]) {
  await page.goto(URL, { waitUntil: "load" });
  await page.locator('[data-testid="limit"]').fill(String(limit));
  const m0 = await getMetrics();
  const reloadMs = await reloadAndMeasure();
  const m1 = await getMetrics();
  const idleFps = await rafFps(2000);

  // Interaction: wheel zoom + pan for 2s
  const m2 = await getMetrics();
  const canvas = page.locator('[data-testid="graph-canvas"]');
  const box = await canvas.boundingBox();
  const cx = box.x + box.width / 2;
  const cy = box.y + box.height / 2;
  const t0 = Date.now();
  const fpsPromise = rafFps(2000);
  let i = 0;
  while (Date.now() - t0 < 2000) {
    await page.mouse.move(cx, cy);
    await page.mouse.wheel(0, i % 2 === 0 ? -120 : 120);
    await page.mouse.move(cx + (i % 10) * 5, cy);
    i++;
  }
  const interactFps = await fpsPromise;
  const m3 = await getMetrics();
  const wall = (Date.now() - t0) / 1000;

  // Highlight a node
  await page.locator('[data-testid="search-input"]').fill("svc-01234");
  await page.locator('[data-testid="search-btn"]').click();
  await page.locator('[data-testid="search-results"] button').first().waitFor({ timeout: 5000 });
  const m4 = await getMetrics();
  const hlStart = Date.now();
  await page.locator('[data-testid="search-results"] button').first().click();
  await page.waitForFunction(() => document.body.innerText.includes("highlighted:"), null, { timeout: 8000 });
  const hlMs = Date.now() - hlStart;
  const m5 = await getMetrics();

  console.error("done limit", limit);
  results.push({
    limit,
    reloadMs,
    idleFps,
    interactFps,
    reloadCpuPct: cpuPct(m0, m1, reloadMs / 1000),
    reloadScriptPct: scriptPct(m0, m1, reloadMs / 1000),
    idleCpuPct: cpuPct(m1, m2, 2),
    interactCpuPct: cpuPct(m2, m3, wall),
    interactScriptPct: scriptPct(m2, m3, wall),
    highlightMs: hlMs,
    heapMB: (m5.JSHeapUsedSize / 1048576).toFixed(1),
    heapDeltaMB: mb(m0, m5),
    layoutMS: (m5.LayoutDuration - m0.LayoutDuration).toFixed(2),
    styleMS: (m5.RecalcStyleDuration - m0.RecalcStyleDuration).toFixed(2),
    domNodes: m5.Nodes,
  });
}

console.log(JSON.stringify(results, null, 2));
await page.close();
