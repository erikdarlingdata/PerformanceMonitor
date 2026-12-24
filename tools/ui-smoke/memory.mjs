// The memory pass of the web UI smoke check (#13107).
//
// A page that keeps what it drew on earlier refreshes looks right and grows until the tab is closed. This pass opens each page, refreshes
// it with the shell's own Refresh button, and counts the page elements and event listeners left after a forced garbage collection at three
// points. It fails a page only when a count rises between every two points by more than the margin below for each refresh, so a cache that
// fills once, or a first refresh that draws more than the load did, passes.
//
// The counts come from the browser (Memory.getDOMCounters), and they include elements that are off the page but still held by a script.

import { writeFileSync } from "node:fs";
import { join } from "node:path";

/* Refreshes done when each count is taken. */
export const POINTS = [5, 10, 15];
/* Growth allowed per refresh. A held panel is hundreds of elements. */
const MARGIN = { elements: 40, listeners: 8 };
const AT_ONCE = 3;
/* A refresh redraws only the panels within a screen height of the window (lazy-panels.js). In a window this tall that is all of them. */
const VIEWPORT = { width: 1280, height: 6000 };
/* The Refresh button re-reads only the shell on these routes (app.js isNoPollRoute), so they have nothing to measure. */
const NOT_REBUILT = ["#/triage", "#/query-tag-usage", "#/store-health", "#/perfcast"];

/** The counts that rose by more than the margin between every two points: [{ check, detail }]. */
export function rising(samples, points = POINTS) {
  const out = [];
  for (const key of Object.keys(MARGIN)) {
    const perRefresh = samples.slice(1).map((s, i) => (s[key] - samples[i][key]) / (points[i + 1] - points[i]));
    if (perRefresh.length >= 2 && perRefresh.every((n) => n > MARGIN[key])) {
      out.push({ check: key + "-rise", detail: `${samples.map((s) => s[key]).join(", ")} after ${points.join(", ")} refreshes: +${perRefresh.map((n) => Math.round(n)).join(" and +")} per refresh, allowed ${MARGIN[key]}` });
    }
  }
  return out;
}

/* Runs in the page: `times` refreshes, each started once the reads of the one before it have ended. The button's own disabled state follows
   the same reads up to a second late, so it is cleared here instead of waited for. */
async function refresh(times) {
  const { hasInFlightReads } = await import("/js/util.js");
  const frame = () => new Promise((res) => requestAnimationFrame(res));
  const idle = async () => {
    const until = Date.now() + 30000;
    /* A read can start another when it lands, and a panel is swapped in on the frame after its read: idle is a few quiet frames in a row. */
    for (let quiet = 0; quiet < 4; ) {
      if (Date.now() > until) throw new Error("the page's reads did not end in 30 s");
      await frame();
      quiet = hasInFlightReads() ? 0 : quiet + 1;
    }
  };
  for (let i = 0; i < times; i++) {
    await idle();
    const button = document.getElementById("page-refresh-now");
    button.disabled = false;
    button.click();
    if (!hasInFlightReads()) throw new Error("the Refresh button started no read");
  }
  await idle();
}

async function measure({ spec, baseUrl, settle, browser, sessionCookie, isPostgres }) {
  const context = await browser.newContext({ viewport: VIEWPORT });
  try {
    if (sessionCookie) await context.addCookies([{ name: "darling_web_session", value: sessionCookie, url: baseUrl }]);
    /* The page's own 60 s refresh would add to the count of refreshes. */
    await context.addInitScript(() => localStorage.setItem("darling.autoRefreshPaused", "1"));
    const page = await context.newPage();
    if (isPostgres) {
      /* As the walk does: the page starts no SQL Server reads that its fleet card then cancels (#8730). */
      await page.goto(baseUrl + "/js/viewer-local.js", { waitUntil: "domcontentloaded" });
      await page.evaluate(async (name) => (await import("/js/viewer-local.js")).rememberEngine(name, true), spec.server);
    }
    await page.goto(baseUrl + "/" + spec.hash, { waitUntil: "domcontentloaded" });
    await settle(page);
    const cdp = await context.newCDPSession(page);
    const samples = [];
    let done = 0;
    for (const point of POINTS) {
      await page.evaluate(refresh, point - done);
      done = point;
      /* The second collection frees what the first one's finalizers let go. */
      await cdp.send("HeapProfiler.collectGarbage");
      await cdp.send("HeapProfiler.collectGarbage");
      const c = await cdp.send("Memory.getDOMCounters");
      samples.push({ elements: c.nodes, listeners: c.jsEventListeners });
    }
    return samples;
  } finally {
    await context.close();
  }
}

export async function runMemory({ config, baseUrl, outDir, only, settle, browser, sessionCookie }) {
  const started = Date.now();
  const failures = [];
  const exempted = [];
  const rows = [];
  const chosen = config.pages.filter((p) => !only.length || only.includes(p.name));
  const skipped = chosen.filter((p) => NOT_REBUILT.some((r) => p.hash.startsWith(r))).map((p) => p.name);
  const queue = chosen.filter((p) => !skipped.includes(p.name));
  const one = async (spec) => {
    const arg = { spec, baseUrl, settle, browser, sessionCookie, isPostgres: !!spec.server && (config.postgresServers || []).includes(spec.server) };
    const text = (e) => String(e && e.message ? e.message : e).split("\n")[0];
    let samples;
    try {
      try {
        samples = await measure(arg);
      } catch (first) {
        samples = await measure(arg);
        console.log(`FLAKE memory ${spec.name}: failed once (${text(first)}), measured on the retry`);
      }
    } catch (e) {
      failures.push({ page: spec.name, check: "not-measured", detail: text(e) });
      return;
    }
    rows.push({ page: spec.name, samples });
    console.log(`memory ${spec.name.padEnd(24)} elements ${samples.map((s) => s.elements).join(", ")}  listeners ${samples.map((s) => s.listeners).join(", ")}`);
    for (const f of rising(samples)) {
      /* A page may be exempt, with the reason in pages.json ("memoryExempt": "..."). It is printed, never silent. */
      if (spec.memoryExempt) exempted.push({ page: spec.name, ...f, reason: spec.memoryExempt });
      else failures.push({ page: spec.name, ...f });
    }
  };
  await Promise.all(Array.from({ length: AT_ONCE }, async () => {
    while (queue.length) await one(queue.shift());
  }));
  const report = { points: POINTS, seconds: Number(((Date.now() - started) / 1000).toFixed(1)), rows, failures, exempted, skipped };
  writeFileSync(join(outDir, "memory-report.json"), JSON.stringify(report, null, 2));
  return report;
}
