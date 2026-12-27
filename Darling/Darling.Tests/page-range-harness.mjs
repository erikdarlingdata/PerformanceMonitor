/* Runs the pure parts of the single-read pages' time range code (#5562, lane L2b) under Node and prints one line of JSON:
   the collector interval a catalog serves for a collector (a per-server schedule row wins), the "collected every N minutes" note
   (shown below 3 samples, never widening the range), the rolling-only refusals (R5), the whole-hours window a held range gives a
   read, the Fleet Sweep timeline's trim to the exact range, and the PostgreSQL log page driven through its own picker (#13394).
       node page-range-harness.mjs <path to wwwroot/js>
   The whole js tree is copied into a scratch folder beside a package.json that marks it as an ES module (#5279). */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];
process.env.TZ = "UTC";
class FakeEl {
  constructor(tag, text) { this.tag = tag; this.children = []; this.attrs = {}; this.dataset = {}; this.style = {}; this.listeners = {}; this.parentNode = null; this.className = ""; this.value = ""; this.text = text == null ? "" : String(text); }
  get firstChild() { return this.children[0] || null; }
  appendChild(child) { child.parentNode = this; this.children.push(child); return child; }
  removeChild(child) { this.children = this.children.filter((c) => c !== child); child.parentNode = null; return child; }
  contains(other) { for (let n = other; n; n = n.parentNode) if (n === this) return true; return false; }
  setAttribute(name, value) { this.attrs[name] = String(value); }
  getAttribute(name) { return name in this.attrs ? this.attrs[name] : null; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  focus() {}
  set textContent(value) { this.children = []; this.text = String(value); }
  get textContent() { return this.text + this.children.map((c) => c.textContent).join(""); }
  fire(type, extra = {}) { for (const fn of this.listeners[type] || []) fn({ type, target: this, preventDefault() {}, stopPropagation() {}, ...extra }); }
  byClass(cls, found = []) { if (this.className.split(" ").includes(cls)) found.push(this); for (const c of this.children) c.byClass(cls, found); return found; }
}
globalThis.Node = FakeEl;
globalThis.document = {
  createElement: (tag) => new FakeEl(tag),
  createElementNS: (ns, tag) => new FakeEl(tag),
  createTextNode: (text) => new FakeEl("#text", text),
  addEventListener() {},
  removeEventListener() {},
};

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "page-range-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  const load = (...parts) => import(pathToFileURL(path.join(scratch, ...parts)).href);
  const pageRange = await load("page-range.js");
  const tr = await load("time-range.js");

  const MIN = 60000;
  const HOUR = 3600000;
  const catalog = (interval) => ({
    reads: [
      { name: "get_wait_trend", params: [{ name: "hours", collector: "wait_stats", collector_interval_minutes: interval, max_hours: 168 }] },
      { name: "get_cpu_utilization", params: [{ name: "hours", collector: "cpu_utilization", collector_interval_minutes: 1, max_hours: 168 }] },
      { name: "get_alert_history", params: [{ name: "hours", collector: null, collector_interval_minutes: null, max_hours: 2160 }] },
    ],
  });
  const out = {};

  out.interval = {
    waitStatsDefault: pageRange.collectorIntervalFromCatalog(catalog(1), "wait_stats") / MIN,
    waitStatsServerOverride: pageRange.collectorIntervalFromCatalog(catalog(5), "wait_stats") / MIN,
    unknownCollector: pageRange.collectorIntervalFromCatalog(catalog(1), "no_such"),
    noCollector: pageRange.collectorIntervalFromCatalog(catalog(1), null),
    noCatalog: pageRange.collectorIntervalFromCatalog(null, "wait_stats"),
  };

  const note = (spanMin, intervalMin) => tr.sampleIntervalNote(spanMin * MIN, intervalMin * MIN);
  out.note = {
    fiveMinutesAtFive: note(5, 5),
    fourteenMinutesAtFive: note(14, 5),
    fifteenMinutesAtFive: note(15, 5),
    fiveMinutesAtOne: note(5, 1),
    thirtyMinutesAtHour: note(30, 60),
    threeHoursAtHour: note(180, 60),
    noInterval: tr.sampleIntervalNote(5 * MIN, null),
  };

  const rolling = (spec, spanMs, minSpanMs, stepMs) => tr.rollingOnlyRefusal(spec, spanMs, minSpanMs, stepMs);
  out.rolling = {
    ok: rolling(tr.relativeSpec(24 * HOUR), 24 * HOUR),
    underAnHour: rolling(tr.relativeSpec(30 * MIN), 30 * MIN),
    fractionalHours: rolling(tr.relativeSpec(90 * MIN), 90 * MIN),
    calendar: rolling(tr.calendarSpec("yesterday"), 24 * HOUR),
    finished: rolling(tr.fixedSpec(0, 2 * HOUR), 2 * HOUR),
    since: rolling(tr.sinceSpec(0), 2 * HOUR),
    daysOk: rolling(tr.relativeSpec(30 * 24 * HOUR), 30 * 24 * HOUR, 24 * HOUR, 24 * HOUR),
    daysHours: rolling(tr.relativeSpec(36 * HOUR), 36 * HOUR, 24 * HOUR, 24 * HOUR),
    daysBelowFloor: rolling(tr.relativeSpec(12 * HOUR), 12 * HOUR, 24 * HOUR, 24 * HOUR),
  };

  const now = Date.parse("2026-10-08T12:00:00Z");
  const w = (spec) => pageRange.windowOfSpec(spec, now, "UTC");
  out.window = {
    thirtyMinutes: w(tr.relativeSpec(30 * MIN)),
    rolling: w(tr.relativeSpec(4 * HOUR)),
    finished: w(tr.fixedSpec(now - 26 * HOUR, now - 2 * HOUR)),
  };

  /* R9: a calendar period is exempt from the 5 minute floor and refused only at zero length (exactly midnight). */
  const today = (iso) => pageRange.windowResultOfSpec(tr.calendarSpec("today"), Date.parse(iso), "UTC");
  out.calendarFloor = {
    twoMinutesIn: today("2026-10-08T00:02:00Z"),
    atMidnight: today("2026-10-08T00:00:00Z"),
    typedUnderFloor: tr.resolveSpec(tr.relativeSpec(3 * MIN), now, "UTC").error.code,
  };

  /* A server's catalog is read once, kept until its time is up and then read again. The entry expires on lookup, not on a timer:
     a pending timer would keep this process (and a test waiting on it) alive for the whole time to live. */
  let catalogReads = 0;
  let clock = now;
  const realNow = Date.now;
  Date.now = () => clock;
  globalThis.fetch = async () => {
    catalogReads++;
    return { ok: true, status: 200, text: async () => JSON.stringify(catalog(1)) };
  };
  try {
    await pageRange.serverCatalog("SRV1");
    await pageRange.serverCatalog("SRV1");
    const afterTwoLookups = catalogReads;
    clock += 4 * MIN;
    await pageRange.serverCatalog("SRV1");
    const afterFourMinutes = catalogReads;
    clock += 2 * MIN;
    await pageRange.serverCatalog("SRV1");
    out.catalogTtl = { afterTwoLookups, afterFourMinutes, afterSixMinutes: catalogReads };
  } finally {
    Date.now = realNow;
  }

  const sweeps = await load("pages", "sweeps.js");
  const stamp = (minutesAgo) => ({ swept_at: new Date(now - minutesAgo * MIN).toISOString() });
  const trimmed = sweeps.timelineSweeps([stamp(5), stamp(20), stamp(50), { swept_at: "not a time" }], pageRange.windowOfSpec(tr.relativeSpec(30 * MIN), now, "UTC"));
  out.sweeps = { kept: trimmed.length, all: sweeps.timelineSweeps([stamp(5), stamp(500)], null).length };

  const jobs = await load("pages", "job-history.js");
  const runs = [{ run_time: new Date(now - 5 * MIN).toISOString() }, { run_time: new Date(now - 50 * MIN).toISOString() }, { run_time: "?" }];
  out.jobs = { kept: jobs.trimRunsToStart({ runs }, pageRange.windowOfSpec(tr.relativeSpec(30 * MIN), now, "UTC")).runs.length };

  /* #13394: the log page. A pick goes through the page's picker into the address, and the page the address then draws asks for exactly that range. */
  const logs = await load("pages", "pg-logs.js");
  const logsLink = await load("pages", "pg-logs-link.js");
  Date.now = () => clock;
  globalThis.location = { hash: "" };
  let asked = [];
  globalThis.fetch = async (url) => {
    const u = new URL(String(url), "http://viewer.test");
    if (u.pathname.startsWith("/api/read/get_pg_log")) asked.push({ read: u.pathname.slice("/api/read/".length), hours: Number(u.searchParams.get("hours")), asOf: u.searchParams.get("as_of"), from: u.searchParams.get("from") });
    return { ok: true, status: 200, text: async () => JSON.stringify(u.pathname === "/api/catalog" ? { reads: [] } : { status: "empty", message: "nothing" }) };
  };
  try {
    /* What the page at the current address asks for, as minutes back from its end, and the range its picker names. */
    const show = async () => {
      asked = [];
      const main = new FakeEl("main");
      logs.renderPgLogs(main, logsLink.pgLogsRoute(location.hash));
      const reads = asked;
      for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
      const windows = reads.map((a) => {
        const end = a.asOf ? Date.parse(a.asOf) : clock;
        return { read: a.read, minutes: (end - Math.max(end - a.hours * HOUR, a.from ? Date.parse(a.from) : 0)) / MIN, end: new Date(end).toISOString(), live: !a.asOf };
      });
      return { main, picker: main.byClass("trp-button")[0].textContent, windows, hash: location.hash };
    };
    const pick = (main, text) => {
      main.byClass("trp-button")[0].fire("click");
      const box = main.byClass("trp-text")[0];
      box.value = text;
      box.fire("input");
      box.fire("keydown", { key: "Enter" });
      return main.byClass("trp-button")[0].textContent;
    };
    const plain = ({ main, ...rest }) => rest;
    const picked = async (startHash, text) => {
      clock = now;
      location.hash = startHash;
      const named = pick((await show()).main, text);
      const drawn = await show();
      clock += 7 * MIN;
      return { named, moved: drawn.hash !== startHash, drawn: plain(drawn), later: plain(await show()) };
    };
    const oneHour = "#/pg-logs?server=pg&hours=1";
    out.logs = {
      five: await picked(oneHour, "5m"),
      fifteen: await picked(oneHour, "15m"),
      thirty: await picked(oneHour, "30m"),
      custom: await picked(oneHour, "2026-10-08 10:00 - 2026-10-08 10:30"),
      wholeHours: await picked(oneHour, "4h"),
    };
    clock = now;
    const at = async (hash) => { location.hash = hash; return plain(await show()); };
    location.hash = oneHour;
    pick((await show()).main, "30m");
    const step = { from: "2026-10-08T11:40:00.000Z", to: "2026-10-08T11:45:00.000Z" };
    out.logs.step = await at(logsLink.pgLogsHref({ ...logsLink.pgLogsRoute(location.hash), ...step }));
    out.logs.oldLink = await at("#/pg-logs?server=pg&hours=2&end=2026-10-08T09%3A00%3A00.000Z");
    out.logs.bare = await at("#/pg-logs?server=pg");
    out.logs.unreadable = await at("#/pg-logs?server=pg&range=nonsense");
    out.logs.tooLong = await at("#/pg-logs?server=pg&range=1mo");
  } finally {
    Date.now = realNow;
  }

  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
