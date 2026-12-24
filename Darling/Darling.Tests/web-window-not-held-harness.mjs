/* #12933: runs the web dashboard's real read and empty-answer path (util.js readTool, shared.js fanout, momentStat, the timeline's marker rows)
   on a small fake DOM, with fetch answering each shape the server sends for a window it holds, partly holds or does not hold, and prints what
   each panel drew as one line of JSON. WebWindowNotHeldBehaviourTests starts it as
       node web-window-not-held-harness.mjs <path to the js folder>
   Only the DOM and fetch are stand-ins. */
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.parent = null;
    this._text = "";
    this.className = "";
    this.dataset = {};
    this.style = {};
    const set = new Set();
    this.classList = { add: (c) => set.add(c), remove: (c) => set.delete(c), toggle: (c, on) => (on ? set.add(c) : set.delete(c)), contains: (c) => set.has(c) };
  }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === "class") this.className = String(v); }
  getAttribute(k) { return this.attrs[k]; }
  appendChild(c) { c.parent = this; this.children.push(c); return c; }
  get firstChild() { return this.children[0] || null; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; return c; }
  addEventListener() {}
  findAll(pred, out = []) { if (pred(this)) out.push(this); this.children.forEach((c) => c.findAll(pred, out)); return out; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createElementNS: (_ns, t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/server/a/vacuum" };

const root = process.argv[2];
const load = (path) => import(pathToFileURL(root + path).href);
const { fanout } = await load("/pages/server-tabs/shared.js");
const { momentStat } = await load("/pages/server-tabs/pg-overview.js");
const { buildTimeline } = await load("/pages/server-tabs/pg-timeline-model.js");
const { readTool } = await load("/util.js");

const at = "2026-01-05T00:00:00Z";
const noData = "The store holds no data for this window: this panel's data starts at effective_start (see hints), after the window ends.";
const nothingRead = "Nothing was read for this window.";
const partNote = "Only the newer part of the window was read.";
const finding = "Looked and found nothing.";
const part = { window_truncated: true, effective_start: at, truncation_note: partNote };
const toolPart = { ...part, truncation_note: "The tool's own words for the newer part." };
/* Each shape, for a read that answers with a finding (no message) and for one that answers with a message. */
const answers = (words) => ({
  /* The web's own answer for a window that ends before the data starts: its message and hints on the tool's answer. */
  pastWindow: { status: "empty", ...words, message: noData, hints: { effective_start: at } },
  /* The tool's answer for a window with no kept collection (a gap). */
  nothingKept: { status: "empty", ...words, hints: { window_truncated: true, truncation_note: nothingRead } },
  /* The same range once the service says "unavailable" for it (#12948). */
  nothingWatched: { status: "unavailable", ...words, message: nothingRead, hints: { window_truncated: true, window_state: "every_run_failed", truncation_note: nothingRead } },
  /* The web adds its note at the top level of a partly held answer. */
  partly: { status: "empty", ...words, hints: toolPart, ...part },
  held: { status: "empty", ...words, hints: { window_truncated: false, effective_start: at } },
});

let reply;
globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify(reply) });
const settle = () => new Promise((resolve) => setTimeout(resolve, 50));
const bodies = (panels) => panels.map((p) => p.findAll((n) => String(n.className).includes("panel-body"))[0].textContent);

const stats = [{ key: "holder.age", label: "Age" }];
const horizon = [
  { title: "What Holds the Horizon", viz: "stat", stats, emptyLine: true, windowNote: false, emptyText: "Nothing held the horizon." },
  { title: "Horizon Holders", viz: "table", rowsKey: "holders", columns: [{ key: "pid", label: "Pid" }], emptyText: "No holder to list." },
];
const sessions = [
  { title: "Sessions Holding a Transaction Open", viz: "stat", stats, emptyWins: true, emptyText: "No session held one." },
  { title: "By Session", viz: "table", rowsKey: "sessions", columns: [{ key: "pid", label: "Pid" }], emptyWins: true, emptyText: "No sessions to list." },
];

const out = {};
let run = 0;
for (const [name, body] of Object.entries(answers({ finding }))) {
  reply = body;
  const params = { server: "example-pg-01", hours: 24 };
  const pair = fanout("get_probe_horizon_" + ++run, params, horizon);
  const tile = momentStat("xmin Horizon", "get_probe_tile_" + run, params, stats, "last 24 hours", 1, "Nothing held the horizon.");
  const blocking = await readTool("get_probe_blocking_" + run, params);
  await settle();
  const row = buildTimeline({ blocking }, { windowStart: 0, windowEnd: 3600000 }).rows.find((m) => m.key === "blocking");
  out[name] = { horizon: bodies(pair), tile: bodies([tile])[0], blockingRow: row.note };
}
for (const [name, body] of Object.entries(answers({ message: "No session, in the tool's words." }))) {
  reply = body;
  const pair = fanout("get_probe_sessions_" + ++run, { server: "example-pg-01", hours: 24 }, sessions);
  await settle();
  out[name].sessions = bodies(pair);
}

/* #12948: every place that says "nothing happened" in its own words, over each answer of the watched-range rule. An empty reply carries the
   fields under `hints`, and a data reply carries them at its top level (get_blocking_stats: per arm, under `windows`). */
const { VIZ } = await load("/panels.js");
await load("/pages/system-events-charts.js");
const { buildStrips } = await load("/pages/overview-strips.js");
const { sectionCard } = await load("/pages/query-tag-usage.js");
const { renderFindings } = await load("/pages/analysis-findings.js");
const { seriesTrendPanel } = await load("/pages/server-tabs/shared.js");
const { fileIoPanel } = await load("/pages/server-tabs/sql-io.js");
const { SERVER_TABS } = await load("/pages/server-tabs.js");
const { READ_FIELDS } = await load("/read-fields.js");

const judged = {
  held: { window_truncated: false, window_state: "all_clear", effective_start: at },
  partway: { window_truncated: true, window_state: "partly_watched", effective_start: at, effective_end: "2026-01-05T06:00:00Z",
    truncation_note: "Only 2026-01-05T00:00:00Z to 2026-01-05T06:00:00Z was watched, and nothing was found in it. The longest gap in it is 2026-01-05T01:00:00Z to 2026-01-05T03:00:00Z." },
  failed: { window_truncated: true, window_state: "every_run_failed",
    truncation_note: "The deadlocks collector ran 24 times in this range and no run succeeded (last: PERMISSION_ERROR at 2026-01-05T06:00:00Z), so nothing was watched." },
  purged: { window_truncated: true, window_state: "not_held", truncation_note: "The deadlocks collector ran in this range, but its rows are no longer stored." },
};
const line = { rowsKey: "trend", xKey: "time", series: [{ key: "count", label: "Count" }], emptyText: "ALLCLEAR" };
const zeros = [{ time: at, count: 0 }, { time: "2026-01-05T01:00:00Z", count: 0 }];
const params = { server: "example-01", hours: 24 };
const io = [{ time: at, file_name: "a", database_name: "d", file_type: "ROWS", avg_read_latency_ms: 4, avg_write_latency_ms: null, read_mb_per_sec: 1, write_mb_per_sec: null }];
const claims = {};
for (const [name, fields] of Object.entries(judged)) {
  const empty = { status: "empty", message: "Tool words.", hints: fields };
  const read = { kind: "empty", status: "empty", message: "Tool words.", hints: fields, data: empty };
  const good = { kind: "empty", status: "empty", message: "Tool words.", hints: judged.held, data: { ...empty, hints: judged.held } };
  const strip = (reads) => { const b = buildStrips(reads).find((s) => s.key === "blocking"); return b.note + (b.noteDetail ? " | " + b.noteDetail : ""); };
  const row = {
    zeroPoints: VIZ.line({ trend: [], ...fields }, line).textContent,
    arm: VIZ.line({ trend: [], windows: { blocking: judged.held, deadlocks: fields } }, { ...line, floorKey: "windows.deadlocks" }).textContent,
    allZero: VIZ.line({ trend: zeros, ...fields }, { ...line, allZeroText: "ALLCLEAR" }).textContent,
    counter: VIZ.healthCounter({ entries: zeros, ...fields }, { ...line, rowsKey: "entries", zeroText: "ALLCLEAR" }).textContent,
    stat: VIZ.stat({ ...fields }, { stats, emptyText: "ALLCLEAR" }).textContent,
    stripBlocking: strip({ blocking: read, deadlocks: good }),
    stripDeadlocks: strip({ blocking: good, deadlocks: read }),
    tagSection: sectionCard({ name: "waits", title: "Waits" }, { status: "empty", ...fields }, () => {}, "ALLCLEAR").textContent,
    findings: renderFindings("example-01", { kind: "data", data: { findings: [], ...fields } }).filter(Boolean).map((n) => n.textContent).join(""),
  };
  reply = empty;
  /* One read each: a second panel over one read points at the first. */
  const own = [
    { title: "Wins", ...line, viz: "line", emptyWins: true },
    { title: "Line", ...line, viz: "stat", stats, emptyLine: true },
  ].flatMap((spec) => fanout("get_probe_own_" + ++run, params, [spec]));
  await settle();
  [row.wins, row.plainLine] = bodies(own);
  reply = { series: [{ file_label: "a", trend: io }], trend: io, ...fields };
  const charts = [seriesTrendPanel("example-01", { hours: 24, label: "last 24 hours" }, "file_io_throughput"), fileIoPanel("example-01", { hours: 24, label: "last 24 hours" })];
  await settle();
  row.ioCharts = charts.map((c) => c.textContent).join(" ");
  /* get_blocking_stats answers for two collectors, each window with its own state and note. */
  const own2 = { state: fields.window_state, note: fields.truncation_note || null };
  const clear = { state: "all_clear", note: null };
  const stats2 = (blocking, deadlocks) => ({ blocking_duration: [], deadlock_severity: [], windows: { blocking, deadlocks } });
  reply = stats2(clear, own2);
  const tab = SERVER_TABS.find((t) => t.id === "blocking").build("example-01", { hours: 24, label: "last 24 hours" });
  await settle();
  const severity = (Array.isArray(tab) ? tab : [tab]).flatMap((n) => n.findAll((p) => / panel |^panel | panel$|^panel$/.test(String(p.className))));
  row.deadlockSeverity = severity.find((p) => p.textContent.startsWith("Deadlock Severity")).textContent;
  const fieldsOf = READ_FIELDS.get_blocking_stats;
  row.tileLine = VIZ.line(stats2(own2, clear), { ...fieldsOf.line, read: "get_blocking_stats" }).textContent;
  row.tileTable = VIZ.table(stats2(own2, clear), { ...fieldsOf.table, read: "get_blocking_stats" }).textContent;
  claims[name] = row;
}
out.claims = claims;
const more = await load("/util.js");
out.reasons = {
  gate: more.claimBlockedBy({ kind: "empty", status: "not_collected", message: "Not on this engine.", data: { status: "not_collected" } }),
  finding: more.claimBlockedBy({ kind: "data", data: { status: "empty", finding: "Tool finding." } }),
  unknown: more.claimBlockedBy({ kind: "data", data: { status: "empty", finding: "Nothing held it.", hints: { window_state: "unknown", window_truncated: false } } }),
};
console.log(JSON.stringify(out));
process.exit(0);
