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
console.log(JSON.stringify(out));
process.exit(0);
