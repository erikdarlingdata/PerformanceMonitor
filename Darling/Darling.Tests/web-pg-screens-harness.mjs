/* #12836: runs the shipped PostgreSQL web scripts on a small fake DOM and prints as one line of JSON what they draw. WebPgScreensTests starts it as
       node web-pg-screens-harness.mjs <path to the js folder> */
import path from "node:path";
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this._text = "";
    this.className = "";
    this.dataset = {};
    this.style = {};
  }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k]; }
  appendChild(c) { this.children.push(c); return c; }
  addEventListener() {}
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createElementNS: (_, t) => new FakeNode(t), createTextNode: (t) => new FakeText(t), addEventListener() {} };
globalThis.location = { hash: "#/server/a/timeline" };

const root = process.argv[process.argv.length - 1];
const load = (...parts) => import(pathToFileURL(path.join(root, ...parts)).href);
const { drawTimeline } = await load("pages", "server-tabs", "pg-timeline.js");
const { buildTimeline } = await load("pages", "server-tabs", "pg-timeline-model.js");
const { pgConnectionStatePoints, pgConnectionTrendSpecs, pgConnectionColumns } = await load("pages", "server-tabs", "pg-activity.js");
const vac = await load("pages", "server-tabs", "pg-vacuum.js");
const { windowFloorStrip, fmtMs, fmtBytes } = await load("util.js");

const T = (min) => new Date(Date.UTC(2026, 11, 20, 10, min, 0)).toISOString();
const data = (body) => ({ kind: "data", data: body });
const model = buildTimeline({
  checkpoints: data({ points: [{ collection_time: T(0), checkpoints_timed: 1, checkpoints_requested: 2 }, { collection_time: T(5), checkpoints_timed: 2, checkpoints_requested: 1 }] }),
  server: data({ points: [{ collection_time: T(0), temp_bytes_per_second: 0 }, { collection_time: T(5), temp_bytes_per_second: 3000000 }] }),
}, null);
const { node } = drawTimeline(model, { from: Date.parse(T(0)), to: Date.parse(T(5)) }, 800, null);
const strip = (key) => node.children.find((g) => g.attrs["data-strip"] === key);
const checkpoints = strip("checkpoints").children;
const legend = checkpoints.filter((n) => n.attrs.class === "strip-readout").map((n) => ({ label: n.textContent, color: n.style.fill || null }));
const lines = checkpoints.filter((n) => n.tag === "polyline").map((n) => n.attrs.stroke);
const tempAxis = strip("temp").children.filter((n) => n.attrs.class === "axis").map((n) => n.textContent);

const point = (active, idle) => ({ collection_time: T(0), active, idle, idle_in_transaction: 1, hidden: 0, other: 0 });
const ceilingOf = (points) => pgConnectionStatePoints({ usable_ceiling: 1000, points }).map((p) => p.usable_ceiling ?? null);
const [states, sessions] = pgConnectionTrendSpecs({ label: "last 7 days" });

const note = { window_truncated: true, data_start_utc: T(0), truncation_note: "Partial window: this panel's data starts at X." };
const longest = pgConnectionColumns("user").find((c) => c.key === "max_state_seconds");

console.log(JSON.stringify({
  legend,
  lines,
  tempAxis,
  tempTop: fmtBytes(5000000),
  ceilingFar: ceilingOf([point(5, 10), point(8, 9)]),
  ceilingNear: ceilingOf([point(5, 10), point(100, 400)]),
  caption: states.subtitleFrom?.({ usable_ceiling: 1000 }) ?? null,
  stateNote: windowFloorStrip(note, states)?.textContent ?? null,
  sessionNote: windowFloorStrip(note, sessions)?.textContent ?? null,
  longest: longest.display?.({ max_state_seconds: 129600 }) ?? null,
  longestExpected: fmtMs(129600000),
  longestSort: longest.sortValue?.({ max_state_seconds: 129600 }) ?? null,
  basis: vac.pgVacuumAdviceBasis?.({ recommendations: { basis: "statistics views only." } }) ?? null,
  noBasis: vac.pgVacuumAdviceBasis?.({}) ?? null,
}));
