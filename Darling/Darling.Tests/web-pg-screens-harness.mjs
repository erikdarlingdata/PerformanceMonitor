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
    const set = new Set();
    this.classList = { add: (c) => set.add(c), remove: (c) => set.delete(c), toggle: (c, on) => (on ? set.add(c) : set.delete(c)), contains: (c) => set.has(c) };
  }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); return c; }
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
const { windowFloorStrip, fmtMs } = await load("util.js");

const T = (min) => new Date(Date.UTC(2026, 11, 20, 10, min, 0)).toISOString();
const data = (body) => ({ kind: "data", data: body });
const model = buildTimeline({
  checkpoints: data({ points: [{ collection_time: T(0), checkpoints_timed: 1, checkpoints_requested: 2 }, { collection_time: T(5), checkpoints_timed: 2, checkpoints_requested: 1 }] }),
  server: data({ points: [{ collection_time: T(0), temp_bytes_per_second: 0 }, { collection_time: T(5), temp_bytes_per_second: 3000000 }] }),
}, null);
const { node } = drawTimeline(model, { from: Date.parse(T(0)), to: Date.parse(T(5)) }, 800, null);
const strip = (key) => node.children.find((g) => g.attrs["data-strip"] === key);
const tempAxis = strip("temp").children.filter((n) => n.attrs.class === "axis").map((n) => n.textContent);

const point = (active, idle) => ({ collection_time: T(0), active, idle, idle_in_transaction: 1, hidden: 0, other: 0 });
const ceilingOf = (points) => pgConnectionStatePoints({ usable_ceiling: 1000, points }).map((p) => p.usable_ceiling ?? null);
const [states, sessions] = pgConnectionTrendSpecs({ label: "last 7 days" });

const note = { window_truncated: true, data_start_utc: T(0), truncation_note: "Partial window: this panel's data starts at X." };
const longest = pgConnectionColumns("user").find((c) => c.key === "max_state_seconds");

/* #12844: the PgBouncer panels. Only fetch is a stand-in for the not-collected reply. */
const { pgBouncerSpecs, pgBouncerIntro } = await load("pages", "server-tabs", "pg-bouncer.js");
const { fanout } = await load("pages", "server-tabs", "shared.js");
globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify({ status: "not_collected", message: "No PgBouncer address is set.", hints: null }) });
const specs = pgBouncerSpecs({ label: "last 24 hours", hours: 24 });
const hiddenPanels = fanout("get_pg_bouncer", { server: "a", hours: 24 }, specs);
await new Promise((resolve) => setTimeout(resolve, 50));
/* The same panels over an answer whose newest run failed, with cut lists, a shared port and no client. */
globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify({
  server: "a", hours_back: 24, collected_at: T(0), stale: false, waiting: [],
  newest_failure: { status: "precondition", note: "failure line", message: "failure detail", failed_at: T(5) },
  last_error: null, last_error_read_failed: true,
  consoles: [{ address: "x:6432", status: "ok" }], pools_total: 40, pools: [{ address: "x:6432", database: "one" }],
  traffic_total: 30, traffic_omitted: { addresses: ["y:6432"], note: "shared port", message: "shared detail" }, traffic: [{ address: "x:6432", database: "one" }],
  clients_collected_at: T(0), clients_truncated: true, groups_total: 0, clients: [],
}) });
const failedPanels = fanout("get_pg_bouncer", { server: "a", hours: 24 }, specs, pgBouncerIntro);
await new Promise((resolve) => setTimeout(resolve, 50));
const introText = (data) => (pgBouncerIntro.when(data) ? pgBouncerIntro.strip(data).textContent : null);
const failure = { note: "failure line", message: "failure detail" };
const oneProcess = { addresses: ["x:6432"], note: "one process line", message: "one process detail" };
const [, , pools, traffic, clients] = specs;
const col = (spec, key) => spec.columns.find((c) => c.key === key);
const waitClass = (clients_waiting, max_wait_ms) => col(pools, "max_wait_ms").cellClass({ clients_waiting, max_wait_ms });
const headings = (spec, addresses) => (spec.columnsFrom({ consoles: addresses.map((address) => ({ address })) })).map((c) => c.label)[0];

console.log(JSON.stringify({
  bouncerShown: hiddenPanels.map((p) => p.style.display),
  bouncerFailed: failedPanels.map((p) => p.textContent),
  bouncerIntros: [introText({}), introText({ one_process_only: oneProcess }), introText({ newest_failure: failure, one_process_only: oneProcess })],
  bouncerModes: [col(pools, "pool_mode").display({ pool_mode: "session", paused: true }), col(pools, "pool_mode").display({ pool_mode: "transaction", paused: false })],
  bouncerWaits: [waitClass(1, 10000), waitClass(1, 9999), waitClass(0, 20000)],
  bouncerStates: [col(clients, "state").display({ is_other: true, state: null }), col(clients, "state").display({ is_other: false, state: "active" })],
  bouncerFirst: [pools, traffic, clients].map((s) => [headings(s, ["x:6432"]), headings(s, ["x:6432", "y:6432"])]),
  tempAxis,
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
