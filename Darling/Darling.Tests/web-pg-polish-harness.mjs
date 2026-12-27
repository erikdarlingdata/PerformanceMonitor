/* #12898: runs the shipped PostgreSQL web scripts on a small fake DOM and prints as one line of JSON what they draw. WebPgPolishTests starts it as
       node web-pg-polish-harness.mjs <path to wwwroot/js> */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this._text = ""; this.className = ""; this.dataset = {}; this.style = {}; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  set text(v) { this.textContent = v; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k] ?? null; }
  appendChild(c) { this.children.push(c); return c; }
  append(...c) { this.children.push(...c); }
  addEventListener() {}
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = String(t); } }
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createElementNS: (_, t) => new FakeNode(t), createTextNode: (t) => new FakeText(t), addEventListener() {} };
globalThis.location = { hash: "#/server/a/timeline" };
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };

/* The service serves mcp-tool-names.js from its registry; a copy of the scripts carries the names these cells use. */
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "pg-polish-"));
const load = (...parts) => import(pathToFileURL(path.join(scratch, ...parts)).href);
let timeline, model, overview, vacuum, activity, panels;
try {
  fs.cpSync(process.argv[process.argv.length - 1], scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(path.join(scratch, "mcp-tool-names.js"),
    'export const MCP_REGISTERED_TOOL_NAMES = ["get_pg_index_usage", "get_pg_wraparound_tables", "get_pg_xmin_horizon"];');
  timeline = await load("pages", "server-tabs", "pg-timeline.js");
  model = await load("pages", "server-tabs", "pg-timeline-model.js");
  overview = await load("pages", "overview-strips.js");
  vacuum = await load("pages", "server-tabs", "pg-vacuum.js");
  activity = await load("pages", "server-tabs", "pg-activity.js");
  panels = await load("panels.js");
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}

const find = (node, pred, out = []) => { if (pred(node)) out.push(node); node.children.forEach((c) => find(c, pred, out)); return out; };
const T0 = Date.UTC(2026, 11, 20, 10, 0, 0);
const envelope = (status, message) => ({ kind: "empty", status, message, data: { status, message } });

/* Rows and strips whose read looked and found nothing, beside ones whose read could not look. */
const built = model.buildTimeline({
  deadlocks: envelope("empty", "No deadlock was reported. Four different things produce that."),
  events: envelope("unavailable", "The collector did not run."),
  logs: envelope("precondition", "Log capture needs a setup step."),
  cpu: envelope("empty", "No CPU sample was stored for this server."),
  server: envelope("not_collected", "This server does not collect server counters."),
  config: { ...envelope("empty", "No parameter changed in the part of the window the store holds."), hints: { window_truncated: true } },
  blocking: { kind: "data", data: { status: "empty", finding: "No capture held a blocked session." } },
  vacuum: envelope("empty", "No log event in that family was stored."),
}, null);
const row = (k) => built.rows.find((r) => r.key === k);
/* One checkpoint sample beside a server trend whose collector did not run: nothing was measured, so no restart count. */
const unmeasured = model.buildTimeline({
  checkpoints: envelope("empty", "Only one snapshot exists, so this is too early rather than quiet."),
  server: envelope("unavailable", "The collector did not run."),
}, null);
const strip = (k) => built.strips.find((s) => s.key === k);
const drawn = timeline.drawTimeline(built, { from: T0, to: T0 + 3600000 }, 900, null).node;
const noneText = (attr, key) => {
  const g = find(drawn, (n) => n.attrs[attr] === key)[0];
  const none = find(g, (n) => n.attrs.class === "strip-none")[0];
  return { shown: none._text, hover: find(none, (n) => n.tag === "title")[0].textContent };
};

/* Every time axis at several widths and spans: each label's box from its anchor and its text, 6.6 px a character (the page's own estimate). */
const boxes = (root) => find(root, (n) => n.tag === "g" && n.attrs.class === "axis").at(-1).children.map((lab) => {
  const w = lab.textContent.length * 6.6;
  const x = Number(lab.attrs.x);
  const anchor = lab.attrs["text-anchor"];
  const left = anchor === "start" ? x : anchor === "end" ? x - w : x - w / 2;
  return { left, right: left + w };
});
const touching = [];
const counts = [];
for (const width of [330, 520, 800, 1000, 1400, 1900]) {
  for (const hours of [1, 24, 168, 720]) {
    const domain = { from: T0, to: T0 + hours * 3600000 };
    for (const [name, root] of [
      ["timeline", timeline.drawTimeline(built, domain, width, null).node],
      ["overview", overview.drawStrips(overview.buildStrips({}), domain, width, null).node],
    ]) {
      const list = boxes(root);
      counts.push(list.length);
      if (list.some((b, i) => i > 0 && b.left < list[i - 1].right + 2)) touching.push(name + " " + width + "px " + hours + "h");
    }
  }
}

const table = (rows, columns) => panels.VIZ.table({ rows }, { viz: "table", rowsKey: "rows", columns, emptyText: "none" });
const cells = (node) => find(node, (n) => n.tag === "td").map((n) => n.textContent);
const advice = cells(table([{ summary: "Review its unused indexes (get_pg_index_usage)." }], vacuum.PG_VACUUM_ADVICE_COLUMNS));
const finding = cells(table([{ finding: "Check get_pg_xmin_horizon for the holder." }], [vacuum.PG_SESSION_STATE_COLUMNS.find((c) => c.key === "finding")]));

const none = { sessions: null, sessions_abandoned: null, sessions_fatal: null, sessions_killed: null };
const note = (rows) => activity.pgSessionEndingNote?.({ databases: rows }) ?? null;

console.log(JSON.stringify({
  deadlocks: noneText("data-row", "deadlocks"),
  config: noneText("data-row", "config"),
  blocking: noneText("data-row", "blocking"),
  vacuum: noneText("data-row", "autovacuum"),
  events: row("events").note,
  logs: row("logs").note,
  cpu: noneText("data-strip", "cpu"),
  restarts: unmeasured.rows.find((r) => r.key === "restarts").note,
  tps: strip("tps").note,
  touching,
  fewest: Math.min(...counts),
  advice,
  finding,
  noSample: note([{ ...none, tup_returned: null }]),
  noCounters: note([{ ...none, tup_returned: 5 }]),
  someFigures: note([{ ...none, tup_returned: 5 }, { ...none, sessions: 0, tup_returned: 5 }]),
  noRows: note([]),
  cloudStopped: activity.cloudEventsNoteShort({ provider: "AWS", events: [{}], events_note: "Events after the last read are not here yet: AWS refused. Grant it." }),
  cloudStoppedOnAzure: activity.cloudEventsNoteShort({ provider: "Azure", events: [{}], events_note: "Events after the last read are not here yet: Azure refused. Grant it." }),
  /* #13399 */
  distinct: [1200, -0.25].map((n_distinct) => activity.PG_COLUMN_STATS_COLUMNS.find((c) => c.key === "n_distinct").display({ n_distinct })),
  signals: [12, 0.4].map((value) => activity.PG_INSTANCE_SIGNAL_COLUMNS.find((c) => c.key === "value").display({ metric: "m", unit: "Count", value })),
  repeatedNote: activity.pgClusterNote({ cluster_members: [{ member_id: "a" }], cluster_note: "raw" }, activity.pgClusterMembersNoteShort),
  emptyNote: activity.pgClusterNote({ cluster_members: [], cluster_note: "raw" }, activity.pgClusterMembersNoteShort),
  cloudReading: activity.cloudEventsNoteShort({ provider: "AWS", events: [{}], events_note: null }),
  cloudMaintenance: activity.cloudMaintenanceNoteShort({ provider: "AWS", pending_maintenance: [], pending_note: "pending_maintenance is NOT read. AWS refused. Grant it." }),
  cloudMaintenanceRefused: activity.cloudMaintenanceNoteShort({ provider: "AWS", pending_maintenance: [], pending_note: "pending_maintenance is NOT read: the run that stored this snapshot ended as PERMISSIONS at 2026-12-25T10:00:00Z. The role lacks it. AWS said: no." }),
  /* #13345: a refused past range, after a later run read well. */
  cloudRefusedRange: [["cloudInstancesNoteShort", "cluster_members", "cluster_note"], ["cloudMaintenanceNoteShort", "pending_maintenance", "pending_note"]].map(([short, rows, note]) =>
    activity[short]({ provider: "AWS", [rows]: [], [note]: "The instance_cloud_state collector ran 4 times in this range and no run finished its read, so nothing was watched. The last run in this range read nothing: AWS refused. Grant it." })),
  /* #13345: the short notes of the four cloud panels and of the events panels, for ranges that were not watched. */
  cloudShortNotes: [
    ...[["cloudEventsNoteShort", "events", "events_note", "instance_cloud_events"], ["cloudMetricsNoteShort", "instance_signals", "signals_note", "instance_cloud_metrics"],
      ["cloudInstancesNoteShort", "cluster_members", "cluster_note", "instance_cloud_state"]].map(([short, rows, note, collector]) =>
      activity[short]({ provider: "AWS", [rows]: [], [note]: "The " + collector + " collector did not run in this range, so nothing was watched." })),
    activity.cloudMaintenanceNoteShort({ provider: "AWS", pending_maintenance: [], pending_note: "The instance_cloud_state collector did not run in this range, so nothing was watched." }),
    activity.cloudEventsNoteShort({ provider: "AWS", events: [], events_note: null, failed_run_note: "The newest failed run of the pg_instance_events collector in this window ended as ERROR." }),
    activity.eventsEmptyText("None.")({ hints: { failed_run_note: "The newest failed run of the pg_instance_events collector in this window ended as ERROR." } }),
  ],
  cloudMaintenanceFailed: activity.cloudMaintenanceNoteShort({ provider: "AWS", pending_maintenance: [], pending_note: "pending_maintenance is NOT read: the run that stored this snapshot ended as ERROR at 2026-12-25T10:00:00Z (error class Throttling). An empty list here is not 'nothing is queued'." }),
}));
