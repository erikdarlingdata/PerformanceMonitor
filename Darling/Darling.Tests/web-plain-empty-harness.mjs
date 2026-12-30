/* #7410: runs the web dashboard's real empty-reply path (wwwroot/js/panels.js panelEmptyStrip, VIZ.stat, util.js plainEmptyStrip and
   fmtMbFit) on a small fake DOM and prints what it drew as one line of JSON. WebPlainEmptyMessageBehaviourTests starts it as
       node web-plain-empty-harness.mjs <path to the js folder>
   Only the DOM is a stand-in. */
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
const { panelEmptyStrip, VIZ } = await import(pathToFileURL(root + "/panels.js").href);
const { applyFormat, emptyMessageText } = await import(pathToFileURL(root + "/util.js").href);
const { fanout } = await import(pathToFileURL(root + "/pages/server-tabs/shared.js").href);

const longMessage =
  "The pg_buffer_usage collector is running against example-pg-01 but the PostgreSQL extension it reads is not installed there: " +
  "its last run was recorded as a named non-fatal skip, so nothing from the buffer cache is being stored. relation \"pg_buffercache\" does not exist (SQLSTATE 42P01). " +
  "The stored sentence names the extension and the database to create it in.";

const describe = (strip) => {
  const details = strip.findAll((n) => n.tag === "details");
  const summaries = strip.findAll((n) => n.tag === "summary");
  const bodies = strip.findAll((n) => String(n.className).includes("disc-body"));
  return {
    cls: strip.className,
    text: strip.textContent,
    hasDetails: details.length,
    summary: summaries.length ? summaries[0].textContent : null,
    detailBody: bodies.length ? bodies[0].textContent : null,
  };
};

const out = {};
out.message = longMessage;
out.extension = describe(panelEmptyStrip({}, {
  kind: "empty", status: "precondition", message: longMessage,
  hints: { reason: "extension_missing", collector: "pg_buffer_usage", extensions: ["pg_buffercache"], restart_required: false },
}));
out.extensionRestart = describe(panelEmptyStrip({}, {
  kind: "empty", status: "precondition", message: longMessage,
  hints: { reason: "extension_missing", extensions: ["pg_qualstats"], restart_required: true },
}));
out.panelOwnLine = describe(panelEmptyStrip({ extensionMissingLine: "pg_stat_kcache is not installed on this server, so per-query OS CPU is not collected." }, {
  kind: "empty", status: "precondition", message: longMessage,
  hints: { reason: "extension_missing", extensions: ["pg_stat_kcache"], restart_required: true },
}));
out.sourceUnreadable = describe(panelEmptyStrip({}, {
  kind: "empty", status: "precondition", message: longMessage, hints: { reason: "source_unreadable", collector: "pg_column_stats" },
}));
/* #13734: two setup states that are no missing extension, live and past. */
for (const reason of ["performance_insights_off", "auto_explain_not_loaded"]) {
  const shown = (past_range) => describe(panelEmptyStrip({ extensionMissingLine: "An extension is not installed." }, {
    kind: "empty", status: "precondition", message: longMessage, hints: { reason, extensions: [], past_range },
  }));
  out[reason] = shown(false);
  out[reason + "_past"] = shown(true);
}
/* #13447: a range that is over tells its cause in the past. */
out.pastSourceUnreadable = describe(panelEmptyStrip({}, {
  kind: "empty", status: "precondition", message: longMessage, hints: { reason: "source_unreadable", collector: "pg_column_stats", past_range: true },
}));
out.planCapture = describe(panelEmptyStrip({}, {
  kind: "empty", status: "precondition", message: "This server cannot capture execution plans yet. Unsatisfied precondition(s): capture_threshold = -1 | extension_available = false",
  hints: { reason: "plan_capture_not_ready", unsatisfied_count: 2 },
}));
/* #13641: the three plan capture answers for a range that is over, each beside the present form and the reply with no reason. */
for (const [key, status, reason] of [["PlanNotReady", "precondition", "plan_capture_not_ready"], ["PlanNotKnown", "unavailable", "plan_capture_not_known"], ["PlanLimit", "not_collected", "plan_attribution_engine_limit"]]) {
  const shown = (hints) => describe(panelEmptyStrip({}, { kind: "empty", status, message: longMessage, hints }));
  out["past" + key] = shown({ reason, past_range: true });
  out["present" + key] = shown({ reason });
  out["plain" + key] = shown(null);
}
/* #8912: Aurora cannot put the query id in log_line_prefix, so the plan grid says it is an engine limit and not a setting. */
out.planAttributionLimit = describe(panelEmptyStrip({}, {
  kind: "empty", status: "not_collected", message: "Plan attribution is an engine limit on Aurora PostgreSQL, not a setting you can change. The long text for a client.",
  hints: { reason: "plan_attribution_engine_limit" },
}));
/* A reply with no structured reason keeps its own text, with nothing behind a click. */
out.noReason = describe(panelEmptyStrip({}, { kind: "empty", status: "empty", message: "No query statistics in this window.", hints: null }));
out.unknownReason = describe(panelEmptyStrip({}, { kind: "empty", status: "empty", message: "Plain text.", hints: { reason: "something_new" } }));
/* A panel's agreed sentence (emptyWins) still replaces an empty reply's message. */
out.emptyWins = describe(panelEmptyStrip({ emptyWins: true, emptyText: "No deadlocks." }, { kind: "empty", status: "empty", message: "Long tool text about deadlocks.", hints: null }));

/* #12805: a long message is one sentence per status, with the whole text behind "More detail". */
{
  const never = "No Waiting Tasks collector run has ever been recorded for example-sql-01, so nothing has been collected yet and this is not an all-clear: there is nothing to read.";
  const quiet = "No deadlock was recorded for example-sql-01 in the last 4 hours. 48 collector runs did execute over this window, so this is a genuine all-clear rather than missing data: see hints.captures.";
  const lossy = "No deadlock was recorded for example-sql-01 in the last 4 hours. 48 collector runs did execute over this window, but the ring buffer lost events before they were collected, so the window is incomplete.";
  const strip = (status, message, desc, hints) => describe(panelEmptyStrip(desc || {}, { kind: "empty", status, message, hints: hints || null }));
  const panel = { emptyText: "No deadlocks in this window." };
  out.longMessages = { never, quiet, lossy };
  out.longUnavailable = strip("unavailable", never, panel);
  out.longEmpty = strip("empty", quiet, panel);
  out.longEmptyNoText = strip("empty", quiet);
  /* #13185: a range outside the data, with the service's one sentence in front of the read's own long text. */
  const added = "This server was added on 2026-01-05 00:00:00 UTC, after this range, so nothing was watched.";
  const range = { window_truncated: true, window_state: "not_watched", truncation_note: added, range_line: added };
  out.rangeLine = strip("unavailable", added + " " + never, panel, range);
  out.rangeLineWins = strip("unavailable", added + " " + never, { ...panel, emptyWins: true, emptyLine: true }, range);
  /* #13185: purged rows, with the service's note and no range line: a short note is shown, a long one gives way to a plain sentence. */
  const purged = "The memory_stats collector ran in this range, but its rows are no longer stored.";
  const noFloor = "The store holds no collection of memory_stats for this server in this window, so nothing was read, and this empty answer is not a report that nothing happened. The window may reach further back than the store retains.";
  const gone = (note) => strip("unavailable", never + " " + note, panel, { window_truncated: true, window_state: "not_held", truncation_note: note });
  out.notHeldNote = gone(purged);
  out.notHeldLongNote = gone(noFloor);
  /* #13185: raw rows are gone and the hourly rollup cannot rank this way: the answer has no note. */
  const cannotRank = "raw procedure_stats holds nothing in this window; the hourly rollup, which covers this window, cannot rank by reads (the stitched rollups carry no per-procedure logical reads). Rank by cpu to read the rollup.";
  out.notHeldNoNote = strip("unavailable", cannotRank, panel, { window_truncated: true, window_state: "not_held" });
  /* #13750: each window state of an `unavailable` answer, as the service words it, and a trend that carries the state beside its status. */
  const state = (word, note) => strip("unavailable", quiet, panel, { window_truncated: true, window_state: word, truncation_note: note });
  out.states = {
    thresholdOff: state("every_run_failed", "The blocked process threshold is 0 on this server, so no blocked process report was raised and nothing was watched."),
    failed: state("every_run_failed", "The deadlocks collector ran 5 times in this range and no run succeeded (last: ERROR at 2026-01-05 00:00:00 UTC), so nothing was watched."),
    partlyRead: state("partly_read", "A part of the events was not read at 2026-01-05 00:00:00 UTC, so some can be missing."),
    partlyWatched: state("partly_watched", "Only 10:00 to 11:00 was watched, and nothing was found in it."),
    unknown: state("unknown", "Whether this range was watched could not be read."),
    unheardOf: state("a_new_state", "A note nobody reads."),
    trendNotHeld: describe(panelEmptyStrip(panel, { kind: "empty", status: "unavailable", message: quiet, hints: null,
      data: { status: "unavailable", window_state: "not_held", truncation_note: purged } })),
    notWatched: state("not_watched", null),
  };
  out.purgedDays = strip("unavailable", "The rows of these days have been purged. " + quiet, panel);
  out.longPrecondition = strip("precondition", never, panel);
  out.longNotCollected = strip("not_collected", quiet, panel);
  out.longLossy = strip("empty", lossy, panel, { ring_buffer_loss: { evicted_events: 3 } });
  out.longLossyWins = strip("empty", lossy, { ...panel, emptyWins: true }, { ring_buffer_loss: { evicted_events: 3 } });
  /* #14176: a loss without a count is not known to have lost anything. */
  out.longUncounted = strip("empty", lossy, panel, { ring_buffer_loss: { evicted_events: null, dropped_events: null, truncated_runs: 1 } });
  out.longDropped = strip("empty", lossy, panel, { ring_buffer_loss: { evicted_events: 0, dropped_events: 2 } });
  /* #12948: a range that was not watched to its end, as the server words it. */
  const cut = { window_state: "partly_watched", truncation_note: "Only 10:00 to 11:00 was watched, and nothing was found in it. The longest gap in it is 10:20 to 10:40, and the collector ran again after it." };
  out.longMessages.cut = cut.truncation_note;
  out.longCut = strip("empty", quiet, { ...panel, emptyLine: true }, cut);
  out.longCutPanel = strip("empty", quiet, panel, cut);
  out.longCutNoText = strip("empty", quiet, {}, cut);
  /* #13292: the server was added inside the range and a clean run found nothing. */
  out.lateStart = strip("empty", quiet, { ...panel, emptyLine: true }, { window_truncated: true, window_state: "partly_watched",
    truncation_note: "Only 10:00 to 11:00 was watched, and nothing was found in it.", window_start_utc: "2026-12-20T07:00:00Z",
    window_end_utc: "2026-12-20T11:00:00Z", data_start_utc: "2026-12-20T10:00:00Z" });
  out.longCutLossy = strip("empty", lossy, panel, { ...cut, ring_buffer_loss: { evicted_events: 3 } });
}

/* #7410: `emptyLine: true` says the panel's own empty sentence for a true negative and keeps the tool's text behind a click. A reply that is not a true negative keeps the tool's text. */
out.emptyLineTrue = describe(panelEmptyStrip({ emptyLine: true, emptyText: "No lock activity was sampled in this window." }, { kind: "empty", status: "empty", message: longMessage, hints: null }));
out.emptyLineUnavailable = describe(panelEmptyStrip({ emptyLine: true, emptyText: "No lock activity was sampled in this window." }, { kind: "empty", status: "unavailable", message: longMessage, hints: null }));

/* #7410: Top Queries on a window that stored snapshots but no measured delta builds its sentence from the hints (no `reason`). */
const deltaMessage = "Snapshots exist in this window but none has a measured delta. Pass as_of and hours_back to reach one.";
out.noDelta = describe(panelEmptyStrip({}, { kind: "empty", status: "empty", message: deltaMessage, hints: { snapshots_in_window: 5, snapshots_with_measured_delta: 0, suggested_hours_back: 6 } }));
out.noDeltaOneHour = describe(panelEmptyStrip({}, { kind: "empty", status: "empty", message: deltaMessage, hints: { snapshots_in_window: 5, snapshots_with_measured_delta: 0, suggested_hours_back: 1 } }));
out.noDeltaNoHours = describe(panelEmptyStrip({}, { kind: "empty", status: "empty", message: deltaMessage, hints: { snapshots_in_window: 5, snapshots_with_measured_delta: 0 } }));
out.deltaMeasured = describe(panelEmptyStrip({}, { kind: "empty", status: "empty", message: deltaMessage, hints: { snapshots_in_window: 5, snapshots_with_measured_delta: 2 } }));
out.deltaMessage = deltaMessage;

/* #7410: the Query Heatmap's "nothing collected IN the window" reply says a collector that stopped looks exactly like this. The real card must show that, not a sentence that says the server was idle. */
const heatmapStopped = "example-pg-01 has query stats from outside this window but nothing collected in the last 6 hour(s), so the grid has no columns rather than no hot cells. Widen hours_back, or check get_collection_health - a collector that stopped looks exactly like this.";
{
  const { queryHeatmapCard } = await import(pathToFileURL(root + "/pages/query-heatmap.js").href);
  globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify({ status: "empty", message: heatmapStopped, hints: null }) });
  const card = queryHeatmapCard({ server: "example-pg-01", hours: 6, label: "last 6 hours", columns: [], emptyText: "No query activity." });
  await new Promise((resolve) => setTimeout(resolve, 50));
  out.heatmapStopped = card.findAll((n) => String(n.className).includes("panel-body"))[0].textContent;
  out.heatmapStoppedMessage = heatmapStopped;
}

/* The page-cut flag is a sentence under the tiles, not a tile. */
const stats = [
  { key: "database_count", label: "Databases active", format: "int" },
  { key: "truncated", label: "Window held more", pageCut: "The window held more databases than the grid below lists.", format: "bool" },
];
const tiles = (data) => {
  const node = VIZ.stat(data, { stats, title: "Database Activity" });
  const labels = node.findAll((n) => n.className === "label").map((n) => n.textContent);
  const notices = node.findAll((n) => String(n.className).includes("notice")).map((n) => n.textContent);
  return { labels, notices };
};
out.cut = tiles({ database_count: 30, truncated: true });
out.notCut = tiles({ database_count: 3, truncated: false });

out.fit = { small: applyFormat("mbfit", 0.14), whole: applyFormat("mbfit", 2), large: applyFormat("mbfit", 4096), none: applyFormat("mbfit", null), zero: applyFormat("mbfit", 0) };

/* fanout (server-tabs/shared.js): several panels over one read. The canned reply is the wire body the page would get; only fetch is a stand-in. */
let fanoutRead = 0;
const runFanout = async (specs, reply) => {
  globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify(reply) });
  const panels = fanout("get_fanout_probe_" + ++fanoutRead, { hours: 24 }, specs);
  await new Promise((resolve) => setTimeout(resolve, 50));
  return panels.map((p) => p.findAll((n) => String(n.className).includes("panel-body"))[0].textContent);
};
const table = (title, extra) => ({ title, viz: "table", emptyText: "Nothing for " + title + ".", ...extra });
const fanoutMessage = "No rows came back for this read in the window.";
const emptyReply = { status: "empty", message: fanoutMessage, hints: null };
out.fanoutThreeEmpty = await runFanout([table("A"), table("B"), table("C")], emptyReply);
/* #7724: an offline server whose window holds collection answers unavailable with collected_through. Every panel over that read prints the one sentence, in local time,
   and none points at another panel. The red strip at the top of the page keeps the outage reason. */
const throughAt = "2026-11-05T16:50:56Z";
const throughSentence = "Nothing was recorded through the last collection at " + throughAt + ". Nothing after that is known.";
/* The service's message is the offline lead and then the sentence; collected_through_note is the sentence alone, and the page prints that alone. */
const throughMessage = "SQL1 is offline: the store has had no successful collection from it since 2026-11-05 16:50 UTC, so nothing is arriving to read. " + throughSentence;
const throughBody = { status: "unavailable", message: throughMessage, collected_through: throughAt, collected_through_note: throughSentence };
out.throughLocal = new Date(throughAt).toLocaleString();
out.fanoutCollectedThrough = await runFanout([table("A"), table("B"), table("C")], throughBody);
out.panelCollectedThrough = describe(panelEmptyStrip({}, { kind: "empty", status: "unavailable", message: emptyMessageText(throughBody), hints: null, data: throughBody }));
/* A panel with its own agreed sentence (emptyWins) does not say the read's message, so it neither stands in for it nor is it shortened. */
out.fanoutEmptyWinsFirst = await runFanout([table("A", { emptyWins: true }), table("B"), table("C")], emptyReply);
out.fanoutEmptyWinsBetween = await runFanout([table("A"), table("B", { emptyWins: true }), table("C")], emptyReply);
/* A reply that is not a true negative keeps the read's message even on an emptyWins panel, so that panel is the one that says it. */
out.fanoutNotEmptyStatus = await runFanout([table("A", { emptyWins: true }), table("B")], { status: "unavailable", message: fanoutMessage, hints: null });
/* #13143: a panel fed by its own collector takes an offline server's reason, and not a reason that is another collector's. */
out.fanoutOwnCollectorOffline = await runFanout([table("A"), table("B", { ownCollector: true })], { status: "unavailable", message: fanoutMessage, hints: { server_offline: true } });
out.fanoutOwnCollectorFailed = await runFanout([table("A"), table("B", { ownCollector: true })], { status: "unavailable", message: fanoutMessage, hints: null });
out.fanoutMessage = fanoutMessage;

/* #7410: the real PostgreSQL trend specs. A true negative says the panel's plain sentence with the tool's text behind "More detail"; an
   answer that is not a true negative keeps the tool's text. */
const { pgWaitTrendSpecs } = await import(pathToFileURL(root + "/pages/server-tabs/pg-waits.js").href);
const { pgQueryDurationTrendSpecs } = await import(pathToFileURL(root + "/pages/server-tabs/pg-activity.js").href);
const trendMessage = "Nothing gained samples on this server in the window, so there is nothing to follow. A single collection cannot be differenced.";
out.trendMessage = trendMessage;
out.waitTrendEmpty = await runFanout(pgWaitTrendSpecs({ label: "last 6h" }), { status: "empty", message: trendMessage, hints: null });
out.waitTrendUnavailable = await runFanout(pgWaitTrendSpecs({ label: "last 6h" }), { status: "unavailable", message: trendMessage, hints: null });
out.durationTrendEmpty = await runFanout(pgQueryDurationTrendSpecs({ label: "last 6h" }), { status: "empty", message: trendMessage, hints: null });
out.durationTrendUnavailable = await runFanout(pgQueryDurationTrendSpecs({ label: "last 6h" }), { status: "unavailable", message: trendMessage, hints: null });
/* #7410 pass 4: the real Queries tab on a SQL Server. One fetch answers every panel; the Query Store clutter read gets a payload whose memory clerks
   never appeared, the heatmap read gets a true negative. Only fetch is a stand-in. */
{
  const { SERVER_TABS } = await import(pathToFileURL(root + "/pages/server-tabs.js").href);
  const clerkNote = "No Query Store clerk appeared in the window. memory_clerks stores the top 25 clerks over 1 MB per capture, so this is a RANK, not a zero.";
  const overviewNote = "The excluded types are sleep waits - Query Store's background tasks idling - dropped at collection by IgnoredWaitDefaults on both SKUs, and dropped again here by name if a row ever carried one. The proxy is a proxy.";
  const heatmapMessage = "Query stats WERE collected for example-sql-01 in the last 6 hour(s), but no capture recorded an execution. A server that is up and idle looks exactly like this, and so does a database_name filter matching nothing collected. Delta-based collection also needs a SECOND cycle before the first non-zero row exists.";
  const clutter = { databases: [{ database_name: "d", verdict: "Healthy" }], server_note: null, qs_overhead: { wait_stats: { included: [{ wait_type: "QDS_X", total_wait_ms: 5 }], excluded_note: overviewNote }, memory_clerk: { latest_memory_mb: null, max_memory_mb_in_window: null, latest_clerk_captured_at: null, note: clerkNote } } };
  globalThis.fetch = async (url) => {
    const u = String(url);
    const body = u.includes("get_query_store_clutter") ? clutter : u.includes("get_query_heatmap") ? { status: "empty", message: heatmapMessage, hints: null } : { status: "unavailable", message: "n/a" };
    return { ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify(body) };
  };
  const tab = SERVER_TABS.find((t) => t.id === "queries");
  const panels = tab.build("example-sql-01", { hours: 6, label: "last 6 hours", server: "example-sql-01" });
  await new Promise((resolve) => setTimeout(resolve, 100));
  const flat = [];
  const walk = (n) => { if (!n) return; if (Array.isArray(n)) return n.forEach(walk); flat.push(n); };
  walk(panels);
  const bodyOf = (title) => {
    const p = flat.flatMap((n) => n.findAll((x) => x.attrs && x.attrs["data-title"] === title))[0];
    if (!p) return null;
    const b = p.findAll((x) => String(x.className).includes("panel-body"))[0];
    return { text: b.textContent, details: b.findAll((x) => x.tag === "details").length, empties: b.findAll((x) => String(x.className).includes("strip empty")).length };
  };
  out.qsClerk = bodyOf("Query Store Memory Clerks");
  out.qsOverview = bodyOf("Query Store Overhead (per server)");
  out.heatmapEmpty = bodyOf("Query Heatmap");
  out.heatmapEmptyMessage = heatmapMessage;
}

/* The real Activity tab of an Azure server: the events answer has the given status and its siblings are lists. */
{
  const { POSTGRES_TABS } = await import(pathToFileURL(root + "/pages/server-tabs.js").href);
  const azure = async (instanceSignals, eventsStatus) => {
    const reply = {
      events_returned: 0, events_status: eventsStatus, events_note: eventsStatus && "EVENTS-REASON", events: [],
      instance_signals: instanceSignals, signals_note: "SIGNALS-REASON",
      cluster_members: [], cluster_status: "not_collected", cluster_note: "CLUSTER-REASON", pending_maintenance: [], pending_note: "PENDING-REASON",
    };
    globalThis.fetch = async (url) => ({ ok: true, status: 200, headers: { get: () => null },
      text: async () => JSON.stringify(String(url).includes("get_pg_instance_events") ? reply : { status: "unavailable", message: "n/a" }) });
    const nodes = [];
    const walk = (n) => { if (Array.isArray(n)) n.forEach(walk); else if (n) nodes.push(n); };
    walk(POSTGRES_TABS.find((t) => t.id === "activity").build("example-pg-01", { hours: 6, label: "last 6 hours", server: "example-pg-01" }));
    await new Promise((resolve) => setTimeout(resolve, 100));
    return Object.fromEntries(["Instance Events", "Instance Signals", "Cluster Members", "Pending Maintenance"].map((title) => {
      const p = nodes.flatMap((n) => n.findAll((x) => x.attrs["data-title"] === title))[0];
      return [title, { shown: p.style.display !== "none", text: p.findAll((x) => String(x.className).includes("panel-body"))[0].textContent }];
    }));
  };
  out.azureSignals = await azure([{ metric: "storage_free", value: 5000, unit: "bytes", metric_time: "2026-12-20T10:03:00Z", age_minutes: 2, source_id: "orders-db" }], null);
  out.azureNoSignals = await azure([], "not_collected");
}

/* #13186: panels of a PostgreSQL tab over one tool's canned answer: the text, the grid's rows and the class of the note's strip. */
{
  const { POSTGRES_TABS, SERVER_TABS } = await import(pathToFileURL(root + "/pages/server-tabs.js").href);
  const pgPanel = async (tab, tool, reply, title, tabs = POSTGRES_TABS) => {
    globalThis.fetch = async (url) => ({ ok: true, status: 200, headers: { get: () => null },
      text: async () => JSON.stringify(String(url).includes(tool) ? reply : { status: "unavailable", message: "n/a" }) });
    const nodes = [];
    const walk = (n) => { if (Array.isArray(n)) n.forEach(walk); else if (n) nodes.push(n); };
    walk(tabs.find((t) => t.id === tab).build("example-pg-01", { hours: 6, label: "last 6 hours", server: "example-pg-01" }));
    await new Promise((resolve) => setTimeout(resolve, 100));
    const panel = nodes.flatMap((n) => n.findAll((x) => x.attrs["data-title"] === title))[0];
    const body = panel.findAll((x) => String(x.className).includes("panel-body"))[0];
    const strips = body.findAll((x) => /^strip /.test(String(x.className)));
    /* What is on screen before "More detail" is opened. */
    const seen = (n) => (n.tag === "details" ? "" : n._text + n.children.map(seen).join(""));
    return { text: body.textContent, seen: seen(body), strip: strips.length ? strips[0].className : "", stripText: strips.length ? strips[0].textContent : "", strips: strips.length };
  };
  const cluster = (members, maintenance, pendingNote) => ({
    events_returned: 0, events_status: null, events_note: null, events: [], instance_signals: [], signals_note: "SIGNALS-REASON",
    cluster_members: members, cluster_status: null, cluster_note: "cluster_members is the newest cluster snapshot. pending_reboot is true when a change waits.",
    pending_maintenance: maintenance, pending_note: pendingNote,
  });
  const full = cluster([{ member_id: "orders-db-1", role: "writer", pending_reboot: true }], [{ action: "system-update" }], "pending_maintenance holds the actions AWS has queued.");
  const refused = cluster([{ member_id: "orders-db-1", role: "writer", pending_reboot: false }], [], "pending_maintenance is NOT read: the run that stored this snapshot ended as DEGRADED. Grant the action.");
  out.clusterNote = await pgPanel("activity", "get_pg_instance_events", full, "Cluster Members");
  out.pendingNote = await pgPanel("activity", "get_pg_instance_events", full, "Pending Maintenance");
  const nothingQueued = { ...cluster(refused.cluster_members, [], "AWS reported no pending maintenance action in the newest snapshot, which is the quiet answer."), pending_maintenance_read_at: "2026-12-20T10:00:00Z" };
  out.pendingNone = await pgPanel("activity", "get_pg_instance_events", nothingQueued, "Pending Maintenance");
  out.pendingRefused = await pgPanel("activity", "get_pg_instance_events", refused, "Pending Maintenance");
  out.pendingNoNote = await pgPanel("activity", "get_pg_instance_events", { ...refused, pending_note: null }, "Pending Maintenance");
  const signal = [{ metric: "storage_free", value: 5000, unit: "bytes", metric_time: "2026-12-20T10:03:00Z", age_minutes: 2, source_id: "orders-db" }];
  const changes = (cut) => pgPanel("changes", "get_database_config_changes", { server: "example-pg-01", changes: [], status_change_count: 1,
    status_changes: [{ setting_name: "log_reuse_wait_desc" }], window_truncated: cut, truncation_note: cut ? "Data starts 2026-12-20T09:00:00Z." : null }, "Database Configuration Changes", SERVER_TABS);
  out.dbChangesCut = await changes(true);
  out.dbChangesWatched = await changes(false);
  const cloud = (reply, title) => pgPanel("changes", "get_instance_events", reply, title, SERVER_TABS);
  /* #13326: a quiet window whose newest reads failed, as the full and as the short reply. */
  const failure = "The newest failed run in this window ended as ERROR (error class FAILED-CLASS). get_collection_log names the failure.";
  const failedFull = { ...full, instance_signals: signal, events_note: failure, failed_run_note: failure };
  const failedShort = { status: "empty", message: "No event was stored for example in the last 6 hours. None was recorded. " + failure,
    hints: { window_truncated: false, window_state: "all_clear", failed_run_note: failure } };
  out.eventsFailed = [];
  for (const reply of [failedFull, failedShort]) {
    out.eventsFailed.push(await pgPanel("activity", "get_pg_instance_events", reply, "Instance Events"));
    for (const provider of ["AWS", "Azure"]) out.eventsFailed.push(await cloud({ ...reply, provider }, "Cloud Instance Events"));
  }
  /* #13452: a failed read beside stored events: alone, beside another note, and beside a note that gives the same reason. */
  const withEvent = { ...full, events_returned: 1, total_events: 1, events: [{ event_time: "2026-12-20T09:00:00Z", event_kind: "restart", message: "EVENT-ROW" }] };
  const refusal = "The newest failed run in this window read nothing at 2026-12-20T10:00:00Z. The role lacks RIGHT-A. Grant it.";
  out.eventsFailedOverRows = [];
  for (const [notes, own] of [[{ events_note: null, failed_run_note: refusal }, ""], [{ events_note: "PART-NOTE. Its detail.", failed_run_note: refusal }, "PART-NOTE"],
    [{ events_note: "SAME-NOTE: The role lacks RIGHT-A. Grant it.", failed_run_note: refusal }, "SAME-NOTE"], [{ events_note: null, failed_run_note: null }, ""]]) {
    const reply = { ...withEvent, ...notes };
    out.eventsFailedOverRows.push({ own, panels: [await pgPanel("activity", "get_pg_instance_events", reply, "Instance Events"), await cloud({ ...reply, provider: "AWS" }, "Cloud Instance Events")] });
  }
  out.pgSignals = await pgPanel("activity", "get_pg_instance_events", { ...full, instance_signals: signal }, "Instance Signals");
  out.cloudMetrics = await cloud({ ...full, instance_signals: signal }, "Cloud Instance Metrics");
  /* #13303: the events' start is the reply's own, and each other panel reads its own under panel_starts. */
  const startAt = (utc) => ({ window_truncated: true, effective_start: utc, truncation_note: "partial window: data starts " + utc, data_start_utc: utc,
    window_start_utc: "2026-12-13T10:00:00Z", window_end_utc: "2026-12-20T10:00:00Z" });
  const iops = ["ReadIOPS", "VolumeReadIOPs"].map((metric) => ({ ...signal[0], metric, unit: "count" }));
  const starts = { ...full, instance_signals: iops, ...startAt("2026-12-14T10:00:00Z"),
    panel_starts: { instance_signals: startAt("2026-12-16T10:00:00Z"), cluster_members: startAt("2026-12-18T10:00:00Z") } };
  const { localTime } = await import(pathToFileURL(root + "/util.js").href);
  out.startTexts = ["2026-12-14T10:00:00Z", "2026-12-16T10:00:00Z", "2026-12-18T10:00:00Z"].map((utc) => localTime(utc));
  out.startPanels = {};
  for (const [tool, tab, tabs, titles] of [
    ["get_instance_events", "changes", SERVER_TABS, ["Cloud Instance Events", "Cloud Instance Metrics", "Cloud Instances", "Cloud Maintenance"]],
    ["get_pg_instance_events", "activity", POSTGRES_TABS, ["Instance Events", "Instance Signals", "Cluster Members", "Pending Maintenance"]],
  ]) {
    for (const title of titles) out.startPanels[title] = (await pgPanel(tab, tool, starts, title, tabs)).text;
  }
  out.cloudMetricsNone = await cloud({ ...full, signals_note: "SIGNALS-REASON ".repeat(8) }, "Cloud Instance Metrics");
  out.cloudQueueNone = await cloud(nothingQueued, "Cloud Maintenance");
  out.cloudQueueAzure = await cloud({ ...refused, pending_note: "Darling reads no maintenance list from Azure." }, "Cloud Maintenance");
  out.cloudQueueRefused = await cloud(refused, "Cloud Maintenance");
  out.cloudQueueNoNote = await cloud({ ...refused, pending_note: null }, "Cloud Maintenance");

  const idle = (unreadable) => "No autovacuum worker ran in 300 readable samples of the 6-hour window ending 2026-12-20T10:00:00Z. Autovacuum is on with up to 3 workers, so it was idle at every readable sample (a run shorter than a minute can fall between two samples)."
    + (unreadable ? " 60 of the 360 samples were unreadable (the login could not see other backends) and are not counted." : "");
  const workers = (reply) => pgPanel("vacuum", "get_pg_autovacuum_workers", reply, "Autovacuum Workers");
  out.workersWatched = await workers({ status: "empty", message: idle(false), hints: { window_state: "all_clear" } });
  const off = (unreadable, hints) => workers({ status: "empty", message: idle(unreadable).replace(/Autovacuum is on .*?samples\)\./, "The autovacuum setting is off, so no worker starts on its own."), hints, autovacuum_newest_sample: "off" });
  out.workersOff = await off(false, { window_state: "all_clear" });
  out.workersOffUnreadable = await off(true, { window_state: "all_clear" });
  out.workersOffCut = await off(false, { window_state: "partly_watched", truncation_note: "Only 09:00 to 10:00 was watched, and nothing was found in it." });
  out.workersOn = await workers({ status: "empty", message: idle(false), hints: { window_state: "all_clear" }, autovacuum_newest_sample: "on" });
  out.workersUnreadable = await workers({ status: "empty", message: idle(true), hints: { window_state: "all_clear" } });
  out.workersCut = await workers({ status: "empty", message: idle(false), hints: { window_state: "partly_watched", truncation_note: "Only 09:00 to 10:00 was watched, and nothing was found in it." } });
  out.workersUnwatched = await workers({ status: "unavailable", message: "No autovacuum worker sample in the 6-hour window ending 2026-12-20T10:00:00Z. The pg_autovacuum_workers collector runs every minute, so a server it has not reached yet has none.", hints: null });
  const ranEarlier = { active: [], window: { samples: 360, longest_runs: [{ relation: "public.orders" }] } };
  out.workersEarlier = await workers(ranEarlier);
  out.workersEarlierOff = await workers({ ...ranEarlier, workers: { autovacuum: "off" } });

  const sequences = (n) => pgPanel("activity", "get_pg_sequence_capacity", { sequences: [], summary: { not_readable: n }, not_readable: [] }, "Sequence Capacity");
  out.sequencesNotReadable = await sequences(2);
}

/* #7410 pass 4: an empty alert list that hid dismissed alerts says so in words; any other empty reply keeps its text. */
{
  const { emptyAlertsStrip } = await import(pathToFileURL(root + "/pages/alerts.js").href);
  const toolSaid = "No undismissed alerts found in the specified time range, but 3 dismissed alerts were excluded by the default filter. Re-run with include_dismissed = true to see them.";
  out.alertsDismissed = describe(emptyAlertsStrip({ kind: "empty", status: "empty", message: toolSaid, hints: { dismissed_excluded_count: 3 } }));
  out.alertsDismissedOne = describe(emptyAlertsStrip({ kind: "empty", status: "empty", message: toolSaid, hints: { dismissed_excluded_count: 1 } }));
  out.alertsQuiet = describe(emptyAlertsStrip({ kind: "empty", status: "empty", message: "No alerts found in the specified time range.", hints: null }));
  out.alertsToolSaid = toolSaid;
}

/* #7410 pass 4b: the Admin Settings tab, when the store holds no alert settings yet. */
{
  const { settingsUnavailableStrip } = await import(pathToFileURL(root + "/pages/admin.js").href);
  const toolSaid = "No alert-settings row is present in the store yet. The service seeds it on startup (or the Viewer's Settings window writes it); until then the service runs on its darling.json defaults.";
  out.settingsUnavailable = describe(settingsUnavailableStrip({ kind: "empty", status: "unavailable", message: toolSaid, hints: null }));
  out.settingsToolSaid = toolSaid;
  out.settingsOtherReply = settingsUnavailableStrip({ kind: "empty", status: "empty", message: "x", hints: null }) === null;
}

/* #12805: a page that draws a read's own message shortens a long one and keeps it behind "More detail"; a short one and a reply with none stay as they were. */
{
  const { emptyAlertsStrip } = await import(pathToFileURL(root + "/pages/alerts.js").href);
  const { replyStrip } = await import(pathToFileURL(root + "/util.js").href);
  const long = "No alerts were recorded for example-sql-01 in the last 4 hours. The evaluator ran over the whole window, so the list is empty rather than unread: see hints.";
  out.replyLongMessage = long;
  out.replyLong = describe(emptyAlertsStrip({ kind: "empty", status: "empty", message: long, hints: null }));
  out.replyNone = describe(replyStrip({ kind: "empty", message: "" }, "No data for this statement."));
}

/* #12805: the Waiting Tasks chart says what a gap means, and Long Query Completions on a server with the collector off says why and where to turn it on. */
{
  const { SERVER_TABS } = await import(pathToFileURL(root + "/pages/server-tabs.js").href);
  const off = "Long query completions have not been collected for this server: the long_query_completions collector has never run for it. It is off by default; turn it on with enable_collector (collector long_query_completions) and read again after its first pass.";
  globalThis.fetch = async (url) => {
    const body = String(url).includes("get_long_query_completions") ? { status: "not_collected", message: off } : { status: "unavailable", message: "n/a" };
    return { ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify(body) };
  };
  const panelsOf = async (id, title) => {
    const built = SERVER_TABS.find((t) => t.id === id).build("example-sql-01", { hours: 6, label: "last 6 hours", server: "example-sql-01" });
    await new Promise((resolve) => setTimeout(resolve, 100));
    const flat = [built].flat(Infinity).filter(Boolean);
    return flat.flatMap((n) => n.findAll((x) => x.attrs && x.attrs["data-title"] === title));
  };
  const waiting = await panelsOf("blocking", "Waiting Tasks");
  out.waitingChart = waiting.length ? waiting[0].textContent : null;
  const longQuery = await panelsOf("queries", "Long Query Completions");
  out.longQueryOff = longQuery.length ? describe(longQuery[0].findAll((x) => String(x.className).includes("panel-body"))[0]) : null;
}

/* #12805: the eviction figures are missing in a reply that has rows and starts late. The tile says why, not only where the data starts. */
{
  const { pgTopQueryPanels } = await import(pathToFileURL(root + "/pages/server-tabs/pg-activity.js").href);
  const body = { window_truncated: true, truncation_note: "Data starts 2026-12-24 06:23:00 UTC.", queries: [{ query_id: "1", calls: 2 }], evictions: { eviction_passes_in_window: null, max_entries: null, note: "Unknown." } };
  globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify(body) });
  const panels = pgTopQueryPanels("get_pg_top_queries", "example-pg-01", { hours: 24, label: "last 24 hours", server: "example-pg-01" });
  await new Promise((resolve) => setTimeout(resolve, 100));
  out.evictionsMissing = panels[0].textContent;
}

console.log(JSON.stringify(out));
