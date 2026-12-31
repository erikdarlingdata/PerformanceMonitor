/* #12810: runs the shipped wwwroot/js/pages/pg-compare-model.js, and pg-compare.js on a stand-in DOM with a stand-in fetch, and prints the
   result of one scenario as one line of JSON. PgCompareWebBehaviourTests starts it as
       node web-pg-compare-harness.mjs <path to the js folder> <scenario> [<file of replies> [<hours>]]
   "served" draws the page over replies the service made: {read: {earlier, later}}, each the text of one answer. */
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this._text = ""; this.className = ""; this.style = {}; this.dataset = {}; this.value = ""; this.listeners = {}; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k]; }
  appendChild(c) { this.children.push(c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); return c; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  fire(type, event = {}) { (this.listeners[type] || []).forEach((fn) => fn(event)); }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { body: new FakeNode("body"), createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/pg-compare?server=pg" };
globalThis.history = { replaceState() {} };

const root = process.argv[2];
const scenario = process.argv[3];
const model = await import(pathToFileURL(root + "/pages/pg-compare-model.js").href);
const def = (id) => model.SECTIONS.find((s) => s.id === id);
const good = (data) => model.sideOf({ kind: "data", data });
const query = (queryid, calls, ms, text = "select " + queryid) => ({ database_name: "app", queryid, query_text: text, calls, total_exec_time_ms: ms });
const queries = (before, after) => model.buildSection(def("queries"), good({ queries: before }), good({ queries: after }));
const out = {};

if (scenario === "periods") {
  const end = Date.parse("2026-03-10T12:00:00Z");
  for (const pick of ["previous", "yesterday", "lastweek"]) {
    const p = model.periods(end, 6, pick);
    out[pick] = [p.earlier.startMs, p.earlier.endMs, p.later.startMs, p.later.endMs].map((ms) => new Date(ms).toISOString().slice(0, 16));
  }
} else if (scenario === "matching") {
  out.rows = queries([query("1", 10, 100), query("2", 1, 5), query("4", 0, 0)], [query("1", 20, 400), query("3", 2, 8), query("4", 0, 0)]).rows;
  out.zeroThenSome = model.changeWord(0, 5);
  out.words = [model.changeWord(7, 7), model.changeWord(100000, 100001), model.changeWord(60000, 64800)];
} else if (scenario === "sides") {
  const failed = model.buildSection(def("queries"), model.sideOf({ kind: "error", message: "boom" }), good({ queries: [query("1", 1, 1)] }));
  const none = model.buildSection(def("waits"), good({ waits: [] }), model.sideOf({ kind: "empty", status: "unavailable", message: "not collected then" }));
  const partly = model.buildSection(def("queries"), good({ window_truncated: true, queries: [query("1", 1, 1)] }), good({ queries: [query("1", 1, 2)] }));
  out.failed = { notes: failed.notes, rows: failed.rows.length };
  out.none = { notes: none.notes, rows: none.rows.length };
  out.partly = { notes: partly.notes, rows: partly.rows.length };
} else if (scenario === "heldInPart") {
  /* #13250: periods of 24 hours, the earlier one held for its last 6. `load` makes a reply of `hours` at one rate. */
  const end = Date.parse("2026-03-10T12:00:00Z");
  const p = model.periods(end, 24, "previous");
  const start = new Date(p.earlier.endMs - 6 * 3600000).toISOString();
  const cut = { window_truncated: true, effective_start: start };
  const show = (id, before, after) => {
    const s = model.buildSection(def(id), model.sideOf({ kind: "data", data: before }, p.earlier), model.sideOf({ kind: "data", data: after }, p.later));
    return { notes: s.notes.map((n) => n.text || n), rows: s.rows };
  };
  const activity = (hours, hit) => ({ databases: [{ xact_commit: 100 * hours, blks_hit: hit * hours, blks_read: (100 - hit) * hours }] });
  const writes = (hours) => ({ checkpoints_timed: 12 * hours, wal_bytes: 1000 * hours });
  const vacuum = (peak, ...runs) => ({ window: { peak_workers: peak, saturated_share: 0.5, longest_runs: runs.map((relation) => ({ database: "app", relation, running_seconds: 60 })) } });
  const top = (hours, ...more) => ({ queries: [query("1", 1000 * hours, 5000 * hours), ...more] });
  const both = (id, before, after) => ({ part: show(id, { ...before, ...cut }, after), noStart: show(id, { ...before, window_truncated: true, effective_start: null }, after), whole: show(id, before, after) });
  out.activity = both("activity", activity(6, 50), activity(24, 75));
  out.writes = both("writes", writes(6), writes(24));
  const at = (hour) => new Date(p.later.startMs + hour * 3600000).toISOString();
  out.stopped = show("writes", { ...writes(6), ...cut }, { ...writes(12), window_start: at(0), window_end: at(12) }); // the samples end halfway
  out.sameHours = show("activity", { ...activity(6, 50), ...cut, total_deadlocks: 0 }, { ...activity(6, 50), window_truncated: true, effective_start: at(18), total_deadlocks: 2 });
  out.vacuum = both("vacuum", vacuum(2, "seen"), vacuum(3, "seen", "late"));
  out.queries = both("queries", top(6, query("2", 6, 60), query("4", 6, 6)), top(24, query("2", 48, 480), query("3", 1, 1)));
  out.laterPart = show("queries", top(24, query("2", 5, 5)), { ...top(6), window_truncated: true, effective_start: new Date(end - 6 * 3600000).toISOString() });
  const plan = (plan_hash) => ({ plans: [{ queryid: "1", plan_hash, query_text: "q" }] });
  out.plans = both("plans", plan("h1"), plan("h2"));
} else if (scenario === "endGap") {
  /* #13575: periods of 6 hours. A reply with a gap holds 3 hours of the same rate, at its end, its start or both (1.5 hours each). */
  const p = model.periods(Date.parse("2026-03-10T12:00:00Z"), 6, "previous");
  const at = (period, hours) => new Date(period.startMs + hours * 3600000).toISOString();
  const reply = (period, gap) => {
    const hours = gap === "none" ? 6 : 3;
    const marks = {
      none: { range_start_held: true },
      end: { range_start_held: true, last_sample_utc: at(period, 3), window_end_utc: at(period, 6) },
      start: { first_sample_utc: at(period, 3), window_end_utc: at(period, 6) },
      both: { first_sample_utc: at(period, 1.5), last_sample_utc: at(period, 4.5), window_end_utc: at(period, 6) },
      oneSample: { window_truncated: true, effective_start: at(period, 3), last_sample_utc: at(period, 3) },
      cutBoth: { window_truncated: true, effective_start: at(period, 1.5), last_sample_utc: at(period, 4.5) },
    };
    return model.sideOf({ kind: "data", data: { databases: [{ xact_commit: 100 * hours }], ...marks[gap] } }, period);
  };
  for (const [name, earlier, later] of [["end", "end", "none"], ["start", "start", "none"], ["both", "both", "none"], ["cutBoth", "cutBoth", "none"], ["laterEnd", "none", "end"], ["mixed", "start", "end"], ["none", "none", "none"], ["oneSample", "oneSample", "none"]]) {
    const s = model.buildSection(def("activity"), reply(p.earlier, earlier), reply(p.later, later));
    out[name] = { notes: s.notes.map((n) => n.text || n), rows: s.rows };
  }
} else if (scenario === "cut") {
  const lists = (truncated) => model.buildSection(def("queries"), good({ truncated, queries: [] }), good({ queries: [query("1", 2, 8)] })).rows;
  out.whole = lists(false);
  out.cut = lists(true);
} else if (scenario === "databases") {
  const inDb = (database_name, plan_hash) => ({ database_name, queryid: "7", plan_hash, query_text: "q" });
  const mixed = model.sharedQueryIds([{ database_name: "a", queryid: "7" }], [{ database_name: "b", queryid: "7" }]);
  const s = model.buildSection(def("plans"), good({ plans: [inDb("a", "h1")] }), good({ plans: [inDb("a", "h1"), inDb("b", "h2")] }), mixed);
  out.plans = { rows: s.rows.length, notes: s.notes };
} else if (scenario === "plans") {
  const plan = (queryid, plan_hash, plan_source = "auto_explain") => ({ database_name: "a", queryid, plan_hash, plan_source, query_text: "q" + queryid });
  const build = (before, after, more = {}) => model.buildSection(def("plans"), good({ plans: before, ...more }), good({ plans: after }));
  out.rows = build([plan("1", "h1"), plan("2", "h1", "generic")], [plan("1", "h2"), plan("2", "h2")]).rows;
  out.notes = build([plan("1", "h1")], [plan("1", "h2")]).notes.length;
  out.cutNotes = build([plan("1", "h1")], [plan("1", "h2")], { truncated: true }).notes.length;
} else if (scenario === "cap") {
  const before = [], after = [];
  for (let i = 1; i <= 25; i++) { before.push(query(String(i), 1, 1000)); after.push(query(String(i), 1, 1000 + i * (i % 2 ? 1 : -1))); }
  const s = queries(before, after);
  out.labels = s.rows.map((r) => r[0]);
  out.notes = s.notes;
} else if (scenario === "markdown") {
  const section = queries([], [query("1", 1, 1, "select a | b\nfrom <t\\ " + "x".repeat(300))]);
  out.md = model.reportMarkdown({ server: "pg|one", earlier: "e1 to e2 (Zone)", later: "l1 to l2 (Zone)", sections: [section] });
} else if (scenario === "readable") {
  const long = "select " + "y".repeat(300);
  const same = (at) => model.sideOf({ kind: "empty", status: "empty", message: "Nothing was captured in the hour ending " + at + ". " + "z".repeat(200) });
  const plans = model.buildSection(def("plans"), same("2026-03-10 03:00"), same("2026-03-10 04:00"));
  const activity = model.buildSection(def("activity"), good({ databases: [{ xact_commit: 62000, temp_bytes: 1048576 }] }), good({ databases: [{ xact_commit: 59000, temp_bytes: 1048576 }] }));
  const top = queries([query("1", 1000, 60000, long)], [query("1", 1000, 64800, long)]);
  out.plans = plans.notes;
  out.activity = { headers: activity.headers, rows: activity.rows };
  out.top = { headers: top.headers, more: top.rows[0][0].more, md: model.reportMarkdown({ server: "s", earlier: "e", later: "l", sections: [activity, top] }) };
} else if (scenario === "runs") {
  const run = (relation, running_seconds) => ({ database: "app", relation, running_seconds });
  const side = (...runs) => good({ window: { peak_workers: 1, saturated_share: 0, longest_runs: runs } });
  const five = [1, 2, 3, 4].map((i) => run("t" + i, 1000 - i)).concat(run("t1", 900));
  const show = (before, after) => { const s = model.buildSection(def("vacuum"), before, after); return { row: s.rows.find((r) => r[0].endsWith(".late")), notes: s.notes }; };
  out.cutEarlier = show(side(...five), side(run("late", 300)));
  out.cutLater = show(side(run("late", 300)), side(...five));
  out.whole = show(side(run("t1", 1000)), side(run("late", 300)));
} else if (scenario === "unmeasured") {
  const io = (context, read_time_ms) => ({ backend_type: "client", object_type: "relation", context, reads: 5, read_time_ms, writes: null });
  const build = (before, after) => model.buildSection(def("io"), good({ combinations: before }), good({ combinations: after })).rows;
  out.goneUntimed = build([io("normal", null)], [io("vacuum", 7)]);
  out.noCalls = queries([query("1", 0, 5)], [query("1", 1, 5)]).rows[0];
} else if (scenario === "listCuts") {
  const row = { queries: [query("1", 1, 1)], waits: [{ wait_type: "IO", wait_event: "x", total_wait_time_ms: 1, waits: 1 }], combinations: [{ backend_type: "b", object_type: "o", context: "c", reads: 1 }],
    plans: [], databases: [{ xact_commit: 1 }] };
  for (const id of ["queries", "waits", "io", "plans", "activity"]) {
    out[id] = [[true, false], [false, true], [false, false]].map(([e, l]) => model.buildSection(def(id), good({ ...row, truncated: e }), good({ ...row, truncated: l })).notes.join(" "));
  }
} else if (scenario === "reset") {
  const side = (counters_were_reset) => good({ databases: [{ xact_commit: 5, counters_were_reset: false }, { xact_commit: 1, counters_were_reset }] });
  out.earlier = model.buildSection(def("activity"), side(true), side(false)).notes;
  out.neither = model.buildSection(def("activity"), side(false), side(false)).notes;
} else if (scenario === "measuredZero") {
  const empty = (hints) => model.sideOf({ kind: "empty", status: "empty", message: "nothing moved", hints });
  const clear = { window_truncated: false, window_state: "all_clear" };
  const watched = empty(clear);
  /* The body get_pg_io_stats sends: no message, so it arrives as data. */
  const io = (status, hints) => model.sideOf({ kind: "data", data: { server: "pg", hours_back: 1, status, hints, finding: "nothing moved" } });
  const have = {
    activity: good({ databases: [{ xact_commit: 9, tup_inserted: 4 }] }),
    io: good({ combinations: [{ backend_type: "b", object_type: "o", context: "c", reads: 3, read_time_ms: null, writes: 2 }] }),
    vacuum: good({ window: { peak_workers: 2, saturated_share: 0.5, longest_runs: [{ database: "app", relation: "t", running_seconds: 60 }] } }),
  };
  for (const id of Object.keys(have)) out[id] = model.buildSection(def(id), id === "io" ? io("empty", clear) : watched, have[id]).rows;
  const partly = { window_truncated: true, effective_start: "2026-03-10T11:30:00Z", window_state: "partly_watched" };
  const notMeasured = [io("empty", partly), io("empty"), io("unavailable", partly), io("unavailable", clear)].map((s) => model.buildSection(def("io"), s, have.io));
  out.cut = notMeasured.map((s) => s.rows.length);
  out.cutNotes = notMeasured.map((s) => s.notes.length);
} else if (scenario === "reasons") {
  const show = (id, before, after) => {
    const s = model.buildSection(def(id), before, after);
    return { text: s.notes.map((n) => n.text || n).join("\n"), detail: s.notes.map((n) => n.detail || "").join("\n"), warns: s.notes.filter((n) => !n.quiet).length, labels: s.rows.map((r) => r[0]) };
  };
  const held = (data) => good({ range_start_held: true, ...data });
  const reply = (message, window_state = "all_clear", status = "empty", data = {}) => model.sideOf({ kind: "empty", status, message, data, hints: { window_truncated: window_state !== "all_clear", window_state } });
  const long = " " + "x".repeat(200);
  const writes = { checkpoints_timed: 12, checkpoints_requested: 3, checkpoint_write_time_ms: 50, buffers_written_checkpoint: 9, buffers_clean: 7, wal_bytes: 100 };
  const aurora = { ...writes, wal_bytes: null, checkpoint_note: "CLOCK-NOTE", wal_availability: "not_collected: NO-WAL" };
  out.aurora = show("writes", held(aurora), held(aurora));
  const checkpointerReset = { ...aurora, checkpoints_timed: null, counter_reset: true };
  out.auroraReset = show("writes", held(checkpointerReset), held(aurora));
  out.stock = show("writes", held(writes), held(writes));
  const standby = { ...writes, checkpoints_timed: 0, checkpoints_requested: 0, restartpoints_done: 6 };
  out.standby = show("writes", held(standby), held(standby));
  out.restarted = show("writes", held(writes), held({ ...writes, checkpoints_requested: null, postmaster_restarted: true }));
  const counted = { databases: [{ xact_commit: 5, tup_returned: 4, tup_fetched: 3, tup_inserted: 2, tup_updated: 1, tup_deleted: 1 }] };
  out.uncounted = show("activity", held({ databases: [{ xact_commit: 5, tup_returned: null }] }), held(counted));
  out.counted = show("activity", held(counted), held(counted));
  const hitsOnly = { combinations: [{ backend_type: "b", object_type: "o", context: "c", reads: 0, read_time_ms: 0, writes: 0, hits: 8 }] };
  const untimed = (io_timing_source) => held({ combinations: [{ ...hitsOnly.combinations[0], reads: 3, read_time_ms: null }], io_timing_tracked: false, io_timing_source });
  const inferred = untimed("inferred from the data - this server's configuration has not been collected");
  const known = untimed("the target's own track_io_timing, as collected into pg_server_config");
  out.timing = { guessed: show("io", inferred, inferred), known: show("io", known, known) };
  const idle = reply("No autovacuum worker ran in 60 readable samples of the window." + long);
  const blind = reply("No autovacuum worker ran in 50 readable samples of the window. 10 of the 60 samples were unreadable." + long);
  /* #13208: the text leaves the setting out, so only the field can tell. */
  const off = reply("No autovacuum worker ran in 60 readable samples of the window." + long, "all_clear", "empty", { autovacuum_newest_sample: "off" });
  const ran = (autovacuum) => held({ workers: { autovacuum }, window: { samples: 60, unreadable_samples: 0, peak_workers: 2, saturated_share: 0, longest_runs: [] } });
  out.off = { both: show("vacuum", off, off), later: show("vacuum", ran("on"), off), earlierRows: show("vacuum", ran("off"), ran("on")), on: show("vacuum", ran("on"), idle) };
  out.quiet = [show("io", held(hitsOnly), held(hitsOnly)), show("vacuum", idle, idle)];
  const resetZero = held({ databases: [{ xact_commit: 0, xact_rollback: 0, counters_were_reset: true }] });
  const settled = held({ databases: [{ xact_commit: 0, xact_rollback: 0 }] });
  out.resets = [show("activity", resetZero, settled), show("activity", settled, resetZero)];
  out.settled = show("activity", settled, settled);
  const samePlan = good({ plans: [{ queryid: "1", plan_hash: "a", query_text: "select 1", total_duration_ms: 5 }] });
  out.samePlan = show("plans", samePlan, samePlan);
  out.careful = [
    show("io", held(hitsOnly), good({ ...hitsOnly, window_truncated: true })),
    show("io", held(hitsOnly), good(hitsOnly)),
    show("vacuum", idle, reply("Watched in part." + long, "partly_watched")),
    show("vacuum", idle, blind),
    show("vacuum", blind, blind),
    show("vacuum", reply("No sample." + long, "not_watched", "unavailable"), idle),
  ];
} else if (scenario === "reads") {
  out.reads = [...model.SECTIONS, model.CONFIG_SECTION, model.SAMPLED_WAITS].map((s) => s.read);
} else if (scenario === "editorKeys") {
  const derive = await import(pathToFileURL(root + "/derive.js").href);
  out.keys = derive.deriveStats({ total: 1, range_start_held: true, window_start_utc: "2026-03-10T10:00:00Z", window_end_utc: "2026-03-10T12:00:00Z" }).map((s) => s.key);
} else if (scenario === "endBox") {
  globalThis.fetch = async (path) => ({ ok: true, status: 200, url: path, headers: { get: () => null }, text: async () => "{}" });
  const page = await import(pathToFileURL(root + "/pages/pg-compare.js").href);
  const main = new FakeNode("main");
  await page.renderPgCompare(main, { server: "pg", end: "2026-03-10T12:00:30.000Z", hours: 1, with: "previous" });
  const find = (n) => (n.tag === "input" && n.listeners.keydown ? n : n.children.map(find).find(Boolean)) || null;
  const box = find(main);
  const start = globalThis.location.hash;
  const moved = () => { const m = globalThis.location.hash !== start; globalThis.location.hash = start; return m; };
  if (box) {
    box.fire("change"); box.fire("blur"); out.untouched = moved();
    box.value = "2026-03-09T08:00";
    box.fire("change"); out.typing = moved();
    box.fire("blur"); out.blur = moved();
    box.fire("keydown", { key: "Enter" }); out.enter = moved();
    (await import(pathToFileURL(root + "/util.js").href)).beginPageScope();
    box.fire("blur"); out.afterLeaving = moved();
  }
} else if (scenario === "address") {
  const state = { server: "a b&c", end: "2026-03-10T12:00:00.000Z", hours: 6, with: "lastweek" };
  out.back = model.compareQueryRoute(model.compareHref(state));
  out.odd = model.compareQueryRoute("#/pg-compare?server=s&hours=99&with=never&end=nonsense");
  out.other = model.compareQueryRoute("#/pg-query?server=s");
} else if (["page", "served", "sampled", "lastweek", "lastweekFailed", "configCut", "configCutOne", "configNotHeld", "configThrough", "configWatched"].includes(scenario)) {
  const lastWeek = scenario.startsWith("lastweek") || scenario === "configCut";
  const asked = [];
  const served = scenario === "served" ? JSON.parse(readFileSync(process.argv[4], "utf8")) : null;
  globalThis.fetch = async (path, init) => {
    const u = new URL(path, "http://x");
    const tool = u.pathname.split("/").pop();
    const p = u.searchParams;
    asked.push({ tool, asOf: p.get("as_of"), hours: p.get("hours"), signal: !!(init && init.signal) });
    const later = p.get("as_of") === "2026-03-10T12:00:00.000Z";
    let body = {};
    if (tool === "get_pg_top_queries") body = { queries: [query("1", later ? 4 : 2, later ? 40 : 10, "<b>bold</b>")] };
    if (tool === "get_pg_wait_stats" && scenario === "page" && later) body = { status: "error", message: "wait read broke" };
    if (tool === "get_pg_wait_stats" && scenario === "sampled") body = { status: "not_collected", message: "not this engine" };
    if (tool === "get_pg_wait_sampling") {
      const row = (queryid, ms) => ({ event_type: "IO", wait_event: "DataFileRead", queryid, estimated_wait_ms: ms });
      body = { waits: later ? [row("1", 30), null, row("2", 20)] : [row("1", 10)] };
    }
    const quiet = (hints, more = {}) => ({ status: "empty", message: "No setting changed. EMPTY-REPLY", hints, ...more });
    const cutHints = { effective_start: "2026-03-10T11:30:00Z", window_truncated: true, window_state: "partly_watched", truncation_note: "partial" };
    const configReplies = {
      configCut: later ? { changes: [{ changed_at: "2026-03-10T10:00:00Z", name: "work_mem", old_value: "1", new_value: "2" }] } : quiet(cutHints),
      configCutOne: quiet(cutHints),
      configNotHeld: quiet({ effective_start: null, window_truncated: true, truncation_note: "EMPTY-REPLY not held" }),
      configThrough: { status: "unavailable", message: "offline", collected_through_note: "EMPTY-REPLY collected through 11:30" },
      configWatched: quiet({ effective_start: null, window_truncated: false, window_state: "all_clear", truncation_note: null }),
    };
    if (tool === "get_pg_server_config_changes" && configReplies[scenario]) body = configReplies[scenario];
    else if (tool === "get_pg_server_config_changes" && lastWeek) {
      /* Answers as the server does: at most 168 hours, and the planted changes inside the window. */
      const end = Date.parse(p.get("as_of")), start = end - Number(p.get("hours")) * 3600000;
      const change = (changed_at, name) => ({ changed_at, name, old_value: "1", new_value: "2" });
      const changes = [change("2026-03-10T11:30:00Z", "work_mem"), change("2026-03-03T12:00:00Z", "at_the_seam"), change("2026-03-03T11:30:00Z", "jit")]
        .filter((c) => Date.parse(c.changed_at) >= start && Date.parse(c.changed_at) <= end);
      if (Number(p.get("hours")) > 168) body = { status: "invalid", message: "hours_back value of " + p.get("hours") + " exceeds maximum of 168 hours." };
      else if (scenario === "lastweekFailed" && !later) body = { status: "error", message: "config read broke" };
      else body = { truncated: later, changes };
    } else if (tool === "get_pg_server_config_changes") body = { changes: [{ changed_at: "2026-03-10T10:00:00Z", name: "work_mem", old_value: "16384", new_value: "32768", unit: "8kB" }] };
    const sent = served && served[tool] ? served[tool][later ? "later" : "earlier"] : JSON.stringify(body);
    return { ok: true, status: 200, url: path, headers: { get: () => null }, text: async () => sent };
  };
  const page = await import(pathToFileURL(root + "/pages/pg-compare.js").href);
  const main = new FakeNode("main");
  await page.renderPgCompare(main, { server: "pg", end: "2026-03-10T12:00:00.000Z", hours: Number(process.argv[5] || 1), with: lastWeek ? "lastweek" : "previous" });
  const all = (n, tag, found = []) => { if (n.tag === tag) found.push(n); n.children.forEach((c) => all(c, tag, found)); return found; };
  out.sections = all(main, "section").map((s) => ({ id: s.attrs["data-section"], text: s.textContent, cells: all(s, "td").map((c) => c.textContent) }));
  out.asked = asked;
}

console.log(JSON.stringify(out));
