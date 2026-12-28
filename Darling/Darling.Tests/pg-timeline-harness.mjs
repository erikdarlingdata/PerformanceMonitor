/* #12276 part 4: runs the shipped pg-timeline-model.js and prints as one line of JSON what its pure helpers make of read answers: the strips and marker
   rows buildTimeline lays out, the sentence each status word gets, and the parameters a brushed span gives get_pg_top_queries.
   PgTimelinePageTests starts it as
       node pg-timeline-harness.mjs <path to wwwroot/js> */
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[process.argv.length - 1];
const mod = await import(pathToFileURL(path.join(jsDir, "pages", "server-tabs", "pg-timeline-model.js")).href);

const util = await import(pathToFileURL(path.join(jsDir, "util.js")).href);

const data = (body) => ({ kind: "data", data: body });
const envelope = (status, message) => ({ kind: "empty", status, message, data: { status, message } });
const T = (min) => new Date(Date.UTC(2026, 11, 20, 10, min, 0)).toISOString();

const answers = {
  waits: data({ points: [
    { collection_time: T(0), total_wait_ms_per_second: 5, classes: [{ wait_class: "IO", wait_ms_per_second: 4 }, { wait_class: "Lock", wait_ms_per_second: 1 }] },
    { collection_time: T(5), total_wait_ms_per_second: 9, classes: [{ wait_class: "IO", wait_ms_per_second: 6 }, { wait_class: "Lock", wait_ms_per_second: 3 }] },
  ] }),
  cpu: envelope("not_collected", "This server is not Aurora or RDS, so it has no Performance Insights CPU."),
  server: data({ points: [
    { collection_time: T(0), transactions_per_second: 100, temp_bytes_per_second: 0, counter_reset: false },
    { collection_time: T(5), transactions_per_second: 120, temp_bytes_per_second: 2048, counter_reset: true },
  ] }),
  checkpoints: data({ points: [
    { collection_time: T(0), checkpoints_timed: 1, checkpoints_requested: 0, restart: false },
    { collection_time: T(5), checkpoints_timed: 0, checkpoints_requested: null, restart: true },
  ] }),
  blocking: data({ chains: [{ captured_at: T(2), root_pid: 77, total_victims: 3 }, { captured_at: T(3), root_pid: 0, total_victims: 1 }] }),
  deadlocks: data({ deadlocks: [] }),
  schema: data({ changes: [
    { change_kind: "altered", object_kind: "table", schema_name: "public", object_name: "orders", detected_at: T(2) },
    { change_kind: "size_jump", object_kind: "index", schema_name: "public", object_name: "orders_pkey", parent_name: "public.orders", detected_at: T(1) },
    { change_kind: "truncated_list", detected_at: T(3) },
  ] }),
  config: { kind: "error", message: "boom" },
  logs: data({ events: [{ occurred_at: T(3), severity: "FATAL", family: "error" }] }),
  /* #12904: get_pg_log_events, newest first. The middle one is a run stored without its lifted figures. */
  vacuum: data({ truncated: true, events: [
    { occurred_at: T(4), family: "autovacuum", database_name: "app", autovacuum: { relation_name: "public.items", kind: "analyze" } },
    { occurred_at: T(2), family: "autovacuum", database_name: "app", autovacuum: null },
    { occurred_at: T(1), family: "autovacuum", database_name: "app", autovacuum: { relation_name: "public.orders", kind: "vacuum" } },
  ] }),
  events: envelope("unavailable", ""),
  /* #12339: get_alert_history is newest first. The window is (T(0), T(60)]: T(0) itself and T(-5) and T(61) fall outside it. */
  alerts: data({ alerts: [
    { alert_time: T(61), metric_name: "Too Late", severity: "critical" },
    { alert_time: T(60), metric_name: "On The End", severity: "warning" },
    { alert_time: T(10), metric_name: "High CPU", severity: "critical" },
    { alert_time: T(4), metric_name: "No Severity", severity: null },
    { alert_time: T(0), metric_name: "On The Start", severity: "warning" },
    { alert_time: T(-5), metric_name: "Too Early", severity: "critical" },
  ] }),
};
const window = { windowStart: Date.parse(T(0)), windowEnd: Date.parse(T(60)) };
const model = mod.buildTimeline(answers, window);
const sentenceModel = mod.buildTimeline({ ...answers, alerts: envelope("unavailable", "") }, window);
const emptyModel = mod.buildTimeline({ ...answers, alerts: data({ alerts: [{ alert_time: T(0), metric_name: "On The Start", severity: "warning" }] }) }, window);
/* #12339: the cap note comes from the answer's own `truncated` flag. A full page of exactly the limit that held everything has none, and a cut page
   whose rows the (start, end] filter thinned to fewer than the limit still has one. */
const alertRows = (n) => Array.from({ length: n }, (_, i) => ({ alert_time: T(1 + (i % 50)), metric_name: "A" + i, severity: "warning" }));
const exactModel = mod.buildTimeline({ ...answers, alerts: data({ alerts: alertRows(100), truncated: false }) }, window);
const cutModel = mod.buildTimeline({ ...answers, alerts: data({ alerts: [
  { alert_time: T(70), metric_name: "Too Late", severity: "critical" },
  { alert_time: T(10), metric_name: "High CPU", severity: "critical" },
  { alert_time: T(-5), metric_name: "Too Early", severity: "critical" },
], truncated: true }) }, window);
/* #13525: the replies of the three capped lists that say they were cut, and the same rows from replies that say they were not. */
const cappedRows = (truncated) => {
  const rows = mod.buildTimeline({ ...answers,
    blocking: data({ chains: [{ captured_at: T(2), root_pid: 77, root_backend_id: "11", total_victims: 3 }], truncated }),
    deadlocks: data({ deadlocks: [{ occurred_at: T(2) }], truncated }),
    config: data({ changes: [{ changed_at: T(2), name: "work_mem", new_value: "64" }], truncated }),
  }, window).rows;
  return ["blocking", "deadlocks", "config"].map((key) => rows.find((r) => r.key === key).capNote);
};
/* #13525: a one_per_root reply, worst first. PID 77 was used by two backends, and a root with backend id 0 is known by its PID. */
const sampledRoots = mod.buildTimeline({ ...answers, blocking: data({ one_per_root: true, chains: [
  { captured_at: T(9), root_pid: 77, root_backend_id: "11", total_victims: 5 },
  { captured_at: T(4), root_pid: 77, root_backend_id: "12", total_victims: 3 },
  { captured_at: T(6), root_pid: 0, root_backend_id: "0", total_victims: 2 },
  { captured_at: T(7), root_pid: 88, root_backend_id: "0", total_victims: 1 },
] }) }, window).rows.find((r) => r.key === "blocking").markers;
/* #12904: a page whose only runs fell before a picked start is a data answer with no events. */
const noRuns = mod.buildTimeline({ ...answers, vacuum: data({ events: [] }) }, window).rows.find((r) => r.key === "autovacuum");
/* #13135: the full payload with no event, for a range nobody watched and for a quiet one. */
const eventsRow = (body) => mod.buildTimeline({ ...answers, events: data({ events: [], events_returned: 0, truncated: false, window_truncated: false, instance_signals: [], ...body }) }, window)
  .rows.find((r) => r.key === "events").note;
const eventsUnwatched = eventsRow({ events_status: "unavailable", events_note: "The collector did not run in this range." });
/* #13399: the server trend answered without a mark, the checkpoint read did not. */
const restartsOf = (events) => mod.buildTimeline({ ...answers, server: data({ points: [{ collection_time: T(0), transactions_per_second: 1, counter_reset: false }] }),
  checkpoints: envelope("unavailable", "Checkpoints were not read."), events }, window).rows.find((r) => r.key === "restarts");
const restartsUnmeasured = restartsOf(envelope("not_collected", "No cloud.")).note;
const restartsQuiet = restartsOf(data({ events: [], events_status: null })).note;
const restartsOtherEvent = restartsOf(data({ events: [{ event_time: T(3), event_kind: "low_storage" }] })).note;
const restartsCloud = restartsOf(data({ events: [{ event_time: T(4), event_kind: "failover" }, { event_time: T(3), event_kind: "low_storage" }, { event_time: T(2), event_kind: "restart" }] })).markers.map((m) => m.t - Date.parse(T(0)));
const eventsQuiet = eventsRow({ events_status: null, events_note: "No control-plane event was stored." });
/* #13326: quiet by the rule, with failed runs at the window's end, in both shapes of the reply. */
const eventsFailed = [
  eventsRow({ events_status: null, events_note: "The newest run failed.", failed_run_note: "The newest run failed." }),
  mod.buildTimeline({ ...answers, events: { kind: "empty", status: "empty", message: "None.", hints: { failed_run_note: "The newest run failed." }, data: {} } }, window).rows.find((r) => r.key === "events").note,
];
/* A window watched in part: good runs can follow the failure, so the line names the gap. */
const eventsFailedPart = mod.buildTimeline({ ...answers, events: { kind: "empty", status: "empty", message: "None.",
  hints: { failed_run_note: "The newest run failed.", window_truncated: true }, data: {} } }, window).rows.find((r) => r.key === "events").note;
/* #13296: Lock has no entry in a watched bucket and in one that nothing watched, and a standby makes restart points. */
const sparse = mod.buildTimeline({
  ...answers,
  waits: data({ points: [
    ...answers.waits.data.points,
    { collection_time: T(10), total_wait_ms_per_second: 4, classes: [{ wait_class: "IO", wait_ms_per_second: 4 }] },
    { collection_time: T(15), total_wait_ms_per_second: null, classes: [] },
  ] }),
  checkpoints: data({ points: [
    { collection_time: T(0), checkpoints_timed: 0, checkpoints_requested: 0, restartpoints: 0, restart: false },
    { collection_time: T(5), checkpoints_timed: 0, checkpoints_requested: 0, restartpoints: 2, restart: false },
  ] }),
}, window);
const switchedAt = (instrument_changed_at) => mod.buildTimeline({ ...answers, waits: data({ ...answers.waits.data, instrument_changed_at }) }, window)
  .strips.find((s) => s.key === "waits").capNote;
const lines = (m, k) => m.strips.find((s) => s.key === k).series.map((s) => ({ label: s.label, values: s.points.map((p) => p.v) }));
const strip = (k) => model.strips.find((s) => s.key === k);
const row = (k) => model.rows.find((r) => r.key === k);

const sentences = {};
for (const status of ["empty", "unavailable", "not_collected", "precondition", "something_new"]) sentences[status] = mod.timelineStatusSentence(envelope(status, ""), "log errors");
sentences.ownText = mod.timelineStatusSentence(envelope("empty", "Nothing here."), "log errors");
sentences.data = mod.timelineStatusSentence(data({}), "log errors");
sentences.error = mod.timelineStatusSentence({ kind: "error", message: "boom" }, "log errors");

const domain = { from: Date.parse(T(0)), to: Date.parse(T(60)) };
const a = mod.brushWindow(Date.parse(T(0)) + 400, Date.parse(T(10)) + 400, domain);
const b = mod.brushWindow(Date.parse(T(10)) + 400, Date.parse(T(20)), domain);
const waitTitle = (waits) => mod.buildTimeline({ ...answers, waits }, window).strips[0].title;
console.log(JSON.stringify({
  waitTitles: [
    waitTitle(data({ ...answers.waits.data, instrument: "estimated" })),
    waitTitle(data({ ...answers.waits.data, instrument: "measured" })),
    waitTitle({ kind: "error", message: "boom" }),
    waitTitle(undefined),
  ],
  stripKeys: model.strips.map((s) => s.key),
  rowKeys: model.rows.map((r) => r.key),
  wait: { labels: strip("waits").series.map((s) => s.label), points: strip("waits").series[0].points.length, note: strip("waits").note },
  switched: { note: switchedAt(T(5)), time: util.axisTime(new Date(T(5)), true), none: switchedAt(null) },
  sparseWaits: lines(sparse, "waits"), standby: lines(sparse, "checkpoints"), primary: lines(model, "checkpoints").map((s) => s.label),
  cpu: { points: strip("cpu").series[0].points.length, note: strip("cpu").note, status: strip("cpu").status },
  tps: strip("tps").series[0].points.map((p) => p.v),
  temp: strip("temp").series[0].points.map((p) => p.v),
  checkpoints: { timed: strip("checkpoints").series[0].points.length, requested: strip("checkpoints").series[1].points.length },
  restarts: row("restarts").markers.map((m) => m.text),
  blocking: row("blocking").markers.map((m) => m.text),
  cappedLists: { cut: cappedRows(true), whole: cappedRows(false), limits: ["blocking", "deadlocks", "config"].map((key) => mod.TIMELINE_READ_PARAMS[key].limit ?? null) },
  asksOnePerRoot: mod.TIMELINE_READ_PARAMS.blocking.one_per_root ?? false,
  sampledRoots: sampledRoots.map((m) => new Date(m.t).getUTCMinutes() + ": " + m.text),
  deadlocks: { n: row("deadlocks").markers.length, note: row("deadlocks").note, status: row("deadlocks").status },
  config: { n: row("config").markers.length, note: row("config").note },
  logs: { n: row("logs").markers.length, capNote: row("logs").capNote },
  autovacuum: row("autovacuum").markers.map((m) => m.text),
  autovacuumCapNote: row("autovacuum").capNote,
  autovacuumNone: noRuns.note,
  restartsUnmeasured, restartsQuiet, restartsOtherEvent, restartsCloud, eventsUnwatched, eventsQuiet, eventsFailed, eventsFailedPart,
  events: { n: row("events").markers.length, note: row("events").note },
  alerts: row("alerts").markers.map((m) => m.text),
  schema: row("schema").markers.map((m) => m.text),
  alertsCap: {
    exact: { n: exactModel.rows.find((r) => r.key === "alerts").markers.length, capNote: exactModel.rows.find((r) => r.key === "alerts").capNote },
    cut: { n: cutModel.rows.find((r) => r.key === "alerts").markers.length, capNote: cutModel.rows.find((r) => r.key === "alerts").capNote },
  },
  alertsUnavailable: sentenceModel.rows.find((r) => r.key === "alerts").note,
  alertsOnlyOnStart: { n: emptyModel.rows.find((r) => r.key === "alerts").markers.length, note: emptyModel.rows.find((r) => r.key === "alerts").note },
  sentences,
  brush: { a, b, backwards: mod.brushWindow(Date.parse(T(10)), Date.parse(T(0)), domain), none: mod.brushWindow(Date.parse(T(5)), Date.parse(T(5)), domain),
    clamped: mod.brushWindow(Date.parse(T(-30)), Date.parse(T(90)), domain), outside: mod.brushWindow(Date.parse(T(70)), Date.parse(T(80)), domain) },
}));
