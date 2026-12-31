/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * #12276 part 4: the Timeline tab's pure helpers, kept apart from the drawing in pg-timeline.js so they load with no page around them:
 * the strips and marker rows laid out from the reads' answers, the sentence a status word gets in place of a chart, and the window
 * parameters a brushed span gives get_pg_top_queries.
 */
import { pgSchemaChangeKind, pgSchemaObject } from "./pg-config.js";
import { parseUtc, fmtBytes, axisTime } from "../../util.js";
import { plainText } from "../../plain-text.js";
import { eventWords, logFamilyWord } from "../../pg-grid-text.js";

const CLASS_COLORS = ["#2eaef1", "#ffb74d", "#ef5350", "#81c784", "#ce93d8", "#4db6ac", "#9aa5b1"];

/** The sample time of a point list, in epoch ms, sorted; a point with no parseable time or no finite value is dropped. */
export function toTimed(rows, xKey, valueOf) {
  const out = [];
  for (const r of rows || []) {
    const d = parseUtc(r[xKey]);
    const v = valueOf(r);
    if (d && v != null && isFinite(v)) out.push({ t: d.getTime(), v });
  }
  return out.sort((a, b) => a.t - b.t);
}

/** The sentence a status word falls back to when the read gave no message of its own. */
const STATUS_FALLBACKS = {
  empty: (label) => "Nothing was recorded for " + label + " in this window.",
  unavailable: (label) => "The collector for " + label + " did not run in this window.",
  not_collected: (label) => "This server does not collect " + label + ".",
  precondition: (label) => "Collecting " + label + " needs a setup step on the monitored server first.",
};

/**
 * The sentence a strip or row shows in place of its chart, from the read's answer as readTool returns it (`{ kind, status, message }`),
 * or null when the answer carries data. A status word other than ok always yields a sentence: the read's own text when it gave one,
 * else one per word. A failed read says so, and a read that was never answered says that, so no strip is drawn as a quiet line.
 */
export function timelineStatusSentence(res, label) {
  if (!res || res.kind === "aborted") return label + " was not read.";
  if (res.kind === "error" || res.kind === "auth") return label + " could not be read: " + res.message;
  if (res.kind === "empty") {
    const text = typeof res.message === "string" ? res.message.trim() : "";
    if (text) return text;
    const fallback = STATUS_FALLBACKS[res.status];
    return fallback ? fallback(label) : label + " answered " + (res.status || "nothing") + ".";
  }
  return null;
}

/* #12898: on a marker row, status "empty" is a look that reported nothing, so the read's text moves to the hover. Strips and Restarts keep it:
   a trend answers "empty" when nothing was measured. An offline server's collected-through sentence stays on screen. */
const foundNothing = (res) => !!res && res.kind === "empty" && res.status === "empty" && !res.notHeld && !(res.data && res.data.collected_through_note);

/* Blocking answers "empty" with its sentence in `finding` and no `message`, which the page's reader takes for data. */
const withFindingAsMessage = (res) => {
  const body = res && res.kind === "data" ? res.data : null;
  return body && body.status === "empty" && typeof body.finding === "string"
    ? { kind: "empty", status: "empty", message: plainText(body.finding), hints: body.hints || null, data: body }
    : res;
};

/* Instance events carry the signals and the cluster beside them, so a list with no event can be a data answer: `events_status` and `events_note` say
   why it is empty, and with no `events_status` it is a quiet one (#13135). */
const withEventsStatus = (res) => {
  const body = res && res.kind === "data" ? res.data : null;
  if (!body || !Array.isArray(body.events) || body.events.length || body.truncated === true) return res;
  return {
    kind: "empty", status: body.events_status || "empty", message: plainText(body.events_note || ""), notHeld: !!body.events_status,
    hints: { window_truncated: body.window_truncated === true }, data: body,
  };
};

/* A server logs only the autovacuum runs its settings ask for, so no logged run is not no run (#12904). */
const NONE_LOGGED = "None logged";

/** The short line of a marker row that found nothing. It claims no more than the read looked at. */
function quietLine(key, res) {
  const none = key === "autovacuum" ? NONE_LOGGED : "None reported";
  if (res.hints && res.hints.window_truncated === true) return none + ", but the store does not cover the whole window.";
  /* #13326: the events of a window whose newest reads failed. The failure itself is in the hover. */
  const failed = (res.data && res.data.failed_run_note) || (res.hints && res.hints.failed_run_note);
  return none + (failed ? " in this window, but the newest read failed." : " in this window.");
}

const rowsOf = (res, key) => (res && res.kind === "data" && res.data && Array.isArray(res.data[key]) ? res.data[key] : []);

/** A strip: its series and, when no series has a point, the sentence that replaces the chart. */
function strip(key, title, unit, res, label, series, extra) {
  const hasPoints = series.some((s) => s.points.length > 0);
  const status = timelineStatusSentence(res, label);
  return {
    key, title, unit, series, min: 0, ...(extra || {}),
    note: hasPoints ? null : (status || "No " + label + " in this window."),
    /* A status sentence on an answer that drew nothing: kept apart so the page can tell an answered "empty" from a read that said nothing. */
    status: hasPoints ? null : status,
  };
}

/** A marker row: its marks and, when there are none, the sentence that replaces them. */
function markerRow(key, title, color, answer, label, marks, limit, capText = (n) => "newest " + n + " shown") {
  const res = withFindingAsMessage(answer);
  const status = timelineStatusSentence(res, label);
  return {
    key, title, color, markers: marks,
    note: marks.length ? null : key !== "restarts" && foundNothing(res) ? quietLine(key, res) : (status || (key === "autovacuum" ? NONE_LOGGED : "None") + " in this window."),
    status: marks.length ? null : status,
    /* The read was capped, so marks may be missing. The note comes from the read's own
       `truncated` flag (#12339), never from the mark count: a page of exactly `limit` rows that held everything is not capped, and the alerts row
       filters to (start, end] after the cut, so a count of what is left would hide a cap the filter thinned. `limit` only words the note. */
    capNote: limit && res && res.kind === "data" && res.data && res.data.truncated === true ? capText(limit) : null,
  };
}

/** The marks of a row list: one per row with a readable time, in time order. */
function marksOf(rows, timeKey, textOf) {
  const out = [];
  for (const r of rows) {
    const d = parseUtc(r && r[timeKey]);
    if (d) out.push({ t: d.getTime(), text: textOf(r) });
  }
  return out.sort((a, b) => a.t - b.t);
}

/** What a logged run was about. A run stored without its `autovacuum` part has only its time. */
function autovacuumRunText(r) {
  if (!r.autovacuum) return "Autovacuum run";
  return (r.database_name ? r.database_name + "." : "") + r.autovacuum.relation_name + (r.autovacuum.kind === "analyze" ? " (analyze)" : "");
}

/** The reads the timeline asks, by key: `[key, tool param overrides, row cap or 0]`. The tool name comes from the registry. */
export const TIMELINE_READ_PARAMS = {
  waits: {}, cpu: {}, server: {}, checkpoints: {},
  blocking: { limit: 50, one_per_root: true }, deadlocks: { limit: 25 }, config: { limit: 100 },
  schema: { limit: 50 }, logs: { min_severity: "ERROR", limit: 50 }, vacuum: { family: "autovacuum", limit: 100 }, events: { limit: 50 },
  /* #12339: the alert log is the engine-neutral get_alert_history, scoped to this server by the same `server` parameter; newest first. */
  alerts: { limit: 100 },
};

/**
 * The strips and marker rows from the reads' answers (`reads[key]` is `{ kind, data, message, status }` as readTool returns it).
 * One read's failure or status never reaches another strip: each keeps its own sentence. `window` (`{ windowStart, windowEnd }` in epoch ms,
 * as windowFromHours gives it) is the span the axis covers: the alert read takes whole hours, so a row at or before the start or after the
 * end is dropped to keep the row to (start, end], the half-open span every windowed read answers.
 */
export function buildTimeline(reads, window) {
  /* Wait load by class: the busiest few classes as lines, the rest folded out of the legend by the cap (the read's total is not redrawn). */
  const loadPoints = rowsOf(reads.waits, "points");
  const classTotals = new Map();
  for (const p of loadPoints) for (const c of p.classes || []) {
    if (c.wait_ms_per_second != null) classTotals.set(c.wait_class, (classTotals.get(c.wait_class) || 0) + c.wait_ms_per_second);
  }
  const classes = [...classTotals.entries()].sort((a, b) => b[1] - a[1]).slice(0, CLASS_COLORS.length - 1).map(([name]) => name);
  const waitSeries = classes.map((name, i) => ({
    label: name, color: CLASS_COLORS[i],
    points: toTimed(loadPoints, "collection_time", (p) => {
      const c = (p.classes || []).find((x) => x.wait_class === name);
      /* The read leaves out a class with no wait in the bucket. A null total means nothing watched it. */
      return c ? c.wait_ms_per_second : p.total_wait_ms_per_second != null ? 0 : null;
    }),
  }));

  const checkpointRows = rowsOf(reads.checkpoints, "points");
  const serverRows = rowsOf(reads.server, "points");
  /* The two wait samplers count differently, so the load starts where the sampler changed inside the window. */
  const samplerChanged = parseUtc(reads.waits && reads.waits.kind === "data" && reads.waits.data ? reads.waits.data.instrument_changed_at : null);
  /* #13957: "Sampled" only when the answer says a sampler fed it. A read still running, failed or empty names no instrument. */
  const sampled = reads.waits && reads.waits.kind === "data" && reads.waits.data && reads.waits.data.instrument === "estimated";
  const strips = [
    strip("waits", sampled ? "Sampled wait load by class" : "Wait load by class", "ms/sec", reads.waits, "wait load", waitSeries,
      { capNote: samplerChanged ? "Starts at " + axisTime(samplerChanged, true) + ", when the sampler changed" : null }),
    strip("cpu", "CPU", "%", reads.cpu, "instance CPU", [
      { label: "CPU", color: "#2eaef1", points: toTimed(rowsOf(reads.cpu, "samples"), "sample_time", (r) => r.cpu_percent) },
    ], { max: 100 }),
    strip("tps", "Transactions per second", "tx/sec", reads.server, "server transactions", [
      { label: "Transactions", color: "#81c784", points: toTimed(serverRows, "collection_time", (r) => r.transactions_per_second) },
    ]),
    strip("temp", "Temp spill", "per second", reads.server, "temp-file spill", [
      { label: "Temp bytes", color: "#ffb74d", points: toTimed(serverRows, "collection_time", (r) => r.temp_bytes_per_second) },
    ], { format: fmtBytes }),
    strip("checkpoints", "Checkpoints", "per bucket", reads.checkpoints, "checkpoints", [
      { label: "Timed", color: "#9aa5b1", points: toTimed(checkpointRows, "collection_time", (r) => r.checkpoints_timed) },
      { label: "Requested", color: "#ef5350", points: toTimed(checkpointRows, "collection_time", (r) => r.checkpoints_requested) },
      /* Only a standby makes restart points, so a primary gets no flat third line. */
      ...(checkpointRows.some((r) => r.restartpoints > 0)
        ? [{ label: "Restart points", color: "#81c784", points: toTimed(checkpointRows, "collection_time", (r) => r.restartpoints) }] : []),
    ]),
  ];

  /* Restarts: a bucket the checkpoint trend flags as holding a postmaster restart, and a bucket the server trend flags counter_reset
     (a stats reset or a crash restart), and the restarts and failovers a cloud provider lists. Each mark names its own. */
  const restartMarks = [
    ...marksOf(checkpointRows.filter((p) => p.restart === true), "collection_time", () => "Postmaster restart"),
    ...marksOf(serverRows.filter((p) => p.counter_reset === true), "collection_time", () => "Stats reset or crash restart"),
    ...marksOf(rowsOf(reads.events, "events").filter((e) => e.event_kind === "restart" || e.event_kind === "failover"), "event_time", (e) => eventWords(e.event_kind) + " (instance event)"),
  ].sort((a, b) => a.t - b.t);
  /* Only the checkpoint read can say "None". A clean restart resets no statistics, and a cloud's event list leaves out crashes. */

  const rows = [
    markerRow("blocking", "Blocking roots", "#2a78d6", reads.blocking, "blocking",
      marksOf(rowsOf(reads.blocking, "chains"), "captured_at", (r) => (r.root_pid === 0 ? "Prepared transaction" : "Root PID " + r.root_pid) + (r.total_victims != null ? ", " + r.total_victims + " blocked" : "")),
      TIMELINE_READ_PARAMS.blocking.limit, (n) => "worst " + n + " shown"),
    markerRow("deadlocks", "Deadlocks", "#ef5350", reads.deadlocks, "deadlocks",
      marksOf(rowsOf(reads.deadlocks, "deadlocks"), "occurred_at", () => "Deadlock"), TIMELINE_READ_PARAMS.deadlocks.limit),
    markerRow("config", "Config changes", "#ffb74d", reads.config, "configuration changes",
      marksOf(rowsOf(reads.config, "changes"), "changed_at", (r) => r.name + (r.new_value != null ? " = " + r.new_value : "")), TIMELINE_READ_PARAMS.config.limit),
    markerRow("schema", "Schema changes", "#64b5f6", reads.schema, "schema changes",
      marksOf(rowsOf(reads.schema, "changes"), "detected_at", (r) => (pgSchemaChangeKind(r) + " " + pgSchemaObject(r)).trim()), TIMELINE_READ_PARAMS.schema.limit),
    markerRow("restarts", "Restarts", "#ef5350", reads.checkpoints, "restarts", restartMarks),
    markerRow("logs", "Log errors", "#ef5350", reads.logs, "log errors",
      marksOf(rowsOf(reads.logs, "events"), "occurred_at", (r) => (r.severity || "ERROR") + (r.family ? " " + logFamilyWord(r.family) : "")), TIMELINE_READ_PARAMS.logs.limit),
    markerRow("autovacuum", "Autovacuum runs", "#4db6ac", reads.vacuum, "autovacuum runs",
      marksOf(rowsOf(reads.vacuum, "events"), "occurred_at", autovacuumRunText), TIMELINE_READ_PARAMS.vacuum.limit),
    markerRow("events", "Instance events", "#ce93d8", withEventsStatus(reads.events), "instance events",
      marksOf(rowsOf(reads.events, "events"), "event_time", (r) => eventWords(r.event_kind) || "Instance event"), TIMELINE_READ_PARAMS.events.limit),
    markerRow("alerts", "Alerts", "#ff7043", reads.alerts, "alerts",
      marksOf(rowsOf(reads.alerts, "alerts"), "alert_time", (r) => (r.metric_name || "Alert") + (r.severity ? " (" + r.severity + ")" : ""))
        .filter((m) => !window || (m.t > window.windowStart && m.t <= window.windowEnd)),
      TIMELINE_READ_PARAMS.alerts.limit),
  ];
  return { strips, rows };
}

/**
 * A brushed span of the axis, as the parameters get_pg_top_queries takes: whole-second ISO-8601 UTC stamps. The span is half-open,
 * (window_start, window_end], like every windowed read, so a sample stamped exactly at the start belongs to the range before it and
 * one stamped at the end belongs to this one. Both ends round the same way (to the nearest second) and are held inside the axis, so
 * two brushes that meet at one instant (a to b, then b to c) get the same stamp for b and never count a sample twice. Returns null
 * for a span with no width once rounded.
 */
export function brushWindow(fromMs, toMs, domain) {
  if (!(isFinite(fromMs) && isFinite(toMs)) || !domain) return null;
  const lo = Math.max(domain.from, Math.min(fromMs, toMs));
  const hi = Math.min(domain.to, Math.max(fromMs, toMs));
  const start = Math.round(lo / 1000) * 1000;
  const end = Math.round(hi / 1000) * 1000;
  if (!(end > start)) return null;
  const iso = (ms) => new Date(ms).toISOString().replace(/\.\d{3}Z$/, "Z");
  return { window_start: iso(start), window_end: iso(end) };
}
