/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { fmtMs, fmtInt, fmtNum, fmtPct, fmtBytes, fmtStatusWord, groupDigits, sevClass, el, disclosure, trendSubject } from "../../util.js";
import { detailColumn, logFamilyWord, firstSentence, spillWord, eventWords, cacheWord, rollbackWord, evictionNoteShort, pgTopWaitsHint, pgInsightsNotJoinedLine } from "../../pg-grid-text.js";
import { plainText } from "../../plain-text.js";
import { setPanelSignal, getPanelSignal, drawController } from "../../panels.js";
import { panelSlot } from "../../refresh-in-place.js";
import { codeDisclosure, listCell, pgQueryIdText, fanout, pickerControl, tablePanel, withPgQueryLinks } from "./shared.js";
import { pgBlockingTreeColumn } from "../block-chain.js";

/**
 * A duration cell that honours the PostgreSQL collectors' −1 "not applicable" sentinel.
 *
 * −1 is deliberate on that side — 0 would read as "started this instant", which is a measurement rather than
 * an absence — and it reaches the wire, because the reader coalesces the NULL rather than propagating it. The
 * shared ms formatter would print "−1 ms", which reads as a measurement again, one row further on.
 */
function sentinelDuration(key) {
  return (row) => {
    const value = row[key];
    return document.createTextNode(value == null || value < 0 ? "—" : fmtMs(value));
  };
}

/* ─────────────────────────── composites ─────────────────────────── */

/* Two panels chain reads or reshape rows, so they are built by hand rather than declared. Both were already on
   the page before the tabs existed; they keep their behaviour and move into the tab that owns them. */

export const PG_EVICTION_STATS = [
  { key: "evictions.eviction_passes_in_window", label: "Eviction passes", format: "int" },
  { key: "evictions.max_entries", label: "pg_stat_statements.max", format: "int" },
];

/* The denominator tiles. captures_total is the number of times the collector LOOKED; without it a zero-row
   chain grid cannot be told from a collector that never ran, and both are an absence of rows. */
export const PG_BLOCKING_STATS = [
  { key: "captures_total", label: "Captures", format: "int" },
  { key: "captures_with_blocking", label: "With blocking", format: "int" },
  { key: "pct_of_captures_with_blocking", label: "Of captures (%)", format: "num1" },
  { key: "worst_chain_victims", label: "Worst chain victims", format: "int" },
  { key: "worst_chain_root_state", label: "Root state", format: "text", small: true, wrap: true },
  { key: "cycles_sampled", label: "Cycles", format: "int" },
];

/* Every total here is the WINDOW's (#3653): the read computes them in the same statement as the rows, above
   its LIMIT, so "Temp files" is every database that moved and not the twenty the grid below shows. Until
   #3653 these were sums over the returned rows and the labels said so ("Databases returned", "Cache hit %
   (of returned)") - the A7 census carried that as its one stated allowance, and relabelling here is half of
   what retired it. `database_count` is the window's count and `databases_returned` the page's; `truncated`
   is OBSERVED by the read (a limit + 1 fetch), not inferred from the cap. */
export const PG_DATABASE_STATS = [
  { key: "database_count", label: "Databases active", format: "int" },
  { key: "total_temp_files", label: "Temp files", format: "int" },
  { key: "total_temp_bytes", label: "Temp bytes", format: "bytes" },
  { key: "top_spiller", label: "Biggest spiller", format: "text", small: true, wrap: true },
  { key: "total_deadlocks", label: "Deadlocks", format: "int" },
  { key: "cache_hit_pct", label: "Cache hit %", format: "num2" },
  { key: "truncated", pageCut: "The window held more databases than the grid below lists.", label: "Truncated", format: "bool" },
  /* Named on the tile rather than only per row: every total beside it is a LOWER BOUND when this is true,
     and a reader has to see that before drawing a conclusion from any of them. */
  { key: "statistics_were_reset_in_window", label: "Stats reset in window", format: "bool" },
];

/* #7394: the Query Duration Trend as charts, the series groups of the desktop viewer's PgQueryDurationTrendHost: duration (mean beside the
   bucket's peak) and the call rate are two units, so two charts over the one read. A point with no calls has a null mean, which stays a gap. */
/* The bucket's single worst interval is drawn in the ramp's light grey: beside its pooled twin in the ramp's second blue, two lines of one hue cannot be told apart in the legend. */
const PEAK_COLOR = "#e0e0e0";
export function pgQueryDurationTrendSpecs(ctx) {
  const common = { viz: "line", rowsKey: "points", xKey: "collection_time", span: 2, hideEmptySeries: true };
  const empty = "No statement recorded execution time in this window, so there is nothing to follow.";
  return [
    {
      ...common,
      title: "Query Duration Trend",
      subtitle: "the statement with the most execution time",
      /* #7428: names the statement the read followed. */
      subtitleFrom: (data) => {
        const subject = trendSubject(data && data.queryid ? "query ID " + data.queryid : null, data && data.queryid_source);
        return subject ? subject : null;
      },
      series: [
        { key: "mean_exec_ms", label: "Avg ms/exec" },
        /* #3960: a point is a bucket of intervals, so its costliest single interval rides beside the pooled mean. */
        { key: "peak_mean_exec_ms", label: "Peak ms/exec", color: PEAK_COLOR },
      ],
      format: "num2",
      unit: "ms",
      emptyText: empty,
      /* #7410: one plain sentence for a true negative. The tool's text (which also says a statement can be evicted) is behind "More detail". */
      emptyLine: "No statement execution time to chart in this window.",
    },
    {
      ...common,
      hideWhenNoRows: true,
      title: "Statement Calls per Second",
      subtitle: "the same statement",
      subtitleFrom: (data) => (data && data.queryid ? "query ID " + data.queryid : null),
      series: [{ key: "calls_per_second", label: "Calls/sec" }],
      format: "num2",
      unit: "calls/s",
      emptyText: empty,
    },
  ];
}

/* #12769: connections. The words here are the Viewer's (ViewerPostgresDisplay.cs). */
export const PG_CONNECTION_GROUPINGS = [
  { value: "state", label: "State" },
  { value: "database", label: "Database" },
  { value: "user", label: "User" },
  { value: "application", label: "Application" },
  { value: "client", label: "Client" },
];

export const PG_CONNECTION_REDACTED_NOTE =
  "Some session states and client addresses are hidden from the monitoring login. Grant it pg_read_all_stats to see them.";

export const PG_CONNECTION_NO_RATE =
  "No new sessions rate in this window. PostgreSQL 14 and later count new sessions, and a rate needs two captures no more than 5 minutes apart.";

/** The trend points with the usable ceiling on each, when the answer has one. */
export function pgConnectionStatePoints(data) {
  const points = (data && data.points) || [];
  const ceiling = data ? data.usable_ceiling : null;
  /* #12836: the ceiling shares the states' axis, so its line is drawn only when use reaches half of it. */
  const inUse = (p) => ["active", "idle", "idle_in_transaction", "hidden", "other"].reduce((sum, k) => sum + (Number(p[k]) || 0), 0);
  return ceiling == null || !points.some((p) => inUse(p) >= ceiling / 2) ? points : points.map((p) => ({ ...p, usable_ceiling: ceiling }));
}

export function pgConnectionTrendSpecs(ctx) {
  const common = { viz: "line", rowsKey: "points", xKey: "collection_time", span: 2, hideEmptySeries: true, bucketKey: "bucket_minutes" };
  const empty = "No connections were captured in this window.";
  return [
    {
      ...common,
      title: "Connections by State",
      subtitle: "one capture a minute, ceiling is max_connections less reserved slots",
      subtitleFrom: (data) =>
        data && data.usable_ceiling != null ? "one capture a minute, usable ceiling is " + fmtInt(data.usable_ceiling) : null,
      dataStartNote: true,
      pointsFrom: pgConnectionStatePoints,
      series: [
        { key: "active", label: "Active" },
        { key: "idle", label: "Idle" },
        { key: "idle_in_transaction", label: "Idle in transaction" },
        { key: "hidden", label: "Hidden" },
        { key: "other", label: "Other" },
        { key: "usable_ceiling", label: "Usable ceiling" },
      ],
      format: "int",
      unit: "connections",
      emptyText: empty,
    },
    {
      ...common,
      title: "New Sessions per Minute",
      dataStartNote: true,
      subtitle: "",
      series: [{ key: "new_sessions_per_minute", label: "New sessions/min" }],
      format: "num2",
      unit: "sessions/min",
      emptyText: empty,
      noSeriesText: PG_CONNECTION_NO_RATE,
    },
  ];
}

/** The breakdown grid's columns: the first one is headed by the grouping. */
export function pgConnectionColumns(groupBy) {
  const grouping = PG_CONNECTION_GROUPINGS.find((g) => g.value === groupBy) || PG_CONNECTION_GROUPINGS[0];
  return [
    { key: "name", label: grouping.label, wrap: true },
    { key: "connections", label: "Connections", format: "int" },
    { key: "new_connections", label: "New", format: "int" },
    { key: "long_idle_connections", label: "Idle 10 min+", format: "int" },
    { key: "max_state_seconds", label: "Longest in State", align: "right", hint: "A filter on this column compares seconds.", display: (row) => (row.max_state_seconds == null ? "—" : fmtMs(row.max_state_seconds * 1000)), sortValue: (row) => row.max_state_seconds },
    { key: "peak_connections", label: "Peak", format: "int" },
    { key: "peak_time", label: "Peak Time", format: "time" },
  ];
}

export function pgConnectionNote(data) {
  return data && data.state_is_redacted === true ? PG_CONNECTION_REDACTED_NOTE : null;
}

let pgConnectionGroupBy = "user";

export function pgConnectionBreakdownPanel(read, server, ctx) {
  const slot = panelSlot();
  let drawing = null;
  const outer = getPanelSignal();
  const draw = () => {
    if (drawing) drawing.abort();
    const mine = drawController(outer);
    drawing = mine;
    const prior = getPanelSignal();
    setPanelSignal(mine.signal);
    const control = pickerControl("Group by", PG_CONNECTION_GROUPINGS, (value) => {
      pgConnectionGroupBy = value;
      draw();
    }, pgConnectionGroupBy);
    const word = PG_CONNECTION_GROUPINGS.find((g) => g.value === pgConnectionGroupBy) || PG_CONNECTION_GROUPINGS[2];
    const panel = tablePanel(
      "Connections by " + word.label,
      read,
      { server, hours: ctx.hours, group_by: pgConnectionGroupBy, limit: 25 },
      "groups",
      pgConnectionColumns(pgConnectionGroupBy),
      "newest sample, peak over the range",
      "No connections were captured in this window.",
      2,
      null,
      null,
      null,
      control,
      null,
      null,
      false,
      null,
      false,
      { noteFrom: pgConnectionNote }
    );
    setPanelSignal(prior);
    slot.show([panel]);
  };
  draw();
  return slot.outer;
}

export const PG_SESSION_ENDING_COLUMNS = [
  { key: "database", label: "Database" },
  { key: "sessions", label: "Sessions", format: "int" },
  { key: "sessions_abandoned", label: "Abandoned", format: "int" },
  { key: "sessions_fatal", label: "Fatal", format: "int" },
  { key: "sessions_killed", label: "Killed", format: "int" },
];

/* #12898: why the grid is all dashes. tup_returned is filled on every version once two counter samples are in the window, so
   it tells a missing sample apart from a server with no session counters. */
export function pgSessionEndingNote(data) {
  const rows = data && Array.isArray(data.databases) ? data.databases : [];
  if (!rows.length || rows.some((r) => PG_SESSION_ENDING_COLUMNS.slice(1).some((c) => r[c.key] != null))) return null;
  if (rows.some((r) => r.tup_returned != null)) return "No session figures: PostgreSQL 14 and later count them.";
  return "No session figures: this range does not hold two counter samples (one is stored every 15 minutes).";
}

/* Temp FILES beside temp BYTES, because the split is the finding: many small spill files is a work_mem
   slightly under what a constant plan needs, a few enormous ones is a plan or index problem no work_mem
   makes acceptable. Deadlocks stay a count - they are discrete events, and a per-second rate would render
   every real one as four leading zeros. */
/* #7394: the Database Trend as charts, the four groups of the desktop viewer's PgDatabaseTrendHost. The percentages share one 0 to 100 axis, the
   rates and the byte counts each get their own because their magnitudes differ by orders. Temp FILES stay beside Deadlocks as counts, as before:
   discrete events, where a per-second rate would render every real one as four leading zeros. `counter_reset` marks an interval across a
   statistics reset (a vertical marker on each chart), since the step it leaves is the counters starting over, not the workload. */
export function pgDatabaseTrendSpecs(ctx) {
  const common = { viz: "line", rowsKey: "points", xKey: "collection_time", span: 2, hideEmptySeries: true, resetKey: "counter_reset", resetLabel: "Stats reset" };
  const empty = "No differenced intervals for this database in the window. A trend needs at least two snapshots, so a short window is legitimately empty here.";
  return [
    {
      ...common,
      title: "Database Trend",
      subtitle: "biggest temp-file spiller, or the busiest database",
      /* #7428: names the database the read followed. */
      subtitleFrom: (data) => {
        const subject = trendSubject(data && data.database, data && data.database_source);
        return subject ? subject : null;
      },
      series: [
        { key: "cache_hit_pct", label: "Cache Hit %" },
        /* #3897: a point is a bucket of intervals; the cliff this chart exists to show is its worst one. */
        { key: "worst_cache_hit_pct", label: "Worst Hit %", color: PEAK_COLOR },
        { key: "rollback_pct", label: "Rollback %" },
      ],
      format: "pct",
      unit: "%",
      emptyText: empty,
    },
    { ...common, hideWhenNoRows: true, title: "Database Transactions per Second", series: [{ key: "transactions_per_second", label: "Transactions/sec" }], format: "num2", unit: "tx/sec", emptyText: empty },
    { ...common, hideWhenNoRows: true, title: "Database Temp Bytes", series: [{ key: "temp_bytes", label: "Temp Bytes" }], format: "bytes", emptyText: empty, allZeroText: "No temp bytes were written in this window." },
    {
      ...common,
      hideWhenNoRows: true,
      title: "Database Temp Files and Deadlocks",
      series: [
        { key: "temp_files", label: "Temp Files" },
        { key: "deadlocks", label: "Deadlocks" },
      ],
      format: "int",
      unit: "count",
      emptyText: empty,
      allZeroText: "No temp files were created and no deadlocks were recorded in this window.",
    },
  ];
}

export const PG_DEADLOCK_GRAPH_COLUMNS = [
  { key: "occurred_at", label: "When", format: "time" },
  { key: "victim_pid", label: "Victim PID", format: "id" },
  { key: "graph", label: "Graph", hint: "The whole wait graph, including every participant's statement." },
];

export const PG_DEADLOCK_COLUMNS = [
  { key: "occurred_at", label: "When", format: "time" },
  { key: "victim_pid", label: "Victim PID", format: "id" },
  { key: "participant_count", label: "Sessions", format: "int" },
  { key: "lock_modes", label: "Lock Modes" },
  { key: "resources", label: "Resources" },
  { key: "victim_statement", label: "Victim Statement", valueList: false },
  { key: "times_seen", label: "Sightings", format: "int", small: true },
];

/* #3601 the classified log events. No column for statement text, because none is stored: the fingerprint
   is the statement's identity and get_pg_top_queries carries the shape's normalised text. */
export const PG_LOG_EVENT_COLUMNS = [
  { key: "occurred_at", label: "When", format: "time" },
  { key: "family", label: "Family", small: true, display: (r) => logFamilyWord(r.family) ?? "—", sortValue: (r) => logFamilyWord(r.family) },
  { key: "severity", label: "Severity", format: "status", small: true, cellClass: (r) => (/^(FATAL|PANIC)$/.test(r.severity) ? "sev-Critical" : r.severity === "ERROR" ? "sev-Warning" : null) },
  { key: "sqlstate", label: "SQLSTATE", small: true },
  { key: "database_name", label: "Database" },
  { key: "user_name", label: "User" },
  { key: "application_name", label: "App" },
  { key: "client_address", label: "Client" },
  { key: "pid", label: "PID", format: "id", small: true },
  { key: "message", label: "Message" },
  { key: "detail", label: "Detail" },
  { key: "context", label: "Context" },
  { key: "times_seen", label: "Sightings", format: "int", small: true },
];

/* #12056: the control plane's own events (failover, restart, parameter change, maintenance, low storage) of an Aurora or RDS instance. */
export const PG_INSTANCE_EVENT_COLUMNS = [
  { key: "event_time", label: "When", format: "time" },
  { key: "event_kind", label: "Kind", small: true, display: (r) => eventWords(r.event_kind) ?? "—", sortValue: (r) => eventWords(r.event_kind) },
  { key: "source_type", label: "Source", small: true },
  { key: "source_id", label: "Instance or cluster" },
  { key: "categories", label: "Categories", small: true, display: (r) => eventWords(r.categories) ?? "—", sortValue: (r) => eventWords(r.categories) },
  { key: "message", label: "Message" },
];

/* The units whose value carries its own unit in its text. */
const SIGNAL_VALUE_TEXT = {
  bytes: (v) => fmtBytes(v),
  bytes_per_second: (v) => (v == null ? fmtBytes(v) : fmtBytes(v) + "/s"),
  milliseconds: (v) => fmtMs(v),
  microseconds: (v) => fmtMs(v == null ? v : v / 1000),
};
/* #13303: every IOPS figure is a rate, except Aurora's volume counts, which are totals of five minutes. */
const isPerSecond = (row) => String(row.unit).toLowerCase() === "count" && /iops$/i.test(row.metric) && !/^Volume/.test(row.metric);
/* A count is whole, but a small average (a queue depth of 0.4) keeps its decimals. */
const signalNumber = (v) => (v != null && (Number.isInteger(v) || Math.abs(v) >= 10) ? fmtInt(v) : fmtNum(v, 2));
const signalValueText = (row) => SIGNAL_VALUE_TEXT[String(row.unit).toLowerCase()];

/* #12056: the newest CloudWatch datapoint of each metric the same read carries beside the events. Every row has its own time, because a
   metric the exporter had not reached yet is older than its neighbours and the grid must not pass it off as current. */
export const PG_INSTANCE_SIGNAL_COLUMNS = [
  { key: "metric", label: "Metric" },
  { key: "value", label: "Value", align: "right", display: (row) => (signalValueText(row) ? signalValueText(row)(row.value) : String(row.unit).toLowerCase() === "count" ? signalNumber(row.value) : fmtNum(row.value, 2)), sortValue: (row) => row.value },
  { key: "unit", label: "Unit", small: true, display: (row) => (signalValueText(row) ? "" : isPerSecond(row) ? "per second" : row.unit) },
  { key: "metric_time", label: "Reading from", format: "time" },
  { key: "age_minutes", label: "Age (min)", format: "int", small: true },
  { key: "source_id", label: "Instance or cluster" },
];

/* #12056: the instances of the cluster in the newest snapshot the same read carries. observed_time is when the provider was asked, on AWS up to
   an hour before the snapshot. AWS gives no state or availability, and Google no parameter group status. */
export const PG_INSTANCE_MEMBER_COLUMNS = [
  { key: "member_id", label: "Instance" },
  { key: "role", label: "Role", small: true },
  { key: "state", label: "State", small: true, hideWhenEmpty: true },
  { key: "instance_class", label: "Size", hideWhenEmpty: true },
  { key: "availability", label: "Availability", small: true, hideWhenEmpty: true },
  { key: "storage_type", label: "Storage", small: true, hideWhenEmpty: true },
  { key: "parameter_group_status", label: "Parameters", small: true, hideWhenEmpty: true },
  { key: "pending_reboot", label: "Reboot pending", format: "bool", small: true, hideWhenEmpty: true },
  { key: "observed_time", label: "Read at", format: "time" },
  { key: "observed_age_minutes", label: "Age (min)", format: "int", small: true },
];

/* #12056: the maintenance the provider lists for the instance or cluster. current_apply_date is when it applies now and
   auto_applied_after_date is the date after which AWS applies it without being asked. */
export const PG_INSTANCE_MAINTENANCE_COLUMNS = [
  { key: "action", label: "Action" },
  { key: "current_apply_date", label: "Applies", format: "time" },
  { key: "auto_applied_after_date", label: "Auto-applied after", format: "time" },
  { key: "opt_in_status", label: "Opt in", small: true },
  { key: "source_id", label: "Instance or cluster" },
  { key: "description", label: "Description" },
];

/* The note over a grid that has rows is the explanation of what a row is, so the page says one sentence and keeps the read's text one click
   away. A grid with no rows has a note that says why (a refused grant, the interval), and that is drawn as the read wrote it. */
export function pgInstanceSignalsNoteShort(data) {
  const rows = data && Array.isArray(data.instance_signals) ? data.instance_signals : [];
  return rows.length > 0 ? "Each row is the newest reading of one metric from CloudWatch, Azure Monitor or Google Cloud Monitoring, with its own time. A metric the engine does not publish has no row." : null;
}

/* #13186: the cluster and maintenance notes explain their rows by the read's field names, so the page says one sentence over rows. */
export function pgClusterMembersNoteShort(data) {
  if (!data || !Array.isArray(data.cluster_members) || data.cluster_members.length === 0) return null;
  return data.cluster_members.some((m) => m.pending_reboot != null) ? "Yes under Reboot pending means a changed setting waits for a restart." : null;
}

/** The read's cluster note, or null over rows for which the panel has nothing to add to its subtitle. */
export const pgClusterNote = (data, short) => (!data || (hasRows(data, "cluster_members") && !short(data)) ? null : data.cluster_note);

/* #13208: an empty list is quiet only with the time of a snapshot whose run read it. Otherwise the note says why the list is empty. */
export function pgPendingMaintenanceNoteShort(data) {
  if (!data || !Array.isArray(data.pending_maintenance)) return null;
  const at = data.pending_maintenance_read_at ? " at " + data.pending_maintenance_read_at : "";
  if (data.pending_maintenance.length > 0) return "Work the provider has queued or offers, as of the newest snapshot" + at + ".";
  return at ? "Nothing is queued, as of the newest snapshot" + at + "." : null;
}

/* #13241: the short notes of the four cloud panels of a SQL Server. On Google and Azure, cluster_status is "precondition" only when no resource name or id is set.
   On AWS the first sentence of each list's own note says what is missing, and a refusal that follows it (#13345) is said too. A short note of an empty grid says that there is a reason, and the read's own text is one click away. */
const noteReason = (note) => {
  const [first, ...rest] = String(note).split(/(?<=\.)\s/);
  const refusal = rest.find((s) => s.startsWith("The last run in this range read nothing:"));
  return plainText(refusal ? first + " " + refusal : first);
};
function cloudEmptyNoteShort(data, note) {
  if (data.provider === "AWS") return note ? noteReason(note) : null;
  if (data.cluster_status === "precondition") {
    const setting = /Azure resource id/.test(String(data.cluster_note || "")) ? "Azure resource id" : "Google resource name";
    return "No " + setting + " is set. Set it on the server's settings.";
  }
  return String(note || "").length > 80 ? "The cloud provider has nothing to show here. More detail says why." : null;
}
const cloudNoteShort = (rowsKey, noteKey, overRows) => (data) => {
  if (!data || !Array.isArray(data[rowsKey])) return null;
  return data[rowsKey].length > 0 ? overRows : cloudEmptyNoteShort(data, data[noteKey]);
};
/* #13452: the failed read to say over stored events, or null when there is none or the list's own note already gives its reason. */
function failedReadOverRows(data) {
  const failed = hasRows(data, "events") && data.failed_run_note ? String(data.failed_run_note) : null;
  if (!failed) return null;
  const [, at, why] = /\bat (\d{4}-\d\d-\d\dT[\d:.]+Z)[^.]*\.\s+(.+)$/s.exec(failed) || [];
  if (String(data.events_note || "").includes(why || failed)) return null;
  return { full: failed, short: "A read failed" + (at ? " at " + at : "") + ", so events can be missing." };
}
/** The full note of an events panel: the list's own note, then the failed read. */
export const cloudEventsNote = (data) => {
  const failed = failedReadOverRows(data);
  return [data && data.events_note, failed && failed.full].filter(Boolean).join(" ") || null;
};
/** The PostgreSQL events panel shows its own note in full, and a short one only when a failed read is beside it. */
export const pgEventsNoteShort = (data) => (failedReadOverRows(data) ? cloudEventsNoteShort(data) : null);
/* Over rows, the events note is there only when the collector no longer reads the provider's list or did not read a part of it, so the page shows it there too. */
export const cloudEventsNoteShort = (data) => {
  if (!data || !Array.isArray(data.events)) return null;
  /* #13326: a quiet window whose newest reads failed says so for every provider. */
  if (data.events.length === 0) return !data.events_status && data.failed_run_note ? noteReason(data.failed_run_note) : cloudEmptyNoteShort(data, data.events_note);
  const failed = failedReadOverRows(data);
  return [data.events_note && noteReason(data.events_note), failed && failed.short].filter(Boolean).join(" ") || null;
};
/** #13326: the events panel's empty sentence for a short reply, with the newest failed read after it. Null keeps the panel's own. */
export const eventsEmptyText = (own) => (data) => {
  const failed = data && data.hints && data.hints.failed_run_note;
  return failed ? own + " " + noteReason(failed) : null;
};
export const cloudMetricsNoteShort = cloudNoteShort("instance_signals", "signals_note", "Each row is the newest reading of one metric, with its own time.");
export const cloudInstancesNoteShort = cloudNoteShort("cluster_members", "cluster_note", null);
export function cloudMaintenanceNoteShort(data) {
  if (!data) return null;
  /* A run that did not look or was refused has its reason after the first sentence. A failed run has only the first one. */
  const note = String(data.pending_note || "")
    .replace(/^pending_maintenance is NOT read(: the run that stored this snapshot ended as PERMISSIONS at \S+)?\. /, "")
    .replace(/^pending_maintenance /, "The queued maintenance ");
  return pgPendingMaintenanceNoteShort(data) || cloudEmptyNoteShort(data, note);
}
/* #13270: a note over rows, or a plain fact about an empty list, is quiet. A note that says why a list is empty stays yellow. */
const hasRows = (data, key) => !!data && Array.isArray(data[key]) && data[key].length > 0;
export const cloudMetricsNoteQuiet = (data) => hasRows(data, "instance_signals");
export const cloudInstancesNoteQuiet = (data) => hasRows(data, "cluster_members");
export const cloudMaintenanceNoteQuiet = (data) =>
  !!pgPendingMaintenanceNoteShort(data) || /^Darling reads no maintenance list/.test(String((data && data.pending_note) || ""));

/* #13208: an answer with data and no active worker, so a worker ran in the window before the newest sample. */
export function pgAutovacuumRanEarlierText(data) {
  const off = data && data.workers && data.workers.autovacuum === "off";
  return "No autovacuum worker is running in the newest sample. One ran earlier in this window." + (off ? " Autovacuum is off in the newest sample." : "");
}

/* #13208: names the setting when no worker ran. The setting can have changed inside the window, so the sentence says which sample it is from. */
export function pgAutovacuumOffText(data) {
  return data && data.autovacuum_newest_sample === "off" ? "No autovacuum worker ran in this window. Autovacuum is off in the newest sample." : null;
}

/* #13186: what an empty Sequence Capacity grid says when the capture held sequences the login cannot read. Null leaves the panel's own sentence. */
export function pgSequencesNotReadableText(data) {
  const n = Number(data && data.summary && data.summary.not_readable) || 0;
  return n > 0
    ? "No sequence that the monitoring login can read is at or above 10 percent used in this window. It cannot read " + n + (n === 1 ? " sequence. GRANT SELECT on it fixes that." : " sequences. GRANT SELECT on them fixes that.")
    : null;
}

/* n_distinct and correlation are the two the planner actually turns into a row estimate, so they lead.
   num2 throughout: correlation lives between -1 and 1 and num1 would round most real values to 0.0 or 1.0,
   which is the difference between "clustered" and "not" rendered as the same number. */
export const PG_COLUMN_STATS_COLUMNS = [
  { key: "schema_name", label: "Schema" },
  { key: "table_name", label: "Table" },
  { key: "column_name", label: "Column" },
  { key: "n_distinct", label: "n_distinct", format: "num2", display: (r) => (r.n_distinct > 0 ? fmtInt(r.n_distinct) : fmtNum(r.n_distinct, 2)), sortValue: (r) => r.n_distinct },
  { key: "correlation", label: "Correlation", format: "num2" },
  { key: "null_frac", label: "Null Frac", format: "num2" },
  { key: "top_value_frequency", label: "Top Value Freq", format: "num2" },
  { key: "avg_width", label: "Avg Width", format: "int" },
];

/* #12052: the fullest sequences first, as the read returns them. percent_used and the band lead because they are the question, days_to_exhaustion
   follows because it is the rate-based answer and is blank with one capture. */
/* #12103: the pg_cron jobs get_pg_cron_jobs lists, failing first, with the outcome of their last run. */
export const PG_CRON_JOB_COLUMNS = [
  { key: "job_name", label: "Job" },
  { key: "cron_database", label: "Database" },
  { key: "schedule", label: "Schedule" },
  { key: "active", label: "Active", format: "bool" },
  { key: "runs", label: "Runs", format: "int" },
  { key: "failures", label: "Failures", format: "int", cellClass: (r) => (r.failures > 0 ? "sev-Warning" : null) },
  { key: "avg_duration_seconds", label: "Avg Seconds", format: "num2" },
  { key: "max_duration_seconds", label: "Max Seconds", format: "num2" },
  { key: "last_run.status", label: "Last Run", cellClass: (r) => (r.last_run && r.last_run.status === "failed" ? "sev-Warning" : null) },
  { key: "last_run.ended", label: "Last Run Ended", format: "time" },
  { key: "last_failure.message", label: "Last Failure" },
];

/* #12096, #12097: the stored snapshots behind get_pg_disk_usage's archiving and disk figures. */
export const PG_DISK_USAGE_COLUMNS = [
  { key: "captured_at", label: "Captured", format: "time" },
  { key: "failed_count", label: "Archive Failures", format: "int" },
  { key: "archive_ready_files", label: "Files Waiting", format: "int" },
  { key: "wal_dir_bytes", label: "pg_wal Size", format: "bytes" },
  { key: "temp_dir_bytes", label: "Temp Size", format: "bytes" },
  { key: "log_dir_bytes", label: "Log Dir Size", format: "bytes" },
];

/* #12132: the workers of get_pg_autovacuum_workers' newest sample. */
export const PG_AUTOVACUUM_WORKER_COLUMNS = [
  { key: "database", label: "Database" },
  { key: "relation", label: "Relation" },
  { key: "operation", label: "Operation" },
  { key: "phase", label: "Phase" },
  { key: "percent_scanned", label: "% Scanned", format: "num1" },
  { key: "index_vacuum_count", label: "Index Passes", format: "int" },
  { key: "running_seconds", label: "Running Seconds", format: "int" },
  { key: "to_prevent_wraparound", label: "Anti-Wraparound", format: "bool" },
];

/* A phase with no counter has no figure, and a byte count reads as a size. */
function progressAmount(key) {
  return (row) => (row[key] == null ? "—" : row.unit === "bytes" ? fmtBytes(row[key]) : fmtInt(row[key]));
}

/* #12756: the operations of get_pg_progress. */
export const PG_PROGRESS_COLUMNS = [
  { key: "operation", label: "Operation" },
  { key: "command", label: "Command" },
  { key: "relation", label: "Relation" },
  { key: "database", label: "Database" },
  { key: "phase", label: "Phase" },
  { key: "running", label: "State", display: (row) => (row.running ? "Running" : "Finished"), sortValue: (row) => (row.running ? 1 : 0) },
  { key: "percent", label: "Percent of Phase", format: "num1" },
  { key: "done", label: "Done", align: "right", display: progressAmount("done"), sortValue: (row) => row.done },
  { key: "total", label: "Total", align: "right", display: progressAmount("total"), sortValue: (row) => row.total },
  { key: "unit", label: "Unit" },
  { key: "unmoved_seconds", label: "Not Moved For", align: "right", display: (row) => (row.unmoved_seconds == null ? "—" : fmtMs(row.unmoved_seconds * 1000)), sortValue: (row) => row.unmoved_seconds },
  { key: "waiting_on_pid", label: "Waiting On PID", format: "id" },
  { key: "pid", label: "PID", format: "id" },
  { key: "started_seen_at", label: "First Seen", format: "time" },
  { key: "last_seen_at", label: "Last Seen", format: "time" },
  { key: "last_moved_at", label: "Last Moved", format: "time" },
];

/* #12770: get_pg_capacity_forecast is nested, one section per resource. These make its grids' rows, one per thing forecast.
   A date is the answer's own: a wraparound with days left and no date shows none. */
const moreThanAYear = (s) => (s.reason === "more_than_a_year" ? "more than a year" : null);
const leftOut = (resource, count, noun) => ({ resource, name: null, says: count + " more " + noun + (count === 1 ? " is" : "s are") + " not listed." });

export function pgCapacityRows(data) {
  const rows = [];
  const add = (resource, unit, name, s) => rows.push({
    resource, unit, name: name ?? null, runs_out: s.date ?? moreThanAYear(s), days_left: s.days_left ?? null,
    used: s.used ?? null, limit: s.limit ?? null, growth_per_day: s.growth_per_day ?? null, says: s.sentence ?? null,
  });
  const disk = data.disk;
  /* An answer with no sections has no rows, so the panel says it is empty. */
  if (!disk) return rows;
  if (disk.volumes.length) disk.volumes.forEach((v) => add("Disk", "bytes", v.name, v));
  else add("Disk", "bytes", null, disk);
  if (disk.volumes_left_out) rows.push(leftOut("Disk", disk.volumes_left_out, "volume"));
  for (const [word, w] of [["XIDs", data.transaction_ids], ["MultiXacts", data.multixacts]]) {
    add(word, "ids", w.oldest_database, {
      ...w, used: w.oldest_age, growth_per_day: w.burn_per_day,
      limit: w.oldest_age == null || w.ids_remaining == null ? null : w.oldest_age + w.ids_remaining,
    });
  }
  const sequences = data.sequences.sequences.filter((s) => s.date != null);
  sequences.forEach((s) => add("Sequence", "pct", s.database + "." + s.schema + "." + s.sequence, {
    ...s, used: s.percent_used, limit: 100,
    sentence: s.reason === "at_limit" ? "At the limit." : "Runs out on " + s.date + " at the current rate.",
  }));
  if (!sequences.length) add("Sequence", "pct", null, data.sequences);
  if (data.sequences.sequences_left_out) rows.push(leftOut("Sequence", data.sequences.sequences_left_out, "sequence"));
  add("Connections", "count", null, data.connections);
  return rows;
}

const PG_GROWTH_WORDS = {
  no_limit: "Growing. A database has no limit of its own.",
  not_growing: "Not growing.",
  growth_uneven: "Growth is uneven, so there is no size in 90 days.",
  too_little_history: "Too little history.",
  stale: "No sample in the last 3 days.",
};

export function pgDatabaseGrowthRows(data) {
  const section = data.databases;
  if (!section) return [];
  const rows = section.databases.map((d) => ({
    database: d.database, size: d.size_bytes, growth_per_day: d.growth_bytes_per_day ?? null,
    size_in_90_days: d.size_in_90_days_bytes ?? null, says: PG_GROWTH_WORDS[d.reason] || d.reason,
  }));
  if (!rows.length) rows.push({ database: null, says: section.sentence });
  if (section.databases_left_out) rows.push({ database: null, says: leftOut("", section.databases_left_out, "database").says });
  return rows;
}

/* The unit differs by resource, so each value is formatted by its row's. */
function capacityAmount(key) {
  return (row) => {
    const v = row[key];
    if (v == null) return "\u2014";
    if (row.unit === "bytes") return fmtBytes(v);
    if (row.unit === "pct") return fmtPct(v);
    return Number.isInteger(v) ? fmtInt(v) : fmtNum(v, 2);
  };
}

/* The forecast's dates are calendar days with no time, so each prints as that day in the page's date format in every time zone. */
const localDays = (text) => (text == null ? null : String(text).replace(/\b(\d{4})-(\d\d)-(\d\d)\b/g, (m, y, mo, d) => new Date(+y, mo - 1, +d).toLocaleDateString()));

export const PG_CAPACITY_COLUMNS = [
  { key: "resource", label: "Resource" },
  { key: "name", label: "Name" },
  { key: "runs_out", label: "Runs Out", display: (row) => localDays(row.runs_out) },
  { key: "days_left", label: "Days Left", format: "num1" },
  { key: "used", label: "Used", align: "right", display: capacityAmount("used"), sortValue: (row) => row.used },
  { key: "limit", label: "Limit", align: "right", display: capacityAmount("limit"), sortValue: (row) => row.limit },
  { key: "growth_per_day", label: "Growth per Day", align: "right", display: capacityAmount("growth_per_day"), sortValue: (row) => row.growth_per_day },
  { key: "says", label: "What It Says", wrap: true, display: (row) => localDays(row.says) },
];

const bytesCell = (key) => ({ align: "right", display: (row) => (row[key] == null ? "\u2014" : fmtBytes(row[key])), sortValue: (row) => row[key] });

export const PG_DATABASE_GROWTH_COLUMNS = [
  { key: "database", label: "Database" },
  { key: "size", label: "Size", ...bytesCell("size") },
  { key: "growth_per_day", label: "Growth per Day", ...bytesCell("growth_per_day") },
  { key: "size_in_90_days", label: "Size in 90 Days", ...bytesCell("size_in_90_days") },
  { key: "says", label: "What It Says", wrap: true },
];

export const PG_SEQUENCE_CAPACITY_COLUMNS = [
  { key: "database", label: "Database" },
  { key: "sequence", label: "Sequence" },
  { key: "owner_table", label: "Owner Table" },
  { key: "owner_column", label: "Owner Column" },
  { key: "column_type", label: "Column Type" },
  { key: "percent_used", label: "% Used", format: "num2" },
  { key: "band", label: "Band", cellClass: (row) => (["warning", "critical"].includes(row.band) ? sevClass(row.band) : null), display: (row) => fmtStatusWord(row.band) },
  { key: "values_remaining", label: "Values Left", align: "right", display: (row) => (row.values_remaining == null ? "\u2014" : groupDigits(row.values_remaining)), sortValue: (row) => (row.values_remaining == null ? -1 : Number(row.values_remaining)) },
  { key: "days_to_exhaustion", label: "Days Left", format: "num1" },
];

/* filtered_pct is the recommendation and worst_estimate_error_ratio is the counter-argument: high filtering
   says index this, a high error ratio says the planner is wrong about it and an index may not help. Both on
   the same row so neither is read alone. */
export const PG_PREDICATE_COLUMNS = [
  { key: "schema_name", label: "Schema" },
  { key: "table_name", label: "Table" },
  { key: "column_name", label: "Column" },
  { key: "operator", label: "Op" },
  { key: "queryid", label: "Query ID", mono: true, display: pgQueryIdText() },
  { key: "rows_evaluated", label: "Rows Evaluated", format: "int" },
  { key: "rows_filtered", label: "Rows Filtered", format: "int" },
  { key: "filtered_pct", label: "Filtered %", format: "num1" },
  { key: "worst_estimate_error_ratio", label: "Worst Est. Error", format: "num2" },
  { key: "sample_rate", label: "Sample Rate", format: "num2" },
  /* #7428: the statement behind the id, last like Top Query Shapes, so the numbers stay on the page. Null until the
     hourly capture reaches the id, and always null for "no statement". */
  { key: "query_text", label: "Query", wrap: true, valueList: false, render: (row) => codeDisclosure(row.query_text) },
];

const lockRelationText = (r) => r.relation_name || (r.relation_oid != null ? "OID " + r.relation_oid : null);

/* granted is second, right beside the mode, because an ungranted lock is the entire finding and burying it
   among the counts would make a contended server look like a busy one. */
export const PG_LOCK_STATS_COLUMNS = [
  { key: "mode", label: "Mode" },
  { key: "granted", label: "Granted", format: "bool" },
  { key: "lock_type", label: "Type" },
  { key: "database_name", label: "Database" },
  /* #13294: pg_locks covers every database and pg_class only the connected one, so a lock elsewhere has an OID and no name. */
  { key: "relation_name", label: "Relation", display: lockRelationText, sortValue: lockRelationText },
  { key: "captures", label: "Captures", format: "int" },
  { key: "max_backends", label: "Max Backends", format: "int" },
  { key: "max_wait_ms", label: "Worst Wait", format: "ms" },
];

/* queryid, calls and the three time columns are the answer; the block counters are not on this grid. Temp
   blocks written IS, because a spill is the explanation for a statement whose time makes no sense from its
   row count, and it is the one counter PostgreSQL exposes that changes what you would do next. */
export const PG_PLAN_COLUMNS = [
  { key: "queryid", label: "Query ID", mono: true, display: pgQueryIdText() },
  { key: "top_node_type", label: "Top Node" },
  /* #12361: Estimated is a plan from EXPLAIN (GENERIC_PLAN): no actual rows, timings or buffers, and no duration. */
  { key: "plan_source", label: "Source", render: (row) => document.createTextNode(row.plan_source === "generic" ? "Estimated" : "Actual") },
  { key: "node_count", label: "Nodes", format: "int" },
  { key: "total_duration_ms", label: "Total", format: "ms" },
  { key: "max_duration_ms", label: "Max", format: "ms" },
  { key: "avg_duration_ms", label: "Avg", format: "ms" },
  /* CAPTURES, not executions: the collector reads an overlapping tail of the server log, so one
     execution can be seen twice. The Calls column on the grid above is the authority on how often a
     statement actually ran, and this label has to keep the two apart. */
  { key: "captures", label: "Captures", format: "int" },
  { key: "plan_hash", label: "Plan Hash", mono: true },
  /* #7428: the statement behind the id, last like Top Query Shapes, so the numbers stay on the page. Null until the
     hourly capture reaches the id, and always null for "no statement". */
  { key: "query_text", label: "Query", wrap: true, valueList: false, render: (row) => codeDisclosure(row.query_text) },
];

/* Remedy last and deliberately widest. Facet, state and observed value are what the eye scans down; the
   remedy is the sentence somebody reads once they have found the row that is wrong, and it is the column
   this panel exists for — every other reader of these rows outside the Windows Viewer sees the facet name
   and its observed value and nothing about what to do. */
/* #7410: the collector's facet names are stable, so the grid says what each one is in words (the raw name stays in the cell's tooltip and
   in the Copy/CSV rows). A name this table does not know shows as the collector wrote it. `extension_available` is the one facet whose "no"
   is not a fault: auto_explain is preload-only and never appears in pg_available_extensions, so an unconfirmed answer reads "Can't tell". */
const PLAN_CAPTURE_FACET_LABELS = {
  library_loaded: "auto_explain is loaded",
  capture_threshold: "Capture threshold is set",
  extension_available: "auto_explain is available",
  plan_text_setting: "Plans are logged as JSON",
  plan_attribution: "Plans carry a query id",
  message_locale: "Log messages are in English",
  log_line_prefix_readable: "Log line prefix is readable",
  log_capture: "Server log is readable",
};
const planFacetUnconfirmed = (row) => row.facet === "extension_available" && row.is_satisfied !== true;

const planFacetReadyText = (row) => (row.is_satisfied === true ? "yes" : row.engine_limit === true ? "engine limit" : row.is_satisfied === false ? (planFacetUnconfirmed(row) ? "can't tell" : "no") : "—");

export const PG_PLAN_CAPTURE_READINESS_COLUMNS = [
  { key: "facet", label: "Facet", display: (row) => PLAN_CAPTURE_FACET_LABELS[row.facet] || String(row.facet ?? "—"), sortValue: (row) => PLAN_CAPTURE_FACET_LABELS[row.facet] || row.facet },
  {
    key: "is_satisfied",
    label: "Ready",
    /* #8912: an engine limit (plan_attribution on Aurora before PostgreSQL 14, log_capture on Azure HorizonDB) is not a "no" to act on, so it says what it is. From 14 the row reads "no" and its fix names log_destination (#12048). */
    display: planFacetReadyText,
    copyValue: planFacetReadyText,
    cellClass: (row) => (planFacetReadyText(row) === "no" ? "sev-Warning" : null),
    sortValue: (row) => (row.is_satisfied === true ? 2 : planFacetUnconfirmed(row) || row.engine_limit === true ? 1 : 0),
  },
  { key: "observed", label: "Observed", mono: true, wrap: true, cellClass: () => "flow-cell", display: (row) => (planFacetUnconfirmed(row) ? "not listed" : row.observed ?? "—"), sortValue: (row) => row.observed },
  detailColumn("detail", "What it means and the fix", (text) => firstSentence(text, 110) || null,
    "The first sentence of what this setting does to plan capture and how to change it. Click for the full text.",
    { wrap: true, detailRepeats: true, detailMax: 120, cellClass: () => "flow-cell" }),
  { key: "last_observed", label: "Last Seen", format: "time", small: true },
];

/* Verdict beside the setting, then the value, then the prose columns widest and last - the same reading
   order as the readiness grid above it: scan down setting and verdict to find the row that is off, then
   read across for what it unlocks, what it costs, and what to type. remedy is the column the panel exists
   for and is worded for the server's hosting flavour by the read, not by this file. */
export const PG_LOGGING_AUDIT_COLUMNS = [
  { key: "setting", label: "Setting", mono: true },
  { key: "verdict", label: "Verdict", hint: "Describes the log lines each setting writes. Partial means a threshold is filtering, which is the recommended state for log_min_duration_statement." },
  /* #7410: the unit sits with its value and the source is its tooltip, so the long-text columns have the width. */
  {
    key: "value",
    label: "Value",
    mono: true,
    render: (row) => el("span", { title: row.source ? "From " + row.source : null }, [row.value == null || row.value === "" ? "—" : String(row.value) + (row.unit ? " " + row.unit : "")]),
    sortValue: (row) => row.value,
  },
  /* #7539: reload or restart is one word, so it takes the width of that word and wraps the rest ("reload; applies to connections opened after it")
     instead of holding the widest column; the width goes to the three text columns. */
  { key: "change_needs", label: "Change needs", small: true, wrapHead: true, cellClass: () => "change-cell" },
  /* #7539: Recommended and Unlocks show their first sentence and open the whole text on a click, as Cost and remedy does, and all three run the text
     through plainText: the service words these for an MCP client ("through get_pg_top_queries"), and a web reader has no tool to call. */
  detailColumn("recommended", "Recommended", (text) => firstSentence(plainText(text), 70) || null,
    "The first sentence of what to set. Click for the full text.", { wrap: true, detailRepeats: true, detailMax: 70, cellClass: () => "flow-cell flow-narrow" }),
  detailColumn("unlocks", "Unlocks", (text) => firstSentence(plainText(text), 70) || null,
    "The first sentence of what this setting makes visible. Click for the full text.", { wrap: true, detailRepeats: true, detailMax: 70, cellClass: () => "flow-cell flow-mid" }),
  {
    key: "remedy",
    label: "Cost and remedy",
    cellClass: () => "flow-cell",
    sortable: false,
    copyValue: (row) => row.remedy ?? "",
    render: (row) => {
      const texts = [["Remedy. ", row.remedy], ["Cost. ", row.cost_note]].filter(([, t]) => t).map(([head, t]) => [head, plainText(String(t))]);
      if (!texts.length) return document.createTextNode("—");
      const parts = texts.map(([head, t]) => el("p", { class: "cell-detail-text" }, [el("strong", {}, [head]), t]));
      return disclosure(firstSentence(texts[0][1], 70), parts, { max: 70, cell: true, whole: texts.map(([, t]) => t).join("\n") });
    },
  },
  /* #7410: not drawn, still in Copy and the CSV: the fields the Value cell and the remedy cell fold in. */
  { key: "unit", label: "Unit", exportOnly: true },
  { key: "source", label: "Source", exportOnly: true },
  { key: "cost_note", label: "Cost", exportOnly: true },
];

/* #7410: the query text is the third column, with room to read (`query-cell`), and not the last one cut off after a few characters.
   #7731: the Database is first, because one Query ID in two databases is two rows with different figures and the row has to say which.
   The reply always carries a name (`database <id>` when none was collected), so the cell is plain text. The three counters only some engines fill (temp blocks, WAL, peak memory) leave the grid when every row of the
   reply holds 0 or nothing, which the reply says, so no engine name is tested. */
/* #12055: what an empty Top Waits cell says, by the row's waits_status. */
const PG_WAITS_STATUS_WORDS = {
  no_samples: "No samples",
  sampler_off: "Sampler off",
  unreadable: "Unreadable",
};

/** #12055: the grid's columns with the Top Waits hint worded by the answer's instrument. */
export function pgTopQueryColumnsFor(data) {
  const hint = pgTopWaitsHint(data);
  return PG_TOP_QUERY_COLUMNS.map((c) => (c.key === "waits" ? { ...c, hint } : c));
}

/** One sampled wait as "Type:Event". CPU / Running is a sample where the backend was not waiting, so it reads "CPU". */
function pgWaitLabel(w) {
  if (w.event_type === "CPU") return "CPU";
  return [w.event_type, w.event].filter((part) => part != null && part !== "").join(":") || "Unknown";
}

/** The Top Waits cell as one line, for Copy and the CSV (the cell itself is several lines). */
function pgStatementWaitsText(row) {
  const waits = Array.isArray(row.waits) ? row.waits : [];
  if (!waits.length) return PG_WAITS_STATUS_WORDS[row.waits_status] || "";
  return waits.map((w) => pgWaitLabel(w) + " " + Number(w.pct_of_statement_samples).toFixed(1) + "%").join(", ");
}

export const PG_TOP_QUERY_COLUMNS = [
  { key: "database_name", label: "Database" },
  { key: "queryid", label: "Query ID", mono: true },
  /* #12050: the first 16 bytes of the sha256 of the normalized text, the same in every database and on every server. Null where the text is withheld or not stored yet. */
  { key: "statement_fingerprint", label: "Fingerprint", mono: true },
  { key: "query_text", label: "Query", wrap: true, valueList: false, cellClass: () => "query-cell", render: (row) => codeDisclosure(row.service_statement && row.query_text ? "[Performance Monitor's own statement] " + row.query_text : row.query_text) },
  { key: "calls", label: "Calls", format: "int" },
  { key: "total_exec_time_ms", label: "Total", format: "ms" },
  { key: "avg_exec_time_ms", label: "Avg", format: "ms" },
  /* A high-water mark over the whole retained history, not a window maximum — the read says so, and the label
     says so here, because a "Max" beside two window-scoped columns would otherwise be read as one of them. */
  { key: "max_exec_time_ms", label: "Max (all time)", format: "ms" },
  { key: "pct_of_total_time", label: "% of Time", format: "num1" },
  /* #12055: the three events the statement was sampled in most, from the session wait sampler. A share is of the statement's own samples, and the sampler is a
     floor, so the header says so. A statement with no sample reads in words (the row's waits_status), never as a blank that looks like "no waits". */
  {
    key: "waits",
    label: "Top Waits",
    hint: "Sampled wait events of this statement, each with its share of the statement's samples. Sampled, so a ranking and not a duration.",
    sortable: false,
    wrap: true,
    valueList: false,
    cellClass: () => "flow-cell",
    copyValue: (row) => pgStatementWaitsText(row),
    render: (row) => {
      const waits = Array.isArray(row.waits) ? row.waits : [];
      if (!waits.length) return el("span", { class: "muted" }, [PG_WAITS_STATUS_WORDS[row.waits_status] || "—"]);
      return el("div", { class: "cell-detail-text", title: (row.waits_samples ?? 0).toLocaleString("en-US") + " samples of this statement in this window" },
        waits.map((w) => el("div", {}, [pgWaitLabel(w) + " " + Number(w.pct_of_statement_samples).toFixed(1) + "%"])));
    },
  },
  { key: "rows_returned", label: "Rows", format: "int" },
  { key: "temp_blks_written", label: "Temp Blocks Written", format: "int", hideWhenZero: true },
  { key: "wal_bytes", label: "WAL", format: "bytes", hideWhenZero: true },
  { key: "max_exec_peakmem_bytes", label: "Peak Mem", format: "bytes", hideWhenZero: true },
];

/* #12050: the "By statement" grid (get_pg_top_queries with group_by=fingerprint): one row per statement fingerprint, summed over the server's
   databases. The three spread columns are blank unless two databases ran the statement at least 50 times each. No block or WAL columns: the grouping has none. */
export const PG_TOP_FINGERPRINT_COLUMNS = [
  { key: "statement_fingerprint", label: "Fingerprint", mono: true },
  { key: "database_count", label: "Databases", format: "int" },
  { key: "query_text", label: "Query", wrap: true, valueList: false, cellClass: () => "query-cell", render: (row) => codeDisclosure(row.service_statement && row.query_text ? "[Performance Monitor's own statement] " + row.query_text : row.query_text) },
  { key: "calls", label: "Calls", format: "int" },
  { key: "total_exec_time_ms", label: "Total", format: "ms" },
  { key: "avg_exec_time_ms", label: "Avg", format: "ms" },
  { key: "max_exec_time_ms", label: "Max (all time)", format: "ms" },
  { key: "pct_of_total_time", label: "% of Time", format: "num1" },
  { key: "rows_returned", label: "Rows", format: "int" },
  { key: "fastest_database_mean_exec_time_ms", label: "Fastest Database Avg", format: "ms" },
  { key: "slowest_database_mean_exec_time_ms", label: "Slowest Database Avg", format: "ms" },
  { key: "slowest_to_fastest_x", label: "Slowest / Fastest", format: "num1" },
];

/* #12757: the Top Functions grid (get_pg_top_functions). One row per function and overload, so the name carries its arguments. */
const pgFunctionName = (row) => (row.schema ? row.schema + "." : "") + row.function + "(" + (row.identity_arguments || "") + ")";

/* The name with a break offered after each dot, bracket and comma, so a long one does not break inside a word. */
const pgFunctionCell = (row) => el("span", {}, pgFunctionName(row).split(/(?<=[.(,])/).flatMap((part, i) => (i ? [el("wbr"), part] : [part])));

export const PG_TOP_FUNCTION_COLUMNS = [
  { key: "function", label: "Function", mono: true, wrap: true, cellClass: () => "fn-cell", render: pgFunctionCell, sortValue: pgFunctionName, copyValue: pgFunctionName },
  { key: "database", label: "Database" },
  { key: "language", label: "Language" },
  { key: "calls", label: "Calls", format: "int" },
  { key: "self_ms", label: "Self Time", format: "ms", hint: "Time in the function's own code. It excludes time spent in the functions that it calls." },
  { key: "self_share_pct", label: "Self Share %", format: "num1", hint: "Share of the self time of every captured function active in this range, listed or not." },
  { key: "total_ms", label: "Total Time", format: "ms" },
  { key: "avg_self_ms", label: "Avg Self", format: "ms" },
  { key: "avg_total_ms", label: "Avg Total", format: "ms" },
  { key: "last_seen", label: "Last Seen", format: "time" },
  { key: "counter_reset", label: "Counters Restarted", format: "bool", hideWhenZero: true, hint: "A counter fell or the server restarted in this range, so some activity around it is not counted." },
];

/* #12050: the pick, at MODULE scope so the 60 s rebuild of the tab (a new panel every time) keeps it. Off by default, so the grid is the per-query one. */
let pgTopByStatement = false;

/**
 * The Statement Evictions tile and the Top Query Shapes grid over one `read` (get_pg_top_queries, named by the tab so its registry lists it), with a "By statement" switch on the grid. Off
 * reads the default per-query rows. On sends group_by=fingerprint and draws the grouped columns. Both answers carry `queries` and `evictions`, so the
 * tile and the note read the same keys either way. Returns the two panels. A pick draws both again, each in its own slot, so
 * the tab holds the same two siblings. Each draw aborts the read before it (the same shape as tagFilteredCard).
 */
export function pgTopQueryPanels(read, server, ctx) {
  const slots = [panelSlot(), panelSlot()];
  let drawing = null;
  /* The tab's signal, taken once: a pick comes long after the build, when the page's signal is no longer the one being set. */
  const outer = getPanelSignal();
  const draw = () => {
    if (drawing) drawing.abort();
    const mine = drawController(outer);
    drawing = mine;
    const prior = getPanelSignal();
    setPanelSignal(mine.signal);
    const byStatement = pgTopByStatement;
    const control = pickerControl(
      "Group by",
      [{ value: "query", label: "Query" }, { value: "statement", label: "By statement" }],
      (value) => {
        pgTopByStatement = value === "statement";
        draw();
      },
      byStatement ? "statement" : "query"
    );
    const panels = fanout(read, { server, hours: ctx.hours, limit: 20, ...(byStatement ? { group_by: "fingerprint" } : {}) }, [
      {
        title: "Statement Evictions",
        emptyLine: "No query statistics were stored for this server in this window.",
        subtitle: "pg_stat_statements passes",
        viz: "stat",
        stats: PG_EVICTION_STATS,
        span: 1,
        emptyText: "No eviction figures: the extension's eviction counter was not read in this window.",
        emptyStands: true,
      },
      {
        title: "Top Query Shapes",
        subtitle: (byStatement ? "by total execution time, one row per statement" : "by total execution time"),
        viz: "table",
        rowsKey: "queries",
        /* #12273: the Query ID opens the statement's own page. The by-statement grid has no Query ID column. */
        columns: byStatement ? PG_TOP_FINGERPRINT_COLUMNS : withPgQueryLinks(PG_TOP_QUERY_COLUMNS, server),
        /* #12055: the Top Waits hint by the answer's instrument, and one line under the grid when Performance Insights holds the window's waits. */
        ...(byStatement ? {} : { columnsFrom: (data) => withPgQueryLinks(pgTopQueryColumnsFor(data), server), noteBelowFrom: pgInsightsNotJoinedLine }),
        emptyText: "No query statistics in this window.",
        noteKey: "evictions.note",
        noteShort: evictionNoteShort,
        control,
      },
    ]);
    setPanelSignal(prior);
    slots.forEach((slot, i) => slot.show([panels[i]]));
  };
  draw();
  return slots.map((slot) => slot.outer);
}

export const PG_BLOCKING_CHAIN_COLUMNS = [
  { key: "captured_at", label: "When", format: "time" },
  { key: "root_pid", label: "Root PID", format: "id" },
  { key: "databases", label: "Databases", render: (row) => listCell(row.databases) },
  { key: "root_username", label: "User" },
  { key: "root_application", label: "App", wrap: true },
  { key: "root_state", label: "Root State" },
  { key: "root_is_idle_in_transaction", label: "Idle in Txn", format: "bool" },
  { key: "root_xact_duration_ms", label: "Txn Age", render: sentinelDuration("root_xact_duration_ms") },
  { key: "total_victims", label: "Victims", format: "int" },
  { key: "direct_victims", label: "Direct", format: "int" },
  { key: "max_chain_depth", label: "Depth", format: "int" },
  { key: "worst_victim_wait_ms", label: "Worst Wait", render: sentinelDuration("worst_victim_wait_ms") },
  /* Null here means "cannot tell how many samples this root appeared in", not one — the read carries the
     reason in samples_as_root_note, which is why this renders as "—" rather than as 1. */
  { key: "samples_as_root", label: "Samples as Root", format: "int" },
  { key: "root_query", label: "Root Query", wrap: true, valueList: false, render: (row) => codeDisclosure(row.root_query) },
  { key: "recommended_action", label: "Action", clamp: true },
];

/** #12276: the Blocking Chains grid with its row action, which opens every blocking tree of the capture the row came from. */
export function pgBlockingChainColumns(server, treeRead) {
  return [...PG_BLOCKING_CHAIN_COLUMNS, pgBlockingTreeColumn(server, treeRead)];
}

export const PG_BLOCKING_CYCLE_COLUMNS = [
  { key: "captured_at", label: "When", format: "time" },
  { key: "participant_count", label: "Participants", format: "int" },
  { key: "pids", label: "PIDs", render: (row) => listCell(row.pids) },
  { key: "database", label: "Database" },
  { key: "application", label: "App", wrap: true },
  { key: "blocked_behind_count", label: "Queued Behind", format: "int" },
  { key: "blocked_behind_pids", label: "Queued PIDs", render: (row) => listCell(row.blocked_behind_pids) },
  { key: "finding", label: "Finding", clamp: true },
];

/* The tree read's name lives here, not in the tab registry, so the registry names each read once per tab (NoTab_FetchesTheSameReadTwice). */
const PG_BLOCKING_TREE_READ = "get_pg_blocking_tree";

/** #12276: the Lock Cycles grid with the same row action as the Blocking Chains grid. A cycle row carries the captured_at of the capture it came from. */
export function pgBlockingCycleColumns(server) {
  return [...PG_BLOCKING_CYCLE_COLUMNS, pgBlockingTreeColumn(server, PG_BLOCKING_TREE_READ)];
}

/* The read's own `*_finding` prose travels beside each number, because none of these three is actionable
   from the figure alone — a 99% cache hit ratio is meaningless without knowing the working set, and a
   rollback ratio is a fault only against what the application is supposed to do. */
export const PG_DATABASE_COLUMNS = [
  { key: "database", label: "Database" },
  { key: "temp_files", label: "Temp Files", format: "int" },
  { key: "temp_bytes", label: "Temp Bytes", format: "bytes" },
  { key: "avg_temp_file_bytes", label: "Avg Temp File", format: "bytes" },
  /* #7410: each row used to carry three paragraphs that read the same on every database. The cell shows the verdict word and the
     paragraph opens on a click (the same pattern as the bloat grid), and the header tooltip says what the column means once. */
  detailColumn("spill_finding", "Spills", spillWord, "Whether sorts and hashes spilled to temp files in this window, and how big the files were. Click a verdict for the cause and the usual fix."),
  { key: "cache_hit_pct", label: "Cache Hit %", format: "num2" },
  detailColumn("cache_finding", "Cache", cacheWord, "How the cache hit percentage compares with the usual 99% target. It is an upper bound on the problem, not a disk measurement. Click a verdict for more."),
  { key: "deadlocks", label: "Deadlocks", format: "int" },
  { key: "xact_commit", label: "Commits", format: "int" },
  { key: "xact_rollback", label: "Rollbacks", format: "int" },
  { key: "rollback_pct", label: "Rollback %", format: "num2" },
  detailColumn("rollback_finding", "Rollback Share", rollbackWord, "Whether the share of transactions that rolled back is usual for a healthy application. Click a verdict for what counts as a rollback."),
  /* The reset evidence. Without it every total in the row is a lower bound and nothing on screen says so. */
  { key: "counters_were_reset", label: "Reset", format: "bool" },
  { key: "reset_note", label: "Reset Note", clamp: true },
  { key: "sample_count", label: "Samples", format: "int" },
  /* The one LEVEL in the row (V133): the window's peak of connected backends for this database, never
     differenced. Empty on a pre-V133 history rather than 0 — not sampled is not idle. Per-database peaks land
     at different instants, so there is deliberately no total tile for them above. */
  { key: "peak_numbackends", label: "Peak Backends", format: "int" },
];

