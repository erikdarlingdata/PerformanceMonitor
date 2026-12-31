/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * #5234: the Query Store grid's History button. A click opens a panel under the row with that query's history, plan by
 * plan: a per-plan chart of average duration, a per-plan table, and a Plan button on each table row. It is served by
 * one store-only read (get_query_store_query_history); nothing here reaches the monitored server.
 *
 * An open panel is kept at module scope under its grid row's key, so the page's 60 s rebuild draws it again without a
 * second read. The grid has a row per plan, execution type and replica role of a query, so the key names all of them
 * and History opens under the row clicked, not under every row of the query. The entry also remembers the window it
 * was read for (hours and the custom range), and a rebuild under a different window reads it again. Every string is
 * drawn through el() as text.
 */
import { el, readTool, replyStrip, fmtMs, fmtInt, fmtRate, localTime, wholeWindowFromHours, widenedWindowNote, activeRangeStamp, windowNoteText, parseUtc } from "../util.js";
import { zoomableLineChart, chartZoomScope, SERIES_COLORS } from "../charts.js";
import { planSourceCell, releasePlanCells } from "./plan-viewer.js";
import { dockPanelUnderRow, undockPanel } from "../plan-row.js";
import { historyWindow } from "../time-slicer.js";
import { gridTable } from "../panels.js";

/* key -> { phase: "loading" | "done", stamp, window, result: { kind: "data" | "none" | "error", ... } }. `window` is the chart's
   axis ({ windowStart, windowEnd } or null), taken when the read was made so a redraw later keeps the axis the data was read for. */
const openHistories = new Map();
/* #12805: key -> the open snapshot grid's read ({ stamp, phase, result }), kept beside the panel so a rebuild keeps it without a second read. */
const snapshotReads = new Map();
const SNAPSHOT_LIMIT = 1000;
/* key -> Set of redraw functions, one per cell showing the key. Each draw carries `draw.host`, the cell it draws into, so
   thrownAway() can tell a cell the page threw away from one on it or one waiting to go on it. */
const views = new Map();
/* #12805: key -> the metric picked, kept apart from the panel's read so a redraw or a new window holds it. */
const metrics = new Map();

/** The chart's metrics, named as the viewer's selector names them; the first is the default. A total is executions times the average. */
export const QUERY_STORE_METRICS = [
  { value: "avg_cpu_ms", label: "Avg CPU (ms)", unit: "ms" },
  { value: "avg_duration_ms", label: "Avg Duration (ms)", unit: "ms" },
  { value: "avg_logical_reads", label: "Avg Logical Reads" },
  { value: "avg_rows", label: "Avg Rows" },
  { value: "execution_count", label: "Execution Count" },
  { value: "total_cpu_ms", label: "Total CPU (ms)", unit: "ms", of: "avg_cpu_ms" },
  { value: "total_duration_ms", label: "Total Duration (ms)", unit: "ms", of: "avg_duration_ms" },
];
const metricValue = (p, m) => (m.of ? (p[m.of] == null || p.execution_count == null ? null : p[m.of] * p.execution_count) : p[m.value] ?? null);
/* The grid build a cell belongs to: each queryStoreHistoryColumn() call starts a generation, and a cell stamps its draw with
   the one it registers under. `sweptGeneration` is the last one swept (see dropOlderDetached). */
let generation = 0;
let sweptGeneration = 0;

/* One key per grid row: get_query_store_top groups by database, query, plan, execution type and replica role. A part a row
   does not carry (a standalone server has no replica role) joins as nothing. */
const keyOf = (server, row) => [server, row.database_name, row.query_id, row.plan_id, row.execution_type_desc, row.replica_role].join("|");
/* The window a read was made for: the preset hours and the page's custom range, so a changed window reads again. */
const stampOf = (w) => historyWindow(w).hours + "@" + activeRangeStamp() + historyWindow(w).stamp;
/* The chart axis a read was made for: the narrowed window while the time slicer holds a selection (#6301), the preset's or custom range's otherwise. */
const axisOf = (w) => historyWindow(w).axis || wholeWindowFromHours(historyWindow(w).hours);
/* The sentence a panel owes when the whole window it reads is wider than the range the reader picked (#6359); a narrowed window is the reader's own selection, so it owes none. */
const widenedOf = (w) => (historyWindow(w).axis ? null : widenedWindowNote(historyWindow(w).hours));

/* True for a cell off the page that is not coming back: it has been seen on the page, or a newer grid build replaces it.
   A cell of the newest build waits off the page until its grid is swapped in, so it keeps its draw (#13120). */
const thrownAway = (draw) => {
  if (draw.host.isConnected !== false) {
    draw.shown = true;
    return false;
  }
  return draw.shown === true || draw.generation < generation;
};

/* Draws every cell of the key, and drops the ones the page threw away instead of drawing into them (#5234). */
const redraw = (key) => {
  const set = views.get(key);
  if (!set) return;
  for (const draw of [...set]) {
    if (thrownAway(draw)) set.delete(draw);
    else draw();
  }
  if (set.size === 0) views.delete(key);
};

/* Runs when the first cell of a generation registers, over every key: redraw() prunes only the key it is called for, and a
   row nobody clicks never reaches it, so each rebuild would leave a cell per row in the set (#5234). */
const dropOlderDetached = () => {
  for (const [key, set] of views) {
    for (const draw of [...set]) {
      if (thrownAway(draw)) set.delete(draw);
    }
    if (set.size === 0) views.delete(key);
  }
};

/** The keys of the open panels, for tests. */
export function openQueryStoreHistoryKeys() {
  return [...openHistories.keys()];
}

/** How many cells are registered to redraw for each key, as { key: count }, for tests. */
export function queryStoreHistoryViewCounts() {
  return Object.fromEntries([...views].map(([key, set]) => [key, set.size]));
}

/* The note an empty answer carries under `hints` when the window reaches past what the store holds (#5300), in the page's own
   clock, or null: an empty answer over a cut window is not a report that the query never ran. */
const emptyWindowNote = (hints) => (hints && typeof hints === "object" && hints.window_truncated === true ? windowNoteText(hints) : null);

/** Turns a read result into { kind: "data" | "none" | "error", ... }, or null when the read was abandoned. */
export function classifyHistoryRead(res) {
  if (!res || res.kind === "aborted" || res.kind === "auth") return null;
  const text = typeof res.message === "string" ? res.message : "";
  if (res.kind === "data" && res.data && Array.isArray(res.data.plans)) return { kind: "data", data: res.data };
  if (res.kind === "error") return { kind: "error", message: text || "The history could not be read." };
  return { kind: "none", message: text || "No history data found for this query in this window.", note: emptyWindowNote(res.hints) };
}

async function load(key, server, row, w, stamp) {
  const { hours, extra } = historyWindow(w);
  let res;
  try {
    res = await readTool("get_query_store_query_history", {
      server,
      database_name: row.database_name,
      query_id: row.query_id,
      hours,
      ...extra,
    }, undefined, { wholeWindow: true });
  } catch (e) {
    res = { kind: "error", message: e && e.message ? e.message : String(e) };
  }
  const current = openHistories.get(key);
  if (!current || current.stamp !== stamp) return; // closed, or read again for another window, while the read was out
  const outcome = classifyHistoryRead(res);
  if (outcome === null) openHistories.delete(key);
  else openHistories.set(key, { phase: "done", stamp, window: current.window, widened: current.widened, result: outcome });
  redraw(key);
}

function toggle(server, row, w) {
  const key = keyOf(server, row);
  if (openHistories.has(key)) {
    openHistories.delete(key);
    snapshotReads.delete(key);
    redraw(key);
    return;
  }
  const stamp = stampOf(w);
  openHistories.set(key, { phase: "loading", stamp, window: axisOf(w), widened: widenedOf(w) });
  redraw(key);
  return load(key, server, row, w, stamp);
}

/* The Forced column follows is_forced_plan, so a plan whose force was removed and never sampled as forced says "No (removed)", not "Yes (removed)" (#6598). */
function forcedLabel(p) {
  const state = p.forced_state ? " (" + p.forced_state.toLowerCase().replace(/_/g, " ") + ")" : "";
  return (p.is_forced_plan ? "Yes" : "No") + state;
}

const column = (key, label, format = "int") => ({ key, label, format });

/* `scope` is the panel's own key. It keys the grid's sort, filter and picked cell, and each Plan button's panel, so a plan opened here is not also open in the grid's Plan
   column or in the History table under another row of the same query. The rarer figures sit at the right. */
function planTable(server, data, scope) {
  const rows = data.plans.map((p) => ({ ...p, forced: forcedLabel(p) }));
  return gridTable(rows, {
    id: "qs-history",
    sortId: "qs-history|" + scope,
    title: "Query Store history",
    columns: [
      column("plan_id", "Plan ID", "id"),
      column("execution_count", "Executions"),
      column("avg_duration_ms", "Avg Duration (ms)", "small2"),
      column("total_duration_ms", "Total Duration (ms)", "avgcount"),
      column("avg_cpu_ms", "Avg CPU (ms)", "small2"),
      column("total_cpu_ms", "Total CPU (ms)", "avgcount"),
      column("first_execution_time", "First Execution", "time"),
      column("last_execution_time", "Last Execution", "time"),
      { key: "forced", label: "Forced" },
      {
        key: "plan",
        label: "Plan",
        render: (p) =>
          planSourceCell(
            server,
            { kind: "query_store", database_name: data.database_name, query_id: data.query_id, plan_id: p.plan_id, scope },
            "Plan",
            "Show the stored plan for plan " + p.plan_id
          ),
        sortable: false,
        filter: false,
        csv: false,
        copy: false,
      },
      column("avg_logical_reads", "Avg Reads", "avgreads"),
      column("avg_logical_writes", "Avg Writes", "avgcount"),
      column("avg_rows", "Avg Rows", "avgcount"),
      column("avg_memory_mb", "Avg Memory (MB)", "small2"),
      column("max_dop", "Max DOP"),
      column("force_failure_count", "Force Failures"),
      { key: "last_force_failure_reason", label: "Last Failure Reason" },
    ],
  });
}

async function loadSnapshots(key, server, row, w, stamp) {
  snapshotReads.set(key, { phase: "loading", stamp });
  const { hours, extra } = historyWindow(w);
  let res;
  try {
    res = await readTool("get_query_store_query_history", {
      server,
      database_name: row.database_name,
      query_id: row.query_id,
      hours,
      ...extra,
      detail: "snapshots",
      limit: SNAPSHOT_LIMIT,
    }, undefined, { wholeWindow: true });
  } catch (e) {
    res = { kind: "error", message: e && e.message ? e.message : String(e) };
  }
  const current = snapshotReads.get(key);
  if (!current || current.stamp !== stamp) return; // hidden, closed, or read again for another window
  if (!res || res.kind === "aborted" || res.kind === "auth") snapshotReads.delete(key);
  else snapshotReads.set(key, { phase: "done", stamp, result: res });
  redraw(key);
}

/* The desktop history window's columns, in its order and with its header texts. A column no row has a value for is dropped. */
const SNAPSHOT_COLUMNS = [
  ["collection_time", "Collection Time", "time"], ["plan_id", "Plan ID", "id"], ["execution_type_desc", "Exec Type"],
  ["first_execution_time", "First Execution", "time"], ["last_execution_time", "Last Execution", "time"], ["plan", "Plan"], ["module_name", "Module"],
  ["execution_count", "Executions", "int"], ["total_duration_ms", "Total Duration (ms)", "avgcount"], ["avg_duration_ms", "Avg Duration (ms)", "small2"],
  ["min_duration_ms", "Min Duration (ms)", "small2"], ["max_duration_ms", "Max Duration (ms)", "small2"], ["total_cpu_ms", "Total CPU (ms)", "avgcount"],
  ["avg_cpu_time_ms", "Avg CPU (ms)", "small2"], ["min_cpu_time_ms", "Min CPU (ms)", "small2"], ["max_cpu_time_ms", "Max CPU (ms)", "small2"],
  ["avg_clr_time_ms", "Avg CLR (ms)", "small2"], ["min_clr_time_ms", "Min CLR (ms)", "small2"], ["max_clr_time_ms", "Max CLR (ms)", "small2"],
  ["avg_logical_reads", "Avg Reads", "avgreads"], ["min_logical_reads", "Min Reads", "int"], ["max_logical_reads", "Max Reads", "int"],
  ["avg_logical_writes", "Avg Writes", "avgcount"], ["min_logical_writes", "Min Writes", "int"], ["max_logical_writes", "Max Writes", "int"],
  ["avg_log_mb", "Avg Log (MB)", "small2"], ["min_log_mb", "Min Log (MB)", "small2"], ["max_log_mb", "Max Log (MB)", "small2"],
  ["avg_physical_reads", "Avg Physical Reads", "avgreads"], ["min_physical_reads", "Min Physical Reads", "int"], ["max_physical_reads", "Max Physical Reads", "int"],
  ["avg_num_physical_reads", "Avg Num Physical Reads", "avgreads"], ["min_num_physical_reads", "Min Num Physical Reads", "avgcount"], ["max_num_physical_reads", "Max Num Physical Reads", "avgcount"],
  ["avg_rowcount", "Avg Rows", "avgcount"], ["min_rowcount", "Min Rows", "int"], ["max_rowcount", "Max Rows", "int"],
  ["avg_memory_mb", "Avg Memory (MB)", "small2"], ["min_memory_mb", "Min Memory (MB)", "small2"], ["max_memory_mb", "Max Memory (MB)", "small2"],
  ["avg_tempdb_mb", "Avg tempdb (MB)", "small2"], ["min_tempdb_mb", "Min tempdb (MB)", "small2"], ["max_tempdb_mb", "Max tempdb (MB)", "small2"],
  ["min_dop", "Min DOP", "int"], ["max_dop", "Max DOP", "int"], ["plan_type", "Plan Type"], ["forced", "Forced"], ["force_failure_count", "Force Failures", "int"],
  ["last_force_failure_reason", "Last Failure Reason"], ["plan_forcing_type", "Forcing Type"], ["compatibility_level", "Compat Level", "id"],
  ["query_hash", "Query Hash"], ["query_plan_hash", "Query Plan Hash"],
];

function snapshotGrid(server, data, scope) {
  /* Each row has its own plan panel scope: one plan id repeats across snapshots, and only the row clicked opens. */
  const rows = data.snapshots.map((s, i) => ({ ...s, forced: s.is_forced_plan == null ? null : s.is_forced_plan ? "Yes" : "No", row_scope: scope + "|snapshot|" + s.collection_time + "|" + i }));
  return gridTable(rows, {
    id: "qs-history-snapshots",
    sortId: "qs-history-snapshots|" + scope,
    title: "Query Store snapshots",
    columns: SNAPSHOT_COLUMNS.map(([key, label, format]) =>
      key === "plan"
        ? {
            key,
            label,
            render: (s) =>
              planSourceCell(
                server,
                { kind: "query_store", database_name: data.database_name, query_id: data.query_id, plan_id: s.plan_id, scope: s.row_scope },
                "Plan",
                "Show the stored plan for plan " + s.plan_id
              ),
            sortable: false,
            filter: false,
            csv: false,
            copy: false,
          }
        : { key, label, format, hideWhenEmpty: true }
    ),
  });
}

/* The button under the plan table, and the grid it opens. */
function snapshotSection(key, server, row, w) {
  const state = snapshotReads.get(key);
  const button = el("button", { type: "button", class: "btn grid-tool qs-snapshots-button", text: state ? "Hide snapshots" : "Show snapshots", "aria-expanded": state ? "true" : "false" });
  button.addEventListener("click", () => {
    if (snapshotReads.has(key)) snapshotReads.delete(key);
    else loadSnapshots(key, server, row, w, stampOf(w));
    redraw(key);
  });
  let body = null;
  if (state && state.phase === "loading") body = el("div", { class: "strip loading", text: "Loading snapshots..." });
  else if (state) {
    const res = state.result;
    const data = res.kind === "data" && res.data && Array.isArray(res.data.snapshots) ? res.data : null;
    if (data) {
      body = el("div", { class: "qs-snapshots" }, [
        data.window_truncated ? el("div", { class: "strip notice", text: "Stored snapshots start at " + localTime(data.effective_start) + ", later than the window asked for." }) : null,
        data.truncated ? el("div", { class: "strip notice", text: "The grid shows the newest 1,000 snapshots of the window." }) : null,
        snapshotGrid(server, data, key),
      ]);
    } else if (res.kind === "error") body = el("div", { class: "strip error", text: res.message || "The snapshots could not be read." });
    else body = replyStrip(res, "No snapshots are stored for this query in this window.");
  }
  return el("div", {}, [button, body]);
}

/* `axis` is the chart's window ({ windowStart, windowEnd }, or null for the data's own extent) as it was when the read was made.
   Under a preset, windowFromHours() reads the clock, so asking again at each redraw would slide the axis away from the data. */
/* The chart's id is built from the panel's own key, so two panels of one query (two grid rows) never share a chart's zoom or
   its hidden series. The chart keeps both under this id and the scope. */
function chartFor(key, data, hours, axis, metric) {
  /* #7920: the read answers one point per (snapshot, plan). The chart's hover reads every series from the one entry nearest the pointer, so the
     plans of a snapshot are folded into one entry keyed by its time, with a column per plan; the read's order is by time, so the fold keeps it. */
  const byTime = new Map();
  for (const p of data.points || []) {
    let point = byTime.get(p.collection_time);
    if (!point) {
      point = { collection_time: p.collection_time };
      byTime.set(p.collection_time, point);
    }
    point["p" + p.plan_id] = metricValue(p, metric);
  }
  const points = [...byTime.values()];
  /* #13341: the window's last interval is counted whole and stands at its last collection, which can be after the window's end. The axis reaches it. */
  const last = points.length ? parseUtc(points[points.length - 1].collection_time) : null;
  const reach = axis && last && +last > axis.windowEnd ? { ...axis, windowEnd: +last } : axis;
  const series = data.plans.map((p, i) => ({ key: "p" + p.plan_id, label: "Plan " + p.plan_id, color: SERIES_COLORS[i % SERIES_COLORS.length] }));
  const formatValue = metric.unit === "ms" ? fmtMs : (v, o) => (o && o.step > 0 ? fmtInt(v, o) : fmtRate(v));
  return zoomableLineChart(
    { title: "Query Store history", points, xKey: "collection_time", series, formatValue, sizeUnit: metric.unit === "ms" ? "ms" : null, ...(reach || {}) },
    "qs-history|" + key,
    chartZoomScope(hours)
  );
}

function panelFor(key, server, hours, row, w) {
  const state = openHistories.get(key);
  if (state.phase === "loading") return el("div", { class: "plan-panel qs-history" }, [el("div", { class: "strip loading", text: "Loading the query's history..." })]);
  const r = state.result;
  const widened = state.widened ? el("div", { class: "strip notice", text: state.widened }) : null;
  if (r.kind !== "data") {
    const note = r.note ? el("div", { class: "strip notice", text: r.note }) : null;
    return el("div", { class: "plan-panel qs-history" }, [widened, note, el("div", { class: r.kind === "error" ? "strip error" : "strip empty", text: r.message })]);
  }
  const d = r.data;
  const notice = d.window_truncated
    ? el("div", {
        class: "strip notice",
        text: "Stored history starts at " + localTime(d.effective_start) + ", later than the window asked for, so older runs are not shown.",
      })
    : null;
  /* #13751: the reply's own note about the range (an interval open at its end is counted whole), sent whether or not the start was cut. */
  const rangeNote = d.truncation_note ? el("div", { class: "strip notice", text: d.truncation_note }) : null;
  const plansCut = d.plans_truncated ? el("div", { class: "strip notice", text: "Only the " + d.plans.length + " plans with the most total duration are listed." }) : null;
  const cut = d.points_truncated ? el("div", { class: "strip notice", text: "The chart shows the newest " + d.points.length.toLocaleString("en-US") + " snapshots of the window; older ones are not drawn." }) : null;
  const picked = QUERY_STORE_METRICS.find((m) => m.value === metrics.get(key)) || QUERY_STORE_METRICS[0];
  const select = el("select", { class: "qs-history-metric", "aria-label": "Metric" }, QUERY_STORE_METRICS.map((m) => el("option", { value: m.value, text: m.label })));
  select.value = picked.value;
  select.addEventListener("change", () => {
    metrics.set(key, select.value);
    redraw(key);
  });
  const picker = el("div", { class: "picker-row" }, [select]);
  return el("div", { class: "plan-panel qs-history" }, [widened, notice, rangeNote, plansCut, cut, picker, chartFor(key, d, hours, state.window, picked), planTable(server, d, key), snapshotSection(key, server, row, w)]);
}

/**
 * The History column for the Query Store grid: a button per row, and the panel under it while that query's history is
 * open. A row without a database or query id gets a dash. The key is synthetic (no row field carries it), so the
 * column is never sorted, filtered, exported or copied. The page calls this once per grid build, so each call starts a new
 * generation of cells for the redraw set.
 */
export function queryStoreHistoryColumn(server, w) {
  const hours = historyWindow(w).hours;
  generation += 1;
  return {
    key: "query_store_history",
    label: "History",
    render: (row) => {
      if (!row || row.database_name == null || row.query_id == null) return document.createTextNode("—");
      const key = keyOf(server, row);
      const host = el("div", { class: "plan-cell" });
      /* A rebuild under another window (a new preset or range) reads the open panel again. */
      const open = openHistories.get(key);
      if (open && open.stamp !== stampOf(w)) {
        const stamp = stampOf(w);
        openHistories.set(key, { phase: "loading", stamp, window: axisOf(w), widened: widenedOf(w) });
        load(key, server, row, w, stamp);
        if (snapshotReads.has(key)) loadSnapshots(key, server, row, w, stamp);
      }
      const draw = () => {
        if (host.firstChild) releasePlanCells(host);
        while (host.firstChild) host.removeChild(host.firstChild);
        const isOpen = openHistories.has(key);
        const button = el("button", {
          type: "button",
          class: "btn grid-tool",
          text: isOpen ? "Hide history" : "History",
          "aria-expanded": isOpen ? "true" : "false",
          title: "Show this query's history, plan by plan",
        });
        button.addEventListener("click", () => toggle(server, row, w));
        host.appendChild(button);
        if (isOpen) dockPanelUnderRow(host, panelFor(key, server, hours, row, w));
        else undockPanel(host);
      };
      draw.host = host;
      draw.generation = generation;
      if (sweptGeneration !== generation) {
        sweptGeneration = generation;
        dropOlderDetached();
      }
      if (!views.has(key)) views.set(key, new Set());
      views.get(key).add(draw);
      draw();
      return host;
    },
    sortable: false,
    filter: false,
    csv: false,
    copy: false,
  };
}
