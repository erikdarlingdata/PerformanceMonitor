/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * #6303: the History button on the Top Queries and Top Procedures grids, the browser's twin of the desktop viewer's double click on
 * those rows (QueryStatsHistoryWindow, ProcedureHistoryWindow). A click opens a panel under the row with that one query's or
 * procedure's history over the page's window; a second click closes it.
 *
 * Queries read get_query_trend (query_hash + database) and draw one metric at a time from a selector. A procedure reads
 * get_procedure_duration_trend limited to that procedure (database_name + procedure_name, the grid's own full_name) and draws one
 * metric at a time from a selector, as the viewer's window does: average duration per execution, average CPU per execution (the
 * read's avg_cpu_ms, worker time over executions), duration in ms per second, and executions per second. The viewer's spill series is
 * not drawn: the hourly rollup keeps no spills column, so the read cannot carry it on both tiers; logical reads are left out on purpose. A point with no rate (a restart, or a bucket with nothing rated) is a gap in the line, never a 0.
 *
 * An open panel is kept at module scope under its row's key, so the page's 60 s rebuild draws it again without a second read. The
 * entry remembers the window it was read for, and a rebuild under a different window reads it again. Every string is drawn as text.
 */
import { el, readTool, fmtMs, fmtInt, fmtRate, fmtMsPerSec, tickDecimals, wholeWindowFromHours, widenedWindowNote, activeRangeStamp, chartNoteText, chartNoteDetail, trendHeadReason, trendHeadNote } from "../util.js";
import { estimatedPlotPx } from "../trend-points.js";
import { gridTable } from "../panels.js";
import { zoomableLineChart, chartZoomScope, SERIES_COLORS } from "../charts.js";
import { dockPanelUnderRow, undockPanel } from "../plan-row.js";
import { historyWindow } from "../time-slicer.js";

/* key -> { phase: "loading" | "done", stamp, window, metric, result: { kind: "data" | "none" | "error", ... } } */
const open = new Map();

/** The procedure chart's metrics: the selector's options, the first being the default (minus the viewer's spill series, which this read does not carry). */
export const PROCEDURE_METRICS = [
  { value: "avg_elapsed_ms", label: "Avg Duration (ms)", unit: "ms" },
  { value: "avg_cpu_ms", label: "Avg CPU (ms)", unit: "ms" },
  { value: "elapsed_ms_per_second", label: "Duration (ms/sec)", unit: "ms/sec" },
  { value: "executions_per_second", label: "Executions (per second)", unit: "/s" },
];

/** #12805: the query chart's metrics, named as the viewer's selector names them; the first is the default. The hourly rollup carries no reads or spills, so those lines gap there. */
export const QUERY_METRICS = [
  { value: "avg_cpu_ms", label: "Avg CPU (ms)", unit: "ms" },
  { value: "avg_elapsed_ms", label: "Avg Duration (ms)", unit: "ms" },
  { value: "avg_reads", label: "Avg Logical Reads" },
  { value: "execution_count", label: "Execution Count Delta" },
  { value: "cpu_ms", label: "CPU Delta (ms)", unit: "ms" },
  { value: "logical_reads", label: "Logical Reads Delta" },
  { value: "spills", label: "Spilled Pages Delta" },
];
const metricsOf = (kind) => (kind === "procedures" ? PROCEDURE_METRICS : QUERY_METRICS);

/** Adds the per-execution averages the read leaves to the reader: null where the sum is missing or nothing executed. Pure; tests run it. */
export function queryPoints(trend) {
  const per = (v, n) => (typeof v === "number" && n > 0 ? v / n : null);
  return (Array.isArray(trend) ? trend : []).map((p) => ({
    ...p,
    avg_reads: per(p.logical_reads, p.execution_count),
    avg_writes: per(p.logical_writes, p.execution_count),
    avg_physical_reads: per(p.physical_reads, p.execution_count),
    avg_rows: per(p.rows, p.execution_count),
  }));
}

/**
 * One chart point per trend point, with the average duration per execution derived from the two rates the read returns (elapsed
 * ms per second over executions per second). A point missing either rate, or with no executions, has no average: null, which the
 * chart leaves as a gap. avg_cpu_ms is the read's own figure, null where the bucket executed nothing. Pure; tests run it.
 */
export function procedurePoints(trend) {
  return (Array.isArray(trend) ? trend : []).map((p) => {
    const ms = typeof p.elapsed_ms_per_second === "number" ? p.elapsed_ms_per_second : null;
    const eps = typeof p.executions_per_second === "number" ? p.executions_per_second : null;
    return {
      time: p.time,
      elapsed_ms_per_second: ms,
      executions_per_second: eps,
      avg_elapsed_ms: ms != null && eps != null && eps > 0 ? ms / eps : null,
      avg_cpu_ms: typeof p.avg_cpu_ms === "number" ? p.avg_cpu_ms : null,
    };
  });
}

/** The row's identity, as the page's grid shows it: what is sent to the read, or null when the row cannot be trended. */
export function historyTarget(kind, row) {
  if (!row || !row.database_name) return null;
  if (kind === "procedures") return row.full_name ? { database_name: row.database_name, procedure_name: row.full_name } : null;
  return row.query_hash ? { database_name: row.database_name, query_hash: row.query_hash } : null;
}

const keyOf = (kind, server, target) => [kind, server, target.database_name, target.procedure_name || target.query_hash].join("|");
const stampOf = (w) => historyWindow(w).hours + "@" + activeRangeStamp() + historyWindow(w).stamp;
/* The chart axis a read was made for: the narrowed window while the time slicer holds a selection (#6301), the preset's or custom range's otherwise. */
const axisOf = (w) => historyWindow(w).axis || wholeWindowFromHours(historyWindow(w).hours);
/* The sentence a panel owes when the whole window it reads is wider than the range the reader picked (#6359); a narrowed window is the reader's own selection, so it owes none. */
const widenedOf = (w) => (historyWindow(w).axis ? null : widenedWindowNote(historyWindow(w).hours));

async function load(kind, key, server, target, w, stamp) {
  const { hours, extra } = historyWindow(w);
  let res;
  try {
    res =
      kind === "procedures"
        ? await readTool("get_procedure_duration_trend", { server, hours, ...extra, ...target }, undefined, { wholeWindow: true, plotPx: estimatedPlotPx() })
        : await readTool("get_query_trend", { server, hours, ...extra, ...target }, undefined, { wholeWindow: true });
  } catch (e) {
    res = { kind: "error", message: e && e.message ? e.message : String(e) };
  }
  const current = open.get(key);
  if (!current || current.stamp !== stamp) return; // closed, or read again for another window, while the read was out
  if (!res || res.kind === "aborted" || res.kind === "auth") open.delete(key);
  else if (res.kind === "data" && res.data) open.set(key, { ...current, phase: "done", result: { kind: "data", data: res.data } });
  else if (res.kind === "error") open.set(key, { ...current, phase: "done", result: { kind: "error", message: res.message || "The history could not be read." } });
  else open.set(key, { ...current, phase: "done", result: { kind: "none", message: res.message || "No history was found in the window.", note: null } });
  current.redraw();
}

function strip(cls, text) {
  return el("div", { class: "strip " + cls, text });
}

/* Whether a formatter call is for an axis tick (the chart passes { step }) rather than a tooltip, which passes the value alone. */
const hasStep = (o) => !!o && typeof o === "object" && isFinite(o.step) && o.step > 0;

function chartFor(kind, key, data, hours, axis, metric) {
  if (kind === "procedures") {
    const m = PROCEDURE_METRICS.find((x) => x.value === metric) || PROCEDURE_METRICS[0];
    return zoomableLineChart(
      {
        title: "Procedure history, " + m.label,
        points: procedurePoints(data.trend),
        xKey: "time",
        series: [{ key: m.value, label: m.label, color: SERIES_COLORS[0] }],
        /* #7586: a duration reads in the unit of the axis's largest tick, as the grid prints it, with no caption (every tick carries its unit).
           #7587: the other measures take their decimals from the tick step, so a small range keeps its own gridlines.
           #7933: a tooltip gets no step, so the rate measures print it with fmtRate, which keeps two significant digits below 1: one 50 ms run
           in a five-minute bucket reads 0.17 ms/sec and a once-an-hour procedure 0.00028 a second, never 0. Only a true 0 reads 0. */
        formatValue:
          m.unit === "ms"
            ? fmtMs
            : m.value === "executions_per_second"
              ? (v, o) => (hasStep(o) ? Number(v).toFixed(Math.max(3, tickDecimals(o.step))) : fmtRate(v))
              : fmtMsPerSec,
        unit: m.unit === "ms" ? null : m.unit,
        sizeUnit: m.unit === "ms" ? "ms" : null,
        ...(axis || {}),
      },
      "stats-history|" + key + "|" + m.value,
      chartZoomScope(hours)
    );
  }
  const m = QUERY_METRICS.find((x) => x.value === metric) || QUERY_METRICS[0];
  return zoomableLineChart(
    {
      title: "Query history, " + m.label,
      points: queryPoints(data.trend),
      xKey: "collection_time",
      series: [{ key: m.value, label: m.label, color: SERIES_COLORS[0] }],
      /* #7586: the unit the grid prints (ms, s, min), taken from the largest tick so one axis has one unit, and carried by every tick, not a caption. */
      formatValue: m.unit === "ms" ? fmtMs : (v, o) => (hasStep(o) ? fmtInt(v, o) : fmtRate(v)),
      sizeUnit: m.unit === "ms" ? "ms" : null,
      ...(axis || {}),
    },
    "stats-history|" + key + "|" + m.value,
    chartZoomScope(hours)
  );
}

const col = (key, label, format = "int") => ({ key, label, format });

/* #12805: the per-point grid under the chart, with the viewer's column names for what the read carries. The rarer figures sit at the right.
   The averages keep two significant digits below 1, so a query of a few microseconds does not read 0 (#13646). */
export const QUERY_COLUMNS = [
  col("collection_time", "Collection Time", "time"),
  col("execution_count", "Exec Delta"),
  col("cpu_ms", "CPU Delta (ms)", "small2"),
  col("elapsed_ms", "Duration Delta (ms)", "small2"),
  col("avg_cpu_ms", "Avg CPU (ms)", "rate"),
  col("avg_elapsed_ms", "Avg Duration (ms)", "rate"),
  col("logical_reads", "Logical Reads"),
  col("avg_reads", "Avg Reads", "avgreads"),
  col("rows", "Rows"),
  col("avg_rows", "Avg Rows", "avgcount"),
  col("logical_writes", "Writes"),
  col("avg_writes", "Avg Writes", "avgcount"),
  col("physical_reads", "Physical Reads"),
  col("avg_physical_reads", "Avg Phys Reads", "avgreads"),
  col("spills", "Spilled Pages"),
  col("min_dop", "Min DOP"),
  col("max_dop", "Max DOP"),
  { key: "query_plan_hash", label: "Plan Hash" },
  col("plan_count", "Plans"),
  col("collection_count", "Collections"),
];
const PROCEDURE_COLUMNS = [
  col("time", "Collection Time", "time"),
  col("avg_elapsed_ms", "Avg Duration (ms)", "rate"),
  col("avg_cpu_ms", "Avg CPU (ms)", "rate"),
  col("elapsed_ms_per_second", "Duration (ms/sec)", "small2"),
  col("executions_per_second", "Executions (per second)", "small2"),
];

function panelFor(kind, key, state, hours, onMetric) {
  if (state.phase === "loading") return el("div", { class: "plan-panel stats-history" }, [strip("loading", "Loading the history...")]);
  const r = state.result;
  if (r.kind !== "data") return el("div", { class: "plan-panel stats-history" }, [strip(r.kind === "error" ? "error" : "empty", r.message)]);
  const d = r.data;
  const rows = Array.isArray(d.trend) ? d.trend : [];
  if (!rows.length) {
    return el("div", { class: "plan-panel stats-history" }, [
      state.widened ? strip("notice", state.widened) : null,
      strip("empty", "No history was recorded for this row in the window."),
    ]);
  }
  const notes = [];
  const why = [chartNoteDetail(d, "summed")];
  if (state.widened) notes.push(state.widened);
  if (d.window_truncated) {
    notes.push(trendHeadNote(d, "History"));
    why.push(trendHeadReason(d));
  }
  /* #6359: the facts only. The read's own `aggregate_note` is written for an MCP caller ("pass bucket_minutes (1-1440) for
     another width, or narrow hours_back"), advice a browser reader cannot act on, so the panel says what a point covers itself (util.js chartNoteText). */
  /* #8801: a query's history reads the hours the hourly rollup has not built from the raw rows, a procedure's says so in newest_hours_read. */
  const width = chartNoteText(d, "summed", kind === "queries");
  if (width) notes.push(width);
  const head = notes.length ? strip("notice", notes.join(" ")) : null;
  if (head) head.setAttribute("title", why.filter(Boolean).join(" "));
  const parts = [head];
  const select = el("select", { class: "stats-history-metric", "aria-label": "Metric" }, metricsOf(kind).map((m) => el("option", { value: m.value, text: m.label })));
  select.value = state.metric;
  select.addEventListener("change", () => onMetric(select.value));
  parts.push(el("div", { class: "picker-row" }, [select]));
  parts.push(chartFor(kind, key, d, hours, state.window, state.metric));
  const procedures = kind === "procedures";
  parts.push(gridTable(procedures ? procedurePoints(rows) : queryPoints(rows), {
    id: "stats-history-" + kind,
    sortId: "stats-history|" + key,
    title: procedures ? "Procedure history" : "Query history",
    columns: procedures ? PROCEDURE_COLUMNS : QUERY_COLUMNS,
  }));
  return el("div", { class: "plan-panel stats-history" }, parts);
}

/**
 * The History column: a button per row, and the panel under it while that row's history is open. A row without the keys the read
 * needs gets a dash. `kind` is "queries" or "procedures". The key is synthetic, so the column is never sorted, filtered, exported
 * or copied. #7586: a page that has its own picker and chart for the same history passes `pickRow(row)`; the button then selects the row there and
 * opens no panel in the row, so the page has one route to the chart and not two copies of it.
 */
export function statsHistoryColumn(kind, server, w, pickRow = null) {
  const hours = historyWindow(w).hours;
  return {
    key: kind + "_history",
    label: "History",
    render: (row) => {
      const target = historyTarget(kind, row);
      if (!target) return document.createTextNode("—");
      if (pickRow) {
        const go = el("button", { type: "button", class: "btn grid-tool", text: "History", title: "Show this query's history in the chart below the grid" });
        go.addEventListener("click", () => pickRow(row));
        return el("div", { class: "plan-cell" }, [go]);
      }
      const key = keyOf(kind, server, target);
      const host = el("div", { class: "plan-cell" });
      const draw = () => {
        while (host.firstChild) host.removeChild(host.firstChild);
        const state = open.get(key);
        const button = el("button", {
          type: "button",
          class: "btn grid-tool",
          text: state ? "Hide history" : "History",
          "aria-expanded": state ? "true" : "false",
          title: kind === "procedures" ? "Show this procedure's history" : "Show this query's history",
        });
        button.addEventListener("click", () => {
          if (open.has(key)) {
            open.delete(key);
            draw();
            return;
          }
          const stamp = stampOf(w);
          open.set(key, { phase: "loading", stamp, window: axisOf(w), widened: widenedOf(w), metric: metricsOf(kind)[0].value, redraw: draw });
          draw();
          load(kind, key, server, target, w, stamp);
        });
        host.appendChild(button);
        if (state) {
          state.redraw = draw;
          dockPanelUnderRow(host, panelFor(kind, key, state, hours, (metric) => { state.metric = metric; draw(); }));
        } else undockPanel(host);
      };
      /* A rebuild under another window (a new preset or range) reads the open panel again. */
      const kept = open.get(key);
      if (kept && kept.stamp !== stampOf(w)) {
        const stamp = stampOf(w);
        open.set(key, { phase: "loading", stamp, window: axisOf(w), widened: widenedOf(w), metric: kept.metric, redraw: draw });
        load(kind, key, server, target, w, stamp);
      } else if (kept) kept.redraw = draw;
      draw();
      return host;
    },
    sortable: false,
    filter: false,
    csv: false,
    copy: false,
  };
}
