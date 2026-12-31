/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* FinOps "Utilization" tab: the provisioning verdict, health score, cost cards, CPU and memory summary, reason
   sentence and 7-day trend from get_finops (view utilization, the fixed 24-hour window), the two top-database grids
   from get_finops (view database_resources, top 5 over 24 hours, as the desktop), then the raw panels: CPU over the
   last day (get_cpu_utilization), the latest memory snapshot (get_memory_stats) and allocated versus used size per
   database (get_database_sizes). Each section has its own container and the two get_finops reads run independently,
   so one failing never blanks the other. The sizes table's snapshot time is not shown (a table panel has no slot for
   a top-level field); a second panel would read get_database_sizes twice. A known gap. */

import { renderPanel, VIZ } from "../../panels.js";
import { READ_FIELDS } from "../../read-fields.js";
import { claimBlockedBy, el, mount, loadingStrip, readErrorStrip, errorStrip, readTool, fmtInt, snapshotAgeSubtitle } from "../../util.js";
import { plainText } from "../../plain-text.js";
import { gatedEmptyStrip, PG_NOT_COLLECTED } from "./gate.js";
const CPU_HOURS = 24;
const TOP_HOURS = 24;
const TOP_LIMIT = 5;
/* The summary tiles are a 24-hour aggregate; the Memory panel below shows the latest snapshot under some of the same labels. */
const SUMMARY_TITLE = "Utilization Efficiency";
const SUMMARY_SUBTITLE = "Last 24 hours";

/* The service names the verdict and the band; the browser only picks a colour for the label it was sent. */
const VERDICT_SEV = { RIGHT_SIZED: "Healthy", OVER_PROVISIONED: "Warning", UNDER_PROVISIONED: "Critical" };
const BAND_SEV = { good: "Healthy", fair: "Warning", poor: "Critical" };

/* #7562: the sentence under the tiles names two colors, amber from 60% and red above 85%. The service sends that sentence only from 60%, so the tile is
   colored when the sentence is there: amber, and red above 85%, the same line both desktop bars use. */
const STOLEN_RED_PCT = 85;
function stolenSev(memory) {
  if (!memory || memory.stolen_memory_pct == null || !memory.stolen_memory_note) return undefined;
  return memory.stolen_memory_pct > STOLEN_RED_PCT ? "Critical" : "Warning";
}

/* Both come from the shared catalog, so a label or format changed there changes here (the Server page does the same). */
const CPU_SERIES = READ_FIELDS.get_cpu_utilization.line.series;
const SIZE_COLUMNS = READ_FIELDS.get_database_sizes.table.columns;

/* The same predicate the Server page uses (server-tabs.js keeps its copy private): on an Azure SQL Database
   (engine_edition 5) the first two memory figures are the database's memory limit and the room left under it, not
   the host's RAM, so they are named that way and the read's own memory_note is shown. */
const AZURE_SQL_DATABASE = { key: "engine_edition", equals: 5 };

export const MEMORY_STATS = [
  { key: "captured_at", label: "Collected", format: "reltime", small: true },
  { key: "total_physical_memory_mb", label: "Physical", format: "mb", hideWhen: AZURE_SQL_DATABASE },
  { key: "total_physical_memory_mb", label: "Memory limit", format: "mb", showWhen: AZURE_SQL_DATABASE },
  { key: "available_physical_memory_mb", label: "Available", format: "mbfit", hideWhen: AZURE_SQL_DATABASE },
  { key: "available_physical_memory_mb", label: "Available under limit", format: "mbfit", showWhen: AZURE_SQL_DATABASE },
  { key: "memory_utilization_pct", label: "Utilization", format: "pct" },
  { key: "total_server_memory_mb", label: "Total server", format: "mb" },
  { key: "target_server_memory_mb", label: "Target server", format: "mb" },
  { key: "buffer_pool_mb", label: "Buffer pool", format: "mb" },
  { key: "plan_cache_mb", label: "Plan cache", format: "mb" },
  { key: "system_memory_state", label: "System state", format: "text", small: true, wrap: true, nullKey: "system_memory_state_note" },
  { key: "sql_memory_model", label: "Memory model", format: "text", small: true, wrap: true },
];

/* utilization-keys:begin */
/* Keys computed in the browser from the payload (text only); every other key below is read from the view. */
const DERIVED_KEYS = ["verdict_label", "verdict_sev", "day_label", "monthly_cost_text", "annual_cost_text", "workers_in_use"];

const SUMMARY_STATS = [
  /* #7562: the words Under provisioned are wider than a tile at the full value size and broke before its last letter, so it takes the small size. */
  { key: "verdict_label", label: "Verdict", format: "text", small: true },
  { key: "health_score", label: "Health", format: "int" },
  { key: "monthly_cost_text", label: "Budget", format: "text" },
  { key: "annual_cost_text", label: "Annual", format: "text" },
  { key: "cpu.avg_cpu_pct", label: "Avg SQL Server CPU %", format: "num1" },
  { key: "cpu.p95_cpu_pct", label: "P95 SQL Server CPU %", format: "num1" },
  { key: "cpu.max_cpu_pct", label: "Max SQL Server CPU %", format: "int" },
  { key: "cpu.cpu_count", label: "vCores", format: "int", nullKey: "cpu.cpu_count_reason", showWhen: { key: "cpu.cpu_count_unit", equals: "vcores" } },
  { key: "cpu.cpu_count", label: "CPUs", format: "int", nullKey: "cpu.cpu_count_reason", hideWhen: { key: "cpu.cpu_count_unit", equals: "vcores" } },
  { key: "cpu.max_workers", label: "Max workers", format: "int" },
  { key: "workers_in_use", label: "Workers in use", format: "text" },
  { key: "cpu.cpu_samples", label: "CPU samples (24h)", format: "int" },
  { key: "memory.stolen_memory_pct", label: "Stolen memory %", format: "num1" },
  { key: "memory.buffer_pool_pct", label: "Buffer pool %", format: "num1" },
  { key: "memory.physical_memory_mb", label: "Physical", format: "mb", hideWhen: { key: "memory.memory_basis", equals: "memory_limit" } },
  { key: "memory.physical_memory_mb", label: "Memory limit", format: "mb", showWhen: { key: "memory.memory_basis", equals: "memory_limit" } },
  { key: "memory.target_memory_mb", label: "Target memory", format: "mb" },
  { key: "memory.total_memory_mb", label: "Total memory", format: "mb" },
  { key: "memory.buffer_pool_mb", label: "Buffer pool", format: "mb" },
];

const TREND_COLUMNS = [
  { key: "day_label", label: "Day" },
  { key: "verdict_label", label: "Status", sevKey: "verdict_sev" },
  { key: "avg_cpu_pct", label: "Avg SQL Server CPU %", format: "num1" },
  { key: "p95_cpu_pct", label: "P95 SQL Server CPU %", format: "num1" },
  { key: "max_cpu_pct", label: "Max SQL Server CPU %", format: "int" },
  { key: "memory_ratio", label: "Mem Ratio", format: "num2" },
];
/* utilization-keys:end */

/* top-keys:begin */
const TOP_TOTAL_COLUMNS = [
  { key: "database_name", label: "Database", name: true },
  { key: "cpu_share_pct", label: "CPU %", format: "num1" },
  { key: "io_share_pct", label: "I/O %", format: "num1" },
  { key: "cpu_time_ms", label: "CPU (ms)", format: "int" },
  { key: "execution_count", label: "Execs", format: "int" },
];

const TOP_AVG_COLUMNS = [
  { key: "database_name", label: "Database", name: true },
  { key: "avg_cpu_ms", label: "Avg CPU (ms)", format: "num2" },
  { key: "avg_io_mb", label: "Avg I/O (MB)", format: "num2" },
  { key: "execution_count", label: "Execs", format: "int" },
];
/* top-keys:end */

/* The Viewer's words for a verdict (ProvisioningVerdict.StatusLabel): "not enough data yet (6 samples)" with a count, the bare phrase where the
   row carries none (the trend). */
function verdictLabel(v, samples) {
  if (v == null) return "No Data";
  if (v === "NOT_APPLICABLE") return "N/A";
  if (v === "NOT_JUDGED_SECONDARY") return "Not judged (secondary replica)";
  if (v === "NOT_JUDGED_ROLE_CHANGED") return "Not judged (replica role changed)";
  if (v === "NOT_ENOUGH_DATA") return samples == null ? "not enough data yet" : "not enough data yet (" + fmtInt(samples) + (samples === 1 ? " sample)" : " samples)");
  const words = String(v).replace(/_/g, " ").toLowerCase();
  return words.charAt(0).toUpperCase() + words.slice(1);
}

function trendDay(s) {
  const d = new Date(s + "T00:00:00Z");
  if (Number.isNaN(d.getTime())) return s;
  return d.toLocaleDateString(undefined, { timeZone: "UTC", weekday: "short", month: "2-digit", day: "2-digit" });
}

function loadUtilization(body, server, ctx) {
  (async () => {
    try {
      const res = await readTool("get_finops", { server, view: "utilization" }, ctx && ctx.signal);
      if (res.kind === "aborted" || res.kind === "auth") return;
      if (res.kind === "error") return mount(body, readErrorStrip(res.message));
      /* #8555: the strip carries its panel's title, so it says which data it stands for. */
      if (res.kind === "empty") return mount(body, [el("h3", { text: SUMMARY_TITLE }), gatedEmptyStrip(res, ctx)]);
      const data = res.data || {};
      const hasCost = data.monthly_cost_usd != null;
      const view = {
        ...data,
        verdict_label: verdictLabel(data.verdict, data.cpu && data.cpu.cpu_samples),
        monthly_cost_text: hasCost ? "$" + fmtInt(data.monthly_cost_usd) + "/mo" : null,
        annual_cost_text: data.annual_cost_usd != null ? "$" + fmtInt(data.annual_cost_usd) + "/yr" : null,
        workers_in_use: data.cpu && data.cpu.current_workers != null ? fmtInt(data.cpu.current_workers) : "--",
      };
      const stats = SUMMARY_STATS
        .filter((s) => hasCost || (s.key !== "monthly_cost_text" && s.key !== "annual_cost_text"))
        .map((s) =>
          s.key === "verdict_label" ? { ...s, sev: VERDICT_SEV[data.verdict] }
            : s.key === "health_score" ? { ...s, sev: BAND_SEV[data.health_band] }
            : s.key === "memory.stolen_memory_pct" ? { ...s, sev: stolenSev(data.memory) }
            : s);
      const trend = (data.provisioning_trend || []).map((r) => ({
        ...r,
        day_label: trendDay(r.day) + (r.part_day ? ", so far" : ""),
        verdict_label: verdictLabel(r.verdict),
        verdict_sev: VERDICT_SEV[r.verdict],
      }));
      mount(body, [
        el("h3", {}, [SUMMARY_TITLE, el("span", { class: "panel-sub", text: " " + SUMMARY_SUBTITLE })]),
        VIZ.stat(view, { stats }),
        data.health_score_note ? el("p", { class: "finops-note", title: plainText(data.health_score_note), text: plainText(data.health_score_note) }) : null,
        data.memory && data.memory.stolen_memory_note ? el("p", { class: "finops-note", title: plainText(data.memory.stolen_memory_note), text: plainText(data.memory.stolen_memory_note) }) : null,
        el("p", { class: "finops-reason", text: data.verdict_reason }),
        el("details", {}, [
          el("summary", { text: "7-Day Provisioning Trend" }),
          VIZ.table({ rows: trend }, { rowsKey: "rows", columns: TREND_COLUMNS, sortable: false, emptyText: "No provisioning trend in the last 7 days." }),
        ]),
      ]);
    } catch (e) {
      if (e?.name !== "AbortError") mount(body, errorStrip("Could not render this tab: " + (e && e.message ? e.message : String(e))));
    }
  })();
}

function loadTopDatabases(body, server, ctx) {
  (async () => {
    try {
      const res = await readTool("get_finops", { server, view: "database_resources", hours: TOP_HOURS, limit: TOP_LIMIT }, ctx && ctx.signal);
      if (res.kind === "aborted" || res.kind === "auth") return;
      if (res.kind === "error") return mount(body, readErrorStrip(res.message));
      if (res.kind === "empty") return mount(body, [el("h3", { text: "Top Databases by Total CPU" }), gatedEmptyStrip(res, ctx)]);
      const data = res.data || {};
      const claim = claimBlockedBy(res);
      mount(body, [
        el("h3", { text: "Top Databases by Total CPU" }),
        VIZ.table(data, { rowsKey: "top_by_total", columns: TOP_TOTAL_COLUMNS, emptyText: claim || "No database used CPU in the last 24 hours." }),
        el("h3", { text: "Top Databases by Avg CPU / Execution" }),
        VIZ.table(data, { rowsKey: "top_by_avg", columns: TOP_AVG_COLUMNS, emptyText: claim || "No database had executions in the last 24 hours." }),
      ]);
    } catch (e) {
      if (e?.name !== "AbortError") mount(body, errorStrip("Could not render this tab: " + (e && e.message ? e.message : String(e))));
    }
  })();
}

function section(id, children) {
  return el("div", { class: "finops-section", "data-section": id }, children);
}

export const tab = {
  id: "utilization",
  label: "Utilization",
  build(server, ctx) {
    const verdictBody = el("div", {}, [loadingStrip()]);
    const topBody = el("div", {}, [loadingStrip()]);
    loadUtilization(verdictBody, server, ctx);
    loadTopDatabases(topBody, server, ctx);
    return el("div", { class: "finops-utilization" }, [
      section("verdict", [verdictBody]),
      section("top", [topBody]),
      section("cpu", [
        renderPanel({
          title: "CPU Utilization",
          subtitle: "last " + CPU_HOURS + " hours",
          read: "get_cpu_utilization",
          notCollectedLine: ctx && ctx.postgres ? PG_NOT_COLLECTED : null,
          params: { server, hours: CPU_HOURS },
          viz: "line",
          rowsKey: "samples",
          xKey: "sample_time",
          series: CPU_SERIES,
          hideEmptySeries: true,
          footNoteKey: "host_cpu_note",
          format: "pct",
          unit: "%",
          emptyText: "No CPU samples in this window.",
          span: 2,
        }),
      ]),
      section("memory", [
        renderPanel({
          title: "Memory",
          subtitle: "latest snapshot",
          read: "get_memory_stats",
          notCollectedLine: ctx && ctx.postgres ? PG_NOT_COLLECTED : null,
          params: { server },
          viz: "stat",
          stats: MEMORY_STATS,
          noteKey: "memory_note",
          noteShort: "On Azure SQL Database these are the database's memory limit, so near 100% is normal once it has grown.",
          span: 2,
        }),
      ]),
      section("sizes", [
        renderPanel({
          title: "Database Sizes",
          subtitle: "Allocated against used",
          subtitleFrom: (data) => {
            const aged = snapshotAgeSubtitle("latest snapshot", data);
            return aged ? "Allocated against used, " + aged : null;
          },
          read: "get_database_sizes",
          notCollectedLine: ctx && ctx.postgres ? PG_NOT_COLLECTED : null,
          params: { server },
          viz: "table",
          rowsKey: "databases",
          columns: SIZE_COLUMNS,
          emptyText: "No database sizes in the latest snapshot.",
          noteKey: "note",
          span: 2,
        }),
      ]),
    ]);
  },
};
