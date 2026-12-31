/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* FinOps "Version Store (PVS)" tab: the latest persistent version store state per database and a size trend for the
   top databases, both from one get_pvs_stats read. A server whose engine has no PVS shows the read's own message. PVS counts off-row versions only, matching the desktop label. */

import { VIZ } from "../../panels.js";
import { gatedEmptyStrip } from "./gate.js";
import { zoomableLineChart, chartZoomScope, SERIES_COLORS } from "../../charts.js";
import { el, readTool, readErrorStrip, emptyStrip, captionStrip, noticeStrip, errorStrip, loadingStrip, mount, fmtNum, axisPlaces, localTime, windowFromHours } from "../../util.js";

/* Seven days, the desktop's window, and the read's own ceiling (McpHelpers.MaxHoursBack = 168): a larger value is refused, not clamped. */
const TREND_HOURS = 168;

export const COLUMNS = [
  { key: "database_name", label: "Database", name: true },
  { key: "is_adr_on", label: "ADR", format: "bool" },
  { key: "pvs_size_mb", label: "PVS Off-Row MB", format: "num2" },
  { key: "pct_of_database", label: "% of DB", format: "num2", nullKey: "pct_of_database_reason", wrap: true },
  { key: "online_index_version_store_mb", label: "Online Index MB", format: "num2" },
  { key: "database_data_size_mb", label: "Data Files", format: "mbfit" },
  { key: "aborted_transaction_count", label: "Aborted Txns", format: "int" },
  { key: "aborted_version_cleaner_start_time", label: "Aborted cleaner start", format: "time" },
  { key: "aborted_version_cleaner_end_time", label: "Aborted cleaner end", format: "time" },
  { key: "offrow_version_cleaner_start_time", label: "Off-row cleaner start", format: "time" },
  { key: "offrow_version_cleaner_end_time", label: "Off-row cleaner end", format: "time" },
  { key: "oldest_active_transaction_id", label: "Oldest Active Txn", format: "int" },
  { key: "oldest_aborted_transaction_id", label: "Oldest Aborted Txn", format: "int" },
  { key: "aborted_transaction_lag", label: "Aborted Lag", format: "int" },
  { key: "cleanup_state", label: "Cleanup" },
  { key: "skipped_low_water_mark", label: "Skipped: Secondary", format: "int" },
  { key: "skipped_min_useful_xts", label: "Skipped: Snapshot", format: "int" },
  { key: "skipped_oldest_aborted", label: "Skipped: Aborted", format: "int" },
];

/* One row per collection time, one column per database, so the chart draws one line per database. */
function pivotTrend(trend) {
  const byTime = new Map();
  const series = [];
  (trend || []).forEach((g, i) => {
    const key = "db" + i;
    series.push({ key, label: g.database_name, color: SERIES_COLORS[i % SERIES_COLORS.length] });
    (g.points || []).forEach((p) => {
      const row = byTime.get(p.collection_time) || { collection_time: p.collection_time };
      row[key] = p.pvs_size_mb;
      byTime.set(p.collection_time, row);
    });
  });
  return { points: [...byTime.values()], series };
}

function panel(title, subtitle, body) {
  return el("div", { class: "panel card span-2" }, [
    el("h3", {}, [title, subtitle ? el("span", { class: "panel-sub", text: " " + subtitle }) : null]),
    el("div", { class: "panel-body" }, [body]),
  ]);
}

export const tab = {
  id: "version-store",
  label: "Version Store (PVS)",
  build(server, ctx) {
    const body = el("div", {}, [loadingStrip()]);
    const root = el("div", { class: "grid" }, [panel("Accelerated Database Recovery: Persistent Version Store", "PVS size counts off-row row versions only.", body)]);
    load(server, ctx, body);
    return root;
  },
};

async function load(server, ctx, body) {
  const signal = ctx && ctx.signal;
  const res = await readTool("get_pvs_stats", { server, trend_hours_back: TREND_HOURS }, signal);
  if (res.kind === "aborted" || res.kind === "auth") return;
  if (res.kind === "error") {
    mount(body, readErrorStrip(res.message));
    return;
  }
  if (res.kind === "empty") {
    /* #7706: a database filter that picks only availability group secondary copies, which have no PVS row, answers empty; the empty reply
       carries the note too, so the page still says why the copy is missing. */
    const note = res.data && res.data.secondary_replica_note;
    mount(body, [gatedEmptyStrip(res, ctx), ...(note ? [noticeStrip(note)] : [])]);
    return;
  }
  try {
    const data = res.data;
    const table = VIZ.table(data, {
      rowsKey: "databases",
      columns: COLUMNS,
      emptyText: "No persistent version store data yet. Needs SQL Server 2019 or later.",
    });
    const { points, series } = pivotTrend(data.trend);
    const trendTitle = "PVS off-row size (MB), last " + TREND_HOURS + " hours, top databases by current size";
    const chart = points.length
      ? zoomableLineChart({ title: trendTitle, points, xKey: "collection_time", series, formatValue: (v, o) => fmtNum(v, axisPlaces(o, 2)), unit: "PVS off-row MB", ...windowFromHours(TREND_HOURS) }, "pvs-size-trend", chartZoomScope(TREND_HOURS))
      : emptyStrip("No PVS size history in the last " + TREND_HOURS + " hours.");
    mount(body, [
      captionStrip("As of " + localTime(data.as_of) + " (latest snapshot)."),
      /* #7706: a database this server holds only as an availability group secondary copy has no row here; the service says so (the same kind of strip as Recommendations). */
      ...(data.secondary_replica_note ? [noticeStrip(data.secondary_replica_note)] : []),
      table,
      el("h4", { text: trendTitle }),
      chart,
    ]);
  } catch (e) {
    mount(body, errorStrip("Could not render this tab: " + (e && e.message ? e.message : String(e))));
  }
}
