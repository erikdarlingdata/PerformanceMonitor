/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* FinOps "High Impact" tab: the top queries by impact score from get_finops (view high_impact) over a
   window picked from 1 hour to 7 days, each with its share of CPU, duration, reads, writes, memory and executions, the band the read
   returns as text, and a sample of its statement. */

import { VIZ } from "../../panels.js";
import { planColumn } from "../plan-viewer.js";
import { clampText, el, mount, loadingStrip, captionStrip, readErrorStrip, errorStrip, readTool, textNotStored } from "../../util.js";
import { gatedEmptyStrip } from "./gate.js";
import { finopsWindowControl } from "./window.js";

// The default window.
const HOURS = 24;

// The chosen window per server, kept here so the 60 s rebuild of the tab does not put it back to 24 hours.
const chosenHours = new Map();

const LIMIT = 10;

/* #7562: the band words take the colors the same words have on Recommendations. */
const BAND_SEV = { high: "Critical", medium: "Warning", low: "Healthy" };
function withBandSev(data) {
  return { ...data, rows: (data.rows || []).map((r) => ({ ...r, impact_band_sev: BAND_SEV[String(r.impact_band || "").toLowerCase()] ?? null })) };
}

/* #7695: a query hash's figures are summed across every database that ran it, and database_name is the one with the
   most CPU. When more than one is in the total the cell says so, and the tooltip says what the figures cover. */
function databaseCell(row) {
  /* #7725: "(dropped)" after a database the server no longer lists, as the shared table cell does for every other grid. */
  const name = (row.database_name == null ? "" : String(row.database_name)) + (row.database_dropped === true ? " (dropped)" : "");
  const n = Number(row.database_count);
  if (!(n > 1)) return clampText(name, { expandable: false });
  const text = name + " + " + (n - 1) + " more";
  const node = clampText(text, { expandable: false });
  node.setAttribute("title", text + "\nThe figures are summed across " + n + " databases. The name is the database with the most CPU.");
  return node;
}

const COLUMNS = [
  { key: "impact_score", label: "Score", format: "int" },
  /* #7699: the band prints as a word with a capital (High, Medium, Low), as the other verdict columns do. */
  { key: "impact_band", label: "Band", format: "status", sevKey: "impact_band_sev" },
  /* #7729: the column that stays at the left edge when the grid scrolls sideways. */
  { key: "database_name", label: "Database", render: databaseCell, cellClass: () => "name-cell", pin: true },
  { key: "query_hash", label: "Query hash", mono: true },
  { key: "sample_query_text", label: "Query preview", clamp: true, valueList: false, blankNote: textNotStored },
  { key: "total_executions", label: "Executions", format: "int" },
  { key: "total_cpu_ms", label: "CPU", format: "ms" },
  { key: "cpu_share_pct", label: "CPU %", format: "num1" },
  { key: "total_duration_ms", label: "Duration", format: "ms" },
  { key: "duration_share_pct", label: "Duration %", format: "num1" },
  { key: "total_reads", label: "Reads", format: "int" },
  { key: "reads_share_pct", label: "Reads %", format: "num1" },
  { key: "total_writes", label: "Writes", format: "int" },
  { key: "writes_share_pct", label: "Writes %", format: "num1" },
  { key: "peak_memory_mb", label: "Peak grant MB", format: "num1" },
  { key: "memory_share_pct", label: "Memory %", format: "num1" },
  { key: "executions_share_pct", label: "Executions %", format: "num1" },
  { key: "has_plan", label: "Has plan", format: "bool" },
];

// The read returns the union of the top LIMIT hashes on each of six measures, so the count and the window come from the answer.
function noticeText(data) {
  const n = (data.rows || []).length;
  const lead = n === 1 ? "1 query in the top " : n + " queries in the top ";
  const hours = data.hours_back ?? HOURS;
  const grants = hours > 24 ? " Memory % is of the grants read, mostly from the newest 24 hours." : "";
  return lead + LIMIT + " on CPU, duration, reads, writes, memory or executions, ranked by impact score, last " + hours + (hours === 1 ? " hour" : " hours") + ". Each % is a share of all queries collected in the window. WAITFOR statements found for this list are left out." + grants;
}

export const tab = {
  id: "high-impact",
  label: "High Impact",
  build(server, ctx) {
    const body = el("div", {}, [loadingStrip()]);
    let seq = 0;
    const load = async (hours) => {
      const mine = ++seq;
      chosenHours.set(server, hours);
      mount(body, loadingStrip());
      try {
        const res = await readTool("get_finops", { server, view: "high_impact", hours, limit: LIMIT }, ctx && ctx.signal);
        if (mine !== seq) return;
        if (res.kind === "aborted" || res.kind === "auth") return;
        if (res.kind === "error") return mount(body, readErrorStrip(res.message));
        if (res.kind === "empty") return mount(body, gatedEmptyStrip(res, ctx));
        const data = res.data || {};
        mount(body, [
          captionStrip(noticeText(data)),
          VIZ.table(withBandSev(data), { rowsKey: "rows", columns: [...COLUMNS, planColumn(server)], emptyText: "No high-impact queries found for this time range." }),
        ]);
      } catch (e) {
        if (mine === seq && e?.name !== "AbortError") mount(body, errorStrip("Could not render this tab: " + (e && e.message ? e.message : String(e))));
      }
    };
    const start = chosenHours.get(server) ?? HOURS;
    const win = finopsWindowControl({ hours: start, onChange: (hours) => load(hours) });
    const root = el("div", {}, [el("h3", { text: "High Impact Queries" }), win.node, body]);
    load(start);
    return root;
  },
};
