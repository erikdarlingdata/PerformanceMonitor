/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* FinOps "Recommendations" tab: the cost-saving recommendations from get_finops_recommendations, in the order the
   read returns them (High severity first), with the desktop's six columns. Differences from the desktop: no filter
   buttons, no tooltips, no click-to-sort and no Refresh button (the page polls), a missing saving shows as an
   em dash, and the finding and detail text comes from the service in invariant format (a percent reads "20 %"). */

import { VIZ } from "../../panels.js";
import { el, mount, loadingStrip, captionStrip, noticeStrip, readErrorStrip, errorStrip, readTool } from "../../util.js";
import { gatedEmptyStrip } from "./gate.js";

const SEV = { High: "Critical", Medium: "Warning", Low: "Healthy" };

const COLUMNS = [
  { key: "category", label: "Category" },
  { key: "severity", label: "Severity", sevKey: "severity_sev" },
  { key: "confidence", label: "Confidence" },
  /* The two prose columns keep a readable width (rec-text, app.css): at phone width the grid scrolls sideways inside its own box instead of
     squeezing the Detail text into a one-word-wide column that made a row about 280 px tall. */
  { key: "finding", label: "Finding", wrap: true, cellClass: () => "rec-text" },
  { key: "detail", label: "Detail", wrap: true, cellClass: () => "rec-text rec-detail" },
  { key: "est_savings_usd_month", label: "Est. Savings ($/mo)", format: "int", wrapHead: true, cellClass: () => "rec-savings" },
];

function noticeText(n) {
  return n + (n === 1 ? " recommendation" : " recommendations") + ", High severity first.";
}

function displayRow(r) {
  return { ...r, severity_sev: SEV[r.severity] ?? null };
}

export const tab = {
  id: "recommendations",
  label: "Cost Savings",
  build(server, ctx) {
    const body = el("div", {}, [loadingStrip()]);
    (async () => {
      try {
        const res = await readTool("get_finops_recommendations", { server }, ctx && ctx.signal);
        if (res.kind === "aborted" || res.kind === "auth") return;
        if (res.kind === "error") return mount(body, readErrorStrip(res.message));
        if (res.kind === "empty") return mount(body, gatedEmptyStrip(res, ctx));
        const data = res.data || {};
        const rows = (data.recommendations || []).map(displayRow);
        const skipped = data.skipped_checks || [];
        const parts = rows.length ? [captionStrip(noticeText(rows.length))] : [];
        if (data.monthly_cost_usd == null) parts.push(noticeStrip("Monthly cost not set, so savings estimates are blank. Set it in Admin, Servers."));
        /* Databases this server holds only as an availability group secondary copy are left to the primary's findings (#5558). */
        if (data.secondary_replica_note) parts.push(noticeStrip(data.secondary_replica_note));
        if (skipped.length) parts.push(noticeStrip("Some checks could not run, so their findings are missing: " + skipped.join(", ") + "."));
        parts.push(VIZ.table({ rows }, { rowsKey: "rows", columns: COLUMNS, emptyText: "No recommendations, or not enough data yet." }));
        mount(body, parts);
      } catch (e) {
        if (e?.name !== "AbortError") mount(body, errorStrip("Could not render this tab: " + (e && e.message ? e.message : String(e))));
      }
    })();
    return el("div", {}, [el("h3", { text: "Cost-Saving Recommendations" }), body]);
  },
};
