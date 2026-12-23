/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12273: the per-query page, #/pg-query?server=<name>&queryid=<id>&database=<db>. One read, get_pg_query_detail, answers every part with
   its own status (pg-query-parts.js draws them). The queryid is a string from the address to the read: it is never parsed as a number.
   The range picker is the one the other pages use (page-range.js); the chosen range is kept at module scope so the 60 s poll redraws
   the same window. The Plan cell is the PostgreSQL plan viewer's, fed from get_pg_plans for this one query id. */

import { el, mount, readTool, loadingStrip, errorStrip, emptyStrip, replyStrip, storeHash } from "../util.js";
import { pageRangePicker, windowOfSpec } from "../page-range.js";
import { relativeSpec } from "../time-range.js";
import { zoomableLineChart, chartZoomScope } from "../charts.js";
import { pgPlanCell } from "./pg-plan-viewer.js";
import { buildPgQueryBody } from "./pg-query-parts.js";
import { pgQueryReadParams, pgQueryHref } from "./pg-query-link.js";
import { loadPgPlanCompare } from "./pg-plan-compare-view.js";

let heldSpec = relativeSpec(24 * 3600000);
let loadToken = 0;

async function plansByHash(route, w) {
  const params = { server: route.server, hours: w.hours, limit: 25, query_id: route.queryid };
  if (w.asOf) params.as_of = w.asOf;
  const res = await readTool("get_pg_plans", params);
  const map = new Map();
  if (res.kind === "data" && res.data && Array.isArray(res.data.plans)) {
    for (const row of res.data.plans) if (row && row.plan_hash != null) map.set(String(row.plan_hash), row);
  }
  return map;
}

export function renderPgQuery(main, route) {
  if (!route.server || !route.queryid) {
    mount(main, errorStrip("A statement page needs a server and a queryid, as #/pg-query?server=<name>&queryid=<id>."));
    return;
  }
  const body = el("div", {});
  const { picker } = pageRangePicker({
    read: "get_pg_query_detail",
    server: route.server,
    spec: heldSpec,
    label: "Time range",
    onChange: (spec) => {
      heldSpec = spec;
      load(body, route);
    },
  });
  mount(main, el("div", {}, [
    el("div", { class: "page-head" }, [
      el("a", { href: storeHash("#/server/") + encodeURIComponent(route.server) + "/activity", text: "Back to " + route.server }),
      el("div", { class: "range-control" }, [el("span", { text: "Range" }), picker.node]),
    ]),
    body,
  ]));
  load(body, route);
}

async function load(body, route) {
  const token = ++loadToken;
  const w = windowOfSpec(heldSpec);
  if (!w) {
    mount(body, errorStrip("That range cannot be read yet."));
    return;
  }
  mount(body, loadingStrip("Reading this statement…"));
  const res = await readTool("get_pg_query_detail", pgQueryReadParams(route, w));
  if (token !== loadToken) return;
  if (res.kind === "error") {
    mount(body, errorStrip(res.message));
    return;
  }
  if (res.kind !== "data" || !res.data) {
    mount(body, replyStrip(res, "No data for this statement."));
    return;
  }
  const d = res.data;
  const plans = d.plans && d.plans.status === "ok" ? await plansByHash(route, w) : new Map();
  if (token !== loadToken) return;
  const page = buildPgQueryBody(d, {
    lineChart: (spec, id) => zoomableLineChart(spec, id, chartZoomScope(w.hours)),
    planCell: (row) => {
      const stored = plans.get(String(row.plan_hash));
      return stored ? pgPlanCell(route.server, stored) : null;
    },
    /* #12275 part 3: the link a plan change carries, to this page with the two plans to compare. */
    compareHref: (from, to) => pgQueryHref(route.server, route.queryid, route.database, from, to),
  });
  /* The address's `plan` and `vs` open the compare pane above the statement's parts; it reads once per load, apart from the detail read. */
  if (route.plan && route.vs) {
    const compareHost = el("div", {});
    mount(body, el("div", {}, [compareHost, page]));
    loadPgPlanCompare(compareHost, route, () => token === loadToken);
  } else {
    mount(body, page);
  }
}
