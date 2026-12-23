/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12817: the PostgreSQL log page, #/pg-logs (pg-logs-link.js names its address). The range picker writes its choice into the address,
   and pg-logs-parts.js draws the body. */

import { el, mount, readTool, errorStrip, storeHash } from "../util.js";
import { pageRangePicker, windowOfSpec } from "../page-range.js";
import { relativeSpec, fixedSpec } from "../time-range.js";
import { SERIES_COLORS } from "../charts.js";
import { buildChips, fillPgLogs } from "./pg-logs-parts.js";
import { pgLogsHref, pgLogsHours } from "./pg-logs-link.js";

let loadToken = 0;

export function renderPgLogs(main, route) {
  if (!route.server) {
    mount(main, errorStrip("A log page needs a server, as #/pg-logs?server=<name>."));
    return;
  }
  const spanMs = pgLogsHours(route) * 3600000;
  const endMs = route.end ? Date.parse(route.end) : NaN;
  const { picker } = pageRangePicker({
    read: "get_pg_log_summary",
    server: route.server,
    spec: Number.isFinite(endMs) ? fixedSpec(endMs - spanMs, endMs) : relativeSpec(spanMs),
    label: "Time range",
    onChange: (spec) => {
      const w = windowOfSpec(spec);
      if (w) location.hash = pgLogsHref({ ...route, hours: w.hours, end: w.asOf, from: null, to: null });
    },
  });
  const summary = el("div", {});
  const events = el("div", {});
  mount(main, el("div", {}, [
    el("div", { class: "page-head" }, [
      el("a", { href: storeHash("#/server/") + encodeURIComponent(route.server) + "/activity", text: "Back to " + route.server }),
      el("div", { class: "range-control" }, [el("span", { text: "Range" }), picker.node]),
    ]),
    el("h2", { class: "page-title", text: "Server log" }),
    buildChips(route),
    summary,
    events,
  ]));
  const token = ++loadToken;
  fillPgLogs(summary, events, route, { read: readTool, color: (i) => SERIES_COLORS[i % SERIES_COLORS.length] }, () => token === loadToken);
}
