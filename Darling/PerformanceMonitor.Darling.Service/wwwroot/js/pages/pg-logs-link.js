/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12817: the address of the PostgreSQL log page, #/pg-logs?server=&hours=&end=&family=&sqlstate=&application=&user=&database=&from=&to=.
   The address holds every filter, so it can be shared. Values are encoded, and anything unknown is ignored.
   This module has no imports beyond util.js. */

import { el, storeHash, activeRangeEnd } from "../util.js";

/** The filters a chip can show and remove, in chip order. */
export const PG_LOG_FILTERS = ["family", "sqlstate", "application", "user", "database", "client"];
/** The client value that keeps only lines with no recorded address. */
export const NO_CLIENT = "[none]";
const ADDRESS_KEYS = ["server", "hours", "end", ...PG_LOG_FILTERS, "from", "to"];

/** The hash of the page for one route. An absent or empty value is left out. */
export function pgLogsHref(route) {
  const parts = [];
  for (const k of ADDRESS_KEYS) {
    const v = route[k];
    if (v != null && v !== "") parts.push(k + "=" + encodeURIComponent(String(v)));
  }
  return storeHash("#/pg-logs") + "?" + parts.join("&");
}

/** The Activity tab's Log Events card with a link to this page for the same server and range. */
export function withPgLogsLink(card, server, ctx) {
  const href = pgLogsHref({ server, hours: Math.min(ctx.hours, 168), end: activeRangeEnd(server) });
  card.appendChild(el("a", { class: "btn small", href, text: "Open log page" }));
  return card;
}

/** The route a location hash names, `{ name: "pgLogs", server, hours, end, ... }`, or null when the hash is another page's. */
export function pgLogsRoute(hash) {
  const h = String(hash == null ? "" : hash);
  if (h !== "#/pg-logs" && !h.startsWith("#/pg-logs?")) return null;
  const q = h.indexOf("?");
  const p = new URLSearchParams(q >= 0 ? h.slice(q + 1) : "");
  const route = { name: "pgLogs" };
  for (const k of ADDRESS_KEYS) route[k] = p.get(k) || null;
  return route;
}

/** The read's hours: the address's whole hours, 24 when it names none, at most the 168 the summary takes. */
export function pgLogsHours(route) {
  const n = Number(route.hours);
  return Number.isInteger(n) && n > 0 ? Math.min(n, 168) : 24;
}

/** The parameters both reads take. `to` ends the window in place of `end`, and `from` narrows its start. */
export function pgLogsReadParams(route) {
  const p = { server: route.server, hours: pgLogsHours(route) };
  const asOf = route.to || route.end;
  if (asOf) p.as_of = asOf;
  if (route.from) p.from = route.from;
  for (const k of PG_LOG_FILTERS) if (route[k]) p[k] = route[k];
  return p;
}
