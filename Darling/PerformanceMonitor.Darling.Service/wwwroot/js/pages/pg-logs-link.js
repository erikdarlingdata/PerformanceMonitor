/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12817: the address of the PostgreSQL log page, #/pg-logs?server=&range=&hours=&end=&family=&sqlstate=&application=&user=&database=&from=&to=.
   The address holds every filter, so it can be shared. Values are encoded, and anything unknown is ignored.
   `range` is the picked range's id (time-range.js specId). `hours` and `end` name the range of a link that has none. */

import { el, storeHash } from "../util.js";
import { browserZone, resolveSpec, relativeSpec, fixedSpec, specId, specFromId, readWindow } from "../time-range.js";

/** The filters a chip can show and remove, in chip order. */
export const PG_LOG_FILTERS = ["family", "sqlstate", "application", "user", "database", "client"];
/** The client value that keeps only lines with no recorded address. */
export const NO_CLIENT = "[none]";
const HOUR_MS = 3600000;
const MAX_HOURS = 168;
const ADDRESS_KEYS = ["server", "range", "hours", "end", ...PG_LOG_FILTERS, "from", "to"];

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
  const href = pgLogsHref({ server, range: ctx.rangeId || specId(relativeSpec(ctx.hours * HOUR_MS)) });
  card.appendChild(el("a", { class: "btn small", href, text: "Open log page" }));
  return card;
}

/** The route a location hash names, `{ name: "pgLogs", server, range, hours, end, ... }`, or null when the hash is another page's. */
export function pgLogsRoute(hash) {
  const h = String(hash == null ? "" : hash);
  if (h !== "#/pg-logs" && !h.startsWith("#/pg-logs?")) return null;
  const q = h.indexOf("?");
  const p = new URLSearchParams(q >= 0 ? h.slice(q + 1) : "");
  const route = { name: "pgLogs" };
  for (const k of ADDRESS_KEYS) route[k] = p.get(k) || null;
  return route;
}

/** The range the address names: its `range` id, else its whole `hours` and `end`, else 24 hours. One past the 168 hours the summary
 *  takes is cut to its last 168. */
export function pgLogsSpec(route, nowMs = Date.now()) {
  const picked = specFromId(route.range);
  const resolved = picked ? resolveSpec(picked, nowMs, browserZone()) : { ok: false };
  if (resolved.ok) {
    const w = readWindow(resolved.range, nowMs);
    if (w.hours <= MAX_HOURS) return picked;
    return w.live ? relativeSpec(MAX_HOURS * HOUR_MS) : fixedSpec(w.endMs - MAX_HOURS * HOUR_MS, w.endMs);
  }
  const n = Number(route.hours);
  const spanMs = (Number.isInteger(n) && n > 0 ? Math.min(n, MAX_HOURS) : 24) * HOUR_MS;
  const endMs = route.end ? Date.parse(route.end) : NaN;
  /* An end so late that its range has not started cannot be read. */
  return Number.isFinite(endMs) && endMs - spanMs <= nowMs ? fixedSpec(endMs - spanMs, endMs) : relativeSpec(spanMs);
}

/** The parameters both reads take as of now. `hours` is whole, so a range that is not sends its exact start as `from`. The address's own
 *  `from` and `to` (a clicked step) narrow the range. */
export function pgLogsReadParams(route, nowMs = Date.now()) {
  const w = readWindow(resolveSpec(pgLogsSpec(route, nowMs), nowMs, browserZone()).range, nowMs);
  /* A range such as Week to Date starts over, and can then be shorter than the step that was clicked in it. */
  const stepHours = Math.ceil((Date.parse(route.to) - Date.parse(route.from)) / HOUR_MS);
  const p = { server: route.server, hours: stepHours > w.hours ? Math.min(stepHours, MAX_HOURS) : w.hours };
  const asOf = route.to || w.asOf;
  if (asOf) p.as_of = asOf;
  if (route.from) p.from = route.from;
  else if (w.startMs > w.endMs - w.hours * HOUR_MS) p.from = new Date(w.startMs).toISOString();
  for (const k of PG_LOG_FILTERS) if (route[k]) p[k] = route[k];
  return p;
}
