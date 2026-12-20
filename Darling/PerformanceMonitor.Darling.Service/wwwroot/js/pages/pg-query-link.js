/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12273: the address of the per-query page, #/pg-query?server=<name>&queryid=<id>&database=<db>, and the cell that links to it.

   - The queryid is a STRING end to end. A PostgreSQL query id is a signed 64-bit integer, so most are past 2^53 and a JS number
     rounds them: it is read from the address as text and handed to the read as text, and never goes through Number().
   - The server name and the database are encoded, so a name with a space, an & or a # cannot end the value early.
   - This module has no imports beyond util.js, so analysis-findings.js and server-tabs/shared.js can both use it without a cycle. */

import { el, storeHash } from "../util.js";

/** The hash of the per-query page for one statement. The database is left out when it is not given. `plan` and `vs` (#12275 part 3) are the two plan hashes the page compares, both or neither. */
export function pgQueryHref(server, queryid, database, plan, vs) {
  const parts = ["server=" + encodeURIComponent(String(server)), "queryid=" + encodeURIComponent(String(queryid))];
  if (database != null && database !== "") parts.push("database=" + encodeURIComponent(String(database)));
  if (plan != null && plan !== "" && vs != null && vs !== "") parts.push("plan=" + encodeURIComponent(String(plan)), "vs=" + encodeURIComponent(String(vs)));
  return storeHash("#/pg-query") + "?" + parts.join("&");
}

/** The route's query text as `{ server, queryid, database, plan, vs }`: strings, with a missing part as null. */
export function pgQueryParams(query) {
  const p = new URLSearchParams(query || "");
  const get = (k) => {
    const v = p.get(k);
    return v == null || v === "" ? null : v;
  };
  return { server: get("server"), queryid: get("queryid"), database: get("database"), plan: get("plan"), vs: get("vs") };
}

/** The route a location hash names, `{ name: "pgQuery", server, queryid, database }`, or null when the hash is another page's. */
export function pgQueryRoute(hash) {
  const h = String(hash == null ? "" : hash);
  if (h !== "#/pg-query" && !h.startsWith("#/pg-query?")) return null;
  const q = h.indexOf("?");
  return { name: "pgQuery", ...pgQueryParams(q >= 0 ? h.slice(q + 1) : "") };
}

/** The read's parameters for one window: whole hours back, and the end only when the range has one. The queryid goes as it came. */
export function pgQueryReadParams(route, w) {
  const p = { server: route.server, queryid: route.queryid, hours: w.hours };
  if (route.database) p.database = route.database;
  if (w.asOf) p.as_of = w.asOf;
  return p;
}

/** True for an id that names a statement: 0 is work that belongs to none, and a missing id names nothing. */
export function isStatementId(queryid) {
  return queryid != null && queryid !== "" && String(queryid) !== "0";
}

/**
 * The Query ID cell as a link to the per-query page. The id reads as it does in every PostgreSQL grid (a dash when absent,
 * "no statement" for 0) and is a link only when it names a statement. A grid's sort, filter and CSV read the row's own
 * field, so only the cell on screen changes.
 */
export function pgQueryIdLink(server, queryid, database) {
  if (queryid == null || queryid === "") return document.createTextNode("—");
  if (!isStatementId(queryid)) return document.createTextNode("no statement");
  return el("a", {
    class: "pg-query-link mono",
    href: pgQueryHref(server, queryid, database),
    title: "Open this statement's page: its duration, calls, waits, plans and findings",
    text: String(queryid),
  });
}

/**
 * Columns with the Query ID cell drawn as a link. `databaseKey` names the row field that holds the database, when it has one.
 * #12273: get_pg_top_queries fills that field with the label "database <id>" when no name is stored and says so in
 * `database_name_known: false`. A label is not a database the page can filter on, so the link then leaves `database` out and
 * the page reads the statement across databases. A row without the flag (another grid) keeps its database.
 */
export function withPgQueryLinks(columns, server, databaseKey = "database_name") {
  return columns.map((c) =>
    c.key === "queryid"
      ? { ...c, render: (row) => pgQueryIdLink(server, row ? row.queryid : null, row && databaseKey && row.database_name_known !== false ? row[databaseKey] : null) }
      : c
  );
}

/**
 * The compare a plan regression finding's advice names, `compare_pg_plans(query_id: <id>, plan_hash_a: <hex>, plan_hash_b: <hex>)`
 * (#12275 part 3), as `{ queryid, plan, vs }` strings, or null when the text names none. The advice writes the call only when the
 * finding carries both hashes, so a finding without them gets no link.
 */
export function planCompareCall(text) {
  const m = /compare_pg_plans\(query_id: (-?\d+), plan_hash_a: ([0-9a-f]+), plan_hash_b: ([0-9a-f]+)\)/.exec(String(text || ""));
  return m ? { queryid: m[1], plan: m[2], vs: m[3] } : null;
}

/** The queryid inside a finding's root fact key, `PG_BAD_ACTOR_<queryid>`, or null for any other key. */
export function badActorQueryId(rootKey) {
  const m = /^PG_BAD_ACTOR_(-?\d+)$/.exec(String(rootKey || "").trim());
  return m ? m[1] : null;
}
