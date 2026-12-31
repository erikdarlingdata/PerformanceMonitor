/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Availability Groups page (#991) — the AG topology from GET /api/ag. One card per (reporting server, AG): the
 * replicas as chips, then the per-database secondary state as a grid. The API is PRE-BANDED — every severity is
 * computed server-side by DarlingAgReader; this page only maps a severity NAME to a CSS class and never
 * re-derives a threshold (R1).
 *
 * An AG whose replicas are all monitored yields one card PER monitored replica, each naming the server whose view
 * it is — deliberately not merged, because several DMV columns are populated only for the local replica. The card
 * subtitle says whose perspective it is so the duplication reads as intent, not a bug.
 *
 * Every value is untrusted (AG names, replica names, database names, suspend reasons all come from a monitored
 * server) and reaches the DOM through el()/textContent (R4 — never innerHTML).
 */

import { holdsPage, showPage, showRefreshError } from "../refresh-in-place.js";
import {
  el,
  mount,
  apiGet,
  apiGetFleet,
  loadingStrip,
  errorStrip,
  emptyStrip,
  noticeStrip,
  localTime,
  serverClockTime,
  relTime,
  fmtInt,
  fmtText,
  bandClass,
  sevClass,
  rollupTextId,
} from "../util.js";
import { VIZ } from "../panels.js";
import { displayNameFor, sharedNames } from "../server-order.js";

/* The empty state is the NORMAL case for most fleets — Always On is opt-in, and the collectors write no rows for
   an instance that hosts no AGs (and never run against Azure SQL Database). Say so plainly rather than implying
   something failed. */
const NO_AGS_MESSAGE =
  "No Availability Groups observed on any monitored server.";

/* A short non-color severity cue so severity is never conveyed by color alone (M2, as on the fleet cards). */
const SEV_BADGE = { Critical: "CRIT", Warning: "WARN" };

const DATABASE_COLUMNS = [
  { key: "database_name", label: "Database", name: true },
  { key: "replica_server_name", label: "Replica" },
  { key: "synchronization_state", label: "Sync state", sevKey: "synchronization_state_severity" },
  /* Units go in the header: the DMV reports queues in KB and rates in KB/s, and a bare "6,000" in a cell is
     unreadable without them. The drain estimates are minutes. */
  { key: "log_send_queue_kb", label: "Send queue (KB)", format: "int", align: "right" },
  { key: "redo_queue_kb", label: "Redo queue (KB)", format: "int", align: "right" },
  { key: "log_send_rate_kb_sec", label: "Send rate (KB/s)", format: "int", align: "right" },
  { key: "redo_rate_kb_sec", label: "Redo rate (KB/s)", format: "int", align: "right" },
  /* The two custom-render columns are left unaligned on purpose (they draw text such as "n/a" and a reason, not a bare number), so they
     set no align:"right". Since #6353 cell() would right-align a render column that asked for it, header and cell alike. */
  { key: "secondary_lag_seconds", label: "Lag", render: lagCell },
  { key: "est_send_drain_minutes", label: "Est drain (min)", format: "num1", align: "right" },
  { key: "est_redo_completion_minutes", label: "Est redo (min)", format: "num1", align: "right" },
  { key: "suspend_reason", label: "Data movement", render: suspendCell },
];

export async function renderAg(main, opts) {
  const ourHash = location.hash;
  /* #6933: the poll reads again with the page still on screen and swaps the new one in when the reads return. */
  if (!holdsPage(main, "ag", opts && opts.poll === true)) mount(main, [pageHead(null), loadingStrip("Loading availability groups…")]);

  /* #6157: a card names the reporting server by its display name, as the fleet page and the sidebar do. The fleet read is the
     source of that name; if it fails the cards fall back to the connection key rather than blocking the page. */
  const [res, fleet] = await Promise.all([apiGet("/api/ag"), apiGetFleet()]);
  /* A poll that lands after the reader went to another page must not draw the groups over it. */
  if (location.hash !== ourHash) return;
  /* #7959: a 401 from either read (an expired session, or a front door answering a sign-in page) has put the shell's sign-in strip in
     main by the time the reads return. Nothing is drawn over it: the "no groups" line would read as a healthy absence under a
     "Signed out" status bar. An aborted read is a route change, handled the same way. */
  if (res.kind === "aborted" || res.kind === "auth" || fleet.kind === "aborted" || fleet.kind === "auth") return;
  const fleetCards = fleet.kind === "data" && fleet.data && Array.isArray(fleet.data.cards) ? fleet.data.cards : [];
  if (res.kind === "error") {
    if (!showRefreshError(main, "ag", res.message)) mount(main, [pageHead(null), errorStrip(res.message)]);
    return;
  }

  const d = res.data;
  const groups = (d && d.availability_groups) || [];
  const nameOf = sharedNames(fleetCards);
  const dagRows = dagLinkRows(d, fleetCards, nameOf);
  if (!groups.length && !dagRows.length) {
    showPage(main, "ag", [pageHead(d), emptyStrip(NO_AGS_MESSAGE)]);
    return;
  }

  showPage(main, "ag", [
    pageHead(d),
    truncationNote(d),
    groups.length ? rollup(d) : null,
    ...groups.map((g) => agCard(g, fleetCards, groups, nameOf)),
    distributedSection(dagRows, d),
  ]);
}

/* #12342: the distributed availability groups, one row per link and reporting server. A distributed AG joins two whole groups, so the
   row names the group this server hosts, the group on the other side, and the link's connected state and synchronization health (the
   API's pre-banded link fields; nothing is re-derived here). The worst lag and the last commit are over every database of the link. */
const DAG_COLUMNS = [
  { key: "dag_name", label: "Distributed AG", name: true },
  { key: "local_group", label: "Local group" },
  { key: "remote_group", label: "Remote group" },
  { key: "connected", label: "Connected", sevKey: "connected_severity" },
  { key: "sync_health", label: "Sync health", sevKey: "sync_health_severity" },
  { key: "worst_lag", label: "Worst database lag", render: dagLagCell },
  { key: "last_commit", label: "Last commit", render: dagCommitCell },
  { key: "reported_by", label: "Reported by" },
];

/* The table rows for the API's distributed_ags, or [] when there are none. */
export function dagLinkRows(d, fleetCards, nameOf) {
  const shownName = nameOf || sharedNames(fleetCards);
  const dags = (d && Array.isArray(d.distributed_ags) && d.distributed_ags) || [];
  return dags.map((v) => ({
    dag_name: v.dag_name,
    local_group: v.local_group,
    remote_group: v.remote_group || "",
    connected: v.link_connected_state,
    connected_severity: v.link_connected_state_severity,
    link_down: v.link_connected_state_severity === "Critical",
    sync_health: v.link_synchronization_health,
    sync_health_severity: v.link_synchronization_health_severity,
    worst_lag: v.worst_secondary_lag_seconds,
    database_count: v.database_count,
    last_commit: v.latest_commit_time,
    reported_by: shownName(v.server_name, displayNameFor(fleetCards, v.server_name)),
    severity: v.severity,
    is_stale: v.is_stale,
  }));
}

/* The section under the group cards, null (mount skips it) when no server in scope has a distributed AG. */
export function distributedSection(rows, d) {
  if (!rows || !rows.length) return null;
  const cut = d && d.distributed_ags_truncated === true
    ? el("div", { class: "meta", text: "Some distributed availability groups are not shown (" + fmtInt(d.distributed_ags_total) + " in scope)." })
    : null;
  return el("div", { class: "ag-distributed" }, [
    el("h3", { text: "Distributed availability groups" }),
    cut,
    VIZ.table({ rows }, { rowsKey: "rows", columns: DAG_COLUMNS }),
  ]);
}

function dagLagCell(r) {
  /* A lag of 0 on a disconnected link is an idle link's staleness, not a link that has caught up (#12342). */
  return r.worst_lag == null ? el("span", { class: "muted", text: "—" }) : el("span", { text: fmtInt(r.worst_lag) + " s" + (r.worst_lag === 0 && r.link_down ? " (link down)" : "") });
}

/* last_commit_time is the monitored server's own clock, so it is shown as written (serverClockTime), not moved into the browser's zone. */
function dagCommitCell(r) {
  return r.last_commit == null ? el("span", { class: "muted", text: "—" }) : el("span", { text: serverClockTime(r.last_commit) });
}

/* #5042: the tiles count every view in scope, so when a response says it was cut (a limit or a byte cap) the page
   must say so too, or the tiles and the cards disagree silently. /api/ag applies no byte cap today; this guards a
   future limit. Returns null (mount skips it) when nothing was cut. */
function truncationNote(d) {
  if (!d || d.groups_truncated !== true) return null;
  return noticeStrip(d.groups_truncated_note || "Some availability group views are not shown.");
}

function pageHead(d) {
  return el("div", { class: "page-head" }, [
    el("h2", { text: "Availability Groups" }),
    el("div", { class: "spacer" }),
    d ? el("div", { class: "meta", text: "Updated " + localTime(d.generated_at) }) : null,
  ]);
}

/* The counts are deliberately three separate numbers: cards and distinct AGs differ exactly when an AG has more
   than one monitored replica, and that difference is the thing a reader needs to understand before wondering why
   the same AG name appears twice. */
function rollup(d) {
  /* #3045: every tile's number is programmatically tied to the text that says what it counts — the wiring
     #3038 put on the fleet rollup, from the shared helper, because the defect was identical and the two
     pages have no code path in common to fix it once. The label carries a stable id and the number describes
     itself with it, so the figure and its meaning travel together for a consumer that reaches the number's
     node on its own rather than browsing the tile top to bottom. Reading order alone leaves that
     relationship inferable but not determinable. Wired here in the helper and at no call site, so a fourth
     tile cannot be added half-wired.

     The label rides in aria-describedby rather than aria-label / aria-labelledby because .num is a plain
     div: ARIA prohibits NAMING role=generic, so a name set there is invalid and may be dropped on the floor,
     while a description is a supported property on it. Description is the carrier that works without
     inventing a widget role for a static figure.

     No sub-line and no title here, unlike the fleet tile: that rollup qualifies one of its numbers with a
     coverage line and carries a long coverage note. These three counts qualify nothing and hover over
     nothing, so there is no second text row for an id to point at. */
  const usedIds = new Set();
  const tile = (num, lbl, cls) => {
    const lblId = rollupTextId(lbl, "lbl", usedIds);
    return el("div", { class: "tile " + (cls || "") }, [
      el("div", { class: "num", text: fmtInt(num), "aria-describedby": lblId }),
      el("div", { class: "lbl", id: lblId, text: countLabel(num, lbl) }),
    ]);
  };

  /* Release walk: two reporting servers that see the same group made "1 Groups" over two cards, with nothing saying what a
     card is. The note names it whenever there are more cards than groups. */
  const moreCardsThanGroups = d.availability_group_count > d.distinct_ag_count;
  return el("div", { class: "rollup" }, [
    el("div", { class: "rollup-group" }, [
      tile(d.distinct_ag_count, "Groups"),
      tile(d.reporting_server_count, "Reporting servers"),
      tile(d.availability_group_count, "Views"),
    ]),
    moreCardsThanGroups
      ? el("div", {
          class: "meta",
          text: "Each card below is one reporting server's view of a group.",
        })
      : null,
  ]);
}

/* A tile's label in the number's own grammar: "1 Group", "2 Groups". Only the display text; the id derives from the plural. */
export function countLabel(num, plural) {
  return num === 1 ? plural.replace(/s$/, "") : plural;
}

/* #7562: the primary named in a card's header. A card from a secondary's view gets the monitored server's display name, and a card from the primary's view
   gets the engine's replica name, so one group printed the name in two cases. A name that matches a primary replica row of the same group in any
   view, ignoring case, is written the way that row spells it. */
export function primaryText(g, groups) {
  if (!g.primary_replica) return g.primary_replica;
  const key = String(g.primary_replica).toLowerCase();
  const same = (o) => (g.group_id && o.group_id ? g.group_id === o.group_id : g.ag_name === o.ag_name);
  for (const o of groups || []) {
    if (!same(o)) continue;
    const row = (o.replicas || []).find((r) => r.is_primary && r.replica_server_name && String(r.replica_server_name).toLowerCase() === key);
    if (row) return row.replica_server_name;
  }
  return g.primary_replica;
}

function agCard(g, fleetCards, groups, nameOf) {
  const cls = bandClass(g.severity);

  return el("div", { class: "card ag-card " + cls }, [
    el("div", { class: "head" }, [
      el("span", { class: "dot " + cls }),
      el("span", { class: "title", text: fmtText(g.ag_name) }),
      el("span", { class: "badge " + cls, text: g.severity_label || g.severity }),
      el("div", { class: "spacer" }),
      g.primary_replica
        ? el("span", { class: "ag-primary-note", text: "Primary: " + primaryText(g, groups) })
        : el("span", { class: "ag-primary-note muted", text: primaryNote(g) }),
    ]),
    el("div", { class: "status-line", text: viewSubtitle(g, fleetCards, nameOf) }),
    el("div", { class: "ag-replicas" }, (g.replicas || []).map(replicaChip)),
    databaseGrid(g),
  ]);
}

/* #6159: the line where the primary would be named. A card from a secondary's own view may not list the primary; that is said plainly and is
   not a finding, where a group with no primary at all stays "No primary reported". */
export function primaryNote(g) {
  return g && g.primary_not_visible ? "Primary not visible from this secondary" : "No primary reported";
}

/* Whose view this is, and how fresh. The two collector sweeps land independently, so the database grain gets its
   own "as of" whenever it differs from the replica grain. */
export function viewSubtitle(g, fleetCards, nameOf) {
  const shownName = nameOf || sharedNames(fleetCards);
  /* #5489: a group past the fleet's offline mark is a memory of the last snapshot, not a current status — say
     so ahead of the "as reported by" line, which keeps the time the snapshot was taken. */
  let text =
    (g.is_stale ? "Stale: no current data. " : "") +
    "As reported by " + shownName(g.server_name, displayNameFor(fleetCards, g.server_name)) + ", " + (g.is_stale ? "last collected " : "collected ") + relTime(g.collection_time);
  if (g.database_collection_time && g.database_collection_time !== g.collection_time) {
    text += ", databases " + relTime(g.database_collection_time);
  }
  return text;
}

/* One chip per replica. The chip's border carries the replica's server-computed worst severity; the PRIMARY
   replica additionally gets the accent treatment so the current primary is findable at a glance. */
function replicaChip(r) {
  const badge = SEV_BADGE[r.severity];
  const role = r.role || "UNKNOWN ROLE";

  /* The states worth reading at chip size: where the replica stands and whether it is reachable. A column the DMV
     leaves null (it reports operational state and recovery health for the LOCAL replica only) is simply omitted
     rather than rendered as an em dash the reader has to interpret.

     recovery_health only ever reads ONLINE or ONLINE_IN_PROGRESS, so a healthy one would just repeat the bare
     "ONLINE" that operational_state already contributes. It joins the line only when the server-computed band says
     it is noteworthy, and carries a prefix so it cannot be mistaken for the operational state. */
  const states = [r.synchronization_health, r.connected_state, r.operational_state].filter(Boolean);
  if (r.recovery_health && r.recovery_health_severity !== "Healthy") {
    states.push("recovery " + r.recovery_health);
  }
  const modes = [r.availability_mode, r.failover_mode].filter(Boolean);

  return el("div", { class: "metric-chip ag-replica " + sevClass(r.severity) + (r.is_primary ? " is-primary" : "") }, [
    el("div", { class: "label" }, [
      el("span", { text: role }),
      /* "local" marks the replica that IS the reporting server — the label that makes the per-perspective model
         legible, separating what a server knows about ITSELF from what it believes about a remote node. Shown
         only when explicitly true: null means unknown (rows predating the column), never "remote". */
      r.is_local === true ? el("span", { class: "ag-local", text: "local" }) : null,
      badge ? el("span", { class: "sev-badge", text: badge }) : null,
    ]),
    el("div", { class: "value", text: fmtText(r.replica_server_name), title: r.endpoint_url || null }),
    states.length ? el("div", { class: "detail", text: states.join(", ") }) : null,
    modes.length ? el("div", { class: "detail", text: modes.join(", ") }) : null,
  ]);
}

function databaseGrid(g) {
  const rows = g.databases || [];
  if (!rows.length) {
    return el("div", { class: "ag-databases" }, [
      emptyStrip("No database-level state collected for this group yet."),
    ]);
  }

  return el("div", { class: "ag-databases" }, [
    VIZ.table({ rows }, { rowsKey: "rows", columns: DATABASE_COLUMNS }),
  ]);
}

/* Lag needs its suspension context inline: the DMV reports secondary_lag_seconds as 0 — not null — while data
   movement is suspended, so a suspended replica reads as perfectly caught up on the number alone. */
function lagCell(d) {
  if (d.secondary_lag_seconds == null) return el("span", { class: "muted", text: "—" });
  const text = fmtInt(d.secondary_lag_seconds) + " s";
  return d.is_suspended
    ? el("span", { class: sevClass("Critical"), text: text + " (suspended)" })
    : el("span", { text: text });
}

function suspendCell(d) {
  if (!d.is_suspended) {
    return el("span", { class: "muted", text: d.is_suspended === false ? "Moving" : "—" });
  }
  return el("span", { class: sevClass("Critical"), text: "Suspended" + (d.suspend_reason ? ": " + d.suspend_reason : "") });
}
