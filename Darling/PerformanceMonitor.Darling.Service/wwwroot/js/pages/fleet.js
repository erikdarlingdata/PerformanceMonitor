/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Fleet Overview page (#1562) — the NOC roll-up from GET /api/fleet. The API is PRE-BANDED: every band, status,
 * and the worst-first ranking are computed server-side by ServerHealthClassifier. This page ONLY renders them;
 * it never re-derives a threshold (R1). The amber "Awaiting first collection" status is rendered exactly as the
 * API reports it (band = Warning, status text verbatim) — never the red offline treatment.
 */

import { peekSession } from "../views-api.js";
import { holdsPage, keepScroll, noteRefreshError, replaceNodes, showPage, showRefreshError } from "../refresh-in-place.js";
import { el, groupDigits, mount, readTool, apiGetFleet, loadingStrip, errorStrip, emptyStrip, localTime, localClock, relTime, fmtInt, fmtNum, fmtPerHour, fmtPct, fmtMb, fmtMs, windowPhrase, bandClass, rollupTextId, tagPill, frontDoor, currentStore } from "../util.js";
import { frontDoorStores, healthBandClass, healthLabel, currentFirst, currentMark } from "../store-picker.js";
import { VIZ, navigateServer, navigateServerPanel } from "../panels.js";
import { favoritesFirst, onChange as onLocalChange } from "../viewer-local.js";
import { distinctLabels } from "../server-order.js";
import { buildTagGroups, cardMatches, tagAncestorNames } from "../fleet-groups.js";
import { favoriteStar, alertBadge } from "../viewer-local-ui.js";
import * as api from "../alerts-api.js";
import { plainText } from "../plain-text.js";
import { createRule, deleteRule, isUpcoming } from "./mute-rules.js";

const BAND_RANK = { Offline: 0, Critical: 1, Warning: 2, Healthy: 3 };

/** Client-side card orderings (M8). Severity is the default; CPU sorts busiest-first (grids default DESC). */
export const SORTS = {
  /* #7561: inside one band, a server with a tile no band reads (has_advisory_tile, set by the service) sorts above one without. */
  severity: (a, b) => (BAND_RANK[a.band] ?? 9) - (BAND_RANK[b.band] ?? 9) || (b.has_advisory_tile ? 1 : 0) - (a.has_advisory_tile ? 1 : 0) || a.display_name.localeCompare(b.display_name),
  name: (a, b) => a.display_name.localeCompare(b.display_name),
  cpu: (a, b) =>
    (b.total_cpu_percent ?? b.cpu_percent ?? -1) - (a.total_cpu_percent ?? a.cpu_percent ?? -1) ||
    a.display_name.localeCompare(b.display_name),
};

/* The sort choice AND the search term persist across the 60s refresh (a full re-render): the header controls
   re-read them, and the grid re-filters + re-sorts in place without a refetch when either changes. */
let fleetSort = "severity";
let fleetFilter = "";
let lastCards = [];
let lastLabels = new Map();
let gridNode = null;

/* #2437 (the web twin of #2424): the needs-attention filter over the card grid — the destination the
   "+N more need attention" line finally has. Deliberately NOT persisted the way the sort and the grouped
   view are: a sort is a preference, this is a triage action tied to a moment, and a fleet page that opens
   with 52 of 57 servers already hidden is a support ticket even with the toggle in plain sight.
   attentionToggle is the header checkbox, held so the "+N more" line can turn it ON rather than filtering
   behind its back — a grid that silently shrank is the worse version of this defect. */
let attentionOnly = false;
let attentionToggle = null;

/* Grouped (tree) view — the web twin of the desktop FleetView: opt-in, and both the toggle and the collapsed
   groups persist client-side (localStorage, guarded so a locked-down browser still renders flat). lastTags is
   the full tag forest /api/fleet returns, so an organisational parent tag with no directly-tagged servers still
   nests its children correctly, exactly as FleetView does. */
let fleetGrouped = readStored("darling.fleet.grouped") === "1";
let lastTags = [];
/* A favourite or acknowledgement made anywhere repaints the grid in place (no refetch). */
onLocalChange(() => redrawCards());
const collapsedGroups = new Set(readStoredJson("darling.fleet.collapsed", []));
const GROUP_INDENT = 16; // px per tree depth

function readStored(key) { try { return localStorage.getItem(key); } catch { return null; } }
function readStoredJson(key, dflt) { try { return JSON.parse(localStorage.getItem(key) || "null") ?? dflt; } catch { return dflt; } }
function writeStored(key, value) { try { localStorage.setItem(key, value); } catch { /* private mode / disabled — view stays session-only */ } }

/* The needs-attention predicate (#2437). It reads the card's PRE-BANDED `band` — the same field
   BuildRollup counted `additional_problem_count` from (`cards.Where(c => c.Band != FleetHealthBand.Healthy)`)
   and the same one the Warning / Critical / Offline roll-up tiles are summed from. That is the whole point: a
   client-side approximation of "needs attention" would eventually disagree with the number that sent the
   reader here, which is this defect wearing a new hat. R1 still holds — no threshold is re-derived here, a
   server-computed band is read. */
export function cardNeedsAttention(c) {
  /* #7561: a Healthy band with a tile no band reads (a warning identity column, an Agent alert gap, an overdue backup) is still listed. */
  return c.band !== "Healthy" || c.has_advisory_tile === true;
}

/* #7561: how many servers the overview's problem list holds: the rows it lists plus the ones past its cap. The "All N servers healthy" line shows only when
   this is 0. It is the server's own problem list (band not Healthy, or a tile no band reads), not the band counts alone, which leave out a Healthy-banded
   server with a warning tile. */
export function problemServerCount(d) {
  return ((d && d.worst_servers) || []).length + ((d && d.additional_problem_count) || 0);
}

/* #8095: a Healthy-banded card the problem list holds for a tile no band reads (#7561). The roll-up's band tiles leave such a server under
   Healthy, so every count that includes it says how many of its servers are of this kind: "1 Critical" above "3 need attention" is then
   reconcilable on one screen. The predicate and the bands are the service's and are not changed here. */
export function isHealthyWithAdvisory(c) {
  return c.band === "Healthy" && c.has_advisory_tile === true;
}

function advisorySplit(n) {
  return n > 0 ? " (" + n + " healthy with " + (n === 1 ? "an advisory" : "advisories") + ")" : "";
}

/* How many of the cards the attention filter left are Healthy with an advisory. Set by redrawCards from the filtered list it draws, read by
   attentionNotice beside the count, so the notice's sentence and the grid come from the same list. */
let shownHealthyWithAdvisories = 0;

/** The name to show for each server of one fleet answer, by server_id: the display name, with the address when another card has the same name.
    It is built from every card of the answer, so a filter that hides the namesake does not change the label. */
function cardLabels(cards) {
  return new Map(distinctLabels(cards.map((card) => ({ id: card.server_id, label: card.display_name, address: card.server_name }))).map((o) => [o.id, o.label]));
}

/** The "Needs attention" list. A row opens its server by server_name, in `store` when the front door gives one. A store whose rows carry no
    server_name has it on the row's card. */
function attentionList(d, labels, store) {
  const cardById = new Map((d.cards || []).map((c) => [c.server_id, c]));
  const rows = (d.worst_servers || []).map((r) => ({
    ...r,
    label: labels.get(r.server_id) ?? r.display_name,
    opens: r.server_name || cardById.get(r.server_id)?.server_name || r.display_name,
  }));
  return VIZ.bandlist({ rows }, {
    rowsKey: "rows",
    primaryKey: "label",
    bandKey: "band",
    bandLabelKey: "band_label",
    advisoryKey: "advisory_tiles",
    reasonKey: "reason",
    navKey: "opens",
    navStore: store,
  });
}

/** The overflow line under the problem list: the servers past the list's cap, and how many of those are Healthy with an advisory. A card the
    list already names is in the rows, not past them, so it is not counted again. */
export function moreNeedAttentionText(d) {
  const listed = new Set(((d && d.worst_servers) || []).map((r) => r.server_id));
  const advisory = ((d && d.cards) || []).filter((c) => isHealthyWithAdvisory(c) && !listed.has(c.server_id)).length;
  return "+ " + d.additional_problem_count + " more need attention" + advisorySplit(advisory);
}

/* What the filter did, shown beside the cards it left. Word-for-word the desktop viewer's
   FleetRollup.AttentionFilterCountText (#2424), because the point of doing all three surfaces at once is
   that a reader moving between them meets one vocabulary rather than three. The all-clear arms matter as
   much as the count: a filtered grid holding nothing is otherwise an empty page with no explanation, and an
   empty FLEET must not be told that zero of its servers are healthy.

   The `narrowed` arms are the one place this surface needs words the viewer does not have, and review found
   out why: the viewer's Overview has no search box, so "the 1 server monitored is healthy" is simply true
   there. Here the denominator is what the SEARCH left, so on a 57-server fleet narrowed to one match that
   sentence claims the fleet holds one server, while 56 others exist and were never looked at. The all-clear
   has to name the population it is clearing. */
function attentionCountText(shown, total, narrowed) {
  if (shown > 0) return "showing " + shown + " of " + total;
  if (total <= 0) return "no servers to filter";
  if (narrowed) return total === 1 ? "the 1 matching server is healthy" : "all " + total + " matching servers are healthy";
  if (total === 1) return "the 1 server monitored is healthy";
  return "all " + total + " servers are healthy";
}

/* The server's tags as read-only coloured pills (#2020). Colour is the stored #RRGGBB or, when unset, a
   neutral pill (matching the desktop apps — no palette is resolved here). The hex is format-checked before it
   reaches the style attribute, so only a well-formed colour from the store is ever applied. Nothing renders
   for a server with no tags. */
function tagPills(c) {
  const tags = c.tags || [];
  if (!tags.length) return null;
  return el(
    "div",
    { class: "tag-pills" },
    tags.map((t) => tagPill(t.name, t.colour))
  );
}

/* ─────────────── Silence This Server / Unsilence (#4843) ───────────────
   The web twin of the desktop sidebar's whole-server silence: one click writes the rule the desktop's
   BuildServerSilenceRule builds (keyed on the store server id, no pattern fields, no expiry, the reason below),
   through the existing POST /api/mute-rules; Unsilence reads get_mute_rules and DELETEs exactly the rules that
   every whole-server rule keyed on the server's id (the desktop's IsWholeServerSilence, the bell's own test), so a narrower rule
   is never touched. The reason is the string the desktop stamps (ViewerDataService.ServerSilenceReason) but is not matched.

   The 60 s poll rebuilds this page, so the state lives at module scope keyed by server id: `silencePending` holds
   the servers with a write in flight (a rebuilt card shows its button disabled and a second click is ignored),
   and `silenceOverride` holds the answer the user just produced until the fleet read agrees with it, so a card
   rebuilt from a read that predates the write does not flip back. The server stays the authority for the write
   gate; the buttons exist only when /api/session reports can_edit. */
export const SILENCE_REASON = "Silenced from server list";
const SILENCE_OVERRIDE_MS = 120000;
const silencePending = new Set();
const silenceOverride = new Map();
let silenceNotice = null;
let canEditSilence = false;

/** The POST body: the desktop rule's shape, as the create route's fields. */
export function silenceBody(card) {
  return { server_id: card.server_id, server_name: card.display_name, reason: SILENCE_REASON };
}

/* True when no pattern field narrows the rule: the desktop's IsWholeServerSilence (ViewerDataService.MuteRules.cs),
   which is also what the card's bell (is_silenced) tests. The reason is NOT part of the test: a rule made over MCP,
   by hand or with an edited reason still silences the whole server, so Unsilence has to remove it too. */
function noPatterns(rule) {
  /* #7040: a rule that repeats on a schedule mutes only inside its windows, so it is not a whole-server silence. */
  return coversWholeServer(rule) && rule.recur_start_time == null;
}

/* A mute with no narrowing field, repeating or not. */
function coversWholeServer(rule) {
  /* #5654: a rule limited to one external source mutes only that source's alerts, so it is not a whole-server silence. */
  return rule.metric_name == null
    && rule.external_source == null
    && rule.database_pattern == null
    && rule.query_text_pattern == null
    && rule.wait_type_pattern == null
    && rule.job_name_pattern == null
    && rule.client_app_pattern == null
    /* #7083: a digest rule holds alerts for the daily digest and mutes none. */
    && rule.action !== "digest";
}

/** A whole-server silence keyed on this server's id. Enabled/expiry are not part of the match (as on the desktop). */
export function isWholeServerSilence(rule, serverId) {
  return !!rule && rule.server_id != null && rule.server_id === serverId && noPatterns(rule);
}

/** A legacy whole-server silence with no id that matches by display name. The desktop rewrites it for the other
   servers sharing the name before deleting it; the web does not port that step, so it is left for the Mute Rules page. */
export function isNameOnlyWholeServerSilence(rule, displayName) {
  return !!rule
    && rule.server_id == null
    && typeof rule.server_name === "string"
    && typeof displayName === "string"
    && rule.server_name.toLowerCase() === displayName.toLowerCase()
    && noPatterns(rule);
}

/* A repeating mute of the whole server whose window is open now. Unsilence leaves it (#13439). */
function isOpenRepeatingMute(rule, serverId, displayName) {
  return !!rule && rule.recur_start_time != null && rule.state === "active" && rule.in_window_now === true
    && coversWholeServer(rule)
    && (rule.server_id != null
      ? rule.server_id === serverId
      : String(rule.server_name).toLowerCase() === String(displayName).toLowerCase());
}

/** How long a write may take before the button is given back. A test shortens it. */
export const silenceTimeouts = { writeMs: 20000 };

function withTimeout(promise) {
  let timer;
  const limit = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error("the service did not answer in time; check the Mute Rules page before trying again")), silenceTimeouts.writeMs);
  });
  return Promise.race([promise, limit]).finally(() => clearTimeout(timer));
}

/** Whether the card shows as silenced: the user's own pending answer for the server wins until the fleet read agrees. */
export function effectiveSilenced(card, now) {
  const o = silenceOverride.get(card.server_id);
  if (o) {
    if (o.silenced === !!card.is_silenced || (now || Date.now()) - o.at > SILENCE_OVERRIDE_MS) silenceOverride.delete(card.server_id);
    else return o.silenced;
  }
  return !!card.is_silenced;
}

function confirmSilence(ask) {
  return !(typeof globalThis.confirm === "function") || globalThis.confirm(ask);
}

async function toggleSilence(card) {
  const id = card.server_id;
  if (silencePending.has(id)) return;
  const silenced = effectiveSilenced(card);
  const name = card.display_name;
  const ask = silenced
    ? "Unsilence '" + name + "'?\n\nAlerts for this server are delivered again once the service reloads (a few seconds)."
    : "Silence all alerts for '" + name + "'?\n\nThis mutes every alert for the server, suppressed alerts are still logged. Unsilence removes it.";
  if (!confirmSilence(ask)) return;
  silencePending.add(id);
  silenceNotice = null;
  let stillMuted = false;
  redrawCards();
  try {
    if (!silenced) {
      const res = await withTimeout(createRule(silenceBody(card)));
      if (res.kind !== "ok" && res.kind !== "exists") throw new Error(res.message);
    } else {
      const read = await withTimeout(readTool("get_mute_rules", { enabled_only: false }));
      if (read.kind === "error") throw new Error(read.message);
      const rules = (read.data && read.data.mute_rules) || [];
      /* #14632: a planned window silences nothing yet, so Unsilence keeps it, as the desktop does. */
      const own = rules.filter((r) => isWholeServerSilence(r, id) && !isUpcoming(r));
      stillMuted = rules.some((r) => isOpenRepeatingMute(r, id, name));
      const nameOnly = rules.some((r) => isNameOnlyWholeServerSilence(r, name) && !isUpcoming(r));
      for (const r of own) {
        const res = await withTimeout(deleteRule(r.id));
        if (res.kind !== "ok" && res.kind !== "notfound") throw new Error(res.message);
      }
      if (nameOnly) {
        silenceNotice = { error: false, text: "'" + name + "' is also silenced by an older rule that names the server but has no server id, and other servers may share that name. Remove it on the Mute Rules page." };
        if (own.length) silenceOverride.delete(id);
        return;
      }
    }
    silenceOverride.set(id, { silenced: !silenced, at: Date.now() });
    silenceNotice = { error: false, text: stillMuted
      ? "A repeating mute is still active for '" + name + "', so its alerts stay muted until the window ends. Change it on the Mute Rules page."
      : (silenced ? "Unsilenced '" : "Silenced '") + name + "'. The service applies it within a few seconds." };
  } catch (e) {
    silenceNotice = { error: true, text: "Could not " + (silenced ? "unsilence" : "silence") + " '" + name + "': " + (e && e.message ? e.message : String(e)) };
  } finally {
    silencePending.delete(id);
    redrawCards();
  }
}

function silenceNoticeNode() {
  return silenceNotice ? el("div", { class: "strip " + (silenceNotice.error ? "error" : "notice"), role: "status", text: silenceNotice.text }) : null;
}

/** The card's Silence / Unsilence button, or null when the session cannot edit. A click never opens the server. */
function silenceButton(c) {
  if (!canEditSilence) return null;
  const silenced = effectiveSilenced(c);
  const busy = silencePending.has(c.server_id);
  const label = silenced ? "Unsilence" : "Silence";
  const btn = el("button", {
    type: "button",
    class: "silence-btn",
    title: silenced ? "Unsilence this server" : "Silence This Server",
    "aria-label": label + " " + c.display_name,
    disabled: busy ? "disabled" : null,
    text: busy ? "…" : label,
    onClick: (e) => {
      e.stopPropagation();
      toggleSilence(c);
    },
  });
  btn.addEventListener("keydown", (e) => e.stopPropagation());
  return btn;
}

/* #12487: a store section's body height from the last visit, kept per store with the grid's column count in the page's own browser
   storage. A section still loading holds that height when the column count is the same now, so a section that answers first is not
   moved when the sections above it arrive. */
const SECTION_HEIGHTS_KEY = "darling.fleet.sectionHeights";
export const MAX_SECTION_HEIGHT_PX = 20000;
/* The .server-grid track minimum and the .grid gap in app.css (1rem at the 14px root font size). */
const GRID_MIN_PX = 380;
export const GRID_GAP_PX = 14;

/** The columns the card grid has at `body`'s width, or 0 when the body has no width to measure. */
export function gridColumns(body) {
  const w = body.clientWidth;
  return typeof w === "number" && w > 0 ? Math.max(1, Math.floor((w + GRID_GAP_PX) / (GRID_MIN_PX + GRID_GAP_PX))) : 0;
}

/** The kept height in pixels of `store`'s section at `columns`, or 0 when none is kept for that column count or the value is not a positive number. */
export function rememberedSectionHeight(store, columns) {
  if (!columns) return 0;
  const kept = readStoredJson(SECTION_HEIGHTS_KEY, null);
  const v = kept && typeof kept === "object" ? kept[store] : null;
  const h = v && typeof v === "object" && v.c === columns ? v.h : null;
  return typeof h === "number" && Number.isFinite(h) && h > 0 ? Math.min(Math.round(h), MAX_SECTION_HEIGHT_PX) : 0;
}

/** Keeps the height `body` has now, with its column count, as `store`'s section height. A body with no measurable height or width keeps nothing. */
function rememberSectionHeight(store, body) {
  const h = body.offsetHeight;
  const c = gridColumns(body);
  if (typeof h !== "number" || !(h > 0) || !c) return;
  const kept = readStoredJson(SECTION_HEIGHTS_KEY, null);
  const heights = kept && typeof kept === "object" && !Array.isArray(kept) ? kept : {};
  writeStored(SECTION_HEIGHTS_KEY, JSON.stringify({ ...heights, [store]: { h: Math.min(Math.round(h), MAX_SECTION_HEIGHT_PX), c } }));
}

/** Drops `store`'s kept height, so the next visit starts it on the strip its server count sizes (the plain strip with no count). */
function forgetSectionHeight(store) {
  const kept = readStoredJson(SECTION_HEIGHTS_KEY, null);
  if (!kept || typeof kept !== "object" || Array.isArray(kept) || kept[store] === undefined) return;
  const heights = { ...kept };
  delete heights[store];
  writeStored(SECTION_HEIGHTS_KEY, JSON.stringify(heights));
}

/* #12567: a store with no kept height holds what its server count lays out to: the roll-up, the all-healthy line, the rows its cards fill at the
   grid's column count (each as tall as a card measures in the page's own CSS) and the Updated line. The attention list, tag pills, a wrapped status
   line, the taller rows of a mixed store's PostgreSQL cards and a PostgreSQL server not yet connected (no engine yet) are not known before the answer, so they stay out. A card that draws no chip past the standard band is shorter than the probe card (#12733). The probe is gone before the next paint. */
const PROBE_FLEET = {
  total_servers: 1, healthy_count: 1, warning_count: 0, critical_count: 0, offline_count: 0, total_blocking_events: 0, total_deadlocks: 0,
  deadlock_coverage: { servers_total: 1, servers_read: 1, note: "" },
};

/* #12733: a PostgreSQL card with settings waiting for a restart. Its Collectors and Restart pending lines wrap, so the probe names as many
   settings as the service's advisory lists by name. A store with fewer waiting settles shorter than this. */
const PROBE_PG_CARD = {
  is_postgres: true, total_cpu_percent: 10, cpu_severity: "Healthy", pg_connections: 40, pg_max_connections: 100, pg_connection_percent: 40, memory_mb: 4096,
  memory_severity: "Unknown", blocking_count: 0, blocking_captures: 60, blocking_measured: true, blocking_severity: "Healthy", window_hours: 1,
  deadlock_count: 0, deadlock_measured: true, deadlock_severity: "Healthy", deadlock_rate_per_hour: 0, collector_count: 40, healthy_collector_count: 36, failed_collector_count: 0,
  not_collected_collector_count: 3, no_permission_collector_count: 1, collector_severity: "Healthy", pg_uptime_seconds: 259200, pg_pending_restart_count: 5,
  pg_pending_restart_advisory:
    "5 settings are waiting for a restart: max_connections, max_wal_senders, shared_buffers, shared_preload_libraries, wal_buffers",
};

/** The band the probe card draws for `engine`: PROBE_PG_CARD's own band on PostgreSQL, and on SQL Server the standard tiles with the one more chip a settled card usually draws. */
export function probeCardBand(engine) {
  return engine === "postgres" ? metricBands(PROBE_PG_CARD, "") : metricBandsPending(engine, false, true);
}

/** The rows `count` cards fill at `columns`, or 0 when the count is not a number of one or more (a missing, zero or garbage count). */
function cardRows(count, columns) {
  const n = typeof count === "number" && Number.isFinite(count) ? Math.floor(count) : 0;
  return n >= 1 && columns >= 1 ? Math.ceil(n / columns) : 0;
}

/** The height from the top of a section's body to its first card (the roll-up and the all-healthy line), one card's height with the usual band of
 *  `engine` ("sqlserver" or "postgres", see probeCardBand) and the height from the grid's bottom to the Updated line's bottom,
 *  measured in `body`'s own layout. Null when nothing measures. */
function measureSectionParts(body, engine) {
  const head = rollup(PROBE_FLEET);
  const healthy = el("div", { class: "all-healthy" }, [el("span", { class: "dot band-Healthy" }), "\u00a0"]);
  const card = el("div", { class: "server-card" }, [
    el("div", { class: "head" }, [el("span", { class: "dot" }), el("span", { class: "title", text: "\u00a0" })]),
    el("div", { class: "status-line", text: "\u00a0" }),
    probeCardBand(engine),
  ]);
  const grid = el("div", { class: "grid server-grid" }, [card]);
  const updated = el("div", { class: "meta fleet-store-updated", text: "\u00a0" });
  const probe = el("div", { "aria-hidden": "true" }, [head, healthy, grid, updated]);
  body.appendChild(probe);
  const top = grid.offsetTop - head.offsetTop;
  const cardHeight = card.offsetHeight;
  const tail = updated.offsetTop + updated.offsetHeight - (grid.offsetTop + grid.offsetHeight);
  body.removeChild(probe);
  return top > 0 && cardHeight > 0 && tail >= 0 ? { top, cardHeight, tail } : null;
}

/** True when the store's list names every one of its servers as PostgreSQL, the one case that holds the PostgreSQL band
 *  (probeCardBand). A store with no PostgreSQL count, a mixed store and a SQL Server store hold the standard SQL Server band. */
function onlyPostgres(st) {
  return st.postgres_count >= 1 && st.postgres_count === st.server_count;
}

/** The height a loading section of `count` servers holds at `columns`, capped like a kept height. 0 when the count or the measure gives nothing. */
function estimatedSectionHeight(count, columns, parts) {
  const rows = cardRows(count, columns);
  if (!rows || !parts) return 0;
  return Math.min(Math.round(parts.top + rows * parts.cardHeight + (rows - 1) * GRID_GAP_PX + parts.tail), MAX_SECTION_HEIGHT_PX);
}

/**
 * Front door (#6840): one section per store, each with the store's name and health and the roll-up and cards of that
 * store's own /api/fleet. The sections fill independently: a store whose read fails shows its error inside its own section
 * and the others still draw. Search, the needs-attention filter, grouping by tag and Silence are the single-store page's
 * controls over one fleet; here they are left out (a server's Silence is on its own page), and the cards sort worst first.
 */
async function renderStoreFleets(main, isPoll) {
  silenceNotice = null;
  canEditSilence = false;
  const current = currentStore();
  const listed = frontDoorStores();
  if (!listed.length) {
    mount(main, [pageHead(null), emptyStrip("The front door lists no stores.")]);
    return;
  }
  const parts = currentFirst(listed, (s) => s.name, current).map((st) => {
    const strip = loadingStrip("Loading " + st.name + "…");
    const body = el("div", { class: "fleet-store-body" }, [strip]);
    const isCurrent = st.name === current;
    const head = el("h3", { class: "section-title fleet-store-head" + (isCurrent ? " current" : ""), "aria-current": isCurrent ? "true" : null }, [
      el("span", { class: "dot " + healthBandClass(st.health) }),
      el("span", { class: "fleet-store-name", text: st.name }),
      isCurrent ? currentMark() : null,
      el("span", { class: "fleet-store-health", text: healthLabel(st.health) }),
      /* #9203: each store's own service build next to its name, so a mixed-version setup shows. Nothing when the store did not say. */
      st.service_build ? el("span", { class: "fleet-store-build muted", text: st.service_build }) : null,
      st.server_count != null ? el("span", { class: "muted", text: st.server_count + " server" + (st.server_count === 1 ? "" : "s") }) : null,
    ]);
    return { st, body, strip, section: el("section", { class: "fleet-store", dataset: { store: st.name } }, [head, body]) };
  });
  /* #6933: a poll over the same stores in the same order keeps each section's body on screen and swaps it when that store's read
     returns. A store whose read fails keeps what it showed, with the error above it. */
  const shown = Array.from(main.children).filter((n) => n.dataset && n.dataset.store);
  const inPlace = holdsPage(main, "fleet-stores", isPoll) && shown.length === parts.length && parts.every((x, i) => shown[i].dataset.store === x.st.name);
  if (inPlace) {
    parts.forEach((x, i) => {
      replaceNodes(shown[i], [shown[i].firstChild], [x.section.firstChild]);
      x.body = shown[i].children[1];
    });
  } else {
    showPage(main, "fleet-stores", [pageHead(null), ...parts.map((x) => x.section)]);
    /* #12487: the column count needs the bodies in the page. */
    const columns = gridColumns(parts[0].body);
    const measured = {};
    parts.forEach((x) => {
      const kept = rememberedSectionHeight(x.st.name, columns);
      if (kept) {
        x.body.style.minHeight = kept + "px";
        return;
      }
      if (!cardRows(x.st.server_count, columns)) return;
      /* The count is the store's whole list: a front door refuses a scoped reader, so every seat's cards fill it. */
      const engine = onlyPostgres(x.st) ? "postgres" : "sqlserver";
      if (!(engine in measured)) measured[engine] = measureSectionParts(parts[0].body, engine);
      const h = estimatedSectionHeight(x.st.server_count, columns, measured[engine]);
      if (h) x.strip.style.minHeight = h + "px";
    });
  }

  await Promise.all(
    parts.map(async (x) => {
      try {
        const res = await apiGetFleet(x.st.name);
        if (res.kind !== "data") {
          showStoreFailure(x.st.name, x.body, inPlace, res.message || "This store's fleet could not be read.");
          return;
        }
        keepScroll(() => {
          x.body.style.minHeight = "";
          mount(x.body, storeFleetBody(res.data, x.st.name, x.st.name === current));
        });
        rememberSectionHeight(x.st.name, x.body);
      } catch (e) {
        showStoreFailure(x.st.name, x.body, inPlace, "This store's fleet could not be drawn: " + (e && e.message ? e.message : String(e)));
      }
    })
  );
}

/** A store section whose read failed: its error replaces the loading line, or sits above the section's old content on a poll.
 *  Off a poll the kept height is dropped, as the error strip is not the height the store's section has once it answers. */
function showStoreFailure(store, body, inPlace, message) {
  body.style.minHeight = "";
  if (inPlace) {
    noteRefreshError(body, message);
  } else {
    forgetSectionHeight(store);
    mount(body, [errorStrip(message)]);
  }
}

function storeFleetBody(d, store, own) {
  if (!d.total_servers) return [emptyStrip(peekSession()?.scoped ? "No servers are in this token's scope." : "No servers are enabled in this store yet.")];
  const cards = (d.cards || []).slice().sort(SORTS.severity);
  const labels = cardLabels(cards);
  /* #8095: the single-store page's reading aids, inside the section: the problem list, its overflow line and the updated stamp. The controls
     (Search, the attention filter, grouping, Silence) stay out, as renderStoreFleets says. The overflow line is a count alone here, because
     there is no filter for it to switch on, and a row of the list opens its server in this section's store. */
  return [
    rollup(d),
    ...storeAttentionNodes(d, labels, store),
    el("div", { class: "grid server-grid" }, cards.map((c) => serverCard(c, labels, store, own))),
    el("div", { class: "meta fleet-store-updated", text: "Updated " + localTime(d.generated_at) }),
  ];
}

/** A store section's all-healthy line, or its "Needs attention" list with the overflow count (#2437, #7561), the single-store page's shape
    without the page's filter: the overflow line is a count alone here, and a row opens its server in `store`. */
function storeAttentionNodes(d, labels, store) {
  if (problemServerCount(d) === 0) {
    return [
      el("div", { class: "all-healthy" }, [
        el("span", { class: "dot band-Healthy" }),
        "All " + d.total_servers + " server" + (d.total_servers === 1 ? "" : "s") + " healthy.",
      ]),
    ];
  }
  const nodes = [
    el("h3", { class: "section-title", text: "Needs attention" }),
    attentionList(d, labels, store),
  ];
  if ((d.additional_problem_count || 0) > 0) nodes.push(el("div", { class: "attention-more muted", text: moreNeedAttentionText(d) }));
  return nodes;
}

export async function renderFleet(main, opts) {
  /* #6933: the poll reads again with the page still on screen and swaps the new one in when the read returns. */
  const isPoll = !!(opts && opts.poll === true);
  if (frontDoor()) {
    await renderStoreFleets(main, isPoll);
    return;
  }
  silenceNotice = null; /* a notice lasts until the next rebuild (the 60 s poll) */
  const ourHash = location.hash;
  canEditSilence = !!(await api.getSession()).can_edit;
  /* A poll that lands after the reader went to another page must not draw the fleet over it. */
  if (location.hash !== ourHash) return;
  if (!holdsPage(main, "fleet", isPoll)) mount(main, [pageHead(null), loadingStrip("Loading fleet…")]);

  const res = await apiGetFleet();
  if (location.hash !== ourHash) return;
  if (res.kind === "error") {
    if (!showRefreshError(main, "fleet", res.message)) mount(main, [pageHead(null), errorStrip(res.message)]);
    return;
  }

  const d = res.data;
  const nodes = [pageHead(d), rollup(d)];
  lastLabels = cardLabels(d.cards || []);

  if (!d.total_servers) {
    nodes.push(
      emptyStrip(peekSession()?.scoped
        ? "No servers are in this token's scope."
        : "No servers are enabled yet. Add one in the desktop Viewer (Add Server) or with --add-server, and cards appear here as collection begins.")
    );
    showPage(main, "fleet", nodes);
    return;
  }

  if (problemServerCount(d) === 0) {
    nodes.push(
      el("div", { class: "all-healthy" }, [
        el("span", { class: "dot band-Healthy" }),
        "All " + d.total_servers + " server" + (d.total_servers === 1 ? "" : "s") + " healthy.",
      ])
    );
  } else {
    nodes.push(el("h3", { class: "section-title", text: "Needs attention" }));
    nodes.push(attentionList(d, lastLabels));
    if (d.additional_problem_count > 0) {
      /* #2437: the overflow line is the way TO the overflow, not a report that it exists. It was an inert
         muted div: on a 57-server fleet it read "+52 more need attention" and the reporter's question was
         literally "where do I find these warnings?". Activating it turns the needs-attention filter on, so
         the answer is the card grid below, with every metric chip those servers have. onActivate rather than
         onClick because a line that navigates has to be reachable from the keyboard too — it installs
         role=button, tabindex and Enter/Space alongside the click. */
      nodes.push(
        el("div", {
          class: "attention-link",
          text: moreNeedAttentionText(d),
          title: "Show only the servers that need attention",
          onActivate: () => setAttentionOnly(true),
        })
      );
    }
  }

  nodes.push(el("h3", { class: "section-title", style: "margin-top:1.25rem", text: "Servers" }));
  lastCards = d.cards || [];
  lastTags = d.tags || [];
  gridNode = el("div", { class: "fleet-cards" });
  redrawCards();
  nodes.push(gridNode);

  showPage(main, "fleet", nodes);
}

/** Filter the cached cards by the search term AND the needs-attention toggle, sort by the current choice, and
    (re)fill the grid — no refetch. */
function redrawCards() {
  if (!gridNode) return;
  /* The two filters compose, and the search's result is the denominator the notice reports against. With a
     term typed, "showing 4 of 57" invites reading 4 as the fleet's problem count, which it is not — the other
     53 were not judged healthy, they were never looked at. The label has to mean what the grid holds. */
  const ancestors = tagAncestorNames(lastTags);
  const searched = lastCards.filter((c) => cardMatches(c, fleetFilter, ancestors, lastLabels.get(c.server_id)));
  const matched = (attentionOnly ? searched.filter(cardNeedsAttention) : searched)
    .slice()
    .sort(favoritesFirst(SORTS[fleetSort] || SORTS.severity));

  /* The active state rides with the CARDS, not only with the toggle that set it. The desktop viewer can put
     its count beside the toggle and stop there because its roll-up header is docked and never scrolls; this
     page head scrolls away, so a reader who has scrolled down to the grid would see a short fleet and nothing
     saying why. A filtered grid that looks unfiltered is a worse defect than the dead end it replaced, so the
     notice sits on the grid and carries its own way out. */
  shownHealthyWithAdvisories = matched.filter(isHealthyWithAdvisory).length;
  const notice = attentionOnly ? attentionNotice(matched.length, searched.length) : null;

  if (fleetGrouped && lastTags.length) {
    mount(gridNode, [silenceNoticeNode(), notice, renderGrouped(matched)]);
    return;
  }

  mount(gridNode, [
    silenceNoticeNode(),
    notice,
    matched.length
      ? el("div", { class: "grid server-grid" }, matched.map((c) => serverCard(c, lastLabels)))
      /* The notice already explains an empty grid whenever it is showing, in more precise words than this
         line can manage — so this is the case it does NOT cover: no attention filter, and the search term is
         the only thing that could have emptied the grid. Two boxes saying the same thing in different words
         is the one-sentence-per-state goal losing to itself, and the desktop viewer shows only its count. */
      : notice ? null : el("div", { class: "muted", style: "padding:0.5rem", text: noMatchText() }),
  ]);
}

/** Why the grid is short, and how to make it whole again — rendered only while the filter is on.

    The colour follows the SENTENCE, not the filter. Painting an all-clear amber would be a colour
    contradicting its own text (the #2429 review finding), and there are THREE sentences here, not two: a
    search term that matched nothing leaves the filter with nothing to judge, and green there would be an
    all-clear the data does not support — the fleet's problem servers were not found healthy, they were never
    looked at. That case gets the neutral treatment and says what actually happened.

    role="status" is util.js's noticeStrip idiom for exactly this: a non-fatal notice that appears and
    re-words itself with no page load, so a screen reader hears the count change instead of the grid silently
    shrinking. Raised in review. */
function attentionNotice(shown, total) {
  const term = fleetFilter.trim();
  const label = term ? "Needs attention only, matching “" + term + "”" : "Needs attention only";
  const searchFoundNothing = term !== "" && total === 0;
  const kind = searchFoundNothing ? "none" : shown > 0 ? "warn" : "ok";
  /* #8095: the count is the viewer's sentence; the split after it says how many of the shown cards are Healthy with an advisory. */
  const sentence = searchFoundNothing
    ? label + " — nothing matches that term, so no server was judged."
    : label + " — " + attentionCountText(shown, total, term !== "") + advisorySplit(shownHealthyWithAdvisories) + ".";

  return el("div", { class: "attention-note " + kind, role: "status" }, [
    el("span", { text: sentence }),
    el("span", {
      class: "attention-link",
      text: "Show all servers",
      onActivate: () => setAttentionOnly(false),
    }),
  ]);
}

/** The empty-grid line, reached only with the attention filter OFF (see redrawCards) — so the search term is
    the only thing that can have emptied the grid, and this says so without guessing. The term-less arm is
    unreachable today (renderFleet takes the empty-fleet path before the grid exists) and is worded honestly
    rather than left to fall through to a sentence about a term nobody typed. */
function noMatchText() {
  const term = fleetFilter.trim();
  return term ? "No servers match “" + term + "”." : "No servers to show.";
}

/** Turns the needs-attention filter on or off from either end — the header toggle or the "+N more" line —
    keeping the checkbox and the grid in step. The checkbox is where the state lives: whichever affordance set
    it, the reader can see the filter is on and can turn it off in one place. */
function setAttentionOnly(on) {
  attentionOnly = on;
  if (attentionToggle) attentionToggle.checked = on;
  redrawCards();
}

/* Renders the grouped (tree) view: DFS group headers each followed by a grid of their cards. Collapsing a
   header hides its cards AND every descendant group via the hideBelow depth-gate, mirroring FleetView's
   collapse-reveal (a collapsed tag hides its whole subtree). */
function renderGrouped(matched) {
  const groups = buildTagGroups(lastTags, matched, favoritesFirst(SORTS[fleetSort] || SORTS.severity));
  if (!groups.length) {
    return [el("div", { class: "muted", style: "padding:0.5rem", text: fleetFilter.trim() ? "No servers match “" + fleetFilter.trim() + "”." : "No tagged servers yet." })];
  }

  const nodes = [];
  let hideBelow = Infinity;
  for (const g of groups) {
    if (g.depth > hideBelow) continue; // inside a collapsed ancestor's subtree
    hideBelow = Infinity;
    const collapsed = collapsedGroups.has(g.key);
    nodes.push(groupHeader(g, collapsed));
    if (collapsed) {
      hideBelow = g.depth;
      continue;
    }
    if (g.cards.length) {
      nodes.push(el("div", { class: "grid server-grid tag-group-grid", style: "margin-left:" + (g.depth + 1) * GROUP_INDENT + "px" }, g.cards.map((c) => serverCard(c, lastLabels))));
    }
  }
  return nodes;
}

/** One collapsible tag-group header: chevron + name + (n) count, indented by tree depth. Click or Enter/Space
    toggles it; the collapsed set persists client-side so it survives the 60s refresh and a reload. */
function groupHeader(g, collapsed) {
  const chevron = g.hasChildren ? (collapsed ? "▸" : "▾") : "";
  const header = el(
    "div",
    {
      class: "tag-group-header",
      style: "margin-left:" + g.depth * GROUP_INDENT + "px",
      role: "button",
      tabindex: "0",
      "aria-expanded": collapsed ? "false" : "true",
    },
    [
      el("span", { class: "tag-group-chevron", text: chevron }),
      el("span", { class: "tag-group-name", text: g.name }),
      el("span", { class: "tag-group-count", text: g.cards.length ? "(" + g.cards.length + ")" : "" }),
    ]
  );
  const toggle = () => {
    if (collapsedGroups.has(g.key)) collapsedGroups.delete(g.key);
    else collapsedGroups.add(g.key);
    writeStored("darling.fleet.collapsed", JSON.stringify([...collapsedGroups]));
    redrawCards();
  };
  header.addEventListener("click", toggle);
  header.addEventListener("keydown", (e) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      toggle();
    }
  });
  return header;
}

function pageHead(d) {
  return el("div", { class: "page-head" }, [
    el("h2", { text: "Fleet Overview" }),
    el("div", { class: "spacer" }),
    d && d.total_servers ? searchControl() : null,
    d && d.total_servers ? attentionControl() : null,
    d && d.tags && d.tags.length ? groupControl() : null,
    d && d.total_servers ? sortControl() : null,
    d ? el("div", { class: "meta", text: "Updated " + localTime(d.generated_at) }) : null,
  ]);
}

/** Client-side name filter on the fleet header: narrows the cards live as you type. The term persists across
    the 60s re-render because the input re-reads the module-level fleetFilter, exactly like the sort control. */
function searchControl() {
  const input = el("input", {
    class: "search-input",
    type: "search",
    placeholder: "server name / tag",
    "aria-label": "Filter servers by name or tag",
  });
  input.value = fleetFilter;
  input.addEventListener("input", () => {
    fleetFilter = input.value;
    redrawCards();
  });
  return el("label", { class: "search-control" }, [el("span", { text: "Search" }), input]);
}

/** The needs-attention toggle (#2437) — a view control over the same cards, so it sits beside Search and Sort
    rather than being a mode the "+N more" link switches on invisibly. It re-reads the module-level
    attentionOnly on every re-render, exactly like the sort and search controls, so the 60s refresh cannot
    silently drop an active filter. */
function attentionControl() {
  const cb = el("input", { type: "checkbox", class: "attention-toggle", "aria-label": "Show only servers that need attention" });
  cb.checked = attentionOnly;
  cb.addEventListener("change", () => setAttentionOnly(cb.checked));
  attentionToggle = cb;
  return el("label", {
    class: "attention-control",
    title: "Show only the servers that need attention: any band other than Healthy, or a Healthy band with a warning tile. Uncheck to show the whole fleet again.",
  }, [cb, el("span", { text: "Needs attention only" })]);
}

/** Client-side card-sort control on the fleet header (M8): severity (default) / name / CPU. */
function sortControl() {
  const sel = el("select", { class: "sort-select", "aria-label": "Sort servers" }, [
    el("option", { value: "severity", text: "Severity" }),
    el("option", { value: "name", text: "Name" }),
    el("option", { value: "cpu", text: "CPU %" }),
  ]);
  sel.value = fleetSort;
  sel.addEventListener("change", () => {
    fleetSort = sel.value;
    redrawCards();
  });
  return el("label", { class: "sort-control" }, [el("span", { text: "Sort" }), sel]);
}

/** Toggles the grouped (tag-tree) view (#2020) — shown only when tags exist. Groups the fleet cards under a
    nested, collapsible tag tree (then Untagged), the read-only web twin of the desktop sidebar. Persists. */
function groupControl() {
  const cb = el("input", { type: "checkbox", class: "group-toggle", "aria-label": "Group servers by tag" });
  cb.checked = fleetGrouped;
  cb.addEventListener("change", () => {
    fleetGrouped = cb.checked;
    writeStored("darling.fleet.grouped", fleetGrouped ? "1" : "0");
    redrawCards();
  });
  return el("label", { class: "group-control" }, [cb, el("span", { text: "Group by tag" })]);
}

/*
 * #3017: the deadlock total's denominator, as a VISIBLE sub-line rather than a tooltip.
 *
 * total_deadlocks is each engine's own instrument summed across the fleet — the SQL Server extended-event
 * capture, and since #3539 the PostgreSQL server counter differenced over the window — so a server whose
 * deadlock-source collector is silent or denied contributes a structural zero. Zero is also exactly what a
 * genuinely quiet fleet reports, and the tile could not tell an operator which one they were looking at.
 * The API answers that (deadlock_coverage), and this renders it; the note on the tile's title names how many
 * of the read servers were counted the counter way (postgres_servers), which is a sub-count of servers_read.
 * (Before #3539 a PostgreSQL target was structurally uncounted and this sub-line read "N of M" on any mixed
 * fleet; a PostgreSQL fleet whose pg_database_stats collectors run now reads "all".)
 *
 * ALWAYS shown when the API reports coverage, including at full coverage, for two reasons. A line that
 * appeared only on partial coverage would make its ABSENCE the load-bearing signal, which an operator has to
 * already know the rule to read — and worse, it would leave "zero, whole fleet measured" and "zero, from a
 * build that reports no coverage at all" looking identical, which is the same defect one step out. Present
 * unconditionally, absence means exactly one thing: this response made no coverage claim.
 *
 * Returns null (no sub-line) for a response with no coverage object or an empty fleet — nothing to qualify.
 */
export function deadlockCoverageSub(coverage) {
  if (!coverage || typeof coverage.servers_total !== "number" || coverage.servers_total <= 0) return null;

  const total = coverage.servers_total;
  const read = typeof coverage.servers_read === "number" ? coverage.servers_read : 0;
  const noun = total === 1 ? "server" : "servers";

  if (read >= total) return { text: "read all " + fmtInt(total) + " " + noun, partial: false };

  /* Says why the line is short, in the words a reader of the fleet page uses: the tile counts deadlocks only on the
     servers whose deadlock data could be read. */
  const unread = total - read;
  return {
    text: "read " + fmtInt(read) + " of " + fmtInt(total) + " " + noun,
    partial: true,
    title:
      "The deadlock count covers the " + fmtInt(read) + " " + (read === 1 ? "server" : "servers") + " whose deadlock data could be read. " +
      "The other " + fmtInt(unread) + " " + (unread === 1 ? "server is" : "servers are") +
      " not counted: " + (unread === 1 ? "its" : "their") +
      " deadlock collection is off, refused, or has not run lately (for example a server that is offline), " +
      "so a deadlock there would not show up in this number.",
  };
}

export function rollup(d) {
  /* #3031: every tile's number is programmatically tied to the text that says what it counts. The label and
     the coverage sub-line carry stable ids and the number describes itself with them, so the figure and its
     meaning travel together for a consumer that reaches the number's node on its own rather than browsing
     the tile top to bottom. Reading order alone leaves that relationship inferable but not determinable, and
     it is the same on all seven tiles — which is why it is wired once here in the helper and at no call site.
     `rollupTextId` lives in util.js because the AG rollup is wired the same way (#3045), so the
     de-duplication rule it carries has one implementation rather than one per page.

     The label rides in aria-describedby rather than aria-label / aria-labelledby because .num is a plain
     div: ARIA prohibits NAMING role=generic, so a name set there is invalid and may be dropped on the floor,
     while a description is a supported property on it. Description is the carrier that works without
     inventing a widget role for a static figure.

     The coverage NOTE stays on the tile's title and out of describedby by design. It is a paragraph naming
     both windows and every uncovered cause; announcing a paragraph on every pass over the number is worse
     than the hover it would replace. The short coverage fact under the label is the accessible carrier, and
     the note is detail on a signal that is already visible. */
  const usedIds = new Set();
  const tile = (num, lbl, cls, sub, title) => {
    const lblId = rollupTextId(lbl, "lbl", usedIds);
    const subId = sub ? rollupTextId(lbl, "sub", usedIds) : null;
    return el("div", { class: "tile " + (cls || ""), title: title || null }, [
      el("div", { class: "num", text: num === "--" ? num : fmtInt(num), "aria-describedby": subId ? lblId + " " + subId : lblId }),
      el("div", { class: "lbl", id: lblId, text: lbl }),
      /* The sub-line's colour tracks COVERAGE, not the tile's number severity: "read all 12 servers" under a
         red count is good news about a bad number and must not be painted as part of the alarm. */
      sub ? el("div", { class: sub.partial ? "sub partial" : "sub", id: subId, text: sub.text, title: sub.title || null }) : null,
    ]);
  };

  const coverage = d.deadlock_coverage;
  const deadlockSub = deadlockCoverageSub(coverage);

  /* A partly-covered fleet reporting zero deadlocks is not an all-clear, so it stops rendering as one. It is
     not a confirmed incident either — warning is the "interrogate this number" class without claiming a
     deadlock happened. A real deadlock keeps critical whatever the coverage: a measured incident outranks an
     incomplete denominator, and the sub-line under it already says the count may be short. */
  /* #6927: banded by the service through the same classifier and the store's tiers as the cards, not on any non-zero count. */
  const totalClass = (sev) => (sev === "Critical" ? "critical" : sev === "Warning" ? "warning" : "");
  /* #12948: a total of 0 that no card measured is "--", with no severity colour. */
  const blockingUnwatched = d.total_blocking_measured === false;
  const deadlocksUnwatched = d.total_deadlocks_measured === false;
  /* A total some servers did not measure says how many did. `note` keeps its own words after it. */
  const reachNote = (kind, unmeasured, servers, note) => {
    const reach = unmeasured
      ? "No server has a measured " + kind + " count for this window."
      : servers > 0 && servers < d.total_servers
      ? fmtInt(servers) + " of " + fmtInt(d.total_servers) + " servers measured."
      : null;
    return [reach, note ? plainText(note) : null].filter(Boolean).join(" ") || null;
  };
  const deadlockClass = deadlocksUnwatched ? "" : totalClass(d.total_deadlock_severity) || (deadlockSub && deadlockSub.partial ? "warning" : "");

  const failingServers = (d.servers || []).filter((s) => s.failed_collector_count > 0).length;

  /* Two fixed groups (server-band counts | event counts) split by a divider; a non-zero blocking / deadlock
     total takes a severity color. */
  return el("div", { class: "rollup" }, [
    el("div", { class: "rollup-group" }, [
      tile(d.total_servers, "Servers"),
      tile(d.healthy_count, "Healthy", "healthy"),
      tile(d.warning_count, "Warning", "warning"),
      tile(d.critical_count, "Critical", "critical"),
      tile(d.offline_count, "Offline", "offline"),
    ]),
    el("div", { class: "rollup-divider" }),
    el("div", { class: "rollup-group" }, [
      /* #7616 / #3631: the total adds SQL Server blocked waits and PostgreSQL blocking captures, so the hover names the unit(s) the fleet has. */
      tile(
        blockingUnwatched ? "--" : d.total_blocking_events,
        "Blocking (past hour)",
        blockingUnwatched ? "" : totalClass(d.total_blocking_severity),
        null,
        reachNote("blocking", blockingUnwatched, d.blocking_servers_measured, blockingUnwatched ? null : d.total_blocking_detail),
      ),
      /* The API's own note rides along as the tile's title — the causes and the two windows, in the words the
         service already renders for get_fleet_overview, so the hover is DETAIL on a signal that is already
         visible rather than the only place the signal exists. */
      tile(
        deadlocksUnwatched ? "--" : d.total_deadlocks,
        "Deadlocks (past hour)",
        deadlockClass,
        deadlockSub,
        reachNote("deadlock", deadlocksUnwatched, d.deadlock_servers_measured, coverage ? coverage.note : null),
      ),
      /* #12805: the Viewer's "Collection failures" figure, servers with at least one failing collector. */
      tile(failingServers, "Collection failures", failingServers > 0 ? "warning" : "", { text: failingServers === 1 ? "server" : "servers" }),
    ]),
  ]);
}

/* `labels` is the answer's cardLabels. `store` (front door only) is the store the card's server is in: the click opens the server in that store. `own` is false for a
   card of a store other than the one in use, which carries no alert badge, favourite star or Silence button (their ids and
   state belong to the current store). */
function serverCard(c, labels, store, own = true) {
  const label = labels.get(c.server_id) ?? c.display_name;
  const cls = bandClass(c.band);
  /* #3528: the band's fold skips Unknown, so a card can read Healthy off one measured metric of six —
     say so instead of rendering an unqualified green. The counts are the server's own (R1: read the
     pre-computed field, never re-derive); an awaiting card keeps its plain status, which already says
     nothing has been measured yet. */
  const coverage =
    c.metric_count > 0 && c.measured_metric_count < c.metric_count
      ? ", " + c.measured_metric_count + " of " + c.metric_count + " measured"
      : "";
  /* #3935: an Offline card's last collection can be days old, or absent (nothing in the fleet read's
     window), so it reads as an age, never as a bare time of day that implies today. */
  const lastCollect =
    c.connect_down_since
      ? ", unreachable since " + relTime(c.connect_down_since) + (c.last_collection ? ", last collect " + relTime(c.last_collection) : "")
      : c.is_online === false
      ? c.last_collection
        ? ", last collect " + relTime(c.last_collection)
        : ", " + DARK_PAST_WINDOW
      : ", last collect " + localClock(c.last_collection);
  const statusLine = c.awaiting_first_collection
    ? el("div", { class: "status-line awaiting", text: c.status })
    : el("div", { class: "status-line", text: c.status + lastCollect + coverage, ...(c.connect_down_since && c.last_connect_error ? { title: c.last_connect_error } : {}) });

  return el(
    "div",
    { class: "server-card " + cls, onClick: () => navigateServer(c.server_name || c.display_name, store) },
    [
      el("div", { class: "head" }, [
        el("span", { class: "dot " + cls }),
        /* #2031: a muted-bell right of the dot when a whole-server alert silence is active, so a silenced
           server stops looking healthy-quiet. The Silence / Unsilence button beside it shows for an editing seat. */
        effectiveSilenced(c) ? el("span", { class: "silenced-bell", title: "Alerts silenced for this server", role: "img", "aria-label": "Alerts silenced" }) : null,
        /* The card's button for keyboard and screen reader: its click bubbles to the card. */
        el("button", { type: "button", class: "title", title: label, text: label }), /* #7479: the title ellipsizes in a 260 px card; the full name is on hover */
        own ? alertBadge(c.server_id) : null,
        own ? favoriteStar(c.server_id) : null,
        own ? silenceButton(c) : null,
      ]),
      statusLine,
      c.repeating_mute_active ? el("div", { class: "status-line", "data-repeating-mute": "true", text: "Repeating mute active" }) : null,
      tagPills(c),
      metricBands(c, store),
    ]
  );
}

/* Enriched metric chips (M1): each carries a secondary detail line from fields /api/fleet already returns —
   the SQL-vs-total CPU split, threads available/max, memory + buffer-pool GB, blocking max wait, deadlocks
   last-seen, and collectors healthy/failing.

   EXPORTED because the server detail page's header renders the same chips under its band badge. `Warning` has
   three unrelated causes — a real metric breach, awaiting-first-collection, and a collector error — and a badge
   that says only "Warning" is #2422 rebuilt on a new surface. These chips are the answer, and they are the
   SERVER's severities read off the card (R1), so the two surfaces cannot drift into different opinions the way
   a second derivation would. */
/* An offline server's card shows when it last collected: the service reads that for a server the fleet read's 48-hour
   window held nothing for (DarlingFleetReader.FleetOlderCollectionSql, one index descent per such server), so last_collection
   carries the real age however long ago it was (release walk, W1b). Only when that read has no row to give (a server that never
   wrote a collection, or the read failed) is there no date, and the page then says what is known: the window's bound. */
export const DARK_PAST_WINDOW = "last collected more than 2 days ago";

/** #12019, #12394: the header of the server page before its card arrives, so the page under it does not move when the card lands. It draws what the
 *  card's band draws, hidden: the engine's standard tiles in metricBands' order, each with the three text lines a real tile has (non-breaking spaces,
 *  so each line takes its real height) in the same grid, so the column and row count follow the page's width exactly as the real tiles do. `engine` is
 *  "sqlserver" (six standard tiles), "postgres" (those six with Uptime after them), or anything else for a server whose engine the page does not know
 *  yet, which holds the tallest standard band (the PostgreSQL one). `usualExtra` adds what a server with no remembered height holds past them. `holdReason` adds the reason sentence's line above the tiles: only a server that
 *  needs attention has one, so it is true only when this browser remembers the server's last card drawing one. A tile a card adds only when its server
 *  needs it (a capacity, backup, Agent alert, database state or restart pending chip) and a Collectors detail that wraps are the things the card can
 *  still add, and a band that turns out shorter shrinks. */
export function metricBandsPending(engine, holdReason, usualExtra) {
  const line = () => el("span", { text: "\u00a0" });
  const tile = (lines = 1) => {
    const detail = [line()];
    for (let i = 1; i < lines; i++) detail.push(el("br"), line());
    return el("div", { class: "metric-chip sev-Unknown" }, [
      el("div", { class: "label" }, [line()]),
      el("div", { class: "value", text: "\u00a0" }),
      el("div", { class: "detail" }, detail),
    ]);
  };
  /* metricBands' standard tiles: CPU, Threads or Connections, Memory, Blocking, Deadlocks, Collectors, and a PostgreSQL target's Uptime. */
  const tiles = [tile(), tile(), tile(usualExtra === true && engine === "postgres" ? 2 : 1), tile(), tile()];
  if (engine !== "postgres") tiles.splice(2, 0, tile());
  if (engine === "postgres") tiles.push(tile());
  /* #12527: a server with no remembered height also holds what its engine's card usually draws past those: one more chip whose detail wraps to the
     three lines a tile clamps at (Protection on SQL Server, Restart pending on PostgreSQL), and on PostgreSQL one first-row detail on two lines.
     Tiles rather than a pixel height, so the room wraps as the band does at any width. */
  if (usualExtra === true) tiles.push(tile(3));
  return el("div", { class: "pending", "aria-hidden": "true" }, [
    holdReason === true ? el("div", { class: "server-reason" }, [line()]) : null,
    el("div", { class: "metric-bands" }, tiles),
  ]);
}

/** The line under a card's CPU figure, by the reply's cpu_source. The desktop card says the same words. */
const CPU_SOURCE_WORDS = {
  AzureMonitor: "Azure Monitor",
  GoogleMonitoring: "Google Cloud",
  PreconditionAzureResourceId: "set the Azure resource id",
  PreconditionGoogleResourceName: "set the Google resource name",
  PerformanceInsightsOff: "Performance Insights is off",
};

export function metricBands(c, store) {
  /* A tile this engine can never fill is left out: PostgreSQL has no memory-grant reading, Azure SQL Database (edition 5) no thread data. */
  const hasMemory = c.is_postgres !== true;
  const hasThreads = c.is_postgres === true || c.engine_edition !== 5 || c.threads_severity !== "Unknown";
  const threadsValue =
    c.threads_severity === "Unknown"
      ? "--"
      : c.requests_waiting_for_threads > 0
      ? fmtInt(c.requests_waiting_for_threads) + " starved"
      : c.threads_waiting_for_cpu >= 20
      ? fmtInt(c.threads_waiting_for_cpu) + " runnable"
      : "OK";
  /* #8778: the line under the value is the worker count over the ceiling, not threads in use: idle pooled workers and
     the workers of system tasks are counted, so it can pass the ceiling on a server where nothing waits. */
  const threadsDetail =
    c.total_threads != null
      ? fmtInt(c.current_workers ?? 0) + " workers / " + fmtInt(c.total_threads) + " max"
      : null;

  const cpuValue =
    c.total_cpu_percent != null || c.cpu_percent != null ? fmtPct(c.total_cpu_percent ?? c.cpu_percent) : "--";
  /* #3281: on a serverless PostgreSQL target cpuValue above is percent of the capacity CURRENTLY ALLOCATED,
     which is NOT what cpu_severity banded — so the detail names the figure that did, and the ceiling it is a
     fraction of. Without it the chip reads a green 100% and the band looks broken. */
  /* #7682: a SQL Server that cannot report host CPU (Linux before 2025 CU1) has a SQL figure and no total. The chip says "SQL CPU", so the
     line under it says why, instead of repeating "SQL 41%". A PostgreSQL target keeps the plain "CPU" label. */
  const noHostFigure = c.total_cpu_percent == null && c.cpu_percent != null && c.other_process_cpu_percent == null && c.is_postgres !== true;
  const cpuDetail =
    c.acu_utilization_percent != null
      ? "ACU " +
        fmtPct(c.acu_utilization_percent) +
        (c.max_configured_acu != null ? " of " + c.max_configured_acu + " configured" : "")
      : noHostFigure
      ? "host CPU not reported"
      : c.cpu_percent != null
      ? "SQL " + fmtPct(c.cpu_percent) + (c.other_process_cpu_percent != null ? ", other " + fmtPct(c.other_process_cpu_percent) : "")
      : CPU_SOURCE_WORDS[c.cpu_source] || null;

  /* #7560: PostgreSQL has no memory-grant reading, so its Memory chip says "--" as CPU and Threads do when they have none. The reply
     sends has_memory_pressure null there, and the false it used to send printed "OK" beside a gray Unknown band. */
  const memValue = c.has_memory_pressure == null ? "--" : c.has_memory_pressure ? fmtInt(c.memory_waiter_count) + " waiters" : "OK";
  const memDetail =
    c.memory_mb != null
      ? fmtMb(c.memory_mb) + (c.buffer_pool_mb != null ? ", buffer pool " + fmtMb(c.buffer_pool_mb) : "")
      : null;

  /* #7507: both tiles count the roll-up's window (the one hour /api/fleet answers by default), which nothing on the page said — and
     the Range control beside them reads "Past day". The window comes off the card (apiGetFleet stamps it from the reply), and a chip
     with no events still names it. A card with no stamped window keeps the details it had. */
  const windowWords = windowPhrase(c.window_hours);
  const blockingWait = c.blocking_count > 0 && c.max_blocking_wait_ms > 0 ? "max wait " + fmtMs(c.max_blocking_wait_ms) : null;
  const blockingDetail = [windowWords, blockingWait].filter(Boolean).join(", ") || null;
  /* #12948: a 0 that no collector watched to the window's end is "--". A SQL Server reply without the field shows its count. */
  const notMeasured = "not measured" + (windowWords ? " in the " + windowWords : "");
  const blockingUnmeasured = c.is_postgres === true ? c.blocking_measured !== true : c.blocking_measured === false;
  const deadlocksUnmeasured = c.deadlock_measured === false;
  const blockingValue = blockingUnmeasured
    ? "--"
    : c.is_postgres === true
    ? fmtInt(c.blocking_count) + (c.blocking_count === 1 ? " capture" : " captures")
    : fmtInt(c.blocking_count);
  const blockingChipDetail = blockingUnmeasured && (c.is_postgres !== true || c.blocking_captures > 0)
    ? notMeasured
    : blockingUnmeasured
    ? "not checked" + (windowWords ? " in the " + windowWords : "")
    : c.is_postgres === true && c.blocking_detail
    ? c.blocking_detail
    : c.is_postgres === true && c.blocking_captures != null
    ? [windowWords, "of " + fmtInt(c.blocking_captures) + " sampled"].filter(Boolean).join(", ")
    : blockingDetail;
  /* #3368: the chip's VALUE is the count and its colour is banded on the RATE, so the detail carries the
     rate — a chip that bands on a figure it does not show leaves "Deadlocks 3" against an amber border with
     no way to see which tier was crossed, and "3" is the same string over an hour and over a day. Null when
     the window was too short to normalise, which is the reading the band itself had to go on. */
  const deadlockRate = c.deadlock_rate_per_hour != null ? fmtPerHour(c.deadlock_rate_per_hour) + "/hr" : null;
  const deadlockLast = c.deadlock_count > 0 && c.deadlock_last_seen ? "last " + relTime(c.deadlock_last_seen) : null;
  const deadlockDetail = [windowWords, deadlockRate, deadlockLast].filter(Boolean).join(", ") || null;

  /* #2779: a server that has stopped collecting has stale collector counts — its collectors are not "OK", they
     are unmeasured. collector_severity keys only on the FAILING count (a stale collector is neither healthy nor
     failing), so it stays green while the server is offline. Rather than invent a stale-count threshold, reuse
     the reachability signal the card already carries (is_online, the same one that bands the card Offline and
     titles the header "no recent collection"): when the server is offline the chip reads "Stale" in the neutral
     Unknown tone instead of a green "OK, N healthy" (the "no recent collection" detail carries the specifics,
     and "Stale" is the word the Collection Health tab lands on for these rows once its own floor is crossed).

     #3539 A6: a REACHABLE server with no collector banded at all (collector_count 0, nothing failing) arrives
     with collector_severity "Unknown" from the shared band, and its value reads "--" — the chip's word for a
     metric with no reading (the Threads chip's) — rather than "OK". R1: the severity is read off the card, not
     re-derived here; only the WORD keys on the count, and only so a green word never sits under a grey chip. */
  /* #7590: the service's own connect to this server has failed, so no collector can run. The Collectors chip does not say OK (or Stale, which
     reads as a slow server): it says collection is waiting on the connection. The other chips keep the last collected values, greyed and
     labelled with their age, because those values are all that is known. */
  const unreachable = !!c.connect_down_since;
  const lastKnown = unreachable ? "last known, " + (c.last_collection ? relTime(c.last_collection) : "no value") : null;
  const known = (detail) => (unreachable ? [lastKnown, detail].filter(Boolean).join(", ") : detail);
  const sevOf = (sev) => (unreachable ? "Unknown" : sev);
  const collectorsStale = c.is_online === false;
  const collectorsValue = unreachable
    ? "Waiting"
    : collectorsStale
    ? "Stale"
    : c.failed_collector_count > 0
    ? fmtInt(c.failed_collector_count) + " failing"
    : c.collector_count > 0
    ? "OK"
    : "--";
  const collectorsDetail = unreachable
    ? "waiting on the connection, " + (c.last_connect_error ? c.last_connect_error : "server unreachable")
    : collectorsStale
    ? "no recent collection, " + (c.last_collection ? "last " + relTime(c.last_collection) : DARK_PAST_WINDOW)
    : c.collector_count > 0
    ? fmtInt(c.healthy_collector_count) + " healthy, " + (c.warning_collector_count > 0 ? fmtInt(c.warning_collector_count) + " warning, " : "") + fmtInt(c.failed_collector_count) + " failing" + (c.not_collected_collector_count > 0 ? ", " + fmtInt(c.not_collected_collector_count) + " not collected" : "") + (c.no_permission_collector_count > 0 ? ", " + fmtInt(c.no_permission_collector_count) + " need setup" : "")
    : "no collector results yet";
  const collectorsSeverity = collectorsStale || unreachable ? "Unknown" : c.collector_severity;

  /* #5489: a server whose newest collection is past the fleet's offline mark (is_online === false, the same
     signal the Collectors chip above and the card's status line read) has no CURRENT reading. The values the
     read still holds are the last ones collected, days ago: a 0% CPU, "ok" memory and 77 free threads off a
     12-day-old row read as live health beside a CPU chart that says it has no data. So the five measurement
     chips read "--" in the neutral Unknown tone, and each says when the last collection was. */
  if (c.is_online === false && !unreachable) {
    const staleDetail = c.last_collection ? "last collected " + relTime(c.last_collection) : DARK_PAST_WINDOW;
    return el("div", { class: "metric-bands stale" }, [
      chip("CPU", "--", "Unknown", staleDetail),
      hasThreads ? chip(c.is_postgres === true ? "Connections" : "Threads", "--", "Unknown", staleDetail) : null,
      hasMemory ? chip("Memory", "--", "Unknown", staleDetail) : null,
      chip("Blocking", "--", "Unknown", staleDetail),
      chip("Deadlocks", "--", "Unknown", staleDetail),
      chip("Collectors", collectorsValue, collectorsSeverity, collectorsDetail, true),
    ]);
  }

  return el("div", { class: "metric-bands" }, [
    /* W19 (#5644): total_cpu_percent is the whole box (SQL Server plus other processes); FinOps reads the SQL Server
       process alone, so this chip says which one it shows. The cpu_percent fallback (a PostgreSQL target) stays "CPU". */
    /* #7682: a server that cannot report host CPU (SQL Server on Linux before 2025 CU1) has a SQL figure and no total, and the chip says so. */
    chip(c.total_cpu_percent != null ? "Total CPU" : noHostFigure ? "SQL CPU" : "CPU", cpuValue, sevOf(c.cpu_severity), known(cpuDetail), false, null, c.master_figures === true ? c.master_figures_note : null),
    /* #12095: a PostgreSQL target has no worker-thread reading, so its Threads tile is the backend count over max_connections. It is not banded here:
       the analysis result PG_CONNECTION_SATURATION grades saturation, and this tile shows the level beside it. */
    c.is_postgres === true
      ? chip("Connections", pgConnectionsValue(c), "Unknown", known(pgConnectionsDetail(c)))
      : hasThreads ? chip("Threads", threadsValue, sevOf(c.threads_severity), known(threadsDetail)) : null,
    hasMemory ? chip("Memory", memValue, sevOf(c.memory_severity), known(memDetail)) : null,
    /* #7616 / #7654: a PostgreSQL target's Blocking is how many of its per-minute blocking captures saw any blocking, so the value names that unit.
       A measured 0 prints "0 captures". "--" is only for a target with no capture in the window, and the detail says so in words. */
    chip("Blocking", blockingValue, sevOf(c.blocking_severity), known(blockingChipDetail)),
    chip("Deadlocks", deadlocksUnmeasured ? "--" : fmtInt(c.deadlock_count), sevOf(c.deadlock_severity), known(deadlocksUnmeasured ? notMeasured : deadlockDetail)),
    chip("Collectors", collectorsValue, collectorsSeverity, collectorsDetail, true),
    /* #6875: a chip only when a column is at the warning bar or past it. It is not a band: nothing above reads it, and a server without one shows no extra chip. */
    ...identityCapacityChip(c, store),
    /* #6874: a chip only when the server's Agent alert setup has a gap. It is not a band: nothing above reads it, and a
       server without a gap shows no extra chip. */
    ...agentAlertChip(c),
    /* #6873: a chip only when a full backup, a log backup or a CHECKDB is overdue. It is not a band: nothing above reads it, and a
       server with nothing overdue (or a platform-managed one) shows no extra chip. The words come from the server. */
    ...databaseProtectionChip(c),
    /* #7647: a chip when a database's state deviates (a Critical one bands the server), and a muted "--" when the state is not collected, never a 0 or an OK. */
    ...databaseStateChip(c),
    /* #12095: a PostgreSQL target's uptime, since the postmaster started. #12094: a chip only when settings wait for a restart. */
    ...pgUptimeChip(c),
    ...pgPendingRestartChip(c),
    /* #12770: a chip only when a PostgreSQL target has a stored capacity date. It is not a band. */
    ...pgCapacityChip(c),
  ]);
}

/* #12095: "42 of 100" when both the backend count and max_connections were collected, the bare count when only it was, "--" otherwise. */
export function pgConnectionsValue(c) {
  if (c.pg_connections == null) return "--";
  return c.pg_max_connections != null ? fmtInt(c.pg_connections) + " of " + fmtInt(c.pg_max_connections) : fmtInt(c.pg_connections);
}

export function pgConnectionsDetail(c) {
  if (c.pg_connections == null) return "no recent backend count";
  return c.pg_connection_percent != null ? fmtPct(c.pg_connection_percent) + " of max_connections" : "max_connections not collected";
}

const PG_CAPACITY_RESOURCES = { disk: "Disk", transaction_ids: "Transaction IDs", multixacts: "MultiXacts", sequences: "Sequence", connections: "Connections" };

export function pgCapacityValue(c) {
  const f = c.pg_capacity;
  if (!f) return null;
  const word = PG_CAPACITY_RESOURCES[f.resource] || f.resource;
  return word + (f.days === 0 ? " today" : f.days === 1 ? " in 1 day" : " in " + fmtInt(f.days) + " days");
}

export function pgCapacityDetail(c) {
  const f = c.pg_capacity;
  if (!f) return null;
  return f.name ? f.name + ", " + f.date : f.date;
}

function pgCapacityChip(c) {
  if (c.is_postgres !== true || !c.pg_capacity) return [];
  return [chip("Capacity", pgCapacityValue(c), "Unknown", pgCapacityDetail(c), true)];
}

/* #12095: whole days and hours, then hours and minutes under a day, then minutes. */
export function pgUptimeText(seconds) {
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return fmtInt(minutes) + "m";
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return fmtInt(hours) + "h " + fmtInt(minutes % 60) + "m";
  return fmtInt(Math.floor(hours / 24)) + "d " + fmtInt(hours % 24) + "h";
}

function pgUptimeChip(c) {
  if (c.is_postgres !== true) return [];
  if (c.pg_uptime_seconds == null) return [chip("Uptime", "--", "Unknown", "no recent start time")];
  return [chip("Uptime", pgUptimeText(c.pg_uptime_seconds), "Unknown")];
}

function pgPendingRestartChip(c) {
  if (!(c.pg_pending_restart_count > 0)) return [];
  const n = c.pg_pending_restart_count;
  return [chip("Restart pending", fmtInt(n) + (n === 1 ? " setting" : " settings"), "Warning", c.pg_pending_restart_advisory, true)];
}

/* #7647: names at most three databases, then "and N more". The service sends the Critical states first. */
export function databaseStateDetail(ds) {
  const shown = ds.deviations.slice(0, 3).map((d) => d.database + " " + d.state);
  const more = ds.deviations.length - shown.length;
  return shown.join(", ") + (more > 0 ? " and " + fmtInt(more) + " more" : "");
}

function databaseStateChip(c) {
  const ds = c.database_states;
  if (!ds) return [];
  if (ds.collected === false) return [chip("Database state", "--", "Unknown", "Database state is not collected on this server.")];
  if (!ds.deviation_count) return [];
  const n = ds.deviation_count;
  return [chip("Database state", fmtInt(n) + (n === 1 ? " database" : " databases"), ds.critical_count > 0 ? "Critical" : "Warning", databaseStateDetail(ds), true)];
}

function agentAlertChip(c) {
  const gaps = c.agent_alert_gaps;
  if (!Array.isArray(gaps) || gaps.length === 0) return [];
  return [chip("Agent alerts", fmtInt(gaps.length) + (gaps.length === 1 ? " gap" : " gaps"), "Warning", gaps.map((g) => g.message).join(" "))];
}

/* #7416: the count says what it counts. The Health Checks panel counts databases ("11 of 13 judged databases overdue"), and 25 overdue items
   beside it read as a second, different number for the same thing. */
export function databaseProtectionValue(overdue) {
  const databases = new Set(overdue.map((o) => String(o.database).toLowerCase())).size;
  return fmtInt(overdue.length) + (overdue.length === 1 ? " item" : " items") + " on " + fmtInt(databases) + (databases === 1 ? " database" : " databases");
}

function databaseProtectionChip(c) {
  const overdue = c.database_protection_overdue;
  if (!Array.isArray(overdue) || overdue.length === 0) return [];
  return [chip("Protection", databaseProtectionValue(overdue), "Warning", overdue.map((o) => o.text).join(", "))];
}

/* A short non-color severity cue so severity isn't conveyed by border color alone (M2). */
const SEV_BADGE = { Critical: "CRIT", Warning: "WARN" };


/* #7416: the tile names the fullest column and its figures, and a click opens the Identity Capacity panel that lists every column. A service that
   sends no column (an older one) keeps the generic sentence. */
export function identityCapacityDetail(ic) {
  const n = ic.columns_at_bar;
  if (!ic.worst_column) return "At or past 70% used, or under 30 days left (the alert's own percent setting may differ). The worst is " + ic.worst_band + ".";
  const name = [ic.worst_database, ic.worst_table, ic.worst_column].filter(Boolean).join(".");
  const pct = ic.worst_percent_used == null ? "" : ": " + fmtNum(ic.worst_percent_used, ic.worst_percent_used >= 99.95 || ic.worst_percent_used === 0 ? 0 : 1) + "% used";
  const left = ic.worst_values_remaining == null ? "" : ", " + groupDigits(ic.worst_values_remaining) + " left";
  /* #8818: a column banded on its days left says so, so a column at 67% used reads as intended. */
  const days = ic.worst_band_reason === "days" && ic.worst_days_to_exhaustion != null ? ", about " + fmtNum(ic.worst_days_to_exhaustion, ic.worst_days_to_exhaustion >= 10 ? 0 : 1) + " days to exhaustion at the current rate" : "";
  return name + pct + left + days + (n > 1 ? ". The worst of " + fmtInt(n) + " columns at 70% or more used, or under 30 days left." : ".");
}

function identityCapacityChip(c, store) {
  const ic = c.identity_capacity;
  if (!ic || !ic.columns_at_bar) return [];
  const n = ic.columns_at_bar;
  const server = c.server_name || c.display_name;
  return [chip("Identity capacity", fmtInt(n) + (n === 1 ? " column" : " columns"), ic.worst_band === "critical" ? "Critical" : "Warning", identityCapacityDetail(ic), true, (e) => {
    /* The card around the tile opens the server; the tile opens the panel, so it keeps the click to itself. */
    if (e && typeof e.stopPropagation === "function") e.stopPropagation();
    navigateServerPanel(server, store, "config", "Identity Capacity");
  })];
}

/* wrapDetail: the Collectors chip's count line is the one detail that carries counts a person acts on (not collected, need setup,
   #6932), and a nowrap ellipsis cut the newest clause off at every width, so it wraps and the other chips keep their one line. */
function chip(label, value, sev, detail, wrapDetail, onActivate, valueTitle) {
  const badge = SEV_BADGE[sev];
  return el("div", { class: "metric-chip sev-" + (sev || "Unknown") + (onActivate ? " clickable" : ""), ...(onActivate ? { onActivate, title: "Open the panel" } : {}) }, [
    el("div", { class: "label" }, [
      el("span", { text: label }),
      badge ? el("span", { class: "sev-badge", text: badge }) : null,
    ]),
    el("div", { class: "value", text: value, title: valueTitle }),
    detail ? el("div", { class: wrapDetail ? "detail wrap" : "detail", text: detail, title: detail }) : null,
  ]);
}
