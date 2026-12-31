/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Server detail page (#1562, deepened for the web/desktop parity pass) — the per-server drill-down reached by
 * clicking a fleet card. This module is the SHELL: the header, the sub-tab bar, the time-range control, and the
 * panel grid. Every panel lives in pages/server-tabs.js as a descriptor run through the unmodified renderPanel
 * (the #1563 seam), which is why adding a tab is data, not plumbing.
 *
 * The sub-tabs are the web port of the desktop viewer's per-server TabControl (ViewerServerTab.xaml). The tab id
 * rides in the hash — #/server/{name}/{tab} — so a tab is DEEP-LINKABLE and survives the 60s refresh, which
 * re-renders the whole route. An unknown or absent tab id resolves to Overview rather than erroring, so every
 * pre-existing #/server/{name} link keeps working unchanged.
 *
 * WHICH tab set is a question about the SERVER, not about the shell (#2530): a PostgreSQL target gets the six
 * PostgreSQL tabs and a SQL Server target the twelve SQL Server ones, chosen by serverTabsFor() from the fleet
 * card's server-derived `is_postgres`. That fact arrives with the ONE /api/fleet read this page already made
 * for the header's band and reason — not a second request, and not a guess rendered first and corrected after.
 * Rendering the SQL Server set optimistically would flash twelve wrong tabs at every PostgreSQL target and
 * start nine reads that cannot answer, which is the exact experience #2530 was filed about.
 *
 * So the FIRST render of a server waits, behind a loading strip, and every render after it does not. The
 * engine is a property of the server rather than of the render — it changes about as often as the server's
 * operating system does — so `lastCard` remembers it by name and a repeat render picks its registry
 * SYNCHRONOUSLY, exactly as this page behaved before it was engine-aware. That matters because route()
 * re-renders on every sub-tab click AND on the 60s poll: gating those on a fetch would blank the tab bar and
 * the grid once a minute, and would make a sub-tab click wait on /api/fleet before the new tab's panels even
 * started loading. When the fresh card lands it always refreshes the header, and rebuilds the bar and grid
 * only if the registry it chooses is a different one — which is to say, essentially never.
 *
 * A card that does NOT arrive (a failed fleet read, a server the fleet does not carry) leaves a painted page
 * alone rather than repainting it as SQL Server: a transient read failure is not evidence that a server
 * stopped being PostgreSQL. With nothing painted yet it falls back to the SQL Server registry, which is what
 * an unclaimed server has always rendered.
 *
 * The time range is the web twin of ViewerServerTab.TimeRange.cs's preset picker: one page-level window that
 * every time-windowed panel is given. It is module state (like the fleet page's sort), so it survives the
 * refresh, and the address carries it (?range=), so a copied link and a reload keep it. It is NOT persisted to localStorage, because a page that reopens on a 7-day window is slow for
 * a reason the reader cannot see. Panels whose read takes no window at all say "latest snapshot" in their own
 * subtitle rather than inheriting a label that would misdescribe them.
 */

import { keepScroll, refreshGridInPlace, replaceNodes } from "../refresh-in-place.js";
import { hasLazyPanels, refreshLazyGrid, watchLazyGrid } from "../lazy-panels.js";
import { keepLonePanelsWide } from "../panel-layout.js";
import { captionStrip, el, mount, apiGet, apiGetFleet, setChartDataStart, onPageLeave, bandClass, loadingStrip, noticeStrip, setActiveRange, setActiveDatabaseFilter, localTime, localizeIsoText, storeHash, routeHash, clampTileDetails } from "../util.js";
import { forgetHeaderHeight, forgetNoteHeight, getDatabaseFilter, hasDatabaseFilter, isEngineEdition, isNoteHeight, isRememberedPostgres, isRememberedReason, rememberEngine, rememberEngineEdition, rememberHeaderHeight, rememberHeaderHeightAt, rememberNoteHeight, rememberReason, rememberedEngineEdition, rememberedHeaderHeight, rememberedHeaderHeightAt, rememberedNoteHeight, rememberedServerId, rememberServerId } from "../viewer-local.js";
import { databaseFilterControl, databaseFilterUnavailable, closeDatabaseFilter, isDatabaseFilterOpen } from "./database-filter.js";
import { setPanelSignal } from "../panels.js";
import { distinctLabels } from "../server-order.js";
import { serverTabsFor, isPostgresTarget, findServerTab, tabNote, tabAlwaysHasNote } from "./server-tabs.js";
import { metricBands, metricBandsPending } from "./fleet.js";
import { timeRangePicker, DEFAULT_REACH_HOURS } from "../time-range-picker.js";
import { serverCatalog, collectorIntervalFromCatalog, readsReachHours, offerReach } from "../page-range.js";
import { browserZone, resolveSpec, relativeSpec, fixedSpec, specName, specId, specFromId, wholeHours, readWindow, reachText, ROLLING_PRESETS, MINIMUM_SPAN_MS } from "../time-range.js";

/* How far back the tab on screen reaches (#5562 review r1 M4, ruling R2). Each tab lists the windowed reads it makes (`reachReads` in
   server-tabs.js: names, never hours), and its reach is the smallest `max_hours` the catalog gives them (tabReach below), so a tab
   made of reads that take 30 days offers 30 days, and a tab that also shows a list that takes 7 stays at 7. A read with no catalog
   row, a tab that lists none and a catalog that cannot be read all give the common DEFAULT_REACH_HOURS (168): the page never offers
   a range a read has not said it takes. The picker greys out a longer range and says why, and a range carried over from a tab that
   reads further is read at this tab's reach with a notice saying so (reachNoteText), never silently (#2802 did the same per panel).
   WebServerPageRangeTests runs every offered range through every tab of both registries. */

/** The short presets that are a whole number of hours: the ranges the reads take as `hours` alone, with no trimming. Every other
 *  range (30 minutes, Yesterday, 2 days 3 hours, a typed pair) is fetched as whole hours back from its end and trimmed to the exact
 *  pair, the custom path below. A tab takes the ones within its own reach. */
const RANGE_OPTIONS = ROLLING_PRESETS.map((spec) => wholeHours(spec))
  .filter((hours) => hours != null)
  .map((hours) => rangeOption(hours));

function rangeOption(hours) {
  return { hours, label: hours === 1 ? "last hour" : hours > 24 && hours % 24 === 0 ? "last " + hours / 24 + " days" : "last " + hours + " hours" };
}

/* The catalog each server answered with, or null where it could not be read: the answer, not the promise, so a tab's reach is a plain
   function (tabReach) that holds until the catalog is known. The reads' reach belongs to the read, not the server, so one answer per
   server is enough for the page's life. A catalog that could not be read is not kept: the next tab or range change asks again. */
const catalogsRead = new Map();
/* Servers whose catalog could not be read when a wide range waited for it: they read at the common reach, and do not wait again. */
const catalogGaveUp = new Set();
/* The servers whose catalog is being read for the panels' wait below: one wait and one redraw per server, whatever redraws meanwhile
   (#5562 review r2 L2). */
const catalogWaits = new Set();

/** How far back a tab's reads all reach, in hours (the smallest catalog `max_hours` among its `reachReads`). */
function tabReach(tab = current.tab, server = current.server) {
  return readsReachHours(server ? catalogsRead.get(server) : null, tab && tab.reachReads);
}

/** The refusal for a span past the tab's reach, or null. */
function tabReachRefusal(spanMs, reach = tabReach()) {
  return spanMs > reach * HOUR_MS ? "This tab reads up to " + reachText(reach) + "." : null;
}

/* Module state, deliberately not persisted — see the header comment. `gridNode` + the current server/tab let the
   range control redraw only the panels, so changing the window does not flash the header or refetch /api/fleet. */
let pageHours = 24;
let gridNode = null;
let current = { server: null, tab: null };

/* The render generation, and why it appeared with the engine branch rather than with the page.
 *
 * `route()` re-renders this page on every hash change — every sub-tab click — and again on every 60s poll, so
 * two renderServer() calls are routinely in flight at once, and /api/fleet does not promise to answer them in
 * order. Before the tab set depended on the card, the only async work here touched header nodes captured in
 * its own closure, which a newer render had already detached from the document: a late response wrote to
 * garbage and nobody saw it. Now the callback writes MODULE state — `current`, and the grid redrawPanels()
 * reads — so the last response to land wins regardless of which render is on screen. Two servers in flight
 * paints one server's panels under the other's header and URL.
 *
 * A generation counter rather than an AbortController because the losing render must not cancel the shared
 * /api/fleet fetch out from under the winning one; the fetch is fine, it is only its RESULT that is stale.
 *
 * This is deliberately separate from `panelAbort` below (#4191), which DOES cancel — it owns only the
 * per-panel reads a redraw starts, never the shared fleet fetch this generation counter protects. */
let renderGeneration = 0;

/* The current panel batch's AbortController (#4191) — see redrawPanels(), which creates and aborts it. Module
   state like renderGeneration and lastCard, for the same reason: redrawPanels can run from three places (a
   fresh renderServer, the loadServerCard callback, and the range-select handler) and every one of them must
   cancel the SAME previous batch, not just the one its own caller happens to remember. */
let panelAbort = null;
/* #6793: leaving the page (route() calls beginPageScope) ends this page's render. The panel batch is aborted. The panel signal is
   cleared, because it is panels.js state shared by every page that renders panels: left aborted, the next page's first grid would
   short-circuit to "aborted" and stay on its loading strips (views.js clears it only after its first grid). renderGeneration moves
   on and `current` is emptied, so a fleet read or a catalog read still out (neither can be aborted) cannot start a new panel batch,
   which would count on the page now on screen. */
onPageLeave(() => {
  if (panelAbort) panelAbort.abort();
  setPanelSignal();
  renderGeneration++;
  current = { server: null, tab: null };
  setChartDataStart(null);
});

/* #7386: when each server was first collected (UTC-epoch ms), so a chart over a range longer than the server's history starts its
   axis where the data starts. One small read per server (/api/server-data-start, not the fleet roll-up), kept for ten minutes.
   A failed read leaves what the page had, and with nothing it leaves every chart on the picked range. */
const DATA_START_MAX_AGE_MS = 600000;
const dataStarts = new Map();

/** Give the charts the data start for `server` now (the kept answer, however old) and read it again when it is older than ten minutes. */
function loadServerDataStart(server, generation) {
  const kept = dataStarts.get(server);
  setChartDataStart(kept ? kept.ms : null);
  if (kept && Date.now() - kept.at < DATA_START_MAX_AGE_MS) return;
  (async () => {
    const res = await apiGet("/api/server-data-start?server=" + encodeURIComponent(server));
    if (res.kind !== "data") return;
    const ms = Date.parse(res.data && res.data.data_start_utc);
    const answer = Number.isFinite(ms) ? ms : null;
    dataStarts.set(server, { ms: answer, at: Date.now() });
    if (generation === renderGeneration && current.server === server) setChartDataStart(answer);
  })();
}

/* The last card seen for a server name, so a repeat render can choose its registry without a round trip. Keyed
   on the ROUTE's name (which may be either the server name or the display name — the same key loadServerCard
   matches on), module-scoped like pageHours, and bounded by the number of servers visited in one session. */
const lastCard = new Map();

/* #7395: the header tiles the reader opened on this server (the Protection tile's list of overdue databases), by label. The head is
   drawn again on every poll and every tab click, and a tile that snapped shut on each one could not be read. Moving to another
   server starts closed. */
let openTiles = { server: null, labels: new Set() };
function openTilesFor(server) {
  if (openTiles.server !== server) openTiles = { server, labels: new Set() };
  return openTiles.labels;
}

/** How long a tab click may reuse the remembered card (#6310): the 60 s poll's cadence, so a click never shows a header older than one poll. */
export const REMEMBERED_CARD_MAX_AGE_MS = 60000;

/** True when the server's fleet card says it has no recent collection (is_online false): the signal the page header's Collectors chip reads (#2779).
 *  A tab's text that would call an empty list normal reads this through build()'s ctx.offline. No card yet reads as not offline. */
export function serverIsOffline(server) {
  const remembered = lastCard.get(server);
  return !!remembered && !!remembered.card && remembered.card.is_online === false;
}

/* The server whose card the grid's page actions read. It follows a grid that is kept when the link moves to the exact name. */
let gridOwner = null;

/** The id of the fleet card the page shows for the server, or null while it has none (#14262). */
function cardServerId(server) {
  return lastCard.get(server)?.card?.server_id ?? null;
}

/** True when the server's fleet card says it is an Amazon Aurora PostgreSQL target (is_aurora, #9117). A tab's text that is true only on Aurora reads this
 *  through build()'s ctx.aurora. No card yet reads as not Aurora, which a PostgreSQL tab never meets: it is built after its card arrives. */
export function serverIsAurora(server) {
  const remembered = lastCard.get(server);
  return !!remembered && !!remembered.card && remembered.card.is_aurora === true;
}

/** The fields a loading stat panel resolves its hideWhen/showWhen tiles against (#12569): the remembered card's engine edition, else the one this browser
 *  remembers for the server, else null. */
export function serverPlaceholderData(server) {
  const remembered = lastCard.get(server);
  const fromCard = remembered && remembered.card ? remembered.card.engine_edition : null;
  const edition = isEngineEdition(fromCard) ? fromCard : rememberedEngineEdition(server);
  return edition === null ? null : { engine_edition: edition };
}

/** True when a remembered card is too old for a tab click to reuse; a card with no stamp is stale. */
export function rememberedCardIsStale(remembered, nowMs) {
  return !remembered || typeof remembered.at !== "number" || nowMs - remembered.at > REMEMBERED_CARD_MAX_AGE_MS;
}

/* The range the reader picked that is not one of RANGE_OPTIONS, keyed by server (module scope, so the 60s poll's rebuild keeps it and
   another server starts on the presets). Each value is `{ spec, live }`: the range as the picker names it (a length, a calendar
   period, a typed pair) and whether its end slides with now. A LIVE range keeps its meaning and slides to end at "now" on every
   rebuild, so the poll keeps refreshing it. Any other end is a fixed historical window: its data cannot change, so the poll leaves
   the panels on screen instead of reading the same hours again. */
const customRanges = new Map();
const LIVE_SLACK_MS = 60000;
const HOUR_MS = 3600000;

/**
 * Check a picked start and end and map them onto the reads' window (an end, `as_of`, and a whole number of `hours`).
 * The start rounds EARLIER to a whole hour for the fetch (`hours` is an integer of at least 1); the page trims what comes
 * back to the exact pair, so a range of 15 minutes is fetched as the hour that holds it. Returns `{ error }` for an unusable
 * pair (under 5 minutes, reversed, in the future, past the reach), else `{ hours, asOf, live, startMs, endMs }`; `asOf`
 * is null for a live range, whose reads are anchored at the server's own clock.
 */
export function resolveCustomRange(startMs, endMs, nowMs, reach = tabReach()) {
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs)) return { error: "Enter both a start and an end." };
  if (endMs <= startMs) return { error: "The end must be after the start." };
  if (endMs > nowMs + LIVE_SLACK_MS) return { error: "The end cannot be in the future." };
  const span = endMs - startMs;
  if (span < MINIMUM_SPAN_MS) return { error: "The shortest range is 5 minutes. Drag across a chart to look at a shorter span." };
  const tooLong = tabReachRefusal(span, reach);
  if (tooLong) return { error: tooLong };
  const live = endMs >= nowMs - LIVE_SLACK_MS;
  return { hours: Math.max(1, Math.ceil(span / HOUR_MS)), asOf: live ? null : new Date(endMs).toISOString(), live, startMs, endMs };
}

/** Hold a picked range for a server: a whole-hour preset is the page's own range (the reads take it as `hours` alone), anything
 *  else is this server's custom range. Returns the error text when the range cannot be held, else null. */
function holdSpec(server, spec, nowMs, reach) {
  const resolved = resolveSpec(spec, nowMs, browserZone());
  if (!resolved.ok) return resolved.error.message;
  const tooLong = tabReachRefusal(resolved.range.spanMs, reach);
  if (tooLong) return tooLong;
  const hours = wholeHours(spec);
  if (hours != null && RANGE_OPTIONS.some((o) => o.hours === hours)) {
    customRanges.delete(server);
    pageHours = hours;
  } else {
    customRanges.set(server, { spec, live: resolved.range.live || resolved.range.endMs >= nowMs });
  }
  return null;
}

/** Holds the range the address names (?range=<specId>). No range leaves the page's own; one that cannot be read gives the default.
 *  A range past the tab's reach is held, and read at that reach with the usual notice. */
function takeAddressRange(server) {
  const hash = routeHash();
  const match = hash.startsWith("#/server/") ? /[?&]range=([^&]*)/.exec(hash) : null;
  if (!match) return;
  const held = customRanges.get(server);
  /* The id rounds to whole minutes and seconds, so the range already held is kept as it is. */
  if (match[1] === specId(held ? held.spec : relativeSpec(pageHours * HOUR_MS))) return;
  const spec = specFromId(match[1]);
  if (spec == null || holdSpec(server, spec, Date.now(), Infinity) != null) {
    customRanges.delete(server);
    pageHours = 24;
  }
}

/** Puts the range on screen in the address, without a new history entry. The default is written too, so Back and a copied link restore it. */
function writeAddressRange() {
  if (typeof history === "undefined" || !history.replaceState || !routeHash().startsWith("#/server/")) return;
  const custom = customRanges.get(current.server);
  const base = location.hash.split("?")[0];
  const next = base + "?range=" + specId(custom ? custom.spec : relativeSpec(pageHours * HOUR_MS));
  if (next !== location.hash) history.replaceState(null, "", next);
}

/** Apply a custom range to a server and redraw. Returns the error text, or null when the range was taken. `redraw: false`
 *  is for a caller that rebuilds the page itself (the chart menu's "at This Time" items route to a tab, #5230): a panel
 *  redraw would leave the range picker in the page head on the old preset, and from another tab it would start a batch
 *  of reads that the route change then aborts. */
export function applyCustomRange(server, startMs, endMs, nowMs = Date.now(), { redraw = true } = {}) {
  const r = resolveCustomRange(startMs, endMs, nowMs);
  if (r.error) return r.error;
  /* A range that ends now keeps its width and slides; any other end is a fixed pair. */
  customRanges.set(server, { spec: r.live ? relativeSpec(endMs - startMs) : fixedSpec(startMs, endMs), live: r.live });
  if (redraw) redrawPanels();
  return null;
}

/** The {hours,label} context every tab build() is given. A custom range also hands the util module its exact pair, so
 *  every read of this server inside it is anchored and trimmed there. */
export function rangeContext(nowMs = Date.now()) {
  const custom = current.server ? customRanges.get(current.server) : null;
  const reach = tabReach();
  if (custom) {
    const resolved = resolveSpec(custom.spec, nowMs, browserZone());
    if (resolved.ok) {
      /* A range carried over from a tab that reads further is read at THIS tab's reach: the last stretch of it, ending where it ends.
         The range stays held (the next tab may take all of it), and reachNoteText says what happened (#5562 review r1 M4). */
      const cut = tabReachRefusal(resolved.range.spanMs, reach) != null;
      const range = cut ? { ...resolved.range, startMs: resolved.range.endMs - reach * HOUR_MS, spanMs: reach * HOUR_MS } : resolved.range;
      /* #7932: the window is the read's, not the picked pair's. A fixed range whose end has not arrived (today's date alone, a date-box end later
         today) is read live up to now, so its `live` and `endMs` come from readWindow: the charts, the slicer, the label and the held range all
         end where the read did. The range key below still names the picked pair. */
      const w = readWindow(range, nowMs);
      setActiveRange({ server: current.server, hours: w.hours, startMs: range.startMs, endMs: w.endMs, asOf: w.asOf });
      /* Totals and rankings are read over whole hours back from the end, so they can begin earlier than the picked start:
         when the span is not a whole number of hours the label says where they begin. */
      const aggregateFrom = w.endMs - w.hours * HOUR_MS;
      const rounded = aggregateFrom < range.startMs ? "; totals and rankings aggregate from " + localTime(new Date(aggregateFrom).toISOString()) : "";
      const note = aggregateFrom < range.startMs ? "Totals and rankings start at " + localTime(new Date(aggregateFrom).toISOString()) : null;
      const times = localTime(new Date(range.startMs).toISOString()) + " to " + (w.live ? "now" : localTime(new Date(w.endMs).toISOString()));
      const picked = custom.spec.kind === "relative" || custom.spec.kind === "calendar" ? specName(custom.spec).toLowerCase() : "custom";
      const named = cut ? "last " + reachText(reach) + " of " + picked : picked;
      /* #6301: the exact pair and a key that changes when the range does, for the time slicer on the Top Queries and Top Procedures cards. */
      const endMs = w.live ? nowMs : w.endMs;
      /* The key names the range the reader PICKED (resolved.range), not this tab's cut of it: tabs with different reach must share one key, or
         a tab switch would drop the narrowing (the held window is clamped to each tab's reach instead). */
      const pickedRange = resolved.range;
      const pickedKey = "custom:" + (pickedRange.live ? "live:" + (pickedRange.endMs - pickedRange.startMs) : pickedRange.startMs + "-" + pickedRange.endMs);
      return { hours: w.hours, label: named + ": " + times + rounded, custom: true, startMs: range.startMs, endMs, rangeKey: pickedKey, rangeId: specId(custom.spec), note };
    }
  }
  setActiveRange(null);
  /* A held preset longer than this tab reads is read at the tab's reach (reachNoteText says so). */
  const held = RANGE_OPTIONS.find((o) => o.hours === pageHours) || RANGE_OPTIONS.find((o) => o.hours === 24) || RANGE_OPTIONS[0];
  const opt = held.hours > reach ? rangeOption(reach) : held;
  /* A held range that cannot resolve right now (a calendar period that ends at or before its start, Today at exactly midnight, R9) is
     kept, not dropped: the label says so and names the window shown instead, and the range reads again once it can (#5562 review r1 L3). */
  if (custom) {
    const unresolved = resolveSpec(custom.spec, nowMs, browserZone());
    if (!unresolved.ok) {
      const label = specName(custom.spec).toLowerCase() + " cannot be read yet (" + unresolved.error.message + "); showing " + opt.label;
      return { hours: opt.hours, label, note: label };
    }
  }
  return { hours: opt.hours, label: opt.label, startMs: nowMs - opt.hours * HOUR_MS, endMs: nowMs, rangeKey: "preset:" + held.hours, rangeId: specId(relativeSpec(held.hours * HOUR_MS)) };
}

/** The sentence for a range the reader picked that is longer than the tab on screen reads, or null when the tab takes all of it. The
 *  tab reads its own reach instead, so the page says so beside the panels, never silently (#5562 review r1 M4, ruling R2). */
export function reachNoteText(nowMs = Date.now()) {
  const reach = tabReach();
  const custom = current.server ? customRanges.get(current.server) : null;
  let spanMs = pageHours * HOUR_MS;
  let picked = rangeOption(pageHours).label;
  const resolved = custom ? resolveSpec(custom.spec, nowMs, browserZone()) : null;
  if (resolved && resolved.ok) {
    spanMs = resolved.range.spanMs;
    picked = custom.spec.kind === "relative" || custom.spec.kind === "calendar" ? specName(custom.spec).toLowerCase() : "custom range";
  }
  if (tabReachRefusal(spanMs, reach) == null) return null;
  return "The range you picked (" + picked + ") is longer than this tab reads. This tab reads up to " + reachText(reach) + ", so it shows the last " + reachText(reach) + " of that range.";
}

/* Set when the poll ticks over a fixed custom range: the panels the previous render drew stay on screen (see
   renderServer). `gridKey` names the server and tab that grid shows. */
let keepGrid = false;
let gridKey = "";
/* #6933: the page head, status line, tab bar and reach note the last render put around the grid, so a poll can replace them
   while the grid stays where it is. `refreshInPlace` is raised for the one paint a poll makes over a grid that is still on
   screen: the panels read again off screen and each is swapped in when its read returns. `cancelRefresh` stops the swaps of a
   render that a newer one has replaced. */
let shellNodes = [];
let refreshInPlace = false;
let cancelRefresh = null;

/**
 * @param {object} [opts] — `{ poll: true }` when this call is the 60s poll's own refresh (app.js's refresh(),
 * threaded through route()), as opposed to a sub-tab click / deep link (hashchange) or the first paint. Only
 * that case, and a server this page has no card for yet, re-fetch /api/fleet — see the comment at the call
 * below (#4190).
 */
export function renderServer(main, server, tabId, opts) {
  const isPoll = !!(opts && opts.poll === true);
  /* A tab click, another server or a deep link closes the Databases popover (W9); only the poll's rebuild keeps it open. */
  if (!isPoll) closeDatabaseFilter();
  const generation = ++renderGeneration;
  takeAddressRange(server);
  const custom = customRanges.get(server);
  /* A fixed custom range cannot change under the poll, so the poll keeps the panels it already drew (same server, same
     tab) instead of reading the same hours again. The Refresh button passes `manual: true`: a click asks for a re-read, so it rebuilds even then. A live range, a preset and a tab or server click rebuild as before. */
  const keep = takeRenamedBatch(server, tabId) || (isPoll && !(opts && opts.manual === true) && !!custom && !custom.live && !!gridNode && gridKey === server + "|" + (tabId || ""));
  /* #6933: every other poll, and the Refresh button, keep the same server and tab's panels on screen and read them again in place. */
  const inPlace = isPoll && !keep && gridPageIsShown(main, server, tabId);
  if (!isPoll && cancelRefresh) { cancelRefresh(); cancelRefresh = null; }
  keepGrid = false;
  current = { server, tab: null };
  writeAddressRange();
  loadServerDataStart(server, generation);

  const dot = el("span", { class: "dot" });
  /* The route's server KEY until the fleet card is known; fillServerHead then swaps in the display name. */
  const title = el("h2", { text: server });
  const badgeSlot = el("span", { class: "server-band" });
  const engineSlot = el("span", { class: "server-engine" });
  /* #12019: the tiles under the title arrive with the fleet card and pushed the tab bar, the notes and every panel down by their height. A server this page has
     no card for yet holds their place until the card lands (fillServerHead), so the grid's offset is the same before and after it. */
  /* #12394: the place held is the height of the band the card will draw, so it takes the engine this browser last saw for the server: a card seen before
     named it PostgreSQL, or left an id for a server that is not (SQL Server). The sidebar's fleet read names the PostgreSQL ones (sidebar.js).
     The reason line is held only for a server whose last card drew one: only a server that needs attention has a reason, so a Healthy server's band has none. */
  const knownEngine = isRememberedPostgres(server) ? "postgres" : rememberedServerId(server) !== null ? "sqlserver" : null;
  /* #12527: with no remembered height the placeholder holds the engine's usual extra chip too, and an engine nothing has named holds SQL Server's. */
  const height = rememberedHeaderHeight(server);
  const pendingEngine = height === null ? knownEngine || "sqlserver" : knownEngine;
  const whySlot = el("div", { class: "server-why" }, lastCard.has(server) ? [] : [metricBandsPending(pendingEngine, isRememberedReason(server), height === null)]);
  /* #12486: a tile detail that wraps makes the band taller than its tile count, so the slot's minimum is the height the server's last band drew. */
  if (!lastCard.has(server)) holdHeaderHeight(whySlot, height);
  /* The database filter's button (#5245): placed once the card is known, because the card says which engine this is and which
     id the choice is stored under. */
  const dbSlot = el("span", { class: "db-filter-slot" });
  const head = el("div", { class: "page-head" }, [
    el("a", { href: storeHash("#/fleet"), text: "← Fleet" }),
    el("span", { class: "server-title" }, [dot, title]),
    badgeSlot,
    engineSlot,
    el("div", { class: "spacer" }),
    rangeControl(),
    dbSlot,
  ]);

  /* The bar and the note share one slot because both are decided by the same card. */
  /* #11930: the slot holds the tab bar's height (and the tab note's, for a tab that always has one) while the card that names the tabs is awaited.
     #12568: a server remembered as PostgreSQL reserves the note its own registry gives the tab.
     #12588: the note's reserve is the height it last drew for the tab and engine, and one line on a first visit. */
  const rememberedPg = isRememberedPostgres(server);
  const noteLine = tabAlwaysHasNote(tabId, rememberedPg);
  const tabsSlot = el("div", { class: "subtabs-slot" + (noteLine ? " with-note" : "") }, [loadingStrip()]);
  if (noteLine) holdNoteHeight(tabsSlot, rememberedNoteHeight(noteHeightKey(tabId, rememberedPg)));
  /* The notice for a carried-over range this tab reads only part of (reachNoteText), between the tab bar and the panels. */
  reachSlot = el("div", { class: "reach-note-slot" });
  if (!keep && !inPlace) {
    gridNode = el("div", { class: "panel-grid" });
    /* #7534: a half-width panel with no partner on its row takes the whole row, whatever tab it is on and whichever panels hide. */
    keepLonePanelsWide(gridNode);
  }
  if (inPlace) {
    /* The grid is not detached: replacing only the pieces around it keeps its panels' scroll positions and the reader's place. */
    keepScroll(() => replaceNodes(main, shellNodes, [head, whySlot, tabsSlot, reachSlot]));
  } else {
    mount(main, [head, whySlot, tabsSlot, reachSlot, gridNode]);
  }
  shellNodes = [head, whySlot, tabsSlot, reachSlot];
  /* #12734: the badges and the database button land with the card and can wrap the range control onto a second line, so the head holds the height it last drew
     at this viewport width (a width it never drew at holds nothing). Unlike the head's own width, it does not change when the page gains a vertical scrollbar. */
  if (!lastCard.has(server)) holdHeaderHeight(head, rememberedHeaderHeightAt(headHeightKey(server), pageWidth()));

  /* Seen this server before? Then its engine is already known and the page paints now — no loading strip, and
     the tab's panels start fetching in this tick, which is what keeps the 60s poll and a sub-tab click feeling
     like they did before the tab set had a question to answer. */
  const remembered = lastCard.get(server);
  let painted = null;
  /* The offline state the painted panels were built with (ctx.offline), so a fresh card that flips it repaints them. */
  let paintedOffline = false;
  /* #8554: true while the panels and the tab bar on screen are the default set's, drawn before the card arrived (#11969). */
  let beforeCard = false;
  if (remembered) {
    fillServerHead(title, dot, badgeSlot, engineSlot, whySlot, remembered.card, remembered.reason, remembered.heading);
    fillDatabaseFilter(dbSlot, server, remembered.card);
    painted = paintTabsKeeping(keep, tabsSlot, server, tabId, remembered.card, inPlace);
    paintedOffline = serverIsOffline(server);
  } else if (!isPoll && mayStartBeforeCard(server, tabId)) {
    /* The fleet roll-up of a big store takes a second or more, and the panels' reads need only the route's server. The card says
       which tab set the server has, so the reads start on the SQL Server tabs, the set an unclaimed server has always had, and the
       card's arrival below keeps those panels when it agrees, or draws the right set when it does not. */
    painted = startPanelsBeforeCard(server, tabId, tabsSlot);
    beforeCard = true;
  }

  /* /api/fleet is fetched again only to place a server this page has no card for yet, or on the poll's real
     refresh — a plain sub-tab click (isPoll false) with a remembered card reuses it instead of re-downloading
     the whole 66-81KB roll-up for one ~1.5KB card (#4190). The synchronous paint above already put that
     reused card on screen, so skipping the fetch here changes nothing about what a tab click shows; it only
     stops asking the store for an answer this page already has until the poll asks again. */
  /* #6310: a remembered card is reused for a tab click only while it is young. The charts re-read on every click, so an old card
     kept the header tiles (Deadlocks 0) behind a chart that already showed the event, for as long as the poll was slow or off. */
  if (!remembered || isPoll || rememberedCardIsStale(remembered, Date.now())) {
    loadServerCard(server, (card, reason, found) => {
      /* A newer render has started since this fetch went out — everything below writes module state or mounts
         into nodes this render no longer owns, so the only correct thing to do with a stale answer is drop it. */
      if (generation !== renderGeneration) return;
      holdHeaderHeight(head, null);

      /* #12019: a fleet read that gave no card, or none for this route, ends the wait for the header tiles, so the place held for them goes. Tiles already drawn stay.
         #12486: only a route that names no server forgets the stored height. A failed read says nothing about this server, so the height stays for the next visit. */
      if (!card) {
        const held = whySlot.firstChild;
        if (held && held.classList && held.classList.contains("pending")) {
          mount(whySlot, []);
          if (found && (found.kind === "none" || found.kind === "ambiguous")) dropHeaderHeight(whySlot, server);
          else holdHeaderHeight(whySlot, null);
        }
      }

      /* #8741: the fleet answered, and no one server answers to the route's name. The read API refuses or guesses on such a name,
         so the page says so and reads nothing, rather than drawing panels under a header it cannot fill. */
      if (found && (found.kind === "none" || found.kind === "ambiguous")) {
        forgetHeaderHeight(headHeightKey(server));
        lastCard.delete(server);
        showUnknownServer(tabsSlot, gridNode, dot, unknownServerText(server, found));
        beforeCard = false;
        return;
      }

      /* #8741: the name matched one server only in part (or in another letter case). Open the page by that server's own name, as the
         sidebar does: the card is kept under the new name so the render that follows paints at once, and the link is replaced, not
         pushed, so Back does not return to the partial name. */
      if (card && found && !found.canonical && found.kind !== "failed") {
        const exactName = cardRouteName(card);
        if (exactName && exactName !== server) {
          lastCard.set(exactName, { card, reason, heading: found.heading, at: Date.now() });
          rememberEngine(exactName, isPostgresTarget(card));
          rememberReason(exactName, !!reason);
          rememberServerId(exactName, card.server_id);
          rememberEngineEdition(exactName, card.engine_edition);
          const next = storeHash("#/server/" + encodeURIComponent(exactName)) + (tabId ? "/" + encodeURIComponent(tabId) : "");
          if (typeof history !== "undefined" && history.replaceState) history.replaceState(null, "", next);
          /* #9220: the panels started on the route's partial name read the same one server the exact name does (the read API resolves a name by
             the rule resolveFleetCard mirrors), so when they agree with the card they are the right reads and the render under the exact name
             adopts them: app.js's route() does not end the page's reads for it, and renderServer keeps the grid. Without this the new render
             aborted the batch in flight and sent every panel read again. A card that changes the tab set or the offline wording, or a range
             waiting on the catalog, still draws afresh as before. The hold lives for the synchronous dispatch only. */
          const tabKey = tabId || "";
          /* The custom range is held by route name, and the panels in flight read the one held under the partial name. The render under the
             exact name reads its own, so the range moves with the rename (the exact name takes it, the partial name lets go), on the
             restart path too. The batch in flight agrees only when the exact name will read the same range: the partial name's own, or,
             with none held there, no range held under the exact name either (it would read that one, where the batch read the preset). */
          const partialRange = customRanges.get(server);
          const sameRange = !!partialRange || !customRanges.has(exactName);
          if (partialRange) {
            customRanges.set(exactName, partialRange);
            customRanges.delete(server);
          }
          const agrees = beforeCard && !!painted && serverTabsFor(card) === painted && !(serverIsOffline(exactName) && current.tab && current.tab.readsOffline === true)
            && !!gridNode && gridKey === server + "|" + tabKey && !catalogWaits.has(server) && sameRange;
          if (agrees) {
            renameHold = { from: server, to: exactName, tabKey };
            if (gridOwner) gridOwner.server = exactName;
          }
          try {
            window.dispatchEvent(new Event("hashchange"));
          } finally {
            renameHold = null;
          }
          return;
        }
      }

      if (card) {
        lastCard.set(server, { card, reason, heading: found.heading, at: Date.now() });
        rememberEngine(server, isPostgresTarget(card));
        rememberReason(server, !!reason);
        rememberServerId(server, card.server_id);
        rememberEngineEdition(server, card.engine_edition);
      }
      fillServerHead(title, dot, badgeSlot, engineSlot, whySlot, card, reason, found.heading);
      if (card) rememberBandHeight(whySlot, server);
      fillDatabaseFilter(dbSlot, server, card);
      if (card && !isDatabaseFilterOpen()) rememberHeaderHeightAt(headHeightKey(server), head.offsetHeight, pageWidth());

      /* Repaint only when there is nothing painted yet, when the fresh card chooses a DIFFERENT registry —
         the two registries are module constants, so that comparison is exact — or when it flips the server's online
         state on a tab that words something by it (readsOffline), which the panels were built with (ctx.offline: the poll where a
         server first goes stale painted them from the remembered, still-online card). Any other tab keeps its panels and the reads
         in flight, whatever the card says about the server being online (#9220). A null card never repaints over a painted page: a fleet read that
         failed says nothing about which engine this server runs, and it leaves lastCard, so the online state, as it was. */
      if (!painted || (card && serverTabsFor(card) !== painted) || (serverIsOffline(server) !== paintedOffline && current.tab && current.tab.readsOffline === true)) {
        painted = paintTabsKeeping(keep && !painted, tabsSlot, server, tabId, card, inPlace);
        paintedOffline = serverIsOffline(server);
      } else if (beforeCard) {
        /* The card agrees with the set the panels were started on (#8554): draw the tab bar and notes again for the card, and read nothing again.
           #9220: a card that says the server is offline agrees too, unless the tab words something by it (readsOffline), so a stale server's
           first visit no longer aborts the reads in flight and sends each of them again. */
        painted = paintTabsKeeping(true, tabsSlot, server, tabId, card, inPlace);
        paintedOffline = serverIsOffline(server);
      } else {
        paintedOffline = serverIsOffline(server);
      }
      beforeCard = false;
    });
  }
}

/* #9220: set for the one synchronous hashchange that moves a partial route name to the card's own name while the panels started on the
   partial name are still in flight. `from` and `to` are the two route names and `tabKey` the tab. */
let renameHold = null;

/** True while the page is moving a first visit from a partial route name to the server's own name and keeps the panel reads it has out,
 *  so the router must not end the page's reads for that one route change (#9220). */
export function holdsRenamedServerRoute() {
  return renameHold !== null;
}

/** True once, for the render the rename above asked for: it is the same server and tab, and the grid on screen is the one the partial
 *  name started, so its reads are kept and its grid is adopted (#9220). */
function takeRenamedBatch(server, tabId) {
  const hold = renameHold;
  if (!hold || hold.to !== server || hold.tabKey !== (tabId || "") || !gridNode || gridKey !== hold.from + "|" + hold.tabKey) return false;
  renameHold = null;
  const started = dataStarts.get(hold.from);
  if (started && !dataStarts.has(server)) dataStarts.set(server, started);
  return true;
}

/** Whether the page may start a server's panel reads before its fleet card arrives (#8554). Not for a server this browser has seen as
 *  PostgreSQL (its tab set is the other one), not for a tab only the PostgreSQL set has, and not while a database filter is saved and
 *  this browser does not know the server's id: a filter is keyed by the card's server id, so reads sent without it would be the
 *  unfiltered ones. The one fleet roll-up that gate waits for is the server's own store's, never the other stores' (#8554). */
function mayStartBeforeCard(server, tabId) {
  if (isRememberedPostgres(server)) return false;
  /* A saved filter is looked up by the card's server id. With the id this browser remembered for the server the filter is known now, so the
     reads leave with it (or without one, when none is saved for it). With no remembered id the filter cannot be told from the route, and the
     reads wait for the card of this server's own store, as before. */
  if (hasDatabaseFilter() && rememberedServerId(server) === null) return false;
  return !tabId || serverTabsFor(null).some((t) => t.id === tabId);
}

/** Draw the tab bar, its note and the tab's panels on the default tab set for a server with no card yet (#8554, #11969). A card that
 *  agrees changes nothing on screen, and one that does not swaps the bar and the panels together. Returns the registry the panels
 *  were built from. */
function startPanelsBeforeCard(server, tabId, tabsSlot) {
  return paintTabs(tabsSlot, server, tabId, null);
}

/* paintTabs, leaving the panels the previous render drew in place when `keep`. The flag is raised only for this one
   paint and always lowered after it, so a render that never paints (a failed fleet read) cannot leave it set for the
   next Apply or preset redraw to swallow. */
function paintTabsKeeping(keep, tabsSlot, server, tabId, card, inPlace = false) {
  keepGrid = keep;
  refreshInPlace = inPlace;
  try {
    return paintTabs(tabsSlot, server, tabId, card);
  } finally {
    keepGrid = false;
    refreshInPlace = false;
  }
}

/** Whether the grid on screen is the one for this server and tab and is still part of the page, so a poll can refresh it in place (#6933). */
function gridPageIsShown(main, server, tabId) {
  if (!gridNode || gridKey !== server + "|" + (tabId || "") || !shellNodes.length) return false;
  const kids = Array.from(main.children);
  return kids.includes(gridNode) && shellNodes.every((n) => kids.includes(n));
}

/** Put the tab bar, its note and its panels on the page for a card, and return the registry that card chose. */
function paintTabs(tabsSlot, server, tabId, card) {
  const tabs = serverTabsFor(card);
  const tab = findServerTab(tabId, tabs);
  current = { server, tab };
  gridKey = server + "|" + (tabId || "");
  /* #11981: the card's arrival paints the tab bar again over the one drawn before it. The note slot, and the note in it, stay the same nodes
     when the note's text is unchanged (showTabNote), so the grid under them does not move. */
  if (!tabNoteSlot || tabNoteSlot.parentNode !== tabsSlot) {
    tabNoteSlot = el("div", { class: "tab-note-slot" });
    tabNoteKey = null;
  }
  showTabNote(tabNoteSlot, tab, tabReach());
  mount(tabsSlot, [subtabBar(server, tab, tabs), tabNoteSlot]);
  tabNotePostgres = isPostgresTarget(card);
  settleNoteHeight(tabsSlot, tabNoteSlot, tab, tabNotePostgres);
  /* A card whose registry draws no note for a tab it does not mark as always noted gives up the room the slot held for one before the card arrived. */
  if (card && !tabNoteSlot.firstChild && !tabAlwaysHasNote(tab.id, tabNotePostgres, serverIsAurora(server))) releaseNoteHeight(tabsSlot);
  redrawPanels();
  return tabs;
}

/* The two slots the tab's reach decides: its note (which names how far back the page shows) and the carried-over-range notice. */
let tabNoteSlot = null;
/* What the note in tabNoteSlot says (its text and the hover text behind its info mark), so the same note is not drawn again. */
let tabNoteKey = null;

/** Put the tab's note in `slot`, unless the note already there says the same: that node stays where it is (#11981). True when the note was drawn again. */
function showTabNote(slot, tab, reach) {
  const note = tabNote(tab, reach, serverIsAurora(current.server));
  const master = masterFiguresNote(tab, current.server);
  const key = (note ? note.textContent + "\u0000" + (tab.noteInfo || "") : "") + (master ? "\u0000" + master.textContent : "");
  if (key === tabNoteKey) return false;
  tabNoteKey = key;
  mount(slot, [note, master]);
  return true;
}

/* The tabs that show figures of the master database on an Azure SQL Database server added without a database name (#13667). Blocking holds the
   lock waits, File I/O and I/O Trends hold tempdb, and Activity holds the performance counters. */
const MASTER_FIGURE_TABS = new Set(["overview", "waits", "cpu", "memory", "blocking", "io", "iotrends", "activity"]);

/** The strip that says so, in the card's own words, or null. */
function masterFiguresNote(tab, server) {
  const card = lastCard.get(server)?.card;
  if (card?.master_figures !== true || !MASTER_FIGURE_TABS.has(tab.id)) return null;
  const strip = captionStrip(card.master_figures_line);
  const detail = card.master_figures_note;
  strip.appendChild(el("span", { class: "info-tip", tabindex: "0", role: "img", title: detail, "aria-label": detail, text: " \u24d8" }));
  return strip;
}

/* The engine of the registry that drew the tab on screen, which keys its note's remembered height. */
let tabNotePostgres = false;

/** #12588: the key the height of a tab's note is remembered under, by the engine of the registry that draws the tab. */
export function noteHeightKey(tabId, postgres) {
  return (postgres ? "postgres/" : "sqlserver/") + tabId;
}

/** #12588: holds `px` as the height the slot reserves for the tab note. With no height held the slot reserves the one line its CSS names. */
export function holdNoteHeight(slot, px) {
  if (!px) return;
  slot.style.setProperty("--tab-note-height", px + "px");
  heldNoteSlots.add(slot);
}

/* The slots holding a note height now: a release touches the style of these only. */
const heldNoteSlots = new WeakSet();

/** #12588: gives up the slot's reserve for a note, the held height and the `with-note` class, so a tab that draws no note keeps no room for one. */
function releaseNoteHeight(slot) {
  dropHeldNoteHeight(slot);
  slot.className = slot.className.replace(/\s*\bwith-note\b/, "");
}

/** #12588: drops the height the slot held for the note, so the drawn note's own content sets the slot's height and a resize that rewraps it leaves no gap. */
function dropHeldNoteHeight(slot) {
  if (slot && heldNoteSlots.delete(slot)) slot.style.removeProperty("--tab-note-height");
}

/** #12588: remembers the height the tab's note drew, so the next visit reserves that height before the card arrives and a note that drew differently replaces
 *  it, and drops the slot's held height. A tab that drew no note forgets its height. A height that is not one (no layout, past the cap) is not remembered. */
export function settleNoteHeight(tabsSlot, noteSlot, tab, postgres) {
  dropHeldNoteHeight(tabsSlot);
  const key = noteHeightKey(tab.id, postgres);
  if (!noteSlot.firstChild) {
    forgetNoteHeight(key);
    return;
  }
  const px = Math.round(noteSlot.offsetHeight);
  if (isNoteHeight(px)) rememberNoteHeight(key, px);
}

let reachSlot = null;

/** Show the reach the catalog gave the tab on screen: the picker's longest choice, the tab note's number and the carried-over-range
 *  notice. Run on every redraw and again when the catalog arrives. */
function applyTabReach() {
  const tab = current.tab;
  if (!tab || !current.server) return;
  const reach = tabReach();
  if (rangePicker && rangePicker.reachHours() !== reach) {
    rangePicker.setReach(reach);
    offerReach(rangePicker);
  }
  if (tabNoteSlot && showTabNote(tabNoteSlot, tab, reach)) settleNoteHeight(tabNoteSlot.parentNode, tabNoteSlot, tab, tabNotePostgres);
  showRangeNotes();
}

/* What the range picker does not say: a range cut to the tab's reach, and the last drawn range's own caveat (rangeContext). */
let rangeNote = null;
function showRangeNotes() {
  if (reachSlot) mount(reachSlot, [reachNoteText(), rangeNote].filter(Boolean).map((t) => noticeStrip(t)));
}

/** (Re)fill the panel grid for the current server + tab at the current range. No refetch of anything else. */
function redrawPanels() {
  writeAddressRange();
  if (!gridNode || !current.tab || !current.server) return;

  /* Before the keepGrid return: a poll that keeps the panels still built a new picker, which needs its reach and its note. */
  applyTabReach();
  applySampleNote();

  if (keepGrid) {
    keepGrid = false;
    return;
  }
  const inPlace = refreshInPlace;
  refreshInPlace = false;
  if (cancelRefresh) {
    cancelRefresh();
    cancelRefresh = null;
  }

  /* A range longer than the common reach cannot be read until the tab's reach is known (it may take the whole range, or only the
     last 7 days of it), so the panels wait for the catalog rather than read twice. A held range within the common reach reads now. */
  if (!catalogsRead.has(current.server) && !catalogGaveUp.has(current.server) && heldSpanMs() > DEFAULT_REACH_HOURS * HOUR_MS) {
    const server = current.server;
    if (inPlace) return;
    if (panelAbort) panelAbort.abort();
    mount(gridNode, [loadingStrip()]);
    /* A range change or the 60 second refresh during the wait lands here again: it keeps the loading strip and adds no second wait, or
       two redraws would run when the catalog arrives and send the panels' reads twice (#5562 review r2 L2). The one redraw reads the
       tab and range held at that moment, so a change made during the wait is read once. */
    if (catalogWaits.has(server)) return;
    catalogWaits.add(server);
    serverCatalog(server).catch(() => null).then((catalog) => {
      catalogWaits.delete(server);
      if (catalog) catalogsRead.set(server, catalog);
      else catalogGaveUp.add(server);
      if (server === current.server) redrawPanels();
    });
    return;
  }

  /* Every redraw replaces the whole panel grid — a fresh render (poll tick or sub-tab click), or the range
     picker choosing a new window for the SAME tab — so it starts a whole new batch of panel reads and the
     PREVIOUS batch's, if still pending, are now for nobody. #4191: aborting them here is what stopped the
     Config tab's audit_config from running twice concurrently — the old batch is cancelled instead of left to
     finish. setPanelSignal (panels.js) is how renderPanel picks this up without build() or table()/stat()/
     line() threading a signal through every call — see its own comment. */
  if (panelAbort) panelAbort.abort();
  panelAbort = new AbortController();
  setPanelSignal(panelAbort.signal);

  applyDatabaseFilter();
  /* #6793: the batch's signal rides in the tab's ctx too, for the tab files that read `ctx.signal` (the memory-grant charts, the overview strips,
     the recommendations list, the clerk and named trend draws). Without it each of them read on no signal on this page. */
  const range = rangeContext();
  rangeNote = range.note || null;
  showRangeNotes();
  const owner = { server: current.server };
  gridOwner = owner;
  const nodes = current.tab.build(current.server, { ...range, offline: serverIsOffline(current.server), aurora: serverIsAurora(current.server), placeholderData: serverPlaceholderData(current.server), signal: panelAbort.signal, serverId: () => cardServerId(owner.server) });
  /* #11848: a tab drawn from placeholders (lazy-panels.js) starts a panel's read when the panel comes within a screen height of the viewport.
     The first draw of the grid, and a range, filter or tab change, start the ones near at once and the rest as they come near. */
  if (hasLazyPanels(nodes)) {
    if (inPlace) cancelRefresh = refreshLazyGrid(gridNode, nodes);
    else {
      mount(gridNode, nodes);
      cancelRefresh = watchLazyGrid(gridNode);
    }
  } else if (inPlace) cancelRefresh = refreshGridInPlace(gridNode, nodes);
  else mount(gridNode, nodes);
}

/* The page's database filter (#5245), set before every panel redraw the way the custom range is: the chosen names for the card's
   id, or none for a PostgreSQL server (no filter there), a server whose card is not known yet, and a server with no choice. The
   card's id keys the choice, not the route's name, so a rename keeps it. */
function applyDatabaseFilter() {
  const card = current.server ? (lastCard.get(current.server) || {}).card : null;
  /* #8554: before the card is in, the id this browser remembered for the server stands in for it. */
  const id = card ? card.server_id : current.server ? rememberedServerId(current.server) : null;
  const databases = (!card || !isPostgresTarget(card)) && id ? getDatabaseFilter(id) : [];
  setActiveDatabaseFilter({ server: current.server, databases });
}

/* The database filter's button in the page head: none for a PostgreSQL card; for no card (a fleet read that failed on the first
   paint) a disabled "Databases: unavailable" and no filter. A poll whose fleet read failed keeps the control it has. */
function fillDatabaseFilter(slot, server, card) {
  if (isPostgresTarget(card)) {
    mount(slot, []);
    return;
  }
  if (!card || !card.server_id) {
    if (!lastCard.has(server)) mount(slot, databaseFilterUnavailable());
    return;
  }
  mount(slot, databaseFilterControl({ serverId: card.server_id, server, onApply: redrawPanels }).node);
}

/* The sub-tab bar — the web port of ViewerServerTab.xaml's TabControl. Real <a href> links, not click handlers,
   so a tab can be middle-clicked, bookmarked and shared; the hash router does the rest. */
function subtabBar(server, active, tabs) {
  return el(
    "nav",
    /* A SQL Server server has more tabs than fit at 1400 px; .subtabs wraps the strip onto a second row so every tab stays readable
       (a scrolling strip showed the last one, "Recommendations", cut off with nothing to say it scrolls). */
    { class: "subtabs", role: "tablist", "aria-label": "Server sections" },
    tabs.map((t) =>
      el("a", {
        class: "subtab" + (t.id === active.id ? " active" : ""),
        href: storeHash("#/server/") + encodeURIComponent(server) + "/" + t.id,
        role: "tab",
        "aria-selected": t.id === active.id ? "true" : "false",
        text: t.label,
      })
    )
  );
}

/** The time-range picker (time-range-picker.js): the short presets, the calendar periods, a typed range and a date pick, in the
 *  browser's zone, the zone every time on this page uses. Changing it redraws the panels in place, exactly like the fleet page's
 *  sort. A range longer than the tab's reads take (tabReach) is greyed out with the reason. */
function rangeControl() {
  const server = current.server;
  const saved = customRanges.get(server);
  const picker = timeRangePicker({
    spec: saved ? saved.spec : relativeSpec(pageHours * HOUR_MS),
    reachHours: tabReach(null, server),
    reachMessage: (hours) => "This tab reads up to " + reachText(hours) + ".",
    label: "Time range",
    onChange: (spec) => {
      if (holdSpec(server, spec, Date.now()) == null) redrawPanels();
    },
  });
  rangePicker = picker;
  return el("div", { class: "range-control" }, [el("span", { text: "Range" }), picker.node]);
}

/* The picker on screen, so the tab on screen can tell it how often its data is collected (#5562 R3). */
let rangePicker = null;

/** The "collected every N minutes" note for the tab on screen (#5562 R3). Each tab declares its main collector (`collector` in
 *  server-tabs.js); the server's catalog gives that collector's ACTUAL interval (a per-server schedule row over the fleet's over the
 *  shipped default) as `collector_interval_minutes`. The picker shows the note when the chosen span holds fewer than 3 samples at that
 *  interval, and never widens the range. A tab with no single main collector, or a catalog that cannot be read, shows no note. */
function applySampleNote() {
  const picker = rangePicker;
  const tab = current.tab;
  const server = current.server;
  if (!picker) return;
  if (!tab || !server) {
    picker.setSampleInterval(null);
    return;
  }
  /* The same catalog answer gives the tab its reach (M4) and its collector's interval (R3), so it is read for every tab. */
  serverCatalog(server).then((catalog) => {
    if (catalog) catalogsRead.set(server, catalog);
    if (picker !== rangePicker || tab !== current.tab || server !== current.server) return;
    applyTabReach();
    picker.setSampleInterval(tab.collector ? collectorIntervalFromCatalog(catalog, tab.collector) : null);
  }).catch(() => {
    /* A catalog that cannot be read shows no note (#5562 review r1 L2) and leaves the common reach; the next tab or range change asks again. */
    if (picker === rangePicker) picker.setSampleInterval(null);
  });
}

/** The length of the range the reader holds for the server on screen, in milliseconds (the preset, or the custom range's span). */
function heldSpanMs(nowMs = Date.now()) {
  const custom = current.server ? customRanges.get(current.server) : null;
  const resolved = custom ? resolveSpec(custom.spec, nowMs, browserZone()) : null;
  return resolved && resolved.ok ? resolved.range.spanMs : pageHours * HOUR_MS;
}

/* This server's fleet card, plus the reason sentence the fleet's worst-first ranking computed for it. ONE
 * /api/fleet read serves both jobs the page has for it — the header's band and reason, and the engine the tab
 * set is chosen by — because two callers of the same endpoint on one page render is a second request nobody
 * asked for.
 *
 * `onCard` is ALWAYS called, card or not. A fleet read that failed, and a server name the fleet does not carry,
 * still have to get tabs; a null card is "no engine claim", which serverTabsFor answers with the SQL Server
 * registry, exactly as this page behaved before it could ask. */
function loadServerCard(server, onCard) {
  (async () => {
    const res = await apiGetFleet();
    if (res.kind !== "data") return onCard(null, null, { kind: "failed" });

    /* A roll-up with no cards at all is a store that has not built its fleet yet, not proof that this server is unknown: like a failed
       read it leaves the page as it is. */
    if (!(res.data.cards || []).length) return onCard(null, null, { kind: "failed" });
    const found = resolveFleetCard(res.data.cards, server);
    const card = found.card;
    /* The reason belongs to the RANKING, not to the card, so it travels as its own value rather than being
       stapled onto the card object — and a server outside the ranking has none, which stays a null here
       rather than becoming a sentence invented in the browser. */
    const ranked = (res.data.worst_servers || []).find((w) => (card ? w.server_id === card.server_id : w.display_name === server));
    onCard(card, ranked && ranked.reason ? ranked.reason : null, { ...found, heading: headingOf(res.data.cards, card) });
  })();
}

/** The fleet card a route's server name answers to (#8741), by the rule the read API resolves a server_name with
 *  (ServerNameMatcher.Match, a read): a single exact storage name, then every card whose storage or display name equals the name
 *  ignoring case, then every card whose storage or display name contains it. One card answers; none is "none"; several is "ambiguous"
 *  and carries them. `kind` is "exact" or "partial" for an answer, and `canonical` is true when the name is already the card's own
 *  storage or display name (no link rewrite). */
export function resolveFleetCard(cards, name) {
  const want = String(name == null ? "" : name).trim();
  if (!want) return { kind: "none", card: null, matches: [] };
  const lower = want.toLowerCase();
  const has = (value, test) => typeof value === "string" && test(value.toLowerCase());
  const one = (kind, list) => ({ kind, card: list[0], matches: list, canonical: list[0].server_name === name || list[0].display_name === name });
  const many = (list) => ({ kind: "ambiguous", card: null, matches: list });

  const bySame = cards.filter((c) => c.server_name === want);
  if (bySame.length === 1) return one("exact", bySame);
  const byStored = cards.filter((c) => has(c.server_name, (v) => v === lower));
  if (byStored.length === 1) return one("exact", byStored);

  const exact = cards.filter((c) => has(c.server_name, (v) => v === lower) || has(c.display_name, (v) => v === lower));
  if (exact.length === 1) return one("exact", exact);
  if (exact.length > 1) return many(exact);

  const partial = cards.filter((c) => has(c.server_name, (v) => v.includes(lower)) || has(c.display_name, (v) => v.includes(lower)));
  if (partial.length === 1) return one("partial", partial);
  if (partial.length > 1) return many(partial);
  return { kind: "none", card: null, matches: [] };
}

/** The heading of a card's page: its display name, with the address when another card has the same one. Null when there is no card or no name. */
function headingOf(cards, card) {
  if (!card || !card.display_name) return null;
  const named = distinctLabels(cards.map((c) => ({ card: c, label: c.display_name, address: c.server_name })));
  return named.find((o) => o.card === card).label;
}

/** The route name a card is opened by from the sidebar and the fleet page: its storage name, else its display name. */
function cardRouteName(card) {
  return card.server_name || card.display_name;
}

/** Replace the page's panels with the not-found sentence (#8741) and stop the reads that are out. Nothing is read for the name after this:
 *  `current` is emptied, so a range or poll redraw has no server to read for. */
function showUnknownServer(tabsSlot, grid, dot, text) {
  if (panelAbort) panelAbort.abort();
  setPanelSignal();
  current = { server: null, tab: null };
  gridKey = "";
  dot.className = "dot";
  if (grid) mount(grid, []);
  mount(tabsSlot, el("div", { class: "strip error", role: "alert", text }));
}

/** The sentence for a route name that no single server answers to (#8741). The page draws it in place of the panels. */
function unknownServerText(name, found) {
  if (found.kind !== "ambiguous") return "No monitored server is named \"" + name + "\". Open one from the sidebar or the Fleet page.";
  const names = found.matches.slice(0, 5).map((c) => c.display_name || c.server_name);
  const more = found.matches.length > names.length ? " and " + (found.matches.length - names.length) + " more" : "";
  return "\"" + name + "\" matches " + found.matches.length + " monitored servers (" + names.join(", ") + more + "). Open one from the sidebar or the Fleet page.";
}

/* The server header's title, status dot, band badge, engine badge and the WHY beneath them, all from the card above.
 *
 * The band word alone is not an answer. `Warning` has three unrelated causes — a genuine metric breach, a server
 * awaiting its first collection, and a collector error — so a badge reading "Warning" with no way to ask why is
 * the #2422 report rebuilt on a new surface, which is exactly what #2429 fixed on the desktop by attaching the
 * card's own metric rows. Nothing shown here is derived in the browser (R1): the per-metric severity chips are
 * rendered by fleet.js's own metricBands so there is one implementation rather than two, the reason is the same
 * sentence the fleet page shows, and the engine is the token the store recorded. A server outside the ranking
 * gets the chips and no sentence, because inventing one here is the second derivation this comment refuses. */
export function fillServerHead(title, dot, badgeSlot, engineSlot, whySlot, card, reason, heading) {
  if (!card) return;

  /* The title names the server the way the sidebar and the pickers do: by display name, with the address when two servers share it (headingOf).
     The route, the sidebar link and every /api/read call keep the KEY (for an Azure SQL Database that is
     "host:database"), so only the words on screen change. A card with no display name leaves the key already
     in the heading. */
  if (heading) title.textContent = heading;

  /* #7726: the unreachable-since reason has no seconds; the card's connect_down_since has them, so the strip prints the tile's own time. */
  const sinceOpts = { minutes: true, since: card.connect_down_since || null };
  dot.className = "dot " + bandClass(card.band);
  mount(
    badgeSlot,
    el("span", { class: "badge " + bandClass(card.band), text: card.status || card.band, title: reason ? localizeIsoText(reason, sinceOpts) : null })
  );

  /* The engine badge is the answer to "why does this server have six tabs and that one twelve". Only a card
     that made a claim gets one: an unstamped engine renders no badge rather than one reading "SQL Server",
     because the tabs it gets are a default, not a finding — which is why the SERVER sends null there rather
     than a description of the absence. The wording is MonitoredEngineKind's, not this file's (R1). */
  if (card.engine_description) {
    mount(engineSlot, [el("span", { class: "badge engine", text: card.engine_description })]);
  }

  mount(whySlot, [
    reason ? el("div", { class: "server-reason " + bandClass(card.band), text: localizeIsoText(reason, sinceOpts) }) : null,
    /* current.server is the server this render drew (set at the top of renderServer), so a redraw of the same server keeps its open tiles. */
    clampTileDetails(metricBands(card), undefined, openTilesFor(current.server)),
  ]);
  holdHeaderHeight(whySlot, null);
}

/* The header slots holding a height now: a release touches only these. */
const heldHeaderSlots = new WeakSet();

/** #12486, #12734: holds `px` as the slot's minimum height while the card loads, or releases the hold for null. The band's hold ends when fillServerHead
 *  draws the band. The page head's ends when the fleet read answers, whatever it says: the answer callback releases it before anything else. */
export function holdHeaderHeight(slot, px) {
  if (px) {
    slot.style.minHeight = px + "px";
    heldHeaderSlots.add(slot);
  } else if (heldHeaderSlots.delete(slot)) {
    slot.style.minHeight = "";
  }
}

/** #12486: ends the hold for a route that names no server and forgets the height, so the next visit holds none. */
function dropHeaderHeight(slot, server) {
  holdHeaderHeight(slot, null);
  forgetHeaderHeight(server);
}

/** #12486: remembers the height the band drew, except while a tile is open: its list makes the band taller than the next load draws it. */
export function rememberBandHeight(slot, server) {
  if (openTilesFor(server).size === 0) rememberHeaderHeight(server, slot.offsetHeight);
}

/** #12734: the name the page head's height is remembered under, kept apart from the band's height of the same server. */
export function headHeightKey(server) {
  return "page-head|" + server;
}

/** #12734: the viewport width in whole pixels (0 with no window), the width the page head's remembered height is keyed on. */
function pageWidth() {
  return typeof window !== "undefined" ? window.innerWidth : 0;
}
