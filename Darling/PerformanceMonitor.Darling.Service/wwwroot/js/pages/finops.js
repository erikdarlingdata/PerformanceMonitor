/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * FinOps page: a server picker, a sub-tab strip and a body. The page is the web port of the desktop viewer's
 * FinOps tab. Route: #/finops, #/finops/{server} and #/finops/{server}/{tab}; the server and the tab id ride in
 * the hash so a view is deep-linkable and survives the shell poll, which re-renders the whole route.
 *
 * Each sub-tab lives in its own file under pages/finops/ and exports `tab = { id, label, build(server, ctx) }`; ctx is `{ signal }`, the AbortSignal that
 * cancels the tab's reads when the page redraws.
 * The registry below is the one place the twelve are named, in the desktop tab strip's order, so a tab's own
 * file is the only thing a tab ever changes. The browser derives no band, score or percentage threshold: a tab
 * shows what the read returned.
 *
 * The server choice is also kept in localStorage ("finops.server") for a bare #/finops visit. Server Inventory is
 * fleet-wide: the picker stays visible on that tab and its build ignores the choice.
 */

import { storeHash, el, mount, readTool, onPageLeave, loadingStrip, errorStrip, emptyStrip, noticeStrip } from "../util.js";
import { setPanelSignal } from "../panels.js";
import { peekSession } from "../views-api.js";
import { showPageWhenSettled, dropWaitingSwap } from "../refresh-in-place.js";
import { distinctLabels, orderServers } from "../server-order.js";
import { isPostgresRow } from "./finops/gate.js";
import { tab as utilization } from "./finops/utilization.js";
import { tab as database_resources } from "./finops/database-resources.js";
import { tab as storage_growth } from "./finops/storage-growth.js";
import { tab as locking } from "./finops/locking.js";
import { tab as database_sizes } from "./finops/database-sizes.js";
import { tab as version_store } from "./finops/version-store.js";
import { tab as optimization } from "./finops/optimization.js";
import { tab as high_impact } from "./finops/high-impact.js";
import { tab as application_connections } from "./finops/application-connections.js";
import { tab as server_inventory } from "./finops/server-inventory.js";
import { tab as index_analysis } from "./finops/index-analysis.js";
import { tab as recommendations } from "./finops/recommendations.js";

/** The sub-tabs, in the desktop FinOps tab strip's order. */
export const FINOPS_TABS = [
  utilization,
  database_resources,
  storage_growth,
  locking,
  database_sizes,
  version_store,
  optimization,
  high_impact,
  application_connections,
  server_inventory,
  index_analysis,
  recommendations,
];

const SERVER_KEY = "finops.server";
const TAB_KEY = "finops.tab";

let renderGeneration = 0;
/* #7393: a poll builds the next page while the old one is still on screen, so a render owns one controller per build and the module
   tracks which build is where. `liveAbort` is the page on screen: its reads, its listeners and the panel signal stay alive until a
   newer page really replaces it. `stagedAbort` is the build a poll has waiting. `listAbort` is the server list read of the newest
   render. A controller is aborted when its page leaves the screen, or when its build is dropped without ever reaching it. */
let liveAbort = null;
let stagedAbort = null;
let listAbort = null;
let host = null;
/* #6793: leaving the page (route() calls beginPageScope) aborts its panel reads and clears the shared panel signal, which would
   otherwise stay aborted for the next page that renders panels (panels.js keeps it as module state). */
onPageLeave(() => {
  if (host) dropWaitingSwap(host);
  [liveAbort, stagedAbort, listAbort].forEach((c) => {
    if (c) c.abort();
  });
  setPanelSignal();
});
/* The page on screen is about to be replaced by something that is not a build: end its reads and drop the build a poll has waiting. */
function endBuilds() {
  if (host) dropWaitingSwap(host);
  [liveAbort, stagedAbort].forEach((c) => {
    if (c) c.abort();
  });
  liveAbort = stagedAbort = null;
  setPanelSignal();
}
/* The last list_servers rows, so a hashchange paints in the same tick and only the poll re-reads them. */
let lastRows = null;

function storedGet(key) {
  try {
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}

function storedSet(key, value) {
  try {
    localStorage.setItem(key, value);
  } catch {
    /* storage unavailable: the hash still carries the choice */
  }
}

function findTab(id) {
  return FINOPS_TABS.find((t) => t.id === id) || FINOPS_TABS[0];
}

function hashFor(server, tabId) {
  return storeHash("#/finops/" + encodeURIComponent(server) + "/" + tabId);
}

/** The server rows list_servers returned, whichever envelope shape carried them. */
function serverRows(data) {
  if (Array.isArray(data)) return data;
  if (data && Array.isArray(data.servers)) return data.servers;
  return [];
}

/**
 * Put the server on screen into the address (#5565). A bare #/finops, or a server with no tab, names no server in the
 * hash, and the table filters are kept per route, so a filter set while one server was shown would also apply to
 * whichever server a later bare visit opens on. Rewriting the address to the server and sub-tab form with replaceState
 * (no hashchange, no history entry) gives every server its own filters. Returns the hash now in force.
 */
export function pinFinopsHash(server, tabId) {
  const target = hashFor(server, tabId);
  if (typeof location !== "undefined" && location && location.hash !== target && typeof history !== "undefined" && history && typeof history.replaceState === "function") {
    try {
      history.replaceState(history.state, "", target);
    } catch {
      /* an address that cannot be rewritten leaves the page as it was */
    }
  }
  return target;
}

function tabBar(server, active) {
  return el(
    "nav",
    { class: "subtabs", "aria-label": "FinOps sections" },
    FINOPS_TABS.map((t) =>
      el("a", {
        class: "subtab" + (t.id === active.id ? " active" : ""),
        href: hashFor(server, t.id),
        "aria-current": t.id === active.id ? "page" : null,
        text: t.label,
      })
    )
  );
}

/** #8095: the one line the page shows above its tabs when the server list holds no SQL Server target. */
export const ONLY_POSTGRES_LINE = "Most FinOps tabs need a SQL Server target, and this store has none. Cost Savings and Optimization also cover Aurora and RDS PostgreSQL.";

function serverPicker(rows, server, tabId) {
  const sel = el(
    "select",
    { class: "range-select-inline finops-server-select", "aria-label": "Server" },
    distinctLabels(rows.map((r) => ({ value: r.server_name, label: r.display_name || r.server_name, postgres: isPostgresRow(r) })))
      .map((o) => el("option", { value: o.value, text: o.label + (o.postgres ? " (PostgreSQL)" : "") }))
  );
  sel.value = server;
  sel.addEventListener("change", () => {
    storedSet(SERVER_KEY, sel.value);
    location.hash = hashFor(sel.value, tabId);
  });
  return el("label", { class: "range-control" }, [el("span", { text: "Server" }), sel]);
}

/**
 * Resolve the hash or stored value to a registry row, by key or by display name. When neither matches, the first row in
 * the sidebar's order that is not PostgreSQL, because most FinOps panels read SQL Server data and a first visit opening
 * on a PostgreSQL target showed a page of "not collected"; the first row only when every target is PostgreSQL.
 * Everything downstream (select value, build, storage, tab links) continues with the row's server_name.
 */
function resolveRow(rows, wanted) {
  return rows.find((r) => r.server_name === wanted)
    || rows.find((r) => r.display_name === wanted)
    || rows.find((r) => !isPostgresRow(r))
    || rows[0];
}

function sameServers(a, b) {
  return a.length === b.length && a.every((r, i) => r.server_name === b[i].server_name && r.display_name === b[i].display_name);
}

/**
 * @param {HTMLElement} main
 * @param {string} [server] server key (or display name) from the hash; falls back to the stored choice, then the first server
 * @param {string} [tabId] sub-tab id from the hash; an unknown or absent id resolves to the first tab
 * @param {object} [opts] `{ poll: true }` when this call is the shell poll's refresh (see renderServer)
 */
export function renderFinops(main, server, tabId, opts) {
  const isPoll = !!(opts && opts.poll === true);
  const generation = ++renderGeneration;
  const active = findTab(tabId || storedGet(TAB_KEY));
  const wanted = server || storedGet(SERVER_KEY);

  host = main;
  /* The previous render's server list read is moot. Its page is NOT aborted here: it stays on screen, with its signal, until a newer page replaces it. */
  if (listAbort) listAbort.abort();
  const listController = listAbort = new AbortController();

  const paint = (rows) => {
    const controller = new AbortController();
    const head = el("div", { class: "page-head" }, [el("h2", { text: "FinOps" })]);
    const body = el("div", { class: "finops-body" });
    const row = resolveRow(rows, wanted);
    const chosen = row.server_name;
    storedSet(SERVER_KEY, chosen);
    storedSet(TAB_KEY, active.id);
    /* Before the sub-page builds, so the filter keys of its tables carry the server. */
    pinFinopsHash(chosen, active.id);
    head.appendChild(el("div", { class: "spacer" }));
    head.appendChild(serverPicker(rows, chosen, active.id));
    setPanelSignal(controller.signal);
    /* #8095: a store whose every target is PostgreSQL has nothing for most of these tabs to show. Said once here, above the panels that each
       say "not collected" for their own data, so the page reads as one fact about the store rather than twelve separate gaps. */
    const onlyPostgres = rows.length > 0 && rows.every(isPostgresRow);
    mount(body, [
      onlyPostgres ? noticeStrip(ONLY_POSTGRES_LINE) : null,
      tabBar(chosen, active),
      el("div", { class: "finops-panel" }, [active.build(chosen, { signal: controller.signal, postgres: isPostgresRow(row), onlyPostgres })]),
    ]);
    /* #7393: the tab's panels read as they build. A poll over the same server and tab leaves the page on screen and swaps the new one
       in once its reads have drawn, so a grid the reader scrolled down keeps its place. Anything else paints at once. The page on screen
       keeps its signal until the swap lands (onShown), and a build that never lands is aborted (onDropped), so the reads and the
       listeners (Locking's Escape key) of the page the reader is using are never ended by a build that is only waiting. */
    stagedAbort = controller;
    showPageWhenSettled(main, "finops|" + chosen + "|" + active.id, [head, body], isPoll, {
      onShown: () => {
        const prior = liveAbort;
        liveAbort = controller;
        if (stagedAbort === controller) stagedAbort = null;
        setPanelSignal(controller.signal);
        if (prior && prior !== controller) prior.abort();
      },
      onDropped: () => {
        if (stagedAbort === controller) stagedAbort = null;
        controller.abort();
      },
    });
    /* Still waiting: a panel the reader's next control builds on the page on screen takes that page's signal, not the waiting build's. */
    if (stagedAbort === controller) setPanelSignal(liveAbort ? liveAbort.signal : undefined);
  };

  /* Every render, poll included, paints from the cache in the same tick: that rebuilds the tab's panels,
     which is how the open tab refreshes its data. The server list is re-read only when there is no cache or on a poll. */
  const hit = lastRows !== null && (!server || lastRows.some((r) => r.server_name === server || r.display_name === server));
  const hadCache = hit;
  if (hit) paint(lastRows);
  else {
    endBuilds();
    mount(main, [el("div", { class: "page-head" }, [el("h2", { text: "FinOps" })]), el("div", { class: "finops-body" }, [loadingStrip("Loading servers")])]);
  }

  const needFetch = !hit || isPoll;
  if (!needFetch) return;

  (async () => {
    const res = await readTool("list_servers", {}, listController.signal);
    if (generation !== renderGeneration) return;
    const body = main.querySelector(".finops-body");
    const show = (node) => {
      /* A failed re-read on a poll says nothing about the painted page: keep it and the cache. */
      if (hadCache) return;
      lastRows = null;
      if (body) mount(body, node);
    };
    /* An empty registry is a definite answer, not a failed read: drop the cache and the painted page's reads. A scoped session's
       empty list is its grant, which says nothing about the registry, so the sentence names the scope. */
    const showEmpty = () => {
      lastRows = null;
      endBuilds();
      if (body) mount(body, emptyStrip(peekSession()?.scoped ? "No servers are in this token's scope." : "No servers are registered yet."));
    };
    /* A read the page left (#6793) or a signed-out session says nothing about the registry: keep the cache and the painted page. */
    if (res.kind === "aborted" || res.kind === "auth") return;
    if (res.kind === "error") return show(errorStrip(res.message));
    const rows = res.kind === "data" ? orderServers(serverRows(res.data)) : [];
    if (rows.length === 0) return showEmpty();
    const unchanged = hadCache && lastRows !== null && sameServers(lastRows, rows);
    lastRows = rows;
    if (!unchanged) {
      paint(rows);
    }
  })();
}
