/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * #6386: "Run live now" on the Active Queries panel. It queues the same fetch_active_queries command the desktop viewer's Current Active
 * Queries queues (POST /api/active-queries/live), polls the command (GET /api/active-queries/live/{id}) until the service has read the
 * running requests from the monitored server, and draws them in the stored snapshot's own columns. A read-only seat sees the list-only note and no control (the
 * server answers 403 to it anyway, so this is the affordance layer, never the enforcement); a store login that cannot queue the command sees
 * the note that says where to read it instead.
 */

import { el, mount, apiGet, apiWrite, listOnlyNote, noticeStrip, noticeStripWithDetail, getActiveDatabaseFilter, localTime } from "../util.js";
import { serverFields } from "./page-server.js";
import { getSession } from "../views-api.js";
import { VIZ, getPanelSignal } from "../panels.js";
import { canReachPage } from "../refresh-in-place.js";

const POLL_MS = 1000;
/* The desktop viewer waits 60 s for the service (which caps the SQL read at about 30 s); a little more here for the first poll. */
const GIVE_UP_MS = 75 * 1000;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** The service serializes the collector's row as PascalCase; the grid's columns are the stored read's snake_case. */
export function snakeKey(name) {
  return String(name).replace(/([a-z0-9])([A-Z])/g, "$1_$2").toLowerCase();
}

/* #7573: the monitor's own sessions, by the one rule every read uses: a program name that begins with "PerformanceMonitor" (the match ignores case), never a missing one. */
function isMonitorProgram(row) {
  const name = row && typeof row.ProgramName === "string" ? row.ProgramName : "";
  return name.toLowerCase().startsWith("performancemonitor");
}

/** The grid rows for a finished read: each running request with snake_case keys and the read's own time as its collection_time.
 *  The monitor's own sessions are left out unless the page's Monitor statements switch asks for them (#7573). */
export function liveRows(result, includeMonitor = false) {
  const rows = (result && Array.isArray(result.rows) ? result.rows : []).filter((row) => includeMonitor || !isMonitorProgram(row));
  return rows.map((row) => {
    const out = { collection_time: result.fetchedAtUtc };
    for (const [key, value] of Object.entries(row || {})) out[snakeKey(key)] = value;
    return out;
  });
}

/** The rows and the status line for one finished read, under the database filter of now (#13644). Names match exactly, as the stored
 *  grid's read matches them (#13444). */
function liveView({ result, includeMonitor, server }) {
  const filter = getActiveDatabaseFilter();
  const picked = filter && filter.server === server ? filter.databases : null;
  const kept = liveRows(result, includeMonitor);
  const rows = picked ? kept.filter((row) => picked.includes(row.database_name)) : kept;
  const hidden = rows.length < kept.length;
  /* #13661: the databases of an Azure SQL Database server the read has no rows of. */
  const notRead = result && result.note ? " " + result.note : "";
  const text = rows.length
    ? rows.length + (rows.length === 1 ? " running request" : " running requests") + " read live, kept for about an hour."
    : (hidden ? "No user requests running in the picked databases" : notRead ? "Nothing is running in the databases that were read" : "Nothing is running on this server")
      /* A refresh or a new filter draws a kept read again, so an empty list names the time of the read. */
      + (result && result.fetchedAtUtc ? " as of " + localTime(result.fetchedAtUtc) : "") + ".";
  return {
    rows,
    text: text + notRead + (hidden ? " Requests in other databases are left out." : "") + (rows.length === 0 && !includeMonitor ? " The monitor's own statements are left out." : ""),
  };
}

function refusalText(res) {
  if (res.status === 0) return res.message || "The request did not reach the service.";
  if (res.status === 403 && !(res.body && res.body.error)) return "This account has read-only access, so it cannot run a live read.";
  const body = res.body && typeof res.body === "object" ? res.body : {};
  return body.error || "The service refused the request (HTTP " + res.status + ").";
}

/**
 * Queue a live read and wait for it. Returns { ok, message, result } where `result` is the service's own answer (rows, fetchedAtUtc).
 */
export async function runLiveActiveQueries(server, serverId) {
  const queued = await apiWrite("POST", "/api/active-queries/live", serverFields(server, serverId));
  if (queued.expired) return { ok: false, message: "Your session has expired. Sign in again." };
  if (queued.status !== 202 || !queued.body || queued.body.command_id == null) {
    return { ok: false, message: refusalText(queued) };
  }
  const id = queued.body.command_id;
  const started = Date.now();
  while (Date.now() - started < GIVE_UP_MS) {
    await sleep(POLL_MS);
    const r = await apiGet("/api/active-queries/live/" + id);
    if (r.kind === "data" && r.data && r.data.finished) {
      const result = r.data.result || {};
      if (r.data.status === "failed") {
        return { ok: false, message: result.error || r.data.result_status || "The service could not read the live active queries." };
      }
      return { ok: true, message: "", result };
    }
  }
  return { ok: false, message: "The service did not return the live active queries in time. It may still be reading: try again." };
}

export const LIVE_UNAVAILABLE_SHORT = "Run live now is not available.";

/** The note for a store login that cannot queue the read. A managed store always can; a store brought along may need its roles script run again. */
export function liveUnavailableNote(managedStore) {
  return managedStore === true
    ? listOnlyNote(true, "the live read cannot be queued from this page", "To read the active queries live")
    : LIVE_UNAVAILABLE_SHORT + " The store login in postgres.webConnectionString cannot queue a live read. " +
      "Run provision-roles.sql (from Darling/tools in the project's GitHub repository) against the store as its owner, then reload, or use the Viewer's Current Active Queries.";
}

/** The note a read-only seat sees where the Run live now button would be: the same sentence every list-only page gives that seat
 *  (util.js listOnlyNote), so the advice to use the Viewer's Current Active Queries is on the page, not only in the banner's hover text. */
export function liveReadOnlyNote(session) {
  return listOnlyNote(session.managed_store === true, "the live read cannot be queued from this page", "To read the active queries live", session.admin_writes_off === true);
}

/* #6386: what the page says for each server, kept here and not in the elements. The server page replaces its whole panel grid on every
   auto-refresh tick (every 60 s by default, 30 s if the operator picks it), which is shorter than a read may take (GIVE_UP_MS), so the
   read's last words and its lock must outlive the bar that started it: collector-run.js keeps the same state for the same reason. */
/* Servers with a read in flight, so a rebuilt bar comes up with its button off instead of queueing a second read (the store refuses it with DL409). */
const running = new Set();
/* The bars of every server. Each is held weakly by its slot, and its parts through the slot, so a bar the page drops is freed (#13107). */
const barSlots = new Set();
const barOf = new WeakMap();
/* The status text and the finished rows for each server. */
const shown = new Map();

/* The server's bars a read still reports to: the one on the page, and one a refresh has waiting to go on it (#13128). */
function reachableBars(server) {
  const reachable = [];
  for (const ref of [...barSlots]) {
    const slot = ref.deref();
    const bar = slot && barOf.get(slot);
    if (!bar || !canReachPage(slot, bar.built)) barSlots.delete(ref);
    else if (bar.server === server) reachable.push(bar);
  }
  return reachable;
}

function notify(server) {
  for (const bar of reachableBars(server)) bar.button.disabled = running.has(server);
}

/* Draw what is known for the server into one bar. */
function drawBar(bar) {
  const known = shown.get(bar.server) || { text: "", rows: [] };
  const state = known.read ? liveView(known.read) : known;
  bar.button.disabled = running.has(bar.server);
  bar.status.textContent = state.text;
  mount(bar.output, state.rows.length ? [VIZ.table({ rows: state.rows }, { rowsKey: "rows", columns: bar.columns })] : []);
}

function say(server, text, read) {
  shown.set(server, { text, rows: [], read });
  reachableBars(server).forEach(drawBar);
}

/**
 * The "Run live now" block for the Active Queries panel. `columns` are the stored grid's columns. A read-only seat gets the list-only note and no button.
 * `serverId` gives the id of the card on screen, or null while there is none.
 */
export function activeQueriesLiveBar(server, columns, includeMonitor, serverId) {
  const slot = el("div", { class: "active-live" }, []);
  slot.style.gridColumn = "1 / -1";
  /* The probe takes this render's abort signal (taken now, the panel signal moves on), so a render the next tick replaced does not leave it running. */
  const signal = getPanelSignal();
  (async () => {
    const session = await getSession();
    if (!session) return;
    /* A seat that cannot edit gets the note and never a button or the availability probe (the server answers 403 to a queue from it); a failed probe also arrives as can_edit false and draws nothing. */
    if (!session.can_edit) {
      if (session.probe_failed === true) return;
      mount(slot, [noticeStrip(liveReadOnlyNote(session))]);
      slot.dataset.status = "read-only";
      return;
    }
    const avail = await apiGet("/api/active-queries/live/available", signal);
    if (avail.kind !== "data" || !avail.data) return;
    if (avail.data.can_queue !== true) {
      mount(slot, [noticeStripWithDetail(LIVE_UNAVAILABLE_SHORT, liveUnavailableNote(avail.data.managed_store === true))]);
      slot.dataset.status = "unavailable";
      return;
    }
    const status = el("div", { class: "muted", role: "status" }, []);
    const output = el("div", {}, []);
    const button = el(
      "button",
      {
        type: "button",
        class: "btn",
        title: "Queries the requests running on this server now.",
      },
      ["Run live now"]
    );
    button.addEventListener("click", async () => {
      if (running.has(server)) return;
      running.add(server);
      notify(server);
      say(server, "Reading the running requests now...");
      try {
        const outcome = await runLiveActiveQueries(server, serverId ? serverId() : null);
        if (!outcome.ok) {
          say(server, "Not read: " + outcome.message);
          return;
        }
        say(server, "", { result: outcome.result, includeMonitor, server });
      } finally {
        running.delete(server);
        notify(server);
      }
    });
    /* #7416: the sentence says what the button does, then how long
       the result stays: until a live read made more than an hour later replaces it, or retention removes it first. */
    const note = el("p", { class: "muted" }, [
      "Queries the monitored server once. The result is kept for about an hour.",
    ]);
    mount(slot, [el("div", { class: "run-row" }, [button, note]), status, output]);
    slot.dataset.status = "ready";
    const bar = { server, built: signal, button, status, output, columns };
    barOf.set(slot, bar);
    reachableBars(server);
    barSlots.add(new WeakRef(slot));
    /* Only the new bar: a new grid in the bar on the page would lose the reader's scroll position. */
    drawBar(bar);
  })();
  return slot;
}
