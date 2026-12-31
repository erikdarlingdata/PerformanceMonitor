/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Fleet Sweeps page (#3466, lane 3) — the sweep-with-memory timeline from GET /api/sweeps. The API is
 * PRE-JUDGED: every band, transition, liveness verdict and would-have-paged row was computed and PERSISTED by
 * the sweep engine, and this page only renders the documents (R1 — no threshold is re-derived here). Three
 * honesty rules the render carries, because they are the feature's own contracts:
 *   - The MUTE HEADER shows on every sweep taken under alerts_enabled: false, and the would-have-paged ledger
 *     renders whenever the document carries one — INCLUDING empty ("muted, and nothing would have paged" is a
 *     statement the operator is owed). The mute silences the alert engine, never this page.
 *   - QUIET IS NOT CLEAN: a sweep with instruments_alive: false looks DIFFERENT — a red banner on the
 *     document, a red edge + badge on its timeline row — never a green sweep with a footnote.
 *   - The diff is the point: verdicts render previous band beside band, and a first sweep says
 *     "no previous sweep" rather than implying a quiet history.
 * The viewing span is user-configurable, DEFAULT HOURLY (the owner's ruling); the sweep CADENCE is read from
 * get_alert_settings' fleet_sweep group for display only — the Settings window and the alert-settings write
 * tool own that knob, and this page has no write affordance at all.
 */

import { countWord } from "../plain-text.js";
import { el, mount, apiGet, readTool, loadingStrip, errorStrip, emptyStrip, replyStrip, localTime, relTime, parseUtc, rollupTextId,
         fmtInt, fmtMb, fmtMs, fmtPct, fmtBool, fmtText, bandClass, disclosure, localizeIsoText } from "../util.js";
import { gridTable } from "../panels.js";
import { pageRangePicker, windowOfSpec } from "../page-range.js";
import { relativeSpec } from "../time-range.js";
import { showPageWhenSettled } from "../refresh-in-place.js";
import { getSession, peekSession } from "../views-api.js";
import { serverNamesForRows } from "../server-names.js";

/* The watch-item state vocabulary — the label each FleetSweepWatchStateMachine state owes an operator. The
   KEYS are the machine's own constants; Darling.Tests.FleetSweepWebFeedTests parses THIS OBJECT and compares
   it key-by-key against those constants (the ALERT_STATE_LABELS parity idiom), so the store, the wire and
   this render cannot drift into three vocabularies. */
export const SWEEP_WATCH_STATE_LABELS = {
  pending: "Pending",
  open: "Open",
  carried: "Carried",
  closed: "Closed",
};

/* The viewing span is the shared time range picker's (#5562). 1 hour is the DEFAULT by the owner's ruling ("configurable
   spans of time though, default hourly") - at the shipped hourly cadence that lands the page on the newest sweep, and the
   wider spans are the way into history. The timeline read takes whole hours back from an end (hours, as_of) with no row
   cap, so a shorter or finished range is fetched as the whole hours and trimmed to the exact pair in timelineSweeps. */
const DEFAULT_SPAN_HOURS = 1;

/* Page state persists across the 60s refresh (the fleet page's module-level rule): the chosen span, the
   selected sweep (null = latest), and whether the watch table is showing closed history. */
let sweepSpec = relativeSpec(DEFAULT_SPAN_HOURS * 3600000);
let selectedSweepId = null;
let watchStateShown = null; // null = the open + carried default view; "closed" etc. on request

/* The store host card's last successfully fetched payload (#4214 round-1 review): a poll tick replays this
   instead of re-fetching — see renderStoreHost below for why. null until the first successful fetch. */
let lastStoreHostPayload = null;

export async function renderSweeps(main, opts) {
  const detailBox = el("div", {});
  const timelineBox = el("div", {});
  const watchBox = el("div", {});
  const storeHostBox = el("div", {});
  const cadenceMeta = el("div", { class: "meta", text: "" });

  const nodes = [
    el("div", { class: "page-head" }, [
      el("h2", { text: "Fleet Sweeps" }),
      el("div", { class: "spacer" }),
      spanControl(),
      cadenceMeta,
    ]),
    detailBox,
    el("h3", { class: "section-title", text: "Timeline" }),
    timelineBox,
    el("h3", { class: "section-title", text: "Watch items" }),
    watchBox,
    el("h3", { class: "section-title", text: "Store host" }),
    storeHostBox,
  ];

  /* Independent sections load in parallel; each degrades alone (the triage page's rule). */
  renderCadence(cadenceMeta);
  renderDetail(detailBox);
  renderTimeline(timelineBox, detailBox);
  renderWatchItems(watchBox);
  renderStoreHost(storeHostBox, opts);
  /* #7393: the sections draw as their reads return. A poll leaves the page on screen and swaps this one in once every section has drawn,
     so a grid the reader scrolled down keeps its place. */
  showPageWhenSettled(main, "sweeps", nodes, !!(opts && opts.poll === true));
}

/* ─────────────────────────── the cadence display (read-only) ─────────────────────────── */

/* The effective cadence, read from the same get_alert_settings the Settings window edits. Display only:
   the web feed reads the knob, it never writes it (lane 2's V124 owns the writes). */
async function renderCadence(meta) {
  /* The alert settings are outside a scoped seat's reads; the cadence line is left out rather than asked for and refused. */
  if (peekSession()?.scoped) return;
  const res = await readTool("get_alert_settings", {});
  const fs = res.kind === "data" && res.data ? res.data.fleet_sweep : null;
  if (!fs) return;
  meta.textContent = fs.enabled
    ? "sweeps every " + fmtInt(fs.interval_minutes) + " min"
    : "sweeps off, fleet_sweep.enabled is false";
}

function spanControl() {
  const { picker } = pageRangePicker({
    read: "get_sweep_reports",
    spec: sweepSpec,
    label: "Timeline span",
    /* The sweep feed is the monitoring tool's own, fed by no collector, so there is no "collected every N minutes" note. */
    useCatalogInterval: false,
    onChange: (spec) => {
      sweepSpec = spec;
      const mainNode = document.getElementById("main");
      if (mainNode) renderSweeps(mainNode);
    },
  });
  return el("div", { class: "sort-control" }, [el("span", { text: "Span" }), picker.node]);
}

/* The sweeps the held range covers, from the whole-hours fetch: those swept at or before its end and at or after its start. */
export function timelineSweeps(sweeps, w) {
  if (!w) return sweeps;
  return sweeps.filter((s) => {
    const t = Date.parse(s.swept_at);
    return !Number.isFinite(t) || (t >= w.startMs && t <= w.endMs);
  });
}

/* ─────────────────────────── the sweep document ─────────────────────────── */

/* The newest read of each detail box: an answer for an earlier pick is dropped. */
const detailReads = new WeakMap();

async function renderDetail(box) {
  const read = {};
  detailReads.set(box, read);
  mount(box, loadingStrip("Loading sweep…"));
  /* sweep_id arrives as a JSON STRING (#3487): the ids are tick-scale, ~70x past
     Number.MAX_SAFE_INTEGER, so a JSON number here had already been rounded by JSON.parse and this
     fetch asked for a neighbor that was never recorded. The string rides this page's existing code
     unchanged: the concat below concatenates it verbatim, the timeline's active check compares it
     strictly against a value only ever assigned from s.sweep_id (like with like), and the
     no-previous-sweep test is previous_sweep_id == null, which a non-empty string never satisfies.
     Nothing on this page does arithmetic on an id, and the timeline's order is the API's own
     (by swept_at) — keep it that way: an id is a name here, not a number. */
  const [res, nameOf] = await Promise.all([
    apiGet(selectedSweepId != null ? "/api/sweeps/" + selectedSweepId : "/api/sweeps/latest"),
    serverNamesForRows(),
  ]);
  if (detailReads.get(box) !== read) return;
  if (res.kind === "error") {
    if (res.status === 404) {
      /* Absence is not a fault: no sweep yet (fresh install / engine off), or a selected sweep that
         retention has pruned. The API's own sentence says which. */
      mount(box, emptyStrip(res.message + " Sweeps appear once fleet_sweep.enabled is on and the next one runs."));
      return;
    }
    mount(box, errorStrip(res.message));
    return;
  }

  mount(box, sweepDocument(res.data, nameOf));
}

/** Bands come out of the daily-summary calculator ("Healthy"/"Warning"/"Critical"/"No Data"); "No Data" is
    not a CSS-safe class name and renders in the neutral Unknown treatment. */
function sweepBandClass(band) {
  return bandClass(band === "No Data" ? "Unknown" : band);
}

function sweepDocument(d, nameOf) {
  const report = d.report && typeof d.report === "object" ? d.report : {};
  const nodes = [];

  nodes.push(el("div", { class: "sweep-doc-head" }, [
    el("h3", { text: "Sweep at " + localTime(d.swept_at) }),
    el("span", { class: "meta", text: "span " + localTime(d.span_start) + " → " + localTime(d.span_end) }),
    d.previous_sweep_id == null
      ? el("span", { class: "badge band-Offline", text: "no previous sweep" })
      : null,
  ]));

  /* THE MUTE HEADER — the muted-mode contract: the state is stated on every sweep so it cannot fade from
     operator memory, and the ledger below is what silence cost. */
  if (!d.alerts_enabled) {
    nodes.push(el("div", { class: "sweep-banner muted-sweep", role: "status" }, [
      el("span", { class: "glyph", text: "⊘" }),
      el("span", { text: "Alert delivery was off for this sweep. Would have paged, below, lists what would have been sent." }),
    ]));
  }

  /* QUIET IS NOT CLEAN — a sweep that could not prove its instruments must LOOK different. role=alert:
     this is the render of a loud failure, never a footnote on a green page. */
  if (!d.instruments_alive) {
    nodes.push(el("div", { class: "sweep-banner instruments-dead", role: "alert" }, [
      el("span", { class: "glyph", text: "✕" }),
      el("span", { text: "This sweep could not confirm its data sources were working, so a quiet result proves nothing. See the details below." }),
    ]));
  }

  if (report.post_restart_window) {
    nodes.push(el("div", { class: "strip notice", role: "status" },
      ["This sweep ran just after a service restart. Stale servers are not counted as outages unless they were already offline before it."]));
  }

  /* The header tiles: counts the document already carries. Built through ONE closure with the number
     aria-describedby-tied to its label — the #3031/#3045 wiring the fleet and AG rollups carry, deduped
     per render so the ids stay stable across the poll. */
  const fleet = report.fleet || {};
  const bands = fleet.bands || {};
  const watch = report.watch || {};
  const whp = Array.isArray(d.would_have_paged) ? d.would_have_paged : null;
  const usedIds = new Set();
  const tile = (value, label, extraClass) => {
    const lblId = rollupTextId(label, "lbl", usedIds);
    return el("div", { class: "tile" + (extraClass ? " " + extraClass : "") }, [
      el("div", { class: "num", text: String(value), "aria-describedby": lblId }),
      el("div", { class: "lbl", id: lblId, text: label }),
    ]);
  };
  nodes.push(el("div", { class: "sweep-tiles" }, [
    tile(fmtInt(d.servers_reported) + " / " + fmtInt(d.servers_expected), "servers reported"),
    ...Object.keys(bands).sort().map((b) =>
      tile(fmtInt(bands[b]), b, "sweep-tile-" + sweepBandClass(b))),
    tile(fmtInt(count(watch.opened)) + " / " + fmtInt(count(watch.closed)), "watch opened / closed"),
    whp ? tile(fmtInt(whp.length), "would have paged", whp.length ? "sweep-tile-band-Critical" : null) : null,
  ]));

  /* #7669: the two pages answer different questions, and a reader who sees one server in two bands needs to be told which is which. */
  nodes.push(el("div", { class: "sweep-line meta", text: "A band covers what happened in the sweep's span. Fleet Overview shows the state now." }));

  /* Changes since the previous sweep — the diff is the feature's acceptance test, so it leads. */
  const changes = report.changes || {};
  const verdicts = Array.isArray(d.verdicts) ? d.verdicts : [];
  const transitions = asArray(changes.band_transitions).map((t) => ({ ...t, server_id: transitionServerId(t, verdicts) }));
  nodes.push(el("h4", { class: "sweep-section", text: "Changes since previous sweep" }));
  if (report.no_previous_sweep) {
    nodes.push(emptyStrip("First sweep, so there is nothing to compare."));
  } else if (!transitions.length && !count(changes.new_servers) && !count(changes.departed_servers)) {
    nodes.push(emptyStrip("No band changes, arrivals or departures since the previous sweep."));
  } else {
    if (transitions.length) {
      nodes.push(sweepGrid("transitions", [
        serverColumn(nameOf),
        bandColumn("from", "From"),
        bandColumn("to", "To"),
        { key: "reason", label: "Reason", wrap: true, localizeText: true, display: (t) => t.reason || "—" },
      ], transitions));
    }
    for (const [label, list] of [["New servers", changes.new_servers], ["Departed servers", changes.departed_servers]]) {
      const names = asArray(list);
      if (names.length) {
        nodes.push(el("div", { class: "sweep-line", text: label + ": " + names.join(", ") }));
      }
    }
  }

  /* The would-have-paged ledger — rendered whenever the document carries one (every master-off sweep),
     empty included: the operator sees what silence cost, or that it cost nothing. */
  if (whp) {
    nodes.push(el("h4", { class: "sweep-section", text: "Would have paged" }));
    nodes.push(whp.length
      ? sweepGrid("would-have-paged", [
          serverColumn(nameOf),
          { key: "family", label: "Family" },
          evidenceColumn(),
        ], whp)
      : emptyStrip("Nothing would have paged."));
  }

  /* Per-server verdicts: previous band beside band, reason for every non-Healthy card. */
  nodes.push(el("h4", { class: "sweep-section", text: "Per-server verdicts" }));
  nodes.push(verdicts.length
    ? sweepGrid("verdicts", [
        serverColumn(nameOf),
        bandColumn("previous_band", "Previous", (v) => v.previous_band || "—"),
        bandColumn("band", "Band", (v) => v.band, (v) => v.band_changed),
        { key: "reason", label: "Reason", wrap: true, localizeText: true, display: (v) => v.reason || "—" },
      ], verdicts)
    : emptyStrip("This sweep carries no per-server verdicts."));

  /* The instrument-liveness block, rendered honestly: the verdict, its counters, and every note the
     engine wrote about what it could and could not judge. */
  const liveness = d.instrument_liveness && typeof d.instrument_liveness === "object" ? d.instrument_liveness : {};
  nodes.push(el("h4", { class: "sweep-section", text: "Did monitoring keep running?" }));
  nodes.push(livenessBlock(d, liveness));

  return el("div", { class: "sweep-doc card" + (d.instruments_alive ? "" : " instruments-dead") }, nodes);
}

/* #7562: the rows of the liveness table, in words for a person. */
export function livenessRows(d, lv) {
  if (lv.scope === "service") {
    return [
      ["Collector service", d.instruments_alive ? "Instruments running" : "The service reported an instrument problem"],
      ["Scope", "Server lists and totals are limited to this token's tags. Service health describes the shared collector."],
    ];
  }
  const rows = [];
  rows.push(["Answer", d.instruments_alive ? "Yes, alerts and collection were running" : "No, something stopped", d.instruments_alive ? "sev-Healthy" : "sev-Critical"]);
  rows.push(["Service started", localTime(lv.service_started_at)]);
  if (lv.baseline_reset) rows.push(["Service restart", "The service restarted, so this sweep cannot tell whether alerts kept running"]);
  rows.push(["Alert checks run", fmtInt(lv.alert_passes_total)
    + (lv.alert_passes_previous != null ? " (previous sweep " + fmtInt(lv.alert_passes_previous) + ")" : " (no earlier count to compare)")
    + (lv.alert_passes_advancing === true ? ", still counting up" : lv.alert_passes_advancing === false ? ", not counting up" : "")]);
  rows.push(["Alert checks that could not read", fmtInt(lv.alert_read_failures_total)]);
  return rows;
}

function livenessBlock(d, lv) {
  const rows = livenessRows(d, lv);

  const faults = asArray(lv.server_read_faults);
  const notes = asArray(lv.notes);
  return el("div", { class: "liveness-block" }, [
    table(["Check", "Result"], rows.map((r) => [
      cellText(r[0]),
      el("td", { class: r[2] || null, text: r[1] }),
    ])),
    faults.length
      ? el("div", { class: "sweep-line sev-Critical", text: countWord(faults.length, "server read fault") + ": "
          + faults.map((f) => f.server + " (" + f.error + ")").join("; ") })
      : null,
    notes.length
      ? el("ul", { class: "liveness-notes" }, notes.map((n) => el("li", { text: localizeIsoText(String(n)) })))
      : null,
  ]);
}

/* ─────────────────────────── the timeline ─────────────────────────── */

async function renderTimeline(box, detailBox) {
  mount(box, loadingStrip("Loading timeline…"));
  const w = windowOfSpec(sweepSpec) || windowOfSpec(relativeSpec(DEFAULT_SPAN_HOURS * 3600000));
  const res = await apiGet("/api/sweeps?hours=" + w.hours + (w.asOf ? "&as_of=" + encodeURIComponent(w.asOf) : ""));
  if (res.kind === "error") return mount(box, errorStrip(res.message));

  const sweeps = timelineSweeps((res.data && res.data.sweeps) || [], w);
  if (!sweeps.length) {
    mount(box, emptyStrip("No sweeps in this span. Widen it, or check that fleet_sweep.enabled is on. A gap here is a missed sweep, see the service log."));
    return;
  }

  mount(box, el("div", { class: "sweep-timeline" }, sweeps.map((s) => timelineRow(s, box, detailBox))));
}

function timelineRow(s, box, detailBox) {
  const report = s.report && typeof s.report === "object" ? s.report : {};
  const bands = (report.fleet && report.fleet.bands) || {};
  const watch = report.watch || {};
  const whpCount = count(report.would_have_paged);
  const active = selectedSweepId === s.sweep_id;

  /* A sweep that could not prove its instruments LOOKS different in the list too — a red edge and a
     badge, so the timeline cannot read as an unbroken row of green documents. */
  const cls = "sweep-row" + (s.instruments_alive ? "" : " instruments-dead") + (active ? " active" : "");

  let row;
  const select = () => {
    selectedSweepId = s.sweep_id;
    box.querySelectorAll(".sweep-row").forEach((r) => r.classList.remove("active"));
    row.classList.add("active");
    renderDetail(detailBox);
  };
  row = el("div", {
    class: cls,
    onActivate: select,
  }, [
    el("span", { class: "sweep-time", text: localTime(s.swept_at), title: relTime(s.swept_at) }),
    s.instruments_alive ? null : el("span", { class: "badge band-Critical", text: "INSTRUMENTS DEAD" }),
    s.alerts_enabled ? null : el("span", { class: "badge band-Warning", text: "MUTED" }),
    el("span", { class: "sweep-cell", text: fmtInt(s.servers_reported) + "/" + fmtInt(s.servers_expected) + " reported" }),
    el("span", { class: "sweep-cell" },
      Object.keys(bands).sort().map((b) =>
        el("span", { class: "sweep-band-chip " + sweepBandClass(b), text: bands[b] + " " + b }))),
    count(watch.opened) ? el("span", { class: "sweep-cell sev-Warning", text: "+" + count(watch.opened) + " watch" }) : null,
    count(watch.closed) ? el("span", { class: "sweep-cell sev-Healthy", text: "−" + count(watch.closed) + " watch" }) : null,
    whpCount ? el("span", { class: "sweep-cell sev-Critical", text: whpCount + " would have paged" }) : null,
  ]);
  return row;
}

/* ─────────────────────────── the watch-item worklist ─────────────────────────── */

async function renderWatchItems(box) {
  mount(box, loadingStrip("Loading watch items…"));
  const query = watchStateShown ? "?state=" + encodeURIComponent(watchStateShown) : "";
  const [res, nameOf] = await Promise.all([apiGet("/api/sweeps/watch-items" + query), serverNamesForRows()]);
  if (res.kind === "error") return mount(box, errorStrip(res.message));

  const d = res.data || {};
  const items = d.items || [];
  const toggle = el("label", { class: "attention-control", title: "Show closed watch items instead of open and carried ones." }, [
    (() => {
      const cb = el("input", { type: "checkbox", "aria-label": "Show closed watch items" });
      cb.checked = watchStateShown === "closed";
      cb.addEventListener("change", () => {
        watchStateShown = cb.checked ? "closed" : null;
        renderWatchItems(box);
      });
      return cb;
    })(),
    el("span", { text: "Show closed" }),
  ]);

  const label = watchStateShown
    ? (SWEEP_WATCH_STATE_LABELS[watchStateShown] || watchStateShown) + " watch items"
    : "Open and carried";

  const body = items.length
    ? sweepGrid("watch-items|" + (watchStateShown || "open"), [
        /* The display name the feed joins from the retained verdict history (#3482); the bare id is
           the degrade for a name the store no longer holds, and the fleet-scope sentinel renders as
           the fleet — it has no server name, and "server 0" would be a fabrication. */
        serverColumn(nameOf),
        { key: "item", label: "Item", mono: true },
        { key: "state", label: "State", display: (w) => SWEEP_WATCH_STATE_LABELS[w.state] || w.state, cellClass: (w) => watchStateSev(w.state) },
        { key: "position", label: "Position", display: (w) => watchPosition(w, d), copyValue: (w) => watchPosition(w, d), sortValue: (w) => watchPositionRank(w) },
        { key: "first_seen_at", label: "First ever seen", format: "reltime" },
        { key: "last_seen_at", label: "Last seen", format: "reltime" },
        {
          key: "condition",
          label: "Condition / evidence",
          wrap: true,
          copyValue: (w) => w.condition + (w.evidence != null ? "\n" + pretty(w.evidence) : ""),
          render: (w) => w.evidence != null
            ? disclosure(w.condition, el("pre", { class: "sweep-evidence", text: pretty(w.evidence) }))
            : el("span", { text: w.condition }),
        },
      ], items)
    : emptyStrip(watchStateShown
        ? "No " + (SWEEP_WATCH_STATE_LABELS[watchStateShown] || watchStateShown).toLowerCase() + " watch items."
        : "No watch items are open or carried.");

  mount(box, [
    el("div", { class: "sweep-watch-head" }, [el("span", { class: "meta", text: label }), el("div", { class: "spacer" }), toggle]),
    body,
  ]);
}

/** The hysteresis position, rendered against the bars the API carries — never a hardcoded 2. */
function watchPosition(w, d) {
  if (w.state === "pending") return w.consecutive_hits + " of " + d.entry_bar_sweeps + " hits to open";
  if (w.state === "closed") return "closed";
  if (w.consecutive_misses > 0) return w.consecutive_misses + " of " + d.exit_bar_sweeps + " quiet to close";
  /* The hits count the current unbroken run, which starts over after a quiet sweep; first_seen_at is the first ever sighting. */
  return w.consecutive_hits + " consecutive hit" + (w.consecutive_hits === 1 ? "" : "s") + " in the current run";
}

/* The Server column of every table here. The cell's text is also what the column sorts, filters and exports: the address of a
   shared name (#14157) and the fallback label are not in the raw `server` field. */
function serverColumn(nameOf) {
  const text = (row) => {
    if (row.fleet_scope) return "Fleet";
    return row.server ? nameOf(row.server_id, row.server) : "server " + row.server_id;
  };
  return { key: "server", label: "Server", display: text, sortValue: text, copyValue: text };
}

/* A stored sweep can hold band changes without a server_id (#14157). The sweep's verdicts give it when exactly one has that name. */
function transitionServerId(t, verdicts) {
  if (t.server_id != null) return t.server_id;
  const named = verdicts.filter((v) => v.server === t.server);
  return named.length === 1 ? named[0].server_id : null;
}

/* A number to order the Position column by: the count the sentence is built on (hits, quiet sweeps) after the
   state's own group, so pending < running hits < closing < closed. */
function watchPositionRank(w) {
  if (w.state === "pending") return 1000 + (Number(w.consecutive_hits) || 0);
  if (w.state === "closed") return 4000;
  if (w.consecutive_misses > 0) return 3000 + (Number(w.consecutive_misses) || 0);
  return 2000 + (Number(w.consecutive_hits) || 0);
}

function watchStateSev(state) {
  if (state === "open") return "sev-Critical";
  if (state === "carried") return "sev-Warning";
  if (state === "pending") return "sev-Unknown";
  return "sev-Healthy";
}

/* ─────────────────────────── the store host profile (#4214 part 2) ─────────────────────────── */

/* get_store_host: is the monitoring STORE itself sized right, not a monitored server — a read-only snapshot
   (platform/RAM/data volume, PostgreSQL/TimescaleDB facts, one row per sizing-relevant setting). Read-only on
   this page like every other section here: the CLI --check-settings verb and the companion sizing issue own
   any write. Darling-only (Lite has no managed PostgreSQL store), so this section has no Lite parity to keep.

   #4214 round-1 review: a poll tick (opts.poll — see app.js's route() doc comment) with an already-fetched
   payload replays it instead of re-fetching. The tool's own server-side cache already makes a burst of calls
   cheap (5 minutes per login role), but this page's 60s poll would still cross the network and pay
   the JSON round-trip every tick for a profile that changes only on a hardware or version change — never
   per-tick. A hashchange/first-paint/span-change call (opts.poll not true) always fetches fresh. */
async function renderStoreHost(box, opts) {
  if ((await getSession()).scoped) return;
  const isPoll = !!(opts && opts.poll === true);
  if (isPoll && lastStoreHostPayload) {
    renderStoreHostPayload(box, lastStoreHostPayload);
    return;
  }

  mount(box, loadingStrip("Loading store host…"));
  const res = await readTool("get_store_host", {});
  if (res.kind === "error") return mount(box, errorStrip(res.message));
  if (res.kind !== "data") return mount(box, replyStrip(res, "Store host profile not available."));

  lastStoreHostPayload = res.data || {};
  renderStoreHostPayload(box, lastStoreHostPayload);
}

/** How old the stored store-size figure is at <c>nowMs</c>, in whole seconds (#5718 review). Derived from the
    payload's <code>size_as_of</code> (the hourly sweep's naive-UTC metric_time) at RENDER time, because a poll
    tick replays the cached payload every 60 s and a server-computed <code>size_age_seconds</code> would stand
    still at its fetch-time value. Falls back to the server's figure only when size_as_of is absent or
    unparseable; null when neither exists. Never negative (a browser clock behind the store's reads 0). */
export function storeSizeAgeSeconds(store, nowMs) {
  const asOf = store && store.size_as_of != null ? parseUtc(store.size_as_of) : null;
  if (asOf) return Math.max(0, Math.round((nowMs - asOf.getTime()) / 1000));
  return store && store.size_age_seconds != null ? store.size_age_seconds : null;
}

/** The "Store size" cell text: the figure and its age at <c>nowMs</c>, or why it is unavailable. */
export function storeSizeText(store, nowMs) {
  if (store.size_bytes == null) {
    return "unavailable" + (store.size_unavailable_reason ? " (" + store.size_unavailable_reason + ")" : "");
  }
  const age = storeSizeAgeSeconds(store, nowMs);
  /* #6245: the hourly sweep's figure is a catalog estimate (reads a little low); one sweep a day is exact. */
  const form = store.size_estimated === true ? "hourly sweep estimate, " : "hourly sweep, ";
  return fmtMb(bytesToMb(store.size_bytes)) + (age == null ? (store.size_estimated === true ? " (estimate)" : "") : " (" + form + fmtMs(age * 1000) + " old)");
}

/* #7562: where the RAM figure came from, said in words and not as the name of a Windows call. */
function ramSourceText(source) {
  const s = String(source ?? "");
  if (s === "GlobalMemoryStatusEx") return "read from Windows";
  if (s.startsWith("/proc/meminfo")) return "read from the Linux host";
  if (s.startsWith("GC.GetGCMemoryInfo()")) return "an estimate, because the host gave no reading";
  return s ? s : "source unknown";
}

export function ramText(ram) {
  return fmtMb(bytesToMb(ram.effective_bytes)) + " effective of " + fmtMb(bytesToMb(ram.total_bytes)) + " total, " + ramSourceText(ram.source);
}

/** The store host card's actual render, split out from the fetch above (#4214 round-1 review) so a poll tick
    can replay a previously fetched payload through the SAME render path a fresh fetch uses. */
function renderStoreHostPayload(box, p) {
  const ram = p.ram || {};
  const vol = p.data_volume || {};
  const store = p.store || {};
  const settings = Array.isArray(p.settings) ? p.settings : [];

  const facts = table(["Host", "Value"], [
    [cellText("Platform"), cellText((p.platform || "—") + (p.containerized ? " (containerized)" : ""))],
    [cellText("CPUs"), cellText(fmtInt(p.processor_count))],
    [cellText("Cloud"), cellText(p.cloud && p.cloud.provider ? p.cloud.provider + " (" + fmtText(p.cloud.instance_type) + ")" : "not detected")],
    [cellText("RAM"), cellText(ramText(ram))],
    [cellText("Data volume"), cellText(fmtMb(bytesToMb(vol.free_bytes)) + " free of " + fmtMb(bytesToMb(vol.total_bytes)) + " (" + fmtText(vol.filesystem) + ")" + (vol.note ? " — " + vol.note : ""), "wrap")],
    [cellText("Managed store"), cellText(fmtBool(p.managed))],
    [cellText("PostgreSQL / TimescaleDB"), cellText(fmtText(store.postgres_version) + " / " + fmtText(store.timescale_version))],
    /* #5718: the size is the hourly sweep's stored figure, so it says how old it is; a slow or refused read says
       why the figure is missing instead of failing the whole card. */
    [cellText("Store size"), cellText(storeSizeText(store, Date.now()))],
    [cellText("Lifetime buffer hit"), cellText(fmtPct(store.buffer_hit_ratio_percent))],
    [cellText("Uncompressed chunks"), cellText(store.uncompressed_chunk_bytes == null
      ? "unavailable" + (store.uncompressed_unavailable_reason ? " (" + store.uncompressed_unavailable_reason + ")" : "")
      : fmtInt(store.uncompressed_chunk_count) + " chunks, " + fmtMb(bytesToMb(store.uncompressed_chunk_bytes)) + " (" + fmtPct(store.uncompressed_chunk_percent_of_ram) + " of RAM)")],
  ]);

  const settingsBody = settings.length
    ? sweepGrid("store-host-settings", [
        { key: "name", label: "Setting", mono: true },
        { key: "current", label: "Current" },
        { key: "derived", label: "Derived" },
        { key: "source", label: "Source" },
        { key: "verdict", label: "Verdict", display: (r) => verdictLabel(r.verdict), cellClass: (r) => verdictSev(r.verdict) },
      ], settings)
    : emptyStrip("No sizing-relevant settings reported.");

  /* #9179: the planner cost settings and, when random_page_cost is not the managed value, the one sentence that says so. */
  const plannerCosts = Array.isArray(p.planner_costs) ? p.planner_costs : [];
  const plannerCostsBody = plannerCosts.length
    ? sweepGrid("store-host-planner-costs", [
        { key: "name", label: "Setting", mono: true },
        { key: "current", label: "Current" },
        { key: "source", label: "Source" },
        { key: "source_file", label: "File" },
        { key: "managed_value", label: "Managed" },
        { key: "matches_managed", label: "Matches managed", display: (r) => (r.matches_managed == null ? "—" : r.matches_managed ? "Yes" : "No"), cellClass: (r) => (r.matches_managed === false ? "sev-Warning" : "") },
      ], plannerCosts)
    : emptyStrip("No planner cost settings reported.");

  mount(box, [
    el("div", { class: "meta", text: p.any_stale
      ? "One or more settings are stale after a hardware change."
      : "No setting is stale after a hardware change." }),
    facts,
    el("h4", { class: "section-title", text: "Settings" }),
    settingsBody,
    el("h4", { class: "section-title", text: "Planner costs" }),
    p.planner_cost_warning ? el("div", { class: "meta", text: p.planner_cost_warning }) : null,
    plannerCostsBody,
  ]);
}

/** get_store_host reports every size in raw bytes; the shared fmtMb helper takes MB, so every field routes
    through here rather than re-deriving the /1024/1024 at each call site. Null-safe (fmtMb itself handles it,
    but the division would produce NaN first without this). */
function bytesToMb(bytes) {
  return bytes == null ? null : bytes / (1024 * 1024);
}

/** The four get_store_host verdicts (DarlingStoreHostProfile.HostSettingVerdict), in the label an operator is
    owed — the tool already renders the wire form with underscores (DescribeVerdict(...).Replace('-', '_')). */
function verdictLabel(v) {
  return v === "stale_after_hardware_change" ? "Stale after hardware change"
    : v === "operator_override" ? "Operator override"
    : v === "not_managed" ? "Not managed"
    : v === "matches" ? "Matches"
    : fmtText(v);
}

/** Every stale-* verdict highlighted (ruling 5) — the sev- vocabulary the watch-items table above already
    uses on this page, not a new one. */
function verdictSev(v) {
  if (typeof v !== "string") return "";
  if (v.startsWith("stale")) return "sev-Warning";
  if (v === "matches") return "sev-Healthy";
  return "";
}

/* ─────────────────────────── small shared builders ─────────────────────────── */

/* The record tables on this page draw through the shared grid (panels.js gridTable), so each sorts by its column
   headers, filters per column, and copies or exports its rows as CSV. The grid's state lives at module scope under
   the route plus the id given here, so the poll's redraw keeps it. A cell with no value shows an em dash. The
   Instrument and Host key/value cards below stay plain `table()`s: two columns of label and sentence are a
   readout, not rows to sort or export. */
function sweepGrid(id, columns, rows) {
  return gridTable(rows, {
    id: "sweeps|" + (selectedSweepId ?? "latest") + "|" + id,
    title: id,
    columns: columns.map((c) => (c.display || c.render || c.format ? c : { ...c, display: (r) => (r[c.key] == null || r[c.key] === "" ? "—" : String(r[c.key])) })),
  });
}

/** A band badge column (with the "changed" tag); sorts, filters and copies as the band's text. */
function bandColumn(key, label, band = (r) => r[key], changed = () => false) {
  return {
    key,
    label,
    sortValue: band,
    copyValue: (r) => band(r) + (changed(r) ? " changed" : ""),
    render: (r) => bandBadge(band(r), changed(r)),
  };
}

function evidenceColumn() {
  return {
    key: "evidence",
    label: "Evidence",
    wrap: true,
    copyValue: (w) => pretty(w.evidence),
    render: (w) => disclosure(pretty(w.evidence), el("pre", { class: "sweep-evidence", text: pretty(w.evidence) }), { whole: pretty(w.evidence) }),
  };
}

function table(headers, rows) {
  return el("div", { class: "table-wrap" }, [
    el("table", { class: "data" }, [
      el("thead", {}, [el("tr", {}, headers.map((h) => el("th", { text: h })))]),
      el("tbody", {}, rows.map((cells) => el("tr", {}, cells))),
    ]),
  ]);
}

function cellText(text, cls) {
  return el("td", { class: cls || null, text: text == null ? "—" : String(text) });
}

function bandBadge(band, changed) {
  return el("span", {}, [
    el("span", { class: "badge " + sweepBandClass(band), text: band }),
    changed ? el("span", { class: "sweep-changed", text: " changed" }) : null,
  ]);
}

function pretty(v) {
  if (v == null) return "—";
  if (typeof v === "string") return v;
  try { return JSON.stringify(v, null, 1); } catch { return String(v); }
}

function asArray(v) {
  return Array.isArray(v) ? v : [];
}

function count(v) {
  return Array.isArray(v) ? v.length : 0;
}
