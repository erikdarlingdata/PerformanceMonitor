/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12810: #/pg-compare?server=&end=&hours=&with=, two periods of one PostgreSQL server side by side. All state is in the
   address. Existing reads only, each made for both periods with hours and as_of. It reads once and does not refresh. */
import { el, mount, loadingStrip, errorStrip, noticeStrip, noticeStripWithDetail, disclosure, localTime, onPageLeave, readToolWithinKeptHistory, storeHash } from "../util.js";
import { downloadText } from "../grid-tools.js";
import {
  WITH_OPTIONS, SECTIONS, SAMPLED_WAITS, CONFIG_SECTION, sharedQueryIds, periods, sideOf, buildSection, configReads, buildConfigSection, periodText, reportMarkdown, wasText, compareHref, clampHours,
} from "./pg-compare-model.js";

let pageAbort = null;
onPageLeave(() => {
  if (pageAbort) pageAbort.abort();
});

/* The sections a batch reads at once, two reads each, so a report has at most four reads out. */
const AT_ONCE = 2;

function zoneName() {
  return Intl.DateTimeFormat().resolvedOptions().timeZone || "local time";
}

function cellNode(c, numeric) {
  const cls = numeric ? "num" : "label";
  if (c == null || typeof c !== "object") return el("td", { class: cls, text: c });
  if (c.more) return el("td", { class: cls }, [el("div", { text: c.v }), disclosure("Full text", el("div", { text: c.more }), { cell: true })]);
  return el("td", { class: cls }, [el("div", { text: c.v }), el("div", { class: "muted was", text: wasText(c) })]);
}

function sectionNode(s) {
  const children = [el("h3", { text: s.title })];
  for (const n of s.notes) children.push(typeof n === "string" ? noticeStrip(n) : noticeStripWithDetail(n.text, n.detail, n.quiet));
  if (s.rows.length) {
    children.push(el("div", { class: "table-wrap" }, [el("table", { class: "data" }, [
      el("thead", {}, [el("tr", {}, s.headers.map((h, i) => el("th", { class: i < s.textColumns ? null : "num", text: h })))]),
      el("tbody", {}, s.rows.map((r) => el("tr", {}, r.map((c, i) => cellNode(c, i >= s.textColumns))))),
    ])]));
  }
  return el("section", { "data-section": s.id }, children);
}

function controls(state, signal) {
  const go = (change) => {
    location.hash = storeHash(compareHref({ ...state, ...change }));
  };
  const endInput = el("input", { type: "datetime-local" });
  const d = new Date(state.end);
  endInput.value = new Date(d.getTime() - d.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
  const drawn = endInput.value;
  /* A browser sends "change" for each part of the date typed. The aborted signal covers the blur of a box that is being removed. */
  const applyEnd = () => {
    const ms = Date.parse(endInput.value);
    if (!signal.aborted && endInput.value !== drawn && Number.isFinite(ms)) go({ end: new Date(ms).toISOString() });
  };
  endInput.addEventListener("blur", applyEnd);
  endInput.addEventListener("keydown", (e) => {
    if (e.key === "Enter") applyEnd();
  });
  const hours = el("input", { type: "number", min: "1", max: "24" });
  hours.value = String(state.hours);
  hours.addEventListener("change", () => go({ hours: clampHours(hours.value) }));
  const pick = el("select", {}, WITH_OPTIONS.map((o) => el("option", { value: o.value, text: o.label })));
  pick.value = state.with;
  pick.addEventListener("change", () => go({ with: pick.value }));
  return el("div", { class: "range-control" }, [
    el("label", {}, ["End ", endInput]),
    el("label", {}, ["Hours ", hours]),
    el("label", {}, ["Compare with ", pick]),
  ]);
}

export async function renderPgCompare(main, route) {
  if (pageAbort) pageAbort.abort();
  const signal = (pageAbort = new AbortController()).signal;
  if (!route.server) {
    mount(main, errorStrip("This page needs a server."));
    return;
  }
  const state = { server: route.server, end: route.end, hours: route.hours, with: route.with };
  if (!state.end) {
    state.end = new Date().toISOString();
    history.replaceState(null, "", storeHash(compareHref(state)));
  }
  const p = periods(Date.parse(state.end), state.hours, state.with);
  const report = {
    server: state.server,
    earlier: periodText(p.earlier, localTime, zoneName()),
    later: periodText(p.later, localTime, zoneName()),
    sections: [],
  };

  const save = el("button", { type: "button", text: "Download Markdown" });
  save.disabled = true;
  save.addEventListener("click", () =>
    downloadText("pg-compare-" + state.server.replace(/[^A-Za-z0-9_-]+/g, "_") + ".md", [reportMarkdown(report)], "text/markdown;charset=utf-8"));
  const body = el("div", {}, [loadingStrip("Reading both periods…")]);
  mount(main, el("div", {}, [
    el("div", { class: "page-head pg-compare-head" }, [
      el("a", { href: storeHash("#/server/") + encodeURIComponent(state.server), text: "Back to " + state.server }),
      controls(state, signal),
      save,
    ]),
    el("h2", { text: "Compare periods" }),
    el("div", { text: "Earlier: " + report.earlier }),
    el("div", { text: "Later: " + report.later }),
    body,
  ]));

  const ask = (read, window, hours, limit) => {
    const params = { server: state.server, hours, as_of: new Date(window.endMs).toISOString() };
    if (limit) params.limit = limit;
    if (read === SAMPLED_WAITS.read) params.full_text = false;
    /* A cell cuts a long statement, so these two reads ask for the whole text to keep behind it. */
    if (read === "get_pg_top_queries" || read === "get_pg_plans") params.full_text = true;
    return readToolWithinKeptHistory(read, params, signal).catch((e) => ({ kind: "error", message: String((e && e.message) || e) }));
  };

  const both = async (def) => [def, ...(await Promise.all([ask(def.read, p.earlier, state.hours, def.limit), ask(def.read, p.later, state.hours, def.limit)]))];
  /* Measured wait totals exist on some engines only. The later period is asked first, so a server without them costs one read here. */
  const waits = async (def) => {
    const later = await ask(def.read, p.later, state.hours, def.limit);
    if (sideOf(later).status === "not_collected") return both(SAMPLED_WAITS);
    return [def, await ask(def.read, p.earlier, state.hours, def.limit), later];
  };
  let mixed = new Set();

  const drawn = [];
  const show = (section) => {
    report.sections.push(section);
    drawn.push(sectionNode(section));
    mount(body, drawn);
  };

  for (let i = 0; i < SECTIONS.length; i += AT_ONCE) {
    const batch = SECTIONS.slice(i, i + AT_ONCE);
    const answers = await Promise.all(batch.map((def) => (def.id === "waits" ? waits(def) : both(def))));
    if (signal.aborted) return;
    answers.forEach(([def, earlier, later]) => {
      try {
        if (def.id === "queries") mixed = sharedQueryIds(sideOf(earlier).data?.queries, sideOf(later).data?.queries);
        show(buildSection(def, sideOf(earlier, p.earlier), sideOf(later, p.later), mixed));
      } catch (e) {
        show({ id: def.id, title: def.title, headers: def.headers, notes: ["This section failed: " + ((e && e.message) || e)], rows: [] });
      }
    });
  }

  /* Everything from the earlier period's start to the later one's end. */
  const config = await Promise.all(configReads(p).map(async (r) => ({ name: r.name, side: sideOf(await ask(CONFIG_SECTION.read, r.window, r.hours, 100)) })));
  if (signal.aborted) return;
  show(buildConfigSection(config, localTime));
  save.disabled = false;
}
