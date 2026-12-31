/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Known Patterns page (#6334) - the web editor for the entries that say "this alert at this time is expected" (the backup job
 * pushes High CPU every night at 02:00). Lists every entry from get_known_patterns (include_expired=true) and, for a seat the
 * session reports can_edit, writes through POST /api/known-patterns, PUT /api/known-patterns/{id} (replaces the whole entry)
 * and DELETE. The server is the authority for every write and for the refusal text; this page only shows what it said.
 * Entries are written by operators only: there is no MCP write tool.
 *
 * Polling: app.js re-calls renderKnownPatterns on its 60 s tick. The form and its typed values live in module scope, so a tick
 * redraws the LIST only and never touches an open form.
 *
 * What is sent (formToBody, interpretWrite, noteCounter) is plain functions with no DOM, run under Node by
 * KnownPatternsPageBehaviourTests. All entry text, the note above all, reaches the DOM through el()/textContent.
 */

import { storeHeaders, el, mount, titleFromPick, showRefusal, apiGet, readTool, loadingStrip, errorStrip, emptyStrip, plainEmptyStrip, localTime, parseUtc, reportSessionExpired, networkErrorText, browserZoneOrBlank } from "../util.js";
import { METRIC_NAMES } from "../metric-names.js";
import * as api from "../alerts-api.js";
import { distinctLabels } from "../server-order.js";

/** The most characters a note holds (KnownPatternMatcher.MaxNoteLength). The server refuses more; the counter only warns early. */
export const MAX_NOTE = 500;
/** The most minutes either side of the time of day (KnownPatternMatcher.MaxWindowMinutes). */
export const MAX_WINDOW = 720;
/** The window the server fills in when none is sent (KnownPatternMatcher.DefaultWindowMinutes). */
export const DEFAULT_WINDOW = 30;

/** A datetime-local value ("2026-08-01T10:30", local clock) to an ISO UTC string, or null when blank or unparseable. */
export function localInputToIso(v) {
  if (!v) return null;
  const d = new Date(v);
  return Number.isNaN(d.getTime()) ? null : d.toISOString();
}

/** An ISO timestamp (the store returns UTC with or without a zone suffix) to a datetime-local value on the local clock, or "". */
export function isoToLocalInput(iso) {
  const d = parseUtc(iso);
  if (!d) return "";
  const p = (n) => String(n).padStart(2, "0");
  return d.getFullYear() + "-" + p(d.getMonth() + 1) + "-" + p(d.getDate()) + "T" + p(d.getHours()) + ":" + p(d.getMinutes());
}

/** Why the form cannot be sent, or null. The window is blank or digits from 0 to MAX_WINDOW, so no other text is read as blank. */
export function formRefusal(values) {
  const text = values.window_minutes == null ? "" : String(values.window_minutes).trim();
  if (text === "" || (/^\d+$/.test(text) && Number(text) <= MAX_WINDOW)) return null;
  return "Window, minutes either side must be a whole number from 0 to " + MAX_WINDOW + ", or blank for " + DEFAULT_WINDOW + ".";
}

/** The box holds minutes, so an untouched expiry is sent as the stored instant, seconds included. */
function expiryToSend(boxText, stored) {
  if (!stored || boxText !== isoToLocalInput(stored)) return localInputToIso(boxText);
  return parseUtc(stored).toISOString();
}

/** The write body for a form's raw string values. Blank server, metric, time and expiry are null (any / never). A blank zone
 *  is null, which the matcher reads as UTC (#12805). The whole entry is sent every time: PUT replaces. */
export function formToBody(values, storedExpiry) {
  const text = (k) => (values[k] == null ? "" : String(values[k]).trim());
  const time = text("time_of_day");
  const zone = text("time_zone");
  const server = text("server_id");
  const windowText = text("window_minutes");
  return {
    server_id: /^-?\d+$/.test(server) ? Number(server) : null,
    metric_name: text("metric_name") || null,
    time_of_day: time || null,
    time_zone: time ? zone || null : null,
    window_minutes: time && /^\d+$/.test(windowText) ? Number(windowText) : null,
    note: values.note == null ? "" : String(values.note),
    expires_at_utc: expiryToSend(text("expires_at_utc"), storedExpiry),
  };
}

/** The form values for an entry read from get_known_patterns. */
export function valuesOf(e) {
  return {
    server_id: e.server_id == null ? "" : String(e.server_id),
    metric_name: e.metric_name || "",
    time_of_day: e.time_of_day || "",
    time_zone: e.time_zone || "",
    window_minutes: e.window_minutes == null ? "" : String(e.window_minutes),
    note: e.note || "",
    expires_at_utc: isoToLocalInput(e.expires_at_utc),
  };
}

/** "123 / 500" under the note box; over is true once the note passes the limit. */
export function noteCounter(note) {
  const length = (note == null ? "" : String(note).trim()).length;
  return { text: length + " / " + MAX_NOTE, over: length > MAX_NOTE };
}

/** Turns a write response ({status, body}) into what the page acts on. A 400 carries the server's refusal text verbatim. */
export function interpretWrite(status, body) {
  const b = body && typeof body === "object" ? body : {};
  const message = typeof b.error === "string" ? b.error : typeof b.message === "string" ? b.message : "Request failed (HTTP " + status + ")";
  if (status === 401) return { kind: "expired", message: "Your session has expired. Sign in again." };
  if (status === 403) return { kind: "readonly", message: "This session is read-only, so the change was not made." };
  if (status === 404) return { kind: "notfound", message: "That known pattern is gone. It may have been deleted elsewhere." };
  if (status === 409) return { kind: "conflict", message };
  if (status === 400) return { kind: "invalid", message };
  if (status >= 200 && status < 300) return { kind: "ok", id: b.id == null ? null : b.id };
  return { kind: "error", message };
}

/** Whether an entry's expiry has passed. */
export function isExpired(e, now) {
  if (e.expired === true) return true;
  const d = parseUtc(e.expires_at_utc);
  return !!d && d.getTime() <= (now || Date.now());
}

/** One line for the Scope column. */
export function scopeText(e, serverLabel) {
  const server = e.server_id == null ? "All servers" : serverLabel(e.server_id);
  const metric = e.metric_name ? e.metric_name : "any alert";
  const when = e.time_of_day
    ? "around " + e.time_of_day + " " + (e.time_zone || "UTC") + " (+/- " + (e.window_minutes == null ? DEFAULT_WINDOW : e.window_minutes) + " min)"
    : "at any time";
  return server + ", " + metric + ", " + when;
}

/* One write: own fetch rather than apiSend, because a 400's body carries the refusal text apiSend's error shape drops. */
async function send(method, path, body) {
  let resp;
  try {
    resp = await fetch(path, {
      method,
      headers: storeHeaders({ Accept: "application/json", "Content-Type": "application/json" }),
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (e) {
    return { kind: "error", message: networkErrorText(e) };
  }
  let parsed = null;
  try {
    parsed = JSON.parse(await resp.text());
  } catch {
    parsed = null;
  }
  let result = interpretWrite(resp.status, parsed);
  if (result.kind === "ok" && (parsed === null || typeof parsed !== "object")) {
    /* A 2xx that is not a JSON body is a sign-in page in front of the API, not a saved entry. */
    result = { kind: "expired", message: "Your session has expired. Sign in again." };
  }
  if (result.kind === "expired") reportSessionExpired(result.message, "/");
  return result;
}

export const createEntry = (body) => send("POST", "/api/known-patterns", body);
export const replaceEntry = (id, body) => send("PUT", "/api/known-patterns/" + encodeURIComponent(id), body);
export const deleteEntry = (id) => send("DELETE", "/api/known-patterns/" + encodeURIComponent(id));

/* ─────────────────────────── page ─────────────────────────── */

/* Module scope: survives the 60 s re-render. `live` is the mounted page; `form` is the open form's state. */
let live = null;
let form = null;
/* #7958: true while a save is out. A second click on Save does nothing until the answer arrives, and the Save button is disabled for
   the write, so a double click on a new entry creates one entry, not two. */
let busy = false;
/* The open form's Save button, disabled while a save is out. */
let saveButton = null;
/* The registered servers, {id, label, disabled}, for the picker and the Scope column. */
let servers = [];

function serverLabel(id) {
  const s = servers.find((x) => x.id === id);
  return s ? s.label : "server " + id;
}

async function loadServers() {
  /* list_servers carries no store id, so the picker reads the Admin grid's registry route (a GET any seat may make). */
  const res = await apiGet("/api/admin/servers");
  if (res.kind === "error" || res.kind === "auth" || res.kind === "aborted" || res.kind === "empty") return;
  const rows = Array.isArray(res.data) ? res.data : res.data && Array.isArray(res.data.servers) ? res.data.servers : [];
  servers = distinctLabels(rows
    .filter((r) => Number.isInteger(r.server_id))
    .map((r) => ({ id: r.server_id, address: r.server_name, label: r.display_name || r.server_name || "server " + r.server_id, disabled: r.status === "Disabled" })));
}

export async function renderKnownPatterns(main) {
  if (live && live.main === main && live.headEl.isConnected) {
    await refreshList(live);
    return;
  }
  const session = await api.getSession();
  const canEdit = !!session.can_edit;
  const newBtn = canEdit ? el("button", { class: "btn primary", type: "button", text: "New Known Pattern" }) : null;
  const headEl = el("div", { class: "page-head" }, [
    el("h2", { text: "Known Patterns" }),
    el("div", { class: "meta", text: "Notes for expected alerts, such as a nightly job. Matching alerts are not muted." }),
    el("div", { class: "spacer" }),
    newBtn,
  ]);
  const formBox = el("div", {});
  const listBox = el("div", {});
  mount(main, [headEl, formBox, listBox]);
  live = { main, headEl, formBox, listBox, canEdit, entries: [] };
  if (newBtn) newBtn.addEventListener("click", () => openForm({ mode: "create", values: { time_zone: browserZoneOrBlank() } }));
  if (form) drawForm();
  mount(listBox, loadingStrip("Loading known patterns…"));
  await loadServers();
  await refreshList(live);
}

async function refreshList(state) {
  const res = await readTool("get_known_patterns", { include_expired: true });
  /* #7959: a 401 has put the shell's sign-in strip up, and an aborted read is a route change. The list is left as it is rather than drawn
     as empty, which would say no pattern is recorded. */
  if (res.kind === "aborted" || res.kind === "auth") return;
  if (res.kind === "error") return mount(state.listBox, errorStrip(res.message));
  if (res.kind === "empty") {
    state.entries = [];
    return mount(state.listBox, res.message ? plainEmptyStrip(res, "No known patterns yet.") : emptyStrip("No known patterns yet."));
  }
  state.entries = (res.data && res.data.known_patterns) || [];
  drawList(state);
}

function drawList(state) {
  if (!state.entries.length) return mount(state.listBox, emptyStrip("No known patterns yet."));
  const head = ["Status", "Scope", "Note", "Expires", "Added by", state.canEdit ? "" : null]
    .filter((h) => h !== null)
    .map((h) => el("th", { text: h }));
  /* #8082: #main clips sideways and the page never scrolls, so a bare table with a long Scope or Note cell runs past the right edge with Expires, Added by
     and the action cell out of reach. In a .table-wrap it scrolls inside its own box, as every other grid does. */
  mount(state.listBox, el("div", { class: "table-wrap" }, [
    el("table", { class: "data known-patterns" }, [
      el("thead", {}, [el("tr", {}, head)]),
      el("tbody", {}, state.entries.map((e) => entryRow(e, state.canEdit))),
    ]),
  ]));
}

function entryRow(e, canEdit) {
  const expired = isExpired(e);
  const cells = [
    el("td", {}, [el("span", { class: expired ? "paused-badge" : "status-cell sev-Healthy", text: expired ? "Expired" : "Active" })]),
    el("td", { text: scopeText(e, serverLabel) }),
    /* The note is operator-written text: a text node only, never markup. */
    el("td", { class: "known-pattern-note", text: e.note || "" }),
    el("td", { text: e.expires_at_utc ? localTime(e.expires_at_utc) : "Never" }),
    el("td", { text: (e.created_by || "—") + (e.created_at_utc ? ", " + localTime(e.created_at_utc) : "")
      + (e.updated_at_utc || e.updated_by ? " (edited by " + (e.updated_by || "—") + (e.updated_at_utc ? ", " + localTime(e.updated_at_utc) : "") + ")" : "") }),
  ];
  if (canEdit) {
    cells.push(el("td", { class: "mute-actions" }, [
      el("button", { class: "btn", type: "button", text: "Edit", onClick: () => openForm({ mode: "edit", id: e.id, version: e.version, storedExpiry: e.expires_at_utc, values: valuesOf(e) }) }),
      el("button", { class: "btn", type: "button", text: "Delete", onClick: () => remove(e) }),
    ]));
  }
  return el("tr", { "data-pattern-id": e.id }, cells);
}

function notify(message, isError) {
  if (!live) return;
  const strip = el("div", { class: "strip " + (isError ? "error" : "notice"), role: isError ? "alert" : "status", text: message });
  mount(live.formBox, [form ? formNode() : null, strip]);
  if (isError) showRefusal(strip);
}

async function remove(e) {
  if (!window.confirm("Delete this known pattern permanently?\n\n" + scopeText(e, serverLabel))) return;
  const res = await deleteEntry(e.id);
  if (res.kind !== "ok" && res.kind !== "notfound") return notify(res.message, true);
  await refreshList(live);
}

/* ─────────────────────────── form ─────────────────────────── */

function openForm(f) {
  form = { banner: null, ...f };
  drawForm();
}

function drawForm() {
  if (!live) return;
  mount(live.formBox, form ? formNode() : []);
}

/** Redraws the form after a refused save and brings the refusal into view (#13014). */
function drawRefused() {
  drawForm();
  if (live && form) showRefusal(form.bannerNode);
}

function closeForm() {
  form = null;
  drawForm();
}

function labelled(label, control, extra) {
  return el("label", { class: "mute-field" }, [el("span", { class: "mute-label", text: label }), control, extra || null]);
}

function textInput(key, label, type, attrs) {
  const input = el("input", { type, class: "mute-input", value: form.values[key] || "", "aria-label": label, "data-field": key, ...(attrs || {}) });
  input.addEventListener("input", () => { form.values[key] = input.value; });
  return input;
}

function serverSelect() {
  const options = [el("option", { value: "", text: "All servers" })].concat(
    servers.map((s) => el("option", { value: String(s.id), text: s.disabled ? s.label + " (disabled)" : s.label })));
  const current = form.values.server_id || "";
  /* A server the picker no longer lists stays selectable so an edit does not silently widen the entry to every server. */
  if (current && !servers.some((s) => String(s.id) === current)) options.push(el("option", { value: current, text: "server " + current }));
  const select = el("select", { class: "mute-input", "aria-label": "Server", "data-field": "server_id" }, options);
  select.value = current;
  select.addEventListener("change", () => { form.values.server_id = select.value; });
  return titleFromPick(select);
}

function formNode() {
  const expires = textInput("expires_at_utc", "Expires", "datetime-local");
  const expiresRow = labelled("Expires (local time; blank = never)", expires);
  const time = textInput("time_of_day", "Time of day", "time");
  const timeRow = labelled("Time of day (24-hour, blank = any time)", time);
  form.timeBoxes = [
    { input: time, row: timeRow, note: null, refusal: "Time of day must be a complete time, or blank." },
    { input: expires, row: expiresRow, note: null, refusal: "Expires must be a complete date and time, or blank." },
  ];
  const counter = el("span", { class: "meta", "data-role": "note-counter", text: noteCounter(form.values.note).text });
  const note = el("textarea", { class: "mute-input", rows: "3", "aria-label": "Note", "data-field": "note" });
  note.value = form.values.note || "";
  note.addEventListener("input", () => {
    form.values.note = note.value;
    const c = noteCounter(note.value);
    counter.textContent = c.text;
    counter.className = c.over ? "mute-rules-field-error" : "meta";
  });
  saveButton = el("button", { class: "btn primary", type: "button", text: "Save", onClick: submit });
  saveButton.disabled = busy;
  form.bannerNode = form.banner ? el("div", { class: "strip error", role: "alert", "data-role": "refusal", text: form.banner }) : null;
  return el("div", { class: "card mute-form" }, [
    el("h3", { text: form.mode === "create" ? "New known pattern" : "Edit known pattern" }),
    el("div", { class: "meta", text: "An alert that matches ALL filled fields shows this note. Blank fields match anything." }),
    form.bannerNode,
    labelled("Server", serverSelect()),
    labelled("Metric (blank = any alert)", textInput("metric_name", "Metric", "text", { list: "known-pattern-metrics" }),
      el("datalist", { id: "known-pattern-metrics" }, METRIC_NAMES.map((m) => el("option", { value: m })))),
    timeRow,
    labelled("Time zone (IANA id, blank = UTC)", textInput("time_zone", "Time zone", "text")),
    labelled("Window, minutes either side (0 to " + MAX_WINDOW + ", blank = " + DEFAULT_WINDOW + ")", textInput("window_minutes", "Window minutes", "text", { inputmode: "numeric" })),
    labelled("Note (required, " + MAX_NOTE + " characters at most)", note, counter),
    expiresRow,
    el("div", { class: "form-actions" }, [
      saveButton,
      el("button", { class: "btn", type: "button", text: "Cancel", onClick: closeForm }),
    ]),
  ]);
}

/** True when a time or date box is half-typed. Its value is then "", which would be sent as any time or never, so the refusal is
 *  added under the box without redrawing the form: a redraw would blank what was typed. */
function halfTyped(boxes) {
  let first = null;
  for (const box of boxes || []) {
    const bad = !!(box.input.validity && box.input.validity.badInput);
    if (bad && !box.note) box.row.appendChild((box.note = el("span", { class: "mute-rules-field-error", role: "alert", "data-role": "box-refusal" })));
    if (box.note) box.note.textContent = bad ? box.refusal : "";
    if (bad && !first) first = box.note;
  }
  showRefusal(first);
  return first !== null;
}

async function submit() {
  if (busy || !form) return;
  const f = form;
  if (halfTyped(f.timeBoxes)) return;
  f.banner = formRefusal(f.values);
  if (f.banner) return drawRefused();
  busy = true;
  if (saveButton) saveButton.disabled = true;
  let res;
  try {
    const body = formToBody(f.values, f.storedExpiry);
    res = f.mode === "create" ? await createEntry(body) : await replaceEntry(f.id, { ...body, expected_version: f.version });
  } finally {
    busy = false;
    if (saveButton) saveButton.disabled = false;
  }
  /* #7989: the answer belongs to the form it was sent from. When that form was cancelled while the save was out, the form open now, if
     any, is left as it is: a success still re-reads the list, and a refusal is dropped with the form it was for. */
  if (res.kind === "ok") {
    if (form === f) closeForm();
    return refreshList(live);
  }
  if (form !== f) return;
  f.banner = res.message;
  drawRefused();
  /* The list is behind the store: without a new read, opening the entry again would be refused again. */
  if (res.kind === "conflict") return refreshList(live);
}
