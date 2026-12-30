/* Admin > Database States and Admin > Collector Schedules (#12805): the Viewer's two editors on the web.

     GET  /api/database-states?server_name=          one server's databases, the state each is in and the state expected
     PUT  /api/database-states                       { server_name, database_name, expected_state } or { ..., reset: true }
     GET  /api/collector-schedules?server_name=      every collector as that scope runs it (no server_name: all servers)
     PUT  /api/collector-schedules                   { server_name?, changes: [{ collector, changed cells only }] }
     POST /api/collector-schedules/reset             { server_name? }
     POST /api/collector-schedules/apply-default-to-all

   The service checks every value with the MCP tools' own rules, and its refusal is shown as written. A blank cell clears the
   stored value, so the next level applies. One server's databases differ: null clears them, and blank means no list on that
   server even when all servers have one. */

import { el, mount, showRefusal, apiGet, apiWrite, readTool, errorStrip, noticeStrip, plainEmptyStrip, captionStrip } from "../util.js";
import { askBeforeLeaving } from "../unsaved-edits.js";
import { distinctLabels } from "../server-order.js";

const IGNORE = "(ignore)";
const NOT_SET = "(not set)";

export const APPLY_ALL_CONFIRM = "Reset EVERY server to the fleet-wide default schedule?\n\n" +
  "This removes all per-server schedule overrides and run times; the fleet-wide default schedule and run times are not changed. This can't be undone.";
export const RESET_CONFIRM = "Replace the current values with the built-in default frequencies and retention, and clear every run time?";
export const RESET_SERVER_CONFIRM = "Remove this server's schedule overrides and run times, so it follows the all-servers schedule?";

/* The text each server has in the pickers, by its writeName. A server that left the list keeps the last one it had. */
const labels = new Map();
const labelOf = (server) => labels.get(server) || server;

/* The chosen server (its writeName) and scope, the filters, and the edits not yet saved. Module scope, so the 60 s redraw keeps them.
   A draft belongs to its `server`: `server` changes only when the draft is empty (#13423). */
const states = { server: "", draft: new Map(), writing: 0, stale: false };
const schedules = { server: "", find: "", disabledOnly: false, draft: new Map(), writing: 0, stale: false };

export function resetSchedulesStatus() {
  states.draft.clear();
  schedules.draft.clear();
  states.message = null;
  schedules.message = null;
}

export function hasScheduleEdits() {
  return states.draft.size > 0 || schedules.draft.size > 0;
}

/* A server picker's change. The edits belong to `server`, so while they are asked about the picker shows it. */
const pickServer = (state, server, repaint) => (v, box) => {
  const go = () => {
    state.server = v;
    state.draft.clear();
    state.message = null;
    return repaint();
  };
  if (askBeforeLeaving(go)) box.value = server;
  else go();
};

/* The server to draw. The chosen one gives way only when a list that was read lacks it and it has no unsaved edits (#13423). */
function serverToDraw(state, servers, fallback) {
  const stays = servers.failed || state.draft.size > 0 || servers.names.includes(state.server);
  return state.server !== "" && stays ? state.server : fallback;
}

/* The picker's servers as [name, text], with the one drawn even when the list lacks it. */
const pickerOptions = (servers, server) =>
  distinctLabels((server === "" || servers.names.includes(server) ? servers.names : [server, ...servers.names])
    .map((n) => ({ value: n, label: labelOf(n) }))).map((o) => [o.value, o.label]);

/* Says why the server drawn may not be in the list, or null. */
function serverListStrip(servers, server) {
  if (servers.error) return errorStrip(servers.error);
  if (servers.failed || server === "" || servers.names.includes(server)) return null;
  return errorStrip(labelOf(server) + " is no longer in the server list. Your unsaved edits are still for " + labelOf(server) + ".");
}

/* What a write answered, as { message, isError }. */
export function writeOutcome(res, saved) {
  if (!res || res.status === 0) return { message: (res && res.message) || "Could not reach the service.", isError: true };
  if (res.expired) return { message: "Your session has expired. Sign in again.", isError: true };
  if (res.status >= 200 && res.status < 300) return { message: saved, isError: false };
  const sentence = res.body && typeof res.body.error === "string" ? res.body.error : "";
  return { message: sentence || "The change could not be saved (HTTP " + res.status + ").", isError: true };
}

/* Sends one write for `server` ("" is all servers) and keeps its answer with that server. After another server was picked, a
   success does not replace what that server's page says (#13630). */
async function send(state, server, method, path, payload, saved) {
  state.writing++;
  state.stale = true;
  let res;
  try {
    res = await apiWrite(method, path, payload);
  } finally {
    state.writing--;
  }
  const out = writeOutcome(res, saved);
  if (out.isError || state.server === server) state.message = { ...out, server };
  return out;
}

/* `stale`: a write began after the values on screen were read, so an edit equal to them is still an edit (#13630). A read that
   began with no write running ends that, and the edits equal to what it read are dropped. */
function settle(state, readAfterWrites, dropEqual) {
  if (!state.stale || !readAfterWrites || state.writing > 0) return;
  state.stale = false;
  dropEqual();
}

/* The last message on the page of the server drawn. On another server's page a success is not shown and a failure names its
   server (#13630, #13709). */
function statusNode(out, server) {
  if (!out) return null;
  const own = out.server === server;
  if (out.isError) return errorStrip(own ? out.message : (labelOf(out.server) || "All servers") + ": " + out.message);
  return own ? noticeStrip(out.message) : null;
}

/* Draws the tab again after a write and brings a refusal into view. */
async function redraw(state, repaint) {
  await repaint();
  if (state.message && state.message.isError) showRefusal(state.shown);
}

/* The name a write resolves to `server`: its server_name, or its display name when another server shows that server_name as its own
   (a write refuses a name that fits two servers). */
function writeName(server, list) {
  const taken = (name) => list.some((s) => s !== server && [s.server_name, s.display_name].some((n) => String(n || "").toLowerCase() === String(name || "").toLowerCase()));
  return server.server_name && !(taken(server.server_name) && server.display_name && !taken(server.display_name)) ? server.server_name : server.display_name;
}

/* `names` holds each server's writeName, in the order of the texts `labels` has for them. */
async function serverNames() {
  const res = await readTool("list_servers", {});
  if (res.kind !== "data") {
    return { error: res.kind === "error" ? res.message : null, expired: res.kind === "auth" ? res : null, failed: res.kind !== "empty", names: [] };
  }
  const list = Array.isArray(res.data) ? res.data : res.data.servers || [];
  const options = distinctLabels(list.map((s) => ({ value: writeName(s, list), label: s.display_name || s.server_name, address: s.server_name })).filter((o) => o.value));
  for (const o of options) labels.set(o.value, o.label);
  return { names: options.sort((a, b) => a.label.localeCompare(b.label)).map((o) => o.value) };
}

function select(label, options, value, onChange) {
  const box = el("select", { class: "tag-input", "aria-label": label }, options.map(([v, text]) => el("option", { value: v, text })));
  box.value = value;
  box.addEventListener("change", () => onChange(box.value, box));
  return box;
}

const button = (text, action, onClick, primary) =>
  el("button", { class: primary ? "btn primary" : "btn", type: "button", text, "data-action": action, onClick });

const table = (headers, rows) => el("table", { class: "data" }, [
  el("thead", {}, [el("tr", {}, headers.map((h) => el("th", { text: h })))]),
  el("tbody", {}, rows),
]);

/* ── Database States ── */

export function stateSource(expected, isOverride) {
  if (!expected) return "Pending";
  if (expected === IGNORE) return "Ignored";
  return isOverride ? "Override" : "Baseline";
}

export async function buildDatabaseStates(body, isCurrent, repaint) {
  const servers = await serverNames();
  if (!isCurrent()) return;
  /* The session expired: the unsaved edits stay on screen. */
  if (servers.expired && states.draft.size) return;
  const from = states.server;
  const server = serverToDraw(states, servers, servers.names[0] || "");
  if (server === "") {
    mount(body, [servers.expired ? plainEmptyStrip(servers.expired)
      : servers.error ? errorStrip(servers.error) : captionStrip("No servers are configured.")]);
    return;
  }
  const readAfterWrites = states.writing === 0;
  const res = await apiGet("/api/database-states?server_name=" + encodeURIComponent(server));
  if (!isCurrent() || states.server !== from || (res.kind === "auth" && states.draft.size)) return;
  /* An edit made during the read is for the server still on screen. */
  if (server !== from && states.draft.size) return buildDatabaseStates(body, isCurrent, repaint);
  states.server = server;

  states.shown = statusNode(states.message, server);
  const head = [
    captionStrip("The alert fires when a database leaves its expected state. Set (ignore) to never alert."),
    el("div", { class: "tag-field" }, [
      el("span", { class: "mute-label", text: "Server:" }),
      select("Server", pickerOptions(servers, server), server, pickServer(states, server, repaint)),
    ]),
    states.shown,
    serverListStrip(servers, server),
  ];

  if (res.kind !== "data" || !Array.isArray(res.data.databases)) {
    mount(body, [...head, res.kind === "error" ? errorStrip(res.message) : plainEmptyStrip(res)]);
    return;
  }

  const allowed = (res.data.allowed_states || []).filter((s) => s !== "CLEAR").map((s) => (s === "IGNORE" ? IGNORE : s));
  const shown = res.data.databases.map((d) => ({ ...d, shownState: d.expected_state || "" }));
  settle(states, readAfterWrites, () => {
    for (const d of shown) if (states.draft.get(d.database_name) === d.shownState) states.draft.delete(d.database_name);
  });
  const canEdit = res.data.can_edit === true;
  if (!canEdit && res.data.edit_note) head.push(captionStrip(res.data.edit_note));
  const options = [...new Set([...allowed, IGNORE, ...shown.flatMap((d) => [d.shownState, d.current_state])])].filter(Boolean);

  const write = (payload, saved) => send(states, server, "PUT", "/api/database-states", { server_name: server, ...payload }, saved);

  const rows = shown.map((d) => {
    const chosen = states.draft.has(d.database_name) ? states.draft.get(d.database_name) : d.shownState;
    const choices = options.map((o) => [o, o]);
    if (!d.shownState) choices.unshift(["", NOT_SET]);
    const box = select("Expected state of " + d.database_name, choices, chosen, (v) => {
      /* Another server was picked and its read is running: this row is on its way out. */
      if (states.server !== server) return;
      /* "" is (not set), which cannot be saved. */
      if (v === d.shownState && (v === "" || !states.stale)) states.draft.delete(d.database_name);
      else states.draft.set(d.database_name, v);
    });
    const reset = button("Reset", "reset-state", async () => {
      if (states.server !== server) return;
      const edit = states.draft.get(d.database_name);
      const out = await write({ database_name: d.database_name, reset: true }, "Reset " + d.database_name + " to its last known state.");
      if (!out.isError && states.server === server && states.draft.get(d.database_name) === edit) states.draft.delete(d.database_name);
      await redraw(states, repaint);
    });
    reset.setAttribute("title", "Reset to Last Known State");
    return el("tr", {}, [
      el("td", { text: d.database_name }),
      el("td", { text: d.current_state || "--" }),
      canEdit ? el("td", {}, [box]) : el("td", { text: d.shownState || NOT_SET }),
      el("td", { text: stateSource(d.expected_state, d.is_user_override) }),
      canEdit ? el("td", {}, [reset]) : null,
    ]);
  });

  const save = button("Save", "save-states", async () => {
    const edits = [...states.draft];
    for (const [name, value] of edits) {
      const out = await write({ database_name: name, expected_state: value }, "Saved.");
      if (out.isError) break;
      if (states.server === server && states.draft.get(name) === value) states.draft.delete(name);
    }
    await redraw(states, repaint);
  }, true);

  const headers = ["Database", "Last Known State", "Expected State", "Source", ...(canEdit ? [""] : [])];
  mount(body, [...head, table(headers, rows), canEdit ? el("div", { class: "tag-field" }, [save]) : null]);
}

/* ── Collector Schedules ── */

/* One server's list in words, for a page that cannot edit. */
function databasesText(c, server) {
  if (!server) return c.databases;
  if (c.databases_inherited) return c.databases && c.databases + " (all servers)";
  return c.databases || "(no list)";
}

/* The changed cells of one collector as the PUT's entry, or { error }. `draft` holds only what a person typed or ticked. */
export function scheduleChange(collector, draft) {
  const change = { collector };
  for (const [field, value] of Object.entries(draft)) {
    if (field === "frequency_minutes" || field === "retention_days") {
      const text = String(value).trim();
      if (text !== "" && !/^\d+$/.test(text)) return { error: collector + ": " + (field === "retention_days" ? "Keep (days)" : "Every (min)") + " must be a whole number." };
      change[field] = text === "" ? null : Number(text);
    } else {
      change[field] = typeof value === "string" ? value.trim() : value;
    }
  }
  return { change };
}

/* One question for every collector the save keeps for fewer days than now. A cleared cell keeps the built-in default. */
function keepsHistory(changes, collectors) {
  const lowered = [];
  for (const change of changes) {
    const now = collectors.find((c) => c.collector === change.collector);
    if (!now || change.retention_days === undefined) continue;
    const days = change.retention_days === null ? now.default_retention_days : change.retention_days;
    if (days < now.retention_days) lowered.push(days + " days of " + change.collector);
  }
  return lowered.length === 0 || window.confirm("Keep " + lowered.join(", ") + "? Older data is deleted at the next daily purge.");
}

/* True when an edit is what the collector already has. A null `databases` edit is "use the all-servers list". */
function isStored(c, field, value) {
  if (field === "databases" && (value === null || c.databases_inherited)) return value === null && c.databases_inherited === true;
  return String(value) === String(c[field]);
}

export async function buildCollectorSchedules(body, isCurrent, repaint) {
  const servers = await serverNames();
  if (!isCurrent() || (servers.expired && schedules.draft.size)) return;
  const from = schedules.server;
  const server = serverToDraw(schedules, servers, "");
  const readAfterWrites = schedules.writing === 0;
  const res = await apiGet("/api/collector-schedules" + (server ? "?server_name=" + encodeURIComponent(server) : ""));
  if (!isCurrent() || schedules.server !== from || (res.kind === "auth" && schedules.draft.size)) return;
  /* An edit made during the read is for the scope still on screen. */
  if (server !== from && schedules.draft.size) return buildCollectorSchedules(body, isCurrent, repaint);
  schedules.server = server;

  const scope = select("Scope", [["", "All servers (default schedule)"], ...pickerOptions(servers, server)], server,
    pickServer(schedules, server, repaint));
  const find = el("input", { type: "text", class: "tag-input", "aria-label": "Find", "data-field": "schedule-find" });
  find.value = schedules.find;
  const disabledOnly = el("input", { type: "checkbox", "data-field": "schedule-disabled-only" });
  disabledOnly.checked = schedules.disabledOnly;
  schedules.shown = statusNode(schedules.message, server);
  const head = [
    captionStrip("How often each metric is collected, and how long it is kept."),
    el("div", { class: "tag-field" }, [
      el("span", { class: "mute-label", text: "Scope:" }), scope,
      el("span", { class: "mute-label", text: "Find:" }), find,
      el("label", {}, [disabledOnly, el("span", { text: " Disabled only" })]),
    ]),
    schedules.shown,
    serverListStrip(servers, server),
  ];

  if (res.kind !== "data" || !Array.isArray(res.data.collectors)) {
    mount(body, [...head, res.kind === "error" ? errorStrip(res.message) : plainEmptyStrip(res)]);
    return;
  }

  const canEdit = res.data.can_edit === true;
  if (!canEdit && res.data.edit_note) head.push(captionStrip(res.data.edit_note));
  settle(schedules, readAfterWrites, () => {
    for (const c of res.data.collectors) {
      const left = Object.entries(schedules.draft.get(c.collector) || {}).filter(([field, value]) => !isStored(c, field, value));
      if (left.length) schedules.draft.set(c.collector, Object.fromEntries(left));
      else schedules.draft.delete(c.collector);
    }
  });
  const rows = res.data.collectors.map((c) => {
    const edits = () => schedules.draft.get(c.collector) || {};
    const edit = (field, value, same = String(value) === String(c[field])) => {
      if (schedules.server !== server) return;
      const next = { ...edits() };
      if (same && !schedules.stale) delete next[field];
      else next[field] = same && field === "databases" && c.databases_inherited ? null : value;
      if (Object.keys(next).length) schedules.draft.set(c.collector, next);
      else schedules.draft.delete(c.collector);
    };
    const text = (field, label, size) => {
      const box = el("input", { type: "text", class: "tag-input", size, "aria-label": label + " of " + c.collector, "data-field": field });
      box.value = String(field in edits() ? edits()[field] : c[field]);
      box.addEventListener("input", () => edit(field, box.value));
      return box;
    };
    const enabled = el("input", { type: "checkbox", "aria-label": "Enabled " + c.collector, "data-field": "enabled" });
    enabled.checked = "enabled" in edits() ? edits().enabled : c.enabled;
    enabled.addEventListener("change", () => edit("enabled", enabled.checked));
    const keep = text("retention_days", "Keep (days)", "5");
    if (server) {
      keep.disabled = true;
      keep.setAttribute("title", "Days kept are one value for every server. Change it under All servers.");
    }
    const databases = text("databases", "Databases", "18");
    const databasesCell = [databases];
    if (server) {
      /* A null edit is "use the all-servers list". Typing in the box gives the server its own list. */
      const shared = el("input", { type: "checkbox", "aria-label": "Use the all-servers list for " + c.collector, "data-field": "databases_inherited" });
      const inherits = () => ("databases" in edits() ? edits().databases === null : c.databases_inherited);
      shared.checked = inherits();
      if ("databases" in edits() && shared.checked) databases.value = c.shared_databases;
      databases.addEventListener("input", () => { shared.checked = inherits(); });
      shared.addEventListener("change", () => {
        if (shared.checked) {
          edit("databases", null, c.databases_inherited);
          databases.value = c.shared_databases;
        } else {
          if (!c.databases_inherited) databases.value = c.databases;
          edit("databases", databases.value, !c.databases_inherited);
        }
      });
      databasesCell.push(el("label", { title: "Clear this and leave the box blank for no list on this server." },
        [shared, el("span", { text: " Use the all-servers list" })]));
    }
    return {
      collector: c.collector,
      enabled: c.enabled,
      node: el("tr", { "data-collector": c.collector }, !canEdit ? [c.collector, c.enabled ? "Yes" : "No", c.frequency_minutes, c.run_at, c.retention_days, databasesText(c, server), c.source]
        .map((v) => el("td", { text: String(v) })) : [
        el("td", { text: c.collector }),
        el("td", {}, [enabled]),
        el("td", {}, [text("frequency_minutes", "Every (min)", "5")]),
        el("td", {}, [text("run_at", "Run at", "6")]),
        el("td", {}, [keep]),
        el("td", {}, databasesCell),
        el("td", { text: c.source }),
      ]),
    };
  });

  const none = el("div", { class: "mute-label", text: "No collectors match the filter." });
  const applyFilter = () => {
    const needle = schedules.find.trim().toLowerCase();
    let visible = 0;
    for (const row of rows) {
      row.node.hidden = (needle !== "" && !row.collector.toLowerCase().includes(needle)) || (schedules.disabledOnly && row.enabled);
      if (!row.node.hidden) visible++;
    }
    none.hidden = visible > 0;
  };
  find.addEventListener("input", () => { schedules.find = find.value; applyFilter(); });
  disabledOnly.addEventListener("change", () => { schedules.disabledOnly = disabledOnly.checked; applyFilter(); });
  applyFilter();

  const post = (method, path, payload, saved) => send(schedules, server, method, path, payload, saved);
  const scopeBody = server ? { server_name: server } : {};
  /* Drops the fields a write covered. A field edited during the write stays, and so do another server's edits. */
  const dropSent = (sent) => {
    if (schedules.server !== server) return;
    for (const [collector, draft] of sent) {
      const left = Object.entries(schedules.draft.get(collector) || {}).filter(([field, value]) => value !== draft[field]);
      if (left.length) schedules.draft.set(collector, Object.fromEntries(left));
      else schedules.draft.delete(collector);
    }
  };

  const save = button("Save", "save-schedules", async () => {
    const sent = [...schedules.draft];
    const built = sent.map(([collector, draft]) => scheduleChange(collector, draft));
    const refused = built.find((b) => b.error);
    if (refused) schedules.message = { message: refused.error, isError: true, server };
    else if (built.length === 0) schedules.message = { message: "Nothing to save.", isError: false, server };
    else if (!keepsHistory(built.map((b) => b.change), res.data.collectors)) return;
    else {
      const out = await post("PUT", "/api/collector-schedules", { ...scopeBody, changes: built.map((b) => b.change) }, "Saved. The service applies it on its next reload.");
      if (!out.isError) dropSent(sent);
    }
    await redraw(schedules, repaint);
  }, true);

  const reset = button("Reset to Defaults", "reset-schedules", async () => {
    /* Another scope was picked and its read is running: this button is on its way out (#13593). */
    if (schedules.server !== server) return;
    if (!window.confirm(server ? RESET_SERVER_CONFIRM : RESET_CONFIRM)) return;
    const sent = [...schedules.draft];
    const out = await post("POST", "/api/collector-schedules/reset", scopeBody, "Reset.");
    if (!out.isError) dropSent(sent);
    await redraw(schedules, repaint);
  });

  const applyAll = button("Apply Default to All Servers", "apply-default-to-all", async () => {
    if (!window.confirm(APPLY_ALL_CONFIRM)) return;
    const sent = [...schedules.draft];
    const out = await post("POST", "/api/collector-schedules/apply-default-to-all", {}, "Every server now follows the all-servers schedule.");
    if (!out.isError) dropSent(sent);
    await redraw(schedules, repaint);
  });

  mount(body, [
    ...head,
    table(["Collector", "Enabled", "Every (min)", "Run at", "Keep (days)", "Databases", "Value from"], rows.map((r) => r.node)),
    none,
    canEdit ? el("div", { class: "tag-field" }, [save, reset, applyAll]) : null,
  ]);
}
