/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* Admin > Server Actions (#6269): each server's agent action switches, who changed each and when, and an on/off control.
     GET /api/server-actions                          {can_decide, signed_in_admin, servers: [{server_id, server_name, engine, engine_kind, engine_name, actions: [{action, valid, enabled, set_by, updated_at_utc}]}]}
     PUT /api/servers/{id}/actions/{action}           {"enabled": true|false}  ->  200 {status: set|unchanged, message}; 403 viewer role; 404; 409 wrong engine
   Every switch is off until a person turns it on. Turning one ON shows a plain warning first and writes only after the person confirms it.
   The tab decides only under the admin store login. Under the viewer role (managed and compose stores) the list still shows and the page says so;
   a change the store refuses answers 403 with its own sentence, which is shown as it came.
   Self-contained: admin.js hands this file its helpers, so a change here never touches that file's tab code. */

import { VIZ } from "../panels.js";
import { el, mount, showRefusal, errorStrip, noticeStrip, captionStrip, adminListOnlyNote, apiGet, apiWrite } from "../util.js";
import { serverNamesForRows } from "../server-names.js";

/** The registry's engine word as the page says it: sqlserver is SQL Server and postgres is PostgreSQL. Any other value is shown as it came. */
export function engineWord(engine) {
  if (engine == null || engine === "") return "—";
  const e = String(engine).trim().toLowerCase();
  return e === "sqlserver" ? "SQL Server" : e === "postgres" || e === "postgresql" ? "PostgreSQL" : String(engine);
}

export const SERVER_ACTION_COLUMNS = [
  { key: "server", label: "Server" },
  { key: "engine", label: "Engine", display: (r) => engineWord(r.engine) },
  { key: "action", label: "Action" },
  { key: "state", label: "Switch" },
  { key: "set_by", label: "Changed by" },
  { key: "changed", label: "Changed", format: "time" },
  { key: "note", label: "Note", wrap: true },
];

/** The person a switch was changed by, without the journal's "person:" prefix; an agent or MCP caller keeps its own spelling. */
export function serverActionChangedBy(setBy) {
  return typeof setBy === "string" && setBy.startsWith("person:") && setBy.length > 7 ? setBy.slice(7) : setBy || null;
}

const ENGINE_CANNOT_RUN =
  "This server's engine can't run this action. Turn it off to clear it.";

const listOnly = (managed, adminWritesOff) => adminListOnlyNote(managed, "this page lists the switches only", "To turn one on or off", adminWritesOff);
const NOT_SIGNED_IN =
  "Sign in as a dashboard admin, or use the Viewer app, to change a switch.";
const CAN_DECIDE =
  "A switch lets agents change that server, and is off until a person turns it on. It also needs the remediation login and grants, " +
  "see the Darling README. Changes are journaled and recorded with your name.";

/** An action in plain words. */
export function serverActionLabel(action) {
  if (action === "force_plan") return "Force or unforce plans";
  if (action === "evict_plan") return "Evict plans from the plan cache";
  if (action === "kill_session") return "Kill sessions";
  if (action === "recompile_module") return "Recompile procedures, functions and triggers";
  if (action === "create_plan_guide") return "Create plan guides";
  if (action === "drop_plan_guide") return "Drop plan guides";
  return action;
}

function serverActionLets(action) {
  if (action === "force_plan") return "force or unforce a Query Store plan";
  if (action === "evict_plan") return "evict a plan from the plan cache";
  if (action === "kill_session") return "kill a session";
  if (action === "recompile_module") return "recompile a procedure, function or trigger";
  if (action === "create_plan_guide") return "create a plan guide";
  if (action === "drop_plan_guide") return "drop a plan guide";
  return action;
}

/** What the person reads before a switch is turned ON: what an agent may then do, what it needs, and that it is journaled. */
export function serverActionWarning(serverName, action) {
  return "Turning this on lets agents change " + serverName + ": they will be able to " + serverActionLets(action) + " on it. " +
    "It also needs the remediation login for this server, with the grants the Darling README describes. " +
    "Every agent change is journaled, and can be undone where that is possible.";
}

/** One row per server and per action its engine can run, plus a switch that is on but that the engine cannot run (shown with a note; it can only be turned off).
    `nameOf` gives the shown server name, see serverNamesForRows. */
export function serverActionRows(data, nameOf = (id, name) => name) {
  const servers = data && Array.isArray(data.servers) ? data.servers : [];
  const rows = [];
  for (const s of servers) {
    /* The service parses the registry's spelling (pg, aurora, mixed case) with the shared parser and answers engine_kind; this page never parses it. */
    const postgres = s.engine_kind === "postgresql";
    for (const a of Array.isArray(s.actions) ? s.actions : []) {
      if (a.valid !== true && a.enabled !== true) continue;
      rows.push({
        server_id: s.server_id,
        server_name: s.server_name,
        server: nameOf(s.server_id, s.server_name),
        engine: s.engine_name || (postgres ? "PostgreSQL" : "SQL Server"),
        action: serverActionLabel(a.action),
        action_key: a.action,
        can_run: a.valid === true,
        note: a.valid === true ? "" : ENGINE_CANNOT_RUN,
        enabled: a.enabled === true,
        state: a.enabled === true ? "ON" : "off",
        set_by: serverActionChangedBy(a.set_by),
        changed: a.updated_at_utc || null,
      });
    }
  }
  return rows;
}

/** A change's answer in plain words: { message, isError }. A refusal keeps the store's own sentence. */
export function serverActionOutcome(res) {
  if (!res || res.expired) return { message: null, isError: true };
  if (res.status === 0) return { message: res.message || "Network error.", isError: true };
  const body = res.body && typeof res.body === "object" ? res.body : null;
  if (res.status === 200 && body && (body.status === "set" || body.status === "unchanged")) return { message: body.message || "Done.", isError: false };
  const said = body && typeof body.message === "string" ? body.message : body && typeof body.error === "string" ? body.error : "";
  if ([400, 403, 404, 409, 503].includes(res.status)) return { message: said || "The switch was not changed.", isError: true };
  return { message: "The switch was not changed. The service answered " + res.status + "." + (said ? " " + said : ""), isError: true };
}

let status = null;
let busy = false;
let pending = null;
/* What the last draw put at the top of the tab for the person to read next: the Turn on question, or a refusal (#13014). */
let attentionNode = null;
/* Every switch button on screen (#6310). A click while another change is in flight used to hit `if (busy) return;` and vanish with no
   message (4 of 5 back-to-back off/on cycles lost a click). Now the buttons are disabled the moment a change starts, so a click can
   never be taken and dropped, and a "Saving" line shows until the answer is in; a button drawn mid-save is born disabled. */
const switchButtons = new Set();

function setBusy(value) {
  busy = value;
  for (const b of switchButtons) b.disabled = value;
}

/** The saving line a person reads while a change is in flight. */
export const SAVING_SWITCH = "Saving the switch change. The switches are locked until it finishes.";

/** A button of this tab: disabled while a change is in flight, and tracked so the next change disables it at once. */
function switchButton(props) {
  const b = el("button", props);
  b.disabled = busy;
  switchButtons.add(b);
  return b;
}

/** Build the tab. `ctx` carries admin.js's own helpers: { getSession, failure, isCurrent(generation), repaint() }. */
export async function buildServerActions(body, generation, ctx) {
  const [res, nameOf] = await Promise.all([apiGet("/api/server-actions"), serverNamesForRows()]);
  if (!ctx.isCurrent(generation)) return;
  switchButtons.clear();
  const nodes = [];
  const statusStrip = status ? (status.isError ? errorStrip(status.message) : noticeStrip(status.message)) : null;
  if (statusStrip) nodes.push(statusStrip);
  const question = pending ? warningPanel(pending, ctx) : null;
  if (question) nodes.push(question);
  attentionNode = question || (status && status.isError ? statusStrip : null);
  const bad = ctx.failure(res);
  if (bad) return mount(body, nodes.concat([bad]));
  const data = res.data || {};
  const canDecide = data.can_decide === true;
  let notice = canDecide ? CAN_DECIDE : data.signed_in_admin === false ? NOT_SIGNED_IN : null;
  if (notice === null) {
    const session = await ctx.getSession();
    notice = listOnly(session.managed_store === true, session.admin_writes_off === true);
  }
  nodes.push(captionStrip(notice));
  /* The on/off control sits before Note, so it stays on screen at 1280 px beside a long note. */
  const changeColumn = {
    key: "change", label: "Change", csv: false, copy: false,
    render: (row) => (row ? switchButton({
      class: "btn", type: "button", text: row.enabled ? "Turn off" : "Turn on...",
      "aria-label": (row.enabled ? "Turn off " : "Turn on ") + row.action + " on " + row.server,
      onClick: () => (row.enabled ? change(row, false, ctx) : ask(row, ctx)),
    }) : null),
  };
  const columns = canDecide
    ? SERVER_ACTION_COLUMNS.filter((c) => c.key !== "note").concat([changeColumn], SERVER_ACTION_COLUMNS.filter((c) => c.key === "note"))
    : SERVER_ACTION_COLUMNS;
  nodes.push(VIZ.table({ switches: serverActionRows(data, nameOf) }, { rowsKey: "switches", columns, emptyText: "No server is registered." }));
  mount(body, nodes);
}

/** Turning a switch ON asks first: what it lets an agent do, what it needs, and that it is journaled. */
async function ask(row, ctx) {
  if (busy) return;
  pending = { row };
  status = null;
  await ctx.repaint();
  /* The button pressed can be far down the list, and the question is above it. */
  showRefusal(attentionNode);
}

function warningPanel(p, ctx) {
  const row = p.row;
  return el("div", { class: "notice", role: "alertdialog", "aria-label": "Turn on " + row.action + " on " + row.server }, [
    el("p", { class: "mute-label", text: "Turn on: " + row.action + " on " + row.server }),
    el("p", { text: serverActionWarning(row.server, row.action_key) }),
    el("div", { class: "row-actions" }, [
      switchButton({ class: "btn primary", type: "button", text: "Turn it on", onClick: () => change(row, true, ctx) }),
      switchButton({ class: "btn", type: "button", text: "Cancel", onClick: () => { pending = null; ctx.repaint(); } }),
    ]),
  ]);
}

async function change(row, enabled, ctx) {
  if (busy) return;
  setBusy(true);
  pending = null;
  status = { message: SAVING_SWITCH, isError: false };
  ctx.repaint();
  try {
    const out = serverActionOutcome(await apiWrite("PUT", "/api/servers/" + encodeURIComponent(row.server_id) + "/actions/" + encodeURIComponent(row.action_key), { enabled }));
    /* The service's sentence has the plain name, which two servers can share (#14157). */
    const shared = row.server === row.server_name ? "" : row.server + ": ";
    if (out.message) status = { message: shared + out.message, isError: out.isError };
  } catch (e) {
    status = { message: "Could not change the switch: " + (e && e.message ? e.message : String(e)), isError: true };
  } finally {
    setBusy(false);
  }
  await ctx.repaint();
  showRefusal(attentionNode);
}

/** Clears the last answer; admin.js calls it when the person leaves the tab. */
export function resetServerActionsStatus() {
  status = null;
  pending = null;
}
