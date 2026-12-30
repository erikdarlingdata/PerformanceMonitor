/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* Admin > Agent Identities (#14040): what each marked agent identity holds, the grants that appeared or vanished, and the three
   agent alerts. GET /api/agent-identities[?server_id=] answers all of it.
   GET /api/agent-activity answers the Activity section (#14086): what each marked login ran. The page changes nothing. */

import { VIZ } from "../panels.js";
import { distinctLabels, sharedNames } from "../server-order.js";
import { el, mount, captionStrip, loadingStrip, noticeStrip, apiGet } from "../util.js";
import { plainText } from "../plain-text.js";

const KIND_WORDS = { login: "Login", user_without_login: "User without login", contained_user: "Contained user" };

/* The row functions take `nameOf`, the sharedNames function of the answer's own servers. */
export function agentIdentityRows(data, nameOf) {
  return (data.identities || []).map((i) => ({
    server: nameOf(i.server_id, i.server_name),
    identity: i.principal_name,
    identity_id: i.identity_id,
    kind: KIND_WORDS[i.kind] || i.kind,
    marked_on: i.marked_on,
    captured: i.capture_time,
    state: i.capture_time ? (i.absent ? "Not in the catalog" : "Captured") : "No capture yet",
    grants: i.capture_time ? i.grant_count : null,
    administrative: (i.grants || []).filter((g) => g.administrative).map((g) => g.description).join(", ") || null,
    unread: unreadText(i),
    note: i.note,
  }));
}

/** The scopes the capture could not read. A carried one still shows its earlier grants, and any other is unknown. */
function unreadText(identity) {
  const listed = identity.unread_databases || [];
  if (listed.length === 0) return null;
  const more = identity.unread_count - listed.length;
  return listed.map((u) => (u.database === null ? "server permissions" : u.database) + (u.carried ? " (earlier grants shown)" : " (never read)")).join(", ") +
    (more > 0 ? " and " + more + " more" : "");
}

export function agentGrantRows(data, nameOf) {
  return (data.identities || []).flatMap((i) => (i.grants || []).map((g) => ({
    server: nameOf(i.server_id, i.server_name),
    identity: i.principal_name,
    identity_id: i.identity_id,
    database: g.database_name || null,
    grant: g.description,
    administrative: g.administrative ? "Yes" : null,
    captured: i.capture_time,
  })));
}

export function agentGrantChangeRows(data, nameOf) {
  return (data.changes || []).map((c) => ({
    seen: c.capture_time,
    after: c.previous_capture_time,
    server: nameOf(c.server_id, c.server_name),
    identity: c.principal_name,
    identity_id: c.identity_id,
    change: c.change === "appeared" ? "Appeared" : "Vanished",
    grant: c.description,
    administrative: c.administrative ? "Yes" : null,
  }));
}

export function agentIdentityAlertRows(data, nameOf) {
  return (data.alerts || []).map((a) => ({
    when: a.alert_time,
    server: nameOf(a.server_id, a.server_name),
    alert: a.metric_name,
    detail: a.detail,
    delivery: a.muted ? "Muted" : a.sent ? "Sent" : "Not sent",
  }));
}

function identitiesCut(data) {
  return data.identity_count > (data.identities || []).length;
}

/** Why the grant list has no rows. An identity past the cut can hold grants, so a cut list speaks only for the ones it shows. */
export function agentGrantsEmptyText(data) {
  return identitiesCut(data) ? "No grant is stored for the identities shown." : "No grant is stored.";
}

/** What the lists leave out, or null when they are whole. */
export function agentIdentityCutText(data) {
  const identities = data.identities || [];
  const cut = [];
  if (identitiesCut(data)) cut.push("the first " + identities.length + " of " + data.identity_count + " identities");
  if (identities.some((i) => i.grants_truncated)) cut.push("only part of the grants");
  else if (identities.some((i) => i.rows_truncated)) cut.push("only part of the login and user rows");
  if (data.changes_truncated) cut.push("the newest " + data.changes.length + " changes");
  if (data.alerts_truncated) cut.push("the newest " + data.alerts.length + " alerts");
  return cut.length === 0 ? null : "This page shows " + cut.join(", ") + ". Pick one server to see more.";
}

/** `picked` is the picked server's name, or null for all servers: a mark on another server is no part of that answer (#14135). */
export function noMarkText(picked) {
  return "No agent identity is marked" + (picked ? " on " + picked : "") + ".";
}

/** Why the change list has no rows. Without a capture nothing was compared, so it is not an all-clear. */
export function agentChangesEmptyText(data, picked) {
  if (!data.mark_count) return noMarkText(picked);
  if (!data.captured) return "No capture is stored yet, so changes are unknown.";
  const none = "No grant change is recorded in the last " + data.days + " days.";
  if (identitiesCut(data)) return none + " An identity with no capture yet is not covered, and only the identities shown were checked for one.";
  return none + ((data.identities || []).some((i) => !i.capture_time) ? " An identity with no capture yet is not covered." : "");
}

export function agentActivityRows(events, nameOf) {
  return events.map((e) => ({
    when: e.event_time,
    server: nameOf(e.server_id, e.server_name),
    identity: e.principal_name,
    identity_id: e.identity_id,
    database: e.database_name,
    type: e.event_type,
    app: e.client_app_name,
    request_tag: e.request_tag,
    duration_ms: e.duration_ms,
    rows: e.row_count,
    text: e.statement_text || e.object_name,
  }));
}

let serverId = "";
let identityFilter = "";
/* The name of the picked identity, and the server it was picked under. */
let identityPick = { name: "", serverId: "" };

function activityUrl(params) {
  const query = Object.entries(params).filter(([, value]) => value).map(([key, value]) => key + "=" + encodeURIComponent(value));
  return "/api/agent-activity" + (query.length ? "?" + query.join("&") : "");
}

/** The answer to draw, or null when the read failed. An answer without events has the words for the empty table. `res.message` can be
    the note that no collector ran, and without a mark the service's own message has the reason for that (#14135). */
function activityAnswer(res, marked) {
  if (res.kind === "data") return res.data || {};
  if (res.kind !== "empty") return null;
  return { message: !marked && res.data && res.data.message ? plainText(res.data.message) : res.message };
}

/** The Activity section. A pick of another identity starts a new read, and an answer to an older read is dropped. */
function activitySection(data, nameOf, generation, ctx) {
  const names = new Map((data.identities || []).map((i) => [String(i.identity_id), i.principal_name]));
  if (names.has(identityFilter)) identityPick = { name: names.get(identityFilter), serverId };
  /* A cut or changed list can lack the picked identity (#14086). Only another server's whole list shows that it does not apply. */
  else if (identityFilter && (identityPick.serverId === serverId || identitiesCut(data))) names.set(identityFilter, identityPick.name);
  else identityFilter = "";
  const section = el("div", {});
  const select = el("select", { "aria-label": "Activity identity" }, [el("option", { value: "", text: "All identities" })]
    .concat([...names].map(([id, name]) => el("option", { value: id, text: name + " (" + id + ")" }))));
  select.value = identityFilter;
  const head = [
    el("h3", { text: "Activity in the Last 7 Days" }),
    el("div", { class: "row-actions" }, [el("label", {}, [el("span", { text: "Identity " }), select])]),
  ];
  let read = 0;

  const show = (events, answer) => {
    const more = answer.next_before ? el("button", { type: "button", class: "btn", text: "Load more" }) : null;
    const problem = el("div", {});
    if (more) more.addEventListener("click", async () => {
      more.disabled = true;
      const mine = ++read;
      const res = await apiGet(activityUrl({ server_id: serverId, identity_id: identityFilter, before: answer.next_before, as_of: answer.window_end }));
      if (mine !== read || !ctx.isCurrent(generation)) return;
      const answered = activityAnswer(res, data.mark_count > 0);
      const bad = answered ? null : ctx.failure(res);
      if (bad) {
        more.disabled = false;
        return mount(problem, [bad]);
      }
      /* The window's oldest rows can be purged between two pages, and then the answer has no events. */
      show(events.concat(answered.events || []), answered);
    });
    mount(section, [
      ...head,
      answer.window_truncated && answer.truncation_note ? noticeStrip(answer.truncation_note) : null,
      VIZ.table({ activity: agentActivityRows(events, nameOf) }, {
        id: "agent-identities-activity", rowsKey: "activity", emptyText: answer.message || "No agent activity is stored.",
        columns: [
          { key: "when", label: "Time", format: "time" }, { key: "server", label: "Server" }, { key: "identity", label: "Identity" },
          { key: "identity_id", label: "Identity ID" }, { key: "database", label: "Database" }, { key: "type", label: "Type" }, { key: "app", label: "Application" },
          { key: "request_tag", label: "Request Tag" }, { key: "duration_ms", label: "Duration", format: "ms" }, { key: "rows", label: "Rows", format: "int" },
          { key: "text", label: "Text", clamp: true, mono: true },
        ],
      }),
      more, problem,
    ].filter(Boolean));
  };

  const load = async () => {
    const mine = ++read;
    mount(section, [...head, loadingStrip("Loading agent activity")]);
    const res = await apiGet(activityUrl({ server_id: serverId, identity_id: identityFilter }));
    if (mine !== read || !ctx.isCurrent(generation)) return;
    const answered = activityAnswer(res, data.mark_count > 0);
    if (!answered) return mount(section, [...head, ctx.failure(res)]);
    show(answered.events || [], answered);
  };
  select.addEventListener("change", () => {
    identityFilter = select.value;
    identityPick = { name: names.get(identityFilter) || "", serverId };
    return load();
  });
  return { section, load };
}

/* plainText drops a sentence that has a tool name, so this one says what the tool does (#14135). */
function pageCaption() {
  return captionStrip("Logins and users marked as AI agents, and what each one holds. An operator marks one through Darling's MCP server, with the tool that marks an agent identity.");
}

function serverLabels(servers) {
  return distinctLabels(servers.map((s) => ({ value: s.server_id, label: s.server_name, address: s.address })));
}

/** A pick takes the last server's tables off the page, so a slow read leaves none under the new name. */
function serverPicker(servers, body, ctx) {
  const select = el("select", { "aria-label": "Server" }, [el("option", { value: "", text: "All servers" })].concat(
    serverLabels(servers).map((o) => el("option", { value: String(o.value), text: o.label }))));
  select.value = serverId;
  const picker = el("div", { class: "row-actions" }, [el("label", {}, [el("span", { text: "Server " }), select])]);
  select.addEventListener("change", () => {
    serverId = select.value;
    mount(body, [pageCaption(), picker, loadingStrip("Loading agent identities")]);
    return ctx.repaint();
  });
  return picker;
}

/** Build the tab. `ctx` carries admin.js's own helpers: { failure, isCurrent(generation), repaint() }. */
export async function buildAgentIdentities(body, generation, ctx) {
  const res = await apiGet("/api/agent-identities" + (serverId ? "?server_id=" + encodeURIComponent(serverId) : ""));
  if (!ctx.isCurrent(generation)) return;
  const bad = ctx.failure(res);
  if (bad) return mount(body, [bad]);
  const data = res.data || {};
  const servers = data.servers || [];
  /* A server that left the list cannot stay picked: the select would show All servers over one server's rows. */
  if (serverId && !servers.some((s) => String(s.server_id) === serverId)) {
    serverId = "";
    return ctx.repaint();
  }

  const picked = serverId ? serverLabels(servers).find((o) => String(o.value) === serverId).label : null;
  const cut = agentIdentityCutText(data);
  const nameOf = sharedNames(servers.map((s) => ({ server_id: s.server_id, server_name: s.address, display_name: s.server_name })));
  const activity = activitySection(data, nameOf, generation, ctx);
  const table = (title, key, rows, columns, emptyText) => [
    el("h3", { text: title }),
    VIZ.table({ [key]: rows }, { id: "agent-identities-" + key, rowsKey: key, columns, emptyText }),
  ];
  const server = { key: "server", label: "Server" };
  const identity = { key: "identity", label: "Identity" };
  const identityId = { key: "identity_id", label: "Identity ID" };
  const administrative = { key: "administrative", label: "Administrative" };
  mount(body, [
    pageCaption(),
    serverPicker(servers, body, ctx),
    cut ? noticeStrip(cut) : null,
    ...table("Identities", "identities", agentIdentityRows(data, nameOf), [
      server, identity, identityId, { key: "kind", label: "Kind" }, { key: "marked_on", label: "Scope" }, { key: "state", label: "State" },
      { key: "captured", label: "Captured", format: "time" }, { key: "grants", label: "Grants" }, { ...administrative, wrap: true },
      { key: "unread", label: "Could not read", wrap: true }, { key: "note", label: "Note", wrap: true },
    ], data.mark_count > 0 ? "No marked identity applies to a SQL Server that Darling reads." : noMarkText(picked)),
    ...table("Current Grants", "grants", agentGrantRows(data, nameOf), [
      server, identity, identityId, { key: "database", label: "Database" }, { key: "grant", label: "Grant", wrap: true }, administrative,
      { key: "captured", label: "Captured", format: "time" },
    ], agentGrantsEmptyText(data)),
    ...table("Changes in the Last " + data.days + " Days", "changes", agentGrantChangeRows(data, nameOf), [
      { key: "seen", label: "Seen", format: "time" }, { key: "after", label: "Previous capture", format: "time" }, server, identity, identityId,
      { key: "change", label: "Change" }, { key: "grant", label: "Grant", wrap: true }, administrative,
    ], agentChangesEmptyText(data, picked)),
    ...table("Alerts in the Last " + data.days + " Days, Without Dismissed Ones", "alerts", agentIdentityAlertRows(data, nameOf), [
      { key: "when", label: "When", format: "time" }, server, { key: "alert", label: "Alert" }, { key: "detail", label: "Detail", wrap: true },
      { key: "delivery", label: "Delivery" },
    ], "No agent identity alert in the last " + data.days + " days, not counting dismissed ones."),
    activity.section,
  ].filter(Boolean));
  await activity.load();
}
