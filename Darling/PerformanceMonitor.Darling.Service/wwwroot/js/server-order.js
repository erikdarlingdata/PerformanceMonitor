/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* One order for every server list on the web: the sidebar's. The sidebar sorts by display name, favourites first;
   a pick list that sorted another way (the registry's order, or list_servers' order) put the same servers in a
   different order from the sidebar beside it. The sidebar, the pickers and the scope lists all sort through here.

   The favourites are keyed on the numeric server id the fleet cards carry. list_servers rows carry no id, so the sidebar
   hands every fleet read to rememberFleet() and a row without an id borrows the one the last fleet read gave its
   server_name. Before the first fleet read nothing is known, and the order is the plain display-name order. */

import { favoritesFirst } from "./viewer-local.js";

/** server_name -> server_id from the last fleet read. */
let idByName = new Map();

function labelOf(r) {
  return String((r && (r.display_name || r.label || r.server_name || r.value)) || "");
}

/** The sidebar's comparator: display name (falling back to the server name), as the user reads it. */
export function byDisplayName(a, b) {
  return labelOf(a).localeCompare(labelOf(b));
}

/** What sharedNames made of the last fleet read, and the store it was for (null without a front door). */
let fleetNames = null;

/** The sharedNames answer the sidebar's last fleet read of `store` gave, or null before the first one. */
export function rememberedNames(store) {
  return fleetNames && fleetNames.store === (store ?? null) ? fleetNames.labelOf : null;
}

/** Remember which server_id each server_name has, from the cards of a /api/fleet read of `store`. */
export function rememberFleet(cards, store) {
  fleetNames = { store: store ?? null, labelOf: sharedNames(cards) };
  const next = new Map();
  for (const c of Array.isArray(cards) ? cards : []) {
    if (!c || !Number.isInteger(c.server_id)) continue;
    if (c.server_name) next.set(c.server_name, c.server_id);
    if (c.display_name && !next.has(c.display_name)) next.set(c.display_name, c.server_id);
  }
  idByName = next;
}

function idOf(r) {
  if (!r) return undefined;
  if (Number.isInteger(r.server_id)) return r.server_id;
  return idByName.get(r.server_name || r.value) ?? idByName.get(r.display_name);
}

/**
 * A copy of `rows` in the sidebar's order. A row is a list_servers row (`server_name`, `display_name`), a fleet card
 * (`server_id` too) or a picker option (`value`, `label`): whichever of those names it has is used.
 */
export function orderServers(rows) {
  const keyed = (rows || []).map((r) => ({ r, server_id: idOf(r), display_name: labelOf(r) }));
  keyed.sort(favoritesFirst(byDisplayName));
  return keyed.map((k) => k.r);
}

/**
 * The picker options in `options`, each with a label no other one has: a shared `label` carries the server's address, `address` or else
 * `value`. The address stands alone when it starts with the label, as host:database does for an Azure SQL database with no typed name.
 */
export function distinctLabels(options) {
  /* The second pass is for a typed name that equals the address the first one gave to another option. */
  return withAddresses(withAddresses(options));
}

/**
 * For a list that names a server per row (#14157): a function (key, name) that gives what the row shows. `rows` is every fleet card or
 * list_servers row, `key` the row's server_id or connection key. Only a name another server has too gets the address. A row whose server is
 * not in `rows`, or that carries another name than `rows` does, keeps its name.
 */
export function sharedNames(rows) {
  const all = (rows || []).map((r) => ({ id: r.server_id, value: r.server_name, label: r.display_name || r.server_name }));
  const shared = new Map();
  distinctLabels(all).forEach((o, i) => {
    if (o.label === all[i].label) return;
    for (const key of [o.id, o.value]) if (key != null) shared.set(key, { name: all[i].label, label: o.label });
  });
  return (key, name) => {
    const server = shared.get(key);
    return server && server.name === name ? server.label : name;
  };
}

function withAddresses(options) {
  const count = new Map();
  for (const o of options) count.set(o.label, (count.get(o.label) || 0) + 1);
  return options.map((o) => {
    const address = String(o.address ?? o.value ?? "");
    if (count.get(o.label) < 2 || !address) return o;
    return { ...o, label: address.startsWith(o.label) ? address : o.label + " (" + address + ")" };
  });
}

/**
 * The name a person reads for the server whose connection key is `key` (#6157): the display name the fleet cards or
 * list_servers rows carry, or the key itself when the server is not in `rows` or has no display name.
 */
export function displayNameFor(rows, key) {
  if (key == null || key === "") return "";
  for (const r of Array.isArray(rows) ? rows : []) {
    if (r && r.server_name === key) return r.display_name || key;
  }
  return key;
}
