/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { apiGet, apiGetFleet } from "./util.js";
import { sharedNames } from "./server-order.js";

/**
 * The function (key, name) => shown name for a page that lists rows by server (#14157), see sharedNames. It reads every configured server,
 * because the fleet leaves disabled ones out and a list can still have rows for them. Await it beside the page's own read, not after it.
 * The fleet is the fallback. When neither can be read, every row keeps its name.
 */
export async function serverNamesForRows() {
  const all = await apiGet("/api/admin/servers");
  if (all.kind === "data" && all.data && Array.isArray(all.data.servers)) return sharedNames(all.data.servers);
  const res = await apiGetFleet();
  return sharedNames(res.kind === "data" && res.data ? res.data.cards : []);
}
