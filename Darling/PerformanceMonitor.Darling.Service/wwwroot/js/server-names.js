/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { apiGetFleet, currentStore } from "./util.js";
import { rememberedNames, sharedNames } from "./server-order.js";

/**
 * The function (key, name) => shown name for a page that lists rows by server (#14157), see sharedNames. It answers at once from the sidebar's
 * last fleet read. On a first load it joins the read the sidebar has in flight: await it beside the page's own read, not after it.
 * When the fleet cannot be read, every row keeps its name.
 */
export async function serverNamesForRows() {
  const known = rememberedNames(currentStore());
  if (known) return known;
  const res = await apiGetFleet();
  return sharedNames(res.kind === "data" && res.data ? res.data.cards : []);
}
