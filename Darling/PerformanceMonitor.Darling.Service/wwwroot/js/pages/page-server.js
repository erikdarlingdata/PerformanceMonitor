/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/** The body fields that name the server of a page action (#14262): the id of the card on screen decides, the name is for a page with no card. */
export function serverFields(server, serverId) {
  return serverId == null ? { server } : { server, server_id: serverId };
}
