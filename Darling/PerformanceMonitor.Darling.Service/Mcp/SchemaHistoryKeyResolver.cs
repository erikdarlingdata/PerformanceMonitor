/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #7643: what a server and a database name mean in the schema history. <see cref="Keys"/> are the history keys to read (with no database,
/// every key the server writes to or reads from). <see cref="ResolvedFromAg"/> is true when a key is an availability group's.
/// <see cref="DatabaseUntracked"/> is true for a named database with no state row and no group, so a miss there is not a true negative.
/// <see cref="SessionNotRunning"/> is true when the server row of a finished pass shows no running session.
/// </summary>
internal sealed record SchemaHistoryResolution(bool Collected, IReadOnlyList<SchemaHistoryKey> Keys, string? Database, bool ResolvedFromAg)
{
    public bool DatabaseUntracked { get; init; }

    public bool SessionNotRunning { get; init; }
}

/// <summary>
/// #7643: maps (server, database) to the key the history is stored under. An availability group's database is stored under the group
/// (<c>ag_group_id</c>) from whichever replica was primary, so a read through a secondary must land on the group's rows.
/// <para>The key comes from <c>collect.schema_capture_state</c> first (<c>history_ag_group_id</c> or <c>history_server_id</c>). A database
/// held only as a secondary is never tracked there, so the second source is <c>collect.ag_database_replica_states</c>, newest sighting within
/// a week, the table <c>get_ag_health</c> reads. With neither, the key is the server's own.</para>
/// </summary>
internal static class SchemaHistoryKeyResolver
{
    internal static async Task<SchemaHistoryResolution> ResolveAsync(
        NpgsqlConnection connection, int serverId, string? database, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var states = await SchemaCaptureStateStore.LoadAsync(connection, serverId, cancellationToken);
        if (states.Count == 0)
        {
            return new SchemaHistoryResolution(false, [], database, false);
        }

        var databaseStates = states.Where(s => s.DatabaseName.Length > 0).ToList();

        /* A finished pass stamps the server row; with no session position on it, nor on a database row (Azure SQL Database keeps one per
           database), the session was not running when the passes ran. */
        var serverRow = states.FirstOrDefault(s => s.DatabaseName.Length == 0);
        var sessionNotRunning = serverRow is { LastSeenInScopeAt: not null, SessionCreateTime: null }
            && databaseStates.All(s => s.SessionCreateTime is null);
        if (database is not null)
        {
            /* #13608: the exact name on either source wins over a name that matches by letter case alone. */
            var row = databaseStates.FirstOrDefault(s => string.Equals(s.DatabaseName, database, StringComparison.Ordinal));
            IReadOnlyList<SchemaAgMembership> memberships = [];
            if (row is null)
            {
                memberships = await SchemaHistoryReader.ReadAgMembershipsAsync(connection, serverId, database, nowUtc, cancellationToken);
                var exact = memberships.Where(m => string.Equals(m.DatabaseName, database, StringComparison.Ordinal)).ToList();
                if (exact.Count > 0)
                {
                    memberships = exact;
                }
                else
                {
                    row = databaseStates.FirstOrDefault(s => string.Equals(s.DatabaseName, database, StringComparison.OrdinalIgnoreCase));
                }
            }

            if (row is not null)
            {
                if (row.HistoryAgGroupId is not null && memberships.Count == 0)
                {
                    memberships = await SchemaHistoryReader.ReadAgMembershipsAsync(connection, serverId, row.DatabaseName, nowUtc, cancellationToken);
                }

                var key = KeyOf(serverId, row, memberships);
                return new SchemaHistoryResolution(true, [key], row.DatabaseName, key.AgGroupId is not null) { SessionNotRunning = sessionNotRunning };
            }

            if (memberships.Count > 0)
            {
                return new SchemaHistoryResolution(true, [new SchemaHistoryKey(null, memberships[0].GroupId, memberships[0].AgName)], memberships[0].DatabaseName, true)
                {
                    SessionNotRunning = sessionNotRunning,
                };
            }

            return new SchemaHistoryResolution(true, [new SchemaHistoryKey(serverId, null, null)], database, false) { DatabaseUntracked = true };
        }

        var keys = new List<SchemaHistoryKey> { new(serverId, null, null) };
        var held = await SchemaHistoryReader.ReadAgMembershipsAsync(connection, serverId, null, nowUtc, cancellationToken);
        foreach (var key in databaseStates.Select(s => KeyOf(serverId, s, held)).Where(k => k.AgGroupId is not null))
        {
            AddGroup(keys, key.AgGroupId!.Value, key.AgName);
        }

        foreach (var m in held)
        {
            AddGroup(keys, m.GroupId, m.AgName);
        }

        return new SchemaHistoryResolution(true, keys, null, keys.Any(k => k.AgGroupId is not null)) { SessionNotRunning = sessionNotRunning };
    }

    /* #13907: a former primary's row keeps the group's id when the new primary already writes under the database's own id. */
    private static SchemaHistoryKey KeyOf(int serverId, SchemaCaptureStateRow row, IReadOnlyList<SchemaAgMembership> memberships) =>
        row.HistoryAgGroupId is { } group
            ? new SchemaHistoryKey(null, memberships.FirstOrDefault(m => m.ReportedId == group && string.Equals(m.DatabaseName, row.DatabaseName, StringComparison.Ordinal))?.GroupId ?? group, null)
            : new SchemaHistoryKey(row.HistoryServerId ?? serverId, null, null);

    private static void AddGroup(List<SchemaHistoryKey> keys, Guid group, string? agName)
    {
        if (keys.All(k => k.AgGroupId != group))
        {
            keys.Add(new SchemaHistoryKey(null, group, agName));
        }
    }
}
