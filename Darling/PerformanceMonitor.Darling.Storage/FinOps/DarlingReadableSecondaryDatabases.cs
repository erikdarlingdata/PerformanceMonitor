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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// #13735: which databases are a readable secondary on a server, for the reads that judge an index by its usage counters. The
/// facts and the judgment are <see cref="DarlingQueryStoreReadableSecondary"/>'s, asked per database, so a forwarder counts.
/// </summary>
public static class DarlingReadableSecondaryDatabases
{
    /// <summary>
    /// <see cref="DarlingQueryStoreReadableSecondary.FactsSql"/> plus what that test says per database. $1 server_id, $2 the
    /// default of the <c>query_store_health</c> schedule. A group snapshot from before the newest properties row does not count,
    /// as for the role.
    /// </summary>
    public const string FactsSql = @"
SELECT
    facts.role,
    facts.fanout,
    facts.run_exists,
    facts.hints_rows,
    facts.hints_age,
    facts.hints_note,
    COALESCE((
        SELECT cs.enabled
        FROM config.config_collector_schedules AS cs
        WHERE cs.collector_name = 'query_store_health' AND (cs.server_id = $1 OR cs.server_id IS NULL)
        ORDER BY cs.server_id NULLS LAST
        LIMIT 1), $2),
    health.names,
    health.secondary_names,
    members.names
FROM (" + DarlingQueryStoreReadableSecondary.FactsSql + @"
) AS facts (role, replica, health_databases, health_secondary_databases, fanout, run_exists, hints_rows, hints_age, hints_note)
CROSS JOIN LATERAL (
    SELECT array_agg(h.database_name::text) AS names,
           array_agg(h.database_name::text) FILTER (WHERE (h.readonly_reason & 8) <> 0) AS secondary_names
    FROM v_query_store_health AS h
    WHERE h.server_id = $1
    AND   h.capture_time = (SELECT MAX(n.capture_time) FROM v_query_store_health AS n WHERE n.server_id = $1)
    AND   h.database_name <> 'tempdb'
    AND   UPPER(COALESCE(h.actual_state, '')) <> 'OFF') AS health
CROSS JOIN LATERAL (
    SELECT array_agg(d.database_name::text) AS names
    FROM ag_database_replica_states AS d
    WHERE d.server_id = $1
    AND   d.is_local
    AND   d.collection_time = (
        SELECT MAX(n.collection_time)
        FROM ag_database_replica_states AS n
        WHERE n.server_id = $1
        AND   n.collection_time >= (SELECT MAX(sp.collection_time) FROM server_properties AS sp WHERE sp.server_id = $1))) AS members";

    /// <summary>The names in <paramref name="databaseNames"/> that are a readable secondary here. One read, none without a name to ask about.</summary>
    public static async Task<IReadOnlySet<string>> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, IEnumerable<string?> databaseNames, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var secondary = new HashSet<string>(StringComparer.Ordinal);
        var asked = databaseNames.OfType<string>().ToHashSet(StringComparer.Ordinal);
        if (asked.Count == 0)
        {
            return secondary;
        }

        await using var command = dataSource.CreateCommand(FactsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = CollectorScheduleDefaults.All[QueryStoreHealthCollector.Instance.Name].DefaultEnabled });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return secondary;
        }

        HashSet<string>? Names(int i) => reader.IsDBNull(i) ? null : reader.GetFieldValue<string[]>(i).ToHashSet(StringComparer.Ordinal);

        var role = reader.IsDBNull(0) ? null : reader.GetString(0);
        long? fanout = reader.IsDBNull(1) ? null : reader.GetInt64(1);
        var runExists = reader.GetBoolean(2);
        var hintsNote = reader.IsDBNull(5) ? null : reader.GetString(5);
        var ownRun = DarlingQueryStoreReadableSecondary.OwnRunCapturedNothing(
            reader.IsDBNull(3) ? null : reader.GetInt64(3), reader.IsDBNull(4) ? null : reader.GetDouble(4), maxAge: null, hintsNote);
        var ownRunSaysSecondary = ownRun && DarlingQueryStoreReadableSecondary.OwnRunSaysSecondary(hintsNote);
        var captureRefreshes = reader.GetBoolean(6);
        var health = Names(7);
        var healthSecondary = Names(8);
        var members = Names(9);

        foreach (var name in asked)
        {
            bool? ownBit = health?.Contains(name) == true ? healthSecondary?.Contains(name) == true : null;
            /* A configured query_store_replica changes what is collected, not what the server is. */
            var judged = DarlingQueryStoreReadableSecondary.Message(
                name, role, ownBit is null ? 0 : 1, ownBit == true ? 1 : 0, replicaConfigured: false, captureRefreshes,
                fanout, runExists, ownRun, ownRunSaysSecondary) is not null;
            if (ReadableSecondaryIndexUsage.IsSecondaryCopy(role, members?.Contains(name), ownBit, judged))
            {
                secondary.Add(name);
            }
        }

        return secondary;
    }
}
