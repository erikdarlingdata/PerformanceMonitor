/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #13738: what the store knows about a database that has no persistent version store row, for <c>get_pvs_stats</c> and the Viewer's grid.
/// Lite's twins are in its <c>LocalDataService.FinOps.Pvs.cs</c>. Every failure is "nothing known", as in <see cref="PgSecondaryReplicaScope"/>.
/// </summary>
public static class PgPvsMissingRowReads
{
    /// <summary>
    /// The local databases of each group that is the SECONDARY member of a distributed availability group, from the newest snapshots
    /// between $3 and $2 ($1 server_id), unless a later link run found no distributed group.
    /// On a distributed group's row the member's name is the local group's name.
    /// </summary>
    public const string ForwarderDatabasesSql = @"
SELECT DISTINCT d.database_name
FROM dag_link_states AS l
JOIN ag_database_replica_states AS d
  ON lower(d.ag_name) = lower(l.member_ag_name)
WHERE l.server_id = $1
AND   l.collection_time <= $2 AND l.collection_time >= $3
AND   l.collection_time = (SELECT MAX(x.collection_time) FROM dag_link_states AS x WHERE x.server_id = $1 AND x.collection_time <= $2 AND x.collection_time >= $3)
AND   l.is_local
AND   upper(l.role_desc) = 'SECONDARY'
AND   NOT EXISTS (
    SELECT 1 FROM collection_log AS g
    WHERE g.server_id = $1 AND g.collection_time > l.collection_time AND g.collection_time <= $2 AND g.collection_time >= $3
    AND   g.collector_name = 'dag_link_states' AND " + DistributedGroupRole.EmptyRunSql + @")
AND   d.server_id = $1
AND   d.collection_time <= $2 AND d.collection_time >= $3
AND   d.collection_time = (SELECT MAX(x.collection_time) FROM ag_database_replica_states AS x WHERE x.server_id = $1 AND x.collection_time <= $2 AND x.collection_time >= $3)
AND   d.is_local
AND   d.database_name IS NOT NULL";

    /// <summary>The rows of the names in $2 in the server's newest <c>database_config</c> capture, or with $3 its newest at or before that time.</summary>
    public const string ListedDatabasesSql = @"
SELECT c.database_name, c.is_accelerated_database_recovery_on, c.state_desc, c.capture_time
FROM v_database_config AS c
WHERE c.server_id = $1
AND   c.capture_time = (SELECT MAX(x.capture_time) FROM v_database_config AS x WHERE x.server_id = $1 AND ($3::timestamp IS NULL OR x.capture_time <= $3))
AND   c.database_name = ANY($2)";

    /// <summary>The databases this server holds as a distributed availability group's forwarder, as of <paramref name="asOfUtc"/>.</summary>
    public static async Task<IReadOnlyList<string>> ForwarderDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var names = new List<string>();
        try
        {
            await using var command = postgres.CreateCommand(ForwarderDatabasesSql);
            command.CommandTimeout = commandTimeoutSeconds;
            var asOf = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = asOf });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = asOf - AgReplicaScope.SnapshotFreshness });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken)) names.Add(reader.GetString(0));
            return names;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return [];
        }
    }

    /// <summary>The rows of <paramref name="names"/> on the newest list of databases, at or before <paramref name="asOfUtc"/> when given.</summary>
    public static async Task<IReadOnlyList<PvsListedDatabase>> ListedDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<string> names, DateTime? asOfUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var listed = new List<PvsListedDatabase>();
        if (names.Count == 0) return listed;
        try
        {
            await using var command = postgres.CreateCommand(ListedDatabasesSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = System.Linq.Enumerable.ToArray(names) });
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp,
                Value = asOfUtc is { } at ? DateTime.SpecifyKind(at, DateTimeKind.Unspecified) : DBNull.Value,
            });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                listed.Add(new PvsListedDatabase(
                    reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetBoolean(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2), DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)));
            }

            return listed;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return [];
        }
    }
}
