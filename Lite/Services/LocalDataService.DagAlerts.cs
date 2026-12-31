/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// The server's LATEST <c>dag_link_states</c> snapshot (#12342) for the distributed availability group alerts, with that table's own
    /// MAX(collection_time) as the caller's freshness signal. Same two-step newest-instant shape as <see cref="GetLatestAgReplicaStatesAsync"/>
    /// (#4228). A server with no distributed group has no rows and returns a null time. Rows with no DAG or member name are dropped.
    /// </summary>
    public async Task<(DateTime? CollectionTimeUtc, List<DagLinkReading> Links)> GetLatestDagLinkStatesAsync(int serverId)
    {
        var links = new List<DagLinkReading>();
        using var connection = await OpenConnectionAsync();

        var newest = await FindNewestDagInstantAsync(connection, "dag_link_states", serverId, "dag_link_states");
        if (newest is null)
        {
            return (null, links);
        }

        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT dag_name, member_ag_name, role_desc, connected_state_desc, synchronization_health_desc, is_local,
       last_connect_error_description, endpoint_url
FROM dag_link_states
WHERE server_id = $1
AND   collection_time = $2
ORDER BY dag_name, member_ag_name";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(newest.Value, DateTimeKind.Unspecified) });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (reader.IsDBNull(0) || reader.IsDBNull(1))
            {
                continue;
            }

            links.Add(new DagLinkReading(
                reader.GetString(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetBoolean(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return (newest, links);
    }

    /// <summary>The server's LATEST <c>dag_link_db_states</c> snapshot (#12342), with its own newest time, gated apart from the link grain.</summary>
    public async Task<(DateTime? CollectionTimeUtc, List<DagLagReading> Databases)> GetLatestDagDatabaseStatesAsync(int serverId)
    {
        var databases = new List<DagLagReading>();
        using var connection = await OpenConnectionAsync();

        var newest = await FindNewestDagInstantAsync(connection, "dag_link_db_states", serverId, "dag_link_db_states", "dag_link_states");
        if (newest is null)
        {
            return (null, databases);
        }

        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT dag_name, member_ag_name, database_name, secondary_lag_seconds, is_suspended, is_local
FROM dag_link_db_states
WHERE server_id = $1
AND   collection_time = $2
ORDER BY dag_name, member_ag_name, database_name";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(newest.Value, DateTimeKind.Unspecified) });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (reader.IsDBNull(0) || reader.IsDBNull(1) || reader.IsDBNull(2))
            {
                continue;
            }

            databases.Add(new DagLagReading(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3)),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                reader.IsDBNull(5) ? null : reader.GetBoolean(5)));
        }

        return (newest, databases);
    }

    /// <summary>The newest snapshot of <paramref name="table"/>. Null when a later successful run of one of <paramref name="endedBy"/> found no row,
    /// because such a run stores nothing (#14354). Without a link there is no lag, so either collector ends the database rows.</summary>
    private static async Task<DateTime?> FindNewestDagInstantAsync(PerformanceMonitorLite.Database.LockedConnection connection, string table, int serverId, params string[] endedBy)
    {
        using var findCommand = connection.CreateCommand();
        findCommand.CommandText = $@"
SELECT n.collection_time
FROM (
    SELECT collection_time
    FROM {table}
    WHERE server_id = $1
    ORDER BY collection_time DESC
    LIMIT 1
) AS n
WHERE " + string.Join("\nAND   ", endedBy.Select(collector => $@"NOT EXISTS (
    SELECT 1
    FROM collection_log AS g
    WHERE g.server_id = $1
    AND   g.collection_time > n.collection_time
    AND   g.collector_name = '{collector}'
    AND   {DistributedGroupRole.EmptyRunSql})"));
        findCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await findCommand.ExecuteScalarAsync() is DateTime found
            ? DateTime.SpecifyKind(found, DateTimeKind.Utc)
            : null;
    }
}
