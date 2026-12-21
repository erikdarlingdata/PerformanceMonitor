/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// The server's latest <c>ag_replica_states</c> snapshot (#1696): the rows at that table's own MAX(collection_time),
    /// plus that timestamp so the caller can judge freshness. Darling's twin is <c>DarlingAgStatesReader</c>.
    ///
    /// <para>Two steps (#4228): an ordered-descent step one finds the newest instant (the index on
    /// <c>(server_id, collection_time)</c> answers it as a range scan), and step two reads the rows with an equality bound
    /// on it. A single correlated <c>collection_time = (SELECT MAX(...))</c> statement was far slower on a multi-server
    /// table. Lite reads one server per call, so an exact instant replaces Darling's <c>&gt;= floor</c> aggregate.</para>
    ///
    /// <para>Rows whose <c>ag_name</c> or <c>replica_server_name</c> is NULL are dropped: they are the alert's state-key
    /// identity and read NULL under WSFC quorum loss. A row that cannot be keyed cannot have an edge tracked, and a
    /// placeholder key would invent transitions. Zero rows is normal on a server with no Availability Groups.</para>
    /// </summary>
    public async Task<(DateTime? CollectionTimeUtc, List<AgReplicaReading> Replicas)> GetLatestAgReplicaStatesAsync(int serverId)
    {
        var replicas = new List<AgReplicaReading>();

        using var connection = await OpenConnectionAsync();

        DateTime? newest = null;
        using (var findCommand = connection.CreateCommand())
        {
            findCommand.CommandText = @"
SELECT collection_time
FROM ag_replica_states
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";
            findCommand.Parameters.Add(new DuckDBParameter { Value = serverId });

            if (await findCommand.ExecuteScalarAsync() is DateTime found)
            {
                newest = DateTime.SpecifyKind(found, DateTimeKind.Utc);
            }
        }

        if (newest is null)
        {
            return (null, replicas);
        }

        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT ag_name, replica_server_name, role_desc, connected_state_desc
FROM ag_replica_states
WHERE server_id = $1
AND   collection_time = $2
ORDER BY ag_name, replica_server_name";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(newest.Value, DateTimeKind.Unspecified) });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (reader.IsDBNull(0) || reader.IsDBNull(1))
            {
                continue;
            }

            replicas.Add(new AgReplicaReading(
                AgName: reader.GetString(0),
                ReplicaServerName: reader.GetString(1),
                RoleDesc: reader.IsDBNull(2) ? null : reader.GetString(2),
                ConnectedStateDesc: reader.IsDBNull(3) ? null : reader.GetString(3)));
        }

        return (newest, replicas);
    }

    /// <summary>
    /// The server's latest <c>ag_database_replica_states</c> snapshot (#1696), with its own MAX(collection_time). It is
    /// separate from <see cref="GetLatestAgReplicaStatesAsync"/> and freshness-gated by the caller, because the two AG
    /// collectors have independent schedules: a failing database-grain collector must not have the replica grain's healthy
    /// timestamp vouch for its stale rows, which would keep re-firing "AG Sync Fell Behind" off old lag readings.
    ///
    /// <para>The same two-step newest-instant split as <see cref="GetLatestAgReplicaStatesAsync"/> (#4228).</para>
    /// </summary>
    public async Task<(DateTime? CollectionTimeUtc, List<AgDatabaseReading> Databases)> GetLatestAgDatabaseReplicaStatesAsync(int serverId)
    {
        var databases = new List<AgDatabaseReading>();

        using var connection = await OpenConnectionAsync();

        DateTime? newest = null;
        using (var findCommand = connection.CreateCommand())
        {
            findCommand.CommandText = @"
SELECT collection_time
FROM ag_database_replica_states
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";
            findCommand.Parameters.Add(new DuckDBParameter { Value = serverId });

            if (await findCommand.ExecuteScalarAsync() is DateTime found)
            {
                newest = DateTime.SpecifyKind(found, DateTimeKind.Utc);
            }
        }

        if (newest is null)
        {
            return (null, databases);
        }

        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT ag_name, database_name, replica_server_name, secondary_lag_seconds, redo_queue_size,
       is_suspended, suspend_reason_desc
FROM ag_database_replica_states
WHERE server_id = $1
AND   collection_time = $2
ORDER BY ag_name, database_name, replica_server_name";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(newest.Value, DateTimeKind.Unspecified) });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (reader.IsDBNull(0) || reader.IsDBNull(1) || reader.IsDBNull(2))
            {
                continue;
            }

            databases.Add(new AgDatabaseReading(
                AgName: reader.GetString(0),
                DatabaseName: reader.GetString(1),
                ReplicaServerName: reader.GetString(2),
                SecondaryLagSeconds: reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3)),
                RedoQueueSizeKb: reader.IsDBNull(4) ? null : Convert.ToInt64(reader.GetValue(4)),
                IsSuspended: reader.IsDBNull(5) ? null : reader.GetBoolean(5),
                SuspendReasonDesc: reader.IsDBNull(6) ? null : reader.GetString(6)));
        }

        return (newest, databases);
    }
}
