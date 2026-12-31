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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The distributed AG link reads (#12342): each monitored server's newest <c>dag_link_states</c> and <c>dag_link_db_states</c> snapshots.
/// <see cref="DarlingAgStatesReader"/> never sees these rows, because the AG collectors skip <c>is_distributed = 1</c> groups.
/// <para>Two steps like that reader (#4228): newest instant per server by ordered descent, then rows with a literal lower bound on
/// <c>collection_time</c> so TimescaleDB can exclude chunks. It shares <see cref="DarlingAgStatesReader.SplitCurrentAndStale"/>, so a
/// server whose DAG collection stopped does not drag the floor back, and the <c>servers.is_enabled</c> and
/// unregistered-server exclusions. The two tables are windowed independently, as their collectors sweep
/// separately.</para>
/// </summary>
public static class DarlingDagLinkReader
{
    /// <summary>A run that finds no row stores none, so a later successful run without rows ends a server's snapshot (#14354). The log read is a
    /// scalar with a LIMIT, so it stays one short index descent per server and never becomes a join over the whole log.</summary>
    public const string LinkNewestInstantSql = $"""
        SELECT s.server_id, l.collection_time
        FROM servers AS s
        CROSS JOIN LATERAL
        (
            SELECT r.collection_time
            FROM dag_link_states AS r
            WHERE r.server_id = s.server_id
            ORDER BY r.collection_time DESC
            LIMIT 1
        ) AS l
        WHERE ($1::integer IS NULL OR s.server_id = $1)
          AND
          (
              SELECT g.collection_time
              FROM collection_log AS g
              WHERE g.server_id = s.server_id
                AND g.collector_name = 'dag_link_states'
                AND g.collection_time > l.collection_time
                AND {DistributedGroupRole.EmptyRunSql}
              ORDER BY g.collection_time DESC
              LIMIT 1
          ) IS NULL
        """;

    /// <summary>Without a link there is no lag, so an empty run of either collector ends the database rows. One log read per collector, because each
    /// takes its newest row through the index on server, collector and time.</summary>
    public const string DatabaseNewestInstantSql = $"""
        SELECT s.server_id, l.collection_time
        FROM servers AS s
        CROSS JOIN LATERAL
        (
            SELECT d.collection_time
            FROM dag_link_db_states AS d
            WHERE d.server_id = s.server_id
            ORDER BY d.collection_time DESC
            LIMIT 1
        ) AS l
        WHERE ($1::integer IS NULL OR s.server_id = $1)
          AND
          (
              SELECT g.collection_time
              FROM collection_log AS g
              WHERE g.server_id = s.server_id
                AND g.collector_name = 'dag_link_db_states'
                AND g.collection_time > l.collection_time
                AND {DistributedGroupRole.EmptyRunSql}
              ORDER BY g.collection_time DESC
              LIMIT 1
          ) IS NULL
          AND
          (
              SELECT g.collection_time
              FROM collection_log AS g
              WHERE g.server_id = s.server_id
                AND g.collector_name = 'dag_link_states'
                AND g.collection_time > l.collection_time
                AND {DistributedGroupRole.EmptyRunSql}
              ORDER BY g.collection_time DESC
              LIMIT 1
          ) IS NULL
        """;

    /// <summary>$1 the floor (naive UTC), $2 an optional server_id filter.</summary>
    public const string LinkStatesSql = $"""
        SELECT
            r.server_id,
            r.server_name,
            r.collection_time,
            r.dag_name,
            r.member_ag_name,
            r.role_desc,
            r.operational_state_desc,
            r.connected_state_desc,
            r.synchronization_health_desc,
            r.availability_mode_desc,
            r.failover_mode_desc,
            r.seeding_mode_desc,
            r.endpoint_url,
            r.is_local,
            r.last_connect_error_number,
            r.last_connect_error_description,
            r.last_connect_error_time,
            r.group_id
        FROM dag_link_states AS r
        JOIN
        (
            SELECT server_id, MAX(collection_time) AS max_collection_time
            FROM dag_link_states
            WHERE collection_time >= $1
              AND ($2::integer IS NULL OR server_id = $2)
            GROUP BY server_id
        ) AS latest
            ON r.server_id = latest.server_id
            AND r.collection_time = latest.max_collection_time
        JOIN servers AS s
            ON s.server_id = r.server_id
            AND s.is_enabled
        WHERE r.collection_time >= $1
          AND ($2::integer IS NULL OR r.server_id = $2)
          AND NOT EXISTS
          (
              SELECT 1
              FROM collection_log AS g
              WHERE g.server_id = r.server_id
                AND g.collector_name = 'dag_link_states'
                AND g.collection_time >= $1
                AND g.collection_time > r.collection_time
                AND {DistributedGroupRole.EmptyRunSql}
          )
        ORDER BY r.server_name, r.dag_name, r.member_ag_name
        """;

    /// <summary>$1 the floor (naive UTC), $2 an optional server_id filter.</summary>
    public const string DatabaseStatesSql = $"""
        SELECT
            d.server_id,
            d.server_name,
            d.collection_time,
            d.dag_name,
            d.member_ag_name,
            d.database_name,
            d.is_local,
            d.synchronization_state_desc,
            d.synchronization_health_desc,
            d.is_suspended,
            d.suspend_reason_desc,
            d.log_send_queue_size,
            d.log_send_rate,
            d.redo_queue_size,
            d.redo_rate,
            d.secondary_lag_seconds,
            d.last_commit_time,
            d.last_hardened_time,
            d.group_id
        FROM dag_link_db_states AS d
        JOIN
        (
            SELECT server_id, MAX(collection_time) AS max_collection_time
            FROM dag_link_db_states
            WHERE collection_time >= $1
              AND ($2::integer IS NULL OR server_id = $2)
            GROUP BY server_id
        ) AS latest
            ON d.server_id = latest.server_id
            AND d.collection_time = latest.max_collection_time
        JOIN servers AS s
            ON s.server_id = d.server_id
            AND s.is_enabled
        WHERE d.collection_time >= $1
          AND ($2::integer IS NULL OR d.server_id = $2)
          AND NOT EXISTS
          (
              SELECT 1
              FROM collection_log AS g
              WHERE g.server_id = d.server_id
                AND g.collector_name = 'dag_link_db_states'
                AND g.collection_time >= $1
                AND g.collection_time > d.collection_time
                AND {DistributedGroupRole.EmptyRunSql}
          )
          AND NOT EXISTS
          (
              SELECT 1
              FROM collection_log AS g
              WHERE g.server_id = d.server_id
                AND g.collector_name = 'dag_link_states'
                AND g.collection_time >= $1
                AND g.collection_time > d.collection_time
                AND {DistributedGroupRole.EmptyRunSql}
          )
        ORDER BY d.server_name, d.dag_name, d.member_ag_name, d.database_name
        """;

    /// <summary>One link row: one distributed AG and member AG, as the reporting server sees it. <c>MemberAgName</c> is an availability
    /// group's name, not a server's.</summary>
    public readonly record struct LinkStateRow(
        int ServerId,
        string ServerName,
        DateTime CollectionTime,
        string? DagName,
        string? MemberAgName,
        string? RoleDesc,
        string? OperationalStateDesc,
        string? ConnectedStateDesc,
        string? SynchronizationHealthDesc,
        string? AvailabilityModeDesc,
        string? FailoverModeDesc,
        string? SeedingModeDesc,
        string? EndpointUrl,
        bool? IsLocal,
        long? LastConnectErrorNumber,
        string? LastConnectErrorDescription,
        DateTime? LastConnectErrorTime,
        string? GroupId);

    /// <summary>One database row of one link. Queue sizes are KB and rates KB/s.</summary>
    public readonly record struct LinkDatabaseStateRow(
        int ServerId,
        string ServerName,
        DateTime CollectionTime,
        string? DagName,
        string? MemberAgName,
        string? DatabaseName,
        bool? IsLocal,
        string? SynchronizationStateDesc,
        string? SynchronizationHealthDesc,
        bool? IsSuspended,
        string? SuspendReasonDesc,
        long? LogSendQueueSize,
        long? LogSendRate,
        long? RedoQueueSize,
        long? RedoRate,
        long? SecondaryLagSeconds,
        DateTime? LastCommitTime,
        DateTime? LastHardenedTime,
        string? GroupId);

    /// <summary>Every link row of each server's newest <c>dag_link_states</c> snapshot.</summary>
    public static Task<List<LinkStateRow>> GetLinkStatesAsync(
        NpgsqlDataSource postgres, int? serverIdFilter, DateTime nowUtc, CancellationToken cancellationToken = default) =>
        GetLinkStatesAsync(postgres, serverIdFilter, nowUtc, null, cancellationToken);

    /// <summary>The same read at a past time (#13582), or now when <paramref name="asOfUtc"/> is null.</summary>
    public static async Task<List<LinkStateRow>> GetLinkStatesAsync(
        NpgsqlDataSource postgres, int? serverIdFilter, DateTime nowUtc, DateTime? asOfUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<LinkStateRow>();
        await ReadNewestAsync(
            postgres, LinkNewestInstantSql, LinkStatesSql, serverIdFilter, nowUtc, asOfUtc,
            reader => rows.Add(new LinkStateRow(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.GetDateTime(2),
                DarlingAgStatesReader.Text(reader, 3),
                DarlingAgStatesReader.Text(reader, 4),
                DarlingAgStatesReader.Text(reader, 5),
                DarlingAgStatesReader.Text(reader, 6),
                DarlingAgStatesReader.Text(reader, 7),
                DarlingAgStatesReader.Text(reader, 8),
                DarlingAgStatesReader.Text(reader, 9),
                DarlingAgStatesReader.Text(reader, 10),
                DarlingAgStatesReader.Text(reader, 11),
                DarlingAgStatesReader.Text(reader, 12),
                DarlingAgStatesReader.Flag(reader, 13),
                reader.IsDBNull(14) ? null : reader.GetInt32(14),
                DarlingAgStatesReader.Text(reader, 15),
                reader.IsDBNull(16) ? null : reader.GetDateTime(16),
                DarlingAgStatesReader.Text(reader, 17))), cancellationToken);
        rows.Sort((a, b) => Compare(a.ServerName, b.ServerName, a.DagName, b.DagName, a.MemberAgName, b.MemberAgName, null, null));
        return rows;
    }

    /// <summary>Every database row of each server's newest <c>dag_link_db_states</c> snapshot.</summary>
    public static Task<List<LinkDatabaseStateRow>> GetLinkDatabaseStatesAsync(
        NpgsqlDataSource postgres, int? serverIdFilter, DateTime nowUtc, CancellationToken cancellationToken = default) =>
        GetLinkDatabaseStatesAsync(postgres, serverIdFilter, nowUtc, null, cancellationToken);

    /// <summary>The same read at a past time (#13582), or now when <paramref name="asOfUtc"/> is null.</summary>
    public static async Task<List<LinkDatabaseStateRow>> GetLinkDatabaseStatesAsync(
        NpgsqlDataSource postgres, int? serverIdFilter, DateTime nowUtc, DateTime? asOfUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<LinkDatabaseStateRow>();
        await ReadNewestAsync(
            postgres, DatabaseNewestInstantSql, DatabaseStatesSql, serverIdFilter, nowUtc, asOfUtc,
            reader => rows.Add(new LinkDatabaseStateRow(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.GetDateTime(2),
                DarlingAgStatesReader.Text(reader, 3),
                DarlingAgStatesReader.Text(reader, 4),
                DarlingAgStatesReader.Text(reader, 5),
                DarlingAgStatesReader.Flag(reader, 6),
                DarlingAgStatesReader.Text(reader, 7),
                DarlingAgStatesReader.Text(reader, 8),
                DarlingAgStatesReader.Flag(reader, 9),
                DarlingAgStatesReader.Text(reader, 10),
                DarlingAgStatesReader.Count(reader, 11),
                DarlingAgStatesReader.Count(reader, 12),
                DarlingAgStatesReader.Count(reader, 13),
                DarlingAgStatesReader.Count(reader, 14),
                DarlingAgStatesReader.Count(reader, 15),
                reader.IsDBNull(16) ? null : reader.GetDateTime(16),
                reader.IsDBNull(17) ? null : reader.GetDateTime(17),
                DarlingAgStatesReader.Text(reader, 18))), cancellationToken);
        rows.Sort((a, b) => Compare(a.ServerName, b.ServerName, a.DagName, b.DagName, a.MemberAgName, b.MemberAgName, a.DatabaseName, b.DatabaseName));
        return rows;
    }

    /// <summary>The shared two-step: step one's instants, the staleness split, then the shared-floor read plus one own-instant read per stale server.</summary>
    private static async Task ReadNewestAsync(
        NpgsqlDataSource postgres, string instantSql, string rowSql, int? serverIdFilter, DateTime nowUtc, DateTime? asOfUtc,
        Action<NpgsqlDataReader> onRow, CancellationToken cancellationToken)
    {
        var instants = await DarlingAgStatesReader.GetNewestInstantsAsync(postgres, instantSql, serverIdFilter, cancellationToken, asOfUtc);
        var (floor, stale) = DarlingAgStatesReader.SplitCurrentAndStale(instants, nowUtc);

        async Task ReadAsync(DateTime at, int? server)
        {
            await using var command = postgres.CreateCommand(asOfUtc is null ? rowSql : DarlingAgStatesReader.StatesAsOfSql(rowSql));
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            DarlingAgStatesReader.AddTimestamp(command, at);
            DarlingAgStatesReader.AddServerFilter(command, server);
            if (asOfUtc is { } end)
            {
                DarlingAgStatesReader.AddTimestamp(command, end);
            }

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                onRow(reader);
            }
        }

        if (floor is not null)
        {
            await ReadAsync(floor.Value, serverIdFilter);
        }

        foreach (var server in stale)
        {
            await ReadAsync(server.Instant, server.ServerId);
        }
    }

    private static int Compare(string serverA, string serverB, string? dagA, string? dagB, string? memberA, string? memberB, string? dbA, string? dbB)
    {
        var c = string.CompareOrdinal(serverA, serverB);
        if (c != 0) return c;
        c = string.CompareOrdinal(dagA ?? "", dagB ?? "");
        if (c != 0) return c;
        c = string.CompareOrdinal(memberA ?? "", memberB ?? "");
        return c != 0 ? c : string.CompareOrdinal(dbA ?? "", dbB ?? "");
    }
}
