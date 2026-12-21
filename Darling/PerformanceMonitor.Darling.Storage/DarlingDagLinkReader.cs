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
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The distributed availability group link reads (#12342): the rows of each reporting server's NEWEST snapshot of
/// <c>dag_link_states</c> and of <c>dag_link_db_states</c>, for the viewer's AG tab. A snapshot, not a newest row per key: the rows of one
/// server at that table's own MAX(collection_time), so a DAG dropped since an earlier sweep does not linger as an old row beside the
/// new ones. The two tables are windowed independently, because their collectors have separate schedules.
///
/// <para>Two steps like <see cref="DarlingAgStatesReader"/> (#4228): step one finds each enabled server's newest instant (an ordered
/// descent of the (server_id, collection_time) index, which returns nothing for a server that has never reported a DAG, the normal
/// case), and step two reads every row at those exact instants in ONE statement through an unnested (server, instant) list, so a fleet
/// with several DAG members costs two reads, not one per server. The ordinary AG tables are not read here and are not changed.</para>
/// </summary>
public static class DarlingDagLinkReader
{
    public const string LinkNewestInstantSql = """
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
        WHERE s.is_enabled
        AND   ($1::integer IS NULL OR s.server_id = $1)
        """;

    public const string DatabaseNewestInstantSql = """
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
        WHERE s.is_enabled
        AND   ($1::integer IS NULL OR s.server_id = $1)
        """;

    public const string LinkStatesSql = """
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
            r.is_local,
            r.last_connect_error_number,
            r.last_connect_error_description,
            r.last_connect_error_time
        FROM dag_link_states AS r
        JOIN unnest($1::integer[], $2::timestamp[]) AS n(server_id, instant)
            ON  r.server_id = n.server_id
            AND r.collection_time = n.instant
        ORDER BY r.server_name, r.dag_name, r.member_ag_name
        """;

    public const string DatabaseStatesSql = """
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
            d.last_hardened_time
        FROM dag_link_db_states AS d
        JOIN unnest($1::integer[], $2::timestamp[]) AS n(server_id, instant)
            ON  d.server_id = n.server_id
            AND d.collection_time = n.instant
        ORDER BY d.server_name, d.dag_name, d.member_ag_name, d.database_name
        """;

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
        bool? IsLocal,
        int? LastConnectErrorNumber,
        string? LastConnectErrorDescription,
        DateTime? LastConnectErrorTime);

    public readonly record struct DatabaseStateRow(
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
        DateTime? LastHardenedTime);

    /// <summary>Every link row of each enabled server's newest <c>dag_link_states</c> snapshot. Empty when no server has reported a distributed AG.</summary>
    public static async Task<List<LinkStateRow>> GetLinkStatesAsync(
        NpgsqlDataSource postgres, int? serverIdFilter = null, CancellationToken cancellationToken = default)
    {
        var instants = await GetNewestInstantsAsync(postgres, LinkNewestInstantSql, serverIdFilter, cancellationToken);
        var rows = new List<LinkStateRow>();
        if (instants.Count == 0)
        {
            return rows;
        }

        await using var command = postgres.CreateCommand(LinkStatesSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        AddInstants(command, instants);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new LinkStateRow(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.GetDateTime(2),
                Text(reader, 3),
                Text(reader, 4),
                Text(reader, 5),
                Text(reader, 6),
                Text(reader, 7),
                Text(reader, 8),
                Text(reader, 9),
                Flag(reader, 10),
                reader.IsDBNull(11) ? null : reader.GetInt32(11),
                Text(reader, 12),
                reader.IsDBNull(13) ? null : reader.GetDateTime(13)));
        }

        return rows;
    }

    /// <summary>Every per-database row of each enabled server's newest <c>dag_link_db_states</c> snapshot.</summary>
    public static async Task<List<DatabaseStateRow>> GetDatabaseStatesAsync(
        NpgsqlDataSource postgres, int? serverIdFilter = null, CancellationToken cancellationToken = default)
    {
        var instants = await GetNewestInstantsAsync(postgres, DatabaseNewestInstantSql, serverIdFilter, cancellationToken);
        var rows = new List<DatabaseStateRow>();
        if (instants.Count == 0)
        {
            return rows;
        }

        await using var command = postgres.CreateCommand(DatabaseStatesSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        AddInstants(command, instants);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new DatabaseStateRow(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.GetDateTime(2),
                Text(reader, 3),
                Text(reader, 4),
                Text(reader, 5),
                Flag(reader, 6),
                Text(reader, 7),
                Text(reader, 8),
                Flag(reader, 9),
                Text(reader, 10),
                Count(reader, 11),
                Count(reader, 12),
                Count(reader, 13),
                Count(reader, 14),
                Count(reader, 15),
                reader.IsDBNull(16) ? null : reader.GetDateTime(16),
                reader.IsDBNull(17) ? null : reader.GetDateTime(17)));
        }

        return rows;
    }

    private static async Task<List<(int ServerId, DateTime Instant)>> GetNewestInstantsAsync(
        NpgsqlDataSource postgres, string sql, int? serverIdFilter, CancellationToken cancellationToken)
    {
        var instants = new List<(int, DateTime)>();
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)serverIdFilter ?? DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            instants.Add((reader.GetInt32(0), reader.GetDateTime(1)));
        }

        return instants;
    }

    private static void AddInstants(NpgsqlCommand command, List<(int ServerId, DateTime Instant)> instants)
    {
        var serverIds = new int[instants.Count];
        var times = new DateTime[instants.Count];
        for (var i = 0; i < instants.Count; i++)
        {
            serverIds[i] = instants[i].ServerId;
            times[i] = DateTime.SpecifyKind(instants[i].Instant, DateTimeKind.Unspecified);
        }

        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = serverIds, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = times, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp });
    }

    private static string? Text(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    private static bool? Flag(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : reader.GetBoolean(ordinal);

    private static long? Count(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : reader.GetInt64(ordinal);
}
