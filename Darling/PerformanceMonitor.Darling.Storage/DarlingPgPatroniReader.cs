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

/// <summary>Reads the two Patroni tables (#12875). Each read ends at its <c>endUtc</c>, or has no end when that is null.</summary>
public static class DarlingPgPatroniReader
{
    /// <summary>A snapshot older than this is stale. The cluster is read every minute.</summary>
    public static readonly TimeSpan StaleAfter = TimeSpan.FromMinutes(5);

    /// <summary>The status and error text of a Patroni collector's newest run.</summary>
    public readonly record struct PgPatroniRun(string Status, string? Error)
    {
        /// <summary>The error text when the run did not succeed, or null.</summary>
        public string? Failure => Status == "SUCCESS" || string.IsNullOrEmpty(Error) ? null : Error;
    }

    public const string ClusterCollector = "pg_patroni_cluster";

    public const string HistoryCollector = "pg_patroni_history";

    public readonly record struct PgPatroniMemberRow(
        string? Name, string? Role, string? State, long? Timeline, long? LagBytes, long? ReceiveLagBytes, long? ReplayLagBytes);

    /// <summary>The newest snapshot of a server: the cluster's own values and its members.</summary>
    public sealed record PgPatroniSnapshot(
        DateTime CollectionTimeUtc, string? Scope, string? PatroniVersion, bool? Paused, IReadOnlyList<PgPatroniMemberRow> Members);

    public readonly record struct PgPatroniHistoryRow(long Timeline, long Lsn, string? Reason, DateTime? EventTimeUtc, string? NewLeader);

    /// <summary>Every row of the server's newest <c>collection_time</c> at or before <c>$2</c>.</summary>
    public const string SnapshotSql = """
        SELECT
            c.collection_time,
            c.row_kind,
            c.scope,
            c.patroni_version,
            c.paused,
            c.member_name,
            c.role,
            c.state,
            c.timeline,
            c.lag_bytes,
            c.receive_lag_bytes,
            c.replay_lag_bytes
        FROM pg_patroni_cluster AS c
        WHERE c.server_id = $1
        AND   c.collection_time = (
                  SELECT MAX(n.collection_time)
                  FROM pg_patroni_cluster AS n
                  WHERE n.server_id = $1
                  AND   n.collection_time <= $2)
        ORDER BY c.row_kind, c.member_name
        LIMIT 500
        """;

    /// <summary>Highest timeline first, of the system identifier the newest cluster snapshot that has one names. <c>$2</c> is the row limit.
    /// <c>$3</c> is the end: a promotion with no time of its own counts from the collection that stored it.</summary>
    public const string HistorySql = """
        SELECT
            h.timeline,
            h.lsn,
            h.reason,
            h.event_time,
            h.new_leader
        FROM pg_patroni_history AS h
        WHERE h.server_id = $1
        AND   h.system_identifier = (
                  SELECT n.system_identifier
                  FROM pg_patroni_cluster AS n
                  WHERE n.server_id = $1
                  AND   n.collection_time <= $3
                  AND   n.system_identifier IS NOT NULL
                  ORDER BY n.collection_time DESC
                  LIMIT 1)
        AND   COALESCE(h.event_time, h.collection_time) <= $3
        ORDER BY h.timeline DESC, h.lsn DESC
        LIMIT $2
        """;

    /// <summary>The newest snapshot at or before <paramref name="endUtc"/>, or null when none is stored.</summary>
    public static async Task<PgPatroniSnapshot?> GetSnapshotAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime? endUtc = null, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(SnapshotSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(End(endUtc));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        var members = new List<PgPatroniMemberRow>();
        DateTime? collectedAt = null;
        string? scope = null;
        string? version = null;
        bool? paused = null;

        while (await reader.ReadAsync(cancellationToken))
        {
            collectedAt ??= DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
            scope ??= Text(reader, 2);
            version ??= Text(reader, 3);
            paused ??= reader.IsDBNull(4) ? null : reader.GetBoolean(4);

            if (string.Equals(Text(reader, 1), "member", StringComparison.Ordinal))
            {
                members.Add(new PgPatroniMemberRow(
                    Text(reader, 5), Text(reader, 6), Text(reader, 7), Number(reader, 8), Number(reader, 9), Number(reader, 10), Number(reader, 11)));
            }
        }

        return collectedAt is null ? null : new PgPatroniSnapshot(collectedAt.Value, scope, version, paused, members);
    }

    public static async Task<IReadOnlyList<PgPatroniHistoryRow>> GetHistoryAsync(
        NpgsqlDataSource dataSource, int serverId, int limit, DateTime? endUtc = null, CancellationToken cancellationToken = default)
    {
        var rows = new List<PgPatroniHistoryRow>();

        await using var command = dataSource.CreateCommand(HistorySql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(End(endUtc));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgPatroniHistoryRow(
                reader.GetInt64(0),
                reader.GetInt64(1),
                Text(reader, 2),
                reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc),
                Text(reader, 4)));
        }

        return rows;
    }

    /// <summary>Whether the server has a Patroni address. Snapshots outlive a removed address, so every reader asks this first.</summary>
    public static async Task<bool> HasAddressAsync(
        NpgsqlDataSource dataSource, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand("SELECT patroni_urls FROM config_monitored_servers WHERE server_id = $1");
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is string urls && !string.IsNullOrWhiteSpace(urls);
    }

    /// <summary>The newest run of <paramref name="collector"/> at or before <paramref name="endUtc"/>, or null when it never ran.</summary>
    public static async Task<PgPatroniRun?> GetNewestRunAsync(
        NpgsqlDataSource dataSource, int serverId, string collector, DateTime? endUtc = null, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand("""
            SELECT status, error_message
            FROM collection_log
            WHERE server_id = $1 AND collector_name = $2 AND collection_time <= $3
            ORDER BY collection_time DESC, log_id DESC
            LIMIT 1
            """);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(collector);
        command.Parameters.AddWithValue(End(endUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        return await reader.ReadAsync(cancellationToken)
            ? new PgPatroniRun(Text(reader, 0) ?? string.Empty, Text(reader, 1))
            : null;
    }

    /// <summary><see cref="GetNewestRunAsync"/>, with Read false when it failed: a run only explains the snapshot (#13660).</summary>
    public static Task<(bool Read, PgPatroniRun? Run)> NewestRunOrUnreadAsync(
        NpgsqlDataSource dataSource, int serverId, string collector, DateTime? endUtc, Action<Exception> onFailure, CancellationToken cancellationToken) =>
        ExplainingRead.OrElseAsync<(bool, PgPatroniRun?)>(
            async ct => (true, await GetNewestRunAsync(dataSource, serverId, collector, endUtc, ct)), (false, null), onFailure, cancellationToken);

    /// <summary><see cref="GetHistoryAsync"/>, with Read false when it failed: the cluster's members do not depend on it (#13660).</summary>
    public static Task<(bool Read, IReadOnlyList<PgPatroniHistoryRow> Rows)> HistoryOrUnreadAsync(
        NpgsqlDataSource dataSource, int serverId, int limit, DateTime? endUtc, Action<Exception> onFailure, CancellationToken cancellationToken) =>
        ExplainingRead.OrElseAsync<(bool, IReadOnlyList<PgPatroniHistoryRow>)>(
            async ct => (true, await GetHistoryAsync(dataSource, serverId, limit, endUtc, ct)), (false, []), onFailure, cancellationToken);

    /// <summary>Npgsql sends <see cref="DateTime.MaxValue"/> as <c>infinity</c>, so a null end keeps every row.</summary>
    private static DateTime End(DateTime? endUtc) => DateTime.SpecifyKind(endUtc ?? DateTime.MaxValue, DateTimeKind.Unspecified);

    private static string? Text(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    private static long? Number(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetInt64(ordinal);
}
