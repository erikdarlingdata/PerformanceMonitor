/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;

namespace PerformanceMonitor.Darling.Service.Mcp;

/* #12489: the waiting-task, blocked-session and blocking-duration trends and the deadlock graph read. */
internal static partial class DarlingDataReader
{
    /// <summary>
    /// Whether the waiting-task collector has EVER sampled this server, ignoring any window. Separates an all-clear from
    /// missing data: "nothing was waiting" is the reassuring wrong answer. LIMIT 1 stops at the first row.
    /// </summary>
    public const string HasAnyWaitingTaskSampleSql = """
        SELECT 1
        FROM waiting_tasks
        WHERE server_id = $1
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HasAnyWaitingTaskSampleSql"/>.</summary>
    public static async Task<bool> HasAnyWaitingTaskSampleAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HasAnyWaitingTaskSampleSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>Runs <see cref="WaitingTaskTrendStatements.SeriesCountSql"/>.</summary>
    public static async Task<int> CountWaitingTaskSeriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(WaitingTaskTrendStatements.SeriesCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        command.Parameters.Add(WaitingTaskTrendStatements.IgnoredWaitTypesParameter());
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken) ?? 0);
    }

    /// <summary>Runs <see cref="WaitingTaskTrendStatements.TrendSql"/> at <paramref name="bucketMinutes"/>.</summary>
    public static async Task<List<CurrentWaitsWaitPoint>> GetWaitingTaskTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<CurrentWaitsWaitPoint>();
        await using var command = postgres.CreateCommand(WaitingTaskTrendStatements.TrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddInt(command, bucketMinutes);
        command.Parameters.Add(WaitingTaskTrendStatements.IgnoredWaitTypesParameter());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CurrentWaitsWaitPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.GetInt64(4)));
        }

        return rows;
    }

    /// <summary>Runs <see cref="BlockedSessionSeriesCountSql"/>.</summary>
    public static async Task<int> CountBlockedSessionSeriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(BlockedSessionSeriesCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddDatabases(command, databases);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken) ?? 0);
    }

    /// <summary>
    /// <see cref="BlockedSessionTrendStatements.TrendSql"/> over a SET of databases (#5244): empty <paramref name="databases"/>
    /// (<see cref="DatabaseFilter.All"/>) is every database, bucketed to <paramref name="bucketMinutes"/> (#7877, #7904).
    /// </summary>
    public static async Task<List<CurrentWaitsBlockedPoint>> GetBlockedSessionTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var rows = new List<CurrentWaitsBlockedPoint>();
        await using var command = postgres.CreateCommand(BlockedSessionTrendStatements.TrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddDatabases(command, databases);
        AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CurrentWaitsBlockedPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? PerformanceMonitor.Common.BlockedSessionDatabase.Unknown : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.GetInt64(4)));
        }

        return rows;
    }

    /// <param name="Source">What the row counts (#5244), a tag of <see cref="BlockingWaits"/>.</param>
    public sealed record BlockingDurationStatsRow(
        DateTime Time, long EventCount, long TotalDurationMs, long MaxDurationMs, double AvgDurationMs, string? Source = null);

    /// <summary>Runs <see cref="BlockingDurationStatsSql"/> over every database.</summary>
    public static Task<List<BlockingDurationStatsRow>> GetBlockingDurationStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default) =>
        GetBlockingDurationStatsAsync(postgres, serverId, startUtc, endUtc, DatabaseFilter.All, cancellationToken);

    /// <summary>
    /// <see cref="BlockingDurationStatsSql"/> over a SET of databases (#5244): <paramref name="databases"/> empty
    /// (<see cref="DatabaseFilter.All"/>) is every database, otherwise only the named databases' blocking events are bucketed.
    /// </summary>
    public static async Task<List<BlockingDurationStatsRow>> GetBlockingDurationStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var rows = new List<BlockingDurationStatsRow>();
        await using var command = postgres.CreateCommand(BlockingDurationStatsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddTimestamp(command, EventWindowFloor.For(startUtc));
        AddDatabases(command, databases);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new BlockingDurationStatsRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return rows;
    }

    /// <summary>
    /// The raw deadlock graphs in the window, for severity aggregation. Windowed and ordered on deadlock_time (when it happened, not
    /// when it was collected) to reconcile with the deadlock count trend. $1 server_id, $2/$3 window (naive UTC), $4 the
    /// <see cref="EventWindowFloor"/> for $2 (no upper bound, so a late-collected deadlock still counts).
    /// </summary>
    public const string DeadlockSeverityGraphsSql = """
        SELECT
            deadlock_time,
            deadlock_graph_xml
        FROM v_deadlocks
        WHERE server_id = $1
        AND   deadlock_time > $2
        AND   deadlock_time <= $3
        AND   collection_time >= $4
        ORDER BY deadlock_time
        """;

    /// <summary>Runs <see cref="DeadlockSeverityGraphsSql"/>, returning graphs for the shared aggregator.</summary>
    public static async Task<List<(DateTime? DeadlockTime, string? Xml)>> GetDeadlockGraphsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<(DateTime? DeadlockTime, string? Xml)>();
        await using var command = postgres.CreateCommand(DeadlockSeverityGraphsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddTimestamp(command, EventWindowFloor.For(startUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add((
                reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                reader.IsDBNull(1) ? null : reader.GetString(1)));
        }

        return rows;
    }
}
