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
    /// Waiting-task total wait duration per wait type, bucketed (#7877, #7904, #7974). The inner CTE keeps the per-collection total.
    /// The outer read averages those over EVERY collection that ran in the bucket, an absent wait type counting 0, so a wait present in
    /// 1 of 60 collections reads 1/60 of one present in all 60. The run count M is the bucket's SUCCESS runs of the
    /// <c>waiting_tasks</c> collector in <c>v_collection_log</c>, since a run that found nothing waiting writes no row. Where the log
    /// holds fewer runs than the series has rows, M is the rows' own count. The largest single collection is the peak and
    /// <c>collection_count</c> is M. Grouped on <c>rtrim(wait_type)</c> (#4884). $1 server_id, $2/$3 window (naive UTC), $4 bucket
    /// width minutes, $5 the ignored wait types as one <c>text[]</c> (<see cref="AddIgnoredWaitTypes"/>). The first bucket is clamped to $2.
    /// </summary>
    public const string WaitingTaskTrendSql = $$"""
        WITH per_collection AS
        (
            SELECT
                collection_time,
                rtrim(wait_type) AS wait_type,
                CAST(SUM(wait_duration_ms) AS bigint) AS total_wait_ms
            FROM waiting_tasks
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   wait_type IS NOT NULL
            AND   upper(rtrim(wait_type)) <> ALL($5)
            AND   wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%'
            GROUP BY
                collection_time,
                rtrim(wait_type)
        ),
        bucketed AS
        (
            SELECT
                GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                wait_type,
                SUM(total_wait_ms) AS sum_wait_ms,
                MAX(total_wait_ms) AS peak_wait_ms,
                COUNT(*) AS present_count
            FROM per_collection
            GROUP BY
                1, wait_type
        ),
        runs AS
        (
            SELECT
                GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                COUNT(*) AS run_count
            FROM v_collection_log
            WHERE server_id = $1
            AND   collector_name = 'waiting_tasks'
            AND   status = 'SUCCESS'
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY
                1
        )
        SELECT
            b.bucket_start,
            b.wait_type,
            CAST(ROUND(b.sum_wait_ms / GREATEST(COALESCE(r.run_count, 0), b.present_count)) AS bigint) AS avg_wait_ms,
            b.peak_wait_ms,
            CAST(GREATEST(COALESCE(r.run_count, 0), b.present_count) AS bigint) AS collection_count
        FROM bucketed AS b
        LEFT JOIN runs AS r
            ON r.bucket_start = b.bucket_start
        ORDER BY
            b.bucket_start, b.wait_type
        """;

    /// <summary>How many wait types the window holds: the series count the bucket width is sized for (#7904). Same filters as <see cref="WaitingTaskTrendSql"/>.
    /// $1 server_id, $2 start, $3 end (naive UTC), $4 the ignored wait types as one <c>text[]</c> (<see cref="AddIgnoredWaitTypes"/>).</summary>
    public const string WaitingTaskSeriesCountSql = """
        SELECT COUNT(DISTINCT rtrim(wait_type))
        FROM waiting_tasks
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   wait_type IS NOT NULL
        AND   upper(rtrim(wait_type)) <> ALL($4)
        AND   wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%'
        """;

    private static void AddIgnoredWaitTypes(NpgsqlCommand command) =>
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = TrendIgnoredWaitTypes });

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

    /// <summary>Runs <see cref="WaitingTaskSeriesCountSql"/>.</summary>
    public static async Task<int> CountWaitingTaskSeriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(WaitingTaskSeriesCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddIgnoredWaitTypes(command);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken) ?? 0);
    }

    /// <summary>Runs <see cref="WaitingTaskTrendSql"/> at <paramref name="bucketMinutes"/>.</summary>
    public static async Task<List<CurrentWaitsWaitPoint>> GetWaitingTaskTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<CurrentWaitsWaitPoint>();
        await using var command = postgres.CreateCommand(WaitingTaskTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddInt(command, bucketMinutes);
        AddIgnoredWaitTypes(command);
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
    /// <see cref="BlockedSessionTrendSql"/> over a SET of databases (#5244): empty <paramref name="databases"/>
    /// (<see cref="DatabaseFilter.All"/>) is every database, bucketed to <paramref name="bucketMinutes"/> (#7877, #7904).
    /// </summary>
    public static async Task<List<CurrentWaitsBlockedPoint>> GetBlockedSessionTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var rows = new List<CurrentWaitsBlockedPoint>();
        await using var command = postgres.CreateCommand(BlockedSessionTrendSql);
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
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.GetInt64(4)));
        }

        return rows;
    }

    /// <param name="Source">Which arm answered (#5244): "blocked-process-report" or "DMV snapshot", the tags <c>get_blocking</c> rows carry.</param>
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
