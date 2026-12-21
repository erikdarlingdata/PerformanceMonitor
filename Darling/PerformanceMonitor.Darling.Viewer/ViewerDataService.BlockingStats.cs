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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One per-minute bucket of blocking SEVERITY (Blocking Stats sub-tab): the count of blocked-process events plus the total, max
/// and avg blocking duration (ms) over them. Computed from the raw <c>blocked_process_reports</c> rows, so no collector or
/// schema change is needed. The duration is each blocked process's <c>wait_time_ms</c>, the column the grid and alert path read.
/// </summary>
public sealed record BlockingDurationStatsPoint(
    DateTime Time, int EventCount, long TotalDurationMs, long MaxDurationMs, double AvgDurationMs, string? Source = null);


public sealed partial class ViewerDataService
{
    /// <summary>
    /// Blocking-duration aggregate per minute, the SEVERITY companion to <see cref="BlockingTrendSql"/>'s count-only trend, on the
    /// same XE-preferred / DMV-fallback source selection so the two reconcile. The XE source is bucketed on <c>event_time</c>, and
    /// the DMV snapshot contributes only when the XE source has no rows in the window. Postgres: COUNT(*) is <c>bigint</c> (read
    /// via GetInt64, narrowed to int), SUM of a bigint is <c>numeric</c> and is CAST back to <c>bigint</c>, AVG is CAST to
    /// <c>double precision</c>. $1 server_id, $2 window start, $3 window end (naive UTC). $4 is the <see cref="EventWindowFloor"/>
    /// for $2: both tables are hypertables partitioned on <c>collection_time</c>, so the event-time window alone gives the planner
    /// nothing to exclude a chunk on (#4229). $5 is the database filter (#5244), bound on BOTH arms so the severity reconciles with
    /// the count trend. The last column names the arm that answered. Both arms leave out a parallel query waiting on itself
    /// (<see cref="BlockingWaits.NotSelfWaitSql"/>, #6645, #6705), so the severity is the blocking's, not the query's own.
    /// </summary>
    public const string BlockingDurationStatsSql = $"""
        WITH bpr AS (
            SELECT
                DATE_TRUNC('minute', event_time) AS bucket,
                COUNT(*) AS event_count,
                CAST(SUM(wait_time_ms) AS bigint) AS total_duration_ms,
                MAX(wait_time_ms) AS max_duration_ms,
                CAST(AVG(wait_time_ms) AS double precision) AS avg_duration_ms,
                'blocked-process-report' AS source
            FROM v_blocked_process_reports
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $4
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}
            GROUP BY DATE_TRUNC('minute', event_time)
        ),
        dmv AS (
            SELECT
                DATE_TRUNC('minute', event_time) AS bucket,
                COUNT(*) AS event_count,
                CAST(SUM(wait_time_ms) AS bigint) AS total_duration_ms,
                MAX(wait_time_ms) AS max_duration_ms,
                CAST(AVG(wait_time_ms) AS double precision) AS avg_duration_ms,
                'DMV snapshot' AS source
            FROM v_dmv_blocking_snapshots
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $4
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}
            GROUP BY DATE_TRUNC('minute', event_time)
        )
        SELECT bucket, event_count, total_duration_ms, max_duration_ms, avg_duration_ms, source FROM bpr
        UNION ALL
        SELECT bucket, event_count, total_duration_ms, max_duration_ms, avg_duration_ms, source FROM dmv WHERE NOT EXISTS (SELECT 1 FROM bpr)
        ORDER BY bucket
        """;

    /// <summary>
    /// Blocking-duration-severity buckets for one server over the window (Blocking Stats sub-tab): events and total / max / avg
    /// block duration per minute, XE-preferred with the DMV-snapshot fallback.
    /// </summary>
    public async Task<List<BlockingDurationStatsPoint>> GetBlockingDurationStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var items = new List<BlockingDurationStatsPoint>();

        await using var command = _dataSource.CreateCommand(BlockingDurationStatsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new BlockingDurationStatsPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : (int)reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
                reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return items;
    }

    /// <summary>
    /// The deadlock graphs in the window, for the deadlock-severity aggregate. Parses nothing in SQL: the victim and wait-time
    /// signal lives inside <c>deadlock_graph_xml</c>, which only <see cref="DeadlockGraphParser"/> can read, so this hands back the raw
    /// (<c>deadlock_time</c>, <c>deadlock_graph_xml</c>) pairs and the C# aggregate parses and buckets.
    ///
    /// <para>Windows on <c>deadlock_time</c> and reads <c>v_deadlocks</c>, the same row selection as <see cref="DeadlockTrendSql"/>,
    /// so the summary-strip count and the severity aggregate reconcile. Unlike <see cref="RecentDeadlocksSql"/> the view exposes
    /// <c>deadlock_graph_xml</c>, which predates the V7 <c>victim_query_plan_xml</c>. No LIMIT: a cap would drop rows the count
    /// trend keeps. $1 server_id, $2 window start, $3 window end (naive UTC), $4 the <see cref="EventWindowFloor"/> for $2
    /// (no upper bound, so a late-collected deadlock still counts).</para>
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

    /// <summary>
    /// Deadlock-severity buckets for one server over the window (Blocking Stats sub-tab): victim count and total / max / avg
    /// deadlock wait per minute. The graphs are parsed and aggregated OFF the UI thread (<see cref="Task.Run"/>) because the graph
    /// walk is CPU-bound XML work.
    /// </summary>
    public async Task<List<DeadlockSeverityStatsPoint>> GetDeadlockSeverityStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var graphs = new List<(DateTime? DeadlockTime, string? Xml)>();

        await using var command = _dataSource.CreateCommand(DeadlockSeverityGraphsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddBlockingParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            graphs.Add((
                reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                reader.IsDBNull(1) ? null : reader.GetString(1)));
        }

        /* Parse each graph + aggregate on the thread pool (Lite's #1193 discipline): deadlocks are low-volume,
           but the sp_BlitzLock-style walk is still CPU-bound, so it never runs on the dispatcher. */
        return await Task.Run(() => AggregateDeadlockSeverity(graphs), cancellationToken);
    }

    /// <summary>
    /// Delegates to <see cref="DeadlockSeverityAggregator"/> in Common, which the headless service's Blocking Stats endpoint
    /// (#2484) also uses, so two surfaces cannot disagree on what counts as a victim. Kept because the aggregation pins are
    /// written against it.
    /// </summary>
    internal static List<DeadlockSeverityStatsPoint> AggregateDeadlockSeverity(
        IReadOnlyList<(DateTime? DeadlockTime, string? Xml)> graphs) =>
        DeadlockSeverityAggregator.Aggregate(graphs);
}
