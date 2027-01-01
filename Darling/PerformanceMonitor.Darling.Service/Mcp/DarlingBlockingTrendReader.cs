/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Stored reads for the three Blocking-Trends MCP tools (<see cref="DarlingMcpBlockingTools"/>), the viewer's chart SQL
/// (<c>ViewerDataService.BlockingTrends.cs</c>) and Lite's trend reads ported to Postgres. COUNT(*) is <c>bigint</c>, read
/// via GetInt64. The SQL is in public consts so Darling.Tests can pin the dialect without a live Postgres.
/// </summary>
internal static class DarlingBlockingTrendReader
{
    /// <summary>One incident-count-per-minute bucket (mirror of the viewer's <c>BlockingTrendPoint</c>).</summary>
    public sealed record BlockingTrendReadPoint(DateTime Time, int Count, string? Source = null);

    /// <summary>
    /// Blocking incidents per minute. $1 server_id, $2/$3 window (naive UTC), $4 <see cref="EventWindowFloor"/>, $5 database
    /// filter (<c>text[]</c>, NULL = all; #5244). XE reports bucket on <c>event_time</c>. DMV snapshot rows count only
    /// in a minute where their scope (<see cref="SnapshotSessionScope"/>) has no row in the filtered XE source (#13667, #14516). <c>source</c> names the arms (#5244).
    /// A session counts once in each snapshot, with its wait once (<see cref="BlockingWaits.SnapshotSessionRowSql"/>).
    /// <para>Both hypertables partition on <c>collection_time</c> (#4229), so the floor gives chunk exclusion without dropping
    /// a row, since an event is collected after it happens.</para>
    /// <para>A parallel query waiting on itself is not blocking (#6645, #6705): both arms carry
    /// <see cref="BlockingWaits.NotSelfWaitSql"/>, as <c>PgAnomalyDetector.BlockingWindowSql</c> does. A minute whose only XE
    /// reports are self-waits draws the DMV arm.</para>
    /// </summary>
    public static readonly string BlockingTrendSql = $$"""
        WITH bpr AS (
            SELECT DATE_TRUNC('minute', event_time) AS bucket, {{SnapshotSessionScope.OfRowUnqualified}} AS session_scope, COUNT(*) AS incident_count, '{{BlockingWaits.ReportSource}}' AS source
            FROM v_blocked_process_reports
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $4
            {{DatabaseFilter.All.Clause("database_name", 5)}}
            AND   {{BlockingWaits.NotSelfWaitSql}}
            GROUP BY 1, 2
        ),
        dmv AS (
            SELECT DATE_TRUNC('minute', event_time) AS bucket, session_scope, COUNT(*) AS incident_count, '{{BlockingWaits.SnapshotSource}}' AS source
            FROM (
                SELECT event_time, {{SnapshotSessionScope.OfRowUnqualified}} AS session_scope,
                    {{BlockingWaits.SnapshotSessionRowSql("event_time", SnapshotSessionScope.OfRowUnqualified)}} AS session_row
                FROM v_dmv_blocking_snapshots
                WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
                AND   collection_time >= $4
                {{DatabaseFilter.All.Clause("database_name", 5)}}
                AND   {{BlockingWaits.NotSelfWaitSql}}
            ) AS session_rows
            WHERE session_row = 1
            GROUP BY 1, 2
        )
        SELECT
            bucket,
            CAST(SUM(incident_count) AS bigint) AS incident_count,
            {{BlockingWaits.CombinedSourceSql}} AS source
        FROM (
            SELECT bucket, incident_count, source FROM bpr
            UNION ALL
            SELECT bucket, incident_count, source FROM dmv
            WHERE NOT EXISTS (SELECT 1 FROM bpr WHERE bpr.bucket = dmv.bucket AND bpr.session_scope = dmv.session_scope)
        ) AS arms
        GROUP BY bucket
        ORDER BY bucket
        """;

    /// <summary>Whether <see cref="BlockingTrendSql"/> chooses the source for each database of this server (<see cref="SnapshotSessionScope"/>).</summary>
    public static async Task<bool> IsPerDatabaseServerAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand("SELECT " + SnapshotSessionScope.IsPerDatabaseServer);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// Deadlock count per minute, the viewer's <c>DeadlockTrendSql</c>, from <c>v_deadlocks</c>. It buckets and windows on the
    /// deadlock's own <c>deadlock_time</c> so a count and its bucket agree. $1 server_id, $2 window start, $3 window end (naive
    /// UTC). $4 is the <see cref="EventWindowFloor"/> for $2 (no upper bound, so a late-collected deadlock still counts).
    /// </summary>
    public const string DeadlockTrendSql = """
        SELECT
            bucket,
            deadlock_count
        FROM (
            SELECT
                DATE_TRUNC('minute', deadlock_time) AS bucket,
                COUNT(*) AS deadlock_count
            FROM v_deadlocks
            WHERE server_id = $1
            AND   deadlock_time > $2
            AND   deadlock_time <= $3
            AND   collection_time >= $4
            GROUP BY DATE_TRUNC('minute', deadlock_time)
        ) sub
        ORDER BY bucket
        """;

    /// <summary>
    /// The LCK% rows both lock-wait statements read (#3897). The interval is the stored one (#3540: 0 means no knowable delta)
    /// or the LAG per wait type on a pre-V127 row. A negative delta is a counter reset across a restart. The cast to double
    /// keeps a slow rate from truncating to zero (#2507). $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    private const string LockWaitRatedCtes = """
        raw AS
        (
            SELECT
                collection_time,
                wait_type,
                delta_wait_time_ms,
                /* #3540: the STORED interval where the row has one; 0 (no delta knowable) becomes NULL through NULLIF
                   and the row is left out rather than read as 0.00. NULL (a pre-V127 row) falls back to the LAG. */
                CASE WHEN sample_interval_seconds IS NULL
                     THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (PARTITION BY wait_type ORDER BY collection_time))))
                     ELSE NULLIF(sample_interval_seconds, 0)
                END AS interval_seconds
            FROM v_wait_stats
            WHERE server_id = $1
            AND   wait_type LIKE 'LCK%'
            /* A pre-V127 row takes its interval from the row before it, so the row stamped on $2 is read as that predecessor only:
               the read below drops it, and every row it returns was collected in ($2, $3]. */
            AND   collection_time >= $2
            AND   collection_time <= $3
        ),
        rated AS
        (
            SELECT
                collection_time,
                wait_type,
                CAST(delta_wait_time_ms AS double precision) AS wait_ms,
                interval_seconds
            FROM raw
            WHERE interval_seconds > 0
            AND   delta_wait_time_ms >= 0
            AND   collection_time > $2
        )
        """;

    /// <summary>
    /// Every LCK% type the window rated, with window totals (#3897): the legend saying which types make up the family series.
    /// A type that never waited comes back with a zero total, so the tool can count it without listing it. The rate is the total
    /// over the seconds the rated rows covered, the peak the worst single collection. $1 server_id, $2 window start, $3 window end
    /// (naive UTC).
    /// </summary>
    public const string LockWaitTypesSql = $"""
        WITH {LockWaitRatedCtes}
        SELECT
            wait_type,
            SUM(wait_ms) AS total_wait_ms,
            SUM(interval_seconds) AS rated_seconds,
            MAX(CASE WHEN interval_seconds > 0 THEN wait_ms / interval_seconds END) AS peak_wait_time_ms_per_second
        FROM rated
        GROUP BY wait_type
        ORDER BY wait_type
        """;

    /// <summary>
    /// The lock-wait family, bucketed (#3897): waits summed per collection (one interval per collection, so summing types
    /// cannot multiply the denominator), then summed wait over summed seconds, never an average of rates. The peak is the
    /// worst collection's rate. A bucket with no rated row does not appear. Points are stamped at the bucket start, the first
    /// at the window start. $1 server_id, $2/$3 window (naive UTC), $4 bucket minutes.
    /// </summary>
    public const string LockWaitTrendSql = $"""
        WITH {LockWaitRatedCtes},
        per_collection AS
        (
            SELECT
                collection_time,
                SUM(wait_ms) AS wait_ms,
                MAX(interval_seconds) AS interval_seconds
            FROM rated
            GROUP BY collection_time
        )
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            SUM(wait_ms) / SUM(interval_seconds) AS wait_time_ms_per_second,
            MAX(CASE WHEN interval_seconds > 0 THEN wait_ms / interval_seconds END) AS peak_wait_time_ms_per_second
        FROM per_collection
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Blocking-incident-per-minute buckets for one server over the window.</summary>
    public static Task<List<BlockingTrendReadPoint>> GetBlockingTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
        => GetBlockingTrendAsync(postgres, serverId, startUtc, endUtc, DatabaseFilter.All, cancellationToken);

    /// <summary>The same trend over a SET of databases (#5244): <see cref="DatabaseFilter.All"/> is every database, otherwise both
    /// arms count only the named databases' blocking.</summary>
    public static Task<List<BlockingTrendReadPoint>> GetBlockingTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases, CancellationToken cancellationToken = default)
        => ReadCountTrendAsync(postgres, BlockingTrendSql, serverId, startUtc, endUtc, boundEventWindow: true, databases, cancellationToken);

    /// <summary>Deadlock-per-minute buckets for one server over the window.</summary>
    public static Task<List<BlockingTrendReadPoint>> GetDeadlockTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
        => ReadCountTrendAsync(postgres, DeadlockTrendSql, serverId, startUtc, endUtc, boundEventWindow: true, null, cancellationToken);

    /// <summary>
    /// The lock-wait family for one server over the window, one point per bucket of <paramref name="bucketMinutes"/> (#3897).
    /// It has its own mapper because the rate is a fractional double. The SQL rates only knowable rows, so every point has a rate.
    /// </summary>
    public static async Task<List<LockWaitPoint>> GetLockWaitTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        var items = new List<LockWaitPoint>();
        await using var command = postgres.CreateCommand(LockWaitTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new LockWaitPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : Convert.ToDouble(reader.GetValue(1), CultureInfo.InvariantCulture),
                reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2), CultureInfo.InvariantCulture)));
        }

        return items;
    }

    /// <summary>Runs <see cref="LockWaitTypesSql"/>: every LCK% type the window rated, with its totals.</summary>
    public static async Task<List<LockWaitType>> GetLockWaitTypesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<LockWaitType>();
        await using var command = postgres.CreateCommand(LockWaitTypesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new LockWaitType(
                reader.IsDBNull(0) ? string.Empty : reader.GetString(0),
                reader.IsDBNull(1) ? 0 : Convert.ToDouble(reader.GetValue(1), CultureInfo.InvariantCulture),
                reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2), CultureInfo.InvariantCulture),
                reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3), CultureInfo.InvariantCulture)));
        }

        return items;
    }

    /// <summary>The blocking and deadlock trends share a (bucket timestamp, COUNT(*)) shape, so one reader
    /// maps both. COUNT(*) is bigint in Postgres, read via GetInt64 and narrowed to the point's int.</summary>
    private static async Task<List<BlockingTrendReadPoint>> ReadCountTrendAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc,
        bool boundEventWindow, DatabaseFilter? databases, CancellationToken cancellationToken)
    {
        var items = new List<BlockingTrendReadPoint>();
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        if (boundEventWindow)
            DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(startUtc));
        if (databases is { } filter)
            command.Parameters.Add(filter.Parameter());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new BlockingTrendReadPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : (int)reader.GetInt64(1),
                reader.FieldCount > 2 && !reader.IsDBNull(2) ? reader.GetString(2) : null));
        }

        return items;
    }

    /// <summary>One stretch of time a collector watched, naive UTC, clipped to the window (<see cref="DarlingWatchedRunReader"/>).</summary>
    public sealed record CoveredRange(DateTime Start, DateTime End);

    /// <summary>
    /// Merges stretches that touch or overlap and clips them to the window. Input must be ordered by its start time.
    /// </summary>
    public static List<CoveredRange> MergeCovered(IEnumerable<(DateTime From, DateTime To)> pairs, DateTime startUtc, DateTime endUtc)
    {
        var merged = new List<CoveredRange>();
        foreach (var (from, to) in pairs)
        {
            var s = from < startUtc ? startUtc : from;
            var e = to > endUtc ? endUtc : to;
            if (e <= s)
            {
                continue;
            }

            if (merged.Count > 0 && s <= merged[^1].End)
            {
                if (e > merged[^1].End)
                {
                    merged[^1] = merged[^1] with { End = e };
                }
            }
            else
            {
                merged.Add(new CoveredRange(s, e));
            }
        }

        return merged;
    }

    /* ───────────────── the denominator an empty trend needs ───────────────── */

    /// <summary>
    /// One collector's SUCCESSFUL run count inside a window, with the first and last of those runs.
    /// <para>Both trends read edge tables, with rows only where an event happened, so "no rows" is the same for a capture that
    /// found nothing and one that never ran. <c>collection_log</c> tells them apart, since a collector that ran and stored nothing
    /// still records a SUCCESS with zero rows. Same reasoning as <c>DarlingPgBlockingReader.PgBlockingCaptureCounts</c>.</para>
    /// </summary>
    public sealed record CaptureCount(string CollectorName, long Runs, DateTime? FirstRunAt, DateTime? LastRunAt);

    /// <summary>
    /// Successful runs per blocking collector inside the window. Both capture paths are counted: the trend unions
    /// <c>v_blocked_process_reports</c> with <c>v_dmv_blocking_snapshots</c>, so counting one would report "never captured" for a
    /// server capturing through the other. Only SUCCESS counts as having looked, a PERMISSIONS or ERROR row did not see the window.
    /// $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string BlockingCaptureCountsSql = """
        SELECT
            collector_name,
            COUNT(*),
            MIN(collection_time),
            MAX(collection_time)
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   status = 'SUCCESS'
        AND   collector_name IN ('blocked_process_report', 'dmv_blocking_snapshot')
        GROUP BY collector_name
        ORDER BY collector_name
        """;

    /// <summary>
    /// Successful runs of the deadlock collector inside the window. One capture path, since deadlocks come only from the
    /// <c>deadlocks</c> collector's system_health read with no DMV fallback. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string DeadlockCaptureCountsSql = """
        SELECT
            collector_name,
            COUNT(*),
            MIN(collection_time),
            MAX(collection_time)
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   status = 'SUCCESS'
        AND   collector_name = 'deadlocks'
        GROUP BY collector_name
        ORDER BY collector_name
        """;

    /// <summary>
    /// Whether either blocking collector has ever run successfully for this server, ignoring any window. Asked when the window
    /// count is zero, to tell "gap in this window" from "not collecting blocking". It asks whether we looked, not whether an
    /// event was captured: a healthy server may never block. get_blocking_stats uses these too.
    /// </summary>
    public const string HasAnyBlockingCollectorRunSql = """
        SELECT 1
        FROM v_collection_log
        WHERE server_id = $1
        AND   status = 'SUCCESS'
        AND   collector_name IN ('blocked_process_report', 'dmv_blocking_snapshot')
        LIMIT 1
        """;

    /// <summary>Whether the deadlock collector has EVER run successfully for this server. See
    /// <see cref="HasAnyBlockingCollectorRunSql"/> for why the question is asked at all.</summary>
    public const string HasAnyDeadlockCollectorRunSql = """
        SELECT 1
        FROM v_collection_log
        WHERE server_id = $1
        AND   status = 'SUCCESS'
        AND   collector_name = 'deadlocks'
        LIMIT 1
        """;

    /// <summary>Runs <see cref="BlockingCaptureCountsSql"/>.</summary>
    public static Task<List<CaptureCount>> GetBlockingCaptureCountsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
        => ReadCaptureCountsAsync(postgres, BlockingCaptureCountsSql, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>Runs <see cref="DeadlockCaptureCountsSql"/>.</summary>
    public static Task<List<CaptureCount>> GetDeadlockCaptureCountsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
        => ReadCaptureCountsAsync(postgres, DeadlockCaptureCountsSql, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>Runs <see cref="HasAnyBlockingCollectorRunSql"/>.</summary>
    public static Task<bool> HasAnyBlockingCollectorRunAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
        => HasAnyCaptureAsync(postgres, HasAnyBlockingCollectorRunSql, serverId, cancellationToken);

    /// <summary>Runs <see cref="HasAnyDeadlockCollectorRunSql"/>.</summary>
    public static Task<bool> HasAnyDeadlockCollectorRunAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
        => HasAnyCaptureAsync(postgres, HasAnyDeadlockCollectorRunSql, serverId, cancellationToken);

    /// <summary>Both capture-count reads share a (collector_name, COUNT(*), MIN, MAX) shape, so one mapper
    /// serves them. COUNT(*) is bigint in Postgres.</summary>
    private static async Task<List<CaptureCount>> ReadCaptureCountsAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var items = new List<CaptureCount>();
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new CaptureCount(
                reader.GetString(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                reader.IsDBNull(3) ? null : reader.GetDateTime(3)));
        }

        return items;
    }

    /// <summary>Both existence probes share one shape: a scalar that is null when no row qualifies.</summary>
    private static async Task<bool> HasAnyCaptureAsync(
        NpgsqlDataSource postgres, string sql, int serverId, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }
}
