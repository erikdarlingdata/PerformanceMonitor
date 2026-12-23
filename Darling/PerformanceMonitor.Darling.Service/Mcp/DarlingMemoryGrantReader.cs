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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Store reads behind the memory-grant MCP tools (<see cref="DarlingMcpMemoryGrantTools"/>) over <c>v_memory_grant_stats</c>,
/// the data behind the Dashboard's <c>get_resource_semaphore</c>, Lite's <c>get_memory_grants</c> and the viewer.
/// <para><c>get_resource_semaphore</c> is one row per (resource_semaphore_id, pool_id). A <c>sample_interval_seconds</c>
/// (V128, #3540) of <c>0</c> (a restart, no delta knowable) or a pre-V128 row reads as <c>null</c> with
/// <c>interval_known = false</c>. <c>get_memory_grants</c> is Lite's lens, summed per pool.</para>
/// <para><c>hours_back</c> is a window read (#3541 A10): the <c>*WindowSql</c> reads aggregate peaks, floor and delta sums,
/// and the latest snapshot is served stamped beside them.</para>
/// </summary>
internal static class DarlingMemoryGrantReader
{
    /* ─────────────────────────── result rows ─────────────────────────── */

    /// <summary>One resource pool at the latest snapshot (summed across its semaphores) — Lite's grant lens.</summary>
    public sealed record MemoryGrantRow(
        DateTime CollectionTime, int PoolId, double AvailableMemoryMb, double GrantedMemoryMb, double UsedMemoryMb,
        long GranteeCount, long WaiterCount, long TimeoutErrorCountDelta, long ForcedGrantCountDelta);

    /// <summary>One point of get_memory_grants' <c>chart: true</c> series (#6299): one resource pool at one bucket of the
    /// window. <see cref="CollectionTime"/> is the bucket's start, or the one collection's own time when every bucket of the
    /// answer holds exactly one collection (the viewer's #4349 rule, see <see cref="GetMemoryGrantChartAsync"/>).
    /// <see cref="Snapshots"/> is how many collections the point averages. A NULL column reads as 0, as the viewer's chart does.</summary>
    public sealed record MemoryGrantChartRow(
        DateTime CollectionTime, int PoolId, double AvailableMemoryMb, double GrantedMemoryMb, double UsedMemoryMb,
        double TargetMemoryMb, double MaxTargetMemoryMb, long GranteeCount, long WaiterCount,
        long TimeoutErrorCountDelta, long ForcedGrantCountDelta, long Snapshots);

    /* ─────────────────────────── resource semaphore (latest snapshot, per semaphore) ─────────────────────────── */

    /* ─────────────────────────── memory grants (latest snapshot, per pool) ─────────────────────────── */

    /// <summary>
    /// The latest snapshot's per-pool grant detail, Lite's <c>get_memory_grants</c> shape: sizing and activity SUMMED per pool_id at
    /// the most recent collection in the window. MB SUMs CAST to double precision and count SUMs to bigint (Postgres widens
    /// <c>SUM(integer)</c>), matching the viewer. $1 server_id, $2 start, $3 end (naive UTC).
    /// </summary>
    public const string MemoryGrantsLatestSql = """
        WITH latest AS
        (
            SELECT MAX(collection_time) AS mx
            FROM v_memory_grant_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        )
        SELECT
            collection_time,
            pool_id,
            CAST(SUM(available_memory_mb) AS double precision) AS available_memory_mb,
            CAST(SUM(granted_memory_mb) AS double precision) AS granted_memory_mb,
            CAST(SUM(used_memory_mb) AS double precision) AS used_memory_mb,
            CAST(SUM(grantee_count) AS bigint) AS grantee_count,
            CAST(SUM(waiter_count) AS bigint) AS waiter_count,
            CAST(SUM(timeout_error_count_delta) AS bigint) AS timeout_error_count_delta,
            CAST(SUM(forced_grant_count_delta) AS bigint) AS forced_grant_count_delta
        FROM v_memory_grant_stats
        WHERE server_id = $1
        AND   collection_time = (SELECT mx FROM latest)
        GROUP BY collection_time, pool_id
        ORDER BY pool_id
        """;

    public static async Task<List<MemoryGrantRow>> GetMemoryGrantsLatestAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<MemoryGrantRow>();
        await using var command = postgres.CreateCommand(MemoryGrantsLatestSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new MemoryGrantRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8)));
        }

        return rows;
    }

    /// <summary>How many resource pools the window holds, which sizes the bucket of an MCP chart answer (#12829).</summary>
    public static async Task<int> GetMemoryGrantPoolCountAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(
            "SELECT count(DISTINCT pool_id) FROM memory_grant_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken));
    }

    /// <summary>
    /// The series behind the viewer's two Memory Grants charts (#6299), via
    /// <see cref="PerformanceMonitor.Darling.Storage.TrendBucketSql.MemoryGrantChartDataSql"/>:
    /// one point per bucket per pool over the whole window. NULL reads as 0, a collection with no grants is a real point of zeros,
    /// a window with no collection returns no row. When every bucket holds one collection, points carry its time (#4349).
    /// $4 is the bucket width in minutes.
    /// </summary>
    public static async Task<List<MemoryGrantChartRow>> GetMemoryGrantChartAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var rows = new List<MemoryGrantChartRow>();
        var firstTimes = new List<DateTime>();
        var everyBucketSingleton = true;
        await using var command = postgres.CreateCommand(PerformanceMonitor.Darling.Storage.TrendBucketSql.MemoryGrantChartDataSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var snapshots = reader.GetInt64(12);
            if (snapshots != 1)
            {
                everyBucketSingleton = false;
            }

            firstTimes.Add(reader.GetDateTime(11));
            rows.Add(new MemoryGrantChartRow(
                reader.GetDateTime(1),
                reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
                reader.IsDBNull(9) ? 0 : reader.GetDouble(9),
                reader.IsDBNull(10) ? 0 : reader.GetDouble(10),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                snapshots));
        }

        return everyBucketSingleton
            ? rows.Select((r, i) => r with { CollectionTime = firstTimes[i] }).ToList()
            : rows;
    }

    /* ─────────────────────────── the window, per semaphore / per pool (#3541 A10) ─────────────────────────── */

    /// <summary>
    /// Every snapshot in the window aggregated per pool, the window half of get_memory_grants. It SUMs across a pool's semaphores at
    /// each snapshot first (as <see cref="MemoryGrantsLatestSql"/>), THEN takes the window's peak, floor and total, so "peak waiters"
    /// is the most sessions waiting on the pool at one instant. $1 server_id, $2 window start, $3 window end (naive UTC).
    /// </summary>
    public const string MemoryGrantsWindowSql = """
        WITH per_snapshot AS
        (
            SELECT
                collection_time,
                pool_id,
                SUM(waiter_count) AS waiter_count,
                SUM(granted_memory_mb) AS granted_memory_mb,
                SUM(available_memory_mb) AS available_memory_mb,
                SUM(timeout_error_count_delta) AS timeout_error_count_delta,
                SUM(forced_grant_count_delta) AS forced_grant_count_delta
            FROM v_memory_grant_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY collection_time, pool_id
        ),
        agg AS
        (
            SELECT
                pool_id,
                COUNT(*) AS snapshots_in_window,
                MIN(collection_time) AS first_snapshot_at,
                MAX(collection_time) AS last_snapshot_at,
                CAST(MAX(waiter_count) AS bigint) AS peak_waiter_count,
                CAST(MAX(granted_memory_mb) AS double precision) AS peak_granted_memory_mb,
                CAST(MIN(available_memory_mb) AS double precision) AS min_available_memory_mb,
                CAST(SUM(timeout_error_count_delta) AS bigint) AS timeout_errors_in_window,
                CAST(SUM(forced_grant_count_delta) AS bigint) AS forced_grants_in_window
            FROM per_snapshot
            GROUP BY pool_id
        ),
        peak AS
        (
            SELECT DISTINCT ON (pool_id)
                pool_id,
                collection_time AS peak_waiters_at
            FROM per_snapshot
            ORDER BY pool_id, waiter_count DESC, collection_time DESC
        ),
        peak_grant AS
        (
            SELECT DISTINCT ON (pool_id)
                pool_id,
                collection_time AS peak_granted_at
            FROM per_snapshot
            ORDER BY pool_id, granted_memory_mb DESC NULLS LAST, collection_time DESC
        )
        SELECT
            CAST(NULL AS smallint) AS resource_semaphore_id,
            a.pool_id,
            a.snapshots_in_window,
            a.first_snapshot_at,
            a.last_snapshot_at,
            a.peak_waiter_count,
            p.peak_waiters_at,
            a.peak_granted_memory_mb,
            a.min_available_memory_mb,
            a.timeout_errors_in_window,
            a.forced_grants_in_window,
            pg.peak_granted_at
        FROM agg AS a
        JOIN peak AS p ON p.pool_id = a.pool_id
        JOIN peak_grant AS pg ON pg.pool_id = a.pool_id
        ORDER BY a.pool_id
        """;

    /* ─────────────────────────── resource semaphore: moved to Storage (#6388) ─────────────────────────── */

    /// <summary>The latest-snapshot read, now <see cref="DarlingResourceSemaphoreReader.LatestSql"/> in Storage so the Viewer
    /// reads the same text (#6388).</summary>
    public const string ResourceSemaphoreLatestSql = DarlingResourceSemaphoreReader.LatestSql;

    /// <summary>The window read, now <see cref="DarlingResourceSemaphoreReader.WindowSql"/> in Storage (#6388).</summary>
    public const string ResourceSemaphoreWindowSql = DarlingResourceSemaphoreReader.WindowSql;

    public static Task<List<ResourceSemaphoreRow>> GetResourceSemaphoreLatestAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingResourceSemaphoreReader.GetLatestAsync(postgres, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

    public static Task<List<MemoryGrantWindowRow>> GetResourceSemaphoreWindowAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingResourceSemaphoreReader.GetWindowAsync(postgres, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

    public static Task<List<MemoryGrantWindowRow>> GetMemoryGrantsWindowAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingResourceSemaphoreReader.ReadWindowAsync(postgres, MemoryGrantsWindowSql, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);


    /* ─────────────────────────── memory pressure events (RING_BUFFER_RESOURCE_MONITOR) ─────────────────────────── */

    /// <summary>One RING_BUFFER_RESOURCE_MONITOR sample — the sample time plus the SQL Server (process) and OS
    /// (system) memory-pressure indicators. Mirror of the viewer's <c>MemoryPressureEventRow</c>.</summary>
    public sealed record MemoryPressureEventRow(
        DateTime SampleTime, string MemoryNotification, int MemoryIndicatorsProcess, int MemoryIndicatorsSystem, int? MemoryNodeId = null);

    /// <summary>
    /// RING_BUFFER_RESOURCE_MONITOR pressure samples, newest first (the viewer's <c>MemoryPressureEventsSql</c>), windowed on
    /// <c>sample_time</c> (the payload's clock, which the index keys on), not collection_time. $1 server_id, $2 start, $3 end (naive UTC),
    /// $4 row cap (#7516): limit + 1 to prove truncation, or NULL for every row. The caller puts the page back in time order.
    /// </summary>
    public const string MemoryPressureEventsSql = """
        SELECT
            sample_time,
            memory_notification,
            memory_indicators_process,
            memory_indicators_system,
            memory_node_id
        FROM v_memory_pressure_events
        WHERE server_id = $1
        AND   sample_time > $2
        AND   sample_time <= $3
        ORDER BY sample_time DESC
        LIMIT $4
        """;

    /// <summary>
    /// The whole window's counts per <c>memory_notification</c> (#7516), whatever the page cut: every sample, and the samples with
    /// either indicator at 2 or more (the bar the web chart draws). Same window as <see cref="MemoryPressureEventsSql"/>.
    /// $1 server_id, $2 start, $3 end.
    /// </summary>
    public const string MemoryPressureSummarySql = """
        SELECT
            memory_notification,
            COUNT(DISTINCT date_trunc('second', sample_time)) AS events,
            COUNT(DISTINCT date_trunc('second', sample_time)) FILTER (WHERE memory_indicators_process >= 2 OR memory_indicators_system >= 2) AS medium_or_worse_events
        FROM v_memory_pressure_events
        WHERE server_id = $1
        AND   sample_time > $2
        AND   sample_time <= $3
        GROUP BY memory_notification
        ORDER BY memory_notification
        """;

    /// <summary>One notification's count over the whole window.</summary>
    public sealed record MemoryPressureNotificationCount(string MemoryNotification, long Events, long MediumOrWorseEvents);

    /// <summary>The page (time order, oldest first), whether the window held more, and the whole window's counts.</summary>
    public sealed record MemoryPressureEventsPage(
        List<MemoryPressureEventRow> Rows, bool Truncated, long TotalEvents, long MediumOrWorseEvents,
        IReadOnlyList<MemoryPressureNotificationCount> ByNotification, long ShownEvents = 0);

    /// <summary>
    /// #9337: how many events (one per notification and one-second bucket, the unit <see cref="MemoryPressureSummarySql"/> counts in)
    /// the page's rows cover. Several rows can share an event, so a row count could exceed the window's event total and print a
    /// negative "left out" figure.
    /// </summary>
    public static long CountEvents(IEnumerable<MemoryPressureEventRow> rows)
    {
        var seen = new HashSet<(string, long)>();
        foreach (var r in rows)
            seen.Add((r.MemoryNotification, r.SampleTime.Ticks / TimeSpan.TicksPerSecond));
        return seen.Count;
    }

    /// <param name="limit">The newest rows to return, or null for every row in the window (the web chart).</param>
    public static async Task<MemoryPressureEventsPage> GetMemoryPressureEventsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int? limit, CancellationToken cancellationToken = default)
    {
        var fetched = new List<MemoryPressureEventRow>();
        await using (var command = postgres.CreateCommand(MemoryPressureEventsSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint,
                Value = limit is { } l ? (object)((long)l + 1) : DBNull.Value,
            });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                fetched.Add(new MemoryPressureEventRow(
                    reader.GetDateTime(0),
                    reader.IsDBNull(1) ? "" : reader.GetString(1),
                    reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                    reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                    reader.IsDBNull(4) ? null : reader.GetInt32(4)));
            }
        }

        var byNotification = new List<MemoryPressureNotificationCount>();
        await using (var command = postgres.CreateCommand(MemoryPressureSummarySql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                byNotification.Add(new MemoryPressureNotificationCount(
                    reader.IsDBNull(0) ? "" : reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2)));
            }
        }

        var rowsCut = limit is { } cap && fetched.Count > cap;
        var page = rowsCut ? fetched.Take(limit!.Value).ToList() : fetched;
        page.Reverse();
        var total = byNotification.Sum(n => n.Events);
        var shown = CountEvents(page);
        /* #9337: truncated only when an event was left out, in events, the unit the note and the total use. Rows cut that only repeat an
           event already shown (another node's record of it) leave nothing out. */
        var truncated = rowsCut && total > shown;
        return new MemoryPressureEventsPage(
            page, truncated, total, byNotification.Sum(n => n.MediumOrWorseEvents), byNotification, shown);
    }
}
