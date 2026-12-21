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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One incident-count-per-minute bucket for the Blocking Trends charts (mirror of Lite's
/// <c>TrendPoint</c>); shared by the blocking-incident and deadlock trend charts, which spike-plot it.</summary>
/// <remarks>#5244: <c>Source</c> is the arm that answered, "blocked-process-report" or "DMV snapshot" (the blocking trend only; the deadlock trend leaves it null).</remarks>
public sealed record BlockingTrendPoint(DateTime Time, int Count, string? Source = null);

/// <summary>One LCK% wait's per-second rate at a collection (mirror of Lite's <c>LockWaitTrendPoint</c>).
/// <para>#4349: <c>CollectionTime</c> is a <c>date_bin</c> bucket start, except when every bucket holds one physical
/// collection, then it is that collection's raw time (see <see cref="ViewerDataService.GetLockWaitTrendAsync"/>).</para>
/// </summary>
public sealed record LockWaitTrendPoint(DateTime CollectionTime, string WaitType, double WaitTimeMsPerSecond);

/// <summary>One wait type's total waiting-task duration at a collection (mirror of Lite's <c>WaitingTaskTrendPoint</c>).
/// <para>#4349: bucketed like <see cref="LockWaitTrendPoint"/>, see <see cref="ViewerDataService.GetWaitingTaskTrendAsync"/>.</para>
/// </summary>
public sealed record WaitingTaskTrendPoint(DateTime CollectionTime, string WaitType, long TotalWaitMs);

/// <summary>One database's blocked-session count at a collection (mirror of Lite's <c>BlockedSessionTrendPoint</c>).
/// <para>#4349: bucketed like <see cref="LockWaitTrendPoint"/>, see <see cref="ViewerDataService.GetBlockedSessionTrendAsync"/>.</para>
/// </summary>
public sealed record BlockedSessionTrendPoint(DateTime CollectionTime, string DatabaseName, int BlockedCount);

/// <summary>
/// The Blocking tab's trend reads, ported from Lite's <c>LocalDataService</c> (<c>.Blocking.cs</c>, <c>.WaitingTasks.cs</c>).
/// COUNT(*) is bigint in Postgres and SUM of a bigint is numeric, so the waiting-task total is CAST back to bigint.
/// The waiting-task reads hit the base <c>waiting_tasks</c> table because the store has no <c>v_waiting_tasks</c> view.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// Blocking-incident count per minute, ported from Lite's <c>GetBlockingTrendAsync</c>.
    /// XE blocked-process reports (<c>v_blocked_process_reports</c>) are the primary source, bucketed on
    /// <c>event_time</c>. The DMV snapshot (<c>v_dmv_blocking_snapshots</c>) is appended only when the XE source
    /// has no rows in the window, so both sources never double-count. $1 server_id, $2 window start, $3 window end
    /// (naive UTC), $4 database filter. $5 is the <see cref="EventWindowFloor"/> for $2, so the planner can skip
    /// chunks older than the window (#4229) without dropping a row, since an event is collected after it happens.
    /// <para>A parallel query waiting on itself is not blocking (#6645, #6705): both arms carry
    /// <see cref="BlockingWaits.NotSelfWaitSql"/>, matching <c>blocked_process_baseline</c> (#6690) and
    /// <c>PgAnomalyDetector.BlockingWindowSql</c>. The DMV arm is drawn when the FILTERED XE arm is empty.
    /// <see cref="BlockedProcessReportsInWindowSql"/> takes the same predicate.</para>
    /// </summary>
    public const string BlockingTrendSql = $"""
        WITH bpr AS (
            SELECT DATE_TRUNC('minute', event_time) AS bucket, COUNT(*) AS incident_count, 'blocked-process-report' AS source
            FROM v_blocked_process_reports
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $5
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}
            GROUP BY DATE_TRUNC('minute', event_time)
        ),
        dmv AS (
            SELECT DATE_TRUNC('minute', event_time) AS bucket, COUNT(*) AS incident_count, 'DMV snapshot' AS source
            FROM v_dmv_blocking_snapshots
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $5
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}
            GROUP BY DATE_TRUNC('minute', event_time)
        )
        SELECT bucket, incident_count, source FROM bpr
        UNION ALL
        SELECT bucket, incident_count, source FROM dmv WHERE NOT EXISTS (SELECT 1 FROM bpr)
        ORDER BY bucket
        """;

    /// <summary>
    /// Deadlock count per minute, ported from Lite's <c>GetDeadlockTrendAsync</c>. Buckets and windows on
    /// <c>deadlock_time</c> so a count and its bucket agree. Reads <c>v_deadlocks</c>. $1 server_id, $2 window start,
    /// $3 window end (naive UTC). $4 is the <see cref="EventWindowFloor"/> for $2 (no upper bound, so a
    /// late-collected deadlock still counts).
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
    /// LCK% wait per-second rates, ported from Lite's <c>GetLockWaitTrendAsync</c> and bucketed (#4349).
    /// Each row uses its stored <c>sample_interval_seconds</c>, falling back to the LAG of the prior collection_time
    /// per wait type for pre-V127 rows (#3540). A row with no knowable interval is nulled, not filtered, in the
    /// <c>rated</c> CTE so it still counts toward <c>collection_count</c>. A bucket's rate is summed wait time over
    /// summed interval-seconds, never an average of per-collection rates, like <c>WaitTrendsSql</c>.
    /// <c>HAVING COUNT(rated_seconds) &gt; 0</c> drops a bucket with no rated collection.
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 bucket width minutes.
    /// </summary>
    public const string LockWaitTrendSql = $$"""
        WITH raw AS
        (
            SELECT
                collection_time,
                wait_type,
                delta_wait_time_ms,
                /* #3540: the STORED interval where the row has one; 0 (no delta knowable) becomes NULL through NULLIF
                   and the reader drops the row rather than reading 0.00. NULL (a pre-V127 row) falls back to the LAG. */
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
                CASE WHEN interval_seconds > 0 AND delta_wait_time_ms >= 0 THEN delta_wait_time_ms END AS rated_wait_ms,
                CASE WHEN interval_seconds > 0 AND delta_wait_time_ms >= 0 THEN interval_seconds END AS rated_seconds
            FROM raw
            WHERE collection_time > $2
        )
        SELECT
            wait_type,
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
            CAST(SUM(rated_wait_ms) AS double precision) / SUM(rated_seconds) AS wait_time_ms_per_second,
            MIN(collection_time) AS first_collection_time,
            COUNT(*) AS collection_count
        FROM rated
        GROUP BY wait_type, 2
        HAVING COUNT(rated_seconds) > 0
        ORDER BY wait_type, 2
        """;

    /// <summary>
    /// Waiting-task total duration per bucket and wait type, ported from Lite's <c>GetWaitingTaskTrendAsync</c> (#4349).
    /// Reads the base <c>waiting_tasks</c> table. A snapshot has no delta or sample interval, so every row counts
    /// as rated and a bucket's total is the SUM of its durations. Grouped on <c>rtrim(wait_type)</c> because
    /// rows stored before #4884 keep the trailing space the collector now trims.
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 bucket width minutes.
    /// </summary>
    public const string WaitingTaskTrendSql = $$"""
        SELECT
            rtrim(wait_type) AS wait_type,
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
            CAST(SUM(wait_duration_ms) AS bigint) AS total_wait_ms,
            MIN(collection_time) AS first_collection_time,
            COUNT(*) AS collection_count
        FROM waiting_tasks
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   wait_type IS NOT NULL
        GROUP BY
            rtrim(wait_type), 2
        ORDER BY
            rtrim(wait_type), 2
        """;

    /// <summary>
    /// Blocked-session count per bucket and database, ported from Lite's <c>GetBlockedSessionTrendAsync</c> (#4349).
    /// Reads the base <c>waiting_tasks</c> table, counting DISTINCT sessions blocked by ANOTHER session
    /// (<c>blocking_session_id &lt;> session_id</c>, because a parallel query's exchange threads wait on their own session, #7577).
    /// The count is a per-snapshot gauge, so a bucket's value is the rounded AVERAGE of the per-collection counts
    /// (#4234), never their SUM, which a wide bucket would multiply. <c>collection_count</c> is the number of distinct
    /// collections the bucket merged. $1 server_id, $2 window start, $3 window end (naive UTC),
    /// $4 database filter, $5 bucket width minutes.
    /// </summary>
    public const string BlockedSessionTrendSql = $$"""
        WITH per_collection AS
        (
            SELECT
                collection_time,
                database_name,
                COUNT(DISTINCT session_id) AS blocked_count
            FROM waiting_tasks
            WHERE server_id = $1
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   database_name IS NOT NULL
            GROUP BY
                collection_time,
                database_name
        )
        SELECT
            database_name,
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
            CAST(ROUND(AVG(blocked_count)) AS bigint) AS blocked_count,
            MIN(collection_time) AS first_collection_time,
            COUNT(*) AS collection_count
        FROM per_collection
        GROUP BY
            database_name, 2
        ORDER BY
            database_name, 2
        """;

    /// <summary>Blocking-incident-per-minute buckets for one server over the window (Blocking Trends).</summary>
    public async Task<List<BlockingTrendPoint>> GetBlockingTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
        => await ReadCountTrendAsync(BlockingTrendSql, serverId, startUtc, endUtc, applyDatabaseFilter: true, databaseNames: databaseNames, boundEventWindow: true, cancellationToken: cancellationToken);

    /// <summary>Deadlock-per-minute buckets for one server over the window (Blocking Trends).</summary>
    public async Task<List<BlockingTrendPoint>> GetDeadlockTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
        => await ReadCountTrendAsync(DeadlockTrendSql, serverId, startUtc, endUtc, boundEventWindow: true, cancellationToken: cancellationToken);

    /// <summary>
    /// One reader for the blocking and deadlock trends, which share a (bucket timestamp, COUNT(*)) shape.
    /// The blocking trend applies the #1319 database filter. The deadlock trend is server-global
    /// (v_deadlocks has no database_name), so it leaves the filter off.
    /// Both bind the <see cref="EventWindowFloor"/> last (<c>boundEventWindow</c>).
    /// </summary>
    private async Task<List<BlockingTrendPoint>> ReadCountTrendAsync(
        string sql, int serverId, DateTime startUtc, DateTime endUtc,
        bool applyDatabaseFilter = false, IReadOnlyList<string>? databaseNames = null,
        bool boundEventWindow = false, CancellationToken cancellationToken = default)
    {
        var items = new List<BlockingTrendPoint>();

        await using var command = _dataSource.CreateCommand(sql);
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
        if (applyDatabaseFilter)
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        if (boundEventWindow)
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new BlockingTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : (int)reader.GetInt64(1),
                reader.FieldCount > 2 && !reader.IsDBNull(2) ? reader.GetString(2) : null));
        }

        return items;
    }

    /// <summary>
    /// LCK% wait per-second rates for one server over the window (Blocking Trends).
    /// <para>#4349: buckets to <see cref="TrendBudget.Chart"/>'s point budget per wait type, like
    /// <c>GetWaitStatsTrendsByTypesAsync</c>. When every bucket holds exactly one physical collection, every point is
    /// stamped at its raw <c>first_collection_time</c> instead of the <c>bucket_start</c> grid line.</para>
    /// </summary>
    public async Task<List<LockWaitTrendPoint>> GetLockWaitTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(LockWaitTrendSql);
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
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(string WaitType, DateTime BucketStart, DateTime FirstCollectionTime, double Rate)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(4) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.GetDateTime(1),
                reader.GetDateTime(3),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2)));
        }

        var items = new List<LockWaitTrendPoint>();
        foreach (var row in rows)
        {
            items.Add(new LockWaitTrendPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.WaitType,
                row.Rate));
        }

        return items;
    }

    /// <summary>
    /// Where this server's waiting_tasks coverage starts for the range (<see cref="DataWindowFloor"/>): the later of its
    /// first collection and the table's retention edge, or its first row in the range if that is earlier. Current Waits
    /// compares it with the range's start to show "Showing since". Null when the range holds no row and no logged run,
    /// or lies wholly before the coverage (the run log outlives the table, so a purged server can still count).
    /// </summary>
    public Task<DateTime?> GetWaitingTasksDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("waiting_tasks"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>
    /// Where this server's wait_stats coverage starts for the window (<see cref="DataWindowFloor"/>), for the
    /// Lock Wait Trend's "Showing since" note (#4966). Null when the window holds no row and no logged run,
    /// or lies wholly before the coverage.
    /// </summary>
    public Task<DateTime?> GetLockWaitTrendDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("wait_stats"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>
    /// Waiting-task total duration by wait type for one server over the window (Current Waits).
    /// <para>#4349: bucketed like <see cref="GetLockWaitTrendAsync"/>, see its remarks.</para>
    /// </summary>
    public async Task<List<WaitingTaskTrendPoint>> GetWaitingTaskTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(WaitingTaskTrendSql);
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
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(string WaitType, DateTime BucketStart, DateTime FirstCollectionTime, long TotalWaitMs)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(4) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.GetDateTime(1),
                reader.GetDateTime(3),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2)));
        }

        var items = new List<WaitingTaskTrendPoint>();
        foreach (var row in rows)
        {
            items.Add(new WaitingTaskTrendPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.WaitType,
                row.TotalWaitMs));
        }

        return items;
    }

    /// <summary>
    /// Blocked-session count by database for one server over the window (Current Waits).
    /// <para>#4349: bucketed like <see cref="GetLockWaitTrendAsync"/> (per database series), see its remarks.</para>
    /// </summary>
    public async Task<List<BlockedSessionTrendPoint>> GetBlockedSessionTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(BlockedSessionTrendSql);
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
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(string DatabaseName, DateTime BucketStart, DateTime FirstCollectionTime, int BlockedCount)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(4) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.GetDateTime(1),
                reader.GetDateTime(3),
                reader.IsDBNull(2) ? 0 : (int)reader.GetInt64(2)));
        }

        var items = new List<BlockedSessionTrendPoint>();
        foreach (var row in rows)
        {
            items.Add(new BlockedSessionTrendPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.DatabaseName,
                row.BlockedCount));
        }

        return items;
    }
}
