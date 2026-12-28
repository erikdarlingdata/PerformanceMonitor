/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;

using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Recent waiting task snapshots, newest capture then longest wait, capped at <paramref name="limit"/> (null for the grids).
    /// <para>One row per session and wait type per snapshot. A blocker equal to the session is <c>IntraQueryParallelism</c>, not a blocker
    /// (#5633). Darling's twin is <c>DarlingSessionReader.WaitingTasksSql</c>.</para>
    /// <para><c>WaitDurationMs</c>, <c>ResourceDescription</c> and <c>BlockingSessionId</c> come from the longest-waiting thread, not
    /// independent MAXes. If it waits on its own session, the blocker comes from the longest-waiting thread blocked by another session.
    /// Ties and NULL waits follow Darling's <c>array_agg</c> order (wait DESC NULLS LAST, blocker ASC NULLS LAST, resource DESC NULLS
    /// LAST).
    /// <c>BlockingSessionIds</c> lists the distinct other blockers, only when more than one.</para>
    /// <para><c>get_waiting_tasks</c> passes <c>limit + 1</c> and reads the extra row as truncation (#3541).</para>
    /// </summary>
    public async Task<List<WaitingTaskRow>> GetWaitingTasksAsync(int serverId, int hoursBack = 1, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, int? limit = null, bool includeMonitor = false)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* #1240 parity: exclude the user's ignored (benign) wait types at DISPLAY time too, so waiting
           tasks already in the DuckDB (collected before a type was ignored) don't surface here — the same
           BuildExclusionClause the wait-stats reads use. */
        var exclude = IgnoredWaitTypes.BuildExclusionClause(_ignoredWaitTypes.Value);

        /* The window's upper edge is $3, so the optional database list starts at $4. Bounding both edges
           (rather than only the lower one) is what lets an as_of anchor mean anything here. The row cap, when
           one is given, binds LAST so the database list keeps its ordinals whether or not a cap is present. */
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        var limitClause = limit.HasValue ? $"\nLIMIT ${4 + dbValues.Count}" : string.Empty;
        command.CommandText = $@"
SELECT
    collection_time,
    session_id,
    rtrim(wait_type) AS wait_type,
    MAX(wait_duration_ms) AS wait_duration_ms,
    COALESCE(
        first(CASE WHEN blocking_session_id <> session_id THEN blocking_session_id END
              ORDER BY wait_duration_ms DESC NULLS LAST, blocking_session_id ASC NULLS LAST),
        first(blocking_session_id ORDER BY wait_duration_ms DESC NULLS LAST, blocking_session_id ASC NULLS LAST)
            FILTER (WHERE blocking_session_id <> session_id)) AS blocking_session_id,
    first(resource_description
          ORDER BY wait_duration_ms DESC NULLS LAST, blocking_session_id ASC NULLS LAST, resource_description DESC NULLS LAST) AS resource_description,
    database_name,
    COUNT(*) AS thread_count,
    COALESCE(BOOL_OR(blocking_session_id = session_id), FALSE) AS intra_query_parallelism,
    CASE WHEN COUNT(DISTINCT blocking_session_id) FILTER (WHERE blocking_session_id <> session_id) > 1
         THEN list_aggregate(list_sort(list_distinct(list(blocking_session_id) FILTER (WHERE blocking_session_id <> session_id))), 'string_agg', ',')
    END AS blocking_session_ids
FROM v_waiting_tasks
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3{dbClause}
{exclude}{MonitorSnapshotClause("program_name", includeMonitor)}
GROUP BY collection_time, session_id, rtrim(wait_type), database_name
ORDER BY collection_time DESC, MAX(wait_duration_ms) DESC, session_id, rtrim(wait_type), database_name{limitClause}";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        if (limit.HasValue)
            command.Parameters.Add(new DuckDBParameter { Value = limit.Value });

        var items = new List<WaitingTaskRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new WaitingTaskRow
            {
                CollectionTime = reader.GetDateTime(0),
                SessionId = reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                WaitType = reader.IsDBNull(2) ? "" : reader.GetString(2),
                WaitDurationMs = reader.IsDBNull(3) ? 0 : ToInt64(reader.GetValue(3)),
                BlockingSessionId = reader.IsDBNull(4) ? (int?)null : reader.GetInt32(4),
                ResourceDescription = reader.IsDBNull(5) ? "" : reader.GetString(5),
                DatabaseName = reader.IsDBNull(6) ? "" : reader.GetString(6),
                ThreadCount = reader.IsDBNull(7) ? 1 : (int)ToInt64(reader.GetValue(7)),
                IntraQueryParallelism = !reader.IsDBNull(8) && reader.GetBoolean(8),
                BlockingSessionIds = reader.IsDBNull(9)
                    ? null
                    : reader.GetString(9).Split(',', StringSplitOptions.RemoveEmptyEntries).Select(int.Parse).ToArray()
            });
        }

        return items;
    }

    /// <summary>
    /// How many series <c>get_current_waits_trend</c> draws in the window (#7904): the wait types, and the databases with
    /// blocked sessions under <paramref name="databaseNames"/>, sessions without a name as one. The bucket width is sized for their sum. Same filters as
    /// <see cref="GetCurrentWaitsWaitPointsAsync"/> and <see cref="GetCurrentWaitsBlockedPointsAsync"/>. Darling's twin is
    /// <c>DarlingDataReader.CountWaitingTaskSeriesAsync</c> plus <c>CountBlockedSessionSeriesAsync</c>.
    /// </summary>
    public async Task<int> CountCurrentWaitsSeriesAsync(int serverId, int hoursBack, DateTime? asOfUtc, IReadOnlyList<string>? databaseNames)
    {
        using var connection = await OpenConnectionAsync();
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var exclude = IgnoredWaitTypes.BuildExclusionClause(_ignoredWaitTypes.Value);
        var total = 0;

        using (var command = connection.CreateCommand())
        {
            command.CommandText = $@"
SELECT COUNT(DISTINCT rtrim(wait_type))
FROM v_waiting_tasks
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   wait_type IS NOT NULL
AND   wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%'
{exclude}";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = startTime });
            command.Parameters.Add(new DuckDBParameter { Value = endTime });
            var waitTypes = await command.ExecuteScalarAsync();
            total += waitTypes is null or DBNull ? 0 : Convert.ToInt32(waitTypes);
        }

        using (var command = connection.CreateCommand())
        {
            var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
            command.CommandText = @"
SELECT COUNT(*)
FROM
(
    SELECT DISTINCT database_name
    FROM v_waiting_tasks
    WHERE server_id = $1
    AND   blocking_session_id > 0
    AND   blocking_session_id <> session_id
    AND   collection_time > $2
    AND   collection_time <= $3" + dbClause + @"
) AS series";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = startTime });
            command.Parameters.Add(new DuckDBParameter { Value = endTime });
            foreach (var db in dbValues)
                command.Parameters.Add(new DuckDBParameter { Value = db });
            var databases = await command.ExecuteScalarAsync();
            total += databases is null or DBNull ? 0 : Convert.ToInt32(databases);
        }

        return total;
    }

    /// <summary>
    /// The CTEs up to <c>run_marks</c> (<c>sample_time</c>, <c>is_logged</c>): one row per SUCCESS run of the waiting-task collector and one
    /// per stored sample (#13858), for a bucket that divides by the larger count: a sample without a log row is a run all the same. The log is
    /// stamped when a run STARTS, its rows a moment later, so a log row takes the sample stored before its run ended, and a run that
    /// stored none takes its own start. The hour before the window holds a run that crosses its start. $1 server_id, $2/$3 window.
    /// </summary>
    private const string WaitingTaskRunSampleCtes = @"run_events AS
(
    SELECT
        collection_time AS event_time,
        1 AS is_sample,
        FALSE AS succeeded,
        CAST(NULL AS TIMESTAMP) AS run_end
    FROM v_waiting_tasks
    WHERE server_id = $1
    AND   collection_time > CAST($2 AS TIMESTAMP) - INTERVAL 1 HOUR
    AND   collection_time <= CAST($3 AS TIMESTAMP) + INTERVAL 1 HOUR
    GROUP BY
        collection_time
    UNION ALL
    SELECT
        collection_time,
        0,
        status = 'SUCCESS',
        collection_time + to_milliseconds(COALESCE(duration_ms, 0))
    FROM v_collection_log
    WHERE server_id = $1
    AND   collector_name = 'waiting_tasks'
    AND   collection_time > CAST($2 AS TIMESTAMP) - INTERVAL 1 HOUR
    AND   collection_time <= CAST($3 AS TIMESTAMP) + INTERVAL 1 HOUR
),
ordered_events AS
(
    SELECT
        event_time,
        is_sample,
        succeeded,
        run_end,
        LEAD(event_time) OVER (ORDER BY event_time, is_sample) AS next_time,
        LEAD(is_sample) OVER (ORDER BY event_time, is_sample) AS next_is_sample
    FROM run_events
),
run_samples AS
(
    SELECT
        CASE WHEN next_is_sample = 1 AND next_time <= run_end THEN next_time ELSE event_time END AS sample_time
    FROM ordered_events
    WHERE is_sample = 0
    AND   succeeded
),
run_marks AS
(
    SELECT
        sample_time,
        TRUE AS is_logged
    FROM run_samples
    UNION ALL
    SELECT
        event_time,
        FALSE
    FROM run_events
    WHERE is_sample = 1
)";

    /// <summary>
    /// <c>get_current_waits_trend</c>'s waiting-task series (#7877), per wait type and bucket: per-collection totals averaged over every
    /// collection that ran (#7974, absent counts 0), and the largest as the peak. The run count is the bucket's SUCCESS
    /// <c>waiting_tasks</c> runs in <c>v_collection_log</c> (a run that found nothing writes no row), or the bucket's stored samples if they are more.
    /// Darling's twin is <c>DarlingDataReader.GetWaitingTaskTrendAsync</c>.
    /// </summary>
    internal async Task<List<CurrentWaitsWaitPoint>> GetCurrentWaitsWaitPointsAsync(int serverId, int hoursBack, DateTime? asOfUtc, int bucketMinutes)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        return (await ReadWaitingTaskAveragesAsync(serverId, startTime, endTime, bucketMinutes)).Select(p => p.Point).ToList();
    }

    /// <summary>
    /// The one waiting-task duration statement, for the tool and the desktop chart (#13852). Each point comes with the first
    /// collection that held the wait, for a chart that stamps a bucket of one collection at its own time.
    /// </summary>
    private async Task<List<(CurrentWaitsWaitPoint Point, DateTime FirstCollectionTime)>> ReadWaitingTaskAveragesAsync(
        int serverId, DateTime startTime, DateTime endTime, int bucketMinutes)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var exclude = IgnoredWaitTypes.BuildExclusionClause(_ignoredWaitTypes.Value);
        command.CommandText = $@"
WITH per_collection AS
(
    SELECT
        collection_time,
        rtrim(wait_type) AS wait_type,
        SUM(wait_duration_ms) AS total_wait_ms
    FROM v_waiting_tasks
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   wait_type IS NOT NULL
    AND   wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%'
{exclude}
    GROUP BY
        collection_time,
        rtrim(wait_type)
),
bucketed AS
(
    SELECT
        GREATEST(time_bucket(to_minutes(CAST($4 AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
        wait_type,
        SUM(total_wait_ms) AS sum_wait_ms,
        MAX(total_wait_ms) AS peak_wait_ms,
        MIN(collection_time) AS first_collection_time
    FROM per_collection
    GROUP BY
        1, wait_type
),
{WaitingTaskRunSampleCtes},
runs AS
(
    SELECT
        GREATEST(time_bucket(to_minutes(CAST($4 AS INTEGER)), sample_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
        GREATEST(COUNT(*) FILTER (WHERE is_logged), COUNT(*) FILTER (WHERE NOT is_logged)) AS run_count
    FROM run_marks
    WHERE sample_time > $2
    AND   sample_time <= $3
    GROUP BY
        1
)
SELECT
    b.bucket_start,
    b.wait_type,
    ROUND(CAST(b.sum_wait_ms AS DOUBLE) / r.run_count) AS avg_wait_ms,
    b.peak_wait_ms,
    r.run_count AS collection_count,
    b.first_collection_time
FROM bucketed AS b
JOIN runs AS r
    ON r.bucket_start = b.bucket_start
ORDER BY
    b.bucket_start, b.wait_type";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var items = new List<(CurrentWaitsWaitPoint, DateTime)>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add((new CurrentWaitsWaitPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : ToInt64(reader.GetValue(3)),
                Convert.ToInt64(reader.GetValue(4))), reader.GetDateTime(5)));
        }

        return items;
    }

    /// <summary>
    /// <c>get_current_waits_trend</c>'s blocked-session series (#7877), per database and bucket: per-collection distinct blocked sessions
    /// (#7577) averaged over every collection that ran (never summed, #4349, and none blocked counts 0, #7974, run count as in
    /// <see cref="GetCurrentWaitsWaitPointsAsync"/>), with the largest as the peak. Darling's twin is
    /// <c>DarlingDataReader.GetBlockedSessionTrendAsync</c>.
    /// </summary>
    internal async Task<List<CurrentWaitsBlockedPoint>> GetCurrentWaitsBlockedPointsAsync(
        int serverId, int hoursBack, DateTime? asOfUtc, IReadOnlyList<string>? databaseNames, int bucketMinutes)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        return (await ReadBlockedSessionAveragesAsync(serverId, startTime, endTime, databaseNames, bucketMinutes)).Select(p => p.Point).ToList();
    }

    /// <summary>
    /// The one blocked-session statement, for the tool and the desktop chart (#13858). Each point comes with the first collection
    /// that found a blocked session, for a chart that stamps a bucket of one collection at its own time.
    /// </summary>
    private async Task<List<(CurrentWaitsBlockedPoint Point, DateTime FirstCollectionTime)>> ReadBlockedSessionAveragesAsync(
        int serverId, DateTime startTime, DateTime endTime, IReadOnlyList<string>? databaseNames, int bucketMinutes)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        var widthParam = 4 + dbValues.Count;

        command.CommandText = $@"
WITH per_collection AS
(
    SELECT
        collection_time,
        database_name,
        COUNT(DISTINCT session_id) AS blocked_count
    FROM v_waiting_tasks
    WHERE server_id = $1
    AND   blocking_session_id > 0
    AND   blocking_session_id <> session_id
    AND   collection_time > $2
    AND   collection_time <= $3" + dbClause + $@"
    GROUP BY
        collection_time,
        database_name
),
bucketed AS
(
    SELECT
        GREATEST(time_bucket(to_minutes(CAST(${widthParam} AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
        database_name,
        SUM(blocked_count) AS sum_blocked_count,
        MAX(blocked_count) AS peak_blocked_count,
        MIN(collection_time) AS first_collection_time
    FROM per_collection
    GROUP BY
        1, database_name
),
{WaitingTaskRunSampleCtes},
runs AS
(
    SELECT
        GREATEST(time_bucket(to_minutes(CAST(${widthParam} AS INTEGER)), sample_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
        GREATEST(COUNT(*) FILTER (WHERE is_logged), COUNT(*) FILTER (WHERE NOT is_logged)) AS run_count
    FROM run_marks
    WHERE sample_time > $2
    AND   sample_time <= $3
    GROUP BY
        1
)
SELECT
    b.bucket_start,
    b.database_name,
    CAST(b.sum_blocked_count AS DOUBLE) / r.run_count AS avg_blocked_count,
    b.peak_blocked_count,
    r.run_count AS collection_count,
    b.first_collection_time
FROM bucketed AS b
JOIN runs AS r
    ON r.bucket_start = b.bucket_start
ORDER BY
    b.bucket_start, b.database_name";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var items = new List<(CurrentWaitsBlockedPoint, DateTime)>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add((new CurrentWaitsBlockedPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? BlockedSessionDatabase.Unknown : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : ToInt64(reader.GetValue(3)),
                Convert.ToInt64(reader.GetValue(4))), reader.GetDateTime(5)));
        }

        return items;
    }

    /// <summary>
    /// Whether the waiting-task collector has EVER sampled this server, ignoring any window, to tell an all-clear from missing data.
    /// Darling's twin is <c>DarlingDataReader.HasAnyWaitingTaskSampleAsync</c>.
    /// <para>Reads <c>v_waiting_tasks</c> like every other reader here, since a probe on the base table could report
    /// rows the trend itself cannot see.</para>
    /// </summary>
    public async Task<bool> HasAnyWaitingTaskSampleAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT 1
FROM v_waiting_tasks
WHERE server_id = $1
LIMIT 1";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>
    /// Waiting task duration trend grouped by wait type for charting (#4349): <see cref="GetCurrentWaitsWaitPointsAsync"/>'s average per
    /// collection (#13852), bucketed to <see cref="TrendBudget.Chart"/>'s point budget per wait type. When every bucket holds exactly one
    /// collection, points are stamped at the raw collection time instead of the <c>time_bucket</c> grid line.
    /// </summary>
    public async Task<List<WaitingTaskTrendPoint>> GetWaitingTaskTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endTime - startTime).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        var rows = await ReadWaitingTaskAveragesAsync(serverId, startTime, endTime, bucketMinutes);
        var everyBucketSingleton = TrendBuckets.OneCollectionPerBucket(rows.Select(r => (r.Point.BucketStart, r.FirstCollectionTime, r.Point.CollectionCount)));

        return rows
            .OrderBy(r => r.Point.WaitType, StringComparer.Ordinal)
            .ThenBy(r => r.Point.BucketStart)
            .Select(r => new WaitingTaskTrendPoint
            {
                CollectionTime = everyBucketSingleton ? r.FirstCollectionTime : r.Point.BucketStart,
                WaitType = r.Point.WaitType,
                TotalWaitMs = r.Point.AvgWaitMs
            })
            .ToList();
    }

    /// <summary>
    /// Blocked sessions by database for charting (#4349): <see cref="GetCurrentWaitsBlockedPointsAsync"/>'s average per collection
    /// (#13858), bucketed to <see cref="TrendBudget.Chart"/>'s point budget per database. When every bucket holds exactly one collection,
    /// points are stamped at the raw collection time. Sessions without a database name are a series of their own, listed last, and a
    /// database filter leaves them out (#13802).
    /// </summary>
    public async Task<List<BlockedSessionTrendPoint>> GetBlockedSessionTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endTime - startTime).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        var rows = await ReadBlockedSessionAveragesAsync(serverId, startTime, endTime, databaseNames, bucketMinutes);
        var everyBucketSingleton = TrendBuckets.OneCollectionPerBucket(rows.Select(r => (r.Point.BucketStart, r.FirstCollectionTime, r.Point.CollectionCount)));

        return rows
            .OrderBy(r => r.Point.DatabaseName == BlockedSessionDatabase.Unknown)
            .ThenBy(r => r.Point.DatabaseName, StringComparer.Ordinal)
            .ThenBy(r => r.Point.BucketStart)
            .Select(r => new BlockedSessionTrendPoint
            {
                CollectionTime = everyBucketSingleton ? r.FirstCollectionTime : r.Point.BucketStart,
                DatabaseName = r.Point.DatabaseName,
                BlockedCount = r.Point.AvgBlockedCount
            })
            .ToList();
    }
}

public class WaitingTaskRow
{
    public DateTime CollectionTime { get; set; }
    public int SessionId { get; set; }
    public string WaitType { get; set; } = "";
    public long WaitDurationMs { get; set; }
    public int? BlockingSessionId { get; set; }
    public string ResourceDescription { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    /// <summary>#5633 item 18: waiting tasks (threads) rolled into this row.</summary>
    public int ThreadCount { get; set; } = 1;
    /// <summary>#5633 item 18: some of those threads wait on their own session (a parallel query's exchange waits); not a blocker.</summary>
    public bool IntraQueryParallelism { get; set; }
    /// <summary>#5633 review L-a: every distinct blocker other than the session itself, set only when the threads have more than one;
    /// <see cref="BlockingSessionId"/>, <see cref="ResourceDescription"/> and <see cref="WaitDurationMs"/> are the longest-waiting thread's.</summary>
    public IReadOnlyList<int>? BlockingSessionIds { get; set; }

    public string WaitDurationFormatted => WaitDurationMs < 1000
        ? $"{WaitDurationMs} ms"
        : WaitDurationMs < 60000
            ? $"{WaitDurationMs / 1000.0:F1} s"
            : $"{WaitDurationMs / 60000.0:F1} min";
}

public class WaitingTaskTrendPoint
{
    public DateTime CollectionTime { get; set; }
    public string WaitType { get; set; } = "";
    /// <summary>The average per collection of the bucket.</summary>
    public long TotalWaitMs { get; set; }
}

public class BlockedSessionTrendPoint
{
    public DateTime CollectionTime { get; set; }
    public string DatabaseName { get; set; } = "";
    /// <summary>The average per collection of the bucket, so it can be a fraction.</summary>
    public double BlockedCount { get; set; }
}
