/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// The running_jobs collector's schedule cadence for a server, in minutes: the schedule the app runs it on, else the shipped
    /// default. The #1812 freshness bound is taken at this cadence (<see cref="RunningJobsCurrency"/>).
    /// </summary>
    private int RunningJobsCadenceMinutes(int serverId)
    {
        var resolved = CollectorFrequencyMinutes?.Invoke(serverId, "running_jobs") ?? 0;
        if (resolved > 0)
        {
            return resolved;
        }

        return PerformanceMonitor.Collectors.CollectorScheduleDefaults.All.TryGetValue("running_jobs", out var schedule)
            ? schedule.FrequencyMinutes
            : 2;
    }

    /// <summary>
    /// The running jobs, and when they are not current the time of the last good collection. <see cref="LastGoodCollection"/> is set only when
    /// <see cref="Jobs"/> is empty because the last good collection is older than the freshness bound (#1812), so a tab or tool says
    /// collection is not current instead of "no jobs are running".
    /// </summary>
    public sealed record RunningJobsRead(List<RunningJobRow> Jobs, DateTime? LastGoodCollection);

    /// <summary>The newest collection time for the running_jobs collector: its latest SUCCESS run (a run that found nothing logs
    /// SUCCESS with zero rows) or its newest snapshot, whichever is later. Darling's twin is <c>ViewerDataService.RunningJobsLastGoodCollectionSql</c>.</summary>
    internal const string RunningJobsLastGoodCollectionSql = @"
SELECT MAX(t)
FROM
(
    SELECT MAX(collection_time) AS t
    FROM v_collection_log
    WHERE server_id = $1
    AND   collector_name = 'running_jobs'
    AND   status = 'SUCCESS'
    UNION ALL
    SELECT MAX(collection_time)
    FROM v_running_jobs
    WHERE server_id = $1
) AS x";

    /// <summary>How long the Running Jobs read waits for the store's read lock before it says the store is busy (#11264).</summary>
    internal static readonly TimeSpan StoreBusyNoticeAfter = TimeSpan.FromMilliseconds(150);

    /// <summary>
    /// #11264: <see cref="OpenConnectionAsync()"/> for a read whose tab can say it is waiting. The store's read lock cannot be skipped
    /// (a write-lock holder such as archive or compaction reorganizes the file the read scans), so the read waits and calls
    /// <paramref name="onStoreBusy"/> once after <see cref="StoreBusyNoticeAfter"/>.
    /// </summary>
    private async Task<LockedConnection> OpenConnectionNoticingBusyStoreAsync(Action? onStoreBusy)
    {
        if (onStoreBusy is null)
        {
            return await OpenConnectionAsync(timer: null, CancellationToken.None, nameof(ReadRunningJobsAsync), "LocalDataService.RunningJobs.cs");
        }

        var timer = Helpers.QueryExecutionContext.CurrentPhases;
        /* #11847: this read passes no token of its own, so the scope's is the effective one for the wait, the open and the statements. */
        var token = ReadScope.Effective(CancellationToken.None);
        IDisposable? readLock;
        using (timer?.Measure(ReadPhaseTimer.LockWait))
        {
            readLock = _duckDb.TryAcquireReadLock(StoreBusyNoticeAfter, nameof(ReadRunningJobsAsync), "LocalDataService.RunningJobs.cs");
            if (readLock is null)
            {
                onStoreBusy();
                /* #11847: the wait behind the holder takes the refresh pass's scope, as OpenConnectionAsync's does. */
                readLock = _duckDb.AcquireReadLock(token, nameof(ReadRunningJobsAsync), "LocalDataService.RunningJobs.cs");
            }
        }

        try
        {
            using (timer?.Measure(ReadPhaseTimer.Open))
            {
                var connection = _duckDb.CreateConnection();
                await connection.OpenAsync(token);
                ConnectionOpened?.Invoke(connection);
                return new LockedConnection(connection, readLock, CommandCreated, token);
            }
        }
        catch
        {
            readLock.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The latest running-jobs snapshot, only while it is the collector's current answer. When none is listed because the last
    /// good collection is too old, <see cref="RunningJobsRead.LastGoodCollection"/> carries its time.
    /// <para>The collector writes no row when no job runs, so its latest SUCCESS run in <c>v_collection_log</c> decides: a run
    /// with no rows means nothing is running, unless a newer snapshot exists (log row not yet written). With no log row left
    /// (retention) the newest snapshot stands. Darling twin: <c>RunningJobsStatements.RunningJobsSql</c>.</para>
    /// <para>The snapshot must also pass the #1812 bound (<see cref="RunningJobsCurrency.Cutoff"/>), whatever the log says.</para>
    /// </summary>
    /// <param name="serverId">The server.</param>
    /// <param name="onStoreBusy">#11264: called once, on the reading thread, when the store's read lock is not free within
    /// <see cref="StoreBusyNoticeAfter"/>, so the tab can say it is waiting. The read still answers. Null just waits.</param>
    public async Task<RunningJobsRead> ReadRunningJobsAsync(int serverId, Action? onStoreBusy = null)
    {
        var cutoff = RunningJobsCurrency.Cutoff(DateTime.UtcNow, RunningJobsCadenceMinutes(serverId));
        using var connection = await OpenConnectionNoticingBusyStoreAsync(onStoreBusy);
        using var command = connection.CreateCommand();
        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of running_jobs.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var jobsRelation = await HotTableHasServerAsync(connection, "running_jobs", serverId) ? "running_jobs" : "v_running_jobs";
        command.CommandText = $@"
SELECT
    collection_time,
    job_name,
    job_id,
    job_enabled,
    start_time,
    current_duration_seconds,
    avg_duration_seconds,
    p95_duration_seconds,
    successful_run_count,
    is_running_long,
    percent_of_average
FROM {jobsRelation} AS j
WHERE server_id = $1
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM {jobsRelation}
    WHERE server_id = $1
)
AND   collection_time >= $2
AND   (
    NOT EXISTS
    (
        SELECT 1
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = 'running_jobs'
        AND   status = 'SUCCESS'
    )
    OR EXISTS
    (
        SELECT 1
        FROM
        (
            SELECT collection_time, rows_collected
            FROM v_collection_log
            WHERE server_id = $1
            AND   collector_name = 'running_jobs'
            AND   status = 'SUCCESS'
            ORDER BY collection_time DESC
            LIMIT 1
        ) AS last_run
        WHERE last_run.rows_collected IS NULL
        OR    last_run.rows_collected > 0
        OR    j.collection_time > last_run.collection_time
    )
)
ORDER BY current_duration_seconds DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });

        var items = new List<RunningJobRow>();
        using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                items.Add(MapRunningJobRow(reader));
            }
        }

        if (items.Count > 0)
        {
            return new RunningJobsRead(items, null);
        }

        /* Nothing listed: it reads as "not current" only when the collector's last good collection is older than the bound. A healthy
           collector that found no job logs a recent SUCCESS, so this stays null for it. */
        using var lastGood = connection.CreateCommand();
        lastGood.CommandText = RunningJobsLastGoodCollectionSql;
        lastGood.Parameters.Add(new DuckDBParameter { Value = serverId });
        var last = await lastGood.ExecuteScalarAsync();
        DateTime? lastGoodTime = last is null or DBNull ? null : Convert.ToDateTime(last);
        return new RunningJobsRead(items, RunningJobsCurrency.NotCurrentSince(lastGoodTime, cutoff));
    }

    private static RunningJobRow MapRunningJobRow(System.Data.Common.DbDataReader reader) => new()
    {
        CollectionTime = reader.GetDateTime(0),
        JobName = reader.GetString(1),
        JobId = reader.GetString(2),
        JobEnabled = reader.GetBoolean(3),
        StartTime = reader.GetDateTime(4),
        CurrentDurationSeconds = ToInt64(reader.GetValue(5)),
        AvgDurationSeconds = ToInt64(reader.GetValue(6)),
        P95DurationSeconds = ToInt64(reader.GetValue(7)),
        SuccessfulRunCount = ToInt64(reader.GetValue(8)),
        IsRunningLong = reader.GetBoolean(9),
        PercentOfAverage = reader.IsDBNull(10) ? null : Convert.ToDecimal(reader.GetValue(10))
    };

    /// <summary>The newest running-jobs snapshot at or before $3 (#13582), unless a later run up to $3 found no job. $1 server_id,
    /// $2 the oldest snapshot that still counts at $3, $3 the time.</summary>
    public const string RunningJobsAsOfSql = """
        SELECT
            j.collection_time,
            j.job_name,
            j.job_id,
            j.job_enabled,
            j.start_time,
            j.current_duration_seconds,
            j.avg_duration_seconds,
            j.p95_duration_seconds,
            j.successful_run_count,
            j.is_running_long,
            j.percent_of_average
        FROM v_running_jobs AS j
        WHERE j.server_id = $1
        AND   j.collection_time >= $2
        AND   j.collection_time <= $3
        AND   j.collection_time = (
            SELECT MAX(collection_time)
            FROM v_running_jobs
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
        )
        AND   NOT EXISTS
        (
            SELECT 1
            FROM v_collection_log AS r
            WHERE r.server_id = $1
            AND   r.collector_name = 'running_jobs'
            AND   r.status = 'SUCCESS'
            AND   r.rows_collected = 0
            AND   r.collection_time >= j.collection_time
            AND   r.collection_time >= $2
            AND   r.collection_time <= $3
        )
        ORDER BY j.current_duration_seconds DESC
        """;

    /// <summary>The newest good run in the range when it found no job: only that proves nothing was running (#13582). NULL when it found
    /// jobs, whose rows retention can have removed: the log is kept longer than the snapshots.</summary>
    public const string RunningJobsNoneFoundAsOfSql = """
        SELECT CASE WHEN MAX(CASE WHEN rows_collected = 0 THEN collection_time END) = MAX(collection_time) THEN MAX(collection_time) END
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = 'running_jobs'
        AND   status = 'SUCCESS'
        AND   collection_time >= $2
        AND   collection_time <= $3
        """;

    /// <summary>The jobs at a past time. With none, <see cref="NoneFoundAt"/> is the run that found none, or null when no run
    /// in the <see cref="Lookback"/> before that time proves it.</summary>
    public sealed record RunningJobsAsOfRead(List<RunningJobRow> Jobs, DateTime? NoneFoundAt, TimeSpan Lookback);

    /// <summary>The running jobs at <paramref name="asOfUtc"/>, within the #1812 bound of that time at the server's cadence.
    /// Darling twin: <c>DarlingJobReader.ReadRunningJobsAsOfAsync</c>.</summary>
    public async Task<RunningJobsAsOfRead> ReadRunningJobsAsOfAsync(int serverId, DateTime asOfUtc)
    {
        var lookback = asOfUtc - RunningJobsCurrency.Cutoff(asOfUtc, RunningJobsCadenceMinutes(serverId));
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = RunningJobsAsOfSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        AddAsOf(command, asOfUtc, lookback);

        var items = new List<RunningJobRow>();
        using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                items.Add(MapRunningJobRow(reader));
            }
        }

        if (items.Count > 0)
        {
            return new RunningJobsAsOfRead(items, null, lookback);
        }

        using var looked = connection.CreateCommand();
        looked.CommandText = RunningJobsNoneFoundAsOfSql;
        looked.Parameters.Add(new DuckDBParameter { Value = serverId });
        AddAsOf(looked, asOfUtc, lookback);
        var last = await looked.ExecuteScalarAsync();
        return new RunningJobsAsOfRead(items, last is null or DBNull ? null : Convert.ToDateTime(last), lookback);
    }

    /// <summary>
    /// The newest running_jobs snapshot time for a server, or null when the store holds none (the #1812 freshness input). Reads the
    /// archive-aware view because the newest snapshot can live only in parquet, and a stale archived snapshot must read as stale, not absent.
    /// </summary>
    public async Task<DateTime?> GetLatestRunningJobsSnapshotTimeAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of running_jobs.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var jobsRelation = await HotTableHasServerAsync(connection, "running_jobs", serverId) ? "running_jobs" : "v_running_jobs";
        command.CommandText = $"SELECT MAX(collection_time) FROM {jobsRelation} WHERE server_id = $1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var result = await command.ExecuteScalarAsync();
        return result is null or DBNull ? null : Convert.ToDateTime(result);
    }

    /// <summary>Whether a good running_jobs run after <paramref name="sinceUtc"/> found no job. Such a run writes no snapshot, only its
    /// log line. Darling twin: <c>DarlingAlertReadAdapter.RunningJobsNoneFoundSinceSql</c>.</summary>
    public Task<bool> FoundNoRunningJobSinceAsync(int serverId, DateTime sinceUtc)
    {
        /* #7256: the view opens every Parquet file of the table, and every alert check of a server reads this. */
        return ReadWindowSkippingEmptyArchiveAsync("collection_log", "collection_time", sinceUtc, ReadAsync, CancellationToken.None);

        async Task<bool> ReadAsync(string relation)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = $"""
                SELECT MAX(collection_time)
                FROM {relation}
                WHERE server_id = $1
                AND   collector_name = 'running_jobs'
                AND   status = 'SUCCESS'
                AND   rows_collected = 0
                AND   collection_time > $2
                """;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = sinceUtc });
            return await command.ExecuteScalarAsync() is not (null or DBNull);
        }
    }

    /// <summary>
    /// Running jobs over multiplier x their average duration. That arm skips jobs averaging under a minute.
    /// <para><c>start_time</c> is the monitored server's clock, so its UTC offset is projected beside it, never
    /// <c>COALESCE(..., 0)</c>: <c>PerformanceMonitor.Notifications.AlertTimestamp</c> renders an absent offset as server-clock
    /// time, not UTC. Each <c>UtcOffsetMinutes</c> is the offset in force at <c>start_time</c>, by the newest properties row's
    /// <c>time_zone_id</c> (#4821). Same projection as Darling's <c>AnomalousJobsSql</c>.</para>
    /// <para>#10165: <paramref name="maxMinutes"/> above 0 (0 is off) also returns a job running at least that long with a
    /// successful run in the last 30 days. It tests <c>successful_run_count</c>, not the average, which truncates to 0 for a
    /// sub-second job. Such a job has a NULL <c>percent_of_average</c>, so the ORDER BY says NULLS LAST.</para>
    /// <para>No LIMIT: the alert states how many jobs are slow and skips the muted ones.</para>
    /// </summary>
    public async Task<List<AnomalousJobInfo>> GetAnomalousJobsAsync(int serverId, int multiplier, int maxMinutes = 0)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var thresholdPercent = (decimal)(multiplier * 100);

        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of running_jobs.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var jobsRelation = await HotTableHasServerAsync(connection, "running_jobs", serverId) ? "running_jobs" : "v_running_jobs";
        /* The same for the svr join: its "newest row with an offset" read is unbounded too (ServerPropertiesWithOffsetRelation). */
        var propertiesRelation = await ServerPropertiesWithOffsetRelationAsync(connection, serverId);

        command.CommandText = $@"
SELECT
    job_name,
    job_id,
    current_duration_seconds,
    avg_duration_seconds,
    p95_duration_seconds,
    percent_of_average,
    start_time,
    svr.utc_offset_minutes,
    svr.time_zone_id
FROM {jobsRelation}
LEFT JOIN
(
    SELECT utc_offset_minutes, time_zone_id
    FROM {propertiesRelation}
    WHERE server_id = $1
    AND   utc_offset_minutes IS NOT NULL
    ORDER BY collection_time DESC
    LIMIT 1
) AS svr
  ON 1 = 1
WHERE server_id = $1
AND collection_time = (SELECT MAX(collection_time) FROM {jobsRelation} WHERE server_id = $1)
AND (
        (avg_duration_seconds >= 60 AND percent_of_average >= $2)
     OR ($3 > 0 AND successful_run_count > 0 AND current_duration_seconds >= $3 * 60)
)
ORDER BY percent_of_average DESC NULLS LAST, current_duration_seconds DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = thresholdPercent });
        command.Parameters.Add(new DuckDBParameter { Value = maxMinutes });

        var items = new List<AnomalousJobInfo>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new AnomalousJobInfo
            {
                JobName = reader.GetString(0),
                JobId = reader.GetString(1),
                CurrentDurationSeconds = ToInt64(reader.GetValue(2)),
                AvgDurationSeconds = ToInt64(reader.GetValue(3)),
                P95DurationSeconds = ToInt64(reader.GetValue(4)),
                PercentOfAverage = reader.IsDBNull(5) ? null : Convert.ToDecimal(reader.GetValue(5)),
                StartTime = reader.GetDateTime(6),
                UtcOffsetMinutes = OffsetInForceAt(reader, 7, 8, reader.GetDateTime(6))
            });
        }

        return items;
    }

    /// <summary>
    /// The UTC offset in force on the monitored server at <paramref name="startTime"/> (#4821), so a winter job's start carries the winter
    /// offset even when the newest properties row was collected in summer. The clock follows the zone the newest row carries (SQL Server 2022+)
    /// and keeps that row's fixed offset otherwise. A NULL offset stays NULL, never 0, so the alert renders an unconverted server-clock instant.
    /// </summary>
    private static int? OffsetInForceAt(System.Data.Common.DbDataReader reader, int offsetOrdinal, int zoneOrdinal, DateTime startTime)
    {
        if (reader.IsDBNull(offsetOrdinal))
        {
            return null;
        }

        var newestOffset = Convert.ToInt32(reader.GetValue(offsetOrdinal));
        var clock = ServerClock.Resolve(reader.IsDBNull(zoneOrdinal) ? null : reader.GetString(zoneOrdinal), newestOffset);
        return (int)Math.Round((startTime - clock.ToUtc(startTime)).TotalMinutes);
    }
}

/* FailedJobInfo and AnomalousJobInfo moved to PerformanceMonitor.Alerting (Phase-5 A0);
   the bare names resolve through the global using aliases in GlobalUsings.cs. */

public class RunningJobRow
{
    public DateTime CollectionTime { get; set; }
    public string JobName { get; set; } = "";
    public string JobId { get; set; } = "";
    public bool JobEnabled { get; set; }
    public DateTime StartTime { get; set; }
    public long CurrentDurationSeconds { get; set; }
    public long AvgDurationSeconds { get; set; }
    public long P95DurationSeconds { get; set; }
    public long SuccessfulRunCount { get; set; }
    public bool IsRunningLong { get; set; }
    public decimal? PercentOfAverage { get; set; }

    /// <summary>The job's start time. <c>running_jobs.start_time</c> is msdb Agent's <c>start_execution_date</c>, the monitored instance's own
    /// clock (the collector takes the running duration as <c>DATEDIFF(SECOND, ja.start_execution_date, GETDATE())</c>), so it renders through
    /// <see cref="ServerTimeHelper.FormatServerClock"/> and honours the Server / Local / UTC display preference.</summary>
    public string StartTimeLocal => ServerTimeHelper.FormatServerClock(StartTime);

    /// <summary>#4966: when the snapshot this row belongs to was collected, to the second, in the display zone. The grid draws only the newest
    /// snapshot, so this tells a stale grid from a fresh one. <c>collection_time</c> is the collector's UTC stamp, so it is worded from the
    /// instant (<see cref="ServerTimeHelper.FormatServerTime(DateTime, string)"/>), unlike <see cref="StartTimeLocal"/>. Sorts by <see cref="CollectionTime"/>.</summary>
    public string CollectionTimeLocal => ServerTimeHelper.FormatServerTime(CollectionTime);

    public string CurrentDurationFormatted => FormatDuration(CurrentDurationSeconds);
    public string AvgDurationFormatted => FormatDuration(AvgDurationSeconds);
    public string P95DurationFormatted => FormatDuration(P95DurationSeconds);

    public string PercentOfAverageFormatted => PercentOfAverage.HasValue
        ? $"{PercentOfAverage:F0}%"
        : "N/A";

    public string RunningLongDisplay => IsRunningLong ? "Yes" : "";

    private static string FormatDuration(long seconds)
    {
        if (seconds < 60) return $"{seconds}s";
        if (seconds < 3600) return $"{seconds / 60}m {seconds % 60}s";
        return $"{seconds / 3600}h {(seconds % 3600) / 60}m";
    }
}
