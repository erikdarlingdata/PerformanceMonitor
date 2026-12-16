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
    /// The running jobs, and when they are not current the time of the last good collection. <see cref="LastGoodCollection"/> is
    /// set only when <see cref="Jobs"/> is empty because the collector's last good collection is older than the freshness bound
    /// (#1812), so a tab or tool can say collection is not current instead of "no jobs are running".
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
    /// #11264: <see cref="OpenConnectionAsync()"/> for a read whose tab can say it is waiting. The store's read lock cannot be skipped: a
    /// holder of the write lock (archive, compaction, a file move) reorganizes the file the read scans. So the read still waits for it, but
    /// calls <paramref name="onStoreBusy"/> once after <see cref="StoreBusyNoticeAfter"/>, and the tab no longer shows nothing for the hold.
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
    /// Gets the latest snapshot of running jobs for a server, and only while that snapshot is the
    /// collector's CURRENT answer. When no job is listed because the collector's last good collection is older than the freshness
    /// bound, <see cref="RunningJobsRead.LastGoodCollection"/> carries its time, so a tab or tool can say so.
    /// <para>The collector writes no row when no job is running, so "the newest snapshot ever written"
    /// can be weeks old: the tab then listed a job that ended days ago as running now. The collector's own
    /// latest SUCCESSFUL run (<c>v_collection_log</c>, which records a SUCCESS with zero rows for a run that
    /// found nothing) decides: a run that stored rows means the newest snapshot is that run's, and a run that
    /// stored none means nothing is running, unless a snapshot newer than that log row exists (a run whose
    /// rows are stored but whose log row is not written yet). A store with no such log row (retention) keeps
    /// the newest snapshot, as before. Darling's twin is <c>ViewerDataService.RunningJobsSql</c>.</para>
    /// <para>The snapshot must also be recent: one older than the alert read's #1812 bound (<see cref="RunningJobsCurrency.Cutoff"/>,
    /// three missed cycles at the effective running_jobs cadence) is not listed, whatever the log says. Without that, a server that
    /// went offline while a job ran (only failed runs after it), a lost msdb login or a collector switched off left the job reading
    /// as running for days.</para>
    /// </summary>
    /// <param name="serverId">The server.</param>
    /// <param name="onStoreBusy">#11264: called once, on the reading thread, when the store's read lock is not free within
    /// <see cref="StoreBusyNoticeAfter"/>, that is while a write-lock holder (an archive, a retention delete, a store write of a
    /// collector) has the store. The read goes on waiting for the lock and still answers when it gets it. The tab uses the call to say at
    /// once that it is waiting, instead of showing an empty grid for the whole hold. Null waits for the lock as every other read does.</param>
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
                items.Add(new RunningJobRow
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
                });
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

    /// <summary>
    /// The newest running_jobs snapshot time for a server, or null when the store holds none — the
    /// #1812 freshness input. Reads the archive-aware view deliberately: after the 512 MB reset the
    /// newest snapshot can live only in parquet, and a stale-but-archived snapshot must read as STALE
    /// (its true age), not as absent.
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

    /// <summary>
    /// Gets running jobs that exceed the anomaly threshold (multiplier x average duration).
    /// Excludes jobs with avg &lt; 60s to avoid noise from very short jobs.
    /// <para><c>start_time</c> is the monitored server's own clock, so the server's collected UTC offset
    /// is projected beside it — deliberately NOT <c>COALESCE(..., 0)</c>: the alert body renders an absent
    /// offset as an explicitly unconverted server-clock instant rather than as UTC (see
    /// <c>PerformanceMonitor.Notifications.AlertTimestamp</c>). The newest properties row's
    /// <c>time_zone_id</c> rides beside it (#4821), and each job's <c>UtcOffsetMinutes</c> is the offset in
    /// force at that job's <c>start_time</c>: a job that started before the last daylight-saving change is not
    /// stated an hour off. Same projection as Darling's <c>AnomalousJobsSql</c>, which is the parity this read
    /// is held to.</para>
    /// <para>#10165: <paramref name="maxMinutes"/> above zero also returns a job whose current run is at least that many minutes, provided it
    /// has a successful run in the last 30 days (<c>successful_run_count</c> above zero), so a job that never ends is not caught. 0 is off. The test is the
    /// count and not the average, because the average is a truncated integer and a job whose runs take under a second has an average of 0.
    /// <c>percent_of_average</c> is NULL when the average is not above 0 (RunningJobsCollector), so such a job returns a NULL percent and the ORDER BY says NULLS LAST.</para>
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
ORDER BY percent_of_average DESC NULLS LAST, current_duration_seconds DESC
LIMIT 5";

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
    /// The UTC offset that was in force on the monitored server at <paramref name="startTime"/> (#4821), so
    /// <c>AnomalousJobInfo.StartTimeUtc</c> and the alert's "Started" label state a winter job's start with the
    /// winter offset even when the newest properties row was collected in summer. The clock follows the zone
    /// the newest row carries (SQL Server 2022 and later) and keeps that row's fixed offset otherwise. A NULL
    /// offset stays NULL, never 0: no properties row means the alert renders the start as an explicitly
    /// unconverted server-clock instant rather than as UTC.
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

    /// <summary>The job's start time. <c>running_jobs.start_time</c> is msdb Agent's
    /// <c>start_execution_date</c> — the monitored instance's own clock, which the collector confirms
    /// by taking its running duration as <c>DATEDIFF(SECOND, ja.start_execution_date, GETDATE())</c> —
    /// so it renders through <see cref="ServerTimeHelper.FormatServerClock"/> like every other
    /// server-clock stamp, and honours the Server / Local / UTC display preference the rest of the app
    /// honours.</summary>
    public string StartTimeLocal => ServerTimeHelper.FormatServerClock(StartTime);

    /// <summary>#4966: when the snapshot this row belongs to was collected, to the second, in the display zone. The Running Jobs
    /// grid draws only the newest snapshot, so this is what tells a stale grid from a fresh one. <c>collection_time</c> is the
    /// collector's own UTC stamp, so it is worded from the instant (<see cref="ServerTimeHelper.FormatServerTime(DateTime, string)"/>,
    /// like the Automatic Tuning grid's Collected column), unlike <see cref="StartTimeLocal"/>, which is the server's wall clock.
    /// The column sorts by <see cref="CollectionTime"/>.</summary>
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
