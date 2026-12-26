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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The Running Jobs grid's read, Lite's <c>ReadRunningJobsAsync</c> on Postgres: the latest snapshot only.
    /// <para>A run with no job running writes no row, so the newest row can be weeks old. The latest successful run in
    /// <c>collection_log</c> decides: if it stored no rows, nothing is running unless a newer snapshot exists. No log row
    /// keeps the newest snapshot. Same text as <c>DarlingJobReader.RunningJobsSql</c> and Lite's read.</para>
    /// <para>The <c>$2</c> bound (<see cref="PerformanceMonitor.Alerting.RunningJobsCurrency.Cutoff"/>, #1812) stops an
    /// offline server or switched-off collector leaving a job reading as running.</para>
    /// $1 server_id, $2 the oldest collection time still current (naive UTC).
    /// </summary>
    public const string RunningJobsSql = """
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
        FROM v_running_jobs
        WHERE server_id = $1
        AND   collection_time = (
            SELECT MAX(collection_time)
            FROM v_running_jobs
            WHERE server_id = $1
        )
        AND   collection_time >= $2
        AND   (
            NOT EXISTS
            (
                SELECT 1
                FROM collection_log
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
                    FROM collection_log
                    WHERE server_id = $1
                    AND   collector_name = 'running_jobs'
                    AND   status = 'SUCCESS'
                    ORDER BY collection_time DESC
                    LIMIT 1
                ) AS last_run
                WHERE last_run.rows_collected IS NULL
                OR    last_run.rows_collected > 0
                OR    v_running_jobs.collection_time > last_run.collection_time
            )
        )
        ORDER BY current_duration_seconds DESC
        """;

    /// <summary>
    /// The msdb-access warning: the latest running_jobs run status from the store, because the viewer never touches the
    /// monitored server. The banner shows on PERMISSIONS or ERROR.
    /// $1 server_id.
    /// </summary>
    public const string RunningJobsCollectorStatusSql = """
        SELECT status
        FROM collection_log
        WHERE server_id = $1
        AND   collector_name = 'running_jobs'
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>The newest collection time for the running_jobs collector: its latest SUCCESS run (a run that found nothing logs
    /// SUCCESS with zero rows) or its newest snapshot, whichever is later. The same text as the MCP tool's
    /// <c>DarlingJobReader.RunningJobsLastGoodCollectionSql</c>. $1 server_id.</summary>
    public const string RunningJobsLastGoodCollectionSql = """
        SELECT MAX(t)
        FROM
        (
            SELECT MAX(collection_time) AS t
            FROM collection_log
            WHERE server_id = $1
            AND   collector_name = 'running_jobs'
            AND   status = 'SUCCESS'
            UNION ALL
            SELECT MAX(collection_time)
            FROM v_running_jobs
            WHERE server_id = $1
        ) AS x
        """;

    /// <summary>The latest snapshot of running jobs for one server (latest collection_time only), while it is current.</summary>
    public async Task<List<RunningJobRow>> GetRunningJobsAsync(int serverId, CancellationToken cancellationToken = default)
        => (await ReadRunningJobsAsync(serverId, cancellationToken)).Jobs;

    /// <summary>
    /// <see cref="GetRunningJobsAsync"/> with the not-current verdict: when no job is listed because the collector's last good collection is older than
    /// the freshness bound (the alert read's #1812 rule at this server's effective running_jobs cadence: per-server override, else fleet, else shipped default),
    /// <see cref="RunningJobsRead.LastGoodCollection"/> carries its time. A schedule read that fails leaves the shipped cadence.
    /// </summary>
    public async Task<RunningJobsRead> ReadRunningJobsAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var overrides = await ReadScheduleOverridesForHealthAsync(cancellationToken);
        var cadence = CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes("running_jobs", serverId, overrides) ?? 5;
        var cutoff = DateTime.SpecifyKind(PerformanceMonitor.Alerting.RunningJobsCurrency.Cutoff(DateTime.UtcNow, cadence), DateTimeKind.Unspecified);
        var items = await ReadRunningJobRowsAsync(serverId, cutoff, cancellationToken);
        if (items.Count > 0)
        {
            return new RunningJobsRead(items, null);
        }

        /* Nothing listed: it reads as "not current" only when the collector's last good collection is older than the bound. A healthy
           collector that found no job logs a recent SUCCESS, so this stays null for it. The rows read is finished (its command and
           connection released) before this one opens, so one call holds one connection. */
        await using var lastGood = _dataSource.CreateCommand(RunningJobsLastGoodCollectionSql);
        lastGood.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        lastGood.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        var last = await lastGood.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
        DateTime? lastGoodTime = last is DateTime t ? DateTime.SpecifyKind(t, DateTimeKind.Utc) : null;
        return new RunningJobsRead(items, PerformanceMonitor.Alerting.RunningJobsCurrency.NotCurrentSince(lastGoodTime, cutoff));
    }

    private async Task<List<RunningJobRow>> ReadRunningJobRowsAsync(int serverId, DateTime cutoff, CancellationToken cancellationToken)
    {
        var items = new List<RunningJobRow>();

        await using var command = _dataSource.CreateCommand(RunningJobsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new RunningJobRow
            {
                CollectionTime = reader.GetDateTime(0),
                JobName = reader.GetString(1),
                JobId = reader.GetString(2),
                JobEnabled = reader.GetBoolean(3),
                StartTime = reader.GetDateTime(4),
                CurrentDurationSeconds = reader.GetInt64(5),
                AvgDurationSeconds = reader.GetInt64(6),
                P95DurationSeconds = reader.GetInt64(7),
                SuccessfulRunCount = reader.GetInt64(8),
                IsRunningLong = reader.GetBoolean(9),
                PercentOfAverage = reader.IsDBNull(10) ? null : reader.GetDecimal(10)
            });
        }

        return items;
    }

    /// <summary>
    /// The running_jobs collector's most recent run status (SUCCESS / PERMISSIONS / ERROR), or null
    /// when it has never run for this server. Feeds the Running Jobs tab's msdb-access banner.
    /// </summary>
    public async Task<string?> GetLatestRunningJobsCollectorStatusAsync(int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(RunningJobsCollectorStatusSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        var result = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
        return result as string;
    }

    /// <summary>
    /// When one collector last ran for a server, plus that server's last and first collection (the third feeds the
    /// first-run grace). A copy of the service's <c>DarlingRuntimePrecondition.CollectorLastRunSql</c>, held equal by a
    /// test. A null column means no such <c>collection_log</c> row.
    /// <para>No time predicate, so a run-once-at-load collector counts. The first collection is an ordered read, not
    /// <c>MIN</c>, so it can stop in the oldest, likely compressed, chunk. A never-run collector scans all history, so the
    /// viewer reads only for an empty surface.</para>
    /// $1 server_id, $2 collector.
    /// </summary>
    public const string CollectorLastRunSql = $"""
        SELECT (
                   SELECT collection_time
                   FROM collection_log
                   WHERE server_id = $1
                   AND   collector_name = $2
                   ORDER BY collection_time DESC
                   LIMIT 1
               ) AS collector_last_run,
               (
                   SELECT MAX(collection_time)
                   FROM collection_log
                   WHERE server_id = $1
                   AND   {CollectionCycleRow.NotCycleRowSql}
               ) AS server_last_collected,
               (
                   SELECT collection_time
                   FROM collection_log
                   WHERE server_id = $1
                   AND   {CollectionCycleRow.NotCycleRowSql}
                   ORDER BY collection_time ASC
                   LIMIT 1
               ) AS server_first_collected
        """;

    /// <summary>
    /// When one collector last ran for one server, and when that server last and first collected anything (see
    /// <see cref="CollectorLastRunSql"/>). Each is null where there is no such row.
    /// </summary>
    public async Task<(DateTime? CollectorLastRunUtc, DateTime? ServerLastCollectedUtc, DateTime? ServerFirstCollectedUtc)> GetCollectorLastRunAsync(
        int serverId, string collectorName, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(CollectorLastRunSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collectorName });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));

        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, null, null);
        }

        return CollectorRuntimePrecondition.CollectorLastRunFrom(reader);
    }

    /// <summary>Why a collector did not ask its source at the end of a range, or null when it did (#13242).</summary>
    public Task<string?> GetDidNotLookReasonAsync(int serverId, string collectorName, DateTime endUtc, CancellationToken cancellationToken = default) =>
        CollectorOutcomeStatements.DidNotLookReasonAsync(
            _dataSource, serverId, collectorName, endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));

    /// <summary>Why the cloud events of a SQL Server can end before the range does, or null when they were read (#13242).</summary>
    public Task<string?> GetCloudEventsStoppedReasonAsync(DarlingServer server, DateTime endUtc, CancellationToken cancellationToken = default) =>
        CollectorOutcomeStatements.StoppedReasonAsync(
            _dataSource, server.ServerId, "instance_cloud_events", endUtc,
            server.IsAzureSql ? server.HasAzureResourceId ? null : "No Azure resource id is set."
                : server.IsCloudSql && !server.HasGoogleResourceName ? "No Google resource name is set." : null,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));

    /// <summary>
    /// The latest run's status, explanation and time for one collector and server, or all null when it has no run (#6861), from
    /// <see cref="CollectorOutcomeStatements.LatestCollectorOutcomeSql"/>, the statement the service's get_* tools read for their <c>precondition</c> answer.
    /// The tab note for a collector that recorded a named skip such as PERMISSIONS is built from it.
    /// </summary>
    public async Task<(string? Status, string? ErrorMessage, DateTime? ObservedUtc)> GetLatestCollectorOutcomeAsync(
        int serverId, string collectorName, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(CollectorOutcomeStatements.LatestCollectorOutcomeSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collectorName });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));

        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, null, null);
        }

        return (
            reader.IsDBNull(0) ? null : reader.GetString(0),
            reader.IsDBNull(1) ? null : reader.GetString(1),
            reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
    }
}

/// <summary>
/// One row of the Running Jobs grid, copied from Lite's <c>RunningJobRow</c>.
/// <para><see cref="StartTimeLocal"/> is msdb Agent's local clock and converts through
/// <see cref="ViewerDataService.FormatServerClock"/>. <see cref="CollectionTime"/> is naive UTC and converts through
/// <see cref="ViewerTimeHelper.ForDisplay"/>. Using that on the start time applies the offset twice.</para>
/// </summary>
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

    public string StartTimeLocal => ViewerDataService.FormatServerClock(StartTime);

    /// <summary><see cref="CollectionTime"/> (naive UTC) in the display zone, to the second; the "Collected" column sorts by <see cref="CollectionTime"/>.</summary>
    public string CollectionTimeLocal => HistoryTime.CollectionLocal(CollectionTime);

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

/// <summary>The running jobs, and the time of the collector's last good collection when no job is listed because that is older
/// than the freshness bound (null otherwise). See <see cref="ViewerDataService.ReadRunningJobsAsync"/>.</summary>
public sealed record RunningJobsRead(List<RunningJobRow> Jobs, DateTime? LastGoodCollection);
