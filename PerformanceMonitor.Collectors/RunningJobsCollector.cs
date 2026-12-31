/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Currently running SQL Agent jobs with p95 duration comparison over the last 30 days of successful outcomes. Extracted
/// verbatim from Lite's RemoteCollectorService.RunningJobs.cs. running_jobs is the one table without a collection_id
/// (<see cref="IncludesCollectionId"/> is false).
/// </summary>
public sealed class RunningJobsCollector : CollectorDefinitionBase<RunningJobsCollector.Row>
{
    public static RunningJobsCollector Instance { get; } = new();

    private RunningJobsCollector()
    {
    }

    public readonly record struct Row(
        string JobName,
        string JobId,
        bool JobEnabled,
        DateTime StartTime,
        long CurrentDurationSeconds,
        long AvgDurationSeconds,
        long P95DurationSeconds,
        long SuccessfulRunCount,
        bool IsRunningLong,
        decimal? PercentOfAverage);

    private const string QueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

/* #13489: the UTC offset now, to the quarter hour so two clock reads either side of a minute do not move it. */
DECLARE @offset_now integer = CONVERT(integer, ROUND(DATEDIFF(SECOND, GETUTCDATE(), GETDATE()) / 900.0, 0)) * 15;

/* #13489: the server's zone name where the engine can say it (2022, Managed Instance) and convert it, else NULL. */
DECLARE @time_zone_id nvarchar(128) = NULL;

IF CONVERT(integer, SERVERPROPERTY(N'ProductMajorVersion')) >= 16
OR CONVERT(integer, SERVERPROPERTY(N'EngineEdition')) = 8
BEGIN
    BEGIN TRY
        EXEC sys.sp_executesql
            N'SELECT /* PerformanceMonitorLite */ @tz = CURRENT_TIMEZONE_ID();',
            N'@tz nvarchar(128) OUTPUT', @tz = @time_zone_id OUTPUT;

        IF NOT EXISTS (SELECT 1 FROM sys.time_zone_info AS z WHERE z.name = @time_zone_id)
            SET @time_zone_id = NULL;
    END TRY
    BEGIN CATCH
        SET @time_zone_id = NULL;
    END CATCH;
END;

WITH
    running_jobs AS
(
    SELECT
        job_name = j.name,
        job_id = CONVERT(varchar(36), j.job_id),
        job_enabled = j.enabled,
        start_time = ja.start_execution_date,
        current_duration_seconds =
            DATEDIFF(SECOND, ja.start_execution_date, GETDATE())
    FROM msdb.dbo.sysjobactivity AS ja
    JOIN msdb.dbo.sysjobs AS j
      ON j.job_id = ja.job_id
    JOIN msdb.dbo.syssessions AS s
      ON s.session_id = ja.session_id
    WHERE ja.start_execution_date IS NOT NULL
    AND   ja.stop_execution_date IS NULL
    AND   s.agent_start_date =
    (
        SELECT
            MAX(s2.agent_start_date)
        FROM msdb.dbo.syssessions AS s2
    )
),
    job_history_raw AS
(
    SELECT
        job_id = CONVERT(varchar(36), jh.job_id),
        duration_seconds =
            (jh.run_duration / 10000) * 3600 +
            ((jh.run_duration / 100) % 100) * 60 +
            (jh.run_duration % 100),
        p95_duration_seconds =
            CONVERT(bigint,
                PERCENTILE_CONT(0.95) WITHIN GROUP
                (
                    ORDER BY
                        (jh.run_duration / 10000) * 3600 +
                        ((jh.run_duration / 100) % 100) * 60 +
                        (jh.run_duration % 100)
                ) OVER
                (
                    PARTITION BY
                        jh.job_id
                )
            )
    FROM msdb.dbo.sysjobhistory AS jh
    WHERE jh.step_id = 0
    AND   jh.run_status = 1
    AND   jh.run_date >= CONVERT(integer, CONVERT(varchar(8), DATEADD(DAY, -30, GETDATE()), 112))
),
    job_history_stats AS
(
    SELECT
        job_id = jhr.job_id,
        avg_duration_seconds = AVG(jhr.duration_seconds),
        p95_duration_seconds = MAX(jhr.p95_duration_seconds),
        successful_run_count = COUNT_BIG(*)
    FROM job_history_raw AS jhr
    GROUP BY
        jhr.job_id
)
SELECT /* PerformanceMonitorLite */
    rj.job_name,
    rj.job_id,
    rj.job_enabled,
    rj.start_time,
    rj.current_duration_seconds,
    avg_duration_seconds = ISNULL(jhs.avg_duration_seconds, 0),
    p95_duration_seconds = ISNULL(jhs.p95_duration_seconds, 0),
    successful_run_count = ISNULL(jhs.successful_run_count, 0),
    is_running_long =
        CASE
            WHEN jhs.p95_duration_seconds > 0
            AND  rj.current_duration_seconds > jhs.p95_duration_seconds
            THEN CONVERT(bit, 1)
            ELSE CONVERT(bit, 0)
        END,
    percent_of_average =
        CASE
            WHEN jhs.avg_duration_seconds > 0
            THEN CONVERT(decimal(10,1), rj.current_duration_seconds * 100.0 / jhs.avg_duration_seconds)
            ELSE NULL
        END,
    utc_offset_now = @offset_now,
    utc_offset_at_start =
        CASE
            /* A start in the repeated autumn hour reads as its first pass, so the current offset is kept where it fits. */
            WHEN rj.current_duration_seconds >= 0
            AND  DATEPART(TZOFFSET, TODATETIMEOFFSET(rj.start_time, @offset_now) AT TIME ZONE @time_zone_id) = @offset_now
            THEN @offset_now
            WHEN @time_zone_id IS NOT NULL
            THEN DATEPART(TZOFFSET, CONVERT(datetime2(0), rj.start_time) AT TIME ZONE @time_zone_id)
        END
FROM running_jobs AS rj
LEFT JOIN job_history_stats AS jhs
  ON jhs.job_id = rj.job_id
ORDER BY
    rj.current_duration_seconds DESC
OPTION(RECOMPILE);";

    public override string Name => "running_jobs";

    public override string TargetTable => "running_jobs";

    /// <summary>running_jobs is keyed by (collection_time, server) alone — no collection_id.</summary>
    public override bool IncludesCollectionId => false;

    /// <summary>
    /// Azure SQL Database has no SQL Agent (the msdb reference raises "not supported in this version of SQL Server"). AWS RDS
    /// blocks <c>msdb.dbo.syssessions</c> even for the master login. Managed Instance has Agent. A login without msdb access is
    /// NOT skipped (#2559): the denial lands as PERMISSIONS (error 916), see <see cref="CollectorTargetInfo.HasMsdbAccess"/>.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        !target.IsAzureSqlDb && !target.IsAwsRds;

    /// <summary>#13489: the UTC offset each running job started under, kept from the first run that saw it, and the last run
    /// (<see cref="LastRun"/>) as an entry of the same form.</summary>
    internal const string StartOffsetsStateKey = "running_jobs.start_offsets";

    /// <summary>The name of the last run's entry. No job has it: a job's name starts with its GUID.</summary>
    private const string LastRunEntry = "run@";

    /// <summary>How far the host's clock and the server's may be apart. Two possible starts are 30 or 60 minutes apart, so with
    /// <see cref="LastRunLife"/> this stays under the smaller of the two at the default interval.</summary>
    private static readonly TimeSpan ClockSlack = TimeSpan.FromMinutes(5);

    /// <summary>How old the kept last run may get before a run that changes nothing else writes it again, so an idle server
    /// costs no state write per run. An older time only rules out less.</summary>
    private static readonly TimeSpan LastRunLife = TimeSpan.FromMinutes(15);

    /// <summary>A run that read the job list: when (host clock, UTC), and the newest UTC offset seen by then.</summary>
    private readonly record struct LastRun(DateTime AtUtc, int Offset);

    public override IReadOnlyList<string> StateKeys { get; } = new[] { StartOffsetsStateKey };

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("job_name", CollectorColumnType.Varchar),
        new CollectorColumn("job_id", CollectorColumnType.Varchar),
        new CollectorColumn("job_enabled", CollectorColumnType.Boolean),
        new CollectorColumn("start_time", CollectorColumnType.Timestamp),
        new CollectorColumn("current_duration_seconds", CollectorColumnType.BigInt),
        new CollectorColumn("avg_duration_seconds", CollectorColumnType.BigInt),
        new CollectorColumn("p95_duration_seconds", CollectorColumnType.BigInt),
        new CollectorColumn("successful_run_count", CollectorColumnType.BigInt),
        new CollectorColumn("is_running_long", CollectorColumnType.Boolean),
        new CollectorColumn("percent_of_average", CollectorColumnType.Decimal, 10, 1),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();
        var (known, knownText, lastRun) = ParseState(context.State.GetValueOrDefault(StartOffsetsStateKey));
        var seen = new StringBuilder();
        var newestOffset = lastRun?.Offset;

        while (await reader.ReadAsync(cancellationToken))
        {
            var row = new Row(
                reader.GetString(0),
                reader.GetString(1),
                Convert.ToBoolean(reader.GetValue(2), CultureInfo.InvariantCulture),
                reader.GetDateTime(3),
                Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture),
                Convert.ToInt64(reader.GetValue(5), CultureInfo.InvariantCulture),
                Convert.ToInt64(reader.GetValue(6), CultureInfo.InvariantCulture),
                Convert.ToInt64(reader.GetValue(7), CultureInfo.InvariantCulture),
                Convert.ToBoolean(reader.GetValue(8), CultureInfo.InvariantCulture),
                reader.IsDBNull(9) ? null : Convert.ToDecimal(reader.GetValue(9), CultureInfo.InvariantCulture));

            /* #13489: start_time is the server's local clock, so the seconds since it are off by the change in the UTC offset.
               The offset at the start is the one the first run that saw this job kept, else OffsetAtStart works it out. */
            var offsetNow = Convert.ToInt32(reader.GetValue(10), CultureInfo.InvariantCulture);
            newestOffset = offsetNow;
            var key = row.JobId + "@" + row.StartTime.Ticks.ToString(CultureInfo.InvariantCulture);
            var offsetAtStart = known.TryGetValue(key, out var first) ? first
                : OffsetAtStart(row, offsetNow, reader.IsDBNull(11) ? null : Convert.ToInt32(reader.GetValue(11), CultureInfo.InvariantCulture), lastRun);
            seen.Append(key).Append('=').Append(offsetAtStart.ToString(CultureInfo.InvariantCulture)).Append(';');
            rows.Add(Corrected(row, (offsetAtStart - offsetNow) * 60L));
        }

        var jobs = seen.ToString();
        var age = context.CollectionTime - lastRun?.AtUtc;
        if (jobs != knownText || newestOffset != lastRun?.Offset || age < TimeSpan.Zero || age >= LastRunLife)
        {
            context.PendingState[StartOffsetsStateKey] = newestOffset is { } offset
                ? string.Create(CultureInfo.InvariantCulture, $"{LastRunEntry}{context.CollectionTime.Ticks}={offset};{jobs}")
                : jobs;
        }

        return rows;
    }

    /// <summary>
    /// The UTC offset a job started under that no run has kept. The last run did not see the job, so it started after that run, and
    /// not later than now. When only one of today's offset and the last run's puts the start there, that one is it. Else the zone's
    /// answer (<paramref name="offsetOfZone"/>), else today's.
    /// </summary>
    private static int OffsetAtStart(Row row, int offsetNow, int? offsetOfZone, LastRun? lastRun)
    {
        if (lastRun is { } run && run.Offset != offsetNow)
        {
            var nowFits = Fits(offsetNow);
            if (nowFits != Fits(run.Offset))
            {
                return nowFits ? offsetNow : run.Offset;
            }

            bool Fits(int offset) =>
                row.CurrentDurationSeconds + ((offset - offsetNow) * 60L) >= 0
                && row.StartTime.AddMinutes(-offset) >= run.AtUtc - ClockSlack;
        }

        return offsetOfZone ?? offsetNow;
    }

    /// <summary>The row with its duration moved by <paramref name="seconds"/> and never below 0, and the two figures that follow from it.</summary>
    private static Row Corrected(Row row, long seconds)
    {
        if (seconds == 0 && row.CurrentDurationSeconds >= 0)
        {
            return row;
        }

        var duration = Math.Max(0, row.CurrentDurationSeconds + seconds);
        return row with
        {
            CurrentDurationSeconds = duration,
            IsRunningLong = row.P95DurationSeconds > 0 && duration > row.P95DurationSeconds,
            PercentOfAverage = row.AvgDurationSeconds > 0
                ? Math.Round(duration * 100m / row.AvgDurationSeconds, 1, MidpointRounding.AwayFromZero)
                : null,
        };
    }

    /// <summary>The kept offsets, their text without the last run's entry, and the last run, null when the text has none.</summary>
    private static (Dictionary<string, int> Offsets, string JobsText, LastRun? LastRun) ParseState(string? text)
    {
        var offsets = new Dictionary<string, int>(StringComparer.Ordinal);
        var jobs = new StringBuilder();
        LastRun? lastRun = null;
        foreach (var entry in (text ?? "").Split(';', StringSplitOptions.RemoveEmptyEntries))
        {
            var at = entry.LastIndexOf('=');
            var valid = int.TryParse(entry.AsSpan(at + 1), NumberStyles.Integer, CultureInfo.InvariantCulture, out var minutes) && at > 0;
            if (entry.StartsWith(LastRunEntry, StringComparison.Ordinal))
            {
                if (valid
                    && long.TryParse(entry.AsSpan(LastRunEntry.Length, at - LastRunEntry.Length), NumberStyles.None, CultureInfo.InvariantCulture, out var ticks)
                    && ticks <= DateTime.MaxValue.Ticks)
                {
                    lastRun = new LastRun(new DateTime(ticks, DateTimeKind.Utc), minutes);
                }

                continue;
            }

            jobs.Append(entry).Append(';');
            if (valid)
            {
                offsets[entry[..at]] = minutes;
            }
        }

        return (offsets, jobs.ToString(), lastRun);
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.JobName)                 /* job_name VARCHAR */
            .Value(row.JobId)                   /* job_id VARCHAR */
            .Value(row.JobEnabled)              /* job_enabled BOOLEAN */
            .Value(row.StartTime)               /* start_time TIMESTAMP */
            .Value(row.CurrentDurationSeconds)  /* current_duration_seconds BIGINT */
            .Value(row.AvgDurationSeconds)      /* avg_duration_seconds BIGINT */
            .Value(row.P95DurationSeconds)      /* p95_duration_seconds BIGINT */
            .Value(row.SuccessfulRunCount)      /* successful_run_count BIGINT */
            .Value(row.IsRunningLong)           /* is_running_long BOOLEAN */
            .Value(row.PercentOfAverage);       /* percent_of_average DECIMAL(10,1) */
    }
}
