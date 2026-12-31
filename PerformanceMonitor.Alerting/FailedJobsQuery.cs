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
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The live-msdb failed-jobs alert feed (query and row mapping for <see cref="FailedJobInfo"/>), run on the monitored server at
/// alert-check time, not a collected table. It finds job runs that FAILED in the lookback (step_id = 0, run_status = 0) and
/// correlates the failing step by instance_id, so step_id, step_name and message describe that step.
/// <para>Hosts run <see cref="Sql"/> on their own connections with their own gating. Lite pre-gates on online, non-Azure-SQL-DB
/// and <c>HasMsdbAccess</c>. The Dashboard skips Azure SQL DB (engineEdition == 5) and turns a login that cannot SELECT the msdb
/// job tables (SqlException 229/297/300/916) into an empty list. Darling gates on !IsAzureSqlDb with the same degrade and must
/// NOT invent an msdb access probe. Every host returns an empty list on failure, so a permission gap or transient error never
/// fails the alert cycle.</para>
/// </summary>
public static class FailedJobsQuery
{
    /// <summary>
    /// The single parameter <see cref="Sql"/> expects: the window in minutes (int), measured back from now to the instant a
    /// run FAILED (its end), not to when it started (#10162). The engine passes the lookback widened to cover the alert
    /// cooldown. Hosts bind it on their own command.
    /// </summary>
    public const string LookbackMinutesParameter = "@lookback_minutes";

    /// <summary>
    /// run_date/run_time become SERVER-LOCAL datetimes, so <see cref="FailedJobInfo.RunDateTime"/> is server-local, not UTC.
    /// <c>utc_offset_minutes</c> lets <see cref="FailedJobInfo.RunDateTimeUtc"/> state the instant in the frame of the alert body and
    /// <c>alert_time</c>. It is the CURRENT offset, so a window across a DST transition converts the far side an hour too much (only
    /// <c>AT TIME ZONE</c> with a named zone, which is not collected, fixes that). The store-side de-skews use one scalar offset too.
    /// </summary>
    public const string Sql = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT TOP (50) /* PerformanceMonitorLite */
    job_name = j.name,
    job_id = CONVERT(varchar(36), j.job_id),
    run_datetime = rs.run_start,
    step_id = ISNULL(fs.step_id, jh.step_id),
    step_name = ISNULL(fs.step_name, jh.step_name),
    message = ISNULL(fs.message, jh.message),
    utc_offset_minutes = DATEDIFF(MINUTE, GETUTCDATE(), GETDATE()),
    run_duration = jh.run_duration,
    instance_id = jh.instance_id
FROM msdb.dbo.sysjobhistory AS jh
JOIN msdb.dbo.sysjobs AS j
  ON j.job_id = jh.job_id
CROSS APPLY
(
    /* The run START and END as server-local datetimes, from the outcome row's run_date/run_time and
       run_duration (all HHMMSS integers). Scalar expressions only: no table is read here. */
    SELECT
        run_start =
            DATEADD
            (
                SECOND,
                (jh.run_time / 10000) * 3600 +
                ((jh.run_time / 100) % 100) * 60 +
                (jh.run_time % 100),
                CONVERT(datetime, CONVERT(varchar(8), jh.run_date))
            )
) AS rs
CROSS APPLY
(
    SELECT
        run_end =
            DATEADD
            (
                SECOND,
                (ISNULL(jh.run_duration, 0) / 10000) * 3600 +
                ((ISNULL(jh.run_duration, 0) / 100) % 100) * 60 +
                (ISNULL(jh.run_duration, 0) % 100),
                rs.run_start
            )
) AS re
OUTER APPLY
(
    /* The actual failing step (step_id > 0, run_status = 0) from THIS run, correlated by
       instance_id and bounded to be after this job's previous outcome row, so the alert names
       the failing step instead of the generic job-outcome row. Falls back to the outcome row
       for a rare job-level failure with no failed step row. */
    SELECT TOP (1)
        s.step_id,
        s.step_name,
        s.message
    FROM msdb.dbo.sysjobhistory AS s
    WHERE s.job_id = jh.job_id
    AND   s.step_id > 0
    AND   s.run_status = 0
    AND   s.instance_id < jh.instance_id
    AND   s.instance_id >
          (
              SELECT ISNULL(MAX(p.instance_id), 0)
              FROM msdb.dbo.sysjobhistory AS p
              WHERE p.job_id = jh.job_id
              AND   p.step_id = 0
              AND   p.instance_id < jh.instance_id
          )
    ORDER BY s.instance_id DESC
) AS fs
WHERE jh.step_id = 0
AND   jh.run_status = 0
/* #10162: the window is on when the run ENDED (msdb writes this outcome row then), so a run longer
   than the lookback still matches the moment it fails. The coarse run_date prefilter reaches back
   seven days beyond the window, so a run of up to a week that fails now is still read, and it
   still keeps the exact datetime test off the older history rows. */
AND   jh.run_date >= CONVERT(integer, CONVERT(varchar(8), DATEADD(DAY, -7, DATEADD(MINUTE, -@lookback_minutes, GETDATE())), 112))
AND   re.run_end >= DATEADD(MINUTE, -@lookback_minutes, GETDATE())
ORDER BY
    re.run_end DESC
OPTION(RECOMPILE);";

    /// <summary>
    /// Maps <see cref="Sql"/>'s rows (job_name, job_id, run_datetime, step_id, step_name, message, utc_offset_minutes,
    /// run_duration, instance_id, by ordinal) into <see cref="FailedJobInfo"/>. <c>run_duration</c> is msdb's HHMMSS integer for the whole run
    /// (<see cref="RunDurationToSeconds"/> converts it).
    /// </summary>
    public static async Task<List<FailedJobInfo>> ReadAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        var items = new List<FailedJobInfo>();

        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new FailedJobInfo
            {
                JobName = reader.GetString(0),
                JobId = reader.IsDBNull(1) ? "" : reader.GetString(1),
                RunDateTime = reader.GetDateTime(2),
                StepId = reader.IsDBNull(3) ? 0 : Convert.ToInt32(reader.GetValue(3), CultureInfo.InvariantCulture),
                StepName = reader.IsDBNull(4) ? "" : reader.GetString(4),
                Message = reader.IsDBNull(5) ? "" : reader.GetString(5),
                /* Read by ordinal like every other column, with no FieldCount guard: a guard would turn a
                   mapper-versus-SQL divergence into every alert quietly reporting "offset not collected"
                   forever, where the bare read makes it a logged fault the hosts already degrade to an
                   empty list. DBNull stays a real outcome — it is what a provider that cannot evaluate
                   the expression returns. */
                UtcOffsetMinutes = reader.IsDBNull(6)
                    ? null
                    : Convert.ToInt32(reader.GetValue(6), CultureInfo.InvariantCulture),
                /* #8972: the outcome row's whole-run duration, so the card can say when the run failed and not
                   only when it started. Read bare by ordinal for the same reason as the offset above. DBNull
                   leaves the duration unknown, and the card then claims only the start. */
                RunDurationSeconds = reader.IsDBNull(7)
                    ? null
                    : RunDurationToSeconds(Convert.ToInt32(reader.GetValue(7), CultureInfo.InvariantCulture)),
                InstanceId = reader.IsDBNull(8) ? 0 : Convert.ToInt32(reader.GetValue(8), CultureInfo.InvariantCulture)
            });
        }

        return items;
    }

    /// <summary>
    /// #8972: converts msdb's <c>sysjobhistory.run_duration</c> to seconds. msdb stores a decimal-digit HHMMSS integer, so
    /// 2324 seconds (38 minutes 44 seconds) is stored as 3844. The hours part is everything above the last four digits, so
    /// a run of 100 hours or more (1000000 and up) converts correctly.
    /// </summary>
    public static int RunDurationToSeconds(int hhmmss)
        => (hhmmss / 10000) * 3600 + ((hhmmss / 100) % 100) * 60 + (hhmmss % 100);
}
