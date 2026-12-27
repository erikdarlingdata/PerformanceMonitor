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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12103: the stored pg_cron jobs and runs (<c>collect.pg_cron_job_runs</c>). A job row (<c>run_id</c> NULL, <c>job_id</c> set) is the
/// job list as of one capture, stored when it changes and at least hourly with one marker row (both ids NULL, #12116). A run can be
/// stored twice when a collection's high-water mark could not be read, so every read takes the newest copy of each (job, run).
/// </summary>
public static class DarlingPgCronJobReader
{
    /// <param name="InJobList">Whether the job is in the newest stored job list at or before the window end. False for a job that was unscheduled while its runs are still stored.</param>
    /// <param name="LastRunStatus">Null when the job has no finished run in the window.</param>
    public sealed record PgCronJobRow(
        string? DatabaseName, long JobId, string? JobName, string? Schedule, string? JobDatabase, string? JobUsername, bool? Active, bool InJobList,
        long Runs, long Failures, double? AvgDurationSeconds, double? MaxDurationSeconds,
        long? LastRunId, string? LastRunStatus, DateTime? LastRunStart, DateTime? LastRunEnd, string? LastRunMessage,
        DateTime? LastFailureEnd, string? LastFailureMessage, DateTime? JobListCapturedAt);

    /* One row per job: the newest stored job list at or before the window end (the job rows, run_id NULL, of the newest such collection_time), joined to the
       aggregates of the finished runs whose end falls in the window. #12116: the collector stores the whole job list as one snapshot, when it differs from the
       newest one and at least hourly, so the list at a moment is the newest snapshot at or before it. It does not depend on the collector's frequency, and a
       collection outage keeps the last list. A job dropped from cron.job leaves the list at the next stored snapshot. A job with runs and no entry in the list
       (it was unscheduled) keeps its row with in_job_list false, taking its name and schedule from its newest run.
       NULL job metadata on a run (cron.job had no row at collection) leaves the job list's values.
       Every stored snapshot carries one marker row, job_id and run_id both NULL, so the snapshot time is the newest marker at or before the window end and
       a list that became empty is a snapshot with no job in it: its jobs read as unlisted from that time on. A marker is never a job (the listed CTE needs a
       job_id) and never a run (the runs CTE needs a run_id). A store written before the marker has job rows alone: with no marker at or before the window end
       the snapshot time is the newest job row's, so that store keeps its list until the first marker is written. $1 server_id, $2 window start, $3 window end. */
    public const string CronJobsSql = """
        WITH runs AS (
            SELECT DISTINCT ON (job_id, run_id)
                   job_id, run_id, database_name, job_name, schedule, job_database, job_username, active,
                   status, return_message, start_time, end_time
            FROM pg_cron_job_runs
            WHERE server_id = $1
            AND   run_id IS NOT NULL
            AND   end_time > $2
            AND   end_time <= $3
            AND   collection_time > $2 - interval '5 minutes'
            ORDER BY job_id, run_id, collection_time DESC
        ),
        newest AS MATERIALIZED (
            SELECT coalesce(
                (SELECT max(collection_time)
                 FROM pg_cron_job_runs
                 WHERE server_id = $1
                 AND   run_id IS NULL
                 AND   job_id IS NULL
                 AND   collection_time <= $3),
                (SELECT max(collection_time)
                 FROM pg_cron_job_runs
                 WHERE server_id = $1
                 AND   run_id IS NULL
                 AND   job_id IS NOT NULL
                 AND   collection_time <= $3)) AS captured_at
        ),
        listed AS (
            SELECT c.job_id, c.database_name, c.job_name, c.schedule, c.job_database, c.job_username, c.active, n.captured_at
            FROM pg_cron_job_runs AS c
            JOIN newest AS n
              ON n.captured_at = c.collection_time
            WHERE c.server_id = $1
            AND   c.run_id IS NULL
            AND   c.job_id IS NOT NULL
        ),
        agg AS (
            SELECT job_id,
                   count(*) AS runs,
                   count(*) FILTER (WHERE status = 'failed') AS failures,
                   avg(extract(epoch FROM end_time - start_time))::double precision AS avg_duration_seconds,
                   max(extract(epoch FROM end_time - start_time))::double precision AS max_duration_seconds
            FROM runs
            GROUP BY job_id
        ),
        last_run AS (
            SELECT DISTINCT ON (job_id) job_id, run_id, database_name, job_name, schedule, job_database, job_username, active,
                   status, return_message, start_time, end_time
            FROM runs
            ORDER BY job_id, end_time DESC, run_id DESC
        ),
        last_failure AS (
            SELECT DISTINCT ON (job_id) job_id, return_message, end_time
            FROM runs
            WHERE status = 'failed'
            ORDER BY job_id, end_time DESC, run_id DESC
        )
        SELECT coalesce(l.job_id, lr.job_id) AS job_id,
               coalesce(l.database_name, lr.database_name) AS database_name,
               coalesce(l.job_name, lr.job_name) AS job_name,
               coalesce(l.schedule, lr.schedule) AS schedule,
               coalesce(l.job_database, lr.job_database) AS job_database,
               coalesce(l.job_username, lr.job_username) AS job_username,
               coalesce(l.active, lr.active) AS active,
               (l.job_id IS NOT NULL) AS in_job_list,
               coalesce(a.runs, 0) AS runs,
               coalesce(a.failures, 0) AS failures,
               a.avg_duration_seconds, a.max_duration_seconds,
               lr.run_id, lr.status, lr.start_time, lr.end_time, lr.return_message,
               lf.end_time, lf.return_message,
               l.captured_at
        FROM listed AS l
        FULL OUTER JOIN last_run AS lr
          ON lr.job_id = l.job_id
        LEFT JOIN agg AS a
          ON a.job_id = coalesce(l.job_id, lr.job_id)
        LEFT JOIN last_failure AS lf
          ON lf.job_id = coalesce(l.job_id, lr.job_id)
        ORDER BY coalesce(a.failures, 0) DESC, lf.end_time DESC NULLS LAST, coalesce(l.job_name, lr.job_name), coalesce(l.job_id, lr.job_id)
        """;

    /* #12103: the runs CTEs also bound collection_time from below, by the window start less 5 minutes. A run row is stored after the run ended, so none is lost
       (the 5 minutes covers clock skew), and with no upper bound on collection_time. The index is (server_id, collection_time): an end_time filter alone reads every
       stored row of the server on each pass, and the bound turns that into an index range. The newest CTE is MATERIALIZED because without table statistics the
       planner estimates one job-list row and re-runs the aggregate per row, which on a freshly loaded table runs far past the statement timeout. #12116: its
       max() walks the index backward from the window end to the newest job row, and the snapshot is stored at least hourly, so the walk is short. */
    /* The failed runs of the alert's lookback, one row per job with the newest failure and how many failed. $1 server_id, $2 window start, $3 window end. */
    public const string CronFailuresSql = """
        WITH runs AS (
            SELECT DISTINCT ON (job_id, run_id)
                   job_id, run_id, database_name, job_name, status, return_message, end_time
            FROM pg_cron_job_runs
            WHERE server_id = $1
            AND   run_id IS NOT NULL
            AND   end_time > $2
            AND   end_time <= $3
            AND   collection_time > $2 - interval '5 minutes'
            ORDER BY job_id, run_id, collection_time DESC
        )
        SELECT job_id, database_name, job_name, count(*) AS failures,
               (array_agg(end_time ORDER BY end_time DESC, run_id DESC))[1] AS last_failure_end,
               (array_agg(return_message ORDER BY end_time DESC, run_id DESC))[1] AS last_message
        FROM runs
        WHERE status = 'failed'
        GROUP BY job_id, database_name, job_name
        ORDER BY max(end_time) DESC, job_id
        """;

    /* What the extension census says about pg_cron: whether any database reported it at all, and whether any database has it created, from each database's
       newest census row in the last two days (the census runs hourly or daily). $1 server_id, $2 earliest census time. */
    public const string CronCensusSql = """
        SELECT count(*) AS databases_reported,
               count(*) FILTER (WHERE state IN ('installed', 'outdated')) AS databases_installed
        FROM (
            SELECT DISTINCT ON (database_name) database_name, state
            FROM pg_extension_availability
            WHERE server_id = $1
            AND   extension_name = 'pg_cron'
            AND   collection_time > $2
            ORDER BY database_name, collection_time DESC
        ) AS newest
        """;

    /// <summary>How many databases the census reported pg_cron on in the last two days, and how many of those have it created. Both zero when the census holds no pg_cron row.</summary>
    public static async Task<(long Reported, long Installed)> ReadCensusAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(CronCensusSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc.AddDays(-2), DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? (reader.GetInt64(0), reader.GetInt64(1)) : (0, 0);
    }

    /* $1 server_id, $2/$3 window (naive UTC). No row when no run succeeded in the window. A failed run stores no jobs and logs no such note. */
    private const string CronJobsHiddenSql =
        "SELECT coalesce(strpos(error_message, '" + PgCronJobRunsCollector.JobsHiddenMeasurement + "=') > 0, false)\n"
        + "FROM collect.collection_log\n"
        + "WHERE server_id = $1\n"
        + "AND   collector_name = 'pg_cron_job_runs'\n"
        + "AND   status = '" + CollectorRuntimePrecondition.CollectorSuccessStatus + "'\n"
        + "AND   collection_time > $2\n"
        + "AND   collection_time <= $3\n"
        + "ORDER BY collection_time DESC\n"
        + "LIMIT 1";

    /// <summary>#13217: whether the newest run that succeeded in the window recorded that row security may hide jobs of other logins.</summary>
    public static async Task<bool> ReadJobsHiddenAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(CronJobsHiddenSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    public sealed record PgCronFailureRow(long JobId, string? DatabaseName, string? JobName, long Failures, DateTime LastFailureEnd, string? LastMessage);

    public static async Task<List<PgCronJobRow>> ReadJobsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgCronJobRow>();
        await using var command = postgres.CreateCommand(CronJobsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            double? D(int i) => reader.IsDBNull(i) ? null : reader.GetDouble(i);
            DateTime? T(int i) => reader.IsDBNull(i) ? null : DateTime.SpecifyKind(reader.GetDateTime(i), DateTimeKind.Utc);
            rows.Add(new PgCronJobRow(
                DatabaseName: S(1), JobId: reader.GetInt64(0), JobName: S(2), Schedule: S(3), JobDatabase: S(4), JobUsername: S(5),
                Active: reader.IsDBNull(6) ? null : reader.GetBoolean(6), InJobList: reader.GetBoolean(7),
                Runs: reader.GetInt64(8), Failures: reader.GetInt64(9), AvgDurationSeconds: D(10), MaxDurationSeconds: D(11),
                LastRunId: L(12), LastRunStatus: S(13), LastRunStart: T(14), LastRunEnd: T(15), LastRunMessage: S(16),
                LastFailureEnd: T(17), LastFailureMessage: S(18), JobListCapturedAt: T(19)));
        }

        return rows;
    }

    /// <summary>The jobs that had a failed run ending in the window, newest failure first. For the alert, which pages on a failure newer than the last one it paged.</summary>
    public static async Task<List<PgCronFailureRow>> ReadFailuresAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgCronFailureRow>();
        await using var command = postgres.CreateCommand(CronFailuresSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgCronFailureRow(
                reader.GetInt64(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetInt64(3),
                DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc),
                reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return rows;
    }
}
