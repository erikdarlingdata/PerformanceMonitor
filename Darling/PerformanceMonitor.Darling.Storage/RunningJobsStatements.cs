/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The running-jobs read behind the Viewer's Running Jobs grid and the MCP tool.</summary>
public static class RunningJobsStatements
{
    /// <summary>
    /// The latest running-jobs snapshot for one server, longest-running first (Lite twin: <c>ReadRunningJobsAsync</c>).
    /// $1 server_id, $2 the oldest collection time still current (naive UTC).
    /// <para>No row is written when no job runs, so the newest row can be weeks old. The latest SUCCESSFUL <c>running_jobs</c> run in
    /// <c>collection_log</c> decides: rows stored means the newest snapshot is that run's, none stored means nothing is running unless a
    /// snapshot is newer than that log row (stamped when the run ends). No such log row keeps the newest snapshot.</para>
    /// <para><c>collection_time &gt;= $2</c> (<see cref="PerformanceMonitor.Alerting.RunningJobsCurrency.Cutoff"/>, #1812) keeps an
    /// offline server or lost msdb login from leaving a job running for days.</para>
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
}
