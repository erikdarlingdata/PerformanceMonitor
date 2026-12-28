/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The sample time of each logged waiting-task run, for the statements that divide by the runs of a bucket (#13858).</summary>
internal static class WaitingTaskRunSql
{
    /// <summary>
    /// The CTEs up to <c>run_marks</c> (<c>sample_time</c>, <c>is_logged</c>): one row per SUCCESS run and one per stored sample, for a
    /// bucket that divides by the larger count. A sample whose log row is missing is a run all the same. The log is stamped when a run ENDS, its rows when it
    /// starts, so a log row takes the sample stored since the log row before it. A run that stored none takes its log time minus
    /// <c>duration_ms</c>, which leaves out the wait for a connection. The minute keeps a run from taking a sample whose own log row is missing.
    /// The hour on both sides holds the runs that cross an edge of the window. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    internal const string SampleTimeCtes = """
        run_events AS
        (
            SELECT
                collection_time AS event_time,
                0 AS is_log,
                FALSE AS succeeded,
                NULL::timestamp AS estimated_start
            FROM waiting_tasks
            WHERE server_id = $1
            AND   collection_time > $2 - INTERVAL '1 hour'
            AND   collection_time <= $3
            GROUP BY
                collection_time
            UNION ALL
            SELECT
                collection_time,
                1,
                status = 'SUCCESS',
                collection_time - COALESCE(duration_ms, 0) * INTERVAL '1 millisecond'
            FROM v_collection_log
            WHERE server_id = $1
            AND   collector_name = 'waiting_tasks'
            AND   collection_time > $2 - INTERVAL '1 hour'
            AND   collection_time <= $3 + INTERVAL '1 hour'
        ),
        ordered_events AS
        (
            SELECT
                is_log,
                succeeded,
                estimated_start,
                LAG(event_time) OVER (ORDER BY event_time, is_log) AS previous_time,
                LAG(is_log) OVER (ORDER BY event_time, is_log) AS previous_is_log
            FROM run_events
        ),
        run_samples AS
        (
            SELECT
                CASE
                    WHEN previous_is_log = 0 AND previous_time > estimated_start - INTERVAL '1 minute' THEN previous_time
                    ELSE estimated_start
                END AS sample_time
            FROM ordered_events
            WHERE is_log = 1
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
            WHERE is_log = 0
        )
        """;
}
