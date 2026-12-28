/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #13895: when a database's Query Store interval is open in the duration trend, and the time its totals then cover. It is open until a good Query Store
/// run that read the database began after its end. Every trend statement takes the rule from here: $1 the server, $2 and $3 the range.
/// <para>A run stores no row for a database with nothing new, and leaves the running interval out when it read it less than
/// <see cref="QueryStoreOpenIntervalState.RefreshEvery"/> before. So a good run shows that the totals were read at most that long before it began.</para>
/// </summary>
public static class QueryStoreTrendOpenInterval
{
    /// <summary>The CTEs of the rule, without WITH and without a comma after them. <see cref="PerDatabaseSql"/> reads them.</summary>
    public static readonly string Ctes = $"""
newest_run AS MATERIALIZED
(
    /* The start is the log's time, which is the run's end, less its duration. The duration leaves out some waits, so a minute comes off, as in
       QueryStoreFinishedIntervalReader.LastReadsSql. The day before $2 is there for an interval that began before it. */
    SELECT
        r.collection_time - COALESCE(r.duration_ms, 0) * interval '1 millisecond' - interval '1 minute' AS began,
        r.error_message
    FROM collect.collection_log AS r
    WHERE r.server_id = $1
    AND   r.collector_name = 'query_store'
    AND   r.collection_time > $2 - interval '1 day'
    AND   {CollectorWatchRules.GoodRunPredicateSql}
    ORDER BY r.collection_time DESC
    LIMIT 1
),
read_through AS MATERIALIZED
(
    /* A server with no good run left in the log is read through its newest stored collection. */
    SELECT
        COALESCE
        (
            (SELECT began FROM newest_run),
            (
                SELECT s.collection_time
                FROM collect.query_store_stats AS s
                WHERE s.server_id = $1
                AND   s.collection_time > $2 - interval '1 day'
                ORDER BY s.collection_time DESC
                LIMIT 1
            )
        ) AS began
),
good_runs AS MATERIALIZED
(
    /* Read only when the newest run failed on a database, and then once for all of them. */
    SELECT
        r.collection_time - COALESCE(r.duration_ms, 0) * interval '1 millisecond' - interval '1 minute' AS began,
        r.error_message
    FROM collect.collection_log AS r
    WHERE r.server_id = $1
    AND   r.collector_name = 'query_store'
    AND   r.collection_time > $2 - interval '1 day'
    AND   {CollectorWatchRules.GoodRunPredicateSql}
),
failed_reads AS MATERIALIZED
(
    /* The databases the newest run failed to read, each with the last good run that read it. The log can be shorter than the rows, so a database
       without such a run is looked for in the day of collections after $3. */
    SELECT
        n.name,
        COALESCE
        (
            MAX(g.began),
            (
                SELECT s.collection_time
                FROM collect.query_store_stats AS s
                WHERE s.server_id = $1
                AND   s.database_name = n.name
                AND   s.collection_time > $3
                AND   s.collection_time <= $3 + interval '1 day'
                ORDER BY s.collection_time
                LIMIT 1
            ),
            '-infinity'::timestamp
        ) AS began
    FROM
    (
        SELECT DISTINCT u.name
        FROM newest_run
        CROSS JOIN LATERAL unnest(string_to_array({PartialDatabaseFailureNote.NamesSql("newest_run.error_message")}, ', ')) AS u(name)
    ) AS n
    LEFT JOIN good_runs AS g ON {PartialDatabaseFailureNote.DoesNotNameSql("n.name")}
    GROUP BY n.name
)
""";

    /// <summary>
    /// The CTE <c>per_database</c>, without a comma after it: one row per point, database and interval length of <paramref name="source"/>, which has
    /// <c>database_name</c>, <c>point_time</c>, <c>interval_end_time_utc</c> and <c>snapshot_time</c>. Each database is rated over its own time: the
    /// covered time when open, its interval when whole. Its <c>duration_ms</c> and <c>executions</c> are scaled from that time to the point's longest
    /// interval, so a point's sums over its <c>interval_seconds</c> are the sum of the databases' rates.
    /// </summary>
    public static string PerDatabaseSql(string source, string durationMs, string executions) => $"""
per_database AS
(
    SELECT
        w.point_time,
        w.interval_end_time_utc,
        w.snapshot_time,
        w.executions AS stored_executions,
        CASE WHEN w.rated_seconds > 0 AND w.rated_seconds <> w.longest_seconds THEN w.duration_ms * w.longest_seconds / w.rated_seconds ELSE w.duration_ms END AS duration_ms,
        CASE WHEN w.rated_seconds > 0 AND w.rated_seconds <> w.longest_seconds THEN w.executions * w.longest_seconds / w.rated_seconds ELSE w.executions END AS executions,
        CASE WHEN w.covered_seconds < w.own_seconds THEN w.covered_seconds END AS open_covered_seconds
    FROM
    (
        SELECT
            d.*,
            CASE WHEN d.covered_seconds < d.own_seconds THEN d.covered_seconds ELSE d.own_seconds END AS rated_seconds,
            MAX(d.own_seconds) OVER (PARTITION BY d.point_time) AS longest_seconds
        FROM
        (
            SELECT
                p.point_time,
                p.interval_end_time_utc,
                MAX(p.snapshot_time) AS snapshot_time,
                {durationMs} AS duration_ms,
                {executions} AS executions,
                extract(epoch FROM (date_trunc('second', p.interval_end_time_utc) - date_trunc('second', p.point_time))) AS own_seconds,
                /* NULL for an interval that was read after its end. With no known read an interval is over at its end. */
                CASE WHEN p.interval_end_time_utc > COALESCE(f.began, (SELECT began FROM read_through), timezone('UTC', now()))
                     THEN extract(epoch FROM
                     (
                         date_trunc('second', GREATEST(MAX(p.snapshot_time), COALESCE(f.began, (SELECT began FROM read_through)) - interval '{RefreshMinutes} minutes'))
                         - date_trunc('second', p.point_time)
                     ))
                END AS covered_seconds
            FROM {source} AS p
            LEFT JOIN failed_reads AS f ON f.name = p.database_name
            GROUP BY p.point_time, p.database_name, p.interval_end_time_utc, p.snapshot_time IS NULL, f.began
        ) AS d
    ) AS w
)
""";

    private static string RefreshMinutes => QueryStoreOpenIntervalState.RefreshEvery.TotalMinutes.ToString(CultureInfo.InvariantCulture);
}
