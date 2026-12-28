/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #13895: when a Query Store interval is open in the duration trend: until a good Query Store run began after its end. Every trend statement takes the
/// rule from here, with $1 the server and $2 the start of the range.
/// <para>An open interval is rated up to the newest snapshot that stored one of its rows, not up to the newest run: most runs leave the interval that is
/// still running out (<see cref="QueryStoreOpenIntervalState"/>), so a run does not show that the totals reach it.</para>
/// </summary>
public static class QueryStoreTrendOpenInterval
{
    /// <summary>
    /// The CTEs of the rule, without WITH and without a comma after them. <c>read_through</c> is the start of the newest good run. A server with no such
    /// run left in the log is read through its newest stored collection, and with neither an interval is over at its end. <c>failed_reads</c> has the
    /// databases that run failed to read, with the last good run that read each.
    /// </summary>
    public static readonly string Ctes = $"""
newest_run AS MATERIALIZED
(
    /* The start is the log's time, which is the run's end, less its duration. The day before $2 is there for an interval that began before it. */
    SELECT
        r.collection_time - COALESCE(r.duration_ms, 0) * interval '1 millisecond' AS began,
        r.error_message AS note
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
            ),
            timezone('UTC', now())
        ) AS began
),
failed_reads AS MATERIALIZED
(
    /* The log's start can be some seconds late, so a minute comes off, as in QueryStoreFinishedIntervalReader.LastReadsSql. */
    SELECT
        n.name,
        COALESCE
        (
            (
                SELECT r.collection_time - COALESCE(r.duration_ms, 0) * interval '1 millisecond' - interval '1 minute'
                FROM collect.collection_log AS r
                WHERE r.server_id = $1
                AND   r.collector_name = 'query_store'
                AND   r.collection_time > $2 - interval '1 day'
                AND   {CollectorWatchRules.GoodRunPredicateSql}
                AND   {PartialDatabaseFailureNote.DoesNotNameSql("n.name")}
                ORDER BY r.collection_time DESC
                LIMIT 1
            ),
            '-infinity'::timestamp
        ) AS began
    FROM newest_run
    CROSS JOIN LATERAL (SELECT DISTINCT u.name FROM unnest(string_to_array({PartialDatabaseFailureNote.NamesSql("newest_run.note")}, ', ')) AS u(name)) AS n
)
""";

    /// <summary>Joins each row's database to its own last read. The rows need a <c>database_name</c>.</summary>
    public const string JoinSql = "LEFT JOIN failed_reads ON failed_reads.name = database_name";

    /// <summary>An aggregate over one point's rows: true while the interval of one of them has not been read after its end.</summary>
    public const string IsOpenSql = "bool_or(interval_end_time_utc > COALESCE(failed_reads.began, (SELECT began FROM read_through)))";
}
