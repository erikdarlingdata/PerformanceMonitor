/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
using System.Text;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #13895: when a database's Query Store interval is open in the duration trend, and the time its totals then cover. It is open until a good Query Store
/// run that read the database began after its end. Every trend statement takes the rule from here: $1 the server, $2 and $3 the range.
/// <para>A run stores no row for a database with nothing new, and leaves the running interval out when it read it less than
/// <see cref="QueryStoreOpenIntervalState.RefreshEvery"/> before. The stamp of <see cref="QueryStoreOpenIntervalState"/> says when the last run that read it
/// began. A database without a stamp, such as one read from a replica, was read at most that long before the last good run began.</para>
/// <para>#13927: after a pause a run reads at most <see cref="WatermarkPolicy.MaxCatchup"/> back. The skipped range is the hole of
/// <see cref="QueryStoreBackfillState"/> from the last run before the pause on. An interval that ended in it is open until the backfill has read its end. One
/// that ended later was read after its end, but without the plans that last ran in the range, so it is marked and rated over its whole length. So is an
/// interval that holds a part of another database's range: that database can be missing from the point, and then the total is too low.</para>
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
),
open_reads AS MATERIALIZED
(
    /* Per database, the start of the last run that read its running interval, on the clock of query_store_stats.collection_time. The collector reads a
       value that is no unix time, or a later one than now, as no stamp, and so does this. The store's clock can be behind the
       collector's, so a few minutes ahead still count. */
    SELECT
        substr(c.state_key, {QueryStoreOpenIntervalState.WatermarkKeyPrefix.Length + 1}) AS name,
        timezone('UTC', to_timestamp(c.state_value::bigint)) AS began
    FROM collect.collector_state AS c
    WHERE c.server_id = $1
    AND   c.collector_name = '{QueryStoreOpenIntervalState.StateCollectorName}'
    AND   starts_with(c.state_key, '{QueryStoreOpenIntervalState.WatermarkKeyPrefix}')
    AND   CASE WHEN c.state_value ~ '^[0-9]+$' AND length(c.state_value) <= 10 THEN to_timestamp(c.state_value::bigint) <= now() + interval '5 minutes' ELSE false END
),

""" + HolesCte;

    /// <summary>
    /// The CTE <c>holes</c>, without WITH and without a comma after it: per database, the ranges a run skipped and the backfill has not read yet. $1 server,
    /// $2 and $3 the range of the answer. A property, because <see cref="Ctes"/> is built before a static field declared after it.
    /// </summary>
    public static string HolesCte => $"""
holes AS MATERIALIZED
(
    /* #13927: per database, the ranges a run skipped and the backfill has not read yet, from the last run before the pause that read on from the hole's
       start. ranges rate an interval, marked ones make a point partial, and a rest too short to be a pause does neither (#13997). A malformed part voids the
       value, as in QueryStoreBackfillState.TryDecodeHoles. */
    SELECT
        v.database_name,
        range_agg(CASE WHEN GREATEST(v.from_time, l.began) <= v.to_time - interval '{MinRestMinutes} minutes' THEN tsrange(GREATEST(v.from_time, l.began), v.to_time, '(]') END) AS ranges,
        range_agg(CASE WHEN GREATEST(v.from_time, l.surely_began) <= v.to_time - interval '{MinRestMinutes} minutes' THEN tsrange(GREATEST(v.from_time, l.surely_began), v.to_time, '(]') END) AS marked
    FROM
    (
        SELECT
            substr(c.state_key, {QueryStoreBackfillState.HoleKeyPrefix.Length + 1}) AS database_name,
            {HoleTimeSql("p.hole", 1)} AS from_time,
            {HoleTimeSql("p.hole", 2)} AS to_time
        FROM collect.collector_state AS c
        CROSS JOIN LATERAL unnest(string_to_array(c.state_value, '{QueryStoreBackfillState.HoleSeparator}')) AS p(hole)
        WHERE c.server_id = $1
        AND   c.collector_name = '{QueryStoreBackfillState.StateCollectorName}'
        AND   (starts_with(c.state_key, '{QueryStoreBackfillState.HoleKeyPrefix}') OR starts_with(c.state_key, '{QueryStoreBackfillState.LostKeyPrefix}'))
    ) AS v
    LEFT JOIN LATERAL
    (
        /* The more runs failed on the database directly before a run, the less far it reads back from its start, and one that began later than that made a hole itself. A
           run that failed before it reached a database does not count for that, and its row does not say so: began leaves it out. surely_began counts it, and
           ends at the first read that fell short, because the reads after that one start from its rows when it had any. */
        SELECT
            MAX(w.began) FILTER (WHERE w.began <= v.from_time + {ReadBackSql("w.known_failures")}) AS began,
            MAX(w.began) FILTER (WHERE w.surely_read) AS surely_began
        FROM
        (
            SELECT
                s.*,
                bool_and(s.began <= v.from_time + {ReadBackSql("s.failures")}) OVER (ORDER BY s.collection_time) AS surely_read
            FROM
            (
                SELECT
                    q.*,
                    count(*) FILTER (WHERE NOT q.has_read) OVER (PARTITION BY q.reads_before ORDER BY q.collection_time) AS failures,
                    count(*) FILTER (WHERE NOT q.has_read AND q.tells) OVER (PARTITION BY q.reads_before ORDER BY q.collection_time) AS known_failures
                FROM
                (
                    SELECT
                        r.collection_time,
                        r.collection_time - COALESCE(r.duration_ms, 0) * interval '1 millisecond' - interval '1 minute' AS began,
                        x.has_read,
                        r.status = 'SUCCESS' OR r.fanout_item_count IS NOT NULL AS tells,
                        count(*) FILTER (WHERE x.has_read) OVER (ORDER BY r.collection_time ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS reads_before
                    FROM collect.collection_log AS r
                    CROSS JOIN LATERAL (SELECT COALESCE({CollectorWatchRules.GoodRunPredicateSql} AND {PartialDatabaseFailureNote.SurelyReadSql("v.database_name")}, false) AS has_read) AS x
                    WHERE r.server_id = $1
                    AND   r.collector_name = 'query_store'
                    AND   r.collection_time > v.from_time
                    /* The log has a run's end, so one that began in reach is looked for an hour longer. */
                    AND   r.collection_time <= v.from_time + interval '{RunSearchMinutes} minutes'
                    /* The same hours without the hole's own time, so the plan opens only the chunks of the days an interval of the answer can lie in. */
                    AND   r.collection_time > $2 - interval '1 day' - interval '{RunSearchMinutes} minutes'
                    AND   r.collection_time <= $3 + interval '1 day' + interval '{RunSearchMinutes} minutes'
                ) AS q
            ) AS s
            WHERE s.has_read
        ) AS w
    ) AS l ON true
    GROUP BY v.database_name
    HAVING bool_and(COALESCE(v.from_time < v.to_time, false))
)
""";

    /// <summary>
    /// The CTE <c>per_database</c>, without a comma after it: one row per point, database and interval length of <paramref name="source"/>, which has
    /// <c>database_name</c>, <c>point_time</c>, <c>interval_end_time_utc</c> and <c>snapshot_time</c>. Each database is rated over its own time: the
    /// covered time when open, its interval when whole. Its <c>duration_ms</c> and <c>executions</c> are scaled from that time to the point's longest
    /// interval, so a point's sums over its <c>interval_seconds</c> are the sum of the databases' rates.
    /// <para><paramref name="databaseFilter"/> is the statement's own <c>AND</c> condition on <c>database_name</c>, empty when it has none: only the skipped
    /// ranges of the databases it reads mark its points.</para>
    /// </summary>
    public static string PerDatabaseSql(string source, string durationMs, string executions, string databaseFilter) => $"""
per_database AS
(
    SELECT
        w.point_time,
        w.interval_end_time_utc,
        w.snapshot_time,
        w.executions AS stored_executions,
        /* A numeric product takes the decimals of both factors, and a rate with 26 of them is too wide for a .NET decimal. */
        CASE WHEN w.rated_seconds > 0 AND w.rated_seconds <> w.longest_seconds THEN w.duration_ms::double precision * w.longest_seconds / w.rated_seconds ELSE w.duration_ms END AS duration_ms,
        CASE WHEN w.rated_seconds > 0 AND w.rated_seconds <> w.longest_seconds THEN w.executions::double precision * w.longest_seconds / w.rated_seconds ELSE w.executions END AS executions,
        CASE WHEN w.covered_seconds < w.own_seconds OR w.reaches_hole THEN w.rated_seconds END AS open_covered_seconds
    FROM
    (
        SELECT
            c.*,
            CASE WHEN c.covered_seconds < c.own_seconds THEN c.covered_seconds ELSE c.own_seconds END AS rated_seconds,
            MAX(c.own_seconds) OVER (PARTITION BY c.point_time) AS longest_seconds
        FROM
        (
            SELECT
                d.*,
                extract(epoch FROM (date_trunc('second', d.interval_end_time_utc) - date_trunc('second', d.point_time))) AS own_seconds,
                /* NULL for an interval that was read after its end. With no known read an interval is over at its end. GREATEST leaves a NULL out.
                   No run read the end of one in a hole, so there only the last read before the hole counts. */
                CASE WHEN d.in_hole OR d.interval_end_time_utc > GREATEST(COALESCE(d.last_read, now() AT TIME ZONE 'UTC'), d.open_read)
                     THEN extract(epoch FROM
                     (
                         date_trunc('second', CASE WHEN d.in_hole
                             THEN GREATEST(d.snapshot_time, (SELECT MAX(lower(u.hole)) FROM unnest(d.ranges) AS u(hole) WHERE range_contains_elem(u.hole, d.interval_end_time_utc)) - interval '{RefreshMinutes} minutes')
                             ELSE GREATEST(d.snapshot_time, d.open_read, d.last_read - interval '{RefreshMinutes} minutes') END)
                         - date_trunc('second', d.point_time)
                     ))
                END AS covered_seconds
            FROM
            (
                /* The reads are joined to the grouped rows, so they are looked up per database and point and not per stored row. */
                SELECT
                    g.*,
                    COALESCE(f.began, (SELECT began FROM read_through)) AS last_read,
                    o.began AS open_read,
                    h.ranges,
                    COALESCE(multirange_contains_elem(h.ranges, g.interval_end_time_utc), false) AS in_hole,
                    /* Any database of the read, because one with a skipped range can have no row in the point. */
                    COALESCE((SELECT range_agg(marked) FROM holes WHERE marked IS NOT NULL{databaseFilter}) && CASE WHEN g.point_time < g.interval_end_time_utc THEN tsrange(g.point_time, g.interval_end_time_utc, '()') END, false) AS reaches_hole
                FROM
                (
                    SELECT
                        p.point_time,
                        p.database_name,
                        p.interval_end_time_utc,
                        MAX(p.snapshot_time) AS snapshot_time,
                        {durationMs} AS duration_ms,
                        {executions} AS executions
                    FROM {source} AS p
                    GROUP BY p.point_time, p.database_name, p.interval_end_time_utc, p.snapshot_time IS NULL
                ) AS g
                LEFT JOIN failed_reads AS f ON f.name = g.database_name
                LEFT JOIN open_reads AS o ON o.name = g.database_name
                LEFT JOIN holes AS h ON h.database_name = g.database_name
            ) AS d
        ) AS c
    ) AS w
)
""";

    /// <summary>The first or second time of a hole as a timestamp, or NULL where it is not the round-trip text of <see cref="QueryStoreBackfillState.EncodeHole"/>.
    /// The cast leaves the Z at its end out, so the session's time zone plays no part.</summary>
    private static string HoleTimeSql(string hole, int part)
    {
        const string Time = "[0-9]{4}-[0-9]{2}-[0-9]{2}T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9][.][0-9]{7}Z?";
        var text = $"split_part({hole}, '|', {part})";
        return $"CASE WHEN {hole} ~ '^{Time}[|]{Time}$' AND pg_input_is_valid({text}, 'timestamp') THEN {text}::timestamp END";
    }

    /// <summary>How far back a run reads after <paramref name="failures"/> failed runs in a row, as <see cref="QueryStoreBackfillState.AdaptiveSpan"/> has it.</summary>
    private static string ReadBackSql(string failures)
    {
        static string Interval(int count) =>
            string.Create(CultureInfo.InvariantCulture, $"interval '{QueryStoreBackfillState.AdaptiveSpan(WatermarkPolicy.MaxCatchup, count).TotalMinutes} minutes'");

        var cases = new StringBuilder("CASE ").Append(failures);
        var count = 0;
        for (; Interval(count) != Interval(count + 1); count++)
        {
            cases.Append(CultureInfo.InvariantCulture, $" WHEN {count} THEN {Interval(count)}");
        }

        return cases.Append(CultureInfo.InvariantCulture, $" ELSE {Interval(count)} END").ToString();
    }

    private static string RunSearchMinutes => (2 * WatermarkPolicy.MaxCatchup.TotalMinutes).ToString(CultureInfo.InvariantCulture);

    private static string MinRestMinutes => QueryStoreBackfillState.MinMarkedRest.TotalMinutes.ToString(CultureInfo.InvariantCulture);

    private static string RefreshMinutes => QueryStoreOpenIntervalState.RefreshEvery.TotalMinutes.ToString(CultureInfo.InvariantCulture);
}
