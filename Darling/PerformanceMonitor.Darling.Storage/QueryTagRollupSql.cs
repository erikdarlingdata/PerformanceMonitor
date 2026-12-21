/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The resource-use-by-tag roll-up SQL (#5983, wave 2 of #5971), one statement per source. It lives in the storage layer so the
/// MCP read <c>get_resource_use_by_tag</c> and the Darling viewer's by-tag view (#5988) run the same text. Every statement joins
/// the materialised map <c>config.query_tag_map</c> (the map holds one tag per key, so a fact lands on at most one tag) and
/// returns <c>server_id</c>, <c>tag_id</c> (NULL = no map row, the "untagged" bucket) and then the section's measures in the
/// order <see cref="QueryTagRollupSection"/> lists them. Nothing evaluates a rule here: the map is the only thing joined.
///
/// <para>Parameters: $1 server ids (<c>integer[]</c>), $2 window start and $3 window end (naive UTC <c>timestamp</c>), except <see cref="QueryStoreSql"/>, which binds a start per server. The hourly
/// statements also take $4, the rollup's materialisation ceiling, through <see cref="CeilingPlaceholder"/>.</para>
/// <para>The sections are never added together: the plan cache and Query Store count the same executions, and procedures overlap
/// both. A caller key (blocking and deadlock rows) is <c>application, login, host, database</c> joined by <c>U+001F</c>, the key
/// the collectors' sighting hook builds (#5980); an object key is <c>database.schema.name</c>.</para>
/// </summary>
public static class QueryTagRollupSql
{
    /// <summary>Where the hourly statements carry the ceiling bound; replaced by <see cref="CeilingClause"/> or the empty string.</summary>
    public const string CeilingPlaceholder = "$CEIL$";

    /// <summary>The ceiling bound, with the shape the hourly top-N reads bind.</summary>
    public const string CeilingClause = " AND f.bucket < $4";

    /// <summary>Where a statement windowed on an event's own timestamp carries the <c>collection_time</c> floor (#7204); replaced by
    /// <see cref="EventFloorClause"/> in <see cref="DarlingQueryTagRollupReader.ReadFactsAsync"/>, which then binds $4 from
    /// <c>EventWindowFloor.For(windowStart)</c>. Never beside <see cref="CeilingPlaceholder"/>: both are $4.</summary>
    public const string EventFloorPlaceholder = "$FLOOR$";

    /// <summary>The floor bound: the hypertable is partitioned on <c>collection_time</c>, so a read bounded only on the event's own
    /// timestamp opens every retained chunk (see <see cref="EventWindowFloor"/>).</summary>
    public const string EventFloorClause = " AND r.collection_time >= $4";

    /// <summary>Every tag: id, name, parent. The tree maths (own figure, subtree figure) runs over this in C#.</summary>
    public const string TagTreeSql = "SELECT id, name, parent_id FROM config.query_tags ORDER BY id";

    /// <summary>Plan cache, raw tier: <c>collect.query_stats</c> deltas keyed by <c>query_hash</c>. Every additive statement aliases its measure columns with the section's measure names (unscaled: microseconds are divided in C#), and the reader reads them by name.</summary>
    public static readonly string PlanCacheRawSql = $"""
        SELECT q.server_id, m.tag_id,
               CAST(COALESCE(SUM(q.delta_worker_time), 0) AS double precision) AS cpu_ms,
               CAST(COALESCE(SUM(q.delta_elapsed_time), 0) AS double precision) AS duration_ms,
               CAST(COALESCE(SUM(q.delta_logical_reads), 0) AS double precision) AS logical_reads,
               CAST(COALESCE(SUM(q.delta_logical_writes), 0) AS double precision) AS logical_writes,
               CAST(COALESCE(SUM(q.delta_execution_count), 0) AS double precision) AS executions
        FROM collect.query_stats AS q
        LEFT JOIN config.query_tag_map AS m
               ON m.server_id = q.server_id AND m.key_kind = 'hash' AND m.key = q.query_hash
        WHERE q.server_id = ANY($1)
        AND   q.collection_time > $2
        AND   q.collection_time <= $3
        AND   q.{TimescaleSupport.IntervalHonestSourceFilter}
        GROUP BY q.server_id, m.tag_id
        """;

    /// <summary>Plan cache, hourly tier: <c>collect.query_stats_io_hourly</c>, the rollup that keeps logical reads and writes.</summary>
    public const string PlanCacheHourlySql = """
        SELECT f.server_id, m.tag_id,
               CAST(COALESCE(SUM(f.worker_time_sum), 0) AS double precision) AS cpu_ms,
               CAST(COALESCE(SUM(f.elapsed_time_sum), 0) AS double precision) AS duration_ms,
               CAST(COALESCE(SUM(f.logical_reads_sum), 0) AS double precision) AS logical_reads,
               CAST(COALESCE(SUM(f.logical_writes_sum), 0) AS double precision) AS logical_writes,
               CAST(COALESCE(SUM(f.execution_count_sum), 0) AS double precision) AS executions
        FROM collect.query_stats_io_hourly AS f
        LEFT JOIN config.query_tag_map AS m
               ON m.server_id = f.server_id AND m.key_kind = 'hash' AND m.key = f.query_hash
        WHERE f.server_id = ANY($1)
        AND   f.bucket >= $2
        AND   f.bucket < $3$CEIL$
        GROUP BY f.server_id, m.tag_id
        """;

    /// <summary>
    /// Query Store: <c>collect.query_store_interval_wide</c> (the latest snapshot per interval), averages weighted by executions. ONE
    /// statement for every server the gate allowed (#6794): it took one statement per server before, run in sequence, 42 of them on a
    /// 42-server store. Each server keeps its own lower bound, the gate's <c>ReadStart</c>, so a server's rows are exactly the rows the
    /// per-server statement returned. Parameters differ from the other statements: $1 the allowed server ids (<c>integer[]</c>), $2 each
    /// server's read start in the same order (<c>timestamp[]</c>), $3 window end, $4 the earliest read start, which repeats the
    /// <c>first_execution_time</c> floor as a constant so the day partitions below it are pruned (the table is partitioned on that column).
    /// <para>The per-server start on <c>collection_time</c> is written <c>collection_time - read_start &gt;= interval '0'</c> on purpose, and
    /// there is no constant <c>collection_time</c> floor: either one lets the planner AND the partition's <c>collection_time</c> index into
    /// every server's scan, and that index is not keyed by server, so each of the 42 loops walked the whole day's entries (about 10 million
    /// per loop). Measured on one production store with 42 servers over 24 hours, warm: 13.0 s with the index, 6.0 s without; each server's
    /// scan is the <c>(server_id, first_execution_time)</c> range instead. The upper bound is written the same way,
    /// <c>$3 - collection_time &gt;= interval '0'</c> (#6800 part 2, step 3a). It was a plain <c>collection_time &lt;= $3</c> once, on the
    /// belief that $3 is at or near now and keeps almost every row, so the planner has no reason to use the index for it. Step 2b measured
    /// otherwise: with the window end 6 hours back the planner chose the <c>collection_time</c> index for that bound alone, the bitmap went
    /// lossy, and the run took 367 ms against 330 ms at now on a 30-server seed. That index inside the per-server loop is the 13.0 s case
    /// above, and this statement serves every one-server read and every fleet read the route falls back from (a store before the backfill,
    /// an <c>as_of</c> older than the built hours). The two forms keep the same rows.</para>
    /// </summary>
    public static readonly string QueryStoreSql = $$"""
        SELECT q.server_id, m.tag_id,
               CAST(COALESCE(SUM(q.avg_cpu_time_us * q.execution_count), 0) AS double precision) AS cpu_ms,
               CAST(COALESCE(SUM(q.avg_duration_us * q.execution_count), 0) AS double precision) AS duration_ms,
               CAST(COALESCE(SUM(q.avg_logical_io_reads * q.execution_count), 0) AS double precision) AS logical_reads,
               CAST(COALESCE(SUM(q.avg_logical_io_writes * q.execution_count), 0) AS double precision) AS logical_writes,
               CAST(COALESCE(SUM(q.execution_count), 0) AS double precision) AS executions,
               CAST(COALESCE(MAX(q.max_query_max_used_memory), 0) AS double precision) AS peak_memory_pages
        FROM unnest($1::integer[], $2::timestamp[]) AS s(server_id, read_start)
        JOIN collect.query_store_interval_wide AS q
               ON q.server_id = s.server_id
              AND q.collection_time - s.read_start >= interval '0'
              AND q.first_execution_time >= s.read_start - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
        LEFT JOIN config.query_tag_map AS m
               ON m.server_id = q.server_id AND m.key_kind = 'hash' AND m.key = q.query_hash
        WHERE q.server_id = ANY($1)
        AND   $3 - q.collection_time >= interval '0'
        AND   q.first_execution_time >= $4 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
        AND   q.first_execution_time <= $3 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
        GROUP BY q.server_id, m.tag_id
        """;

    /// <summary>
    /// The fleet form of <see cref="QueryStoreSql"/> (#6800 part 2, step 2): the same six measures per <c>(server_id, tag_id)</c>, with the
    /// whole hours the hourly builder has done read from <c>collect.query_store_hash_hourly</c> and the rest from the wide table.
    /// <see cref="QueryTagRollupHashRoute"/> decides which is which. Parameters: the hourly arms' four first (#7240 step 4): $1 the servers they read
    /// (<c>integer[]</c>) and $2, $3, $4 the gaps inside the hour ranges that the arms must not read, as parallel arrays (server
    /// <c>integer[]</c>, gap start and gap end <c>timestamp[]</c>, each gap <c>[start, end)</c>); then $5 the
    /// window end, then three per wide range: the servers that share it (<c>integer[]</c>), its <c>from</c> and its <c>to</c> (each range
    /// <c>[from, to)</c>), the first range at $6, $7 and $8.
    /// With <paramref name="days"/> (#6800 step 3c) the day pairs come next as $6 (day start <c>timestamp[]</c>) and $7 (server <c>integer[]</c>), probed in
    /// <c>collect.query_store_hash_daily</c> with the same partials, and the first range moves to $8, $9 and $10.
    /// The hourly arms' ranges come last, two per range: its <c>from</c> and its <c>to</c> (each range <c>[from, to)</c>), one arm for each of the
    /// <paramref name="hourlyRanges"/> (at least one: with no range the lone arm takes NULL bounds and reads nothing).
    /// <para>Every arm yields six partials per <c>(server_id, tag_id)</c> (sums of the weighted products and of the counts, the maximum of
    /// the memory), and the final GROUP BY adds the arms: SUM of the sums, MAX of the maximum, so adding the arms
    /// gives the wide statement's total. The tag map is joined inside each arm (#7240 step 5), a LEFT join on its primary key
    /// <c>(server_id, key_kind, key)</c>, so a hash has at most one tag and an untagged hash keeps its row under a null <c>tag_id</c>. The
    /// COALESCE and the cast to <c>double precision</c> are today's, applied after the arms are added.</para>
    /// <para>The hourly arms (#7240 step 4) are one range on <c>hour</c> for each run of hours some server reads from the table (so the whole days the day table answers are never scanned), for the servers in scope, less the gaps: <see cref="QueryTagRollupHashRoute.HourlyRead"/>
    /// derives the gaps from the plan's table pairs, so a gap is every hour of a server inside the range that is not one of its table
    /// pairs (an hour not built, a stale pair, an hour a day row answers, an hour before the server's own start), and an anti-join removes
    /// them. It replaces the <c>unnest</c> of every <c>(hour, server)</c> pair, which the planner merge-joined against
    /// <c>ix_query_store_hash_hourly_hour_server</c>. Each arm is grouped by <c>(server_id, tag_id)</c> after the tag join, so the
    /// hourly arm sends out one row per server and tag, not one per hash. Step 4 grouped it by <c>(server_id, query_hash)</c>
    /// before the <c>UNION ALL</c>: on the 210-server load-test store that was 2.05 million groups in one process under a
    /// <c>Parallel Append</c>, a hash aggregate that wrote 1.34 GB, which the 1 GB <c>temp_file_limit</c> of the <c>mcp</c> and <c>viewer</c>
    /// roles refuses. Sums stay sums and the memory maximum stays a maximum, so the final totals are the same.</para>
    /// <para>#7365: an hourly arm reads its range with plain bounds on <c>hour</c>, which a parallel scan can split between workers (the
    /// <c>unnest</c> of the ranges the arm was joined to is a function scan, which one process reads whole), and the arm aggregates inside
    /// its own query level, so <c>(server_id, tag_id)</c> are columns of the tables the planner has statistics for: it sees a handful of
    /// groups and picks a hash aggregate per worker. A flat statement (no GROUP BY in the arms, one at the top) hides both columns behind
    /// the <c>UNION ALL</c>, where the planner has no statistics, guesses 200 values for each, 40,000 groups, and at a small
    /// <c>work_mem</c> or after some <c>ANALYZE</c> runs sorts every row of the hourly arm for a group aggregate instead (about 14,000
    /// temp blocks on the million-row test seed). One arm per range and not one <c>EXISTS</c> over the range list: the semi-join takes one
    /// ninth of the rows as two default inequality selectivities, so the arm looks far smaller than it is, and its tag-map and gap joins
    /// can turn into merge joins that sort the hourly rows; the plain bounds around the list would also read every hour between the
    /// first and the last range, the days the day table answers. A pair is read by the hourly arm only when it is a table pair and by a wide arm only when its hour lies in a
    /// wide range, and the plan keeps those two sets apart. The wide side is one arm per DISTINCT <c>[from, to)</c>
    /// (<paramref name="wideRanges"/>: every server that shares the tail shares one scan of it), and each arm carries its own numbered
    /// parameters. Its bounds on <c>collection_time</c> are written plainly so a scan by <c>collection_time</c> is possible, which a
    /// per-server loop must not use (<see cref="QueryStoreSql"/> explains the 13.0 s it cost), and its <c>first_execution_time</c> floor is
    /// the range's own start less the purge margin, the same floor the builder uses for the hour and the wide statement's own for the first
    /// range. Why one arm each and not one <c>CROSS JOIN LATERAL</c> over the ranges: inside a lateral the bounds are the outer row's values,
    /// so the planner cannot see how wide a range is (the head of a window and its tail look alike), takes the range for selective, and adds
    /// the <c>first_execution_time</c> index to the scan by <c>collection_time</c>; that index returns every row of the window and its
    /// servers, so each range paid for the whole window's index entries and the bitmap went lossy. With the values in the arm the planner
    /// sees the real range and scans <c>collection_time</c> alone. A constant floor shared by all ranges was tried first and did not stop
    /// it (PR notes).</para>
    ///
    /// <para>The wide arms bound <c>first_execution_time</c> above by the earlier of the range's own end and the window end, plus
    /// <see cref="QueryStoreIntervalWide.FirstExecUpperSlackSql"/> (#6847). <see cref="QueryStoreSql"/> bounds by the window end. The slack's
    /// reasons (#5523) are about a row's <c>collection_time</c>, not the window: a row collected before the range's end holds a first
    /// execution at most the monitored clock's lead plus a collection cycle after that, which the 12 hours cover. A bound at the window end
    /// let a range early in the window run its <c>(server_id, first_execution_time)</c> index range up to 12 hours past the WINDOW's end,
    /// which PostgreSQL could then AND into the scan of <c>collection_time</c> and read the window's index entries to serve one range.
    /// The table arm and the day arm have no such bound, because the hour and day rows do not carry the column. So the routed answer
    /// equals <see cref="QueryStoreSql"/> except for a row whose first execution is more than 12 hours after its range's end (a monitored
    /// server whose clock runs more than 12 hours fast, which the slack already leaves out): the statement drops it from a window it would
    /// count in a wider one, and the tables keep it every time.</para>
    /// </summary>
    public static string QueryStoreRoutedSqlFor(int wideRanges, bool days = false, int hourlyRanges = 1)
    {
        /* $1 the hourly arms' servers, $2 to $4 their gaps, $5 the window end, then the day pair arrays (when days), the wide arms'
           triples and, last, the hourly arms' (from, to) pairs. */
        const string windowEnd = "$5";
        var first = days ? 8 : 6;
        var hourFirst = first + (3 * wideRanges);
        var text = new System.Text.StringBuilder("WITH partials AS\n(\n");
        for (var arm = 0; arm < System.Math.Max(1, hourlyRanges); arm++)
        {
            var from = "$" + (hourFirst + (2 * arm)).ToString(System.Globalization.CultureInfo.InvariantCulture);
            var to = "$" + (hourFirst + 1 + (2 * arm)).ToString(System.Globalization.CultureInfo.InvariantCulture);
            if (arm > 0)
            {
                text.Append("    UNION ALL\n");
            }

            text.Append($$"""
                SELECT t.server_id, m.tag_id,
                       SUM(t.ec_sum) AS ec_sum,
                       SUM(t.cpu_wsum) AS cpu_wsum,
                       SUM(t.dur_wsum) AS dur_wsum,
                       SUM(t.reads_wsum) AS reads_wsum,
                       SUM(t.writes_wsum) AS writes_wsum,
                       MAX(t.mem_max) AS mem_max
                FROM collect.query_store_hash_hourly AS t
                LEFT JOIN config.query_tag_map AS m
                       ON m.server_id = t.server_id AND m.key_kind = 'hash' AND m.key = t.query_hash
                WHERE t.server_id = ANY($1::integer[])
                AND   t.hour >= {{from}}::timestamp
                AND   t.hour < {{to}}::timestamp
                AND   NOT EXISTS
                      (
                          SELECT 1
                          FROM unnest($2::integer[], $3::timestamp[], $4::timestamp[]) AS g(server_id, gap_from, gap_to)
                          WHERE g.server_id = t.server_id
                          AND   t.hour >= g.gap_from
                          AND   t.hour < g.gap_to
                      )
                GROUP BY t.server_id, m.tag_id

            """);
        }

        if (days)
        {
            text.Append("""
                    UNION ALL
                    SELECT t.server_id, m.tag_id,
                           SUM(t.ec_sum) AS ec_sum,
                           SUM(t.cpu_wsum) AS cpu_wsum,
                           SUM(t.dur_wsum) AS dur_wsum,
                           SUM(t.reads_wsum) AS reads_wsum,
                           SUM(t.writes_wsum) AS writes_wsum,
                           MAX(t.mem_max) AS mem_max
                    FROM unnest($6::timestamp[], $7::integer[]) AS p(day, server_id)
                    JOIN collect.query_store_hash_daily AS t
                           ON t.day = p.day
                          AND t.server_id = p.server_id
                    LEFT JOIN config.query_tag_map AS m
                           ON m.server_id = t.server_id AND m.key_kind = 'hash' AND m.key = t.query_hash
                    GROUP BY t.server_id, m.tag_id

                """);
        }

        for (var arm = 0; arm < wideRanges; arm++)
        {
            var servers = "$" + (first + (3 * arm)).ToString(System.Globalization.CultureInfo.InvariantCulture);
            var from = "$" + (first + 1 + (3 * arm)).ToString(System.Globalization.CultureInfo.InvariantCulture);
            var to = "$" + (first + 2 + (3 * arm)).ToString(System.Globalization.CultureInfo.InvariantCulture);
            text.Append($$"""
                    UNION ALL
                    SELECT q.server_id, m.tag_id,
                           SUM(q.execution_count) AS ec_sum,
                           SUM(q.avg_cpu_time_us * q.execution_count) AS cpu_wsum,
                           SUM(q.avg_duration_us * q.execution_count) AS dur_wsum,
                           SUM(q.avg_logical_io_reads * q.execution_count) AS reads_wsum,
                           SUM(q.avg_logical_io_writes * q.execution_count) AS writes_wsum,
                           MAX(q.max_query_max_used_memory) AS mem_max
                    FROM collect.query_store_interval_wide AS q
                    LEFT JOIN config.query_tag_map AS m
                           ON m.server_id = q.server_id AND m.key_kind = 'hash' AND m.key = q.query_hash
                    WHERE q.server_id = ANY({{servers}}::integer[])
                    AND   q.collection_time >= {{from}}::timestamp
                    AND   q.collection_time < {{to}}::timestamp
                    AND   q.collection_time <= {{windowEnd}}
                    AND   q.first_execution_time >= {{from}}::timestamp - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
                    AND   q.first_execution_time <= LEAST({{to}}::timestamp, {{windowEnd}}) + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
                    GROUP BY q.server_id, m.tag_id

                """);
        }

        text.Append("""
            )
            SELECT p.server_id, p.tag_id,
                   CAST(COALESCE(SUM(p.cpu_wsum), 0) AS double precision) AS cpu_ms,
                   CAST(COALESCE(SUM(p.dur_wsum), 0) AS double precision) AS duration_ms,
                   CAST(COALESCE(SUM(p.reads_wsum), 0) AS double precision) AS logical_reads,
                   CAST(COALESCE(SUM(p.writes_wsum), 0) AS double precision) AS logical_writes,
                   CAST(COALESCE(SUM(p.ec_sum), 0) AS double precision) AS executions,
                   CAST(COALESCE(MAX(p.mem_max), 0) AS double precision) AS peak_memory_pages
            FROM partials AS p
            GROUP BY p.server_id, p.tag_id
            """);
        return text.ToString();
    }

    /// <summary>Procedures, raw tier: <c>collect.procedure_stats</c> deltas keyed by <c>database.schema.name</c>.</summary>
    public static readonly string ProceduresRawSql = $"""
        SELECT q.server_id, m.tag_id,
               CAST(COALESCE(SUM(q.delta_worker_time), 0) AS double precision) AS cpu_ms,
               CAST(COALESCE(SUM(q.delta_elapsed_time), 0) AS double precision) AS duration_ms,
               CAST(COALESCE(SUM(q.delta_logical_reads), 0) AS double precision) AS logical_reads,
               CAST(COALESCE(SUM(q.delta_logical_writes), 0) AS double precision) AS logical_writes,
               CAST(COALESCE(SUM(q.delta_execution_count), 0) AS double precision) AS executions
        FROM collect.procedure_stats AS q
        LEFT JOIN config.query_tag_map AS m
               ON m.server_id = q.server_id AND m.key_kind = 'object'
              AND m.key = COALESCE(q.database_name, '') || '.' || COALESCE(q.schema_name, '') || '.' || COALESCE(q.object_name, '')
        WHERE q.server_id = ANY($1)
        AND   q.collection_time > $2
        AND   q.collection_time <= $3
        AND   q.{TimescaleSupport.IntervalHonestSourceFilter}
        GROUP BY q.server_id, m.tag_id
        """;

    /// <summary>Procedures, hourly tier: <c>collect.procedure_stats_io_hourly</c>.</summary>
    public const string ProceduresHourlySql = """
        SELECT f.server_id, m.tag_id,
               CAST(COALESCE(SUM(f.worker_time_sum), 0) AS double precision) AS cpu_ms,
               CAST(COALESCE(SUM(f.elapsed_time_sum), 0) AS double precision) AS duration_ms,
               CAST(COALESCE(SUM(f.logical_reads_sum), 0) AS double precision) AS logical_reads,
               CAST(COALESCE(SUM(f.logical_writes_sum), 0) AS double precision) AS logical_writes,
               CAST(COALESCE(SUM(f.execution_count_sum), 0) AS double precision) AS executions
        FROM collect.procedure_stats_io_hourly AS f
        LEFT JOIN config.query_tag_map AS m
               ON m.server_id = f.server_id AND m.key_kind = 'object'
              AND m.key = COALESCE(f.database_name, '') || '.' || COALESCE(f.schema_name, '') || '.' || COALESCE(f.object_name, '')
        WHERE f.server_id = ANY($1)
        AND   f.bucket >= $2
        AND   f.bucket < $3$CEIL$
        GROUP BY f.server_id, m.tag_id
        """;

    /// <summary>
    /// #11982: the plan cache over a window with whole built hours in it. The hourly rollup answers the whole hours <c>[$4, $5)</c> and raw
    /// answers the two edges, each edge its own arm with its own bounds: <c>($2, $4)</c> and <c>[$5, $3]</c>. The three parts split the raw
    /// window <c>($2, $3]</c> with no overlap (<see cref="QueryTagRollupIoMid.Plan"/> keeps <c>$2 &lt; $4 &lt; $5 &lt;= $3</c>), so the outer SUM
    /// over the arms is <see cref="PlanCacheRawSql"/>'s total: a bucket stamped at the window start would hold a collection raw leaves out,
    /// and the bucket before <c>$5</c> leaves out the collection at <c>$5</c>, which the tail arm counts. Parameters: $1 server ids, $2 window
    /// start, $3 window end, $4 and $5 the whole hours. The tag join sits inside each arm, so an arm sends one row per server and tag.
    /// </summary>
    public static readonly string PlanCacheMidSql = MidSql(
        "collect.query_stats_io_hourly", "collect.query_stats", "hash", alias => $"{alias}.query_hash");

    /// <summary>#11982: <see cref="PlanCacheMidSql"/>'s procedures twin, over <c>collect.procedure_stats_io_hourly</c> and <c>collect.procedure_stats</c>.</summary>
    public static readonly string ProceduresMidSql = MidSql(
        "collect.procedure_stats_io_hourly", "collect.procedure_stats", "object",
        alias => $"COALESCE({alias}.database_name, '') || '.' || COALESCE({alias}.schema_name, '') || '.' || COALESCE({alias}.object_name, '')");

    private static string MidSql(string hourlyTable, string rawTable, string keyKind, System.Func<string, string> key)
    {
        string Arm(string alias, string measures, string where) => $"""
                SELECT {alias}.server_id, m.tag_id,
                       {measures}
                FROM {(alias == "f" ? hourlyTable : rawTable)} AS {alias}
                LEFT JOIN config.query_tag_map AS m
                       ON m.server_id = {alias}.server_id AND m.key_kind = '{keyKind}'
                      AND m.key = {key(alias)}
                WHERE {alias}.server_id = ANY($1)
                {where}
                GROUP BY {alias}.server_id, m.tag_id
            """;

        const string hourlyMeasures = """
            SUM(f.worker_time_sum) AS cpu_ms,
                       SUM(f.elapsed_time_sum) AS duration_ms,
                       SUM(f.logical_reads_sum) AS logical_reads,
                       SUM(f.logical_writes_sum) AS logical_writes,
                       SUM(f.execution_count_sum) AS executions
            """;
        const string rawMeasures = """
            SUM(q.delta_worker_time) AS cpu_ms,
                       SUM(q.delta_elapsed_time) AS duration_ms,
                       SUM(q.delta_logical_reads) AS logical_reads,
                       SUM(q.delta_logical_writes) AS logical_writes,
                       SUM(q.delta_execution_count) AS executions
            """;
        var filter = $"AND   q.{TimescaleSupport.IntervalHonestSourceFilter}";
        return $"""
            SELECT p.server_id, p.tag_id,
                   CAST(COALESCE(SUM(p.cpu_ms), 0) AS double precision) AS cpu_ms,
                   CAST(COALESCE(SUM(p.duration_ms), 0) AS double precision) AS duration_ms,
                   CAST(COALESCE(SUM(p.logical_reads), 0) AS double precision) AS logical_reads,
                   CAST(COALESCE(SUM(p.logical_writes), 0) AS double precision) AS logical_writes,
                   CAST(COALESCE(SUM(p.executions), 0) AS double precision) AS executions
            FROM (
            {Arm("f", hourlyMeasures, "AND   f.bucket >= $4\n                AND   f.bucket < $5")}
                UNION ALL
            {Arm("q", rawMeasures, "AND   q.collection_time > $2\n                AND   q.collection_time < $4\n                " + filter)}
                UNION ALL
            {Arm("q", rawMeasures, "AND   q.collection_time >= $5\n                AND   q.collection_time <= $3\n                " + filter)}
            ) AS p
            GROUP BY p.server_id, p.tag_id
            """;
    }

    private const string BlockedKey =
        "COALESCE(r.blocked_client_app, '') || chr(31) || COALESCE(r.blocked_login_name, '') || chr(31) || COALESCE(r.blocked_host_name, '') || chr(31) || COALESCE(r.database_name, '')";

    private const string BlockingKey =
        "COALESCE(r.blocking_client_app, '') || chr(31) || COALESCE(r.blocking_login_name, '') || chr(31) || COALESCE(r.blocking_host_name, '') || chr(31) || COALESCE(r.database_name, '')";

    /// <summary>
    /// The two arms over one relation <c>r</c>: a row lands on the blocked side's tag (blocked) and on the blocking side's tag
    /// (caused). <paramref name="with"/> is empty or a WITH list ending in a comma-free CTE; <paramref name="armWhere"/> is the
    /// extra predicate on <c>r</c> (empty when the CTE already applied the window).
    /// </summary>
    private static string BlockingSql(string with, string source, string armWhere, string blockedCount, string causedCount) => $"""
        {with}SELECT s.server_id, s.tag_id,
               CAST(SUM(s.blocked_ms) AS double precision) AS blocked_ms, CAST(SUM(s.caused_ms) AS double precision) AS caused_ms,
               CAST(SUM(s.blocked_n) AS double precision) AS {blockedCount}, CAST(SUM(s.caused_n) AS double precision) AS {causedCount}
        FROM (
            SELECT r.server_id, m.tag_id, COALESCE(r.wait_time_ms, 0) AS blocked_ms, 0 AS caused_ms, 1 AS blocked_n, 0 AS caused_n
            FROM {source} AS r
            LEFT JOIN config.query_tag_map AS m
                   ON m.server_id = r.server_id AND m.key_kind = 'caller' AND m.key = {BlockedKey}
            WHERE r.server_id = ANY($1){armWhere}
            UNION ALL
            SELECT r.server_id, m.tag_id, 0, COALESCE(r.wait_time_ms, 0), 0, 1
            FROM {source} AS r
            LEFT JOIN config.query_tag_map AS m
                   ON m.server_id = r.server_id AND m.key_kind = 'caller' AND m.key = {BlockingKey}
            WHERE r.server_id = ANY($1){armWhere}
        ) AS s
        GROUP BY s.server_id, s.tag_id
        """;

    /// <summary>
    /// Blocking, blocked-process reports (#7163): the wait lands on the blocked side's tag (blocked) and on the blocking side's
    /// tag (caused). The reports are collapsed to WAITS first (<see cref="BlockingWaits.WaitsCteSql"/>, the definition the
    /// alert, the fleet tile and the daily summary share): SQL Server writes a report every threshold interval, each carrying
    /// the wait so far, so summing the rows added a wait up about eleven times over a one-minute wait. <c>blocked_ms</c> and
    /// <c>caused_ms</c> are the longest report of each wait and the counts are waits; a parallel query's thread waiting on its own
    /// session is no wait (<see cref="BlockingWaits.NotSelfWaitSql"/>). The tag keys are the longest report's caller columns.
    /// <see cref="EventFloorPlaceholder"/> (#7204) adds the <c>collection_time</c> floor ($4) inside the CTE, so the chunk exclusion applies before the collapse.
    /// The columns keep the names <c>blocked_reports</c> and <c>caused_reports</c>, the section's contract.
    /// </summary>
    public static readonly string BlockingReportsSql = BlockingSql(
        "WITH " + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.Postgres, "rw",
            """
            SELECT server_id, blocked_spid, blocking_spid, event_time, wait_time_ms, database_name,
                   blocked_client_app, blocked_login_name, blocked_host_name, blocking_client_app, blocking_login_name, blocking_host_name
            FROM collect.blocked_process_reports AS r
            WHERE server_id = ANY($1) AND event_time > $2 AND event_time <= $3
            """ + EventFloorPlaceholder,
            ["server_id"]) + "\n",
        "rw", string.Empty, "blocked_reports", "caused_reports");

    /// <summary>Blocking, DMV snapshots: the same two sides over the always-on DMV sample, one row per sample (a still-open wait repeats once per sample); a parallel query's self-wait rows are left out.</summary>
    public static readonly string BlockingSnapshotsSql = BlockingSql(
        string.Empty, "collect.dmv_blocking_snapshots",
        " AND r.collection_time > $2 AND r.collection_time <= $3 AND " + BlockingWaits.NotSelfWaitSql, "blocked_snapshots", "caused_snapshots");

    /// <summary>The deadlock graphs of the window, newest first, up to $4; the processes are parsed in C# (a graph is XML). $5 is the <c>collection_time</c> floor (<see cref="EventWindowFloor"/>, #7204): without it the fleet read opens and sorts every retained chunk.</summary>
    public const string DeadlockGraphsSql = """
        SELECT server_id, deadlock_id, deadlock_graph_xml, deadlock_time
        FROM collect.deadlocks
        WHERE server_id = ANY($1)
        AND   deadlock_time > $2
        AND   deadlock_time <= $3
        AND   collection_time >= $5
        ORDER BY deadlock_time DESC, deadlock_id DESC
        LIMIT $4
        """;

    /// <summary>
    /// PostgreSQL (#12363): the stored active-session samples of the window grouped by the session identity a tag rule can match
    /// (<c>application_name</c>, user, client address, database), in C# resolved to a tag by <c>PgQueryTagRules</c>. The window is half-open
    /// (start, end]. <c>collect.pg_session_states</c> is an exception table that stores a session only past the collector's floors, so
    /// the counts are sampled sessions, never CPU time and never every active session. A redacted row has no state and counts nowhere.
    /// <c>comment_tags</c> is the statement-comment tags the collector parsed (a <c>comment</c> rule matches them), and
    /// <c>comment_maybe_cut_samples</c> counts the active samples whose statement text reached <c>track_activity_query_size</c>, where a trailing comment may be lost.
    /// </summary>
    public const string PgSessionSamplesSql = """
        SELECT
            server_id,
            application_name,
            username,
            client_addr,
            database_name,
            COUNT(*) FILTER (WHERE state = 'active')                                   AS active_session_samples,
            COUNT(*) FILTER (WHERE state = 'active' AND wait_event_type IS NOT NULL)   AS waiting_session_samples,
            comment_tags,
            COUNT(*) FILTER (WHERE state = 'active' AND comment_maybe_cut)             AS comment_maybe_cut_samples
        FROM collect.pg_session_states
        WHERE server_id = ANY($1)
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   coalesce(backend_type, 'client backend') = 'client backend'
        AND   NOT coalesce(state_is_redacted, false)
        GROUP BY server_id, application_name, username, client_addr, database_name, comment_tags
        HAVING COUNT(*) FILTER (WHERE state = 'active') > 0
        """;

    /// <summary>The map rows for the deadlock processes: only the servers in the call ($1) and only the caller keys the window's processes carry ($2), never every caller row of the fleet.</summary>
    public const string CallerMapSql = """
        SELECT server_id, key, tag_id
        FROM config.query_tag_map
        WHERE server_id = ANY($1) AND key_kind = 'caller' AND key = ANY($2)
        """;

    /// <summary>The caller key of one process, as the sighting hook builds it.</summary>
    public static string CallerKey(string? application, string? login, string? host, string? database) =>
        (application ?? string.Empty) + '\u001F' + (login ?? string.Empty) + '\u001F' + (host ?? string.Empty) + '\u001F' + (database ?? string.Empty);
}

/// <summary>One measure. <paramref name="Scale"/> divides the stored value (microseconds to milliseconds); <paramref name="Peak"/> takes the maximum instead of the sum.</summary>
public sealed record QueryTagRollupMeasure(string Name, double Scale = 1, bool Peak = false);

/// <summary>One source's section: its name, its measures in the SQL's column order, and the measure the rows are ordered by, descending.</summary>
public sealed record QueryTagRollupSection(string Name, IReadOnlyList<QueryTagRollupMeasure> Measures, string OrderMeasure)
{
    /// <summary>Plan cache (query_stats).</summary>
    public static readonly QueryTagRollupSection PlanCache = new("plan_cache",
        [new("cpu_ms", Scale: 1000), new("duration_ms", Scale: 1000), new("logical_reads"), new("logical_writes"), new("executions")], "cpu_ms");

    /// <summary>Query Store.</summary>
    public static readonly QueryTagRollupSection QueryStore = new("query_store",
        [new("cpu_ms", Scale: 1000), new("duration_ms", Scale: 1000), new("logical_reads"), new("logical_writes"), new("executions"),
         new("peak_memory_pages", Peak: true)], "cpu_ms");

    /// <summary>Procedures (procedure_stats).</summary>
    public static readonly QueryTagRollupSection Procedures = new("procedures",
        [new("cpu_ms", Scale: 1000), new("duration_ms", Scale: 1000), new("logical_reads"), new("logical_writes"), new("executions")], "cpu_ms");

    /// <summary>Blocked-process reports.</summary>
    public static readonly QueryTagRollupSection BlockingReports = new("blocking_reports",
        [new("blocked_ms"), new("caused_ms"), new("blocked_reports"), new("caused_reports")], "blocked_ms");

    /// <summary>DMV blocking snapshots.</summary>
    public static readonly QueryTagRollupSection BlockingSnapshots = new("blocking_snapshots",
        [new("blocked_ms"), new("caused_ms"), new("blocked_snapshots"), new("caused_snapshots")], "blocked_ms");

    /// <summary>PostgreSQL (#12363): sampled active sessions from the stored session samples. Sample counts, not time and not CPU.</summary>
    public static readonly QueryTagRollupSection PgActiveSessions = new("pg_active_sessions",
        [new("active_session_samples"), new("waiting_session_samples")], "active_session_samples");

    /// <summary>Deadlocks: the count of graphs holding the tag (not additive) and the processes of the tag.</summary>
    public static readonly QueryTagRollupSection Deadlocks = new("deadlocks",
        [new("deadlocks"), new("processes")], "deadlocks");
}
