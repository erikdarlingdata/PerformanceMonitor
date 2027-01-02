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
/// Resource use by query tag (#5983), one statement per source, shared by <c>get_resource_use_by_tag</c> and the
/// Viewer's by-tag view (#5988). Every statement returns <c>server_id</c>, <c>tag_id</c> (NULL = untagged) and the
/// <see cref="QueryTagRollupSection"/> measures, one tag per key.
/// <para>$1 server ids, $2/$3 window (naive UTC), except <see cref="QueryStoreSql"/>. Hourly statements bind the rollup
/// ceiling as $4 (<see cref="CeilingPlaceholder"/>).</para>
/// <para>Sections are never added together, since they count the same executions. A caller key is
/// <c>application, login, host, database</c> joined by <c>U+001F</c> (#5980), an object key <c>database.schema.name</c>.</para>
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
    /// Query Store from <c>query_store_interval_wide</c>, one statement for all gated servers with per-server lower bounds
    /// (#6794). $1 server ids, $2 read starts, $3 window end, $4 the earliest start, a constant floor that prunes day
    /// partitions.
    /// <para>The <c>collection_time</c> bounds are written as interval differences on purpose: plain bounds let the planner
    /// use the partition's <c>collection_time</c> index, which is not keyed by server, so each per-server loop walks the
    /// whole day (#6800).</para>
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
    /// Fleet form of <see cref="QueryStoreSql"/> (#6800): built whole hours from <c>query_store_hash_hourly</c>, the rest
    /// from the wide table (<see cref="QueryTagRollupHashRoute"/>). $1 hourly servers, $2 to $4 their gaps (half-open),
    /// $5 window end, then (with <paramref name="days"/>) day pairs $6/$7, three per wide range, then two per hourly range
    /// (<paramref name="hourlyRanges"/>, at least one).
    /// <para>Arms yield partials per <c>(server_id, tag_id)</c>, and the tag map is a LEFT join inside each so untagged
    /// hashes stay (#7240). Hourly arms group after the join, not by <c>query_hash</c>, or the aggregate spills past the
    /// <c>mcp</c> and <c>viewer</c> roles' <c>temp_file_limit</c>.</para>
    /// <para>One arm per range with plain <c>hour</c> bounds, so the planner gets statistics on <c>(server_id, tag_id)</c>
    /// and hash aggregates, rather than a <c>UNION ALL</c> or <c>EXISTS</c> form (#7365). Each wide range
    /// (<paramref name="wideRanges"/>) has its own parameters, since <c>CROSS JOIN LATERAL</c> hides its width. Its plain
    /// <c>collection_time</c> bounds must not be used by the per-server loop (<see cref="QueryStoreSql"/>).</para>
    /// <para>Wide arms cap <c>first_execution_time</c> at the range end plus
    /// <see cref="QueryStoreIntervalWide.FirstExecUpperSlackSql"/> (#6847), not the window end, so the result differs only
    /// for a row first executed more than 12 hours after its range end (a clock more than 12 hours fast).</para>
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
    /// The plan cache with whole built hours (#11982): rollup over <c>[$4, $5)</c>, raw over the edges <c>($2, $4)</c> and
    /// <c>[$5, $3]</c>, no overlap (<see cref="QueryTagRollupIoMid.Plan"/>), so the total equals
    /// <see cref="PlanCacheRawSql"/>'s. $1 server ids, $2/$3 window.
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
    /// The two arms, each over its relation <c>r</c>: a row lands on the blocked side's tag (blocked) and on the blocking side's tag
    /// (caused). <paramref name="with"/> is empty or a WITH list ending in a comma-free CTE. <paramref name="armWhere"/> is the extra
    /// predicate on <c>r</c>, empty when the CTE already applied the window. The blocked side keeps the rows where
    /// <paramref name="blockedRow"/> is 1, the caused side keeps every row.
    /// </summary>
    private static string BlockingSql(string with, string blockedSource, string causedSource, string armWhere, string blockedRow, string blockedCount, string causedCount) => $"""
        {with}SELECT s.server_id, s.tag_id,
               CAST(SUM(s.blocked_ms) AS double precision) AS blocked_ms, CAST(SUM(s.caused_ms) AS double precision) AS caused_ms,
               CAST(SUM(s.blocked_n) AS double precision) AS {blockedCount}, CAST(SUM(s.caused_n) AS double precision) AS {causedCount}
        FROM (
            SELECT b.server_id, b.tag_id, b.wait_ms AS blocked_ms, 0 AS caused_ms, 1 AS blocked_n, 0 AS caused_n
            FROM (
                SELECT r.server_id, m.tag_id, COALESCE(r.wait_time_ms, 0) AS wait_ms, {blockedRow} AS blocked_row
                FROM {blockedSource} AS r
                LEFT JOIN config.query_tag_map AS m
                       ON m.server_id = r.server_id AND m.key_kind = 'caller' AND m.key = {BlockedKey}
                WHERE r.server_id = ANY($1){armWhere}
            ) AS b
            WHERE b.blocked_row = 1
            UNION ALL
            SELECT r.server_id, m.tag_id, 0, COALESCE(r.wait_time_ms, 0), 0, 1
            FROM {causedSource} AS r
            LEFT JOIN config.query_tag_map AS m
                   ON m.server_id = r.server_id AND m.key_kind = 'caller' AND m.key = {BlockingKey}
            WHERE r.server_id = ANY($1){armWhere}
        ) AS s
        GROUP BY s.server_id, s.tag_id
        """;

    /// <summary>
    /// Blocked-process reports (#7163): the wait lands on the blocked and blocking sides' tags. Reports are collapsed to
    /// waits first (<see cref="BlockingWaits.WaitsCteSql"/>), as SQL Server repeats each wait every threshold interval:
    /// per session for the blocked side, so a wait whose blocker changed counts once, and per blocker for the caused side.
    /// Self-waits are excluded (<see cref="BlockingWaits.NotSelfWaitSql"/>). <see cref="EventFloorPlaceholder"/> puts the
    /// floor inside the CTE so chunks are excluded first (#7204).
    /// </summary>
    public static readonly string BlockingReportsSql = BlockingSql(
        $"""
            WITH reports AS (
            SELECT server_id, blocked_spid, blocking_spid, event_time, wait_time_ms, database_name, {SnapshotSessionScope.OfRow("r.")} AS session_scope,
                   blocked_client_app, blocked_login_name, blocked_host_name, blocking_client_app, blocking_login_name, blocking_host_name
            FROM collect.blocked_process_reports AS r
            WHERE server_id = ANY($1) AND event_time > $2 AND event_time <= $3
            """ + EventFloorPlaceholder + "\n),"
        + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.Postgres, "sw", "SELECT * FROM reports", ["server_id", "session_scope"], grouping: BlockingWaits.WaitGrouping.PerSession) + ","
        + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.Postgres, "rw", "SELECT * FROM reports", ["server_id", "session_scope"], grouping: BlockingWaits.WaitGrouping.PerBlocker) + "\n",
        "sw", "rw", string.Empty, "1", "blocked_reports", "caused_reports");

    /// <summary>Blocking, DMV snapshots: the same two sides over the always-on DMV sample. The blocked side counts a session once per sample, at its
    /// longest wait, and the caused side counts every blocker's row (a still-open wait repeats in each sample). A parallel query's self-wait rows are left out.</summary>
    public static readonly string BlockingSnapshotsSql = BlockingSql(
        string.Empty, "collect.dmv_blocking_snapshots", "collect.dmv_blocking_snapshots",
        " AND r.collection_time > $2 AND r.collection_time <= $3 AND " + BlockingWaits.NotSelfWaitSql,
        BlockingWaits.SnapshotSessionRowSql("r.server_id, r.collection_time", SnapshotSessionScope.OfRow("r.")), "blocked_snapshots", "caused_snapshots");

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
    /// PostgreSQL active-session samples grouped by the identity a tag rule matches, resolved in C# by
    /// <c>PgQueryTagRules</c> (#12363). Window is (start, end]. Sessions are stored past collector floors, so counts are
    /// samples, not CPU time. <c>client_addr</c> is stripped of its mask (#12643).
    /// <c>comment_maybe_cut_samples</c> counts statement text cut at <c>track_activity_query_size</c>.
    /// </summary>
    public const string PgSessionSamplesSql = """
        SELECT
            server_id,
            application_name,
            username,
            split_part(client_addr, '/', 1)                                            AS client_addr,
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
        GROUP BY server_id, application_name, username, split_part(client_addr, '/', 1), database_name, comment_tags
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
