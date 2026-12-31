/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;

namespace PerformanceMonitor.Darling.Service.Mcp;

/* #12489: the Query Store top reads and their window probes. */
internal static partial class DarlingDataReader
{
    /* ─────────────────────────── query store ─────────────────────────── */

    /// <summary>
    /// Reads <see cref="QueryStoreWindowFloorSql"/> through <see cref="RawWindowFloor.GetAsync"/> at the MCP read deadline. Null when
    /// the window holds nothing. Unfiltered: the floor is a property of the tier, so a database or module filter does not narrow it.
    /// </summary>
    public static Task<DateTime?> GetQueryStoreWindowFloorAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default) =>
        RawWindowFloor.GetAsync(postgres, RawWindowFloor.Table.QueryStoreStats, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>
    /// #4231's <c>query_stats</c> arm of the same probe: <c>get_top_queries_by_cpu</c> reads the raw table only, which is dropped
    /// at 4 days on a store with the rollups armed (see <see cref="GetQueryStoreWindowFloorAsync"/>).
    /// </summary>
    public static Task<DateTime?> GetQueryStatsWindowFloorAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default) =>
        RawWindowFloor.GetAsync(postgres, RawWindowFloor.Table.QueryStats, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>What an empty top-queries ranking over raw <c>query_stats</c> left unsaid (#6127): how many snapshots the window
    /// stored, and where the newest one that carries a measured delta sits.</summary>
    public sealed record QueryStatsSnapshotProbe(long SnapshotsInWindow, DateTime? NewestMeasuredDeltaAt);

    /// <summary>
    /// #6127: the ranking reads only rows with a measured delta, so a window of snapshots without one (a plan sighted once, or again
    /// with unmoved counters) answered "no query stats". This counts the window's snapshots regardless of delta and finds the newest
    /// snapshot at or before the window's end that carries one (the predicate of <see cref="TopQueriesSql"/>). Same database filter.
    /// </summary>
    public static async Task<QueryStatsSnapshotProbe> GetQueryStatsSnapshotProbeAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        var sql = $"""
            SELECT
                (SELECT COUNT(*) FROM query_stats
                 WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
                 AND   ($4::text[] IS NULL OR database_name = ANY($4))) AS snapshots,
                (SELECT MAX(collection_time) FROM query_stats
                 WHERE server_id = $1 AND collection_time <= $3
                 AND   ($4::text[] IS NULL OR database_name = ANY($4))
                 AND   {TimescaleSupport.IntervalHonestSourceFilter}
                 AND   (delta_execution_count > 0 OR delta_elapsed_time > 0)) AS newest_measured
            """;
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        AddDatabases(command, databases);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new QueryStatsSnapshotProbe(
            reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
            reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc));
    }

    /// <summary>
    /// #4231's <c>procedure_stats</c> arm of the same probe, for <c>get_top_procedures_by_cpu</c>.
    /// </summary>
    public static Task<DateTime?> GetProcedureStatsWindowFloorAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default) =>
        RawWindowFloor.GetAsync(postgres, RawWindowFloor.Table.ProcedureStats, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>
    /// Top Query Store groups over the window, the viewer's <c>QueryStoreTopSql</c> projected. Averages are weighted by
    /// execution count (#7169), rank is <c>SUM(avg_duration_us * execution_count)</c>, and it over-fetches by 5 for the
    /// WAITFOR trim. $1 server_id, $2/$3 window (naive UTC), $4 top, $5 database (NULL = all), $6 execution outcome
    /// (NULL = all), $7 module_name (NULL = all, applied before ranking and cap) (#3953).
    /// </summary>
    public static readonly string QueryStoreTopSql = QueryStoreTopRawPrefix + QueryStoreTopSuffix;

    /// <summary>
    /// The raw read's head (#3953): the interval dedupe over the raw Query Store slice plus the $6 execution-outcome filter before the
    /// ROW_NUMBER partition. <see cref="QueryStoreTopSuffix"/> is shared with <see cref="QueryStoreTopTableSql"/> so the two cannot
    /// drift above <c>ranked</c>. $1 server_id, $2/$3 window (naive UTC), $4 top, $5 database, $6 execution outcome.
    /// </summary>
    private const string QueryStoreTopRawPrefix = $$"""
        WITH deduped AS (
            /* LOAD-BEARING (correctness, not just perf) — #1841. query_store_stats rows are CUMULATIVE
               per-Query-Store-interval snapshots, and the collector re-fetches the OPEN interval every
               cycle as its last_execution_time advances, so the SAME interval (same first_execution_time)
               is stored repeatedly with a growing execution_count. SUM(execution_count) over the raw rows
               reports 10 + 25 + 40 for an interval that reached 40, and the execution-weighted
               averages would count a re-collected interval again at its own execution count. This surface feeds
               BOTH the MCP tool and the REST route, so un-deduped numbers reach an agent's reasoning as
               readily as the web dashboard. Twins the viewer's QueryStoreTopSql.

               replica_role and execution_type_desc are in the partition because the aggregate below is
               grouped (or MAXed) on them: the dedup key must be at least as fine as the read's own row
               identity, or dedup would drop a row the read must return rather than de-duplicate one. */
            SELECT
                *,
                ROW_NUMBER() OVER
                (
                    PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                    ORDER BY collection_time DESC, execution_count DESC
                ) AS rn
            FROM query_store_stats
            WHERE server_id = $1
            /* #7814: the window is the interval's own start, the expression the web duration strip's bars are keyed on
               (get_query_store_duration_trend, #1892), so a window's rows are the intervals its bars draw. It was collection_time,
               which trails the interval's start by up to its length: an interval collected inside the window but started before it
               was returned with no bar, and the window's last interval, collected after its end, was missing. Legacy rows have no
               interval start and keep collection_time. The collection_time bounds below are chunk exclusion, not filters, as in the
               Viewer's read (#7776): the floor is implied by the predicate (an interval is collected after it starts; the hour is
               clock-skew slack) and the ceiling is the longest a row's collection trails its interval's start
               (QueryStoreIntervalWide.CollectionCeiling). They keep
               idx_query_store_stats_time (server_id, collection_time) and the hypertable's chunk pruning; the start predicate is a
               residual filter on the rows they bring back. */
        {{QueryStoreTopRawWindowSql}}
            /* Filtered HERE, before the ROW_NUMBER, not after it: execution_type_desc is in the partition,
               so dropping the other outcomes first cannot change which row wins any partition, and the window
               sort then sees only the outcome asked for. */
            AND   ($6::text IS NULL OR execution_type_desc = $6)
        ),
        """;

    /// <summary>
    /// The raw read's window, collection-time and database predicates, shared by <see cref="QueryStoreTopRawPrefix"/> and
    /// <see cref="QueryStoreWindowProbeRawRowsSql"/> so the probe reads the rows the top read ranks. $2/$3 window (naive UTC,
    /// half-open by interval start), $5 databases (NULL = all). #10959: the collection-time floor is an hour of slack plus
    /// <see cref="QueryStoreClockAhead.ApplyAsync"/>'s skew, keeping rows from a server clock that runs ahead.
    /// </summary>
    private const string QueryStoreTopRawWindowSql = $$"""
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   collection_time >= $2 - {{QueryStoreClockAhead.CollectionFloorSql}}
            AND   collection_time <= $3 + {{QueryStoreIntervalWide.CollectionCeilingSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>The select list both arms of <see cref="QueryStoreTopTableSplitPrefix"/> project: the columns <c>ranked</c>
    /// (<see cref="QueryStoreTopRankedHead"/>, with the self-statement and tag slots) reads from <c>deduped</c>, and the literal <c>rn</c> of
    /// <see cref="QueryStoreTopTablePrefix"/> (#10417). Naming them keeps the query text and the other wide columns out of the UNION ALL and the
    /// CTE. The WHERE of each arm reads its own columns whatever this list holds.</summary>
    private const string QueryStoreTopTableSplitSelect =
        "database_name, query_id, plan_id, query_hash, execution_type_desc, module_name, replica_role, execution_count, avg_duration_us, "
        + "avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, last_execution_time, query_plan_hash, 1 AS rn";

    /// <summary>The predicates both arms repeat: the database list ($5) and the execution outcome ($6).</summary>
    private const string QueryStoreTopTableSplitTrailing =
        "            AND   ($5::text[] IS NULL OR database_name = ANY($5))\n"
        + "            AND   ($6::text IS NULL OR execution_type_desc = $6)";

    /// <summary>Everything from <c>ranked</c> down, shared by <see cref="QueryStoreTopSql"/> and <see cref="QueryStoreTopTableSql"/>,
    /// whose prefixes both produce one row per identity. $7 (module_name) sits here, after <c>WHERE rn = 1</c> and before
    /// <c>LIMIT $8</c> (the round's candidate limit), pinned by <c>QueryStoreSql_AppliesModuleFilterAfterDedupAndBeforeRankingLimit</c>.
    /// module_name is not a GROUP BY key (<c>MAX(module_name)</c>), so it must filter the deduplicated rows before the GROUP BY.</summary>
    private const string QueryStoreTopRankedHead = $$"""
        ranked AS (
            SELECT
                database_name,
                query_id,
                plan_id,
                query_hash,
                /* A GROUP BY key, like replica_role below: Query Store keeps Regular, Aborted and Exception
                   executions of one plan in separate runtime-stats rows, and averaging them together would
                   blend a timeout's duration into the plan's normal cost. One row per outcome instead. */
                execution_type_desc,
                MAX(module_name) AS module_name,
                /* A GROUP BY key, not MAX(): an AG's Query Store for secondary replicas (2022+) keeps ONE
                   shared store on the primary holding every replica's rows, so grouping without it would
                   average primary and secondary workload into a single blended row. No-op on a
                   standalone/non-AG server, where every row shares one value. */
                replica_role,
                CAST(SUM(execution_count) AS bigint) AS total_executions,
                {{QueryStoreWeightedAverage.DurationUs}} / 1000.0 AS avg_duration_ms,
                {{QueryStoreWeightedAverage.CpuTimeUs}} / 1000.0 AS avg_cpu_time_ms,
                {{QueryStoreWeightedAverage.LogicalReads}} AS avg_logical_reads,
                {{QueryStoreWeightedAverage.LogicalWrites}} AS avg_logical_writes,
                {{QueryStoreWeightedAverage.PhysicalReads}} AS avg_physical_reads,
                {{QueryStoreWeightedAverage.Rowcount}} AS avg_rowcount,
                MAX(last_execution_time) AS last_execution_time,
                MAX(query_plan_hash) AS query_plan_hash
            FROM deduped
            WHERE rn = 1
            AND   ($7::text IS NULL OR module_name = $7)
            /*SELFKEY:deduped*/
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            ORDER BY {{QueryStoreWeightedAverage.RankByDuration}} DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            LIMIT $8
        ),

        """;

    /// <summary>#13200: <see cref="QueryStoreTopRankedHead"/> with one row per database and query hash: every plan, outcome and replica row of
    /// the query is summed before the ranking and the cut.</summary>
    private static string QueryStoreTopRankedByQueryHead => $$"""
        by_query AS (
            SELECT
                database_name,
                {{QueryStoreTopIdRuns}}
                CAST(NULL AS bigint) AS plan_id,
                query_hash,
                CAST(NULL AS text) AS execution_type_desc,
                MAX(module_name) AS module_name,
                CAST(NULL AS text) AS replica_role,
                CAST(SUM(execution_count) AS bigint) AS total_executions,
                {{QueryStoreWeightedAverage.DurationUs}} / 1000.0 AS avg_duration_ms,
                {{QueryStoreWeightedAverage.CpuTimeUs}} / 1000.0 AS avg_cpu_time_ms,
                {{QueryStoreWeightedAverage.LogicalReads}} AS avg_logical_reads,
                {{QueryStoreWeightedAverage.LogicalWrites}} AS avg_logical_writes,
                {{QueryStoreWeightedAverage.PhysicalReads}} AS avg_physical_reads,
                {{QueryStoreWeightedAverage.Rowcount}} AS avg_rowcount,
                MAX(last_execution_time) AS last_execution_time,
                CAST(NULL AS text) AS query_plan_hash
            FROM deduped
            WHERE rn = 1
            AND   ($7::text IS NULL OR module_name = $7)
            /*SELFKEY:deduped*/
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_hash
            ORDER BY {{QueryStoreWeightedAverage.RankByDuration}} DESC, database_name, query_hash
            LIMIT $8
        ),

        """ + QueryStoreTopByQueryTextIdSql;

    /// <summary>The highest and the lowest query id of a grouped row, each in an array with that id's own last execution in microseconds
    /// (negative for the lowest, so MIN takes the latest). A text is of the statement that ran under its id, not of the group's newest run.</summary>
    private const string QueryStoreTopIdRuns = """
        MAX(ARRAY[query_id, CAST(date_part('epoch', last_execution_time) * 1000000 AS bigint)]) FILTER (WHERE query_id IS NOT NULL) AS highest_run,
                        MIN(ARRAY[query_id, CAST(date_part('epoch', last_execution_time) * -1000000 AS bigint)]) FILTER (WHERE query_id IS NOT NULL) AS lowest_run,
        """;

    /// <summary>The grouped rows with the query id whose text the tail shows: the highest, or the lowest when the text of the highest is not
    /// stored or is of a later statement (#14177). The collector writes a new id's runtime rows before its text.</summary>
    private static string QueryStoreTopByQueryTextIdSql => $$"""
        ranked AS (
            SELECT
                g.database_name,
                c.run[1] AS query_id,
                TIMESTAMP 'epoch' + ABS(c.run[2]) * INTERVAL '1 microsecond' AS text_execution_time,
                g.plan_id,
                g.query_hash,
                g.execution_type_desc,
                g.module_name,
                g.replica_role,
                g.total_executions,
                g.avg_duration_ms,
                g.avg_cpu_time_ms,
                g.avg_logical_reads,
                g.avg_logical_writes,
                g.avg_physical_reads,
                g.avg_rowcount,
                g.last_execution_time,
                g.query_plan_hash
            FROM by_query AS g
            CROSS JOIN LATERAL
            (
                SELECT
                    CASE WHEN EXISTS
                              (
                                  SELECT 1
                                  FROM query_store_text AS x
                                  WHERE x.server_id = $1
                                  AND   x.database_name = g.database_name
                                  AND   x.query_id = g.highest_run[1]
                                  AND   x.query_sql_text IS NOT NULL
                                  AND   {{QueryStoreTextStore.OfThisStatement("x", "TIMESTAMP 'epoch' + g.highest_run[2] * INTERVAL '1 microsecond'")}}
                              )
                         THEN g.highest_run
                         ELSE g.lowest_run
                    END AS run
                OFFSET 0
            ) AS c
        ),

        """;

    /// <summary>The run the tail tests a text against. The grouped read tests the run of the id it shows.</summary>
    private const string QueryStoreTopTextTime = "r.last_execution_time";

    /// <summary><see cref="QueryStoreTopTail"/> for the interval-start-hour read (#10929, <see cref="QueryStoreTopStartHours.BuildSql"/>), which shares it.</summary>
    internal static string QueryStoreTopTailSql => QueryStoreTopTail;

    /// <summary>The outer read from <c>txt AS</c> (#10417) down: the batch text lookup, the WAITFOR self-exclusion,
    /// the final <c>ORDER BY</c> and <c>LIMIT $4</c>. It reads only <c>ranked</c>'s column list, so
    /// <see cref="QueryStoreTopSuffix"/> (the raw and the interval-table reads) and <see cref="QueryStoreTopDailyTableSql"/>
    /// (the daily-summary read) share this one text and cannot drift apart below <c>ranked</c>.</summary>
    private static string QueryStoreTopTail => $$"""
        /* #10417: the text of every candidate key, resolved once for the whole set, not once for each row the page reaches.
           txt is the collect.query_store_text row by key (one row per query_id, where the collector lands text once the separate fetch
           is on), and fb is the newest inline text collected inside the read's own window ($2 through $3) for the keys txt has none for,
           which is where text lived before the cutover. Both are MATERIALIZED so each runs once. A key with neither stays NULL. */
        txt AS MATERIALIZED (
            SELECT k.database_name, k.query_id, x.query_sql_text AS t1, x.first_compiled
            FROM (SELECT DISTINCT database_name, query_id FROM ranked) AS k
            LEFT JOIN query_store_text AS x
                   ON x.server_id = $1
                  AND x.database_name = k.database_name
                  AND x.query_id = k.query_id
        ),
        fb AS MATERIALIZED (
            SELECT DISTINCT ON (s.database_name, s.query_id) s.database_name, s.query_id, s.query_text
            FROM query_store_stats AS s
            WHERE s.server_id = $1
            /* #5420: bounded to the read's own window ($2 through $3, the same bound the fact rows above were read with). A query whose
               only inline text is older than the window shows none, as a query with no text at all does. Twins the Viewer's tail. */
            AND   s.collection_time > $2
            AND   s.collection_time <= $3
            AND   s.query_text IS NOT NULL
            AND   (s.database_name, s.query_id) IN (SELECT database_name, query_id FROM txt WHERE t1 IS NULL)
            ORDER BY s.database_name, s.query_id, s.collection_time DESC, s.collection_id DESC
        ),
        page AS (
        SELECT
            p.database_name,
            p.query_id,
            p.plan_id,
            p.query_hash,
            p.query_plan_hash,
            p.execution_type_desc,
            p.module_name,
            p.total_executions,
            p.avg_duration_ms,
            p.avg_cpu_time_ms,
            p.avg_logical_reads,
            p.avg_logical_writes,
            p.avg_physical_reads,
            p.avg_rowcount,
            p.last_execution_time,
            p.query_text,
            p.replica_role,
            ROW_NUMBER() OVER (ORDER BY p.sort_cost DESC, p.database_name, p.query_id, p.plan_id, p.query_hash, p.execution_type_desc, p.replica_role) AS page_ord
        FROM (
            /* #5815: the candidates are sorted BEFORE the text join and the page keeps that order, so the LIMIT $4 below stops at the
               row that fills the page. The order is page_ord's
               own, so the rows, their order and page_ord are the same for every candidate limit. sort_cost is the page_ord sort
               expression, projected so the outer ORDER BY matches the inner sort and the planner adds no second sort above the join. */
            SELECT r.*, t.query_text
            FROM (
                SELECT k.*, k.total_executions * k.avg_duration_ms AS sort_cost
                FROM ranked AS k
                ORDER BY k.total_executions * k.avg_duration_ms DESC, k.database_name, k.query_id, k.plan_id, k.query_hash, k.execution_type_desc, k.replica_role
            ) AS r
            /* #2150, #10417: the text is resolved in one place so the projection and the WAITFOR and self-statement tests below all read
               one t.query_text: the query_store_text row first, else the newest inline text (txt and fb above). A key with a NULL
               database or query id matches nothing in either, so its text is NULL. */
            LEFT JOIN (
                SELECT txt.database_name, txt.query_id, COALESCE(txt.t1, fb.query_text) AS query_sql_text, txt.first_compiled
                FROM txt
                LEFT JOIN fb
                       ON fb.database_name = txt.database_name
                      AND fb.query_id = txt.query_id
            ) AS s
                   ON s.database_name = r.database_name
                  AND s.query_id = r.query_id
            /* #14177: a row that last ran before the stored statement was first compiled is of an earlier statement of its query id. */
            CROSS JOIN LATERAL (SELECT {{QueryStoreTextStore.TextFor("s", QueryStoreTopTextTime)}} AS query_text) AS t
            /* #6665: the monitor's own statement is left out here too, before the LIMIT, by the shared read-side predicate
               (QueryStoreSelfStatement): on Darling its row is stored, because the collector's drop tests an inline text column
               that the separate text fetch leaves empty, and the marker is only in the text resolved above. */
        {{QueryStoreTopShowableTextSql}}
            ORDER BY r.sort_cost DESC, r.database_name, r.query_id, r.plan_id, r.query_hash, r.execution_type_desc, r.replica_role
            LIMIT $4
        ) AS p
        ORDER BY page_ord
        )
        /* #5313: the candidate count rides on its own row, joined to the page, so a round whose candidates were
           ALL trimmed (every one a WAITFOR statement) still reports it; an empty page used to read as
           exhausted. page_ord is NULL on that row, which is how the caller tells it from a page row. */
        SELECT p.*, c.candidate_count
        FROM (SELECT COUNT(*) AS candidate_count FROM ranked) AS c
        LEFT JOIN page AS p ON TRUE
        ORDER BY p.page_ord
        """;

    /// <summary>
    /// The text lookup of one key <c>r</c> (database, query id): the <c>query_store_text</c> row, else the newest inline text
    /// collected in <c>$2</c> through <c>$3</c>. Used only by <see cref="QueryStoreWindowProbeTextTestSql"/>: the probe tests a few keys
    /// and stops at the first showable one, where <see cref="QueryStoreTopTail"/>'s batch CTEs would read text it never reaches.
    /// Each line carries the indentation it renders with.
    /// </summary>
    private const string QueryStoreTopTextLookupSql = $$"""
                SELECT COALESCE(
                           (
                               SELECT x.query_sql_text
                               FROM query_store_text AS x
                               WHERE x.server_id = $1
                               AND   x.database_name = r.database_name
                               AND   x.query_id = r.query_id
                           ),
                           (
                               SELECT s.query_text
                               FROM query_store_stats AS s
                               WHERE s.server_id = $1
                               AND   s.query_id = r.query_id
                               AND   s.database_name = r.database_name
                               /* #5420: bounded to the read's own window ($2 through $3, the same bound the fact rows
                                  above were read with). Without it a query with no inline text anywhere walked every
                                  retained chunk of query_store_stats on the time index looking for one. A query whose
                                  only inline text is older than the window now shows none, as a query with no text
                                  at all already did. Twins the other copy of this tail; keep them matching. */
                               AND   s.collection_time > $2
                               AND   s.collection_time <= $3
                               AND   s.query_text IS NOT NULL
                               ORDER BY s.collection_time DESC, s.collection_id DESC
                               LIMIT 1
                           )
                       ) AS query_text
        """;

    /// <summary>
    /// The two text tests over <c>t.query_text</c>, shared by <see cref="QueryStoreTopTail"/> and
    /// <see cref="QueryStoreWindowProbeTextTestSql"/>: a statement with no known text passes, one starting with WAITFOR or carrying
    /// the monitor's marker (<see cref="QueryStoreSelfStatement.NotSelfOfLateralText"/>) does not. Indented as
    /// <see cref="QueryStoreTopTextLookupSql"/> is.
    /// </summary>
    private const string QueryStoreTopShowableTextSql = $$"""
            WHERE (t.query_text IS NULL OR {{PerformanceMonitor.Common.WaitForText.Before}}t.query_text{{PerformanceMonitor.Common.WaitForText.After}})
            AND   {{QueryStoreSelfStatement.NotSelfOfLateralText}}
        """;

    /// <summary><see cref="QueryStoreTopRankedHead"/> + <see cref="QueryStoreTopTail"/>: byte-identical to the single
    /// string it was before the tail was split off for <see cref="QueryStoreTopDailyTableSql"/>.</summary>
    private static string QueryStoreTopSuffix => QueryStoreTopRankedHead + QueryStoreTopTail;

    /// <summary>
    /// <see cref="QueryStoreTopDailyTableSql"/>'s days, <c>[S, E)</c> of <c>query_store_top_daily</c>, as
    /// <see cref="QueryStoreTopDailyLeadingEdgeSql"/> is for the leading edge. $8 <c>S</c>, $9 <c>E</c>.
    /// </summary>
    private const string QueryStoreTopDailyDaysSql = $"""
            FROM query_store_top_daily
            WHERE server_id = $1
            AND   {QueryStoreTopDailyDayRangeSql}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>The days predicate of <see cref="QueryStoreTopDailyDaysSql"/>: the one range <c>[$8, $9)</c>. It is the form a span past
    /// <see cref="QueryStoreTopDailyMaxDayArms"/> days keeps, and the text <see cref="WithDayArms"/> replaces.</summary>
    internal const string QueryStoreTopDailyDayRangeSql = "day >= $8::date AND day < $9::date";

    /// <summary>
    /// The most whole days <see cref="WithDayArms"/> writes as one arm each: two months of day arms. A longer span keeps the one range,
    /// because the OR arms are planned together and a span that long is read from the daily table by a plan the single range serves.
    /// </summary>
    internal const int QueryStoreTopDailyMaxDayArms = 62;

    /// <summary>
    /// The days predicate as one half-open range arm per whole day of <c>[$8, $9)</c>. PostgreSQL 18 folds
    /// <c>day = d1 OR day = d2</c> into <c>day = ANY(...)</c> and reads it with one index scan in key order, which re-reads the heap
    /// pages of a wide unique index. A range arm is not folded, so the planner builds a bitmap OR that reads each page once. A
    /// <paramref name="dayCount"/> of 0 or past <see cref="QueryStoreTopDailyMaxDayArms"/> leaves the statement as it is.
    /// </summary>
    internal static string WithDayArms(string sql, int dayCount)
    {
        if (dayCount < 1 || dayCount > QueryStoreTopDailyMaxDayArms)
        {
            return sql;
        }

        var arms = string.Join(" OR ", Enumerable.Range(0, dayCount).Select(i =>
            string.Create(CultureInfo.InvariantCulture, $"day >= $8::date + {i} AND day < $8::date + {i + 1}")));
        return sql.Replace(QueryStoreTopDailyDayRangeSql, "(" + arms + ")", StringComparison.Ordinal);
    }

    /// <summary>
    /// <see cref="QueryStoreTopDailyTableSql"/>'s ranking in two steps over <c>parts</c> (#10102): <c>top_keys</c> picks the
    /// limit ($10) of keys by duration sum, <c>ranked</c> computes the other columns for those only. The sum is exact
    /// <c>numeric</c> in both, so the result equals one aggregate over every key.
    /// <para>The module test ($7) is a row test, so both steps carry it. Self-statement and tag filters test key columns,
    /// so <c>top_keys</c> alone carries them.</para>
    /// <para>NULL key columns group together, so the match is <c>IS NOT DISTINCT FROM</c>. That cannot hash, so a hashable
    /// query id equality is tested first.</para>
    /// <para><c>parts</c> is <c>NOT MATERIALIZED</c> to avoid writing every part row to a work file. A module call
    /// materializes it filtered to the module (#10416).</para>
    /// </summary>
    internal const string QueryStoreTopDailyRankedSql = """
        top_keys AS (
            SELECT database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            FROM parts
            WHERE ($7::text IS NULL OR module_name = $7)
            /*SELFKEY:parts*/
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            ORDER BY CAST(SUM(duration_wsum) AS double precision) DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            LIMIT $10
        ),
        ranked AS (
            SELECT
                database_name,
                query_id,
                plan_id,
                query_hash,
                execution_type_desc,
                MAX(module_name) AS module_name,
                replica_role,
                CAST(SUM(ec) AS bigint) AS total_executions,
                CAST(SUM(duration_wsum) AS double precision) / NULLIF(SUM(ec), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_wsum) AS double precision) / NULLIF(SUM(ec), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(reads_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_logical_reads,
                CAST(SUM(writes_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_logical_writes,
                CAST(SUM(physical_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_physical_reads,
                CAST(SUM(rowcount_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_rowcount,
                MAX(last_execution_time) AS last_execution_time,
                MAX(query_plan_hash) AS query_plan_hash
            FROM parts
            WHERE ($7::text IS NULL OR module_name = $7)
            AND   EXISTS
                  (
                      SELECT 1
                      FROM top_keys AS k
                      WHERE COALESCE(k.query_id, -1) = COALESCE(parts.query_id, -1)
                      AND   k.query_id IS NOT DISTINCT FROM parts.query_id
                      AND   k.plan_id IS NOT DISTINCT FROM parts.plan_id
                      AND   k.database_name IS NOT DISTINCT FROM parts.database_name
                      AND   k.query_hash IS NOT DISTINCT FROM parts.query_hash
                      AND   k.execution_type_desc IS NOT DISTINCT FROM parts.execution_type_desc
                      AND   k.replica_role IS NOT DISTINCT FROM parts.replica_role
                  )
            GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
        ),

        """;

    /// <summary>#13200: <see cref="QueryStoreTopDailyRankedSql"/> with one row per database and query hash, as
    /// <see cref="QueryStoreTopRankedByQueryHead"/> is for the other statements. The self-statement test is on a query id, which is no key
    /// here, so both steps carry it.</summary>
    private static string QueryStoreTopDailyRankedByQuerySql => $$"""
        top_keys AS (
            SELECT database_name, query_hash
            FROM parts
            WHERE ($7::text IS NULL OR module_name = $7)
            /*SELFKEY:parts*/
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_hash
            ORDER BY CAST(SUM(duration_wsum) AS double precision) DESC, database_name, query_hash
            LIMIT $10
        ),
        by_query AS (
            SELECT
                database_name,
                {{QueryStoreTopIdRuns}}
                CAST(NULL AS bigint) AS plan_id,
                query_hash,
                CAST(NULL AS text) AS execution_type_desc,
                MAX(module_name) AS module_name,
                CAST(NULL AS text) AS replica_role,
                CAST(SUM(ec) AS bigint) AS total_executions,
                CAST(SUM(duration_wsum) AS double precision) / NULLIF(SUM(ec), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_wsum) AS double precision) / NULLIF(SUM(ec), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(reads_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_logical_reads,
                CAST(SUM(writes_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_logical_writes,
                CAST(SUM(physical_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_physical_reads,
                CAST(SUM(rowcount_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_rowcount,
                MAX(last_execution_time) AS last_execution_time,
                CAST(NULL AS text) AS query_plan_hash
            FROM parts
            WHERE ($7::text IS NULL OR module_name = $7)
            /*SELFKEY:parts*/
            AND   EXISTS
                  (
                      SELECT 1
                      FROM top_keys AS k
                      WHERE COALESCE(k.query_hash, '') = COALESCE(parts.query_hash, '')
                      AND   k.query_hash IS NOT DISTINCT FROM parts.query_hash
                      AND   k.database_name IS NOT DISTINCT FROM parts.database_name
                  )
            GROUP BY database_name, query_hash
        ),

        """ + QueryStoreTopByQueryTextIdSql;

    /// <summary>#13200: a finished top statement (raw, interval table, daily, hourly edges or start hours) with its rank step grouped by
    /// database and query hash. The arms that read the rows and the tail stay as they are. Call it before the tag and self-statement edits,
    /// which fill the slots of the rank step.</summary>
    internal static string QueryStoreTopByQuery(string sql)
    {
        var grouped = sql
            .Replace(QueryStoreTopRankedHead, QueryStoreTopRankedByQueryHead, StringComparison.Ordinal)
            .Replace(QueryStoreTopDailyRankedSql, QueryStoreTopDailyRankedByQuerySql, StringComparison.Ordinal);
        return grouped == sql
            ? throw new InvalidOperationException("The Query Store top statement carries no rank step to group by query.")
            : grouped.Replace(QueryStoreTopTextTime, "r.text_execution_time", StringComparison.Ordinal);
    }

    /// <summary>
    /// The days of <c>[$2, $3)</c> with a built summary row for server $1 built by a V240-or-newer builder (#7169,
    /// <see cref="QueryStoreTopDaily.DayIsWeightedSql"/>). An older day has NULL weighted sums, which would give a wrong average
    /// beside a non-NULL execution count, so it counts as not built and is read from the wide table. $2 and $3 are dates. The weighted
    /// test reads one probe row per day, not every row (#7379).
    /// </summary>
    private const string QueryStoreTopBuiltDaysSql = """
        SELECT b.day
        FROM query_store_top_daily_built AS b
        WHERE b.server_id = $1
        AND   b.day >= $2::date
        AND   b.day < $3::date
        AND   
        """ + QueryStoreTopDaily.DayIsWeightedSql + """

        ORDER BY b.day
        """;

    /// <summary>
    /// The longest contiguous run of <paramref name="builtDays"/> (ascending, distinct) as <c>[Start, EndExclusive)</c>. A tie goes to
    /// the latest run, since newer days cost more to read from the wide table. Null when there is no built day.
    /// </summary>
    internal static (DateOnly Start, DateOnly EndExclusive)? LongestBuiltRun(IReadOnlyList<DateOnly> builtDays)
    {
        (DateOnly Start, DateOnly EndExclusive)? best = null;
        var bestLength = 0;
        var i = 0;
        while (i < builtDays.Count)
        {
            var j = i;
            while (j + 1 < builtDays.Count && builtDays[j + 1] == builtDays[j].AddDays(1))
            {
                j++;
            }

            var length = j - i + 1;
            if (length >= bestLength)
            {
                best = (builtDays[i], builtDays[j].AddDays(1));
                bestLength = length;
            }

            i = j + 1;
        }

        return best;
    }

    /// <summary>The whole UTC days <c>[First, EndExclusive)</c> inside <c>[readStart, endUtc)</c>: the first midnight at
    /// or after <paramref name="readStart"/> up to the midnight at or before <paramref name="endUtc"/>. Empty (First
    /// &gt;= EndExclusive) for a window that holds no whole day.</summary>
    internal static (DateOnly First, DateOnly EndExclusive) WholeDays(DateTime readStart, DateTime endUtc)
    {
        var first = DateOnly.FromDateTime(readStart.Date);
        if (readStart.TimeOfDay != TimeSpan.Zero)
        {
            first = first.AddDays(1);
        }

        return (first, DateOnly.FromDateTime(endUtc.Date));
    }

    /// <summary>The store schema version <see cref="TryGetQueryStoreTopFromTableAsync"/> requires (#3953). The service
    /// migrates to <see cref="StorageVersion.SchemaVersion"/> before it serves, so the constant is the store's version.</summary>
    private const int QueryStoreTopTableMinSchemaVersion = 145;

    /// <summary>First half of the grid's tier choice (#3953), shared with Query Store History (#5234): schema 145 or later
    /// and a window of at least <see cref="QueryStoreTopMinWindow"/>, or a shorter one that starts before raw's retention (#12998,
    /// <see cref="QueryStoreIntervalWide.MayReadTable"/>). The second half is
    /// <see cref="QueryStoreIntervalWide.ResolveReadAsync"/>.</summary>
    internal static bool QueryStoreTopMayReadTable(DateTime startUtc, DateTime endUtc) =>
        StorageVersion.SchemaVersion >= QueryStoreTopTableMinSchemaVersion && QueryStoreIntervalWide.MayReadTable(startUtc, endUtc, QueryStoreTopMinWindow);

    /// <summary>
    /// First half of the tier choice of <c>get_query_store_top</c> and its window probe (#8570): every database needs
    /// <see cref="QueryStoreTopMayReadTable"/>, a named list needs only the schema version at any window length
    /// (<see cref="QueryStoreTopTableMinWindow"/>) since the table key leads with server and database. An exclusion list counts as
    /// every database (<see cref="DatabaseFilter.IsAll"/>).
    /// </summary>
    internal static bool QueryStoreTopMayReadTableFor(DateTime startUtc, DateTime endUtc, DatabaseFilter databases) =>
        databases.IsAll ? QueryStoreTopMayReadTable(startUtc, endUtc) : StorageVersion.SchemaVersion >= QueryStoreTopTableMinSchemaVersion;

    /// <summary>The shortest window the gate lets <see cref="QueryStoreTopMayReadTableFor"/>'s reads take from the interval
    /// table while raw still holds its start: <see cref="QueryStoreTopMinWindow"/> for every database, none for a read that names its databases.</summary>
    internal static TimeSpan QueryStoreTopTableMinWindow(DatabaseFilter databases) =>
        databases.IsAll ? QueryStoreTopMinWindow : TimeSpan.Zero;

    public static Task<List<QueryStoreRow>> GetQueryStoreTopAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        CancellationToken cancellationToken = default) =>
        GetQueryStoreTopAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), executionType: null, moduleName: null, cancellationToken);

    /// <summary>#5245: the unfiltered-by-outcome top rows over a SET of databases. The tools tell a measured zero from
    /// missing data with <see cref="QueryStoreWindowHasRowsAsync"/>, which answers whether this read returns a row at an
    /// unlimited candidate limit.</summary>
    public static Task<List<QueryStoreRow>> GetQueryStoreTopAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        CancellationToken cancellationToken = default) =>
        GetQueryStoreTopAsync(postgres, serverId, startUtc, endUtc, top, databases, executionType: null, moduleName: null, cancellationToken);

    /// <summary>The rows, and the table read's plan when the interval table served them.</summary>
    /// <param name="Rows">The top rows.</param>
    /// <param name="Table">The read's <see cref="QueryStoreIntervalWide.WideReadPlan"/>, null when the raw tier served.</param>
    /// <param name="DailyDaysUsed">Whole UTC days read from <c>collect.query_store_top_daily</c>, 0 when none.</param>
    /// <param name="DailySpan">The days <c>[Start, EndExclusive)</c> read from the summary, null when <see cref="DailyDaysUsed"/> is
    /// 0.</param>
    /// <param name="ClockAhead">#10959: the server clock's lead over the store's when it sent the read to the split
    /// statement, else null.</param>
    public readonly record struct QueryStoreTopRead(
        List<QueryStoreRow> Rows,
        QueryStoreIntervalWide.WideReadPlan? Table,
        int DailyDaysUsed = 0,
        (DateOnly Start, DateOnly EndExclusive)? DailySpan = null,
        TimeSpan? ClockAhead = null);

    /// <summary>
    /// #3953: reads <c>query_store_interval_wide</c> when the gate (<see cref="QueryStoreIntervalWide.ResolveReadAsync"/>) says its
    /// coverage holds the window, else <see cref="QueryStoreTopSql"/>. The gate gets no literal end: for an end before
    /// <c>applied_through</c> raw and the table give the same newest snapshot of each interval.
    /// </summary>
    public static Task<List<QueryStoreRow>> GetQueryStoreTopAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        string? executionType, string? moduleName, CancellationToken cancellationToken = default) =>
        GetQueryStoreTopAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), executionType, moduleName, cancellationToken);

    /// <summary>#5245: <see cref="GetQueryStoreTopAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,string,string,CancellationToken)"/>
    /// over a SET of databases.</summary>
    public static async Task<List<QueryStoreRow>> GetQueryStoreTopAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        string? executionType, string? moduleName, CancellationToken cancellationToken = default) =>
        (await GetQueryStoreTopWithReachAsync(postgres, serverId, startUtc, endUtc, top, databases, executionType, moduleName, cancellationToken)).Rows;

    /// <summary>The top read plus which tier served it: <see cref="QueryStoreTopRead.Table"/> carries the bound read from.</summary>
    public static Task<QueryStoreTopRead> GetQueryStoreTopWithReachAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        string? executionType, string? moduleName, CancellationToken cancellationToken = default) =>
        GetQueryStoreTopWithReachAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), executionType, moduleName, cancellationToken);

    /// <summary>#5245: the same read over a SET of databases. The list predicate is in the raw, interval-table and daily
    /// statements and in each <see cref="TopFill"/> refill round. #13236: <paramref name="keys"/> keeps every arm that reads rows to those
    /// pairs of database and query hash, and takes no part in the choice of the statement.</summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    public static async Task<QueryStoreTopRead> GetQueryStoreTopWithReachAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        string? executionType, string? moduleName, CancellationToken cancellationToken = default, QueryTagFilter? tags = null, bool byQuery = false, TopKeyFilter? keys = null)
    {
    #pragma warning restore CA1068
        /* Review D4R H1: the window check first, before the gate's own round trips even open: a read over every database
           under QueryStoreTopMinWindow that raw still holds can only land on raw (UseTable's clause 5), so it skips the second
           connection, the transaction, ReadSourceInputsSql and PlainTableFloorSql. A read that names its databases has no minimum window
           (QueryStoreTopMayReadTableFor), so it always asks the gate. */
        if (QueryStoreTopMayReadTableFor(startUtc, endUtc, databases))
        {
            var table = await TryGetQueryStoreTopFromTableAsync(
                postgres, serverId, startUtc, endUtc, top, databases, executionType, moduleName, tags, byQuery, keys, cancellationToken);
            if (table is var (tableRows, tablePlan, dailyDays, dailySpan, tableSource, clockAhead))
            {
                /* #9310: the statement that answered, so a slow read names its SQL (the hourly-edges and the whole-window
                   statements both open WITH parts AS). */
                ReadScope.NoteSource(tableSource.Source, tableSource.Reason);
                ReadScope.NoteRows(tableRows.Count);
                return new QueryStoreTopRead(tableRows, tablePlan, dailyDays, dailySpan, clockAhead);
            }
        }

        /* #5313: the WAITFOR trim can leave the page short, so the candidate limit ($8) runs past top (page_ord is
           column 17, candidate_count 18). #5815: one run at TopFill's final limit, not up to three rounds that each
           re-read the window; the tail looks up text only until the page is full, so the answer and the lookups
           are the rounds' own (TopFill.FinalCandidates). */
        List<QueryStoreRow> rows;
        TimeSpan? rawClockAhead;
        /* #7736: the monitor's own statements leave ranked before its candidate limit once the key backfill has run, so the gate and
           the read are one snapshot: one read-only REPEATABLE READ transaction, as the interval-table read below runs in. */
        await using (var connection = await postgres.OpenConnectionAsync(cancellationToken))
        await using (var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken))
        {
            await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* #10959: a server whose clock runs more than an hour ahead of the store's writes rows collected before their interval started,
               under this read's collection-time floor. The floor moves down by the measured skew, in this transaction, and the answer says so.
               A server with no skew pays the one probe and reads the statement as it was. */
            rawClockAhead = await QueryStoreClockAhead.ApplyAsync(
                connection, transaction, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);

            var rawSql = await WithSelfKeysBeforeCandidateLimitAsync(connection, transaction, QueryTagReadJoin.Apply(byQuery ? QueryStoreTopByQuery(QueryStoreTopSql) : QueryStoreTopSql, serverId, tags), cancellationToken);
            rawSql = databases.Apply(TopKeyFilter.Mark(rawSql, keys, TopKeyFilter.Anchor.QueryStoreRows), QueryStoreTopDatabasesParameter);
            await using var command = new NpgsqlCommand(rawSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds };
            AddWindow(command, serverId, startUtc, endUtc);
            AddInt(command, top);
            AddDatabasesOrExclusion(command, databases);
            AddNullableText(command, executionType);
            AddNullableText(command, moduleName);
            AddInt(command, TopFill.FinalCandidates(top));
            keys?.Bind(command);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            (rows, _) = await TopFill.ReadPageAsync(reader, QueryStorePageOrdinal, ReadQueryStoreTopRow, cancellationToken);
        }

        ReadScope.NoteSource(ReadScope.SourceRaw);
        ReadScope.NoteRows(rows.Count);
        return new QueryStoreTopRead(rows, null, ClockAhead: rawClockAhead);
    }

    /// <summary>#7736: <paramref name="sql"/> with the self-statement test on the key table in <c>ranked</c>, ahead of its candidate limit,
    /// once its backfill has run (<see cref="QueryStoreSelfKeys.ReadyAsync"/>, read in this read's snapshot), else as it is: the
    /// tail's text test still removes the monitor's own statements from a store the backfill has not reached.</summary>
    private static async Task<string> WithSelfKeysBeforeCandidateLimitAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, CancellationToken cancellationToken) =>
        await QueryStoreSelfKeys.ReadyAsync(connection, transaction, McpCommandDeadlines.ReadSeconds, cancellationToken)
            ? QueryStoreSelfStatement.WithRankedKeyTest(sql)
            : sql;

    /// <summary>The databases' place in the top statements: $5.</summary>
    private const int QueryStoreTopDatabasesParameter = 5;

    /// <summary>#13437: the parameter of a statement that went through <see cref="DatabaseFilter.Apply"/>.</summary>
    private static void AddDatabasesOrExclusion(NpgsqlCommand command, DatabaseFilter databases) =>
        command.Parameters.Add(databases.ExcludedNames.Count > 0 ? databases.ExcludeParameter() : databases.Parameter());

    /// <summary>The transaction's read-only statement (#3953). A named constant so the construction keeps the
    /// two-argument <c>NpgsqlCommand(sqlIdentifier, connection)</c> shape that <c>McpReadCommandTimeoutTests</c> accepts.</summary>
    internal const string SetTransactionReadOnlySql = "SET TRANSACTION READ ONLY";

    /// <summary>
    /// #3953: the gate and table read for the MCP/web top-queries surface, on one connection in one read-only REPEATABLE READ
    /// transaction so both see the same snapshot. Null (never an empty list) when the gate says raw, since an empty table result is a
    /// valid answer. A fault at any step also returns null, cancellation excepted, and is thrown when raw holds none of the window (#13010).
    /// </summary>
    private static async Task<(List<QueryStoreRow> Rows, QueryStoreIntervalWide.WideReadPlan Plan, int DailyDays, (DateOnly Start, DateOnly EndExclusive)? DailySpan, (string Source, string Reason) Statement, TimeSpan? ClockAhead)?> TryGetQueryStoreTopFromTableAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        string? executionType, string? moduleName, QueryTagFilter? tags, bool byQuery, TopKeyFilter? keys, CancellationToken cancellationToken)
    {
        var gateDecided = false;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);

            await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* No literal end (UseTable's clause 4 is skipped): this read places its window by the interval's start and reads
               every snapshot up to the collection ceiling, so for an end before applied_through it already shows each
               interval's newest snapshot, the row the table holds. */
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, startUtc, endUtc, literalWindowEnd: null, QueryStoreTopTableMinWindow(databases),
                McpCommandDeadlines.ReadSeconds, ReadScope.Current?.Logger, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, inTransaction: true);
            if (!plan.UseTable)
            {
                if (plan.DecisionError is { } decisionError)
                {
                    await QueryStoreIntervalWide.ThrowIfRawHoldsNoneOnConnectionAsync(decisionError, connection, transaction, [serverId], endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
                    ReadScope.Note(ReadFallback.GateFailed);
                }

                return null;
            }

            gateDecided = true;
            if (TestOnlyTableReadFault.Value is { } injectFault)
            {
                throw injectFault();
            }

            /* The longest run of built whole days inside [ReadStart, end), read in this same snapshot. With no built day
               the interval-table statement reads the whole window. */
            var (dailySpan, validHours) = await ReadQueryStoreTopDailyBuiltAsync(connection, transaction, serverId, plan.ReadStart, endUtc, withHours: true, cancellationToken);

            /* #9280: the whole hours of the two edges that the ledger says the hourly table holds exactly are read from it, the rest from the
               wide table. No valid hour leaves the daily statement as it is. */
            var hourly = dailySpan is var (hourlyStart, hourlyEnd)
                ? QueryStoreTopHourlyEdges.Segment(plan.ReadStart, endUtc, hourlyStart, hourlyEnd, validHours)
                : null;
            if (hourly is { UsesSummary: false })
            {
                hourly = null;
            }

            /* #9276: the window as two arms, each with the floor that holds for its rows, once the partial index for the NULL-start
               arm is built. The daily read is placed by collection_time and keeps its statement. */
            var splitBuilt = dailySpan is null && await QueryStoreBackgroundIndexes.IsBuiltAsync(
                connection, transaction, QueryStoreBackgroundIndexes.WideNullStartFirstExec, McpCommandDeadlines.ReadSeconds, cancellationToken);

            /* #5882: the first_execution_time floor of both reads reaches PurgeEdgeMargin (26 hours) before the window,
               because an interval may span a day. When the server's own intervals are shorter, the floor shrinks to what
               they need (three hours at 60-minute intervals), so the day before the window is no longer read whole. The
               planner is left alone: a narrower range may flip it to a plain scan of first_execution_time_idx, and that is
               a separate change if the field shows it (slow, never wrong). The resolve is one extra round trip per
               table-served read, including the ones it cannot narrow. #10929: resolved before the statement is chosen, with
               the longest span from the same statement, because the interval-start-hour read takes its collection hours from
               the margin and bounds its leading edge by the span. */
            var (edgeMargin, longestSpan) = await QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync(
                connection, serverId, plan.ReadStart, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

            /* #10929: a window with no whole built day reads its whole interval-start hours from the hourly summary, for each collection hour the
               ledger says holds them exactly, and the rest from the wide table. With no such hour the split statement is read as it is. */
            var startHours = splitBuilt ? await ReadQueryStoreTopStartHoursAsync(connection, transaction, serverId, plan.ReadStart, endUtc, edgeMargin, longestSpan, cancellationToken) : null;

            /* #10959: a server whose clock runs more than an hour ahead of the store's writes rows the summary route's collection hours do not
               reach, so its part of the window is read by the split statement, which has no collection-hour bound. */
            TimeSpan? clockAhead = null;
            if (startHours is not null)
            {
                clockAhead = await QueryStoreClockAhead.ReadAsync(connection, transaction, serverId, edgeMargin, McpCommandDeadlines.ReadSeconds, cancellationToken);
                if (clockAhead is not null)
                {
                    startHours = null;
                }
            }

            var topSql = hourly is not null ? QueryStoreTopHourlyEdges.BuildSql(hourly)
                : dailySpan is not null ? QueryStoreTopDailyTableSql
                : startHours is not null ? QueryStoreTopStartHours.BuildSql(startHours)
                : splitBuilt ? QueryStoreTopTableSplitSql : QueryStoreTopTableSql;
            if (byQuery)
            {
                topSql = QueryStoreTopByQuery(topSql);
            }

            /* #10102: the days of the summary as one range arm per whole day, so the daily table is read by a bitmap heap scan in page order. */
            if (dailySpan is var (armStart, armEnd))
            {
                topSql = WithDayArms(topSql, armEnd.DayNumber - armStart.DayNumber);
            }

            if (edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin)
            {
                topSql = QueryStoreIntervalWide.WithEdgeMargin(topSql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin));
            }

            /* #5984: the query tag filter, ahead of the ranking and the cap. */
            topSql = QueryTagReadJoin.Apply(topSql, serverId, tags);

            /* #7736: the monitor's own statements leave ranked before its candidate limit, once the key backfill has run. */
            topSql = await WithSelfKeysBeforeCandidateLimitAsync(connection, transaction, topSql, cancellationToken);

            /* #10416: with a module, the arms of the daily and the hourly edge forms are read once, into the module's rows, not once per rank step.
               Last, so it sees the statement every other edit has finished. A call without a module keeps its statement. */
            if (moduleName is not null)
            {
                topSql = QueryStoreTopModuleParts.Apply(topSql);
            }

            topSql = databases.Apply(TopKeyFilter.Mark(topSql, keys, TopKeyFilter.Anchor.QueryStoreRows), QueryStoreTopDatabasesParameter);

            /* #5313: the same candidate limit as the raw read, bound LAST ($8 on the interval table read, $10 on the
               daily read, after its two dates). #5815: one run at TopFill's final limit; each fill round used to
               re-read the server's whole window from the wide table. */
            List<QueryStoreRow> rows;
            await using (var command = new NpgsqlCommand(topSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                AddInt(command, serverId);
                AddTimestamp(command, plan.ReadStart);
                AddTimestamp(command, endUtc);
                AddInt(command, top);
                AddDatabasesOrExclusion(command, databases);
                AddNullableText(command, executionType);
                AddNullableText(command, moduleName);
                if (dailySpan is var (spanStart, spanEnd))
                {
                    command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = spanStart, NpgsqlDbType = NpgsqlDbType.Date });
                    command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = spanEnd, NpgsqlDbType = NpgsqlDbType.Date });
                }
                else if (startHours is not null)
                {
                    AddTimestamp(command, startHours.S);
                    AddTimestamp(command, startHours.E);
                }

                AddInt(command, TopFill.FinalCandidates(top));
                if (startHours is not null)
                {
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = QueryStoreTopStartHours.HourValues(startHours) });
                    foreach (var bound in QueryStoreTopStartHours.RangeValues(startHours))
                    {
                        AddTimestamp(command, bound);
                    }
                }

                if (hourly is not null)
                {
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = QueryStoreTopHourlyEdges.HourValues(hourly) });
                    foreach (var bound in QueryStoreTopHourlyEdges.RangeValues(hourly))
                    {
                        AddTimestamp(command, bound);
                    }
                }

                keys?.Bind(command);

                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                (rows, _) = await TopFill.ReadPageAsync(reader, QueryStorePageOrdinal, ReadQueryStoreTopRow, cancellationToken);
            }

            var spanDays = dailySpan is var (ds, de) ? de.DayNumber - ds.DayNumber : 0;
            var statement = hourly is not null
                ? (ReadScope.SourceHourlyEdges, $"{hourly.SummaryHours.Count} summary hours, {spanDays} days")
                : dailySpan is not null ? (ReadScope.SourceIntervalTable, $"daily table, {spanDays} days")
                : startHours is not null ? (ReadScope.SourceHourlySummary, QueryStoreTopStartHours.Reason(startHours))
                : splitBuilt ? (ReadScope.SourceIntervalTable, "split arms")
                : (ReadScope.SourceIntervalTable, "whole window");
            return (rows, plan, spanDays, dailySpan, statement, clockAhead);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await QueryStoreIntervalWide.ThrowIfRawHoldsNoneAsync(ex, postgres, [serverId], endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
            ReadScope.NoteFallback(gateDecided ? ReadFallback.FallbackRaw : ReadFallback.GateFailed, "#3953 MCP top-queries table read", ex);
            return null;
        }
    }

    /// <summary>
    /// #10929: the interval-start-hour plan for a window with no built whole day, or null when no needed collection hour is valid
    /// (<see cref="QueryStoreTopStartHours.ValidHoursSql"/>), so the caller reads the split statement. The service's clock only
    /// decides whether the hours reach the current one, so skew reads more wide hours, never fewer.
    /// </summary>
    private static async Task<QueryStoreTopStartHours.Plan?> ReadQueryStoreTopStartHoursAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime readStart, DateTime endUtc, TimeSpan edgeMargin,
        TimeSpan longestSpan, CancellationToken cancellationToken)
    {
        var now = TestOnlyStartHoursNow.Value?.Invoke() ?? DateTime.UtcNow;
        if (QueryStoreTopStartHours.Needed(readStart, endUtc, now, edgeMargin) is not var (_, _, neededStart, neededEnd, _))
        {
            return null;
        }

        var valid = new List<DateTime>();
        await using (var command = new NpgsqlCommand(QueryStoreTopStartHours.ValidHoursSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            AddInt(command, serverId);
            AddTimestamp(command, neededStart);
            AddTimestamp(command, neededEnd);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                valid.Add(reader.GetDateTime(0));
            }
        }

        var startPlan = QueryStoreTopStartHours.Segment(readStart, endUtc, now, edgeMargin, longestSpan, valid);
        return startPlan is { UsesSummary: true } ? startPlan : null;
    }

    /// <summary>The longest run of built whole days inside <c>[readStart, endUtc)</c> (<see cref="QueryStoreTopBuiltDaysSql"/>,
    /// <see cref="LongestBuiltRun"/>), read in the caller's snapshot. Null when the window holds no whole day or none of its
    /// days is built. The top read and <see cref="QueryStoreWindowHasRowsAsync"/> both take their daily span from here, so
    /// they choose the same tier.</summary>
    private static async Task<(DateOnly Start, DateOnly EndExclusive)?> ReadQueryStoreTopDailySpanAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime readStart, DateTime endUtc, CancellationToken cancellationToken) =>
        (await ReadQueryStoreTopDailyBuiltAsync(connection, transaction, serverId, readStart, endUtc, withHours: false, cancellationToken)).Span;

    /// <summary>
    /// <see cref="QueryStoreTopBuiltDaysSql"/> plus, in the same round trip, the whole hours of <c>[ceil(readStart), floor(endUtc))</c>
    /// the hourly table holds exactly (#9280): a built hour whose pair for server $1 has a <c>top_built_seq</c> level with its
    /// <c>late_seq</c>. A missing pair is valid with no rows, as in <see cref="QueryTagRollupHashRoute"/>.
    /// </summary>
    private const string QueryStoreTopBuiltDaysAndHoursSql = """
        SELECT 0 AS kind, w.day::timestamp AS t
        FROM (
        """ + QueryStoreTopBuiltDaysSql + """

        ) AS w
        UNION ALL
        SELECT 1 AS kind, h.hour AS t
        FROM collect.query_store_compose_stamp_hours AS h
        WHERE h.hour >= $4::timestamp
        AND   h.hour < $5::timestamp
        AND   NOT EXISTS
              (
                  SELECT 1
                  FROM collect.query_store_compose_stamp_built AS b
                  WHERE b.server_id = $1
                  AND   b.hour = h.hour
                  AND   b.top_built_seq IS DISTINCT FROM b.late_seq
              )
        ORDER BY 1, 2
        """;

    private static async Task<((DateOnly Start, DateOnly EndExclusive)? Span, List<DateTime> ValidHours)> ReadQueryStoreTopDailyBuiltAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime readStart, DateTime endUtc, bool withHours, CancellationToken cancellationToken)
    {
        var validHours = new List<DateTime>();
        var (firstDay, endDay) = WholeDays(readStart, endUtc);
        if (firstDay >= endDay)
        {
            return (null, validHours);
        }

        var builtDays = new List<DateOnly>();
        var builtSql = withHours ? QueryStoreTopBuiltDaysAndHoursSql : QueryStoreTopBuiltDaysSql;
        await using (var built = new NpgsqlCommand(builtSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            AddInt(built, serverId);
            built.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = firstDay, NpgsqlDbType = NpgsqlDbType.Date });
            built.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = endDay, NpgsqlDbType = NpgsqlDbType.Date });
            if (withHours)
            {
                AddTimestamp(built, QueryStoreTopHourlyEdges.CeilHour(readStart));
                AddTimestamp(built, QueryStoreTopHourlyEdges.FloorHour(endUtc));
            }

            await using var builtReader = await built.ExecuteReaderAsync(cancellationToken);
            while (await builtReader.ReadAsync(cancellationToken))
            {
                if (!withHours)
                {
                    builtDays.Add(DateOnly.FromDateTime(builtReader.GetDateTime(0)));
                }
                else if (builtReader.GetInt32(0) == 0)
                {
                    builtDays.Add(DateOnly.FromDateTime(builtReader.GetDateTime(1)));
                }
                else
                {
                    validHours.Add(builtReader.GetDateTime(1));
                }
            }
        }

        return (LongestBuiltRun(builtDays), validHours);
    }

    /// <summary>How many of the window's rows <see cref="QueryStoreWindowProbeSql"/> tests one by one before it tests the
    /// window's distinct statements. A window with ordinary activity answers from these rows without reading the rest, and a
    /// window that holds fewer rows than this is answered by them alone.</summary>
    internal const int QueryStoreWindowProbeSampleRows = 64;

    /// <summary>
    /// Raw-tier rows for <see cref="QueryStoreWindowHasRowsAsync"/>, keyed by statement (database, query id). No interval dedupe: a
    /// re-collected interval has a newest row exactly when it has any row. $1 server_id, $2/$3 window, $4 sample size, $5 databases.
    /// </summary>
    internal const string QueryStoreWindowProbeRawRowsSql = $$"""
        SELECT database_name, query_id
        FROM query_store_stats
        WHERE server_id = $1
        {{QueryStoreTopRawWindowSql}}
        """;

    /// <summary>
    /// The showable test of one statement key <c>r</c>. <c>OFFSET 0</c> keeps the lookup its own subquery, run once per key, where
    /// the planner would otherwise copy it into every test that reads the text.
    /// </summary>
    private const string QueryStoreWindowProbeTextTestSql = $$"""
        LEFT JOIN LATERAL (
        {{QueryStoreTopTextLookupSql}}
            OFFSET 0
        ) AS t ON TRUE
        {{QueryStoreTopShowableTextSql}}
        """;

    /// <summary>
    /// The statement <see cref="QueryStoreWindowHasRowsAsync"/> runs over one tier's <paramref name="rowsSql"/>: TRUE when
    /// any statement passes <see cref="QueryStoreWindowProbeTextTestSql"/>, after the key-table self test when
    /// <paramref name="selfKeysReady"/>.
    /// <para>One CASE stops at its first true WHEN: a sample of the first <c>$4</c> rows, then each DISTINCT statement key
    /// only if the sample did not hold every row.</para>
    /// </summary>
    internal static string QueryStoreWindowProbeSql(string rowsSql, bool selfKeysReady)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rowsSql);
        var rows = "FROM (\n" + rowsSql + "\n) AS r"
            + (selfKeysReady ? "\nWHERE " + QueryStoreSelfStatement.NotSelfOfKey("$1", "r.database_name", "r.query_id") : "");
        string AnyShowable(string keysSql) =>
            "EXISTS (\nSELECT 1\nFROM " + keysSql + " AS r\n" + QueryStoreWindowProbeTextTestSql + "\n)";
        return "WITH sample AS MATERIALIZED (\nSELECT r.database_name, r.query_id\n" + rows + "\nLIMIT $4\n)\n"
            + "SELECT CASE\nWHEN " + AnyShowable("sample") + " THEN TRUE\n"
            + "WHEN (SELECT count(*) FROM sample) < $4 THEN FALSE\n"
            + "ELSE " + AnyShowable("(\nSELECT DISTINCT r.database_name, r.query_id\n" + rows + "\n)") + "\nEND";
    }

    /// <summary>
    /// Whether the window holds any row <c>get_query_store_top</c> can show, ignoring the ranking cut. It reads the tier the
    /// top read serves with the same bounds, edge margin, database list and exclusions. No outcome, module or tag filter.
    /// <para>It matches the top read at an unlimited limit. The top read trims after ranking, so it can return an empty page
    /// while this is true, when WAITFOR or own-statement groups outrank the rest.</para>
    /// </summary>
    public static async Task<bool> QueryStoreWindowHasRowsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        if (QueryStoreTopMayReadTableFor(startUtc, endUtc, databases)
            && await TryQueryStoreWindowHasRowsFromTableAsync(postgres, serverId, startUtc, endUtc, databases, cancellationToken) is { } fromTable)
        {
            ReadScope.NoteSource(ReadScope.SourceIntervalTable);
            return fromTable;
        }

        return await QueryStoreWindowHasRowsFromRawAsync(postgres, serverId, startUtc, endUtc, databases, cancellationToken);
    }

    /// <summary>
    /// #10565: <see cref="QueryStoreWindowHasRowsAsync"/> over the tier the caller's read already served, with no gate: raw when
    /// <paramref name="servedTable"/> is null, else the interval table alone from that plan's <c>ReadStart</c> with the window's edge
    /// margin. A fresh gate could pick another tier. A fault surfaces, since a raw fallback would be that other tier.
    /// </summary>
    public static async Task<bool> QueryStoreWindowHasRowsOnTierAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        QueryStoreIntervalWide.WideReadPlan? servedTable, CancellationToken cancellationToken = default)
    {
        if (servedTable is not { } plan)
        {
            return await QueryStoreWindowHasRowsFromRawAsync(postgres, serverId, startUtc, endUtc, databases, cancellationToken);
        }

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            await readOnly.ExecuteNonQueryAsync(cancellationToken);
        }

        var rowsSql = QueryStoreWindowProbeTableRowsSql;
        var edgeMargin = await QueryStoreIntervalWide.ResolveEdgeMarginAsync(
            connection, serverId, plan.ReadStart, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
        if (edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin)
        {
            rowsSql = QueryStoreIntervalWide.WithEdgeMargin(rowsSql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin));
        }

        var selfKeysReady = await QueryStoreSelfKeys.ReadyAsync(connection, transaction, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var probeSql = QueryStoreWindowProbeSql(rowsSql, selfKeysReady);
        await using var command = new NpgsqlCommand(probeSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds };
        AddInt(command, serverId);
        AddTimestamp(command, plan.ReadStart);
        AddTimestamp(command, endUtc);
        AddInt(command, QueryStoreWindowProbeSampleRows);
        AddDatabases(command, databases);
        var any = await command.ExecuteScalarAsync(cancellationToken) is true;
        ReadScope.NoteSource(ReadScope.SourceIntervalTable);
        return any;
    }

    /// <summary>The raw tier of <see cref="QueryStoreWindowHasRowsAsync"/>, in one read-only REPEATABLE READ transaction.</summary>
    private static async Task<bool> QueryStoreWindowHasRowsFromRawAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            await readOnly.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #10959: the existence probe reads the rows the raw top read ranks, so it moves the same floor by the same skew. */
        await QueryStoreClockAhead.ApplyAsync(
            connection, transaction, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);

        var selfKeysReady = await QueryStoreSelfKeys.ReadyAsync(connection, transaction, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var probeSql = QueryStoreWindowProbeSql(QueryStoreWindowProbeRawRowsSql, selfKeysReady);
        await using var command = new NpgsqlCommand(probeSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds };
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, QueryStoreWindowProbeSampleRows);
        AddDatabases(command, databases);
        var any = await command.ExecuteScalarAsync(cancellationToken) is true;
        ReadScope.NoteSource(ReadScope.SourceRaw);
        return any;
    }

    /// <summary>
    /// <see cref="QueryStoreWindowHasRowsAsync"/>'s gate and table tiers, the steps of <see cref="TryGetQueryStoreTopFromTableAsync"/>
    /// in its order on one read-only REPEATABLE READ transaction. Null when the gate says raw or anything but a cancellation faults,
    /// which is thrown when raw holds none of the window (#13010).
    /// </summary>
    private static async Task<bool?> TryQueryStoreWindowHasRowsFromTableAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases, CancellationToken cancellationToken)
    {
        var gateDecided = false;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);

            await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* No literal end (UseTable's clause 4 is skipped): this read places its window by the interval's start and reads
               every snapshot up to the collection ceiling, so for an end before applied_through it already shows each
               interval's newest snapshot, the row the table holds. */
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, startUtc, endUtc, literalWindowEnd: null, QueryStoreTopTableMinWindow(databases),
                McpCommandDeadlines.ReadSeconds, ReadScope.Current?.Logger, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, inTransaction: true);
            if (!plan.UseTable)
            {
                if (plan.DecisionError is { } decisionError)
                {
                    await QueryStoreIntervalWide.ThrowIfRawHoldsNoneOnConnectionAsync(decisionError, connection, transaction, [serverId], endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
                    ReadScope.Note(ReadFallback.GateFailed);
                }

                return null;
            }

            gateDecided = true;
            if (TestOnlyTableReadFault.Value is { } injectFault)
            {
                throw injectFault();
            }

            var dailySpan = await ReadQueryStoreTopDailySpanAsync(connection, transaction, serverId, plan.ReadStart, endUtc, cancellationToken);
            var rowsSql = dailySpan is null ? QueryStoreWindowProbeTableRowsSql : QueryStoreWindowProbeDailyRowsSql;

            var edgeMargin = await QueryStoreIntervalWide.ResolveEdgeMarginAsync(
                connection, serverId, plan.ReadStart, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin)
            {
                rowsSql = QueryStoreIntervalWide.WithEdgeMargin(rowsSql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin));
            }

            var selfKeysReady = await QueryStoreSelfKeys.ReadyAsync(connection, transaction, McpCommandDeadlines.ReadSeconds, cancellationToken);
            var probeSql = QueryStoreWindowProbeSql(rowsSql, selfKeysReady);
            await using var command = new NpgsqlCommand(probeSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds };
            AddInt(command, serverId);
            AddTimestamp(command, plan.ReadStart);
            AddTimestamp(command, endUtc);
            AddInt(command, QueryStoreWindowProbeSampleRows);
            AddDatabases(command, databases);
            if (dailySpan is var (spanStart, spanEnd))
            {
                AddNullableText(command, null);
                AddNullableText(command, null);
                command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = spanStart, NpgsqlDbType = NpgsqlDbType.Date });
                command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = spanEnd, NpgsqlDbType = NpgsqlDbType.Date });
            }

            return await command.ExecuteScalarAsync(cancellationToken) is true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await QueryStoreIntervalWide.ThrowIfRawHoldsNoneAsync(ex, postgres, [serverId], endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
            ReadScope.NoteFallback(gateDecided ? ReadFallback.FallbackRaw : ReadFallback.GateFailed, "#8570 MCP Query Store window probe table read", ex);
            return null;
        }
    }

    /// <summary>The ordinal of <c>page_ord</c>, the column after <c>replica_role</c> (#5313): <c>candidate_count</c>
    /// follows it. <see cref="TopFill.ReadPageAsync{T}"/> reads both.</summary>
    private const int QueryStorePageOrdinal = 17;

    /// <summary>Shared by <see cref="GetQueryStoreTopAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,string,string,CancellationToken)"/>'s
    /// raw and table paths: both <see cref="QueryStoreTopSql"/> and <see cref="QueryStoreTopTableSql"/> project
    /// the same <see cref="QueryStoreTopSuffix"/> column list, in the same order.</summary>
    private static QueryStoreRow ReadQueryStoreTopRow(System.Data.Common.DbDataReader reader) => new(
        reader.IsDBNull(0) ? "" : reader.GetString(0),
        reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
        reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
        reader.IsDBNull(3) ? "" : reader.GetString(3),
        reader.IsDBNull(4) ? "" : reader.GetString(4),
        reader.IsDBNull(5) ? "" : reader.GetString(5),
        reader.IsDBNull(6) ? null : reader.GetString(6),
        reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
        reader.IsDBNull(8) ? 0 : reader.GetDouble(8),
        reader.IsDBNull(9) ? 0 : reader.GetDouble(9),
        reader.IsDBNull(10) ? 0 : reader.GetDouble(10),
        reader.IsDBNull(11) ? 0 : reader.GetDouble(11),
        reader.IsDBNull(12) ? 0 : reader.GetDouble(12),
        reader.IsDBNull(13) ? 0 : reader.GetDouble(13),
        reader.IsDBNull(14) ? null : reader.GetDateTime(14),
        reader.IsDBNull(15) ? "" : reader.GetString(15),
        reader.IsDBNull(16) ? null : reader.GetString(16));
}
